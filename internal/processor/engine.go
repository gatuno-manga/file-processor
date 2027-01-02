package processor

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"log/slog"
	"time"

	"github.com/h2non/bimg"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	processedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "file_processor_processed_total",
		Help: "Total number of processed files",
	}, []string{"type"})

	processDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "file_processor_duration_seconds",
		Help:    "Duration of file processing",
		Buckets: prometheus.DefBuckets,
	}, []string{"type"})
)

// Metadata holds the computed attributes of a processed image.
type Metadata struct {
	Width     int `json:"width"`
	Height    int `json:"height"`
	SizeBytes int `json:"sizeBytes"`
	// SourceSizeBytes is the size of the received file, or the share of it that a
	// slice shows. Zero when unknown: a backfill reads a file already stored,
	// which may be our own output.
	SourceSizeBytes int     `json:"sourceSizeBytes,omitempty"`
	MimeType        string  `json:"mimeType"`
	FormatOrigin    string  `json:"formatOrigin"`
	BlurHash        string  `json:"blurHash"`
	DominantColor   string  `json:"dominantColor"`
	PHash           string  `json:"pHash"`
	Entropy         float64 `json:"entropy"`
}

// Result kinds distinguish a full-resolution/original output from a smaller
// derived rendition, so callers never have to guess what a given
// ProcessedResult represents.
const (
	KindOriginal = "original"
	KindPart     = "part"
	KindVariant  = "variant"
)

// MaxVariantWidths bounds how many smaller renditions a single request may ask
// for, independent of caller trust, to keep worst-case CPU/memory cost bounded.
const MaxVariantWidths = 5

// ProcessedResult wraps the output bytes and metadata of a single processed image.
type ProcessedResult struct {
	Data     []byte
	Metadata *Metadata
	// Kind is one of KindOriginal, KindPart (a vertical slice of a tall,
	// split image) or KindVariant (a smaller rendition requested via widths).
	Kind string
}

// ImageConfig holds the tunable parameters for image processing.
type ImageConfig struct {
	// Quality is the WebP lossy quality level (1–100). A zero or negative value
	// triggers lossless encoding.
	Quality int
	// MaxHeight is the maximum height (in pixels) before an image is split into
	// vertical slices for processing.
	MaxHeight int
}

// DefaultConfig provides sensible defaults matching the previous behaviour.
var DefaultConfig = ImageConfig{
	Quality:   80,
	MaxHeight: 10000,
}

// Process processes the input image with the default configuration.
func Process(input []byte) ([]ProcessedResult, error) {
	return ProcessLossy(input, DefaultConfig, false, nil)
}

// largeImageBytes is where a decoded image starts to weigh on the production
// container, which has other images to hold too.
const largeImageBytes = 36_000_000

// IsLargeImage reports, from the header alone, whether decoding data takes
// enough memory that two such images should not be processed at once.
func IsLargeImage(data []byte) bool {
	meta, err := bimg.Metadata(data)
	if err != nil {
		return false
	}

	bytesPerSample := 4
	switch meta.Space {
	case "srgb", "b-w", "cmyk":
		bytesPerSample = 1
	case "rgb16", "grey16":
		bytesPerSample = 2
	}

	// Greyscale is expanded to RGB on the way to WebP.
	channels := max(meta.Channels, 3)
	if meta.Alpha {
		// Compressing transparency can take several times what the pixels do.
		channels = 8
	}
	return meta.Size.Width*meta.Size.Height*channels*bytesPerSample > largeImageBytes
}

// ProcessLossy converts the input image to WebP using the provided config.
// widths is an optional, caller-supplied list of additional smaller renditions
// to generate alongside the primary output (opt-in "variants" feature). It is
// mutually exclusive with tall-image splitting: a source taller than
// cfg.MaxHeight rejects a non-empty widths list rather than silently ignoring
// it or combining the two schemes.
func ProcessLossy(input []byte, cfg ImageConfig, isBackfill bool, widths []int) ([]ProcessedResult, error) {
	start := time.Now()
	defer func() {
		processedTotal.WithLabelValues("image").Inc()
		processDuration.WithLabelValues("image").Observe(time.Since(start).Seconds())
	}()

	if len(input) == 0 {
		return nil, errors.New("input buffer is empty")
	}

	if len(widths) > MaxVariantWidths {
		return nil, fmt.Errorf("too many variant widths requested: %d (max %d)", len(widths), MaxVariantWidths)
	}

	img := bimg.NewImage(input)
	size, err := img.Size()
	if err != nil {
		return nil, err
	}

	if len(widths) > 0 && size.Height > cfg.MaxHeight {
		return nil, fmt.Errorf("variant widths are not supported for images taller than %d (got %d): split and variants are mutually exclusive", cfg.MaxHeight, size.Height)
	}

	if isBackfill && size.Height <= cfg.MaxHeight {
		_, format, err := image.DecodeConfig(bytes.NewReader(input))
		if err == nil && format == "webp" {
			metadata, err := extractMetadata(input)
			if err == nil {
				metadata.SizeBytes = len(input)
				metadata.MimeType = "image/webp"
				var variants []ProcessedResult
				if len(widths) > 0 {
					decoded, err := decodeImage(input)
					if err != nil {
						return nil, err
					}
					defer decoded.Close()
					if variants, err = generateVariants(decoded, cfg, widths); err != nil {
						return nil, err
					}
				}
				results := append([]ProcessedResult{{Data: input, Metadata: metadata, Kind: KindOriginal}}, variants...)
				return results, nil
			}
		}
	}

	if size.Height <= cfg.MaxHeight {
		decoded, err := decodeImage(input)
		if err != nil {
			return nil, err
		}
		defer decoded.Close()

		output, err := decoded.webp(decoded.width(), cfg)
		if err != nil {
			return nil, err
		}
		variants, err := generateVariants(decoded, cfg, widths)
		if err != nil {
			return nil, err
		}
		metadata, err := extractDecodedMetadata(input, decoded)
		if err != nil {
			slog.Warn("metadata extraction failed, emitting partial metadata", "error", err)
			metadata = &Metadata{}
		}
		metadata.SizeBytes = len(output)
		if !isBackfill {
			metadata.SourceSizeBytes = len(input)
		}
		metadata.MimeType = "image/webp"
		results := append([]ProcessedResult{{Data: output, Metadata: metadata, Kind: KindOriginal}}, variants...)
		return results, nil
	}

	slog.Info("long image detected, splitting", "height", size.Height, "maxHeight", cfg.MaxHeight)
	numParts := (size.Height + cfg.MaxHeight - 1) / cfg.MaxHeight
	results := make([]ProcessedResult, numParts)

	tall, err := openTallImage(input, cfg.MaxHeight)
	if err != nil {
		return nil, fmt.Errorf("failed to open long image: %w", err)
	}
	defer tall.close()

	for n := range numParts {
		i := n
		if tall.upsideDown() {
			i = numParts - 1 - n
		}
		top := i * cfg.MaxHeight
		height := min(cfg.MaxHeight, size.Height-top)
		if tall.upsideDown() {
			top = size.Height - top - height
		}

		results[i], err = processSlice(tall, top, height, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to process slice %d: %w", i, err)
		}
		if !isBackfill {
			results[i].Metadata.SourceSizeBytes = len(input) * height / size.Height
		}
	}

	return results, nil
}

func processSlice(tall *tallImage, top, height int, cfg ImageConfig) (ProcessedResult, error) {
	slice, err := tall.slice(top, height)
	if err != nil {
		return ProcessedResult{}, fmt.Errorf("failed to extract: %w", err)
	}
	defer slice.Close()

	metadata := &Metadata{}
	thumbnail, err := slice.thumbnail(thumbnailSize)
	if err != nil {
		slog.Warn("metadata extraction failed for slice, emitting partial metadata", "top", top, "error", err)
	} else {
		metadata = describeColours(thumbnail)
		metadata.Width = slice.width()
		metadata.Height = slice.height()
	}

	output, err := slice.lastWebp(cfg)
	if err != nil {
		return ProcessedResult{}, err
	}
	metadata.FormatOrigin = tall.format
	metadata.Entropy = calculateEntropy(output)
	metadata.SizeBytes = len(output)
	metadata.MimeType = "image/webp"
	return ProcessedResult{Data: output, Metadata: metadata, Kind: KindPart}, nil
}

// generateVariants renders one smaller WebP rendition per requested width,
// skipping (with a warning, not an error) any width that would upscale the
// source rather than downscale it. Widths are resized from source, not from
// an already-encoded output, so a variant never compounds a second lossy
// re-encode on top of the primary conversion.
func generateVariants(source *decodedImage, cfg ImageConfig, widths []int) ([]ProcessedResult, error) {
	variants := make([]ProcessedResult, 0, len(widths))
	for _, w := range widths {
		if w <= 0 {
			return nil, fmt.Errorf("invalid variant width: %d", w)
		}
		if w >= source.width() {
			slog.Warn("skipping variant width: not smaller than source width", "width", w, "sourceWidth", source.width())
			continue
		}

		output, err := source.webp(w, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to generate %dw variant: %w", w, err)
		}

		metadata, err := extractMetadata(output)
		if err != nil {
			slog.Warn("metadata extraction failed for variant, emitting partial metadata", "width", w, "error", err)
			metadata = &Metadata{Width: w}
		}
		metadata.SizeBytes = len(output)
		metadata.MimeType = "image/webp"
		variants = append(variants, ProcessedResult{Data: output, Metadata: metadata, Kind: KindVariant})
	}

	return variants, nil
}
