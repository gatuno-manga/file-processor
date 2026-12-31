package processor

import (
	"bytes"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"math"
	"sync"

	"github.com/bbrks/go-blurhash"
	"github.com/cenkalti/dominantcolor"
	"github.com/corona10/goimagehash"
	"github.com/h2non/bimg"
	_ "golang.org/x/image/webp"
)

const thumbnailSize = 32

func extractMetadata(input []byte) (*Metadata, error) {
	return extractMetadataWith(input, func() (image.Image, error) {
		thumbnail, err := bimg.NewImage(input).Thumbnail(thumbnailSize)
		if err != nil {
			return nil, fmt.Errorf("failed to generate thumbnail: %w", err)
		}
		decoded, _, err := image.Decode(bytes.NewReader(thumbnail))
		if err != nil {
			return nil, fmt.Errorf("failed to decode thumbnail: %w", err)
		}
		return decoded, nil
	})
}

// extractDecodedMetadata is extractMetadata for an input that is already decoded,
// and closes decoded. JPEG and WebP still go through bimg: their loaders shrink
// while decoding, which is nearly free and keeps the hashes equal to those already
// stored.
func extractDecodedMetadata(input []byte, decoded *decodedImage) (*Metadata, error) {
	defer decoded.Close()
	switch bimg.DetermineImageType(input) {
	case bimg.JPEG, bimg.WEBP:
		// bimg decodes a rotated JPEG in full, so don't hold a second copy.
		decoded.Close()
		return extractMetadata(input)
	}
	return extractMetadataWith(input, func() (image.Image, error) {
		return decoded.thumbnail(thumbnailSize)
	})
}

func extractMetadataWith(input []byte, thumbnail func() (image.Image, error)) (*Metadata, error) {
	var wg sync.WaitGroup
	var entropy float64
	var config image.Config
	var format string
	var goErr error

	// Callers may free input as soon as this returns, on failure too.
	defer wg.Wait()
	wg.Add(1)
	go func() {
		defer wg.Done()
		entropy = calculateEntropy(input)
		config, format, goErr = image.DecodeConfig(bytes.NewReader(input))
	}()

	decoded, err := thumbnail()
	if err != nil {
		return nil, err
	}

	wg.Wait()
	if goErr != nil {
		imgMeta, _ := bimg.Metadata(input)
		config.Width = imgMeta.Size.Width
		config.Height = imgMeta.Size.Height
		format = imgMeta.Type
	}

	meta := describeColours(decoded)
	meta.Width = config.Width
	meta.Height = config.Height
	meta.FormatOrigin = format
	meta.MimeType = "image/" + format
	meta.Entropy = entropy
	return meta, nil
}

// describeColours fills in what is computed from the thumbnail.
func describeColours(thumbnail image.Image) *Metadata {
	meta := &Metadata{}

	var metaWg sync.WaitGroup
	metaWg.Add(3)

	go func() {
		defer metaWg.Done()
		meta.DominantColor = dominantcolor.Hex(dominantcolor.Find(thumbnail))
	}()

	go func() {
		defer metaWg.Done()
		hash, err := goimagehash.PerceptionHash(thumbnail)
		if err == nil {
			meta.PHash = hash.ToString()
		}
	}()

	go func() {
		defer metaWg.Done()
		bh, err := blurhash.Encode(4, 3, thumbnail)
		if err == nil {
			meta.BlurHash = bh
		}
	}()

	metaWg.Wait()
	return meta
}

func calculateEntropy(data []byte) float64 {
	if len(data) == 0 {
		return 0
	}
	var frequencies [256]int
	count := 0
	for i := 0; i < len(data); i += 4 {
		frequencies[data[i]]++
		count++
	}
	entropy := 0.0
	invCount := 1.0 / float64(count)
	for _, freq := range frequencies {
		if freq > 0 {
			p := float64(freq) * invCount
			entropy -= p * math.Log2(p)
		}
	}
	return entropy
}
