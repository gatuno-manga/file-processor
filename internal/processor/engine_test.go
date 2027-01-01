package processor

import (
	"bytes"
	"encoding/base64"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/image/tiff"
)

// syntheticPageJPEG builds a deterministic JPEG with the proportions of a
// scanned manga page (half of 1762x2600). test-images/ is not versioned, so
// tests cannot depend on it. The pixel noise is deliberate: it keeps the image
// from compressing to almost nothing, so encoded size still shrinks with
// dimensions the way a real scan does, which the variant tests assert.
func syntheticPageJPEG(t *testing.T) []byte {
	t.Helper()
	const width, height = 881, 1300
	rng := rand.New(rand.NewPCG(1, 2))
	src := image.NewGray(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			gradient := (x*255/width + y*255/height) / 2
			src.SetGray(x, y, color.Gray{Y: uint8((gradient + rng.IntN(128)) / 2)})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, src, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatalf("failed to encode synthetic JPEG: %v", err)
	}
	return buf.Bytes()
}

// A minimal 1x1 transparent GIF image
const minimalGif = "R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7"

func TestProcess(t *testing.T) {
	InitVips(LoadConfig())

	input, err := base64.StdEncoding.DecodeString(minimalGif)
	if err != nil {
		t.Fatalf("Failed to decode base64 GIF: %v", err)
	}

	results, err := Process(input)
	if err != nil {
		t.Fatalf("Process failed: %v", err)
	}

	if len(results) == 0 {
		t.Fatal("Results are empty")
	}

	output := results[0].Data
	metadata := results[0].Metadata

	if len(output) == 0 {
		t.Fatal("Output buffer is empty")
	}

	if metadata == nil {
		t.Fatal("Metadata is nil")
	}

	if metadata.FormatOrigin != "gif" {
		t.Errorf("Expected FormatOrigin 'gif', but got '%s'", metadata.FormatOrigin)
	}
}

func TestProcess_EmptyInput(t *testing.T) {
	_, err := Process(nil)
	if err == nil {
		t.Fatal("Expected error for nil input, but got none")
	}
}

// TestProcessLossy_MetadataForFormatGoCannotDecode covers a TIFF input: libvips
// decodes it, but Go has no decoder registered for it. Without a pHash the API
// keeps selecting the image for reprocessing.
func TestProcessLossy_MetadataForFormatGoCannotDecode(t *testing.T) {
	InitVips(LoadConfig())

	src := image.NewRGBA(image.Rect(0, 0, 8, 8))
	for y := 0; y < 8; y++ {
		for x := 0; x < 8; x++ {
			src.Set(x, y, color.RGBA{R: 200, G: 100, B: 50, A: 255})
		}
	}

	var buf bytes.Buffer
	if err := tiff.Encode(&buf, src, nil); err != nil {
		t.Fatalf("failed to encode synthetic TIFF: %v", err)
	}

	results, err := ProcessLossy(buf.Bytes(), DefaultConfig, false, nil)
	if err != nil {
		t.Fatalf("ProcessLossy failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	meta := results[0].Metadata
	if meta.Width != 8 || meta.Height != 8 || meta.FormatOrigin != "tiff" || meta.PHash == "" || meta.BlurHash == "" {
		t.Errorf("incomplete metadata: %+v", *meta)
	}
	if meta.MimeType != "image/webp" {
		t.Errorf("expected MimeType 'image/webp', got %q", meta.MimeType)
	}
	if meta.SizeBytes != len(results[0].Data) {
		t.Errorf("expected SizeBytes %d, got %d", len(results[0].Data), meta.SizeBytes)
	}
}

// TestProcessLossy_SplitsTallImage covers C3: a source taller than MaxHeight
// must be split into correctly cropped vertical slices (using AreaWidth /
// AreaHeight, not the resize-only Width / Height fields), not resized as a
// whole and not corrupted on the first slice.
func TestProcessLossy_SplitsTallImage(t *testing.T) {
	InitVips(LoadConfig())

	const width, height = 100, 250
	red := color.RGBA{R: 255, G: 0, B: 0, A: 255}
	green := color.RGBA{R: 0, G: 255, B: 0, A: 255}
	blue := color.RGBA{R: 0, G: 0, B: 255, A: 255}

	src := image.NewRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		var c color.RGBA
		switch {
		case y < 100:
			c = red
		case y < 200:
			c = green
		default:
			c = blue
		}
		for x := 0; x < width; x++ {
			src.Set(x, y, c)
		}
	}

	var buf bytes.Buffer
	if err := png.Encode(&buf, src); err != nil {
		t.Fatalf("failed to encode synthetic PNG: %v", err)
	}

	cfg := ImageConfig{Quality: 80, MaxHeight: 100}
	results, err := ProcessLossy(buf.Bytes(), cfg, false, nil)
	if err != nil {
		t.Fatalf("ProcessLossy failed: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}

	wantDims := [][2]int{{100, 100}, {100, 100}, {100, 50}}
	wantDominant := []color.RGBA{red, green, blue}

	for i, res := range results {
		decoded, _, err := image.Decode(bytes.NewReader(res.Data))
		if err != nil {
			t.Fatalf("slice %d: failed to decode output: %v", i, err)
		}

		bounds := decoded.Bounds()
		gotW, gotH := bounds.Dx(), bounds.Dy()
		if gotW != wantDims[i][0] || gotH != wantDims[i][1] {
			t.Errorf("slice %d: expected dimensions %dx%d, got %dx%d", i, wantDims[i][0], wantDims[i][1], gotW, gotH)
		}

		// Sample the center pixel; a genuine crop keeps each slice's band a
		// solid color, while the pre-fix bug (Width/Height instead of
		// AreaWidth/AreaHeight) resized the whole source into slice 0,
		// blending bands together and misplacing them in later slices.
		cx, cy := bounds.Min.X+gotW/2, bounds.Min.Y+gotH/2
		r, g, b, _ := decoded.At(cx, cy).RGBA()
		r8, g8, b8 := uint8(r>>8), uint8(g>>8), uint8(b>>8)

		want := wantDominant[i]
		switch {
		case want == red && !(r8 > g8+40 && r8 > b8+40):
			t.Errorf("slice %d: expected dominant red at center, got rgb(%d,%d,%d)", i, r8, g8, b8)
		case want == green && !(g8 > r8+40 && g8 > b8+40):
			t.Errorf("slice %d: expected dominant green at center, got rgb(%d,%d,%d)", i, r8, g8, b8)
		case want == blue && !(b8 > r8+40 && b8 > g8+40):
			t.Errorf("slice %d: expected dominant blue at center, got rgb(%d,%d,%d)", i, r8, g8, b8)
		}

		if res.Metadata == nil {
			t.Errorf("slice %d: expected non-nil Metadata", i)
		}
	}
}

// The production container has 128 MB of /tmp, and libvips writes any image it
// opens for random access there once it is over 100 MB decoded.
func TestProcessLossy_SplitsVeryTallImageWithoutTempFiles(t *testing.T) {
	InitVips(LoadConfig())
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))

	src := image.NewPaletted(image.Rect(0, 0, 1024, 40000), color.Palette{color.White, color.NRGBA{R: 255, A: 255}})
	var buf bytes.Buffer
	if err := png.Encode(&buf, src); err != nil {
		t.Fatal(err)
	}

	results, err := ProcessLossy(buf.Bytes(), DefaultConfig, false, nil)
	if err != nil {
		t.Fatalf("ProcessLossy failed: %v", err)
	}
	if len(results) != 4 {
		t.Errorf("expected 4 parts, got %d", len(results))
	}
}

// tallBandsJPEG is 100x250 as stored: red, green and blue bands, with a white
// block on the left of the red one, and the given EXIF orientation.
func tallBandsJPEG(t *testing.T, orientation byte) []byte {
	t.Helper()
	src := image.NewRGBA(image.Rect(0, 0, 100, 250))
	for y := range 250 {
		for x := range 100 {
			c := []color.RGBA{{R: 255, A: 255}, {G: 255, A: 255}, {B: 255, A: 255}}[min(y/100, 2)]
			if y < 50 && x < 50 {
				c = color.RGBA{255, 255, 255, 255}
			}
			src.Set(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, src, &jpeg.Options{Quality: 95}); err != nil {
		t.Fatal(err)
	}
	exif := []byte("\xff\xe1\x00\x22Exif\x00\x00MM\x00\x2a\x00\x00\x00\x08\x00\x01\x01\x12\x00\x03\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00")
	exif[29] = orientation
	return slices.Concat(buf.Bytes()[:2], exif, buf.Bytes()[2:])
}

// Slices are read from the top of the file down, but must come out as the parts
// of the upright picture, first one on top.
func TestProcessLossy_SplitsTallImageUpright(t *testing.T) {
	InitVips(LoadConfig())

	type point struct{ part, x, y int }
	for _, tc := range []struct {
		name        string
		orientation byte
		white, red  point
		wantBlueTop bool
	}{
		{"upright", 1, point{0, 10, 10}, point{0, 90, 10}, false},
		{"mirrored", 2, point{0, 90, 10}, point{0, 10, 10}, false},
		{"rotated 180", 3, point{2, 90, 40}, point{2, 10, 40}, true},
		{"flipped", 4, point{2, 10, 40}, point{2, 90, 40}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ImageConfig{Quality: 90, MaxHeight: 100}
			results, err := ProcessLossy(tallBandsJPEG(t, tc.orientation), cfg, false, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 3 {
				t.Fatalf("expected 3 parts, got %d", len(results))
			}

			at := func(p point) color.RGBA {
				img, _, err := image.Decode(bytes.NewReader(results[p.part].Data))
				if err != nil {
					t.Fatal(err)
				}
				return color.RGBAModel.Convert(img.At(p.x, p.y)).(color.RGBA)
			}
			if c := at(tc.white); c.R < 200 || c.G < 200 || c.B < 200 {
				t.Errorf("expected white at %+v, got %v", tc.white, c)
			}
			if c := at(tc.red); c.R < 200 || c.G > 60 || c.B > 60 {
				t.Errorf("expected red at %+v, got %v", tc.red, c)
			}
			if c := at(point{0, 50, 5}); (c.B > 200 && c.R < 60) != tc.wantBlueTop {
				t.Errorf("unexpected color at the top of the picture: %v", c)
			}
			for i, height := range []int{100, 100, 50} {
				m := results[i].Metadata
				if m.Width != 100 || m.Height != height || m.FormatOrigin != "jpeg" || m.PHash == "" {
					t.Errorf("part %d: unexpected metadata %+v", i, *m)
				}
			}
		})
	}
}

// TestProcessLossy_GeneratesVariants covers the opt-in multi-resolution
// variants feature (.planning/research/IMPACT-multi-resolution-variants.md):
// requested widths must each produce a correctly-sized, aspect-ratio-preserving
// WebP rendition, tagged KindVariant, alongside the untouched KindOriginal
// primary output.
func TestProcessLossy_GeneratesVariants(t *testing.T) {
	InitVips(LoadConfig())

	input := syntheticPageJPEG(t)
	origCfg, _, err := image.DecodeConfig(bytes.NewReader(input))
	if err != nil {
		t.Fatalf("failed to read source dimensions: %v", err)
	}

	cfg := ImageConfig{Quality: 80, MaxHeight: 10000}
	widths := []int{600, 300}
	results, err := ProcessLossy(input, cfg, false, widths)
	if err != nil {
		t.Fatalf("ProcessLossy failed: %v", err)
	}
	if len(results) != len(widths)+1 {
		t.Fatalf("expected %d results (1 original + %d variants), got %d", len(widths)+1, len(widths), len(results))
	}

	if results[0].Kind != KindOriginal {
		t.Errorf("expected first result Kind=%q, got %q", KindOriginal, results[0].Kind)
	}

	prevSize := len(results[0].Data)
	for i, w := range widths {
		variant := results[i+1]
		if variant.Kind != KindVariant {
			t.Errorf("variant %d (width %d): expected Kind=%q, got %q", i, w, KindVariant, variant.Kind)
		}

		decoded, _, err := image.Decode(bytes.NewReader(variant.Data))
		if err != nil {
			t.Fatalf("variant %d (width %d): failed to decode output: %v", i, w, err)
		}
		bounds := decoded.Bounds()
		if gotW := bounds.Dx(); gotW != w {
			t.Errorf("variant %d: expected width %d, got %d", i, w, gotW)
		}

		wantH := int(float64(w) * float64(origCfg.Height) / float64(origCfg.Width))
		if gotH := bounds.Dy(); gotH < wantH-2 || gotH > wantH+2 {
			t.Errorf("variant %d: expected height ~%d (aspect ratio preserved), got %d", i, wantH, gotH)
		}

		if variant.Metadata == nil {
			t.Fatalf("variant %d: expected non-nil Metadata", i)
		}
		if variant.Metadata.Width != w {
			t.Errorf("variant %d: expected Metadata.Width %d, got %d", i, w, variant.Metadata.Width)
		}
		if variant.Metadata.SizeBytes != len(variant.Data) {
			t.Errorf("variant %d: expected SizeBytes %d, got %d", i, len(variant.Data), variant.Metadata.SizeBytes)
		}

		// Each smaller rendition must be a genuinely smaller payload than the
		// one before it — guards against generateVariants silently returning
		// an unscaled copy of the source.
		if len(variant.Data) >= prevSize {
			t.Errorf("variant %d: expected byte size smaller than the previous rendition (%d bytes), got %d bytes", i, prevSize, len(variant.Data))
		}
		prevSize = len(variant.Data)
	}
}

// TestProcessLossy_SkipsUpscalingVariant covers the "must not upscale" rule
// from the impact study: a requested width at or above the source width is
// skipped (with a warning), not enlarged.
func TestProcessLossy_SkipsUpscalingVariant(t *testing.T) {
	InitVips(LoadConfig())

	input := syntheticPageJPEG(t)
	origCfg, _, err := image.DecodeConfig(bytes.NewReader(input))
	if err != nil {
		t.Fatalf("failed to read source dimensions: %v", err)
	}

	results, err := ProcessLossy(input, DefaultConfig, false, []int{origCfg.Width + 500})
	if err != nil {
		t.Fatalf("ProcessLossy failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected the upscaling width to be skipped, leaving only the original; got %d results", len(results))
	}
	if results[0].Kind != KindOriginal {
		t.Errorf("expected the sole result to be the original, got Kind=%q", results[0].Kind)
	}
}

// TestProcessLossy_RejectsTooManyVariantWidths guards the caller-facing safety
// cap: widths are attacker/bug-controlled input from the Kafka event or gRPC
// request, so an oversized list must fail loudly rather than be silently
// truncated or accepted.
func TestProcessLossy_RejectsTooManyVariantWidths(t *testing.T) {
	InitVips(LoadConfig())

	input, err := base64.StdEncoding.DecodeString(minimalGif)
	if err != nil {
		t.Fatalf("failed to decode base64 GIF: %v", err)
	}

	widths := make([]int, MaxVariantWidths+1)
	for i := range widths {
		widths[i] = 10 * (i + 1)
	}

	_, err = ProcessLossy(input, DefaultConfig, false, widths)
	if err == nil {
		t.Fatal("expected an error when requesting more than MaxVariantWidths widths")
	}
}

// TestProcessLossy_RejectsVariantsForSplitEligibleImage covers the confirmed
// v1 scope decision: tall-image splitting and multi-resolution variants are
// mutually exclusive, enforced explicitly (an error) rather than silently
// ignoring one or combining the two naming schemes.
func TestProcessLossy_RejectsVariantsForSplitEligibleImage(t *testing.T) {
	InitVips(LoadConfig())

	const width, height = 100, 250
	src := image.NewRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			src.Set(x, y, color.RGBA{R: 255, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, src); err != nil {
		t.Fatalf("failed to encode synthetic PNG: %v", err)
	}

	cfg := ImageConfig{Quality: 80, MaxHeight: 100}
	_, err := ProcessLossy(buf.Bytes(), cfg, false, []int{50})
	if err == nil {
		t.Fatal("expected an error when requesting variants for a split-eligible (tall) image")
	}
}

// TestProcessLossy_BackfillGeneratesVariantsWithoutReencode covers the
// confirmed backfill requirement: for the 600GB backlog, the already-compressed
// WebP original must be returned byte-identical (no re-encode), while variants
// are still generated from it.
func TestProcessLossy_BackfillGeneratesVariantsWithoutReencode(t *testing.T) {
	InitVips(LoadConfig())

	jpg := syntheticPageJPEG(t)
	cfg := ImageConfig{Quality: 80, MaxHeight: 10000}

	converted, err := ProcessLossy(jpg, cfg, false, nil)
	if err != nil {
		t.Fatalf("failed to produce a WebP fixture: %v", err)
	}
	if len(converted) != 1 {
		t.Fatalf("expected 1 result producing the WebP fixture, got %d", len(converted))
	}
	webp := converted[0].Data

	results, err := ProcessLossy(webp, cfg, true, []int{400})
	if err != nil {
		t.Fatalf("ProcessLossy (backfill) failed: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 1 original + 1 variant, got %d", len(results))
	}

	if !bytes.Equal(results[0].Data, webp) {
		t.Error("expected the backfilled original to be returned byte-identical (no re-encode)")
	}
	if results[0].Kind != KindOriginal {
		t.Errorf("expected Kind=%q, got %q", KindOriginal, results[0].Kind)
	}

	if results[1].Kind != KindVariant {
		t.Errorf("expected Kind=%q, got %q", KindVariant, results[1].Kind)
	}
	if len(results[1].Data) >= len(webp) {
		t.Error("expected the variant to be a smaller payload than the backfilled original")
	}
}

// The size of the source shows a compression that our own encoding hides, so it
// must never be the size of our own output.
func TestProcessLossy_SourceSize(t *testing.T) {
	InitVips(LoadConfig())

	jpg := syntheticPageJPEG(t)
	whole := ImageConfig{Quality: 80, MaxHeight: 10000}

	results, err := ProcessLossy(jpg, whole, false, []int{400})
	if err != nil {
		t.Fatalf("ProcessLossy failed: %v", err)
	}
	if got := results[0].Metadata.SourceSizeBytes; got != len(jpg) {
		t.Errorf("original: expected the size of the received file, %d, got %d", len(jpg), got)
	}
	if got := results[1].Metadata.SourceSizeBytes; got != 0 {
		t.Errorf("variant: expected no source size, got %d", got)
	}

	backfills := []struct {
		name      string
		input     []byte
		maxHeight int
	}{
		{"kept as it is", results[0].Data, 10000},
		{"encoded again", jpg, 10000},
		{"split", jpg, 500},
	}
	for _, backfill := range backfills {
		stored, err := ProcessLossy(backfill.input, ImageConfig{Quality: 80, MaxHeight: backfill.maxHeight}, true, nil)
		if err != nil {
			t.Fatalf("backfill %s: ProcessLossy failed: %v", backfill.name, err)
		}
		for i, result := range stored {
			if got := result.Metadata.SourceSizeBytes; got != 0 {
				t.Errorf("backfill %s, result %d: expected no source size, got %d", backfill.name, i, got)
			}
		}
	}

	parts, err := ProcessLossy(jpg, ImageConfig{Quality: 80, MaxHeight: 500}, false, nil)
	if err != nil {
		t.Fatalf("ProcessLossy (split) failed: %v", err)
	}
	if len(parts) < 2 {
		t.Fatalf("expected a split image, got %d part", len(parts))
	}
	total, height := 0, 0
	for _, part := range parts {
		total += part.Metadata.SourceSizeBytes
		height += part.Metadata.Height
	}
	for i, part := range parts {
		want := len(jpg) * part.Metadata.Height / height
		if part.Metadata.SourceSizeBytes != want {
			t.Errorf("part %d: expected %d bytes for its height, got %d", i, want, part.Metadata.SourceSizeBytes)
		}
	}
	if total > len(jpg) || total < len(jpg)-len(parts) {
		t.Errorf("expected the parts to add up to %d bytes, got %d", len(jpg), total)
	}
}

// Memory follows decoded bytes, not pixels: 16-bit samples take twice the room.
func TestIsLargeImage(t *testing.T) {
	encode := func(img image.Image) []byte {
		var buf bytes.Buffer
		if err := png.Encode(&buf, img); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	r := image.Rect(0, 0, 2600, 2600)

	for name, tc := range map[string]struct {
		data []byte
		want bool
	}{
		"8-bit":       {encode(image.NewGray(r)), false},
		"16-bit":      {encode(image.NewGray16(r)), true},
		"transparent": {encode(image.NewNRGBA(r)), true},
		"not image":   {[]byte("nope"), false},
	} {
		if got := IsLargeImage(tc.data); got != tc.want {
			t.Errorf("%s: IsLargeImage = %v, want %v", name, got, tc.want)
		}
	}
}
