package processor

import (
	"bytes"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"slices"
	"testing"

	"github.com/h2non/bimg"
)

func gradient(width, height int) *image.NRGBA {
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	for y := range height {
		for x := range width {
			img.SetNRGBA(x, y, color.NRGBA{R: uint8(x * 255 / width), G: uint8(y * 255 / height), B: uint8(x * y), A: 255})
		}
	}
	return img
}

func encodePNG(t *testing.T, img image.Image) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// pHash, blurHash and dominant colour are computed from this thumbnail and already
// stored for existing images, so it must keep the pixels bimg produced.
func TestDecodedImage_ThumbnailMatchesBimg(t *testing.T) {
	for _, size := range []image.Point{{881, 1300}, {1300, 500}, {64, 64}, {33, 40}, {10, 12}} {
		input := encodePNG(t, gradient(size.X, size.Y))

		encoded, err := bimg.NewImage(input).Thumbnail(thumbnailSize)
		if err != nil {
			t.Fatal(err)
		}
		want, err := png.Decode(bytes.NewReader(encoded))
		if err != nil {
			t.Fatal(err)
		}

		decoded, err := decodeImage(input)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decoded.thumbnail(thumbnailSize)
		decoded.Close()
		if err != nil {
			t.Fatal(err)
		}

		if got.Bounds() != want.Bounds() {
			t.Errorf("%v: bounds %v, want %v", size, got.Bounds(), want.Bounds())
			continue
		}
		if !slices.Equal(rgba(got), rgba(want)) {
			t.Errorf("%v: thumbnail pixels differ from bimg's", size)
		}
	}
}

func rgba(img image.Image) []color.Color {
	var pixels []color.Color
	for y := range img.Bounds().Dy() {
		for x := range img.Bounds().Dx() {
			pixels = append(pixels, color.RGBAModel.Convert(img.At(x, y)))
		}
	}
	return pixels
}

// The WebP carries no EXIF, so the rotation has to be applied to the pixels.
func TestProcessLossy_AppliesExifOrientation(t *testing.T) {
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, gradient(120, 80), nil); err != nil {
		t.Fatal(err)
	}
	// APP1 segment with a single IFD entry: Orientation (0x0112) = 6, rotate 90 CW.
	exif := append([]byte{0xFF, 0xE1, 0, 34}, "Exif\x00\x00MM\x00*\x00\x00\x00\x08\x00\x01\x01\x12\x00\x03\x00\x00\x00\x01\x00\x06\x00\x00\x00\x00\x00\x00"...)
	input := slices.Concat(buf.Bytes()[:2], exif, buf.Bytes()[2:])

	results, err := ProcessLossy(input, DefaultConfig, false, []int{40})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []image.Point{{80, 120}, {40, 60}} {
		cfg, _, err := image.DecodeConfig(bytes.NewReader(results[i].Data))
		if err != nil {
			t.Fatal(err)
		}
		if got := (image.Point{X: cfg.Width, Y: cfg.Height}); got != want {
			t.Errorf("result %d is %v, want %v", i, got, want)
		}
	}
}

// Copying a huge image to memory gets the container OOM-killed, and killed again
// on every redelivery. libvips has to stay in charge of where those are decoded.
func TestDecodeImage_CopiesOnlyBoundedImagesToMemory(t *testing.T) {
	InitVips(LoadConfig())
	flat := func(width, height int) []byte {
		return encodePNG(t, image.NewPaletted(image.Rect(0, 0, width, height), color.Palette{color.White}))
	}
	const side = 5900 // 104 MB as RGB

	for _, tc := range []struct {
		name       string
		input      []byte
		wantCopied int64
	}{
		{"below the bound", flat(side, side/2), side * (side / 2) * 3},
		{"above the bound", flat(side, side+100), 0},
		{"above it in 16 bits only", encodePNG(t, image.NewNRGBA64(image.Rect(0, 0, side, side/2))), 0},
	} {
		before := bimg.VipsMemory().Memory
		decoded, err := decodeImage(tc.input)
		if err != nil {
			t.Fatal(err)
		}
		held := bimg.VipsMemory().Memory - before
		decoded.Close()
		if tc.wantCopied == 0 && held > 1<<20 || held < tc.wantCopied {
			t.Errorf("%s: %d bytes held in memory, want %d", tc.name, held, tc.wantCopied)
		}
		if leaked := bimg.VipsMemory().Memory - before; leaked > 1<<20 {
			t.Errorf("%s: %d bytes left after Close", tc.name, leaked)
		}
	}
}

func TestProcessLossy_ZeroQualityIsLossless(t *testing.T) {
	src := gradient(200, 150)
	results, err := ProcessLossy(encodePNG(t, src), ImageConfig{Quality: 0, MaxHeight: 10000}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := image.Decode(bytes.NewReader(results[0].Data))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rgba(got), rgba(src)) {
		t.Error("pixels changed in lossless mode")
	}
}
