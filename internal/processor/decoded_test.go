package processor

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"slices"
	"strings"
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

// Holding a huge image in memory gets the container OOM-killed, and killed again on
// every redelivery. Above 100 MB libvips would decode to /tmp instead, which in
// production is too small for it.
func TestDecodeImage_HoldsOnlyBoundedImages(t *testing.T) {
	InitVips(LoadConfig())
	t.Setenv("TMPDIR", "/nonexistent")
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
		{"above it in 16 bits only", encodePNG(t, image.NewGray16(image.Rect(0, 0, side, side/2+100))), 0},
		{"above it for transparency only", encodePNG(t, image.NewNRGBA(image.Rect(0, 0, side/2, side))), 0},
	} {
		before := bimg.VipsMemory().Memory
		decoded, err := decodeImage(tc.input)
		if err != nil {
			t.Fatal(err)
		}
		held := bimg.VipsMemory().Memory - before
		if tc.wantCopied == 0 && held > 1<<20 || held < tc.wantCopied {
			t.Errorf("%s: %d bytes held in memory, want %d", tc.name, held, tc.wantCopied)
		}
		// Every output has to get all the pixels, however they are held.
		if _, err := decoded.thumbnail(thumbnailSize); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
		for _, width := range []int{300, decoded.width()} {
			if _, err := decoded.webp(width, DefaultConfig); err != nil {
				t.Errorf("%s: %v", tc.name, err)
			}
		}
		decoded.Close()
		if leaked := bimg.VipsMemory().Memory - before; leaked > 1<<20 {
			t.Errorf("%s: %d bytes left after Close", tc.name, leaked)
		}
	}
}

// Such an image can't be processed in the memory there is, and trying takes the
// whole service down.
func TestProcessLossy_RejectsImagesThatDoNotFitInMemory(t *testing.T) {
	// Only the header is read, so one that lies about the size is enough.
	input := encodePNG(t, image.NewGray(image.Rect(0, 0, 1, 1)))
	header := input[12:29]
	resize := func(width, height uint32, interlaced byte) []byte {
		binary.BigEndian.PutUint32(header[4:], width)
		binary.BigEndian.PutUint32(header[8:], height)
		header[16] = interlaced
		binary.BigEndian.PutUint32(input[29:], crc32.ChecksumIEEE(header))
		return slices.Clone(input)
	}

	for name, data := range map[string][]byte{
		"planes":            resize(60000, 9000, 0),
		"interlaced source": resize(20000, 9000, 1),
		"slices":            resize(12000, 20000, 0),
	} {
		_, err := ProcessLossy(data, DefaultConfig, false, nil)
		if err == nil || !strings.Contains(err.Error(), "the limit is") {
			t.Errorf("%s: err = %v, want a memory limit error", name, err)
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
