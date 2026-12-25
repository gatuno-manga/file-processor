package processor

import (
	"bytes"
	"image"
	"image/color"
	"math/rand/v2"
	"testing"

	"golang.org/x/image/webp"
)

// Rows are converted in blocks, and colour is stored for pairs of rows and columns:
// odd sizes and block edges are where pixels would go missing.
func TestWebp_KeepsPixelsAtOddSizes(t *testing.T) {
	for _, size := range []image.Point{{1, 1}, {63, 15}, {64, 16}, {65, 17}, {101, 47}} {
		src := image.NewNRGBA(image.Rect(0, 0, size.X, size.Y))
		for y := range size.Y {
			for x := range size.X {
				src.SetNRGBA(x, y, color.NRGBA{R: uint8(60 + x), G: uint8(60 + 3*y), B: 120, A: 255})
			}
		}

		results, err := ProcessLossy(encodePNG(t, src), ImageConfig{Quality: 100, MaxHeight: 10000}, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := webp.Decode(bytes.NewReader(results[0].Data))
		if err != nil {
			t.Fatal(err)
		}
		if got.Bounds() != src.Bounds() {
			t.Fatalf("bounds %v, want %v", got.Bounds(), src.Bounds())
		}
		for y := range size.Y {
			for x := range size.X {
				if want := src.At(x, y); !similar(got.At(x, y), want, 16) {
					t.Fatalf("%v: pixel %d,%d is %v, want %v", size, x, y, got.At(x, y), want)
				}
			}
		}
	}
}

func similar(a, b color.Color, tolerance int) bool {
	ar, ag, ab, _ := a.RGBA()
	br, bg, bb, _ := b.RGBA()
	for _, d := range []int{int(ar>>8) - int(br>>8), int(ag>>8) - int(bg>>8), int(ab>>8) - int(bb>>8)} {
		if d < -tolerance || d > tolerance {
			return false
		}
	}
	return true
}

// Alpha is stored without loss, also when the image is split.
func TestWebp_KeepsTransparency(t *testing.T) {
	// The top half is opaque: libwebp converts such rows without an alpha plane.
	noisy := func(width, height int) *image.NRGBA {
		img := image.NewNRGBA(image.Rect(0, 0, width, height))
		for i := 3; i < len(img.Pix); i += 4 {
			img.Pix[i] = 255
			if i > len(img.Pix)/2 {
				img.Pix[i] = uint8(rand.IntN(4) * 85)
			}
		}
		return img
	}
	for name, tc := range map[string]struct {
		src       *image.NRGBA
		maxHeight int
	}{
		"whole": {noisy(301, 200), 10000},
		"split": {noisy(300, 201), 100},
	} {
		results, err := ProcessLossy(encodePNG(t, tc.src), ImageConfig{Quality: 80, MaxHeight: tc.maxHeight}, false, nil)
		if err != nil {
			t.Fatal(err)
		}

		top := 0
		for _, result := range results {
			decoded, err := webp.Decode(bytes.NewReader(result.Data))
			if err != nil {
				t.Fatal(err)
			}
			size := decoded.Bounds()
			got, transparent := decoded.(*image.NYCbCrA)
			for y := range size.Dy() {
				for x := range size.Dx() {
					a := uint8(255)
					if transparent {
						a = got.A[y*got.AStride+x]
					}
					if want := tc.src.NRGBAAt(x, top+y).A; a != want {
						t.Fatalf("%s: alpha at %d,%d is %d, want %d", name, x, top+y, a, want)
					}
				}
			}
			top += size.Dy()
		}
		if top != tc.src.Bounds().Dy() {
			t.Errorf("%s: %d rows, want %d", name, top, tc.src.Bounds().Dy())
		}
	}
}

// Compressing noisy transparency takes about 30 bytes per pixel, which has to fit next
// to the file the image comes from. The alpha plane is stored as it is when it doesn't.
func TestWebp_CompressesTransparencyOnlyIfItFitsInMemory(t *testing.T) {
	const width, height = 300, 200
	flat := image.NewNRGBA(image.Rect(0, 0, width, height))
	noisy := image.NewNRGBA(flat.Rect)
	for i := 3; i < len(noisy.Pix); i += 4 {
		noisy.Pix[i] = uint8(rand.IntN(4) * 85)
	}
	const left = width * height * 20

	for name, tc := range map[string]struct {
		src            image.Image
		inputSize      int
		wantCompressed bool
	}{
		"plenty left":       {noisy, 0, true},
		"enough for simple": {flat, maxImageMemory - left, true},
		"but not for noisy": {noisy, maxImageMemory - left, false},
		"nothing left":      {flat, maxImageMemory + 1, false},
	} {
		decoded, err := decodeImage(encodePNG(t, tc.src))
		if err != nil {
			t.Fatal(err)
		}
		decoded.inputSize = tc.inputSize
		output, err := decoded.webp(width, DefaultConfig)
		decoded.Close()
		if err != nil {
			t.Fatal(err)
		}

		alpha := bytes.Index(output, []byte("ALPH"))
		if alpha < 0 {
			t.Fatalf("%s: no alpha plane", name)
		}
		if compressed := output[alpha+8]&3 != 0; compressed != tc.wantCompressed {
			t.Errorf("%s: compressed = %v, want %v", name, compressed, tc.wantCompressed)
		}
	}
}
