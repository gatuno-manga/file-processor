package processor

/*
#cgo pkg-config: vips
#include <vips/vips.h>

// Replaces *image with next, which was derived from it.
static void fp_replace(VipsImage **image, VipsImage *next) {
	g_object_unref(*image);
	*image = next;
}

static VipsImage *fp_open(void *buf, size_t len, VipsAccess access) {
	return vips_image_new_from_buffer(buf, len, "", "access", access, NULL);
}

// The result still depends on buf when it is not copied to memory.
static int fp_decode(void *buf, size_t len, guint64 max_copy, VipsImage **out) {
	VipsImage *image = NULL, *next = NULL;

	if (!(image = fp_open(buf, len, VIPS_ACCESS_SEQUENTIAL)))
		return -1;

	guint64 size = (guint64) image->Xsize * image->Ysize *
		VIPS_MAX(image->Bands, 3) * VIPS_IMAGE_SIZEOF_ELEMENT(image);
	int rotated = vips_image_get_orientation(image) > 1;
	// Rotating reads pixels out of order, which a sequential source can't do.
	int copy = size <= max_copy && !rotated;

	if (!copy) {
		if (!(next = fp_open(buf, len, VIPS_ACCESS_RANDOM)))
			goto error;
		fp_replace(&image, next);
	}
	if (rotated) {
		if (vips_autorot(image, &next, NULL))
			goto error;
		fp_replace(&image, next);
	}
	if (vips_colourspace_issupported(image)) {
		if (vips_colourspace(image, &next, VIPS_INTERPRETATION_sRGB, NULL))
			goto error;
		fp_replace(&image, next);
	}
	if (copy) {
		if (!(next = vips_image_copy_memory(image)))
			goto error;
		fp_replace(&image, next);
	}

	*out = image;
	return 0;

error:
	g_object_unref(image);
	return -1;
}

// Resizes to width x height or, with cover, to the smallest size of the same
// proportions that covers it. An integer box shrink does most of the work, with
// the factors bimg uses.
static int fp_resize(VipsImage *in, VipsImage **out, int width, int height, int cover) {
	double x = (double) in->Xsize / width;
	double y = (double) in->Ysize / height;
	double factor = cover ? VIPS_MIN(x, y) : x;
	int box = VIPS_MAX(1, (int) (factor >= 2 ? factor * 3 / 4 : factor));
	VipsImage *boxed = NULL;

	if (vips_shrink(in, &boxed, box, box, NULL))
		return -1;
	x = (double) boxed->Xsize / width;
	y = (double) boxed->Ysize / height;
	if (cover)
		x = y = VIPS_MIN(x, y);
	int err = x >= 1 && y >= 1
		? vips_reduce(boxed, out, x, y, NULL)
		: vips_resize(boxed, out, 1 / x, "vscale", 1 / y, NULL);
	g_object_unref(boxed);
	return err;
}

static int fp_crop_centre(VipsImage *in, VipsImage **out, int width, int height) {
	return vips_extract_area(in, out,
		(in->Xsize - width + 1) / 2, (in->Ysize - height + 1) / 2, width, height, NULL);
}

static int fp_webpsave(VipsImage *in, void **buf, size_t *len, int quality, int lossless, int effort) {
	return vips_webpsave_buffer(in, buf, len,
		"strip", TRUE, "Q", quality, "lossless", lossless, "effort", effort, NULL);
}

static int fp_pngsave(VipsImage *in, void **buf, size_t *len) {
	return vips_pngsave_buffer(in, buf, len, "strip", TRUE, NULL);
}
*/
import "C"

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/png"
	"math"
	"runtime"
	"unsafe"
)

const (
	// lossyEffort takes about half the CPU time of libwebp's default of 4, for
	// files 3 to 6% larger at the same quality.
	lossyEffort    = 2
	losslessEffort = 4
)

// maxDecodedCopy is the decoded size up to which an image is copied to memory. It
// is also where libvips starts decoding to a file in /tmp, which it still does for
// larger images: a full /tmp fails one image, exhausted memory kills the service.
const maxDecodedCopy = 100 << 20

// losslessQuality is bimg's default. In lossless mode it sets the compression
// work rather than the fidelity.
const losslessQuality = 75

// decodedImage holds the upright sRGB pixels of an image, so that several
// outputs can be derived from a single decode, which bimg does not support.
type decodedImage struct {
	img *C.VipsImage
	// input stays pinned because libvips may only decode it when pixels are needed.
	input runtime.Pinner
}

// decodeImage decodes input. The caller must Close the result.
func decodeImage(input []byte) (*decodedImage, error) {
	defer C.vips_thread_shutdown()

	d := &decodedImage{}
	d.input.Pin(&input[0])
	if C.fp_decode(unsafe.Pointer(&input[0]), C.size_t(len(input)), maxDecodedCopy, &d.img) != 0 {
		d.input.Unpin()
		return nil, vipsError("decode image")
	}
	return d, nil
}

// Close releases the pixels. Closing twice is safe.
func (d *decodedImage) Close() {
	if d.img == nil {
		return
	}
	C.g_object_unref(C.gpointer(d.img))
	d.img = nil
	d.input.Unpin()
}

func (d *decodedImage) width() int  { return int(d.img.Xsize) }
func (d *decodedImage) height() int { return int(d.img.Ysize) }

// webp encodes the image, scaled down to width.
func (d *decodedImage) webp(width int, cfg ImageConfig) ([]byte, error) {
	defer C.vips_thread_shutdown()

	img := d.img
	if width != d.width() {
		height := max(1, int(math.Round(float64(d.height())*float64(width)/float64(d.width()))))
		if C.fp_resize(d.img, &img, C.int(width), C.int(height), 0) != 0 {
			return nil, vipsError("resize image")
		}
		defer C.g_object_unref(C.gpointer(img))
	}

	quality, lossless, effort := cfg.Quality, 0, lossyEffort
	if quality <= 0 {
		quality, lossless, effort = losslessQuality, 1, losslessEffort
	}

	var buf unsafe.Pointer
	var size C.size_t
	if C.fp_webpsave(img, &buf, &size, C.int(quality), C.int(lossless), C.int(effort)) != 0 {
		return nil, vipsError("encode webp")
	}
	defer C.g_free(C.gpointer(buf))
	return C.GoBytes(buf, C.int(size)), nil
}

// thumbnail returns the centre of the image as a square of up to size pixels,
// matching bimg.Image.Thumbnail so that the hashes computed from it do too.
func (d *decodedImage) thumbnail(size int) (image.Image, error) {
	defer C.vips_thread_shutdown()

	img := d.img
	if d.width() >= size || d.height() >= size {
		var resized *C.VipsImage
		if C.fp_resize(d.img, &resized, C.int(size), C.int(size), 1) != 0 {
			return nil, vipsError("resize thumbnail")
		}
		defer C.g_object_unref(C.gpointer(resized))

		width, height := min(int(resized.Xsize), size), min(int(resized.Ysize), size)
		if C.fp_crop_centre(resized, &img, C.int(width), C.int(height)) != 0 {
			return nil, vipsError("crop thumbnail")
		}
		defer C.g_object_unref(C.gpointer(img))
	}

	var buf unsafe.Pointer
	var length C.size_t
	if C.fp_pngsave(img, &buf, &length) != 0 {
		return nil, vipsError("encode thumbnail")
	}
	defer C.g_free(C.gpointer(buf))
	return png.Decode(bytes.NewReader(C.GoBytes(buf, C.int(length))))
}

func vipsError(action string) error {
	defer C.vips_error_clear()
	return fmt.Errorf("failed to %s: %w", action, errors.New(C.GoString(C.vips_error_buffer())))
}
