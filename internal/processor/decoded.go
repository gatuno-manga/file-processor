package processor

/*
#cgo pkg-config: vips
#include <string.h>
#include <vips/vips.h>

// Replaces *image with next, which was derived from it.
static void fp_replace(VipsImage **image, VipsImage *next) {
	g_object_unref(*image);
	*image = next;
}

static VipsImage *fp_open(void *buf, size_t len, VipsAccess access) {
	return vips_image_new_from_buffer(buf, len, "", "access", access, NULL);
}

// Memory the loader itself needs to deliver rows in order: nothing for formats that
// are stored that way, the whole image for the others.
static guint64 fp_loader_memory(VipsImage *image) {
	guint64 pixels = (guint64) image->Xsize * image->Ysize;
	const char *loader = "", *subsampling = "";
	int jpeg, in_order;

	if (vips_image_get_typeof(image, VIPS_META_LOADER))
		vips_image_get_string(image, VIPS_META_LOADER, &loader);
	jpeg = vips_isprefix("jpegload", loader);
	in_order = jpeg || vips_isprefix("pngload", loader) || vips_isprefix("tiffload", loader);
	if (in_order && !vips_image_get_typeof(image, "interlaced"))
		return 0;
	// Two frames and a copy of them, not all of it at once: as measured.
	if (vips_isprefix("webpload", loader))
		return pixels * VIPS_IMAGE_SIZEOF_PEL(image) * 5 / 2;
	if (!jpeg)
		return pixels * VIPS_IMAGE_SIZEOF_PEL(image);

	// A progressive JPEG is held as 16-bit coefficients.
	if (vips_image_get_typeof(image, "jpeg-chroma-subsample"))
		vips_image_get_string(image, "jpeg-chroma-subsample", &subsampling);
	return strcmp(subsampling, "4:2:0") == 0 ? pixels * 3 : pixels * 2 * image->Bands;
}

// The result still depends on buf when it is not copied to memory. If sequential is
// set, its pixels can only be read once, from top to bottom.
static int fp_decode(void *buf, size_t len, guint64 max_copy, guint64 max_alpha_copy,
	VipsImage **out, int *sequential) {
	VipsImage *image = NULL, *next = NULL;

	if (!(image = fp_open(buf, len, VIPS_ACCESS_SEQUENTIAL)))
		return -1;

	guint64 size = (guint64) image->Xsize * image->Ysize *
		VIPS_MAX(image->Bands, 3) * VIPS_IMAGE_SIZEOF_ELEMENT(image);
	int rotated = vips_image_get_orientation(image) > 1;
	// Rotating reads pixels out of order, which a sequential source can't do.
	int copy = size <= (vips_image_hasalpha(image) ? max_alpha_copy : max_copy) && !rotated;

	*sequential = !copy && !rotated;
	if (rotated) {
		if (!(next = fp_open(buf, len, VIPS_ACCESS_RANDOM)))
			goto error;
		fp_replace(&image, next);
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

static int fp_webpsave_lossless(VipsImage *in, void **buf, size_t *len, int quality, int effort) {
	return vips_webpsave_buffer(in, buf, len,
		"strip", TRUE, "Q", quality, "lossless", TRUE, "effort", effort, NULL);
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
	// maxDecodedCopy is the decoded size up to which an image is copied to memory.
	// Larger ones are decoded again for each output, a few rows at a time.
	maxDecodedCopy = 100 << 20
	// maxDecodedAlphaCopy is lower because encoding transparency needs the memory.
	maxDecodedAlphaCopy = 36 << 20
	// maxImageMemory bounds what an image may need, its file included. Past it, the
	// production container would be killed, and killed again on every redelivery.
	maxImageMemory = 400 << 20
)

const (
	// losslessQuality is bimg's default. In lossless mode it sets the compression
	// work rather than the fidelity.
	losslessQuality = 75
	losslessEffort  = 4
)

// decodedImage holds the upright sRGB pixels of an image, so that several
// outputs can be derived from a single decode, which bimg does not support.
type decodedImage struct {
	img *C.VipsImage
	// data stays pinned because libvips may only decode it when pixels are needed.
	data   []byte
	pinner runtime.Pinner
	// sequential images have to be opened again for every output.
	sequential bool
	inputSize  int
}

// decodeImage decodes input. The caller must Close the result.
func decodeImage(input []byte) (*decodedImage, error) {
	defer C.vips_thread_shutdown()

	d := &decodedImage{data: input, inputSize: len(input)}
	d.pinner.Pin(&input[0])

	header := C.fp_open(unsafe.Pointer(&input[0]), C.size_t(len(input)), C.VIPS_ACCESS_SEQUENTIAL)
	if header == nil {
		d.pinner.Unpin()
		return nil, vipsError("open image")
	}
	err := checkMemory(header, input, planesSize(header, int(header.Ysize)))
	C.g_object_unref(C.gpointer(header))
	if err == nil {
		d.img, d.sequential, err = d.open()
	}
	if err != nil {
		d.pinner.Unpin()
		return nil, err
	}
	return d, nil
}

func (d *decodedImage) open() (img *C.VipsImage, sequential bool, err error) {
	var seq C.int
	if C.fp_decode(unsafe.Pointer(&d.data[0]), C.size_t(len(d.data)), maxDecodedCopy, maxDecodedAlphaCopy, &img, &seq) != 0 {
		return nil, false, vipsError("decode image")
	}
	return img, seq != 0, nil
}

// pixels returns an image to read one output from, to be unreferenced after that.
func (d *decodedImage) pixels() (*C.VipsImage, error) {
	if d.sequential {
		img, _, err := d.open()
		return img, err
	}
	C.g_object_ref(C.gpointer(d.img))
	return d.img, nil
}

// checkMemory rejects an image that needs more memory than there is to be loaded
// from input and processed in the given number of bytes.
func checkMemory(img *C.VipsImage, input []byte, processing uint64) error {
	if need := uint64(len(input)) + uint64(C.fp_loader_memory(img)) + processing; need > maxImageMemory {
		return fmt.Errorf("image of %dx%d needs %d MB to process, the limit is %d MB", img.Xsize, img.Ysize, need>>20, maxImageMemory>>20)
	}
	return nil
}

// Close releases the pixels. Closing twice is safe.
func (d *decodedImage) Close() {
	if d.img == nil {
		return
	}
	C.g_object_unref(C.gpointer(d.img))
	d.img = nil
	d.pinner.Unpin()
}

func (d *decodedImage) width() int  { return int(d.img.Xsize) }
func (d *decodedImage) height() int { return int(d.img.Ysize) }

// webp encodes the image, scaled down to width.
func (d *decodedImage) webp(width int, cfg ImageConfig) ([]byte, error) {
	defer C.vips_thread_shutdown()

	img, err := d.pixels()
	if err != nil {
		return nil, err
	}
	if width != d.width() {
		height := max(1, int(math.Round(float64(d.height())*float64(width)/float64(d.width()))))
		var resized *C.VipsImage
		failed := C.fp_resize(img, &resized, C.int(width), C.int(height), 0) != 0
		C.g_object_unref(C.gpointer(img))
		if failed {
			return nil, vipsError("resize image")
		}
		img = resized
	}
	return encodeWebp(img, cfg, d.inputSize)
}

// lastWebp is webp at full size, and closes the image as soon as its pixels are
// read: encoding them takes a lot of memory too.
func (d *decodedImage) lastWebp(cfg ImageConfig) ([]byte, error) {
	defer C.vips_thread_shutdown()
	defer d.pinner.Unpin()

	img := d.img
	d.img = nil
	return encodeWebp(img, cfg, d.inputSize)
}

// encodeWebp takes over the caller's reference to img.
func encodeWebp(img *C.VipsImage, cfg ImageConfig, inputSize int) ([]byte, error) {
	if cfg.Quality > 0 {
		planes, err := importPlanes(img)
		C.g_object_unref(C.gpointer(img))
		if err != nil {
			return nil, err
		}
		defer planes.free()
		return planes.webp(cfg.Quality, inputSize)
	}
	defer C.g_object_unref(C.gpointer(img))

	var buf unsafe.Pointer
	var size C.size_t
	if C.fp_webpsave_lossless(img, &buf, &size, losslessQuality, losslessEffort) != 0 {
		return nil, vipsError("encode webp")
	}
	defer C.g_free(C.gpointer(buf))
	return C.GoBytes(buf, C.int(size)), nil
}

// thumbnail returns the centre of the image as a square of up to size pixels,
// matching bimg.Image.Thumbnail so that the hashes computed from it do too.
func (d *decodedImage) thumbnail(size int) (image.Image, error) {
	defer C.vips_thread_shutdown()

	img, err := d.pixels()
	if err != nil {
		return nil, err
	}
	defer func() { C.g_object_unref(C.gpointer(img)) }()

	if d.width() >= size || d.height() >= size {
		var resized, cropped *C.VipsImage
		if C.fp_resize(img, &resized, C.int(size), C.int(size), 1) != 0 {
			return nil, vipsError("resize thumbnail")
		}
		defer C.g_object_unref(C.gpointer(resized))

		width, height := min(int(resized.Xsize), size), min(int(resized.Ysize), size)
		if C.fp_crop_centre(resized, &cropped, C.int(width), C.int(height)) != 0 {
			return nil, vipsError("crop thumbnail")
		}
		C.g_object_unref(C.gpointer(img))
		img = cropped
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
