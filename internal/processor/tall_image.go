package processor

/*
#cgo pkg-config: vips
#include <string.h>
#include <vips/vips.h>

static int tall_image_open(const void *buf, size_t len, VipsImage **out) {
	VipsImage *in = vips_image_new_from_buffer(buf, len, "", "access", VIPS_ACCESS_SEQUENTIAL, NULL);
	if (!in)
		return -1;
	if (!vips_colourspace_issupported(in)) {
		*out = in;
		return 0;
	}
	int err = vips_colourspace(in, out, VIPS_INTERPRETATION_sRGB, NULL);
	g_object_unref(in);
	return err;
}

// Copies height rows, starting at top, out of in. Rows are pulled from a single
// thread, in order: the source can only be read from top to bottom.
static VipsPel *tall_image_rows(VipsImage *in, int top, int height) {
	size_t line = VIPS_IMAGE_SIZEOF_LINE(in);
	VipsPel *rows = g_try_malloc(line * height);
	if (!rows) {
		vips_error("tall_image", "out of memory for %d rows", height);
		return NULL;
	}

	VipsRegion *region = vips_region_new(in);
	int err = 0;
	for (int y = 0; y < height && !err; y += 64) {
		VipsRect strip = {0, top + y, in->Xsize, VIPS_MIN(64, height - y)};
		err = vips_region_prepare(region, &strip);
		for (int i = 0; i < strip.height && !err; i++)
			memcpy(rows + line * (y + i), VIPS_REGION_ADDR(region, 0, strip.top + i), line);
	}
	g_object_unref(region);
	if (err) {
		g_free(rows);
		return NULL;
	}
	return rows;
}

// PNG because every later step takes an encoded image. It is decoded right after,
// so it is only compressed when large: it stays in memory next to the decoded
// pixels and the WebP encoder's own copy of them. It is saved from a detached copy
// of the rows: saving straight from in makes libvips drop the read cache the next
// slice starts from.
static int tall_image_slice(VipsImage *in, int top, int height, int orientation, void **buf, size_t *len) {
	int err = -1;
	VipsImage *image = NULL, *upright = NULL;
	size_t size = VIPS_IMAGE_SIZEOF_LINE(in) * height;
	VipsPel *rows = tall_image_rows(in, top, height);
	if (rows && (image = vips_image_new_from_memory(rows, size,
			in->Xsize, height, in->Bands, in->BandFmt))) {
		image->Type = in->Type;
		vips_image_set_int(image, VIPS_META_ORIENTATION, orientation);
		err = vips_autorot(image, &upright, NULL) ||
			vips_pngsave_buffer(upright, buf, len, "compression", size > 64000000 ? 1 : 0,
				"filter", VIPS_FOREIGN_PNG_FILTER_NONE, NULL);
		g_clear_object(&upright);
		g_object_unref(image);
	}
	g_free(rows);
	vips_thread_shutdown();
	return err;
}
*/
import "C"

import (
	"bytes"
	"errors"
	"image"
	"runtime"
	"unsafe"

	"github.com/h2non/bimg"
)

// tallImage slices an image in a single top-to-bottom decode, holding one slice
// at a time. bimg opens images for random access instead, for which libvips
// writes the whole decoded image to /tmp once it is over 100 MB: a 1600x30000
// strip does not fit in the 128 MB the production container has there.
type tallImage struct {
	input       []byte
	img         *C.VipsImage
	pinner      runtime.Pinner
	format      string
	orientation int
}

func openTallImage(input []byte) (*tallImage, error) {
	t := &tallImage{input: input}
	// libvips reads from input until the last slice.
	t.pinner.Pin(&input[0])
	if C.tall_image_open(unsafe.Pointer(&input[0]), C.size_t(len(input)), &t.img) != 0 {
		t.pinner.Unpin()
		return nil, tallImageError()
	}
	t.orientation = int(C.vips_image_get_orientation(t.img))

	if _, format, err := image.DecodeConfig(bytes.NewReader(input)); err == nil {
		t.format = format
	} else {
		t.format = bimg.DetermineImageTypeName(input)
	}
	return t, nil
}

func (t *tallImage) close() {
	C.g_object_unref(C.gpointer(t.img))
	t.pinner.Unpin()
}

// upsideDown reports whether the top of the picture is at the bottom of the file.
func (t *tallImage) upsideDown() bool {
	return t.orientation == 3 || t.orientation == 4
}

// slice returns the given rows of the file as an upright PNG. Slices must be
// requested from the top of the file down. The data may be outside the Go heap:
// it is only valid until release is called.
func (t *tallImage) slice(top, height int) (data []byte, release func(), err error) {
	if t.orientation >= 5 {
		// Turned by 90 degrees, a slice needs pixels from every row of the file.
		data, err := bimg.NewImage(t.input).Process(bimg.Options{
			Type:        bimg.PNG,
			Top:         top,
			AreaWidth:   int(t.img.Xsize),
			AreaHeight:  height,
			Compression: 1,
		})
		return data, func() {}, err
	}

	var buf unsafe.Pointer
	var length C.size_t
	if C.tall_image_slice(t.img, C.int(top), C.int(height), C.int(t.orientation), &buf, &length) != 0 {
		return nil, nil, tallImageError()
	}
	return unsafe.Slice((*byte)(buf), int(length)), func() { C.g_free(C.gpointer(buf)) }, nil
}

func tallImageError() error {
	defer C.vips_error_clear()
	return errors.New(C.GoString(C.vips_error_buffer()))
}
