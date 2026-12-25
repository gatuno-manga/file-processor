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

static void tall_image_free_rows(VipsImage *image, gpointer rows) {
	g_free(rows);
}

// The slice is detached from in: reading straight from in makes libvips drop the
// read cache the next slice starts from.
static int tall_image_slice(VipsImage *in, int top, int height, int orientation, VipsImage **out) {
	VipsPel *rows = tall_image_rows(in, top, height);
	if (!rows)
		return -1;

	VipsImage *image = vips_image_new_from_memory(rows, VIPS_IMAGE_SIZEOF_LINE(in) * height,
		in->Xsize, height, in->Bands, in->BandFmt);
	if (!image) {
		g_free(rows);
		return -1;
	}
	g_signal_connect(image, "postclose", G_CALLBACK(tall_image_free_rows), rows);
	image->Type = in->Type;
	vips_image_set_int(image, VIPS_META_ORIENTATION, orientation);
	int err = vips_autorot(image, out, NULL);
	g_object_unref(image);
	return err;
}
*/
import "C"

import (
	"bytes"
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

func openTallImage(input []byte, sliceHeight int) (*tallImage, error) {
	t := &tallImage{input: input}
	// libvips reads from input until the last slice.
	t.pinner.Pin(&input[0])
	if C.tall_image_open(unsafe.Pointer(&input[0]), C.size_t(len(input)), &t.img) != 0 {
		t.pinner.Unpin()
		return nil, vipsError("open image")
	}
	t.orientation = int(C.vips_image_get_orientation(t.img))

	rows := min(sliceHeight, int(t.img.Ysize))
	slice := uint64(t.img.Xsize)*uint64(rows)*uint64(t.img.Bands) + planesSize(t.img, rows)
	if err := checkMemory(t.img, input, slice); err != nil {
		t.close()
		return nil, err
	}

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

// slice returns the given rows of the file, upright. Slices must be requested from
// the top of the file down. The caller must Close the result.
func (t *tallImage) slice(top, height int) (*decodedImage, error) {
	defer C.vips_thread_shutdown()

	if t.orientation >= 5 {
		// Turned by 90 degrees, a slice needs pixels from every row of the file.
		data, err := bimg.NewImage(t.input).Process(bimg.Options{
			Type:        bimg.PNG,
			Top:         top,
			AreaWidth:   int(t.img.Xsize),
			AreaHeight:  height,
			Compression: 1,
		})
		if err != nil {
			return nil, err
		}
		return decodeImage(data)
	}

	slice := &decodedImage{inputSize: len(t.input)}
	if C.tall_image_slice(t.img, C.int(top), C.int(height), C.int(t.orientation), &slice.img) != 0 {
		return nil, vipsError("read slice")
	}
	return slice, nil
}
