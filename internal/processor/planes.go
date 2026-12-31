package processor

/*
#cgo pkg-config: vips libwebp
#include <string.h>
#include <vips/vips.h>
#include <webp/encode.h>

static void fp_copy_plane(uint8_t *to, int to_stride, const uint8_t *from, int from_stride,
	int width, int height) {
	for (int y = 0; y < height; y++)
		memcpy(to + (size_t) y * to_stride, from + (size_t) y * from_stride, width);
}

// Rows are read from a single thread, in order: in may be sequential.
static int fp_import_planes(VipsImage *in, WebPPicture *picture) {
	int width = in->Xsize, alpha = in->Bands == 4;

	if ((in->Bands != 3 && !alpha) || in->BandFmt != VIPS_FORMAT_UCHAR) {
		vips_error("webp", "unsupported pixels: %d bands, format %d", in->Bands, in->BandFmt);
		return -1;
	}
	if (!WebPPictureInit(picture))
		return -1;
	picture->width = width;
	picture->height = in->Ysize;
	picture->colorspace = alpha ? WEBP_YUV420A : WEBP_YUV420;
	if (!WebPPictureAlloc(picture)) {
		vips_error("webp", "can't allocate %d x %d planes", width, in->Ysize);
		return -1;
	}

	VipsRegion *region = vips_region_new(in);
	int err = 0;
	// An even number of rows, because two of them share a row of colour.
	for (int y = 0; y < in->Ysize && !err; y += 16) {
		VipsRect rect = {0, y, width, VIPS_MIN(16, in->Ysize - y)};
		WebPPicture rows;

		if ((err = vips_region_prepare(region, &rect)))
			break;
		WebPPictureInit(&rows);
		rows.width = width;
		rows.height = rect.height;
		const uint8_t *pixels = VIPS_REGION_ADDR(region, 0, y);
		int stride = VIPS_REGION_LSKIP(region);
		if (!(alpha ? WebPPictureImportRGBA(&rows, pixels, stride)
				: WebPPictureImportRGB(&rows, pixels, stride))) {
			vips_error("webp", "can't convert rows, error %d", rows.error_code);
			err = -1;
			break;
		}

		int uv_width = (width + 1) / 2, uv_height = (rect.height + 1) / 2;
		size_t uv = (size_t) (y / 2) * picture->uv_stride;
		fp_copy_plane(picture->y + (size_t) y * picture->y_stride, picture->y_stride,
			rows.y, rows.y_stride, width, rect.height);
		fp_copy_plane(picture->u + uv, picture->uv_stride, rows.u, rows.uv_stride, uv_width, uv_height);
		fp_copy_plane(picture->v + uv, picture->uv_stride, rows.v, rows.uv_stride, uv_width, uv_height);
		if (alpha) {
			uint8_t *a = picture->a + (size_t) y * picture->a_stride;
			// Opaque rows are converted without an alpha plane.
			if (rows.a)
				fp_copy_plane(a, picture->a_stride, rows.a, rows.a_stride, width, rect.height);
			else
				memset(a, 255, (size_t) picture->a_stride * rect.height);
		}
		WebPPictureFree(&rows);
	}
	g_object_unref(region);
	if (err)
		WebPPictureFree(picture);
	return err;
}

// What libwebp takes to compress the alpha plane: about 13 bytes per pixel, and 16
// more for each one it finds no repetition for.
static guint64 fp_alpha_memory(const WebPPicture *picture) {
	guint64 changes = 0;

	for (int y = 0; y < picture->height; y++) {
		const uint8_t *a = picture->a + (size_t) y * picture->a_stride;
		for (int x = 1; x < picture->width; x++)
			changes += a[x] != a[x - 1];
	}
	return (guint64) picture->width * picture->height * 14 + changes * 16;
}

static int fp_encode_planes(WebPPicture *picture, float quality, int effort,
	guint64 max_alpha_memory, void **buf, size_t *len) {
	WebPConfig config;
	WebPMemoryWriter writer;

	if (!WebPConfigPreset(&config, WEBP_PRESET_DEFAULT, quality)) {
		vips_error("webp", "unsupported libwebp version");
		return -1;
	}
	config.method = effort;
	if (picture->a && fp_alpha_memory(picture) > max_alpha_memory)
		config.alpha_compression = 0;

	WebPMemoryWriterInit(&writer);
	picture->writer = WebPMemoryWrite;
	picture->custom_ptr = &writer;
	int ok = WebPEncode(&config, picture);
	picture->custom_ptr = NULL;
	if (!ok) {
		vips_error("webp", "can't encode, error %d", picture->error_code);
		WebPMemoryWriterClear(&writer);
		return -1;
	}
	*buf = writer.mem;
	*len = writer.size;
	return 0;
}
*/
import "C"

import "unsafe"

// lossyEffort takes about half the CPU time of libwebp's default of 4, for
// files 3 to 6% larger at the same quality.
const lossyEffort = 2

// planes holds an image the way libwebp encodes it, in 1.5 bytes per pixel, or 2.5
// with transparency. libvips' own WebP saver takes 4 more, and makes no difference
// to the output.
type planes struct {
	picture C.WebPPicture
}

// importPlanes reads img once, from top to bottom.
func importPlanes(img *C.VipsImage) (*planes, error) {
	p := &planes{}
	if C.fp_import_planes(img, &p.picture) != 0 {
		return nil, vipsError("read image")
	}
	return p, nil
}

func (p *planes) free() {
	C.WebPPictureFree(&p.picture)
}

// webp encodes the planes. inputSize is the size of the file they come from, still in
// memory. If compressing the alpha plane does not fit next to both, it is stored as it
// is, at one byte per pixel.
func (p *planes) webp(quality, inputSize int) ([]byte, error) {
	inUse := uint64(inputSize) + uint64(p.picture.width)*uint64(p.picture.height)*5/2
	maxAlphaMemory := maxImageMemory - min(inUse, maxImageMemory)

	var buf unsafe.Pointer
	var size C.size_t
	if C.fp_encode_planes(&p.picture, C.float(quality), lossyEffort, C.guint64(maxAlphaMemory), &buf, &size) != 0 {
		return nil, vipsError("encode webp")
	}
	defer C.WebPFree(buf)
	return C.GoBytes(buf, C.int(size)), nil
}

// planesSize is the memory importPlanes takes for the given number of rows of img.
func planesSize(img *C.VipsImage, rows int) uint64 {
	size := uint64(img.Xsize) * uint64(rows)
	if C.vips_image_hasalpha(img) != 0 {
		return size * 5 / 2
	}
	return size * 3 / 2
}
