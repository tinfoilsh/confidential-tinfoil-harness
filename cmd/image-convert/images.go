package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"image"
	_ "image/gif"
	"image/jpeg"
	"image/png"
	"slices"

	"github.com/gen2brain/h265/heic"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	_ "golang.org/x/image/bmp"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/tiff"
	_ "golang.org/x/image/webp"
)

// The copies of an image are JPEGs of copyQuality; a HEIC photo, which is
// kept as the JPEG it converts to, is converted at convertedQuality.
const (
	copyQuality      = 85
	convertedQuality = 90
)

// remoteFormats are the formats a fetched image may be in.
var remoteFormats = []string{"png", "jpeg", "gif", "webp"}

var errRefused = errors.New("the image is not one the mode takes")

// size is an image's width and height, read from its header. A HEIC photo is
// refused: only an upload converts one.
func size(input []byte) ([]byte, error) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(input))
	if err != nil || format == "heic" || cfg.Width < 1 || cfg.Height < 1 {
		return nil, errRefused
	}
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, uint32(cfg.Width)), uint32(cfg.Height)), nil
}

// copies are the copy of an image models read and its thumbnail, and for a
// HEIC photo the JPEG it converts to, each after its length. A HEIC photo's
// primary image is turned upright as the photo says, and none of its metadata
// is kept.
func copies(input []byte) ([]byte, error) {
	decoded, photo, err := decode(input)
	if err != nil {
		return nil, err
	}
	var converted []byte
	if photo {
		if converted, err = encodeJPEG(decoded, convertedQuality); err != nil {
			return nil, err
		}
	}
	model, err := encodeJPEG(modelCopy(decoded), copyQuality)
	if err != nil {
		return nil, err
	}
	thumbnail, err := encodeJPEG(scaled(decoded, convert.ThumbnailSide), copyQuality)
	if err != nil {
		return nil, err
	}
	return convert.AppendPart(convert.AppendPart(convert.AppendPart(nil, model), thumbnail), converted), nil
}

// tiles are the images models read of an image, each after its length: its
// copy, or the parts of a strip's.
func tiles(input []byte) ([]byte, error) {
	decoded, _, err := decode(input)
	if err != nil {
		return nil, err
	}
	strip := modelCopy(decoded)
	var out []byte
	for _, part := range parts(strip.Bounds()) {
		tile, err := encodeJPEG(strip.SubImage(part), copyQuality)
		if err != nil {
			return nil, err
		}
		out = convert.AppendPart(out, tile)
	}
	return out, nil
}

// decode is an image within the limits, and whether it is a HEIC photo, whose
// primary image is turned upright as the photo says and drawn on white.
func decode(input []byte) (image.Image, bool, error) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(input))
	if err != nil || !within(cfg, convert.MaxImageDimension, convert.MaxImagePixels) {
		return nil, false, errRefused
	}
	if format != "heic" {
		decoded, _, err := image.Decode(bytes.NewReader(input))
		return decoded, false, err
	}
	if !still(input) {
		return nil, false, errRefused
	}
	photo, err := heic.Decode(bytes.NewReader(input), heic.Options{AutoRotate: true, FrameSizeLimit: convert.MaxImagePixels, Threads: decoderThreads})
	if err != nil {
		return nil, false, err
	}
	return onWhite(photo, photo.Bounds()), true, nil
}

// modelCopy is img as the copy models read, on white.
func modelCopy(img image.Image) *image.RGBA {
	width, height := convert.ModelCopySize(img.Bounds().Dx(), img.Bounds().Dy())
	return onWhite(img, image.Rect(0, 0, width, height))
}

// codingUnit is the side of the squares the JPEG encoder codes an image in,
// keeping their colors at half resolution.
const codingUnit = 16

// parts are the parts models read of a copy within bounds: the copy whole,
// or for a strip longer than ModelImageSide, the fewest parts no longer than
// that which overlap by TileOverlap, alike in length. Each starts a whole
// number of coding units into the strip, so a part of a strip read back from
// its JPEG is coded in the blocks that JPEG was, and loses little more.
func parts(bounds image.Rectangle) []image.Rectangle {
	width, height := bounds.Dx(), bounds.Dy()
	long := max(width, height)
	if long <= convert.ModelImageSide {
		return []image.Rectangle{bounds}
	}
	reach := convert.ModelImageSide - convert.TileOverlap
	count := (long - convert.TileOverlap + reach - 1) / reach
	length := (long + (count-1)*convert.TileOverlap + count - 1) / count
	length = (length + codingUnit - 1) / codingUnit * codingUnit
	step := length - convert.TileOverlap
	out := make([]image.Rectangle, count)
	for i := range out {
		start, end := i*step, min(long, i*step+length)
		if height > width {
			out[i] = image.Rect(0, start, width, end).Add(bounds.Min)
		} else {
			out[i] = image.Rect(start, 0, end, height).Add(bounds.Min)
		}
	}
	return out
}

// remote is a fetched image as a PNG no larger than a fetched image may be,
// turned upright as a JPEG's EXIF orientation says. Decoding drops active
// formats and metadata; an animated image contributes only its first frame.
func remote(input []byte) ([]byte, error) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(input))
	if err != nil || !slices.Contains(remoteFormats, format) || !within(cfg, convert.MaxRemoteSide, convert.MaxRemotePixels) {
		return nil, errRefused
	}
	decoded, format, err := image.Decode(bytes.NewReader(input))
	if err != nil {
		return nil, err
	}
	if format == "jpeg" {
		decoded = orientJPEG(decoded, input)
	}
	var encoded boundedImage
	if err := png.Encode(&encoded, decoded); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}

func within(cfg image.Config, side, pixels int) bool {
	return cfg.Width >= 1 && cfg.Height >= 1 && max(cfg.Width, cfg.Height) <= side && int64(cfg.Width)*int64(cfg.Height) <= int64(pixels)
}

// scaled is img, no longer than maxSide on either side, on white.
func scaled(img image.Image, maxSide int) *image.RGBA {
	width, height := img.Bounds().Dx(), img.Bounds().Dy()
	if max(width, height) > maxSide {
		if width >= height {
			height = max(1, height*maxSide/width)
			width = maxSide
		} else {
			width = max(1, width*maxSide/height)
			height = maxSide
		}
	}
	return onWhite(img, image.Rect(0, 0, width, height))
}

// onWhite is img drawn into bounds over white, scaled to them.
func onWhite(img image.Image, bounds image.Rectangle) *image.RGBA {
	dst := image.NewRGBA(bounds)
	draw.Draw(dst, dst.Bounds(), image.White, image.Point{}, draw.Src)
	if bounds.Size() == img.Bounds().Size() {
		draw.Draw(dst, dst.Bounds(), img, img.Bounds().Min, draw.Over)
	} else {
		draw.CatmullRom.Scale(dst, dst.Bounds(), img, img.Bounds(), draw.Over, nil)
	}
	return dst
}

func encodeJPEG(img image.Image, quality int) ([]byte, error) {
	var b bytes.Buffer
	err := jpeg.Encode(&b, img, &jpeg.Options{Quality: quality})
	return b.Bytes(), err
}

// still reports whether a HEIC photo's top-level boxes walk as the decoder
// walks them and hold no image sequence, which the decoder would read in place
// of a still it cannot.
func still(photo []byte) bool {
	size := uint64(len(photo))
	for off := uint64(0); off+8 <= size; {
		box, head := uint64(binary.BigEndian.Uint32(photo[off:])), uint64(8)
		switch box {
		case 0:
			box = size - off
		case 1:
			if off+16 > size {
				return false
			}
			box, head = binary.BigEndian.Uint64(photo[off+8:]), 16
		}
		if box < head || box > size-off || string(photo[off+4:off+8]) == "moov" {
			return false
		}
		off += box
	}
	return true
}

type boundedImage struct{ buffer bytes.Buffer }

func (b *boundedImage) Bytes() []byte { return b.buffer.Bytes() }

func (b *boundedImage) Len() int { return b.buffer.Len() }

func (b *boundedImage) Write(p []byte) (int, error) {
	if len(p) > convert.MaxRemoteBytes-b.Len() {
		return 0, errors.New("the image is too large")
	}
	return b.buffer.Write(p)
}
