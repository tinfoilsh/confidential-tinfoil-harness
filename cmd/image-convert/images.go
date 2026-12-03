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

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	_ "golang.org/x/image/bmp"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/tiff"
	_ "golang.org/x/image/webp"
)

// The copies of an image are JPEGs of copyQuality.
const copyQuality = 85

// remoteFormats are the formats a fetched image may be in.
var remoteFormats = []string{"png", "jpeg", "gif", "webp"}

var errRefused = errors.New("the image is not one the mode takes")

// size is an image's width and height, read from its header.
func size(input []byte) ([]byte, error) {
	cfg, _, err := image.DecodeConfig(bytes.NewReader(input))
	if err != nil || cfg.Width < 1 || cfg.Height < 1 {
		return nil, errRefused
	}
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, uint32(cfg.Width)), uint32(cfg.Height)), nil
}

// copies are the copy of an image models read and its thumbnail, each after
// its length.
func copies(input []byte) ([]byte, error) {
	cfg, _, err := image.DecodeConfig(bytes.NewReader(input))
	if err != nil || !within(cfg, convert.MaxImageDimension, convert.MaxImagePixels) {
		return nil, errRefused
	}
	decoded, _, err := image.Decode(bytes.NewReader(input))
	if err != nil {
		return nil, err
	}
	model, err := encodeJPEG(scaled(decoded, convert.ModelImageSide), copyQuality)
	if err != nil {
		return nil, err
	}
	thumbnail, err := encodeJPEG(scaled(decoded, convert.ThumbnailSide), copyQuality)
	if err != nil {
		return nil, err
	}
	return convert.AppendPart(convert.AppendPart(nil, model), thumbnail), nil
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

type boundedImage struct{ buffer bytes.Buffer }

func (b *boundedImage) Bytes() []byte { return b.buffer.Bytes() }

func (b *boundedImage) Len() int { return b.buffer.Len() }

func (b *boundedImage) Write(p []byte) (int, error) {
	if len(p) > convert.MaxRemoteBytes-b.Len() {
		return 0, errors.New("the image is too large")
	}
	return b.buffer.Write(p)
}
