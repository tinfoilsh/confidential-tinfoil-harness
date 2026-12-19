package main

import (
	"bytes"
	"image/gif"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
)

// DecodeAll keeps each frame's paletted pixels. Charge the entire canvas
// per frame, including for a small update that the browser must composite.
const (
	maxGIFFrames = 512
	maxGIFPixels = 100_000_000
)

// A GIF's blocks follow its header and logical screen descriptor, of
// gifScreenBytes, and the global palette the descriptor's flags describe.
const gifScreenBytes = 13

func remoteGIF(input []byte) ([]byte, error) {
	cfg, err := gif.DecodeConfig(bytes.NewReader(input))
	if err != nil || !within(cfg, convert.MaxRemoteSide, convert.MaxRemotePixels) {
		return nil, errRefused
	}
	limit := min(maxGIFFrames, maxGIFPixels/(cfg.Width*cfg.Height))
	if !gifFramesFit(input, limit) {
		return nil, errRefused
	}
	animation, err := gif.DecodeAll(bytes.NewReader(input))
	if err != nil || len(animation.Image) > limit {
		return nil, errRefused
	}
	var encoded boundedImage
	if err := gif.EncodeAll(&encoded, animation); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}

// Walk the length-prefixed blocks after the global palette before DecodeAll
// allocates any frame buffers.
func gifFramesFit(input []byte, remaining int) bool {
	const (
		screenFlags     = 10
		trailer         = 0x3b
		extension       = 0x21
		plainText       = 0x01
		plainTextHeader = 12
		application     = 0xff
		frame           = 0x2c
		descriptorSize  = 9
		hasPalette      = 0x80
		paletteSizeMask = 0x07
		rgbBytes        = 3
	)
	if len(input) < gifScreenBytes {
		return false
	}
	start := gifScreenBytes
	if flags := input[screenFlags]; flags&hasPalette != 0 {
		start += rgbBytes << (1 + (flags & paletteSizeMask))
	}
	if start > len(input) {
		return false
	}
	blocks := bytes.NewBuffer(input[start:])
	for {
		marker, err := blocks.ReadByte()
		if err != nil {
			return false
		}
		switch marker {
		case trailer:
			return true
		case extension:
			label, err := blocks.ReadByte()
			if err != nil || blocks.Len() == 0 {
				return false
			}
			size := blocks.Bytes()[0]
			if label == plainText && size != plainTextHeader || label == application && size == 0 {
				return false
			}
		case frame:
			remaining--
			desc := blocks.Next(descriptorSize)
			if remaining < 0 || len(desc) != descriptorSize {
				return false
			}
			if flags := desc[descriptorSize-1]; flags&hasPalette != 0 {
				blocks.Next(rgbBytes << (1 + (flags & paletteSizeMask)))
			}
			blocks.Next(1) // LZW minimum code size
		default:
			return false
		}
		for {
			size, err := blocks.ReadByte()
			if err != nil {
				return false
			}
			if size == 0 {
				break
			}
			blocks.Next(int(size))
		}
	}
}
