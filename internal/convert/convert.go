// Package convert runs the image converter: the program, beside the
// harness's own, that decodes the images users send and the internet serves
// in a process of its own, so that a decoder's crash, or a limit an image
// drives it past, ends that process alone. The harness reads only the headers
// of the JPEGs and PNGs the converter writes.
package convert

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

// Limits on the images uploads and turns send, which the converter holds an
// image to before decoding it.
const (
	MaxImageBytes  = 33 << 20
	MaxImagePixels = 40_000_000
	// Resizing an image takes buffers that grow with its longest side as well as
	// its pixels: megabytes at MaxImageDimension, the most a JPEG can have, and
	// gigabytes for the most pixels in one row or column. Uploads take sides
	// longer than the remote images a chat shows, since phones take long
	// screenshots.
	MaxImageDimension = 65_535
)

// An image is kept as the copy models read, no longer on either side than
// ModelImageSide, with a thumbnail no longer than ThumbnailSide.
const (
	ModelImageSide = 1536
	ThumbnailSide  = 256
)

// Limits on an image fetched from the internet, and on the PNG made of it.
const (
	MaxRemoteBytes  = 8 << 20
	MaxRemotePixels = 20_000_000
	MaxRemoteSide   = 16_384
)

// The converter's modes, the one argument it is run with: an image's size,
// read from its header; the copies an upload keeps of an image; and a fetched
// image as an upright PNG.
const (
	ModeSize   = "size"
	ModeCopies = "copies"
	ModeRemote = "remote"
)

// Program is the converter's file name, beside the harness's executable.
const Program = "image-convert"

// Path is where the converter is; tests point it at one they build.
var Path = beside(Program)

// Deadline bounds a conversion's time from its converter's start. The largest
// images an upload takes convert in about 3 seconds of a core.
var Deadline = 30 * time.Second

// Each converter takes a core and may hold up to about 2.5 GiB, so no more than
// maxConverters run at once: half the enclave's 8 cores, and at most about
// 10 GiB beside what uploads hold. A conversion waits for one to finish.
const maxConverters = 4

var converters = make(chan struct{}, maxConverters)

// ErrUnconvertible is every way a conversion fails but its caller leaving: an
// image the converter refuses or cannot decode, a converter that crashed, hit
// a limit or ran past its deadline, and output that is not what was asked for.
var ErrUnconvertible = errors.New("the image could not be converted")

func beside(name string) string {
	self, err := os.Executable()
	if err != nil {
		return ""
	}
	return filepath.Join(filepath.Dir(self), name)
}

// sizeBytes is the width and height Size answers with.
const sizeBytes = 8

// Size is an image's width and height, read from its header. A HEIC photo has
// none: only an upload converts one.
func Size(ctx context.Context, img []byte) (int, int, error) {
	out, err := run(ctx, ModeSize, img, sizeBytes)
	if err != nil {
		return 0, 0, err
	}
	if len(out) != sizeBytes {
		return 0, 0, ErrUnconvertible
	}
	width, height := int(binary.BigEndian.Uint32(out)), int(binary.BigEndian.Uint32(out[4:]))
	if width < 1 || height < 1 {
		return 0, 0, ErrUnconvertible
	}
	return width, height, nil
}

// Copies is what an upload keeps of an image: the copy models read, its
// thumbnail, and for a HEIC photo the JPEG it converts to, which is kept in its
// place.
type Copies struct {
	Model, Thumbnail, Converted []byte
}

// jpegBytes bounds a JPEG the converter writes of an image no longer than side
// on either side: a baseline JPEG codes each of a block's 64 coefficients in
// at most 26 bits, byte stuffing at most doubles them, and 4:2:0 codes six
// blocks for each 16-pixel square. jpegHeaderBytes holds its tables.
func jpegBytes(side int) int {
	squares := (side + 15) / 16
	return squares*squares*6*64*26*2/8 + jpegHeaderBytes
}

const jpegHeaderBytes = 1 << 10

// partBytes is the length before each part of Copies.
const partBytes = 4

// MakeCopies converts an image to the copies an upload keeps of it, which are
// JPEGs no larger than their bounds.
func MakeCopies(ctx context.Context, img []byte) (Copies, error) {
	out, err := run(ctx, ModeCopies, img, 3*partBytes+jpegBytes(ModelImageSide)+jpegBytes(ThumbnailSide)+MaxImageBytes)
	if err != nil {
		return Copies{}, err
	}
	var c Copies
	rest := out
	for _, part := range []struct {
		into        *[]byte
		bytes, side int
		pixels      int
		mayBeAbsent bool
	}{
		{&c.Model, jpegBytes(ModelImageSide), ModelImageSide, ModelImageSide * ModelImageSide, false},
		{&c.Thumbnail, jpegBytes(ThumbnailSide), ThumbnailSide, ThumbnailSide * ThumbnailSide, false},
		{&c.Converted, MaxImageBytes, MaxImageDimension, MaxImagePixels, true},
	} {
		var b []byte
		var ok bool
		if b, rest, ok = NextPart(rest); !ok || len(b) > part.bytes || !(len(b) == 0 && part.mayBeAbsent || jpegWithin(b, part.side, part.pixels)) {
			return Copies{}, ErrUnconvertible
		}
		if len(b) > 0 {
			*part.into = b
		}
	}
	if len(rest) != 0 {
		return Copies{}, ErrUnconvertible
	}
	return c, nil
}

// Remote converts a fetched image to an upright PNG.
func Remote(ctx context.Context, img []byte) ([]byte, error) {
	out, err := run(ctx, ModeRemote, img, MaxRemoteBytes)
	if err != nil {
		return nil, err
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(out))
	if err != nil || !within(cfg, MaxRemoteSide, MaxRemotePixels) {
		return nil, ErrUnconvertible
	}
	return out, nil
}

// AppendPart appends a part of Copies, as the converter writes it.
func AppendPart(out, part []byte) []byte {
	return append(binary.BigEndian.AppendUint32(out, uint32(len(part))), part...)
}

// NextPart reads a part of Copies, and what follows it.
func NextPart(out []byte) (part, rest []byte, ok bool) {
	if len(out) < partBytes || uint64(binary.BigEndian.Uint32(out)) > uint64(len(out)-partBytes) {
		return nil, nil, false
	}
	end := partBytes + int(binary.BigEndian.Uint32(out))
	return out[partBytes:end], out[end:], true
}

func jpegWithin(b []byte, side, pixels int) bool {
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(b))
	return err == nil && within(cfg, side, pixels)
}

func within(cfg image.Config, side, pixels int) bool {
	return cfg.Width >= 1 && cfg.Height >= 1 && max(cfg.Width, cfg.Height) <= side && int64(cfg.Width)*int64(cfg.Height) <= int64(pixels)
}

// run runs the converter in mode on input, with nothing of the harness's
// environment, once one of the converters may, and is what it wrote, of at
// most maxOutput bytes. A converter past its deadline, or writing more, is
// killed. A caller that leaves is told why, rather than ErrUnconvertible.
func run(ctx context.Context, mode string, input []byte, maxOutput int) ([]byte, error) {
	select {
	case converters <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-converters }()
	out, err := converted(ctx, mode, input, maxOutput)
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return out, err
}

func converted(ctx context.Context, mode string, input []byte, maxOutput int) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, Deadline)
	defer cancel()
	converter := exec.CommandContext(ctx, Path, mode)
	converter.Env = []string{}
	converter.Stdin = bytes.NewReader(input)
	converter.SysProcAttr = converterProcess()
	stdout, err := converter.StdoutPipe()
	if err != nil {
		return nil, ErrUnconvertible
	}
	if err := converter.Start(); err != nil {
		return nil, ErrUnconvertible
	}
	out, readErr := io.ReadAll(io.LimitReader(stdout, int64(maxOutput)+1))
	if readErr != nil || len(out) > maxOutput {
		cancel()
	}
	if err := errors.Join(converter.Wait(), readErr); err != nil || len(out) > maxOutput {
		clear(out)
		return nil, ErrUnconvertible
	}
	return out, nil
}
