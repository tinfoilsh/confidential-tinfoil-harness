// Package convert runs the image converter: the program, beside the
// harness's own, that decodes the images users send and the internet serves
// in a process of its own, so that a decoder's crash, or a limit an image
// drives it past, ends that process alone. The harness reads only the headers
// of the JPEGs, PNGs and GIFs the converter writes.
package convert

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"image"
	"image/gif"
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
// ModelImageSide unless it is a strip, with a thumbnail no longer than
// ThumbnailSide.
const (
	ModelImageSide = 1536
	ThumbnailSide  = 256
)

// An image more than MaxSingleImageAspect times as long one way as the
// other, as a long screenshot is, is a strip: its copy is no longer than
// ModelImageSide across and ModelStripSide along, so its text stays legible,
// and models read it in up to MaxImageTiles parts no longer on either side
// than ModelImageSide. A phone's screen is less than MaxSingleImageAspect
// times as tall as it is wide, so a screenshot of one is read whole, as a
// photo is. Each part overlaps the next by TileOverlap, which holds a line of
// a phone's text at full size, so a line a cut crosses is whole in one part;
// it is a whole number of the 16-pixel squares a JPEG codes, as the parts'
// starts are.
const (
	MaxSingleImageAspect = 2.5
	MaxImageTiles        = 8
	TileOverlap          = 96
	ModelStripSide       = MaxImageTiles*ModelImageSide - (MaxImageTiles-1)*TileOverlap
)

// ModelCopySize is the size of the copy models read of an image of width by
// height, whose own copy is the same size. A strip's long side is rounded
// up, so its copy is a strip too.
func ModelCopySize(width, height int) (int, int) {
	long, short := max(width, height), min(width, height)
	if float64(long) <= MaxSingleImageAspect*float64(short) {
		if long > ModelImageSide {
			long, short = ModelImageSide, max(1, short*ModelImageSide/long)
		}
	} else if long > ModelStripSide && long*ModelImageSide >= short*ModelStripSide {
		long, short = ModelStripSide, max(1, short*ModelStripSide/long)
	} else if short > ModelImageSide {
		long, short = (long*ModelImageSide+short-1)/short, ModelImageSide
	}
	if width >= height {
		return long, short
	}
	return short, long
}

// Limits on an image fetched from the internet, and on the PNG made of it.
const (
	MaxRemoteBytes  = 8 << 20
	MaxRemotePixels = 20_000_000
	MaxRemoteSide   = 16_384
)

// The converter's modes, the one argument it is run with: an image's size,
// read from its header; the copies an upload keeps of an image; the images
// models read of one; a fetched image as an upright PNG; and a fetched GIF
// as a GIF that keeps its animation, or else as a PNG of its first frame.
const (
	ModeSize      = "size"
	ModeCopies    = "copies"
	ModeTiles     = "tiles"
	ModeRemote    = "remote"
	ModeRemoteGIF = "remote-gif"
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

// Images fetched from the web, whose host anyone may choose, take at most
// half the converters, so the images a user uploads or sends always find
// one. A fetched image waits at most remoteWait for a converter: one of
// its share, then one of them all.
var remoteConverters = make(chan struct{}, maxConverters/2)

var remoteWait = 10 * time.Second

// ErrBusy refuses a fetched image that found no converter within remoteWait.
var ErrBusy = errors.New("every converter for fetched images is busy")

// ErrUnconvertible is every way a conversion fails but its caller leaving: an
// image the converter refuses or cannot decode, a converter that crashed, hit
// a limit or ran past its deadline, and output that is not what was asked for.
var ErrUnconvertible = errors.New("the image could not be converted")

// Runner, when set by a confined worker process, delegates converter process
// creation to the front process while streaming image bytes over pipes.
var Runner func(ctx context.Context, mode string, input []byte, maxOutput int, remote bool) ([]byte, error)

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
// JPEGs no larger than their bounds. The copy models read is one a turn keeps
// as it is: the size of its own copy, and no larger than a turn takes of an
// image.
func MakeCopies(ctx context.Context, img []byte) (Copies, error) {
	out, err := run(ctx, ModeCopies, img, 3*partBytes+MaxImageBytes+jpegBytes(ThumbnailSide)+MaxImageBytes)
	if err != nil {
		return Copies{}, err
	}
	var c Copies
	rest := out
	for _, part := range []struct {
		into        *[]byte
		bytes       int
		fits        func(image.Config) bool
		mayBeAbsent bool
	}{
		{&c.Model, MaxImageBytes, isModelCopy, false},
		{&c.Thumbnail, jpegBytes(ThumbnailSide), bounded(ThumbnailSide, ThumbnailSide*ThumbnailSide), false},
		{&c.Converted, MaxImageBytes, bounded(MaxImageDimension, MaxImagePixels), true},
	} {
		var b []byte
		var ok bool
		if b, rest, ok = NextPart(rest); !ok || len(b) > part.bytes || !(len(b) == 0 && part.mayBeAbsent || jpegWithin(b, part.fits)) {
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

// Tiles are the images models read of an image, in reading order: its copy,
// or the parts of a strip's, each a JPEG no longer on either side than
// ModelImageSide. Together they are no larger than an image may be.
func Tiles(ctx context.Context, img []byte) ([][]byte, error) {
	out, err := run(ctx, ModeTiles, img, MaxImageTiles*partBytes+MaxImageBytes)
	if err != nil {
		return nil, err
	}
	var tiles [][]byte
	for rest := out; len(rest) > 0; {
		var tile []byte
		var ok bool
		if tile, rest, ok = NextPart(rest); !ok || len(tiles) == MaxImageTiles || len(tile) > jpegBytes(ModelImageSide) || !jpegWithin(tile, bounded(ModelImageSide, ModelImageSide*ModelImageSide)) {
			return nil, ErrUnconvertible
		}
		tiles = append(tiles, tile)
	}
	if len(tiles) == 0 {
		return nil, ErrUnconvertible
	}
	return tiles, nil
}

// Remote converts a fetched image to an upright PNG, returned with its
// content type.
func Remote(ctx context.Context, img []byte) ([]byte, string, error) {
	return remote(ctx, img, ModeRemote, pngImage)
}

// RemoteGIF converts a fetched GIF to a GIF that keeps its animation,
// returned with its content type. An animation past the converter's frame
// limits, or one it cannot decode or re-encode whole, comes back as the PNG
// Remote makes of its first frame.
func RemoteGIF(ctx context.Context, img []byte) ([]byte, string, error) {
	return remote(ctx, img, ModeRemoteGIF, pngImage, gifImage)
}

// remoteFormat is a format the converter may write a fetched image in, whose
// header reader accepts only that format's signature.
type remoteFormat struct {
	contentType string
	config      func(io.Reader) (image.Config, error)
}

var (
	pngImage = remoteFormat{"image/png", png.DecodeConfig}
	gifImage = remoteFormat{"image/gif", gif.DecodeConfig}
)

func remote(ctx context.Context, img []byte, mode string, formats ...remoteFormat) ([]byte, string, error) {
	var (
		out []byte
		err error
	)
	if Runner != nil {
		out, err = Runner(ctx, mode, img, MaxRemoteBytes, true)
	} else {
		wait, stop := context.WithTimeout(ctx, remoteWait)
		defer stop()
		out, err = runIn(ctx, wait, mode, img, MaxRemoteBytes, remoteConverters, converters)
	}
	if err != nil {
		return nil, "", err
	}
	for _, format := range formats {
		if cfg, err := format.config(bytes.NewReader(out)); err == nil && within(cfg, MaxRemoteSide, MaxRemotePixels) {
			return out, format.contentType, nil
		}
	}
	return nil, "", ErrUnconvertible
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

func jpegWithin(b []byte, fits func(image.Config) bool) bool {
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(b))
	return err == nil && fits(cfg)
}

// bounded is whether an image is no longer on either side than side, and holds
// no more than pixels.
func bounded(side, pixels int) func(image.Config) bool {
	return func(cfg image.Config) bool { return within(cfg, side, pixels) }
}

// isModelCopy is whether an image is the size of its copy models read.
func isModelCopy(cfg image.Config) bool {
	width, height := ModelCopySize(cfg.Width, cfg.Height)
	return cfg.Width >= 1 && cfg.Height >= 1 && width == cfg.Width && height == cfg.Height
}

func within(cfg image.Config, side, pixels int) bool {
	return cfg.Width >= 1 && cfg.Height >= 1 && max(cfg.Width, cfg.Height) <= side && int64(cfg.Width)*int64(cfg.Height) <= int64(pixels)
}

// run runs the converter in mode on input, with nothing of the harness's
// environment, once one of the converters may, and is what it wrote, of at
// most maxOutput bytes. A converter past its deadline, or writing more, is
// killed. A caller that leaves is told why, rather than ErrUnconvertible.
func run(ctx context.Context, mode string, input []byte, maxOutput int) ([]byte, error) {
	if Runner != nil {
		return Runner(ctx, mode, input, maxOutput, false)
	}
	return runIn(ctx, ctx, mode, input, maxOutput, converters)
}

// ServePipes acquires the enclave's converter slots (including the remote pool
// when remote is true) and runs a converter started by start within Deadline.
func ServePipes(ctx context.Context, remote bool, start func() (stop func(), wait func() error, err error)) error {
	waitCtx := ctx
	var stopWait context.CancelFunc
	pools := []chan struct{}{converters}
	if remote {
		waitCtx, stopWait = context.WithTimeout(ctx, remoteWait)
		defer stopWait()
		pools = []chan struct{}{remoteConverters, converters}
	}
	for _, pool := range pools {
		select {
		case pool <- struct{}{}:
			defer func() { <-pool }()
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ErrBusy
		}
	}
	runCtx, cancel := context.WithTimeout(ctx, Deadline)
	defer cancel()
	type started struct {
		stop func()
		wait func() error
		err  error
	}
	startedCh := make(chan started, 1)
	go func() {
		stop, wait, err := start()
		startedCh <- started{stop: stop, wait: wait, err: err}
	}()
	var s started
	select {
	case s = <-startedCh:
	case <-runCtx.Done():
		go func() {
			if late := <-startedCh; late.err == nil && late.stop != nil {
				late.stop()
				if late.wait != nil {
					_ = late.wait()
				}
			}
		}()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrUnconvertible
	}
	if s.err != nil {
		return ErrUnconvertible
	}
	kill := context.AfterFunc(runCtx, s.stop)
	defer kill()
	if err := s.wait(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrUnconvertible
	}
	return nil
}

// runIn is run for a conversion that takes a place in each of pools, in
// their order, and waits for them only until wait ends: one still waiting
// then, whose caller has not left, is refused with ErrBusy.
func runIn(ctx, wait context.Context, mode string, input []byte, maxOutput int, pools ...chan struct{}) ([]byte, error) {
	for _, pool := range pools {
		select {
		case pool <- struct{}{}:
			defer func() { <-pool }()
		case <-wait.Done():
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, ErrBusy
		}
	}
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
