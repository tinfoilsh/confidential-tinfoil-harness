package main

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"math/rand/v2"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert/converttest"
	"golang.org/x/image/tiff"
)

// converter is the converter as the image builds it, which the tests run as
// the harness does, so its limits are its own process's.
var converter string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", convert.Program)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if converter, err = converttest.Build(dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// converted runs the converter in mode on input, and is what it wrote, how
// long it took, and how it ended.
func converted(t *testing.T, mode string, input []byte) ([]byte, time.Duration, *os.ProcessState) {
	t.Helper()
	run := exec.Command(converter, mode)
	run.Env = []string{}
	run.Stdin = bytes.NewReader(input)
	var out bytes.Buffer
	run.Stdout = &out
	began := time.Now()
	run.Run()
	return out.Bytes(), time.Since(began), run.ProcessState
}

// The largest images within the limits, 40 MP of 16-bit samples, which a TIFF
// holds raw beside the decoded image, convert under the converter's own
// memory and CPU limits, as a photo and as a long strip: to the copy models
// read, and to the parts models read of it, which cover the copy, each part
// overlapping the next by TileOverlap.
func TestTheLargestImageConvertsWithinTheLimits(t *testing.T) {
	for _, tc := range []struct {
		width, height int
		copied        image.Point
		parts         int
	}{
		{8000, 5000, image.Pt(convert.ModelImageSide, 960), 1},
		{2500, 16000, image.Pt(convert.ModelImageSide, 9831), 7},
	} {
		samples := image.NewRGBA64(image.Rect(0, 0, tc.width, tc.height))
		for y := range tc.height {
			for x := range tc.width {
				samples.SetRGBA64(x, y, color.RGBA64{uint16(x / 1000 * 8000), 0x8000, uint16(y / 1000 * 12000), 0xffff})
			}
		}
		var input bytes.Buffer
		if err := tiff.Encode(&input, samples, &tiff.Options{Compression: tiff.Deflate}); err != nil {
			t.Fatal(err)
		}
		out, took, state := converted(t, convert.ModeCopies, input.Bytes())
		model, _, ok := convert.NextPart(out)
		cfg, err := jpeg.DecodeConfig(bytes.NewReader(model))
		if !state.Success() || !ok || err != nil || image.Pt(cfg.Width, cfg.Height) != tc.copied {
			t.Fatalf("a %dx%d 16-bit TIFF: %v after %v, a copy for models of %+v: %v", tc.width, tc.height, state, took, cfg, err)
		}
		out, took, state = converted(t, convert.ModeTiles, input.Bytes())
		parts, rows := 0, 0
		for rest := out; len(rest) > 0; parts++ {
			var part []byte
			if part, rest, ok = convert.NextPart(rest); !ok {
				t.Fatalf("a %dx%d 16-bit TIFF: %v after %v, parts cut short", tc.width, tc.height, state, took)
			}
			cfg, err := jpeg.DecodeConfig(bytes.NewReader(part))
			if err != nil || cfg.Width != tc.copied.X || cfg.Height > convert.ModelImageSide {
				t.Fatalf("a %dx%d 16-bit TIFF: part %d of %+v: %v", tc.width, tc.height, parts, cfg, err)
			}
			rows += cfg.Height
		}
		if covered := rows - (parts-1)*convert.TileOverlap; !state.Success() || parts != tc.parts || covered != tc.copied.Y {
			t.Fatalf("a %dx%d 16-bit TIFF: %v after %v, %d parts covering %d rows", tc.width, tc.height, state, took, parts, covered)
		}
	}
}

// A file that drives the decoder past the memory limit ends the converter
// there, rather than once it holds the 4 GiB its 32 KiB ask for. Only Linux
// enforces the limit. The kernel counts memory the runtime maps over address
// space it reserved once the mapping is made, so the converter may end up to
// one mapping past the limit, but not twice it.
func TestAMemoryBombEndsAtTheLimit(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the hard memory limit is a Linux resource limit")
	}
	_, took, state := converted(t, convert.ModeCopies, converttest.ExtentsBomb(4096))
	if held := state.SysUsage().(*syscall.Rusage).Maxrss << 10; state.Success() || held >= 2*hardMemoryBytes {
		t.Fatalf("a memory bomb: %v after %v, holding %d MiB", state, took, held>>20)
	}
}

func TestRemoteGIFLimitsFramesAndCompositedPixels(t *testing.T) {
	frame := image.NewPaletted(image.Rect(0, 0, 1, 1), color.Palette{color.White, color.Black})
	for _, tc := range []struct{ side, count int }{
		{1, maxGIFFrames + 1},
		{4000, maxGIFPixels/(4000*4000) + 1},
	} {
		animation := &gif.GIF{Config: image.Config{Width: tc.side, Height: tc.side}}
		for range tc.count {
			animation.Image = append(animation.Image, frame)
			animation.Delay = append(animation.Delay, 5)
		}
		var input bytes.Buffer
		if err := gif.EncodeAll(&input, animation); err != nil {
			t.Fatal(err)
		}
		if _, err := remoteGIF(input.Bytes()); err == nil {
			t.Errorf("accepted %d frames on a %dx%d canvas", tc.count, tc.side, tc.side)
		}
	}
}

// A fetched image is refused once its PNG would be larger than a fetched
// image may be.
func TestAFetchedImageWhosePNGWouldBeTooLargeIsRefused(t *testing.T) {
	// Noise does not compress, so its PNG takes three bytes a pixel, while
	// a lossy JPEG of it fits what a fetch may be.
	noise := image.NewRGBA(image.Rect(0, 0, 3000, 1500))
	random := rand.New(rand.NewPCG(1, 2))
	for i := range noise.Pix {
		noise.Pix[i] = byte(random.Uint32())
		if i%4 == 3 {
			noise.Pix[i] = 0xff
		}
	}
	var fetched bytes.Buffer
	if err := jpeg.Encode(&fetched, noise, &jpeg.Options{Quality: 50}); err != nil {
		t.Fatal(err)
	}
	if fetched.Len() > convert.MaxRemoteBytes {
		t.Fatalf("the fetched image is %d bytes, more than a fetch may be", fetched.Len())
	}
	if output, err := remote(fetched.Bytes()); err == nil {
		t.Fatalf("converting the fetched image returned a %d-byte PNG", len(output))
	}
}
