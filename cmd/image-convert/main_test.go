package main

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"io"
	"os"
	"os/exec"
	"strings"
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

// The largest image within the limits, 40 MP of 16-bit samples, which a TIFF
// holds raw beside the decoded image, converts under the converter's own
// memory and CPU limits.
func TestTheLargestImageConvertsWithinTheLimits(t *testing.T) {
	const width, height = 8000, 5000
	samples := image.NewRGBA64(image.Rect(0, 0, width, height))
	for y := range height {
		for x := range width {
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
	if !state.Success() || !ok || err != nil || cfg.Width != convert.ModelImageSide || cfg.Height != convert.ModelImageSide*height/width {
		t.Fatalf("a 40 MP 16-bit TIFF: %v after %v, a copy for models of %+v: %v", state, took, cfg, err)
	}
}

// A fetched image is refused once its PNG would be larger than a fetched
// image may be.
func TestARemotePNGIsBounded(t *testing.T) {
	var output boundedImage
	if _, err := io.Copy(&output, io.LimitReader(strings.NewReader(strings.Repeat("x", convert.MaxRemoteBytes+1)), convert.MaxRemoteBytes+1)); err == nil || output.Len() > convert.MaxRemoteBytes {
		t.Fatal("encoded image exceeded the output budget")
	}
}
