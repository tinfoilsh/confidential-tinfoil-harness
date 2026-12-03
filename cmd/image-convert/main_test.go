package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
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

// extentsBomb is a HEIC whose item locations give one item entries of 65,535
// extents each, written in no bytes. The HEIC decoder holds 16 bytes for each
// extent, about a MiB for each entry, before it finds the file unreadable.
func extentsBomb(entries int) []byte {
	box := func(kind string, payload ...[]byte) []byte {
		body := bytes.Join(payload, nil)
		return append(binary.BigEndian.AppendUint32(nil, uint32(8+len(body))), append([]byte(kind), body...)...)
	}
	locations := []byte{1, 0, 0, 0, 0, 0}
	locations = binary.BigEndian.AppendUint16(locations, uint16(entries))
	for range entries {
		locations = append(locations, 0, 1, 0, 0, 0, 0, 0xff, 0xff)
	}
	fullBox := []byte{0, 0, 0, 0}
	return append(box("ftyp", []byte("heic\x00\x00\x00\x00mif1heic")), box("meta", fullBox, box("pitm", fullBox, []byte{0, 1}), box("iloc", locations))...)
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
	_, took, state := converted(t, convert.ModeCopies, extentsBomb(4096))
	if held := state.SysUsage().(*syscall.Rusage).Maxrss << 10; state.Success() || held >= 2*hardMemoryBytes {
		t.Fatalf("a memory bomb: %v after %v, holding %d MiB", state, took, held>>20)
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
