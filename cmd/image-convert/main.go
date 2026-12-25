// Command image-convert decodes one image, read from its input, and writes
// what its mode asks for to its output, or exits non-zero. The harness runs
// it for every image users send and the internet serves, in a process of its
// own, because decoders are complex code reading untrusted files: a crash, or
// a limit an image drives a decoder past, ends this process alone.
package main

import (
	"io"
	"os"
	"runtime"
	"runtime/debug"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/confine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
)

// A conversion runs on one processor, and the HEIC decoder on one goroutine,
// so a conversion takes one core at most.
const (
	processors     = 1
	decoderThreads = 1
)

// Within the limits, a conversion maps at most about 1.4 GiB, for a 40 MP
// 16-bit TIFF, and 950 MiB for a 40 MP 10-bit HEIC photo turned a quarter.
// The collector works to stay under softMemoryBytes, and an allocation past
// hardMemoryBytes ends the process. The kernel counts memory the runtime maps
// over address space it reserved once it is mapped, so the process may end a
// few hundred MiB past the hard limit.
const (
	softMemoryBytes = 1 << 30
	hardMemoryBytes = 2 << 30
)

// The largest images take about 3 seconds of CPU. A conversion is killed at
// cpuSeconds, the harness's deadline, in case the harness does not kill it.
const cpuSeconds = 30

// modes are what the converter is asked for, each with the most input it
// reads.
var modes = map[string]struct {
	maxInput int
	convert  func([]byte) ([]byte, error)
}{
	convert.ModeSize:      {convert.MaxImageBytes, size},
	convert.ModeCopies:    {convert.MaxImageBytes, copies},
	convert.ModeTiles:     {convert.MaxImageBytes, tiles},
	convert.ModeRemote:    {convert.MaxRemoteBytes, remote},
	convert.ModeRemoteGIF: {convert.MaxRemoteBytes, remoteGIF},
}

func main() {
	runtime.GOMAXPROCS(processors)
	debug.SetMemoryLimit(softMemoryBytes)
	if err := confine.Converter(hardMemoryBytes, cpuSeconds); err != nil {
		os.Exit(1)
	}
	if len(os.Args) != 2 {
		os.Exit(1)
	}
	mode, ok := modes[os.Args[1]]
	if !ok {
		os.Exit(1)
	}
	input, err := io.ReadAll(io.LimitReader(os.Stdin, int64(mode.maxInput)+1))
	if err != nil || len(input) > mode.maxInput {
		os.Exit(1)
	}
	output, err := mode.convert(input)
	if err != nil {
		os.Exit(1)
	}
	if _, err := os.Stdout.Write(output); err != nil {
		os.Exit(1)
	}
}
