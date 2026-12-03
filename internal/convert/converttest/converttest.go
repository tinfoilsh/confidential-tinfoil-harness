// Package converttest builds the image converter for tests, so they convert
// images as the harness does, in the converter's own process.
package converttest

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
)

// converterPackage is the converter's main package, which the image builds
// with the noasm tag.
const converterPackage = "github.com/tinfoilsh/confidential-tinfoil-harness/cmd/image-convert"

// Build builds the converter into dir with the go command the tests run under,
// which keeps their GOFLAGS, and is where it is.
func Build(dir string) (string, error) {
	path := filepath.Join(dir, convert.Program)
	build := exec.Command("go", "build", "-tags", "noasm", "-o", path, converterPackage)
	if out, err := build.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build the image converter: %v\n%s", err, out)
	}
	return path, nil
}

// Fake points the harness at a converter that runs script, a shell script, in
// place of converting, until the test ends.
func Fake(t testing.TB, script string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), convert.Program)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	saved := convert.Path
	convert.Path = path
	t.Cleanup(func() { convert.Path = saved })
}

// ExtentsBomb is a HEIC whose item locations give one item entries of 65,535
// extents each, written in no bytes. The HEIC decoder holds 16 bytes for each
// extent, about a MiB for each entry, before it finds the file unreadable.
func ExtentsBomb(entries int) []byte {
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

// Main builds the converter, points the harness at it, and runs the tests.
func Main(m *testing.M) int {
	dir, err := os.MkdirTemp("", convert.Program)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)
	if convert.Path, err = Build(dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}
