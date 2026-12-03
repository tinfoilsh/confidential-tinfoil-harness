package convert

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// No more than maxConverters converters run at once: a conversion past them
// waits until one of them finishes, and one whose caller leaves while it waits
// is told so without a converter started for it.
func TestConversionsPastTheLimitWait(t *testing.T) {
	dir := t.TempDir()
	started := filepath.Join(dir, "started")
	// Each converter adds its process id to started, waits until the test
	// writes to a pipe named for it, and answers that the image is 1x1.
	script := fmt.Sprintf(`#!/bin/sh
/usr/bin/mkfifo %[1]s/$$ && /bin/echo $$ >> %[2]s && read line < %[1]s/$$
printf '\0\0\0\1\0\0\0\1'
`, dir, started)
	path := filepath.Join(dir, Program)
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	saved := Path
	Path = path
	t.Cleanup(func() { Path = saved })

	running := func() []string {
		b, _ := os.ReadFile(started)
		return strings.Fields(string(b))
	}
	// A converter starts within moments of its conversion's turn.
	const startWithin = 10 * time.Second
	until := func(n int) []string {
		t.Helper()
		for give := time.Now().Add(startWithin); len(running()) < n; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(give) {
				t.Fatalf("%d converters started, not %d", len(running()), n)
			}
		}
		return running()
	}
	release := func(pid string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, pid), []byte("\n"), 0); err != nil {
			t.Fatal(err)
		}
	}
	type size struct {
		width, height int
		err           error
	}
	sizes := make(chan size, maxConverters+1)
	measure := func() {
		width, height, err := Size(context.Background(), []byte("image"))
		sizes <- size{width, height, err}
	}
	for range maxConverters {
		go measure()
	}
	holders := until(maxConverters)

	const waitedOut = 300 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), waitedOut)
	defer cancel()
	left := make(chan error, 1)
	go func() {
		_, _, err := Size(ctx, []byte("image"))
		left <- err
	}()
	select {
	case err := <-left:
		if !errors.Is(err, context.DeadlineExceeded) || len(running()) != maxConverters {
			t.Fatalf("a conversion that left while %d converters ran: %v, with %d started", maxConverters, err, len(running()))
		}
	case <-time.After(startWithin):
		t.Fatal("a conversion whose caller left kept waiting")
	}

	go measure()
	release(holders[0])
	if got := <-sizes; got != (size{1, 1, nil}) {
		t.Fatalf("a released conversion: %+v", got)
	}
	waiter := until(maxConverters + 1)[maxConverters]
	for _, pid := range append(holders[1:], waiter) {
		release(pid)
	}
	for range maxConverters {
		if got := <-sizes; got != (size{1, 1, nil}) {
			t.Fatalf("a conversion after the limit: %+v", got)
		}
	}
}
