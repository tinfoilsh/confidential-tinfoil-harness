package convert

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// A converter starts within moments of its conversion's turn.
const startWithin = 10 * time.Second

// heldConverters stands in converters that each add their process id to a
// list, wait until the test releases them, and answer that the image is 1x1.
type heldConverters struct {
	t   *testing.T
	dir string
}

func holdConverters(t *testing.T) heldConverters {
	dir := t.TempDir()
	script := fmt.Sprintf(`#!/bin/sh
/usr/bin/mkfifo %[1]s/$$ && /bin/echo $$ >> %[1]s/started && read line < %[1]s/$$
printf '\0\0\0\1\0\0\0\1'
`, dir)
	path := filepath.Join(dir, Program)
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	saved := Path
	Path = path
	t.Cleanup(func() { Path = saved })
	return heldConverters{t, dir}
}

func (c heldConverters) running() []string {
	b, _ := os.ReadFile(filepath.Join(c.dir, "started"))
	return strings.Fields(string(b))
}

// until is the converters started once n have.
func (c heldConverters) until(n int) []string {
	c.t.Helper()
	for give := time.Now().Add(startWithin); len(c.running()) < n; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(give) {
			c.t.Fatalf("%d converters started, not %d", len(c.running()), n)
		}
	}
	return c.running()
}

func (c heldConverters) release(pid string) {
	c.t.Helper()
	if err := os.WriteFile(filepath.Join(c.dir, pid), []byte("\n"), 0); err != nil {
		c.t.Fatal(err)
	}
}

// No more than maxConverters converters run at once: a conversion past them
// waits until one of them finishes, and one whose caller leaves while it waits
// is told so without a converter started for it.
func TestConversionsPastTheLimitWait(t *testing.T) {
	converters := holdConverters(t)
	running, until, release := converters.running, converters.until, converters.release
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

// Images fetched from the web take no more than their share of the
// converters, so the images users send still find one. One that finds its
// share taken, or every converter taken by the images users send, waits
// only so long for one.
func TestAFetchedImageWaitsOnlySoLongForAConverter(t *testing.T) {
	saved := remoteWait
	remoteWait = 300 * time.Millisecond
	t.Cleanup(func() { remoteWait = saved })
	image := []byte("image")
	for name, taken := range map[string]struct {
		converters int
		convert    func()
	}{
		"its share":       {cap(remoteConverters), func() { Remote(context.Background(), image) }},
		"every converter": {maxConverters, func() { Size(context.Background(), image) }},
	} {
		t.Run(name, func(t *testing.T) {
			converters := holdConverters(t)
			var converting sync.WaitGroup
			for range taken.converters {
				converting.Go(taken.convert)
			}
			holders := converters.until(taken.converters)
			ctx, cancel := context.WithTimeout(context.Background(), startWithin)
			defer cancel()
			if _, _, err := Remote(ctx, image); !errors.Is(err, ErrBusy) || len(converters.running()) != len(holders) {
				t.Fatalf("an image fetched with %s taken: %v, with %d converters started", name, err, len(converters.running()))
			}
			for _, pid := range holders {
				converters.release(pid)
			}
			converting.Wait()
		})
	}
}
