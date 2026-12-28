package archives

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"golang.org/x/sync/semaphore"
)

// Archives are spooled to the temporary directory: a tmpfs whose size the
// enclave's configuration sets, held in the confidential VM's encrypted
// memory, which has no swap device. A request takes space as the bytes it
// spools arrive. Until it holds some, it waits while other requests hold
// it; once it does, it never waits for more, since two requests could then
// each wait for the space the other holds. One that cannot grow is told to
// retry, freeing what it holds. A request that could never fit is refused
// at once, and one whose body stops arriving is ended, freeing what it
// holds.

const (
	// scratchWait bounds how long a request waits for space before it is
	// told to retry.
	scratchWait = 2 * time.Minute
	// scratchIdle bounds how long a request's body may send nothing.
	scratchIdle = 30 * time.Second
)

var (
	errArchiveTooLarge = api.Err(413, "ARCHIVE_TOO_LARGE", "The archive needs more temporary space than this service has")
	errScratchBusy     = &api.Error{HTTP: 503, Code: "TEMP_SPACE_BUSY", Message: "Other archives are using this service's temporary space; retry shortly", Action: api.ActionRetry, RetryAfter: 30}
)

// ScratchQuota accounts temporary file bytes against the front process's
// shared scratch budget when an archive runs in an isolated worker process.
type ScratchQuota interface {
	Take(ctx context.Context, held, n int64) error
	Release(n int64)
}

type Scratch struct {
	Dir        string
	size       int64
	sem        *semaphore.Weighted
	quota      ScratchQuota
	Wait, Idle time.Duration
	// waiters counts requests waiting for space.
	waiters atomic.Int32
}

// Size reports the total temporary space budget in bytes.
func (s *Scratch) Size() int64 { return s.size }

// Waiting is how many requests are waiting for space.
func (s *Scratch) Waiting() int32 { return s.waiters.Load() }

// Empty reports whether no request holds any of the space.
func (s *Scratch) Empty() bool {
	if !s.sem.TryAcquire(s.size) {
		return false
	}
	s.sem.Release(s.size)
	return true
}

func NewScratch(dir string, size int64) *Scratch {
	return &Scratch{Dir: dir, size: size, sem: semaphore.NewWeighted(size), Wait: scratchWait, Idle: scratchIdle}
}

// NewRemoteScratch creates a Scratch rooted at an archive worker's isolated
// directory whose byte quota is accounted by quota in the front process.
func NewRemoteScratch(dir string, size int64, quota ScratchQuota) *Scratch {
	return &Scratch{Dir: dir, size: size, quota: quota, Wait: scratchWait, Idle: scratchIdle}
}

// ReserveBytes acquires n bytes from the scratch budget on behalf of an
// isolated archive worker already holding held bytes.
func (s *Scratch) ReserveBytes(ctx context.Context, held, n int64) error {
	if held+n > s.size {
		return errArchiveTooLarge
	}
	if s.sem.TryAcquire(n) {
		return nil
	}
	if held > 0 {
		return errScratchBusy
	}
	waitCtx, cancel := context.WithTimeout(ctx, s.Wait)
	defer cancel()
	s.waiters.Add(1)
	err := s.sem.Acquire(waitCtx, n)
	s.waiters.Add(-1)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errScratchBusy
	}
	return nil
}

// FreeBytes returns n bytes to the scratch budget.
func (s *Scratch) FreeBytes(n int64) {
	if n > 0 {
		s.sem.Release(n)
	}
}

// sweepScratch removes the spool files a process that ended before releasing
// them left in dir.
func sweepScratch(dir string) error {
	left, err := filepath.Glob(filepath.Join(dir, ScratchPattern))
	if err != nil {
		return err
	}
	for _, name := range left {
		if err := os.RemoveAll(name); err != nil {
			return err
		}
	}
	return nil
}

// ScratchPattern names the spool files, so a later process can tell what
// its predecessor left from anything else in the directory.
const ScratchPattern = "harness-archive-*"

// MeasuredScratch budgets the temporary directory as large as it is, once
// the spool files a previous process left in it are removed.
func MeasuredScratch() (*Scratch, error) {
	dir := os.TempDir()
	if err := sweepScratch(dir); err != nil {
		return nil, err
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(dir, &stat); err != nil {
		return nil, err
	}
	return NewScratch(dir, int64(stat.Blocks)*int64(stat.Bsize)), nil
}

// Lease is the space one request holds: what its files take.
type Lease struct {
	ctx   context.Context
	space *Scratch
	held  int64
	files []*os.File
}

// Lease starts a request's lease, which holds nothing until its files are
// written. A request expected to need more than the whole space is refused.
func (s *Scratch) Lease(ctx context.Context, expected int64) (*Lease, error) {
	if expected > s.size {
		return nil, errArchiveTooLarge
	}
	return &Lease{ctx: ctx, space: s}, nil
}

func (l *Lease) Take(n int64) error {
	if l.space.quota != nil {
		if err := l.space.quota.Take(l.ctx, l.held, n); err != nil {
			return err
		}
		l.held += n
		return nil
	}
	if err := l.space.ReserveBytes(l.ctx, l.held, n); err != nil {
		return err
	}
	l.held += n
	return nil
}

// Release deletes the lease's files and frees its space.
func (l *Lease) Release() {
	for _, f := range l.files {
		f.Close()
		os.Remove(f.Name())
	}
	l.files = nil
	if l.space.quota != nil {
		l.space.quota.Release(l.held)
	} else if l.held > 0 {
		l.space.sem.Release(l.held)
	}
	l.held = 0
}

// detach takes f out of the lease, which no longer deletes it or holds its
// space: whoever takes it releases it, after the request it was written in.
func (l *Lease) detach(f *scratchFile) {
	l.files = slices.DeleteFunc(l.files, func(file *os.File) bool { return file == f.file })
	l.held -= f.held
}

// scratchFile is a temporary file written through its lease. It is read
// back at offsets.
type scratchFile struct {
	file  *os.File
	lease *Lease
	// size is what the file holds, and held the space taken for it, which
	// a write that fell short leaves apart.
	size, held int64
}

func (l *Lease) create() (*scratchFile, error) {
	f, err := os.CreateTemp(l.space.Dir, ScratchPattern)
	if err != nil {
		return nil, err
	}
	l.files = append(l.files, f)
	return &scratchFile{file: f, lease: l}, nil
}

func (f *scratchFile) Write(p []byte) (int, error) {
	if err := f.lease.Take(int64(len(p))); err != nil {
		return 0, err
	}
	f.held += int64(len(p))
	n, err := f.file.Write(p)
	f.size += int64(n)
	return n, err
}

// release deletes a detached file and frees its space.
func (f *scratchFile) release() {
	f.file.Close()
	os.Remove(f.file.Name())
	if f.lease.space.quota != nil {
		f.lease.space.quota.Release(f.held)
	} else if f.held > 0 {
		f.lease.space.sem.Release(f.held)
	}
	f.held = 0
}

func (f *scratchFile) ReadAt(p []byte, offset int64) (int, error) {
	if offset >= f.size {
		return 0, io.EOF
	}
	if limit := f.size - offset; int64(len(p)) > limit {
		n, err := f.file.ReadAt(p[:limit], offset)
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	return f.file.ReadAt(p, offset)
}

func (f *scratchFile) Size() int64 { return f.size }

// section reads length bytes of the file from offset.
func (f *scratchFile) section(offset, length int64) *io.SectionReader {
	return io.NewSectionReader(f, offset, length)
}
