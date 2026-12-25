// Package spawn starts confined worker, archive and converter processes, and
// passes file descriptors over Unix stream sockets. When run with root and the
// capabilities KILL, SETGID and SETUID, it assigns every spawned process a
// unique user and group id so the kernel isolates workers from each other and
// from the front process by discretionary access control as well as Landlock
// and seccomp.
package spawn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/confine"
)

const (
	// FirstID and IDs name the user and group ids workers run under, far above
	// image accounts and subordinate id ranges and below 2^31.
	FirstID = confine.FirstWorkerUID
	IDs     = 0x0fff0000

	// Roles the spawner starts. No arbitrary command can be requested.
	RoleWorker    byte = 1
	RoleArchive   byte = 2
	RoleConverter byte = 3

	// headerBytes frames one message on a control socket: a kind byte and a
	// 32-bit big-endian payload length. Any passed descriptors travel with the
	// header so stream sockets never merge control messages across packets.
	headerBytes = 5

	// MaxPacketBytes bounds one control packet payload.
	MaxPacketBytes = 1 << 20

	// maxDescriptors bounds the descriptors passed with one packet.
	maxDescriptors = 4

	// maxWorkerStderrBytes bounds how much log output one worker can emit to
	// container logs before the remainder is discarded.
	maxWorkerStderrBytes = 64 << 10

	// ScratchPrefix names isolated per-archive directories under ScratchRoot.
	ScratchPrefix = "harness-archive-worker-"
)

// ConverterModes are the only arguments a converter process may be given.
var ConverterModes = []string{"size", "copies", "tiles", "remote", "remote-gif"}

// Commands names the fixed binaries the spawner runs for each role.
type Commands struct {
	Self        string
	WorkerArg   string
	ArchiveArg  string
	CleanupArg  string
	Converter   string
	ScratchRoot string
}

// PacketConn exchanges framed packets and optional file descriptors over an
// AF_UNIX SOCK_STREAM socketpair. Concurrent sends are serialized; one
// goroutine reads at a time.
type PacketConn struct {
	conn    *net.UnixConn
	writeMu sync.Mutex
}

// SocketPair opens a connected pair of close-on-exec Unix stream sockets,
// returning one end wrapped as a PacketConn and the other as an *os.File ready
// to pass to a child process or over SCM_RIGHTS.
func SocketPair() (*PacketConn, *os.File, error) {
	a, b, err := rawSocketPair()
	if err != nil {
		return nil, nil, err
	}
	near, err := OpenPacketConn(a)
	if err != nil {
		b.Close()
		return nil, nil, err
	}
	return near, b, nil
}

// RawPair opens a connected pair of close-on-exec Unix stream files.
func RawPair() (*os.File, *os.File, error) {
	return rawSocketPair()
}

func rawSocketPair() (*os.File, *os.File, error) {
	ends, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		return nil, nil, err
	}
	syscall.CloseOnExec(ends[0])
	syscall.CloseOnExec(ends[1])
	return os.NewFile(uintptr(ends[0]), "unixpair"), os.NewFile(uintptr(ends[1]), "unixpair"), nil
}

// OpenPacketConn takes ownership of file, closing its original descriptor once
// duplicated by net.FileConn.
func OpenPacketConn(file *os.File) (*PacketConn, error) {
	defer file.Close()
	conn, err := net.FileConn(file)
	if err != nil {
		return nil, err
	}
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		conn.Close()
		return nil, errors.New("spawn: expected a Unix socket")
	}
	return &PacketConn{conn: unixConn}, nil
}

// Send writes a packet of kind with payload and optional passed descriptors.
func (p *PacketConn) Send(kind byte, payload []byte, files ...*os.File) error {
	if len(payload) > MaxPacketBytes {
		return errors.New("spawn: packet exceeds maximum size")
	}
	if len(files) > maxDescriptors {
		return errors.New("spawn: too many descriptors in packet")
	}
	var header [headerBytes]byte
	header[0] = kind
	binary.BigEndian.PutUint32(header[1:], uint32(len(payload)))

	var oob []byte
	if len(files) > 0 {
		fds := make([]int, len(files))
		for i, f := range files {
			fds[i] = int(f.Fd())
		}
		oob = syscall.UnixRights(fds...)
	}

	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if len(oob) > 0 {
		n, _, err := p.conn.WriteMsgUnix(header[:], oob, nil)
		if err != nil {
			return err
		}
		if n < headerBytes {
			if _, err := p.conn.Write(header[n:]); err != nil {
				return err
			}
		}
	} else {
		if _, err := p.conn.Write(header[:]); err != nil {
			return err
		}
	}
	if len(payload) > 0 {
		_, err := p.conn.Write(payload)
		return err
	}
	return nil
}

// Receive reads the next packet and any descriptors sent with it.
func (p *PacketConn) Receive() (kind byte, payload []byte, files []*os.File, err error) {
	var header [headerBytes]byte
	rights := make([]byte, syscall.CmsgSpace(maxDescriptors*4))
	n, oobn, _, _, err := p.conn.ReadMsgUnix(header[:], rights)
	if oobn > 0 {
		parsed, parseErr := parseFiles(rights[:oobn])
		if parseErr != nil {
			closeFiles(parsed)
			return 0, nil, nil, parseErr
		}
		files = parsed
	}
	if err != nil {
		closeFiles(files)
		return 0, nil, nil, err
	}
	if n == 0 {
		closeFiles(files)
		return 0, nil, nil, io.EOF
	}
	if n < headerBytes {
		if _, err := io.ReadFull(p.conn, header[n:]); err != nil {
			closeFiles(files)
			return 0, nil, nil, err
		}
	}
	size := binary.BigEndian.Uint32(header[1:])
	if size > MaxPacketBytes {
		closeFiles(files)
		return 0, nil, nil, errors.New("spawn: incoming packet exceeds maximum size")
	}
	if size > 0 {
		payload = make([]byte, size)
		if _, err := io.ReadFull(p.conn, payload); err != nil {
			closeFiles(files)
			return 0, nil, nil, err
		}
	}
	return header[0], payload, files, nil
}

func (p *PacketConn) Close() error { return p.conn.Close() }

func (p *PacketConn) SetReadDeadline(t time.Time) error { return p.conn.SetReadDeadline(t) }

func parseFiles(oob []byte) ([]*os.File, error) {
	messages, err := syscall.ParseSocketControlMessage(oob)
	if err != nil {
		return nil, err
	}
	var files []*os.File
	for _, msg := range messages {
		fds, err := syscall.ParseUnixRights(&msg)
		if err != nil {
			return files, err
		}
		for _, fd := range fds {
			syscall.CloseOnExec(fd)
			files = append(files, os.NewFile(uintptr(fd), "passed"))
		}
	}
	return files, nil
}

func closeFiles(files []*os.File) {
	for _, f := range files {
		if f != nil {
			f.Close()
		}
	}
}

// ids hands out non-overlapping worker user ids in FIFO reuse order.
type ids struct {
	mu    sync.Mutex
	next  uint32
	taken map[uint32]bool
}

func newIDPool() *ids { return &ids{taken: map[uint32]bool{}} }

func (i *ids) take() (uint32, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if len(i.taken) == IDs {
		return 0, errors.New("spawn: every worker id is in use")
	}
	for i.taken[FirstID+i.next] {
		i.next = (i.next + 1) % IDs
	}
	id := FirstID + i.next
	i.next = (i.next + 1) % IDs
	i.taken[id] = true
	return id, nil
}

func (i *ids) free(id uint32) {
	i.mu.Lock()
	defer i.mu.Unlock()
	delete(i.taken, id)
}

// ErrFailed reports that a spawned process exited with a non-zero status.
var ErrFailed = errors.New("spawn: process exited non-zero")

// Process represents a running child started directly or through a spawner.
type Process struct {
	PID  int
	Stop func()
	Gone <-chan struct{}
	err  error
}

// Wait blocks until the process has ended and returns ErrFailed if it did not
// exit cleanly.
func (p *Process) Wait() error {
	<-p.Gone
	return p.err
}

// Starter starts workers, archive runners and image converters.
type Starter interface {
	StartWorker(link, helper *os.File) (*Process, error)
	StartArchive(scratchName string, link, helper *os.File) (*Process, error)
	StartConverter(mode string, stdin, stdout *os.File) (*Process, error)
}

// Direct starts child processes directly under the calling user, for systems
// or CVM image lines where the container does not start as a root spawner.
type Direct struct {
	Commands Commands
}

func (d Direct) StartWorker(link, helper *os.File) (*Process, error) {
	return startLocal([]string{d.Commands.Self, d.Commands.WorkerArg}, nil, nil, []*os.File{link, helper}, true, 0, nil)
}

func (d Direct) StartArchive(scratchName string, link, helper *os.File) (*Process, error) {
	dir, err := checkedScratchDir(d.Commands.ScratchRoot, scratchName)
	if err != nil {
		return nil, err
	}
	return startLocal([]string{d.Commands.Self, d.Commands.ArchiveArg, dir}, nil, nil, []*os.File{link, helper}, true, 0, func(error) {
		_ = os.RemoveAll(dir)
	})
}

func (d Direct) StartConverter(mode string, stdin, stdout *os.File) (*Process, error) {
	if !slices.Contains(ConverterModes, mode) {
		return nil, fmt.Errorf("spawn: unknown converter mode %q", mode)
	}
	return startLocal([]string{d.Commands.Converter, mode}, stdin, stdout, nil, false, 0, nil)
}

func checkedScratchDir(root, name string) (string, error) {
	if root == "" {
		root = os.TempDir()
	}
	if !strings.HasPrefix(name, ScratchPrefix) || len(name) <= len(ScratchPrefix) || len(name) > 128 {
		return "", errors.New("spawn: invalid archive scratch name")
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return "", errors.New("spawn: invalid archive scratch name")
		}
	}
	cleanRoot := filepath.Clean(root)
	dir := filepath.Join(cleanRoot, name)
	if filepath.Dir(dir) != cleanRoot {
		return "", errors.New("spawn: archive scratch escapes root")
	}
	return dir, nil
}

func startLocal(argv []string, stdin, stdout *os.File, extra []*os.File, boundedLog bool, uid uint32, afterWait func(error)) (*Process, error) {
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = []string{}
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.ExtraFiles = extra
	cmd.SysProcAttr = childProcAttr(uid)

	var stderrR *os.File
	if boundedLog {
		r, w, err := os.Pipe()
		if err != nil {
			return nil, err
		}
		stderrR = r
		cmd.Stderr = w
		defer w.Close()
	}
	if err := cmd.Start(); err != nil {
		if stderrR != nil {
			stderrR.Close()
		}
		return nil, err
	}
	if stderrR != nil {
		go drainBoundedStderr(stderrR)
	}
	gone := make(chan struct{})
	proc := &Process{
		PID:  cmd.Process.Pid,
		Stop: func() { _ = cmd.Process.Kill() },
		Gone: gone,
	}
	go func() {
		waitErr := cmd.Wait()
		if waitErr != nil {
			proc.err = ErrFailed
		}
		if afterWait != nil {
			afterWait(proc.err)
		}
		close(gone)
	}()
	return proc, nil
}

func drainBoundedStderr(r *os.File) {
	defer r.Close()
	_, _ = io.Copy(os.Stderr, io.LimitReader(r, maxWorkerStderrBytes))
	_, _ = io.Copy(io.Discard, r)
}

// Serve runs the privilege-separated spawner loop over requests until the
// front closes its socket. With identities, every child runs under a unique
// user and group id from [FirstID, FirstID+IDs).
func Serve(requests *os.File, commands Commands, identities bool) error {
	conn, err := OpenPacketConn(requests)
	if err != nil {
		return err
	}
	defer conn.Close()
	stopAll := make(chan struct{})
	var active sync.WaitGroup
	defer func() {
		close(stopAll)
		active.Wait()
	}()
	pool := newIDPool()
	for {
		role, payload, files, err := conn.Receive()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read spawner request: %w", err)
		}
		startErr := serveRequest(role, string(payload), files, commands, pool, identities, stopAll, &active)
		if startErr != nil {
			slog.Error("start child process", "role", role, "error", startErr)
		}
		closeFiles(files)
	}
}

func serveRequest(role byte, arg string, files []*os.File, commands Commands, pool *ids, identities bool, stopAll <-chan struct{}, active *sync.WaitGroup) error {
	if len(files) != 3 {
		return errors.New("spawn: expected three descriptors")
	}
	lease, err := net.FileConn(files[2])
	if err != nil {
		return err
	}

	var (
		argv       []string
		stdin      *os.File
		stdout     *os.File
		extra      []*os.File
		boundedLog bool
		scratchDir string
	)
	switch role {
	case RoleWorker:
		if arg != "" {
			lease.Close()
			return errors.New("spawn: unexpected worker argument")
		}
		argv = []string{commands.Self, commands.WorkerArg}
		extra = []*os.File{files[0], files[1]}
		boundedLog = true
	case RoleArchive:
		dir, err := checkedScratchDir(commands.ScratchRoot, arg)
		if err != nil {
			lease.Close()
			return err
		}
		scratchDir = dir
		argv = []string{commands.Self, commands.ArchiveArg, dir}
		extra = []*os.File{files[0], files[1]}
		boundedLog = true
	case RoleConverter:
		if !slices.Contains(ConverterModes, arg) {
			lease.Close()
			return fmt.Errorf("spawn: unknown converter mode %q", arg)
		}
		argv = []string{commands.Converter, arg}
		stdin, stdout = files[0], files[1]
	default:
		lease.Close()
		return fmt.Errorf("spawn: unknown role %d", role)
	}

	var uid uint32
	if identities {
		uid, err = pool.take()
		if err != nil {
			lease.Close()
			return err
		}
	}

	var leaseMu sync.Mutex
	cleanup := func(exitErr error) {
		defer active.Done()
		if scratchDir != "" {
			removeScratch(commands, scratchDir, uid)
		}
		if identities {
			pool.free(uid)
		}
		status := byte(0)
		if exitErr != nil {
			status = 1
		}
		leaseMu.Lock()
		_, _ = lease.Write([]byte{status})
		lease.Close()
		leaseMu.Unlock()
	}

	active.Add(1)
	leaseMu.Lock()
	proc, err := startLocal(argv, stdin, stdout, extra, boundedLog, uid, cleanup)
	if err != nil {
		leaseMu.Unlock()
		active.Done()
		if identities {
			pool.free(uid)
		}
		lease.Close()
		return err
	}
	var pidBuf [4]byte
	binary.BigEndian.PutUint32(pidBuf[:], uint32(proc.PID))
	_, _ = lease.Write(pidBuf[:])
	leaseMu.Unlock()
	done := make(chan struct{})
	go func() {
		select {
		case <-stopAll:
			proc.Stop()
		case <-done:
		}
	}()
	go func() {
		_, _ = io.Copy(io.Discard, lease)
		close(done)
		proc.Stop()
	}()
	return nil
}

// removeScratch deletes an archive worker's 0700 scratch directory as the uid
// that owns it, so a root spawner needs neither CAP_DAC_OVERRIDE nor CAP_CHOWN.
func removeScratch(commands Commands, dir string, uid uint32) {
	if uid == 0 || commands.CleanupArg == "" {
		_ = os.RemoveAll(dir)
		return
	}
	clean := exec.Command(commands.Self, commands.CleanupArg, dir)
	clean.Env = []string{}
	clean.SysProcAttr = childProcAttr(uid)
	_ = clean.Run()
}

// CleanScratch removes an archive worker's isolated scratch directory when
// invoked as the cleanup subcommand under that worker's user id.
func CleanScratch(dir string) error {
	base := filepath.Base(dir)
	if !strings.HasPrefix(base, ScratchPrefix) {
		return errors.New("spawn: refusing to remove non-scratch directory")
	}
	return os.RemoveAll(dir)
}

// Client asks a privilege-separated spawner process to start children.
type Client struct {
	requests *PacketConn
}

func NewClient(requests *os.File) (*Client, error) {
	conn, err := OpenPacketConn(requests)
	if err != nil {
		return nil, err
	}
	return &Client{requests: conn}, nil
}

func (c *Client) Close() error { return c.requests.Close() }

func (c *Client) StartWorker(link, helper *os.File) (*Process, error) {
	return c.request(RoleWorker, "", link, helper)
}

func (c *Client) StartArchive(scratchName string, link, helper *os.File) (*Process, error) {
	return c.request(RoleArchive, scratchName, link, helper)
}

func (c *Client) StartConverter(mode string, stdin, stdout *os.File) (*Process, error) {
	return c.request(RoleConverter, mode, stdin, stdout)
}

func (c *Client) request(role byte, arg string, first, second *os.File) (*Process, error) {
	ours, theirs, err := RawPair()
	if err != nil {
		return nil, err
	}
	leaseConn, err := net.FileConn(ours)
	ours.Close()
	if err != nil {
		theirs.Close()
		return nil, err
	}
	lease, ok := leaseConn.(*net.UnixConn)
	if !ok {
		theirs.Close()
		leaseConn.Close()
		return nil, errors.New("spawn: lease is not a Unix socket")
	}
	sendErr := c.requests.Send(role, []byte(arg), first, second, theirs)
	theirs.Close()
	if sendErr != nil {
		lease.Close()
		return nil, sendErr
	}
	_ = lease.SetReadDeadline(time.Now().Add(15 * time.Second))
	var pidBuf [4]byte
	if _, err := io.ReadFull(lease, pidBuf[:]); err != nil {
		lease.Close()
		return nil, err
	}
	_ = lease.SetReadDeadline(time.Time{})
	gone := make(chan struct{})
	proc := &Process{
		PID:  int(binary.BigEndian.Uint32(pidBuf[:])),
		Stop: func() { _ = lease.CloseWrite() },
		Gone: gone,
	}
	go func() {
		var status [1]byte
		n, _ := io.ReadFull(lease, status[:])
		if n != 1 || status[0] != 0 {
			proc.err = ErrFailed
		}
		_, _ = io.Copy(io.Discard, lease)
		lease.Close()
		close(gone)
	}()
	return proc, nil
}
