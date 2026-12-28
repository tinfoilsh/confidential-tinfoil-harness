package bunker

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"
	"sync"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

// sshSession is a Session over an SSH connection of its own to a ready
// Bunker, which closes with it. It holds no key: the connection
// authenticated when it opened.
type sshSession struct {
	conn        *ssh.Client
	attestation Attestation

	mu     sync.Mutex
	closed bool
	files  *sftp.Client
}

var _ Session = (*sshSession)(nil)

var errClosed = errors.New("bunker: the session is closed")

// errNoChat is a command or file for a chat without a directory.
var errNoChat = errors.New("bunker: the chat has no directory; create it first")

// lost wraps a failure of the connection itself, which no retry on the same
// connection mends, as ErrUnavailable.
func (s *sshSession) lost(err error) error {
	return fmt.Errorf("%w: %w", ErrUnavailable, err)
}

// ended is err, or ctx's error once ctx has ended, which closed the
// connection under the step that failed.
func ended(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// interrupted is a connection lost once a command may have started.
func (s *sshSession) interrupted(err error) error {
	return fmt.Errorf("%w: %w: %w", ErrUnavailable, ErrInterrupted, err)
}

// sftpClient is the session's SFTP client, opened on first use.
func (s *sshSession) sftpClient() (*sftp.Client, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errClosed
	}
	if s.files == nil {
		files, err := sftp.NewClient(s.conn)
		if err != nil {
			return nil, s.lost(err)
		}
		s.files = files
	}
	return s.files, nil
}

// fileError keeps a refusal the Bunker's SFTP server answered, a status the
// request caused, apart from the connection failing.
func (s *sshSession) fileError(err error) error {
	var status *sftp.StatusError
	if err == nil || errors.As(err, &status) || errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrExist) || errors.Is(err, fs.ErrPermission) {
		return err
	}
	return s.lost(err)
}

func (s *sshSession) open() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errClosed
	}
	return nil
}

func (s *sshSession) CreateChat(ctx context.Context, chatID string) error {
	dir, err := ChatDir(chatID)
	if err != nil {
		return err
	}
	return s.harnessCommand(ctx, "mkdir -p -- "+shellQuote(dir))
}

// removeTree is a command line that removes the directories its arguments
// name and all they hold, making each writable first, as a command may
// have left one that is not. A path that is not there is skipped.
const removeTree = `for d do chmod -R u+rwx -- "$d" 2>/dev/null; rm -rf -- "$d" || exit 1; done`

func (s *sshSession) DeleteChat(ctx context.Context, chatID string) error {
	dir, err := ChatDir(chatID)
	if err != nil {
		return err
	}
	sourceDir, err := ResearchSourceDir(chatID)
	if err != nil {
		return err
	}
	return s.harnessCommand(ctx, "sh -c "+shellQuote(removeTree)+" sh "+shellQuote(dir, sourceDir, ChatInputsDir+"/"+chatID))
}

func (s *sshSession) DeleteAllChats(ctx context.Context) error {
	return s.harnessCommand(ctx,
		"([ ! -d "+shellQuote(ChatsDir)+" ] || find "+shellQuote(ChatsDir)+" -mindepth 1 -maxdepth 1 -exec sh -c "+shellQuote(removeTree)+" sh {} +) && "+
			"([ ! -d "+shellQuote(ChatInputsDir)+" ] || find "+shellQuote(ChatInputsDir)+" -mindepth 1 -maxdepth 1 -exec sh -c "+shellQuote(removeTree)+" sh {} +) && "+
			"([ ! -d "+shellQuote(ProjectInputsDir)+" ] || find "+shellQuote(ProjectInputsDir)+" -mindepth 1 -maxdepth 1 -exec sh -c "+shellQuote(removeTree)+" sh {} +) && "+
			"([ ! -d "+shellQuote(ResearchSourcesDir)+" ] || find "+shellQuote(ResearchSourcesDir)+" -mindepth 1 -maxdepth 1 -exec sh -c "+shellQuote(removeTree)+" sh {} +)")
}

// harnessCommand runs a command the harness built from checked chat ids,
// outside any sandbox, and fails unless it exits 0.
func (s *sshSession) harnessCommand(ctx context.Context, command string) error {
	if err := s.open(); err != nil {
		return err
	}
	_, errOut, code, err := runSimple(ctx, s.conn, command, nil)
	if errors.Is(err, ErrConnectionLost) {
		return s.lost(err)
	}
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("bunker: %q exited %d: %s", command, code, clip(errOut))
	}
	return nil
}

// chatDirExists refuses a chat without a directory.
func (s *sshSession) chatDirExists(files *sftp.Client, dir string) error {
	info, err := files.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return errNoChat
	}
	if err != nil {
		return s.fileError(err)
	}
	if !info.IsDir() {
		return errNoChat
	}
	return nil
}

// RunCommand runs script in the chat's sandbox (SandboxArgs), the script
// on stdin, until ctx ends. The command's own exit status comes back, with
// stdout and stderr each cut at MaxOutput. One that writes more than
// maxDrained to either stream is killed and reported with exit status 137.
// When ctx ends, its deadline included, the command is killed and ctx's
// error returned at once; the sandbox's own timeout ends a command the
// harness could not kill.
func (s *sshSession) RunCommand(ctx context.Context, chatID, script string, mounts ...ReadOnlyMount) (Result, error) {
	command, err := sandboxCommand(chatID, true, mounts...)
	if err != nil {
		return Result{}, err
	}
	dir, _ := ChatDir(chatID)
	// Until the command starts, a step that takes no context ends with
	// ctx by closing the connection.
	stop := closeOnDone(ctx, s.conn)
	defer stop()
	files, err := s.sftpClient()
	if err != nil {
		return Result{}, ended(ctx, err)
	}
	if err := s.chatDirExists(files, dir); err != nil {
		return Result{}, ended(ctx, err)
	}
	return s.execSandboxed(ctx, command, script, stop)
}

func (s *sshSession) RunSubtaskCommand(ctx context.Context, chatID, subtaskID, script string, mounts ...ReadOnlyMount) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	command, err := subtaskSandboxCommand(chatID, subtaskID, mounts...)
	if err != nil {
		return Result{}, err
	}
	dir, _ := ChatDir(chatID)
	subDir, _ := SubtaskDir(chatID, subtaskID)
	files, err := s.sftpClient()
	if err != nil {
		return Result{}, ended(ctx, err)
	}
	if err := s.chatDirExists(files, dir); err != nil {
		return Result{}, ended(ctx, err)
	}
	if err := files.MkdirAll(subDir); err != nil {
		return Result{}, ended(ctx, s.fileError(err))
	}
	if err := s.confined(files, subDir); err != nil {
		return Result{}, ended(ctx, err)
	}
	return s.execSandboxed(ctx, command, script, nil)
}

func (s *sshSession) execSandboxed(ctx context.Context, command, script string, stop func() bool) (Result, error) {
	session, err := s.conn.NewSession()
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		return Result{}, s.lost(err)
	}
	defer session.Close()
	overflow := make(chan struct{})
	var once sync.Once
	stdout := &drainedBuffer{cappedBuffer: cappedBuffer{limit: MaxOutput}, overflow: func() { once.Do(func() { close(overflow) }) }}
	stderr := &drainedBuffer{cappedBuffer: cappedBuffer{limit: MaxOutput}, overflow: stdout.overflow}
	session.Stdout, session.Stderr = stdout, stderr
	session.Stdin = strings.NewReader(script)
	if err := session.Start(command); err != nil {
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		return Result{}, s.interrupted(err)
	}
	done := make(chan error, 1)
	go func() { done <- session.Wait() }()
	kill := func() { abandon(s.conn, session, done) }
	if stop != nil && !stop() {
		// ctx ended as the command started, and closed the connection.
		kill()
		return Result{}, ctx.Err()
	}
	overflowed := false
	select {
	case err = <-done:
	case <-ctx.Done():
		kill()
		return Result{}, ctx.Err()
	case <-overflow:
		kill()
		overflowed = true
	}
	result := Result{Stdout: stdout.Bytes(), Stderr: stderr.Bytes(), Truncated: stdout.truncated() || stderr.truncated()}
	if overflowed {
		result.ExitCode = 137
		result.Stderr = append(result.Stderr, "\n[bunker: the command was stopped after writing too much output]"...)
		return result, nil
	}
	var exit *ssh.ExitError
	switch {
	case err == nil:
	case errors.As(err, &exit):
		result.ExitCode = exitCode(exit)
	case ctx.Err() != nil:
		return Result{}, ctx.Err()
	default:
		return Result{}, s.interrupted(err)
	}
	return result, nil
}

func (s *sshSession) PutSubtaskFile(ctx context.Context, chatID, subtaskID, name string, r io.Reader) error {
	target, err := SubtaskFilePath(chatID, subtaskID, name)
	if err != nil {
		return err
	}
	subDir, _ := SubtaskDir(chatID, subtaskID)
	if err := s.harnessCommand(ctx, "mkdir -p -- "+shellQuote(subDir)); err != nil {
		return err
	}
	defer closeOnDone(ctx, s.conn)()
	files, err := s.sftpClient()
	if err != nil {
		return ended(ctx, err)
	}
	if err := s.confined(files, subDir); err != nil {
		return ended(ctx, err)
	}
	return s.writeAtomic(ctx, files, subDir, target, r)
}

// exitCode is a command's exit status, or 128 plus the signal that ended
// it, as a shell reports one.
func exitCode(exit *ssh.ExitError) int {
	if exit.Signal() == "" {
		return exit.ExitStatus()
	}
	if n, ok := signalNumbers[ssh.Signal(exit.Signal())]; ok {
		return 128 + n
	}
	return 128
}

var signalNumbers = map[ssh.Signal]int{
	ssh.SIGHUP: 1, ssh.SIGINT: 2, ssh.SIGQUIT: 3, ssh.SIGILL: 4, ssh.SIGABRT: 6, ssh.SIGFPE: 8,
	ssh.SIGKILL: 9, ssh.SIGSEGV: 11, ssh.SIGPIPE: 13, ssh.SIGALRM: 14, ssh.SIGTERM: 15, ssh.SIGUSR1: 10, ssh.SIGUSR2: 12,
}

// drainedBuffer is a cappedBuffer that reports, once, a stream that wrote
// more than maxDrained.
type drainedBuffer struct {
	cappedBuffer
	overflow func()
}

func (d *drainedBuffer) Write(p []byte) (int, error) {
	n, err := d.cappedBuffer.Write(p)
	if d.written > maxDrained {
		d.overflow()
	}
	return n, err
}

// confined checks that p, an absolute path within the chat's directory,
// resolves to itself on the Bunker: no component of it is a symbolic link
// that a command in the sandbox could have left to lead elsewhere. A
// command running at the same moment could still swap a component between
// this check and the file's use; the window is the one round trip.
func (s *sshSession) confined(files *sftp.Client, p string) error {
	real, err := files.RealPath(p)
	if err != nil {
		return s.fileError(err)
	}
	if real != p {
		return errPath
	}
	return nil
}

// partialPrefix starts the name a file PutFile writes has until it is
// renamed into place: the prefix, then a digest of the name it is for, so a
// write a lost connection left behind is found by the next write of that
// name.
func partialPrefix(dir, name string) string {
	sum := sha256.Sum256([]byte(name))
	return dir + "/.tinfoil-partial-" + hex.EncodeToString(sum[:8]) + "-"
}

// PutFile writes r to name, a plain name, at the top of the chat's
// directory, which no command in its sandbox can replace. It writes a new
// file beside it and renames it into place, so a symbolic link at name is
// replaced, not followed, and a reader never sees half a file. Partial
// files an earlier write of the same name left, as one cut off by a lost
// connection does, are removed first, as far as they can be.
func (s *sshSession) PutFile(ctx context.Context, chatID, name string, r io.Reader) error {
	target, err := FilePath(chatID, name)
	if err != nil {
		return err
	}
	dir, _ := ChatDir(chatID)
	if path.Dir(target) != dir {
		return errPath
	}
	defer closeOnDone(ctx, s.conn)()
	files, err := s.sftpClient()
	if err != nil {
		return ended(ctx, err)
	}
	if err := s.chatDirExists(files, dir); err != nil {
		return err
	}
	if err := s.confined(files, dir); err != nil {
		return err
	}
	return s.writeAtomic(ctx, files, dir, target, r)
}

func (s *sshSession) writeAtomic(ctx context.Context, files *sftp.Client, dir, target string, r io.Reader) error {
	prefix := partialPrefix(dir, path.Base(target))
	if stale, err := files.Glob(prefix + "*"); err == nil {
		for _, p := range stale {
			files.Remove(p)
		}
	}
	var suffix [8]byte
	rand.Read(suffix[:])
	partial := prefix + hex.EncodeToString(suffix[:])
	// O_EXCL refuses an existing name, a symbolic link included.
	f, err := files.OpenFile(partial, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return ended(ctx, s.fileError(err))
	}
	stop := context.AfterFunc(ctx, func() { f.Close() })
	_, err = f.ReadFrom(r)
	stop()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = files.PosixRename(partial, target)
	}
	if err != nil {
		files.Remove(partial)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ended(ctx, s.fileError(err))
	}
	return nil
}

func (s *sshSession) ProjectFiles(ctx context.Context, projectKey string, versions ...string) (map[string]map[string]int64, error) {
	dir, err := InputDir(projectKey)
	if err != nil {
		return nil, err
	}
	defer closeOnDone(ctx, s.conn)()
	files, err := s.sftpClient()
	if err != nil {
		return nil, ended(ctx, err)
	}
	if len(versions) == 0 {
		all, err := files.ReadDir(dir)
		if errors.Is(err, fs.ErrNotExist) {
			return map[string]map[string]int64{}, nil
		}
		if err != nil {
			return nil, ended(ctx, s.fileError(err))
		}
		for _, v := range all {
			if v.IsDir() && CheckCacheKey(v.Name()) == nil {
				versions = append(versions, v.Name())
			}
		}
	}
	listed := make(map[string]map[string]int64, len(versions))
	for _, v := range versions {
		if err := CheckCacheKey(v); err != nil {
			return nil, err
		}
		entries, err := files.ReadDir(dir + "/" + v)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, ended(ctx, s.fileError(err))
		}
		byName := make(map[string]int64, len(entries))
		for _, e := range entries {
			if e.Mode().IsRegular() {
				byName[e.Name()] = e.Size()
			}
		}
		listed[v] = byName
	}
	return listed, nil
}

func (s *sshSession) PutProjectFile(ctx context.Context, projectKey, versionKey, name string, r io.Reader) error {
	target, err := ProjectInputPath(projectKey, versionKey, name)
	if err != nil {
		return err
	}
	dir, _ := ProjectVersionDir(projectKey, versionKey)
	if err := s.harnessCommand(ctx, "mkdir -p -- "+shellQuote(dir)); err != nil {
		return err
	}
	defer closeOnDone(ctx, s.conn)()
	files, err := s.sftpClient()
	if err != nil {
		return ended(ctx, err)
	}
	if err := s.confined(files, dir); err != nil {
		return ended(ctx, err)
	}
	return s.writeAtomic(ctx, files, dir, target, r)
}

func (s *sshSession) GetProjectFile(ctx context.Context, projectKey, versionKey, name string) (io.ReadCloser, error) {
	target, err := ProjectInputPath(projectKey, versionKey, name)
	if err != nil {
		return nil, err
	}
	stop := closeOnDone(ctx, s.conn)
	files, err := s.sftpClient()
	if err != nil {
		stop()
		return nil, ended(ctx, err)
	}
	info, err := files.Lstat(target)
	if errors.Is(err, fs.ErrNotExist) {
		stop()
		return nil, fs.ErrNotExist
	}
	if err != nil {
		stop()
		return nil, ended(ctx, s.fileError(err))
	}
	if !info.Mode().IsRegular() {
		stop()
		return nil, ErrNotFile
	}
	if err := s.confined(files, target); err != nil {
		stop()
		return nil, ended(ctx, err)
	}
	f, err := files.Open(target)
	if err != nil {
		stop()
		return nil, ended(ctx, s.fileError(err))
	}
	return &projectFile{ctx: ctx, s: s, f: f, stop: stop}, nil
}

type projectFile struct {
	ctx  context.Context
	s    *sshSession
	f    *sftp.File
	stop func() bool
	once sync.Once
}

func (p *projectFile) Read(b []byte) (int, error) {
	n, err := p.f.Read(b)
	if err != nil && !errors.Is(err, io.EOF) {
		return n, ended(p.ctx, p.s.fileError(err))
	}
	return n, err
}

func (p *projectFile) Close() error {
	var err error
	p.once.Do(func() {
		err = p.f.Close()
		p.stop()
	})
	return err
}

func (s *sshSession) PruneProjectVersions(ctx context.Context, projectKey string, keep map[string]bool) error {
	dir, err := InputDir(projectKey)
	if err != nil {
		return err
	}
	for versionKey := range keep {
		if err := CheckCacheKey(versionKey); err != nil {
			return err
		}
	}
	if len(keep) == 0 {
		return s.harnessCommand(ctx, "sh -c "+shellQuote(removeTree)+" sh "+shellQuote(dir))
	}
	stop := closeOnDone(ctx, s.conn)
	files, err := s.sftpClient()
	if err != nil {
		stop()
		return ended(ctx, err)
	}
	entries, err := files.ReadDir(dir)
	stop()
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return ended(ctx, s.fileError(err))
	}
	var stale []string
	for _, e := range entries {
		if e.Name() == "." || e.Name() == ".." || keep[e.Name()] {
			continue
		}
		stale = append(stale, dir+"/"+e.Name())
	}
	if len(stale) == 0 {
		return nil
	}
	return s.harnessCommand(ctx, "sh -c "+shellQuote(removeTree)+" sh "+shellQuote(stale...))
}

func (s *sshSession) ResearchSources(ctx context.Context, chatID string) (map[string]int64, error) {
	dir, err := ResearchSourceDir(chatID)
	if err != nil {
		return nil, err
	}
	defer closeOnDone(ctx, s.conn)()
	files, err := s.sftpClient()
	if err != nil {
		return nil, ended(ctx, err)
	}
	entries, err := files.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]int64{}, nil
	}
	if err != nil {
		return nil, ended(ctx, s.fileError(err))
	}
	listed := make(map[string]int64, len(entries))
	for _, e := range entries {
		if e.Mode().IsRegular() {
			listed[e.Name()] = e.Size()
		}
	}
	return listed, nil
}

func (s *sshSession) PutResearchSource(ctx context.Context, chatID, name string, r io.Reader) error {
	target, err := ResearchSourcePath(chatID, name)
	if err != nil {
		return err
	}
	dir, _ := ResearchSourceDir(chatID)
	if err := s.harnessCommand(ctx, "mkdir -p -- "+shellQuote(dir)); err != nil {
		return err
	}
	defer closeOnDone(ctx, s.conn)()
	files, err := s.sftpClient()
	if err != nil {
		return ended(ctx, err)
	}
	if err := s.confined(files, dir); err != nil {
		return ended(ctx, err)
	}
	return s.writeAtomic(ctx, files, dir, target, r)
}

func (s *sshSession) GetResearchSource(ctx context.Context, chatID, name string) (io.ReadCloser, error) {
	target, err := ResearchSourcePath(chatID, name)
	if err != nil {
		return nil, err
	}
	stop := closeOnDone(ctx, s.conn)
	files, err := s.sftpClient()
	if err != nil {
		stop()
		return nil, ended(ctx, err)
	}
	info, err := files.Lstat(target)
	if errors.Is(err, fs.ErrNotExist) {
		stop()
		return nil, fs.ErrNotExist
	}
	if err != nil {
		stop()
		return nil, ended(ctx, s.fileError(err))
	}
	if !info.Mode().IsRegular() {
		stop()
		return nil, ErrNotFile
	}
	if err := s.confined(files, target); err != nil {
		stop()
		return nil, ended(ctx, err)
	}
	f, err := files.Open(target)
	if err != nil {
		stop()
		return nil, ended(ctx, s.fileError(err))
	}
	return &projectFile{ctx: ctx, s: s, f: f, stop: stop}, nil
}

// readFile is the script GetFile runs in the chat's sandbox, with p set to
// the path: it prints "ok" and the file, or exits 3 when nothing is there
// and 4 when what is there is not a regular file within the chat's
// directory, as a link leading out of it, a directory or a FIFO, any of
// which a command may have left. The path resolves inside the sandbox,
// which sees nothing of the Bunker but its programs and this chat's
// directory, bound read-only, and the file is opened there, so nothing a
// command swaps in between the check and the read can lead elsewhere.
const readFile = `d=$(pwd -P) && r=$(realpath -e -- "$p" 2>/dev/null) || exit 3
case "$r" in "$d"/*) ;; *) exit 4 ;; esac
[ -f "$r" ] && [ -r "$r" ] || exit 4
printf 'ok\n' && exec cat -- "$r"
`

// Exit statuses of readFile.
const (
	readMissing  = 3
	readNotAFile = 4
)

// GetFile streams the regular file at p within the chat's directory, read
// by readFile in the chat's sandbox. A path that names nothing fails with
// fs.ErrNotExist, and one that names anything but a regular file the
// sandbox can read with ErrNotFile; both leave the session sound.
func (s *sshSession) GetFile(ctx context.Context, chatID, p string) (io.ReadCloser, error) {
	clean, err := CleanPath(p)
	if err != nil {
		return nil, err
	}
	command, err := sandboxCommand(chatID, false)
	if err != nil {
		return nil, err
	}
	if err := s.open(); err != nil {
		return nil, err
	}
	stop := closeOnDone(ctx, s.conn)
	session, err := s.conn.NewSession()
	if err != nil {
		stop()
		return nil, ended(ctx, s.lost(err))
	}
	file := &remoteFile{session: session, stop: stop, ctx: ctx, s: s, errOut: cappedBuffer{limit: 512}}
	stdout, err := session.StdoutPipe()
	if err == nil {
		file.stdout = stdout
		session.Stderr = &file.errOut
		session.Stdin = strings.NewReader("p=" + shellQuote(clean) + "\n" + readFile)
		err = session.Start(command)
	}
	if err != nil {
		file.Close()
		return nil, ended(ctx, s.lost(err))
	}
	header := make([]byte, 3)
	if _, err := io.ReadFull(stdout, header); err != nil || string(header) != "ok\n" {
		err = file.ended()
		file.Close()
		if err == nil {
			err = fmt.Errorf("bunker: reading %q answered %q", clean, header)
		}
		return nil, err
	}
	return file, nil
}

// remoteFile is a file GetFile streams: the stdout of readFile's session.
type remoteFile struct {
	ctx     context.Context
	s       *sshSession
	session *ssh.Session
	stdout  io.Reader
	errOut  cappedBuffer
	stop    func() bool
	once    sync.Once
	// waited guards exit, how the session ended, which Wait reports once.
	waited sync.Once
	exit   error
}

func (f *remoteFile) Read(p []byte) (int, error) {
	n, err := f.stdout.Read(p)
	if err == io.EOF {
		if ended := f.ended(); ended != nil {
			return n, ended
		}
	} else if err != nil {
		err = ended(f.ctx, f.s.lost(err))
	}
	return n, err
}

// ended is how readFile's session ended: nil once it exited 0, the refusals
// GetFile answers for its own exit statuses, and otherwise a failure.
func (f *remoteFile) ended() error {
	f.waited.Do(func() { f.exit = f.session.Wait() })
	err := f.exit
	var exit *ssh.ExitError
	switch {
	case err == nil:
		return nil
	case f.ctx.Err() != nil:
		return f.ctx.Err()
	case errors.As(err, &exit) && exit.ExitStatus() == readMissing && exit.Signal() == "":
		return fmt.Errorf("bunker: the chat's directory has no such file: %w", fs.ErrNotExist)
	case errors.As(err, &exit) && exit.ExitStatus() == readNotAFile && exit.Signal() == "":
		return ErrNotFile
	case errors.As(err, &exit):
		return fmt.Errorf("bunker: reading the file exited %d: %s", exitCode(exit), clip(f.errOut.Bytes()))
	}
	return f.s.lost(err)
}

func (f *remoteFile) Close() error {
	f.once.Do(func() {
		f.session.Close()
		f.stop()
	})
	return nil
}

func (s *sshSession) Attestation() Attestation { return s.attestation }

// Files lists the chat's directory over SFTP, which reports each entry as
// it is, so a link is listed as a link and not followed.
func (s *sshSession) Files(ctx context.Context, chatID string) (map[string]int64, error) {
	dir, err := ChatDir(chatID)
	if err != nil {
		return nil, err
	}
	stop := closeOnDone(ctx, s.conn)
	defer stop()
	files, err := s.sftpClient()
	if err != nil {
		return nil, ended(ctx, err)
	}
	if err := s.chatDirExists(files, dir); err != nil {
		return nil, ended(ctx, err)
	}
	entries, err := files.ReadDir(dir)
	if err != nil {
		return nil, ended(ctx, s.fileError(err))
	}
	listed := make(map[string]int64, len(entries))
	for _, e := range entries {
		listed[e.Name()] = -1
		if e.Mode().IsRegular() {
			listed[e.Name()] = e.Size()
		}
	}
	return listed, nil
}

func (s *sshSession) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	files := s.files
	s.mu.Unlock()
	if files != nil {
		files.Close()
	}
	return s.conn.Close()
}
