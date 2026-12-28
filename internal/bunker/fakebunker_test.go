package bunker

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

// fakeBunker emulates what the harness can observe of a Bunker over SSH:
// sshd admitting only the owner key as the sandbox user under a host key of
// its own; a locked phase, as under sshd-unlock.conf, in which only
// workspace-unlock runs and no SFTP is served, and which ends by dropping
// every connection once the right key unlocks the volume (formatting it if
// blank); then exec sessions with their exit status and separate streams,
// signals, and SFTP. The Bunker's filesystem is a temporary directory:
// /workspace/... is root/workspace/..., symbolic links and all. A sandboxed
// command runs the command bubblewrap would have run, after its "--",
// in the chat's directory; the bubblewrap arguments are recorded, not
// enforced, as only a real Bunker has bubblewrap.
type fakeBunker struct {
	t        *testing.T
	root     string
	hostKey  ssh.Signer
	listener net.Listener

	mu    sync.Mutex
	owner ssh.PublicKey
	// locked is the workspace's state; volume the key it was formatted
	// under, nil while blank.
	locked bool
	volume []byte
	// dropBeforeStatus has an unlock drop its connection before sending
	// the command's exit status, as a real Bunker may.
	dropBeforeStatus bool
	// dropUnlocks is how many unlocks drop their connection before they
	// unlock anything, as a connection lost on the way may.
	dropUnlocks int
	// notReady is how many readiness checks of an unlocked Bunker answer
	// not ready yet, as while workspace-prepare and systemd start.
	notReady int
	// rejectAuthUnlocked is how many SSH sign-in attempts fail auth once the
	// workspace is unlocked, emulating pam_nologin while systemd boots.
	rejectAuthUnlocked int
	conns              map[ssh.Conn]bool
	// handshakes counts connections signed in; commands every exec's
	// command line; sandboxes the bubblewrap arguments of each sandboxed
	// command; scripts the stdin of each.
	handshakes int
	commands   []string
	sandboxes  [][]string
	// started and ended receive a sandboxed command's process as it starts
	// and once it has exited.
	started, ended chan int
}

func newFakeBunker(t *testing.T, owner ssh.PublicKey) *fakeBunker {
	t.Helper()
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "workspace"), 0o755); err != nil {
		t.Fatal(err)
	}
	f := &fakeBunker{t: t, root: root, hostKey: signer, listener: l, owner: owner, conns: map[ssh.Conn]bool{},
		started: make(chan int, 16), ended: make(chan int, 16)}
	go f.serve()
	t.Cleanup(func() { l.Close(); f.dropAll() })
	return f
}

// spki is the fake's host key as its attestation would carry it.
func (f *fakeBunker) spki() string {
	der, err := x509.MarshalPKIXPublicKey(f.hostKey.PublicKey().(ssh.CryptoPublicKey).CryptoPublicKey())
	if err != nil {
		f.t.Fatal(err)
	}
	return hex.EncodeToString(der)
}

func (f *fakeBunker) dropAll() {
	f.mu.Lock()
	conns := f.conns
	f.conns = map[ssh.Conn]bool{}
	f.mu.Unlock()
	for c := range conns {
		c.Close()
	}
}

func (f *fakeBunker) count() (handshakes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handshakes
}

func (f *fakeBunker) state() (locked bool, volume []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.locked, append([]byte(nil), f.volume...)
}

func (f *fakeBunker) recorded() (commands []string, sandboxes [][]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.commands...), append([][]string(nil), f.sandboxes...)
}

func (f *fakeBunker) serve() {
	config := &ssh.ServerConfig{PublicKeyCallback: func(meta ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
		f.mu.Lock()
		owner := f.owner
		reject := !f.locked && f.rejectAuthUnlocked > 0
		if reject {
			f.rejectAuthUnlocked--
		}
		f.mu.Unlock()
		if reject {
			return nil, errors.New("nologin during boot")
		}
		if meta.User() == User && bytes.Equal(key.Marshal(), owner.Marshal()) {
			return nil, nil
		}
		return nil, errors.New("not the owner")
	}}
	config.AddHostKey(f.hostKey)
	for {
		nc, err := f.listener.Accept()
		if err != nil {
			return
		}
		go func() {
			conn, chans, reqs, err := ssh.NewServerConn(nc, config)
			if err != nil {
				nc.Close()
				return
			}
			f.mu.Lock()
			f.handshakes++
			f.conns[conn] = true
			f.mu.Unlock()
			go ssh.DiscardRequests(reqs)
			for ch := range chans {
				if ch.ChannelType() != "session" {
					ch.Reject(ssh.UnknownChannelType, "")
					continue
				}
				channel, requests, err := ch.Accept()
				if err != nil {
					continue
				}
				go f.session(conn, channel, requests)
			}
		}()
	}
}

func exitStatus(ch ssh.Channel, code int) {
	ch.SendRequest("exit-status", false, binary.BigEndian.AppendUint32(nil, uint32(code)))
}

func (f *fakeBunker) session(conn ssh.Conn, ch ssh.Channel, requests <-chan *ssh.Request) {
	defer ch.Close()
	signals := make(chan string, 4)
	for req := range requests {
		switch req.Type {
		case "exec":
			var payload struct{ Command string }
			ssh.Unmarshal(req.Payload, &payload)
			req.Reply(true, nil)
			go func() {
				for r := range requests {
					if r.Type == "signal" {
						var s struct{ Signal string }
						ssh.Unmarshal(r.Payload, &s)
						signals <- s.Signal
					}
					if r.WantReply {
						r.Reply(false, nil)
					}
				}
				close(signals)
			}()
			f.exec(conn, ch, payload.Command, signals)
			return
		case "subsystem":
			var payload struct{ Name string }
			ssh.Unmarshal(req.Payload, &payload)
			f.mu.Lock()
			locked := f.locked
			f.mu.Unlock()
			if payload.Name != "sftp" || locked {
				req.Reply(false, nil)
				continue
			}
			req.Reply(true, nil)
			go ssh.DiscardRequests(requests)
			server := sftp.NewRequestServer(ch, rootedFS{root: f.root}.handlers())
			server.Serve()
			server.Close()
			return
		default:
			if req.WantReply {
				req.Reply(false, nil)
			}
		}
	}
}

func (f *fakeBunker) exec(conn ssh.Conn, ch ssh.Channel, command string, signals <-chan string) {
	f.mu.Lock()
	f.commands = append(f.commands, command)
	locked := f.locked
	f.mu.Unlock()
	switch {
	case command == workspaceUnlock+" --status":
		state := "unlocked"
		if locked {
			state = "locked"
		}
		fmt.Fprintln(ch, state)
		exitStatus(ch, 0)
	case command == workspaceUnlock+" --initialize":
		f.unlock(conn, ch)
	case command == readyCheck:
		f.mu.Lock()
		ready := !f.locked && f.notReady == 0
		if !f.locked && f.notReady > 0 {
			f.notReady--
		}
		f.mu.Unlock()
		if ready {
			exitStatus(ch, 0)
		} else {
			exitStatus(ch, 1)
		}
	case locked:
		fmt.Fprintln(ch.Stderr(), "the workspace is locked")
		exitStatus(ch, 1)
	case strings.HasPrefix(command, sandboxPrelude+`exec "$b" `):
		args, err := unquote(strings.TrimPrefix(command, sandboxPrelude+`exec "$b" `))
		if err != nil {
			f.t.Errorf("sandboxed command %q: %v", command, err)
			exitStatus(ch, 2)
			return
		}
		f.mu.Lock()
		f.sandboxes = append(f.sandboxes, args)
		f.mu.Unlock()
		dir, after := "", -1
		for i, a := range args {
			if a == "--chdir" && i+1 < len(args) {
				dir = args[i+1]
			}
			if a == "--" {
				after = i
				break
			}
		}
		if dir == "" || after < 0 {
			exitStatus(ch, 2)
			return
		}
		f.run(ch, exec.Command(args[after+1], args[after+2:]...), f.root+dir, signals)
	default:
		// A command the harness built: its paths are the Bunker's.
		f.run(ch, exec.Command("sh", "-c", strings.ReplaceAll(command, "'/workspace/", "'"+f.root+"/workspace/")), f.root, signals)
	}
}

// run runs cmd in dir with the channel as its streams, killing its process
// group on a signal or once the channel closes, and reports how it ended.
func (f *fakeBunker) run(ch ssh.Channel, cmd *exec.Cmd, dir string, signals <-chan string) {
	cmd.Dir = dir
	cmd.Stdin, cmd.Stdout, cmd.Stderr = ch, ch, ch.Stderr()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(ch.Stderr(), err)
		exitStatus(ch, 127)
		return
	}
	pid := cmd.Process.Pid
	select {
	case f.started <- pid:
	default:
	}
	done := make(chan struct{})
	go func() {
		select {
		case _, ok := <-signals:
			_ = ok
			syscall.Kill(-pid, syscall.SIGKILL)
		case <-done:
		}
	}()
	err := cmd.Wait()
	close(done)
	select {
	case f.ended <- pid:
	default:
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			ch.SendRequest("exit-signal", false, ssh.Marshal(struct {
				Signal     string
				CoreDumped bool
				Error      string
				Lang       string
			}{Signal: "KILL"}))
			return
		}
		exitStatus(ch, exitErr.ExitCode())
		return
	}
	exitStatus(ch, 0)
}

// unlock is workspace-unlock --initialize: it formats a blank volume under
// the key on stdin, or unlocks one formatted under it, and the Bunker then
// drops every connection as it starts its full system.
func (f *fakeBunker) unlock(conn ssh.Conn, ch ssh.Channel) {
	key, _ := io.ReadAll(ch)
	f.mu.Lock()
	if f.dropUnlocks > 0 {
		f.dropUnlocks--
		f.mu.Unlock()
		f.dropAll()
		return
	}
	switch {
	case !f.locked:
	case len(key) != 32:
		f.mu.Unlock()
		fmt.Fprintln(ch.Stderr(), "workspace-unlock: volume worker answered \"invalid\"")
		exitStatus(ch, 1)
		return
	case f.volume == nil:
		f.volume = key
	case !bytes.Equal(f.volume, key):
		f.mu.Unlock()
		fmt.Fprintln(ch.Stderr(), "workspace-unlock: volume worker answered \"rejected\"")
		exitStatus(ch, 1)
		return
	}
	f.locked = false
	drop := f.dropBeforeStatus
	f.mu.Unlock()
	if !drop {
		exitStatus(ch, 0)
		ch.Close()
	}
	f.dropAll()
}

// unquote reads words shellQuote quoted.
func unquote(line string) ([]string, error) {
	var words []string
	for line != "" {
		if !strings.HasPrefix(line, "'") {
			return nil, fmt.Errorf("unquoted text at %q", line)
		}
		var word strings.Builder
		line = line[1:]
		for {
			end := strings.IndexByte(line, '\'')
			if end < 0 {
				return nil, errors.New("unterminated quote")
			}
			word.WriteString(line[:end])
			line = line[end+1:]
			if strings.HasPrefix(line, `\''`) {
				word.WriteByte('\'')
				line = line[3:]
				continue
			}
			break
		}
		words = append(words, word.String())
		line = strings.TrimPrefix(line, " ")
	}
	return words, nil
}

// rootedFS serves SFTP over a directory as if it were the root, as OpenSSH's
// sftp-server serves the Bunker's: realpath resolves symbolic links, and a
// path that resolves outside the directory comes back as its host path,
// which no Bunker path equals.
type rootedFS struct{ root string }

func (r rootedFS) handlers() sftp.Handlers {
	return sftp.Handlers{FileGet: r, FilePut: r, FileCmd: r, FileList: r}
}

func (r rootedFS) local(p string) string { return filepath.Join(r.root, path.Clean("/"+p)) }

func (r rootedFS) Fileread(req *sftp.Request) (io.ReaderAt, error) {
	return os.Open(r.local(req.Filepath))
}

func (r rootedFS) Filewrite(req *sftp.Request) (io.WriterAt, error) {
	flags, open := req.Pflags(), os.O_WRONLY
	if flags.Creat {
		open |= os.O_CREATE
	}
	if flags.Trunc {
		open |= os.O_TRUNC
	}
	if flags.Excl {
		open |= os.O_EXCL
	}
	return os.OpenFile(r.local(req.Filepath), open, 0o644)
}

func (r rootedFS) Filecmd(req *sftp.Request) error {
	switch req.Method {
	case "Setstat":
		return nil
	case "Rename", "PosixRename":
		return os.Rename(r.local(req.Filepath), r.local(req.Target))
	case "Rmdir", "Remove":
		return os.Remove(r.local(req.Filepath))
	case "Mkdir":
		return os.Mkdir(r.local(req.Filepath), 0o755)
	}
	return sftp.ErrSSHFxOpUnsupported
}

type listing []os.FileInfo

func (l listing) ListAt(out []os.FileInfo, offset int64) (int, error) {
	if offset >= int64(len(l)) {
		return 0, io.EOF
	}
	n := copy(out, l[offset:])
	if n < len(out) {
		return n, io.EOF
	}
	return n, nil
}

func (r rootedFS) Filelist(req *sftp.Request) (sftp.ListerAt, error) {
	switch req.Method {
	case "List":
		entries, err := os.ReadDir(r.local(req.Filepath))
		if err != nil {
			return nil, err
		}
		var infos listing
		for _, e := range entries {
			if info, err := e.Info(); err == nil {
				infos = append(infos, info)
			}
		}
		return infos, nil
	case "Stat":
		info, err := os.Stat(r.local(req.Filepath))
		if err != nil {
			return nil, err
		}
		return listing{info}, nil
	}
	return nil, sftp.ErrSSHFxOpUnsupported
}

func (r rootedFS) Lstat(req *sftp.Request) (sftp.ListerAt, error) {
	info, err := os.Lstat(r.local(req.Filepath))
	if err != nil {
		return nil, err
	}
	return listing{info}, nil
}

func (r rootedFS) RealPath(p string) (string, error) {
	resolved, err := filepath.EvalSymlinks(r.local(p))
	if err != nil {
		return "", err
	}
	root, _ := filepath.EvalSymlinks(r.root)
	if rel, ok := strings.CutPrefix(resolved, root); ok && (rel == "" || strings.HasPrefix(rel, "/")) {
		return "/" + strings.TrimPrefix(rel, "/"), nil
	}
	return resolved, nil
}

// needs skips a test that runs programs the fake Bunker's commands call
// where they are missing, as /usr/bin/timeout is on macOS. CI has them.
func needs(t *testing.T, programs ...string) {
	t.Helper()
	for _, p := range programs {
		var err error
		if strings.HasPrefix(p, "/") {
			_, err = os.Stat(p)
		} else {
			_, err = exec.LookPath(p)
		}
		if err != nil {
			t.Skipf("%s is not installed", p)
		}
	}
}
