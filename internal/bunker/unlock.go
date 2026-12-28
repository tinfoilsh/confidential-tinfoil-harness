package bunker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"
)

// How a Bunker's workspace volume is unlocked.
//
// Established from confidential-agent-sandbox (main.go unlockMain,
// workspace.go unlockVolume, entrypoint.sh, bunker/etc/ssh):
//
//   - Until the volume is unlocked, a bootstrap sshd (sshd-unlock.conf)
//     admits only the sandbox user with the measured owner key, on port 22
//     of every address when NO_MONITOR=1. It sets no ForceCommand, so exec
//     sessions run, but the workspace is a read-only placeholder.
//   - /usr/local/bin/workspace-unlock re-runs itself under sudo -n (the
//     sandbox user's sudo needs no password), reads all of stdin as the key,
//     raw bytes with nothing added, and sends it to the CVM's volume worker.
//     "--status" prints "unlocked" or "locked" and reads no key.
//   - "--initialize" asks the worker to format the volume under the key;
//     the worker formats only a blank volume, and when it answers
//     "rejected" (a volume already formatted) workspace-unlock unlocks it
//     with the same key instead. So "--initialize" is safe on every use:
//     it initializes a blank volume and unlocks a formatted one. A worker
//     answer other than "ok" exits non-zero, unless the volume is mounted
//     already (a reply lost on an earlier attempt).
//   - Once the volume is unlocked the entrypoint stops the bootstrap sshd's
//     listener (its connections' own processes live on, so the connection
//     that unlocked need not drop, though it may before the command's exit
//     status arrives), runs workspace-prepare, which bind-mounts the disk's
//     workspace onto /workspace, and execs systemd, whose sshd uses the same
//     host key file, so the host key pinned before unlocking still holds.
//     "--status" says unlocked before then, so readiness is the bind mount
//     and systemd being up (readyCheck).
//
// Assumed, not yet checked against a real Bunker: that the volume worker
// takes exactly the 32-byte workspace key (the owner API's unlock requires
// 32 bytes; workspace-unlock passes any length on), how long formatting and
// the switch to systemd's sshd take, and the worker's answer to a wrong key.
// A wrong assumption fails closed: the workspace stays locked, or never
// reports ready, and Connect answers BUNKER_UNAVAILABLE.
//
// Known and accepted: because "--initialize" formats any blank volume, a
// malicious host that swaps the account's volume for a blank one has it
// formatted under the workspace key and the account's files are lost. That
// is data loss, not disclosure: the old volume is never opened, and nothing
// written to the new one is readable without the key.

// Unlocker reads and unlocks a Bunker's workspace volume over SSH.
type Unlocker interface {
	// Locked reports whether the workspace is still locked.
	Locked(ctx context.Context, conn *ssh.Client) (bool, error)
	// Unlock unlocks the workspace with the key, formatting a blank one.
	// The connection may drop as it succeeds; Unlock then returns
	// ErrConnectionLost and the caller checks again on a new connection.
	Unlock(ctx context.Context, conn *ssh.Client, workspace *[32]byte) error
	// Ready reports whether an unlocked Bunker's full system is up, so
	// files written now land on the workspace volume.
	Ready(ctx context.Context, conn *ssh.Client) (bool, error)
}

// readyCheck exits 0 once workspace-prepare has mounted the workspace and
// systemd runs, and 1 before.
const readyCheck = "mountpoint -q /workspace && test -d /run/systemd/system"

func (WorkspaceUnlock) Ready(ctx context.Context, conn *ssh.Client) (bool, error) {
	_, errOut, code, err := runSimple(ctx, conn, readyCheck, nil)
	switch {
	case err != nil:
		return false, err
	case code == 0:
		return true, nil
	case code == 1:
		return false, nil
	}
	return false, fmt.Errorf("bunker: the readiness check exited %d: %s", code, clip(errOut))
}

// WorkspaceUnlock unlocks with the image's workspace-unlock.
type WorkspaceUnlock struct{}

// workspaceUnlock is where the image installs workspace-unlock.
const workspaceUnlock = "/usr/local/bin/workspace-unlock"

// ErrConnectionLost is a command whose connection closed before it
// reported how it ended.
var ErrConnectionLost = errors.New("bunker: the connection closed before the command ended")

func (WorkspaceUnlock) Locked(ctx context.Context, conn *ssh.Client) (bool, error) {
	out, errOut, code, err := runSimple(ctx, conn, workspaceUnlock+" --status", nil)
	if err != nil {
		return false, err
	}
	switch state := strings.TrimSpace(string(out)); {
	case code == 0 && state == "unlocked":
		return false, nil
	case code == 0 && state == "locked":
		return true, nil
	default:
		return false, fmt.Errorf("bunker: workspace-unlock --status answered %q (exit %d): %s", state, code, clip(errOut))
	}
}

// errWrongWorkspaceKey is a workspace the key did not unlock.
var errWrongWorkspaceKey = errors.New("bunker: the workspace key did not unlock the workspace")

func (WorkspaceUnlock) Unlock(ctx context.Context, conn *ssh.Client, workspace *[32]byte) error {
	key := workspace[:]
	_, errOut, code, err := runSimple(ctx, conn, workspaceUnlock+" --initialize", key)
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("%w (exit %d): %s", errWrongWorkspaceKey, code, clip(errOut))
	}
	return nil
}

// runSimple runs a short harness command in an exec session, with stdin
// if given, and returns its output and exit status. The stdin bytes are
// written from the caller's slice and not copied.
func runSimple(ctx context.Context, conn *ssh.Client, command string, stdin []byte) (stdout, stderr []byte, code int, err error) {
	stop := closeOnDone(ctx, conn)
	defer stop()
	session, err := conn.NewSession()
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, 0, ctx.Err()
		}
		return nil, nil, 0, fmt.Errorf("%w: %v", ErrConnectionLost, err)
	}
	defer session.Close()
	var out, errOut cappedBuffer
	out.limit, errOut.limit = MaxOutput, MaxOutput
	session.Stdout, session.Stderr = &out, &errOut
	if stdin != nil {
		session.Stdin = bytes.NewReader(stdin)
	}
	done := make(chan error, 1)
	if err := session.Start(command); err != nil {
		if ctx.Err() != nil {
			return nil, nil, 0, ctx.Err()
		}
		return nil, nil, 0, fmt.Errorf("%w: %v", ErrConnectionLost, err)
	}
	go func() { done <- session.Wait() }()
	select {
	case err = <-done:
	case <-ctx.Done():
		abandon(conn, session, done)
		return nil, nil, 0, ctx.Err()
	}
	var exit *ssh.ExitError
	switch {
	case err == nil:
		return out.Bytes(), errOut.Bytes(), 0, nil
	case errors.As(err, &exit):
		return out.Bytes(), errOut.Bytes(), exit.ExitStatus(), nil
	case ctx.Err() != nil:
		return nil, nil, 0, ctx.Err()
	default:
		return out.Bytes(), errOut.Bytes(), 0, fmt.Errorf("%w: %v", ErrConnectionLost, err)
	}
}

// killWait is how long a killed command's session may take to report that
// it ended before its connection is closed under it, as a peer that
// vanished never reports.
const killWait = 5 * time.Second

// abandon kills a running exec session and waits for it to end, closing
// conn when the peer does not answer within killWait.
func abandon(conn *ssh.Client, session *ssh.Session, done <-chan error) {
	session.Signal(ssh.SIGKILL)
	session.Close()
	select {
	case <-done:
	case <-time.After(killWait):
		conn.Close()
		<-done
	}
}

// closeOnDone closes conn if ctx ends before the returned stop is called,
// so a step that takes no context, such as opening a channel or an SFTP
// request, cannot outlast it on a peer that stopped answering.
func closeOnDone(ctx context.Context, conn *ssh.Client) func() bool {
	return context.AfterFunc(ctx, func() { conn.Close() })
}

func clip(b []byte) string {
	const most = 512
	if len(b) > most {
		b = b[:most]
	}
	return strings.TrimSpace(string(b))
}

// cappedBuffer keeps at most limit bytes of what is written to it: the
// first half of limit and the last, and counts the bytes between them,
// which it drops, so a long output keeps both its start and its end, as a
// traceback or a test summary is at the end. It holds at most twice limit
// at once. It has no ReadFrom, so io.Copy writes through Write.
type cappedBuffer struct {
	head, tail []byte
	limit      int
	written    int64
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	c.written += int64(n)
	if room := c.limit/2 - len(c.head); room > 0 {
		kept := min(room, len(p))
		c.head, p = append(c.head, p[:kept]...), p[kept:]
	}
	most := c.limit - c.limit/2
	switch {
	case len(p) >= most:
		c.tail = append(c.tail[:0], p[len(p)-most:]...)
	case len(c.tail)+len(p) > 2*most:
		kept := copy(c.tail, c.tail[len(c.tail)-most:])
		c.tail = append(c.tail[:kept], p...)
	default:
		c.tail = append(c.tail, p...)
	}
	return n, nil
}

// Bytes are the bytes kept: everything written, or its start and end with
// a marker of how much was cut between them.
func (c *cappedBuffer) Bytes() []byte {
	tail := c.tail[max(0, len(c.tail)-(c.limit-c.limit/2)):]
	kept := append([]byte{}, c.head...)
	if cut := c.cut(); cut > 0 {
		kept = append(kept, cutMarker(cut)...)
	}
	return append(kept, tail...)
}

// cut is how many bytes were dropped.
func (c *cappedBuffer) cut() int64 {
	return c.written - int64(len(c.head)+min(len(c.tail), c.limit-c.limit/2))
}

func (c *cappedBuffer) truncated() bool { return c.cut() > 0 }

var _ io.Writer = (*cappedBuffer)(nil)

// cutMarker stands for n bytes cut from the middle of an output.
func cutMarker(n int64) string { return fmt.Sprintf("\n[%d bytes cut]\n", n) }

// cutMarkers are the markers cutMarker writes.
var cutMarkers = regexp.MustCompile(`\n\[(\d+) bytes cut\]\n`)

// CutMiddle is output kept to about n bytes, as valid UTF-8: its start and
// its end, with a marker of how many bytes were cut between them. A marker
// RunCommand's cap left in the part cut is counted in, so the one marker
// that remains says how much of what the command wrote is missing.
func CutMiddle(output []byte, n int) string {
	if len(output) <= n {
		return string(output)
	}
	n = max(n, 0)
	head, end := n/2, len(output)-(n-n/2)
	// A cut never splits an earlier marker.
	for _, m := range cutMarkers.FindAllIndex(output, -1) {
		if m[0] < head && head < m[1] {
			head = m[0]
		}
		if m[0] < end && end < m[1] {
			end = m[1]
		}
	}
	cut := int64(end - head)
	for _, m := range cutMarkers.FindAllSubmatch(output[head:end], -1) {
		if earlier, err := strconv.ParseInt(string(m[1]), 10, 64); err == nil {
			cut += earlier - int64(len(m[0]))
		}
	}
	return strings.ToValidUTF8(string(output[:head]), "\ufffd") + cutMarker(cut) + strings.ToValidUTF8(string(output[end:]), "\ufffd")
}
