//go:build bunker_integration

package bunker

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"golang.org/x/crypto/ssh"
)

// These tests run a Session's operations against a real Bunker, reached
// over SSH directly with its host key pinned, rather than against the
// in-process fake. They are excluded from the default build and run only
// under the bunker_integration tag:
//
//	BUNKER_IT_ADDR=127.0.0.1:2222 \
//	  BUNKER_IT_HOST_KEY="ecdsa-sha2-nistp256 AAAA..." \
//	  BUNKER_IT_OWNER_SEED=<base64 of 32 bytes> \
//	  go test -tags bunker_integration ./internal/bunker/...
//
// BUNKER_IT_HOST_KEY is the Bunker's SSH host key in authorized_keys form;
// BUNKER_IT_OWNER_SEED seeds the Ed25519 key it admits as `sandbox`. Set
// BUNKER_IT_WORKSPACE_KEY (base64 of 32 bytes) to unlock its workspace as
// Connect does, formatting a blank one; leave it unset for an image run
// with `entrypoint.sh --local`, which has no volume to unlock. In that mode
// the image needs a privileged container with user namespaces for
// bubblewrap, and the owner key mounted as /run/perimeter/id.pub.
//
// Attestation and the control plane are not exercised here; staging is the
// only place they are. Each test works in a chat directory of its own and
// deletes it.

func integrationSession(t *testing.T) Session {
	t.Helper()
	addr, hostKey, seed := os.Getenv("BUNKER_IT_ADDR"), os.Getenv("BUNKER_IT_HOST_KEY"), os.Getenv("BUNKER_IT_OWNER_SEED")
	if addr == "" || hostKey == "" || seed == "" {
		t.Skip("set BUNKER_IT_ADDR, BUNKER_IT_HOST_KEY and BUNKER_IT_OWNER_SEED to a reachable Bunker to run this test")
	}
	pinned, _, _, _, err := ssh.ParseAuthorizedKey([]byte(hostKey))
	if err != nil {
		t.Fatalf("BUNKER_IT_HOST_KEY: %v", err)
	}
	keys := new(Keys)
	defer keys.Zero()
	if b, err := base64.StdEncoding.DecodeString(seed); err != nil || len(b) != 32 {
		t.Fatal("BUNKER_IT_OWNER_SEED must be the base64 of 32 bytes")
	} else {
		copy(keys.Owner[:], b)
	}
	var opts sessionOptions
	if workspace := os.Getenv("BUNKER_IT_WORKSPACE_KEY"); workspace != "" {
		b, err := base64.StdEncoding.DecodeString(workspace)
		if err != nil || len(b) != 32 {
			t.Fatal("BUNKER_IT_WORKSPACE_KEY must be the base64 of 32 bytes")
		}
		copy(keys.Workspace[:], b)
		opts.Unlocker = WorkspaceUnlock{}
	} else {
		keys.Workspace[0] = 1 // dialSession refuses zero keys; nothing reads it
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	s, err := dialSession(ctx, addr, pinned, keys, opts)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// integrationChat is a chat directory for one test, removed after it.
func integrationChat(t *testing.T, s Session) string {
	t.Helper()
	id := fmt.Sprintf("%013d_%s", time.Now().UnixMilli(), uuid.NewString())
	if err := s.CreateChat(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.DeleteChat(context.Background(), id); err != nil {
			t.Errorf("delete %s: %v", id, err)
		}
	})
	return id
}

func run(t *testing.T, s Session, chat, script string) Result {
	t.Helper()
	r, err := s.RunCommand(context.Background(), chat, script)
	if err != nil {
		t.Fatalf("run %q: %v", script, err)
	}
	return r
}

// A command sees its own chat's files and no other's, writes nowhere else,
// cannot use sudo, and keeps no /tmp between commands.
func TestIntegrationTheSandboxConfinesACommand(t *testing.T) {
	s := integrationSession(t)
	mine, theirs := integrationChat(t, s), integrationChat(t, s)
	if err := s.PutFile(context.Background(), theirs, "secret.txt", strings.NewReader("theirs")); err != nil {
		t.Fatal(err)
	}
	if r := run(t, s, mine, "ls "+ChatsDir+"; cat "+ChatsDir+"/"+theirs+"/secret.txt"); r.ExitCode == 0 || strings.Contains(string(r.Stdout), theirs) {
		t.Fatalf("a command saw another chat: exit %d, %q", r.ExitCode, r.Stdout)
	}
	for _, script := range []string{"touch /home/sandbox/x", "touch /workspace/x", "sudo -n true"} {
		if r := run(t, s, mine, script); r.ExitCode == 0 {
			t.Errorf("%q succeeded", script)
		}
	}
	run(t, s, mine, "echo kept > /tmp/marker")
	if r := run(t, s, mine, "cat /tmp/marker"); r.ExitCode == 0 {
		t.Fatal("/tmp persisted between commands")
	}
	if r := run(t, s, mine, "echo here > note.txt; echo out; echo err >&2; exit 4"); r.ExitCode != 4 || string(r.Stdout) != "out\n" || string(r.Stderr) != "err\n" {
		t.Fatalf("exit %d, stdout %q, stderr %q", r.ExitCode, r.Stdout, r.Stderr)
	}
	f, err := s.GetFile(context.Background(), mine, "note.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if b, _ := io.ReadAll(f); string(b) != "here\n" {
		t.Fatalf("read back %q", b)
	}
}

// A file PutFile writes is what the next command reads.
func TestIntegrationFilesReachCommands(t *testing.T) {
	s := integrationSession(t)
	chat := integrationChat(t, s)
	if err := s.PutFile(context.Background(), chat, "data.csv", strings.NewReader("a,b\n")); err != nil {
		t.Fatal(err)
	}
	if r := run(t, s, chat, "cat data.csv"); string(r.Stdout) != "a,b\n" {
		t.Fatalf("the command read %q", r.Stdout)
	}
}

// A command past its deadline is killed, and a background process does not
// outlive its command.
func TestIntegrationCommandsEnd(t *testing.T) {
	s := integrationSession(t)
	chat := integrationChat(t, s)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := s.RunCommand(ctx, chat, "sleep 600"); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Minute {
		t.Fatalf("sleep ended with %v after %s", err, time.Since(start))
	}
	// The sandbox has a process namespace of its own, so a later command
	// cannot see the earlier one's processes; a file left late tells.
	run(t, s, chat, "(sleep 3; echo alive > late.txt) & echo started")
	if r := run(t, s, chat, "sleep 6; cat late.txt"); r.ExitCode == 0 {
		t.Fatalf("a background process outlived its command: %q", r.Stdout)
	}
}
