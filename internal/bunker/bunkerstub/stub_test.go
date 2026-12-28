package bunkerstub

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// The harness's Bunker tests rely on the stub refusing what a real Bunker
// refuses; these pin the refusals a test could otherwise pass through.

const testChat = "1734400000000_0123abcd-0123-abcd-0123-0123456789ab"

func keysOf(seed byte) *bunker.Keys {
	k := &bunker.Keys{}
	for i := range k.Owner {
		k.Owner[i], k.Workspace[i] = seed+byte(i), seed
	}
	return k
}

var sealed = bunker.SealedKeys{Sealed: []byte("sealed"), KeyID: "kid"}

func callerOf(user, org string) bunker.Caller {
	return bunker.Caller{Account: controlplane.Caller{UserID: user, OrgID: org}, ChatToken: bunker.HeldToken("token")}
}

// A Bunker opens only with the keys it was created with, and not with keys
// already zeroed, so a harness that sends the wrong account's keys, or keys
// it zeroed too soon, fails as it would against a real Bunker.
func TestABunkerOpensOnlyWithItsOwnKeys(t *testing.T) {
	ctx := context.Background()
	s := New()
	alice := callerOf("alice", "")
	x, err := s.Connect(ctx, alice, keysOf(1), sealed)
	if err != nil {
		t.Fatal(err)
	}
	x.Close()
	for name, keys := range map[string]*bunker.Keys{"another owner key": keysOf(2), "zeroed keys": {}} {
		if _, err := s.Connect(ctx, alice, keys, sealed); err == nil {
			t.Errorf("%s opened alice's Bunker", name)
		}
	}
	workspace := keysOf(1)
	workspace.Workspace[0]++
	if _, err := s.Connect(ctx, alice, workspace, sealed); api.AsError(err).Code != "BUNKER_UNAVAILABLE" {
		t.Errorf("another workspace key unlocked alice's Bunker: %v", err)
	}
	// Each workspace seat is its own chat account, with its own Bunker.
	if _, err := s.Connect(ctx, callerOf("alice", "org_1"), keysOf(2), sealed); err != nil {
		t.Errorf("alice's workspace Bunker: %v", err)
	}
	if s.OwnerKey(alice.AccountID()) != keysOf(1).OwnerPublicKey() || s.OwnerKey(auth.ChatWorkspaceAccountID("alice", "org_1")) != keysOf(2).OwnerPublicKey() {
		t.Error("the account's Bunkers were not kept apart")
	}
}

// A chat's files stay in its own directory, which must exist before a
// command runs in it, and a command reads them through the stub.
func TestFilesAndCommandsStayInTheirChat(t *testing.T) {
	ctx := context.Background()
	s := New()
	alice := callerOf("alice", "")
	s.Answer = func(_ context.Context, c Command) (bunker.Result, error) {
		files := s.Files(c.Account, c.ChatID)
		return bunker.Result{ExitCode: 3, Stdout: files["a.txt"], Stderr: []byte(c.Script)}, nil
	}
	x, err := s.Connect(ctx, alice, keysOf(1), sealed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.RunCommand(ctx, testChat, "ls"); err == nil {
		t.Error("a command ran in a chat with no directory")
	}
	if err := x.CreateChat(ctx, testChat); err != nil {
		t.Fatal(err)
	}
	const projectKey = "0123456789abcdef0123456789abcdef"
	if _, err := x.ProjectFiles(ctx, projectKey, projectKey, "bad-version"); err == nil {
		t.Error("a malformed project version was accepted on an empty cache")
	}
	if err := x.PutFile(ctx, testChat, "../escape", strings.NewReader("x")); err == nil {
		t.Error("a file was written outside its chat")
	}
	if err := x.PutFile(ctx, testChat, "dir/../a.txt", strings.NewReader("hello")); err != nil {
		t.Fatal(err)
	}
	result, err := x.RunCommand(ctx, testChat, "cat a.txt")
	if err != nil || result.ExitCode != 3 || string(result.Stdout) != "hello" || string(result.Stderr) != "cat a.txt" {
		t.Fatalf("command answered %+v, %v", result, err)
	}
	r, err := x.GetFile(ctx, testChat, "a.txt")
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(r)
	if string(data) != "hello" {
		t.Errorf("read back %q", data)
	}
	if calls := s.CallsOf("RunCommand"); len(calls) != 2 || calls[1].Script != "cat a.txt" || calls[1].ChatID != testChat {
		t.Errorf("recorded commands %+v", calls)
	}
}

// A test can have the Bunker start slowly, fail, or lapse, and a session
// opened before it stopped fails as a dropped connection does.
func TestTheStubReportsStartingUnavailableAndLapsedBunkers(t *testing.T) {
	ctx := context.Background()
	s := New()
	alice := callerOf("alice", "")
	s.Set(Starting)
	if status, kept, err := s.Ensure(ctx, alice, keysOf(1), sealed); err != nil || status != bunker.StatusStarting || string(kept) != "sealed" {
		t.Fatalf("ensure while starting: %s, %q, %v", status, kept, err)
	}
	if _, err := s.Connect(ctx, alice, keysOf(1), sealed); !errors.Is(err, bunker.ErrStarting) {
		t.Fatalf("connect while starting: %v", err)
	}
	s.Set(Ready)
	x, err := s.Connect(ctx, alice, keysOf(1), sealed)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Renew(ctx, alice); err != nil {
		t.Fatal(err)
	}
	s.Lapse(alice.AccountID())
	if err := x.CreateChat(ctx, testChat); !errors.Is(err, bunker.ErrUnavailable) {
		t.Errorf("a session on a lapsed Bunker answered %v", err)
	}
	if err := s.Renew(ctx, alice); !errors.Is(err, bunker.ErrUnavailable) {
		t.Errorf("renewing a lapsed lease answered %v", err)
	}
	if _, err := s.Connect(ctx, alice, keysOf(1), sealed); err != nil || s.Starts(alice.AccountID()) != 2 {
		t.Errorf("connecting after the lease lapsed: %v, %d starts", err, s.Starts(alice.AccountID()))
	}
	s.Set(Unavailable)
	if _, _, err := s.Ensure(ctx, alice, keysOf(1), sealed); !errors.Is(err, bunker.ErrUnavailable) {
		t.Errorf("ensure of an unavailable Bunker answered %v", err)
	}
}
