package bunker

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
)

// The owner public key every client and the harness derive from the same
// seed, pinned to the vector every client shares: a different derivation, or
// a key with a comment or trailing newline, would create a Bunker no other
// client can sign in to.
func TestTheOwnerKeyIsTheSharedVector(t *testing.T) {
	var keys Keys
	for i := range keys.Owner {
		keys.Owner[i] = byte(i)
	}
	const want = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAOhB7/zzhC+HXDdGOdLwJln5NYwm6UNXx3chmQSVTG4"
	if got := keys.OwnerPublicKey(); got != want {
		t.Fatalf("owner key %q, want %q", got, want)
	}
}

// Keys decode from the wire as the content key does: each exactly 32 bytes,
// a missing half refused rather than read as zeros, and the request's copy
// gone once cleared.
func TestBunkerKeysDecodeOnlyWhole(t *testing.T) {
	owner, workspace := make([]byte, 32), make([]byte, 32)
	for i := range owner {
		owner[i], workspace[i] = byte(i), byte(0xff-i)
	}
	body := func(o, w any) []byte {
		return api.Raw(api.Object{"bunkerKeys": api.Object{"owner": o, "workspace": w}})
	}
	var in api.BunkerKeysRequest
	if err := api.DecodeRequest(body(base64.StdEncoding.EncodeToString(owner), base64.StdEncoding.EncodeToString(workspace)), &in); err != nil {
		t.Fatal(err)
	}
	keys, err := FromRequest(&in)
	if err != nil || string(keys.Owner[:]) != string(owner) || string(keys.Workspace[:]) != string(workspace) {
		t.Fatalf("decoded %v, %v", keys, err)
	}
	in.ClearBunkerKeys()
	if in.BunkerKeys != nil {
		t.Error("the request kept its Bunker keys once cleared")
	}
	keys.Zero()
	if !keys.IsZero() {
		t.Error("zeroed keys still hold key bytes")
	}

	for name, raw := range map[string][]byte{
		"a short owner":     body(base64.StdEncoding.EncodeToString(owner[:31]), base64.StdEncoding.EncodeToString(workspace)),
		"a missing half":    api.Raw(api.Object{"bunkerKeys": api.Object{"owner": base64.StdEncoding.EncodeToString(owner)}}),
		"a non-string half": body(base64.StdEncoding.EncodeToString(owner), 7),
	} {
		var in api.BunkerKeysRequest
		err := api.DecodeRequest(raw, &in)
		if err == nil {
			_, err = FromRequest(&in)
		}
		if e := api.AsError(err); err == nil || e.Code != "BAD_REQUEST" || !strings.Contains(e.Message, "bunkerKeys") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// Keys never reach a log.
func TestKeysAreRedactedWhereverTheyAreFormatted(t *testing.T) {
	keys := Keys{Owner: [32]byte{1}, Workspace: [32]byte{2}}
	if got := keys.LogValue().String(); got != "REDACTED" {
		t.Errorf("logged as %q", got)
	}
}

// A chat's id and a file's path become a directory and a command line in the
// Bunker, so neither may reach outside the chat's directory.
func TestPathsStayInTheirChatsDirectory(t *testing.T) {
	const chat = "1734400000000_0123abcd-0123-abcd-0123-0123456789ab"
	if dir, err := ChatDir(chat); err != nil || dir != "/workspace/chats/"+chat {
		t.Fatalf("chat dir %q, %v", dir, err)
	}
	for _, id := range []string{"../" + chat, chat + "/x"} {
		if _, err := ChatDir(id); err == nil {
			t.Errorf("chat id %q was accepted", id)
		}
	}
	for name, want := range map[string]string{
		"report.pdf":         "report.pdf",
		"notes/./a/../b.txt": "notes/b.txt",
	} {
		if got, err := CleanPath(name); err != nil || got != want {
			t.Errorf("%q cleaned to %q, %v", name, got, err)
		}
	}
	for _, name := range []string{"/etc/passwd", "../other/file", "a/../../b", ".", "a/..", "a\x00b", `..\x`, ""} {
		if got, err := CleanPath(name); err == nil {
			t.Errorf("%q was accepted as %q", name, got)
		}
	}
	if got, err := FilePath(chat, "a/b.txt"); err != nil || got != "/workspace/chats/"+chat+"/a/b.txt" {
		t.Errorf("file path %q, %v", got, err)
	}
}
