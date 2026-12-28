package bunker

import (
	"slices"
	"strings"
	"testing"
	"time"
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

func TestProjectInputPathsAndSandboxMounts(t *testing.T) {
	const chat = "1734400000000_0123abcd-0123-abcd-0123-0123456789ab"
	projKey := strings.Repeat("a", 32)
	verKey := strings.Repeat("b", 32)

	for _, bad := range []string{"", "short", strings.Repeat("A", 32), "../" + projKey, projKey + "0"} {
		if _, err := ProjectInputDir(bad); err == nil {
			t.Errorf("cache key %q was accepted", bad)
		}
	}
	for _, bad := range []string{"", "sub/file.txt", "../file.txt", "/etc/passwd"} {
		if _, err := ProjectInputPath(projKey, verKey, bad); err == nil {
			t.Errorf("source name %q was accepted", bad)
		}
		if _, err := SandboxProjectPath(bad); err == nil {
			t.Errorf("mount name %q was accepted", bad)
		}
	}

	mounts := []ReadOnlyMount{
		{CacheKey: projKey, VersionKey: verKey, SourceName: "spec.pdf", MountName: "spec.pdf"},
		{CacheKey: projKey, VersionKey: verKey, SourceName: "spec.pdf.md", MountName: "spec.pdf.md"},
		{CacheKey: chat, VersionKey: verKey, SourceName: "spec.pdf", MountName: "spec.pdf"},
	}
	args, err := SandboxArgs(chat, time.Minute, true, mounts...)
	if err != nil {
		t.Fatalf("SandboxArgs with valid mounts: %v", err)
	}
	remountIdx := slices.Index(args, "--remount-ro")
	dirIdx := slices.Index(args, SandboxProjectDir)
	if dirIdx < 0 || remountIdx < 0 || dirIdx >= remountIdx {
		t.Fatalf("project dir must be created before --remount-ro: %v", args)
	}
	for _, m := range mounts {
		src, _ := ProjectInputPath(m.CacheKey, m.VersionKey, m.SourceName)
		dst, _ := SandboxProjectPath(m.MountName)
		if m.CacheKey == chat {
			src = ChatInputsDir + "/" + chat + "/" + verKey + "/spec.pdf"
			dst = "/workspace/uploads/spec.pdf"
		}
		found := false
		for i := 0; i+2 < remountIdx; i++ {
			if args[i] == "--ro-bind" && args[i+1] == src && args[i+2] == dst {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing read-only mount %s -> %s before --remount-ro in %v", src, dst, args)
		}
	}

	if _, err := SandboxArgs(chat, time.Minute, true, mounts[0], mounts[0]); err == nil {
		t.Fatal("duplicate mount destination was accepted")
	}
	other := mounts[2]
	other.CacheKey = "1734400000001_0123abcd-0123-abcd-0123-0123456789ab"
	if _, err := SandboxArgs(chat, time.Minute, true, other); err == nil {
		t.Fatal("an upload from another chat was accepted")
	}

	for _, bad := range []string{"", "../escape", "UPPER", "a/b", "-bad"} {
		if _, err := SandboxArgsForSubtask(chat, bad, time.Minute); err == nil {
			t.Fatalf("unsafe subtask id %q was accepted", bad)
		}
	}
	subArgs, err := SandboxArgsForSubtask(chat, "eu-filings", time.Minute, mounts...)
	if err != nil {
		t.Fatalf("SandboxArgsForSubtask: %v", err)
	}
	chatDir, _ := ChatDir(chat)
	subDir, _ := SubtaskDir(chat, "eu-filings")
	roChat, rwSub, chdirSub := false, false, false
	for i := 0; i+2 < len(subArgs); i++ {
		if subArgs[i] == "--ro-bind" && subArgs[i+1] == chatDir && subArgs[i+2] == chatDir {
			roChat = true
		}
		if subArgs[i] == "--bind" && subArgs[i+1] == subDir && subArgs[i+2] == subDir {
			rwSub = true
		}
		if subArgs[i] == "--chdir" && subArgs[i+1] == subDir {
			chdirSub = true
		}
	}
	if !roChat || !rwSub || !chdirSub {
		t.Fatalf("subtask sandbox must bind chat ro (%v), subtask rw (%v), and chdir subtask (%v): %v", roChat, rwSub, chdirSub, subArgs)
	}
}
