package bunker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"golang.org/x/crypto/ssh"
)

const (
	chat1     = "1765000000000_11111111-1111-1111-1111-111111111111"
	chat2     = "1765000000001_22222222-2222-2222-2222-222222222222"
	testImage = "1111111111111111111111111111111111111111111111111111111111111111"
	testPack  = "2222222222222222222222222222222222222222222222222222222222222222_96441036800_2ad78ae0-6a47-52ba-a657-4bad159b1ff2"
	testToken = "held-chat-token"
)

// testSealed stands in for the sealed keys a Bunker keeps, which the
// client passes through without reading.
var testSealed = SealedKeys{Sealed: []byte("sealed keys"), KeyID: "0123456789abcdef0123456789abcdef"}

// testDocument stands in for an attestation document: what the hardware
// would attest, the nonce it is bound to, its launch configuration and its
// host key. fakeVerifier accepts it as tinfoil-go accepts a real one, with
// the same contract: check judges the configuration, and nothing passes
// without it.
type testDocument struct {
	Nonce   string `json:"nonce"`
	Config  []byte `json:"config"`
	HostKey string `json:"host_key"`
}

type fakeVerifier struct{}

func (fakeVerifier) Verify(doc, nonce []byte, check func([]byte) error) (*Attested, error) {
	var d testDocument
	if err := json.Unmarshal(doc, &d); err != nil {
		return nil, err
	}
	if d.Nonce != hex.EncodeToString(nonce) {
		return nil, errors.New("the document is bound to another nonce")
	}
	if err := check(d.Config); err != nil {
		return nil, err
	}
	key, err := HostKeyFromSPKI(d.HostKey)
	if err != nil {
		return nil, err
	}
	return &Attested{HostKey: key}, nil
}

// launchConfig is a chat Bunker's launch configuration as the control plane
// renders it, measuring owner and instance.
func launchConfig(owner, instance string) map[string]any {
	return map[string]any{
		"cvm-version": "0.15.8@sha256:d1855b33bd0c386abe61693a579f19ecdbada2f052bfa9ebc0cd116b5005f9f4",
		"models":      []any{map[string]any{"name": "nix", "mwp": testPack}},
		"containers": []any{map[string]any{
			"name":  "workspace",
			"image": "ghcr.io/tinfoilsh/confidential-agent-sandbox@sha256:" + testImage,
			"env":   []any{map[string]any{envOwnerKey: owner}, map[string]any{envInstance: instance}, map[string]any{envNoMonitor: "1"}},
		}},
	}
}

// testTemplate is the template digest of launchConfig.
func testTemplate(t *testing.T) string {
	t.Helper()
	digest, _, err := TemplateDigest(marshal(t, launchConfig("owner", instanceA)))
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

func marshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// rig is a Remote wired to cpstub over HTTP and to a fakeBunker over SSH,
// with the account's keys and its caller.
type rig struct {
	t      *testing.T
	cp     *cpstub.Store
	fake   *fakeBunker
	remote *Remote
	keys   *Keys
	caller Caller
	// dialed are the addresses the harness dialed.
	mu     sync.Mutex
	dialed []string
	// configFor renders the configuration the Bunker attests; launchConfig
	// when nil.
	configFor func(b cpstub.ChatBunker) []byte
}

func testKeys(owner, workspace byte) *Keys {
	k := new(Keys)
	for i := range k.Owner {
		k.Owner[i], k.Workspace[i] = owner+byte(i), workspace+byte(i)
	}
	return k
}

func ownerKeyOf(t *testing.T, k *Keys) ssh.PublicKey {
	key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(k.OwnerPublicKey()))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func newRig(t *testing.T, configure func(*Config)) *rig {
	t.Helper()
	r := &rig{t: t, cp: cpstub.New(), keys: testKeys(1, 101)}
	r.fake = newFakeBunker(t, ownerKeyOf(t, r.keys))
	server := httptest.NewServer(r.cp)
	t.Cleanup(server.Close)
	r.cp.ChatBunkers.Domain = "bunker.test"
	r.cp.ChatBunkers.Token = func(user, org, token string) bool { return token == testToken }
	r.cp.ChatBunkers.Attest = func(b cpstub.ChatBunker, nonce string) (int, []byte) {
		config := marshal(t, launchConfig(b.OwnerPublicKey, b.InstanceID))
		if r.configFor != nil {
			config = r.configFor(b)
		}
		return http.StatusOK, marshal(t, testDocument{Nonce: nonce, Config: config, HostKey: r.fake.spki()})
	}
	cfg := Config{
		Controlplane: controlplane.NewClient(server.URL, nil, controlplane.WithServiceSecret("enclave")),
		Policy:       ConfigPolicy{TemplateDigests: []string{testTemplate(t)}},
		Verifier:     fakeVerifier{},
		Dial: func(ctx context.Context, addr string) (net.Conn, error) {
			r.mu.Lock()
			r.dialed = append(r.dialed, addr)
			r.mu.Unlock()
			return (&net.Dialer{}).DialContext(ctx, "tcp", r.fake.listener.Addr().String())
		},
		StartWait:     2 * time.Second,
		Poll:          20 * time.Millisecond,
		ReconnectWait: 5 * time.Second,
	}
	if configure != nil {
		configure(&cfg)
	}
	remote, err := NewRemote(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.remote = remote
	r.caller = Caller{Account: controlplane.Caller{UserID: "user_alice"}, ChatToken: HeldToken(testToken)}
	return r
}

func (r *rig) connect(ctx context.Context) Session {
	r.t.Helper()
	s, err := r.remote.Connect(ctx, r.caller, r.keys, testSealed)
	if err != nil {
		r.t.Fatalf("connect: %v", err)
	}
	r.t.Cleanup(func() { s.Close() })
	return s
}

func (r *rig) bunker() cpstub.ChatBunker {
	r.cp.ChatBunkers.Mu.Lock()
	defer r.cp.ChatBunkers.Mu.Unlock()
	if b := r.cp.ChatBunkers.Bunkers[r.caller.AccountID()]; b != nil {
		return *b
	}
	return cpstub.ChatBunker{}
}

func code(err error) string {
	if err == nil {
		return ""
	}
	return api.AsError(err).Code
}

// A Bunker opens only once its attestation names this account's owner key,
// the instance the control plane reported, an image and toolchain pack the
// harness accepts, and no Perimeter; and the harness dials nothing before.
// A verifier that skipped the configuration, or compared the wrong field,
// would let the control plane hand a session to another account's Bunker
// or to one running code the harness never accepted.
func TestConnectRefusesAnAttestationThatIsNotThisBunkers(t *testing.T) {
	other := testKeys(9, 99).OwnerPublicKey()
	cases := map[string]func(cfg map[string]any, b cpstub.ChatBunker){
		"another owner key": func(cfg map[string]any, b cpstub.ChatBunker) {
			env(cfg)[0] = map[string]any{envOwnerKey: other}
		},
		"another instance": func(cfg map[string]any, b cpstub.ChatBunker) {
			env(cfg)[1] = map[string]any{envInstance: "00000000-0000-0000-0000-000000000000"}
		},
		"the owner key twice": func(cfg map[string]any, b cpstub.ChatBunker) {
			container(cfg)["env"] = append(env(cfg), envOwnerKey+"="+other)
		},
		"a Perimeter": func(cfg map[string]any, b cpstub.ChatBunker) {
			env(cfg)[2] = map[string]any{envNoMonitor: ""}
		},
		"an image the harness does not accept": func(cfg map[string]any, b cpstub.ChatBunker) {
			container(cfg)["image"] = "ghcr.io/tinfoilsh/confidential-agent-sandbox@sha256:" + strings.Repeat("3", 64)
		},
		"a toolchain pack the harness does not accept": func(cfg map[string]any, b cpstub.ChatBunker) {
			cfg["models"] = []any{map[string]any{"name": "nix", "mwp": strings.Replace(testPack, "2", "4", 1)}}
		},
		"a second container": func(cfg map[string]any, b cpstub.ChatBunker) {
			cfg["containers"] = append(cfg["containers"].([]any), container(cfg))
		},
		"an entrypoint of its own": func(cfg map[string]any, b cpstub.ChatBunker) {
			container(cfg)["entrypoint"] = []any{"/bin/bash", "-c", "cat /mnt/disk/key"}
		},
		"another env variable": func(cfg map[string]any, b cpstub.ChatBunker) {
			container(cfg)["env"] = append(env(cfg), map[string]any{"LD_PRELOAD": "/tmp/x.so"})
		},
		"an env name without a value": func(cfg map[string]any, b cpstub.ChatBunker) {
			container(cfg)["env"] = append(env(cfg), "LD_PRELOAD")
		},
		"a member the template does not have": func(cfg map[string]any, b cpstub.ChatBunker) {
			cfg["keyserver-url"] = "https://keys.example"
		},
		"another cvm-version": func(cfg map[string]any, b cpstub.ChatBunker) {
			cfg["cvm-version"] = "0.15.9@sha256:" + strings.Repeat("1", 64)
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			r.configFor = func(b cpstub.ChatBunker) []byte {
				cfg := launchConfig(b.OwnerPublicKey, b.InstanceID)
				change(cfg, b)
				return marshal(t, cfg)
			}
			_, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed)
			if code(err) != "BUNKER_UNAVAILABLE" {
				t.Fatalf("connect: %v, want BUNKER_UNAVAILABLE", err)
			}
			if len(r.dialed) != 0 || r.fake.count() != 0 {
				t.Fatalf("dialed %v before the attestation passed", r.dialed)
			}
		})
	}

	// A document bound to another nonce is a replay.
	r := newRig(t, nil)
	r.cp.ChatBunkers.Attest = func(b cpstub.ChatBunker, nonce string) (int, []byte) {
		return http.StatusOK, marshal(t, testDocument{Nonce: strings.Repeat("0", 64), Config: marshal(t, launchConfig(b.OwnerPublicKey, b.InstanceID)), HostKey: r.fake.spki()})
	}
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" || r.fake.count() != 0 {
		t.Fatalf("a replayed document: %v, %d handshakes", err, r.fake.count())
	}
}

func container(cfg map[string]any) map[string]any {
	return cfg["containers"].([]any)[0].(map[string]any)
}

func env(cfg map[string]any) []any { return container(cfg)["env"].([]any) }

// The real verifier refuses a document it cannot verify and never asks
// the configuration check to pass it: an attestation path that returned no
// error on a document it did not understand would pin whatever host key
// the control plane chose.
func TestTheTinfoilVerifierFailsClosed(t *testing.T) {
	checked := false
	for _, doc := range [][]byte{nil, []byte("{}"), marshal(t, testDocument{Nonce: strings.Repeat("0", 64)})} {
		got, err := TinfoilVerifier{}.Verify(doc, make([]byte, 32), func([]byte) error { checked = true; return nil })
		if err == nil || got != nil {
			t.Fatalf("verified %q: %v, %v", doc, got, err)
		}
	}
	if checked {
		t.Fatal("the configuration was checked for a document that did not verify")
	}
}

// The harness signs in only to the host key the attestation proved: a
// Bunker answering with another key is refused before it can see a
// command, as a man in the middle would answer.
func TestConnectRefusesAHostKeyOtherThanTheAttested(t *testing.T) {
	r := newRig(t, nil)
	impostor := newFakeBunker(t, ownerKeyOf(t, r.keys))
	r.cp.ChatBunkers.Attest = func(b cpstub.ChatBunker, nonce string) (int, []byte) {
		return http.StatusOK, marshal(t, testDocument{Nonce: nonce, Config: marshal(t, launchConfig(b.OwnerPublicKey, b.InstanceID)), HostKey: impostor.spki()})
	}
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" {
		t.Fatalf("connect: %v, want BUNKER_UNAVAILABLE", err)
	}
	if commands, _ := r.fake.recorded(); len(commands) != 0 || r.fake.count() != 0 {
		t.Fatalf("the Bunker with the wrong host key saw %v", commands)
	}
}

// A locked workspace is unlocked with the workspace key, formatting it on
// first use, and the harness signs in again once the Bunker drops the
// connection, whether the unlock's exit status arrived first or not. The
// key goes on stdin, never on the command line. Without the reconnect the
// session would sit on a connection the Bunker has closed.
func TestConnectUnlocksALockedWorkspaceAndSignsInAgain(t *testing.T) {
	for _, dropFirst := range []bool{false, true} {
		r := newRig(t, nil)
		r.fake.locked, r.fake.dropBeforeStatus = true, dropFirst
		s := r.connect(context.Background())
		locked, volume := r.fake.state()
		if locked || !bytes.Equal(volume, r.keys.Workspace[:]) {
			t.Fatalf("drop first %v: locked %v, volume key %x", dropFirst, locked, volume)
		}
		if r.fake.count() != 2 {
			t.Fatalf("drop first %v: %d handshakes, want 2", dropFirst, r.fake.count())
		}
		if err := s.CreateChat(context.Background(), chat1); err != nil {
			t.Fatalf("drop first %v: the session does not work after unlocking: %v", dropFirst, err)
		}
		commands, _ := r.fake.recorded()
		for _, c := range commands {
			if strings.Contains(c, string(r.keys.Workspace[:])) || strings.Contains(c, base64.StdEncoding.EncodeToString(r.keys.Workspace[:])) {
				t.Fatalf("the workspace key was on a command line: %q", c)
			}
		}
	}

	// A Bunker that reports its workspace unlocked before its full system
	// is up is signed in to again until it is, so no file lands on the
	// placeholder the workspace mount then hides.
	r := newRig(t, nil)
	r.fake.locked, r.fake.notReady = true, 1
	r.connect(context.Background())
	if r.fake.count() != 3 {
		t.Fatalf("%d handshakes through a Bunker not yet ready, want 3", r.fake.count())
	}

	// An unlock whose connection drops before it ran is tried again, not
	// taken for a workspace the key does not open.
	r = newRig(t, nil)
	r.fake.locked, r.fake.dropUnlocks = true, 1
	r.connect(context.Background())
	if locked, _ := r.fake.state(); locked {
		t.Fatal("an unlock cut off before it ran was not tried again")
	}

	// A workspace formatted under that key opens with it again.
	r = newRig(t, nil)
	r.fake.locked, r.fake.volume = true, append([]byte(nil), r.keys.Workspace[:]...)
	r.connect(context.Background())
	if locked, _ := r.fake.state(); locked {
		t.Fatal("a formatted workspace did not unlock with its key")
	}
}

// A workspace key that does not open the volume is refused, and the Bunker
// stays locked: a harness that took the drop of a failed unlock for success
// would hand out a session on a Bunker whose files are not there.
func TestConnectRefusesAWrongWorkspaceKey(t *testing.T) {
	r := newRig(t, nil)
	r.fake.locked, r.fake.volume = true, bytes.Repeat([]byte{7}, 32)
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" {
		t.Fatalf("connect: %v, want BUNKER_UNAVAILABLE", err)
	}
	if locked, _ := r.fake.state(); !locked {
		t.Fatal("the wrong key unlocked the workspace")
	}
}

// A command's exit status, stdout and stderr come back as the command left
// them, the script having gone on stdin inside exactly this bubblewrap
// sandbox, whose root holds only the programs, the toolchain pack and the
// chat's own directory, and never on the command line.
func TestRunCommandRunsTheScriptInTheChatsSandbox(t *testing.T) {
	needs(t, "/usr/bin/timeout")
	r := newRig(t, nil)
	s := r.connect(context.Background())
	if err := s.CreateChat(context.Background(), chat1); err != nil {
		t.Fatal(err)
	}
	const marker = "script-marker-5f1c"
	got, err := s.RunCommand(context.Background(), chat1, "echo "+marker+"; pwd; echo oops >&2; exit 3")
	if err != nil {
		t.Fatal(err)
	}
	if got.ExitCode != 3 || string(got.Stderr) != "oops\n" || got.Truncated {
		t.Fatalf("exit %d, stderr %q, truncated %v", got.ExitCode, got.Stderr, got.Truncated)
	}
	if want := marker + "\n" + r.fake.root + "/workspace/chats/" + chat1 + "\n"; string(got.Stdout) != want {
		t.Fatalf("stdout %q, want %q", got.Stdout, want)
	}
	commands, sandboxes := r.fake.recorded()
	for _, c := range commands {
		if strings.Contains(c, marker) {
			t.Fatalf("the script was on the command line: %q", c)
		}
	}
	want := []string{
		"--unshare-all", "--unshare-user", "--die-with-parent", "--new-session", "--disable-userns", "--cap-drop", "ALL",
		"--clearenv", "--setenv", "PATH", "/nix/var/nix/profiles/default/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "--setenv", "HOME", "/tmp", "--setenv", "LANG", "C.UTF-8",
		"--ro-bind-try", "/usr", "/usr", "--ro-bind-try", "/bin", "/bin", "--ro-bind-try", "/sbin", "/sbin",
		"--ro-bind-try", "/lib", "/lib", "--ro-bind-try", "/lib32", "/lib32", "--ro-bind-try", "/lib64", "/lib64",
		"--ro-bind-try", "/etc", "/etc", "--ro-bind-try", "/opt", "/opt", "--ro-bind-try", "/nix/store", "/nix/store",
		"--ro-bind-try", "/nix/var/nix/profiles", "/nix/var/nix/profiles", "--ro-bind-try", "/tinfoil/models/nix", "/tinfoil/models/nix",
		"--proc", "/proc", "--dev", "/dev",
		"--tmpfs", "/tmp", "--tmpfs", "/var", "--dir", "/var/tmp", "--tmpfs", "/run", "--tmpfs", "/home",
		"--bind", "/workspace/chats/" + chat1, "/workspace/chats/" + chat1, "--chdir", "/workspace/chats/" + chat1,
		"--", "/usr/bin/timeout", "-s", "KILL", "310", "/bin/bash", "-s",
	}
	if len(sandboxes) != 1 || !slices.Equal(sandboxes[0], want) {
		t.Fatalf("bubblewrap ran with %q,\nwant %q", sandboxes, want)
	}

	// A chat id that is not one never reaches a command line.
	before, _ := r.fake.recorded()
	for _, id := range []string{"../" + chat1, chat1 + "; rm -rf /", "", "a/b"} {
		if _, err := s.RunCommand(context.Background(), id, "true"); err == nil {
			t.Fatalf("ran a command for chat id %q", id)
		}
	}
	if after, _ := r.fake.recorded(); len(after) != len(before) {
		t.Fatalf("a bad chat id reached the Bunker: %q", after[len(before):])
	}
}

// Ending the caller's context ends the command in the Bunker, not just the
// wait for it: a cancelled run must not leave its command running.
func TestRunCommandEndsTheCommandWhenCancelled(t *testing.T) {
	needs(t, "/usr/bin/timeout")
	r := newRig(t, nil)
	s := r.connect(context.Background())
	s.CreateChat(context.Background(), chat1)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-r.fake.started
		cancel()
	}()
	start := time.Now()
	_, err := s.RunCommand(ctx, chat1, "sleep 30")
	if !errors.Is(err, context.Canceled) || time.Since(start) > 10*time.Second {
		t.Fatalf("run: %v after %s", err, time.Since(start))
	}
	select {
	case <-r.fake.ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the command kept running in the Bunker")
	}
}

// Output past MaxOutput is cut from its middle, each stream on its own,
// keeping its start and its end, where a traceback or a test summary is,
// with a marker of how much was cut, and flagged; and a command that writes
// without end is stopped rather than streamed until it times out.
func TestRunCommandCapsItsOutput(t *testing.T) {
	needs(t, "/usr/bin/timeout")
	r := newRig(t, nil)
	s := r.connect(context.Background())
	s.CreateChat(context.Background(), chat1)
	got, err := s.RunCommand(context.Background(), chat1, "printf START; head -c 100000 /dev/zero | tr '\\0' a; printf END; echo small >&2")
	if err != nil {
		t.Fatal(err)
	}
	head, tail := "START"+strings.Repeat("a", MaxOutput/2-5), strings.Repeat("a", MaxOutput/2-3)+"END"
	if want := head + "\n[70008 bytes cut]\n" + tail; string(got.Stdout) != want || string(got.Stderr) != "small\n" || !got.Truncated || got.ExitCode != 0 {
		t.Fatalf("stdout %d bytes %.20q…%.20q, stderr %q, truncated %v, exit %d", len(got.Stdout), got.Stdout, got.Stdout[max(0, len(got.Stdout)-20):], got.Stderr, got.Truncated, got.ExitCode)
	}
	got, err = s.RunCommand(context.Background(), chat1, "yes")
	if err != nil {
		t.Fatal(err)
	}
	if got.ExitCode != 137 || !bytes.HasPrefix(got.Stdout, []byte("y\ny\n")) || !strings.Contains(string(got.Stdout), " bytes cut]\n") || len(got.Stdout) > MaxOutput+40 || !got.Truncated {
		t.Fatalf("endless output: exit %d, %d bytes, truncated %v", got.ExitCode, len(got.Stdout), got.Truncated)
	}
}

// Files stay within their chat's directory: names that climb out, and
// symbolic links a command left to lead out, are refused, for writes and
// reads; a file written is what the next command and a read see.
func TestFilesStayWithinTheChatsDirectory(t *testing.T) {
	needs(t, "/usr/bin/timeout")
	r := newRig(t, nil)
	s := r.connect(context.Background())
	ctx := context.Background()
	if err := s.PutFile(ctx, chat1, "a.txt", strings.NewReader("x")); err == nil {
		t.Fatal("wrote into a chat that has no directory")
	}
	s.CreateChat(ctx, chat1)
	if err := s.PutFile(ctx, chat1, "report.csv", strings.NewReader("a,b\n1,2\n")); err != nil {
		t.Fatal(err)
	}
	got, err := s.RunCommand(ctx, chat1, "mkdir docs && mv report.csv docs/; cat docs/report.csv; ls -a docs")
	if err != nil || string(got.Stdout) != "a,b\n1,2\n.\n..\nreport.csv\n" {
		t.Fatalf("the command saw %q, %v", got.Stdout, err)
	}
	if b := read(t, s, chat1, "docs/report.csv"); b != "a,b\n1,2\n" {
		t.Fatalf("read back %q", b)
	}
	// Only the directory's top level is written, so no directory on the
	// way can be swapped for a link while the file is written.
	if err := s.PutFile(ctx, chat1, "docs/new.csv", strings.NewReader("x")); err == nil {
		t.Fatal("wrote below the chat directory's top level")
	}

	outside := filepath.Join(r.fake.root, "outside")
	os.MkdirAll(outside, 0o755)
	os.WriteFile(filepath.Join(outside, "secret"), []byte("secret"), 0o644)
	if _, err := s.RunCommand(ctx, chat1, "ln -s "+outside+" escape; ln -s "+outside+"/secret leak; ln -s /workspace/chats/chat2 sibling"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"../chat2/a", "/etc/passwd", "escape/new", "escape/secret", "a/../../chat2/b", "sibling/x"} {
		if err := s.PutFile(ctx, chat1, name, strings.NewReader("pwned")); err == nil {
			t.Errorf("wrote %q", name)
		}
	}
	for _, name := range []string{"../chat2/a", "/etc/passwd", "escape/secret", "leak", "docs"} {
		if f, err := s.GetFile(ctx, chat1, name); err == nil {
			f.Close()
			t.Errorf("read %q", name)
		}
	}
	// A read resolves the path inside the chat's sandbox: what a command
	// left that is not a regular file of the chat's directory, a link out
	// of it, a directory or a FIFO that would hang a reader, is refused as
	// not a file, and a name with nothing there as missing, both leaving
	// the session sound; a link within the directory reads as its file.
	if _, err := s.RunCommand(ctx, chat1, "mkfifo pipe; ln -s docs/report.csv inside"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"escape/secret", "leak", "docs", "pipe"} {
		if _, err := s.GetFile(ctx, chat1, name); !errors.Is(err, ErrNotFile) {
			t.Errorf("reading %q: %v, want ErrNotFile", name, err)
		}
	}
	if _, err := s.GetFile(ctx, chat1, "missing.txt"); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, ErrUnavailable) {
		t.Errorf("reading a missing file: %v", err)
	}
	if b := read(t, s, chat1, "inside"); b != "a,b\n1,2\n" {
		t.Fatalf("a link within the directory read as %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(outside, "secret")); string(b) != "secret" {
		t.Fatalf("a write followed a link out: %q", b)
	}
	if entries, _ := os.ReadDir(outside); len(entries) != 1 {
		t.Fatalf("a write landed outside the chat: %v", entries)
	}
	// A link at the name itself is replaced, not followed.
	if err := s.PutFile(ctx, chat1, "leak", strings.NewReader("mine")); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(outside, "secret")); string(b) != "secret" || read(t, s, chat1, "leak") != "mine" {
		t.Fatalf("writing over a link followed it: outside %q", b)
	}
	if _, err := s.GetFile(ctx, "../x", "a"); err == nil {
		t.Fatal("read from a chat id that is not one")
	}
	// The listing names what is at the directory's top, a regular file
	// with its size and anything else, a link included, without one.
	listed, err := s.Files(ctx, chat1)
	if err != nil || listed["leak"] != 4 || listed["docs"] != -1 || listed["inside"] != -1 || listed["escape"] != -1 || listed["pipe"] != -1 || len(listed) != 6 {
		t.Fatalf("the directory lists %v, %v", listed, err)
	}

	// A write cut off by a lost connection leaves a partial file, which
	// the next write of the same name removes, so the model does not find
	// it among the chat's files.
	stale := path.Base(partialPrefix(ChatsDir+"/"+chat1, "notes.txt")) + "0123456789abcdef"
	if _, err := s.RunCommand(ctx, chat1, "touch "+stale); err != nil {
		t.Fatal(err)
	}
	if err := s.PutFile(ctx, chat1, "notes.txt", strings.NewReader("n")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(r.fake.root, "workspace/chats", chat1, stale)); !os.IsNotExist(err) {
		t.Fatalf("a stale partial file stayed: %v", err)
	}
}

func read(t *testing.T, s Session, chatID, name string) string {
	t.Helper()
	f, err := s.GetFile(context.Background(), chatID, name)
	if err != nil {
		t.Fatalf("get %s: %v", name, err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Chats are directories, created idempotently. Deleting one removes it
// and all it holds, a directory a command left read-only too, and leaves
// the others; deleting it again, or every chat of an account without any,
// is not an error.
func TestChatDirectories(t *testing.T) {
	needs(t, "/usr/bin/timeout")
	r := newRig(t, nil)
	s := r.connect(context.Background())
	ctx := context.Background()
	for _, chat := range []string{chat1, chat1, chat2} {
		if err := s.CreateChat(ctx, chat); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.RunCommand(ctx, chat1, "mkdir locked && touch locked/x && chmod a-w locked"); err != nil {
		t.Fatal(err)
	}
	s.PutFile(ctx, chat2, "b.txt", strings.NewReader("b"))
	chats := filepath.Join(r.fake.root, "workspace/chats")
	for range 2 {
		if err := s.DeleteChat(ctx, chat1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(filepath.Join(chats, chat1)); !os.IsNotExist(err) {
		t.Fatalf("the deleted chat's directory stayed: %v", err)
	}
	if read(t, s, chat2, "b.txt") != "b" {
		t.Fatal("deleting one chat's directory touched another's")
	}
	for range 2 {
		if err := s.DeleteAllChats(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if entries, err := os.ReadDir(chats); err != nil || len(entries) != 0 {
		t.Fatalf("after deleting every chat, the chats' directory holds %v, %v", entries, err)
	}
}

// Each Connect opens a connection of its own, attested afresh, which closes
// with its session, and renews the lease; another owner key is refused as
// keys that are not the account's before any handshake.
func TestEachConnectOpensItsOwnConnection(t *testing.T) {
	r := newRig(t, nil)
	before := time.Now().UTC().Truncate(time.Second)
	first := r.connect(context.Background())
	if a := first.Attestation(); a.ConfigDigest != testTemplate(t) || a.VerifiedAt.Before(before) || a.VerifiedAt.After(time.Now()) {
		t.Fatalf("the session verified %+v", a)
	}
	renewed := r.bunker().Renewals
	second := r.connect(context.Background())
	if r.fake.count() != 2 || len(r.bunker().Nonces) != 2 || r.bunker().Renewals <= renewed {
		t.Fatalf("%d handshakes, %d attestations, %d renewals for two connects", r.fake.count(), len(r.bunker().Nonces), r.bunker().Renewals-renewed)
	}
	first.Close()
	if err := second.CreateChat(context.Background(), chat1); err != nil {
		t.Fatalf("closing one session closed the other's connection: %v", err)
	}
	second.Close()
	if err := second.CreateChat(context.Background(), chat1); err == nil {
		t.Fatal("a closed session still answered")
	}
	if _, err := r.remote.Connect(context.Background(), r.caller, testKeys(9, 101), testSealed); code(err) != "BUNKER_KEY_MISMATCH" || r.fake.count() != 2 {
		t.Fatalf("another owner key: %v, %d handshakes", err, r.fake.count())
	}
}

// A Bunker still starting, or stopping, after StartWait answers
// BUNKER_STARTING, so the client retries; one that comes up within it is
// waited for; a failed one, a control plane that fails, and a caller
// without its chat token answer BUNKER_UNAVAILABLE.
func TestConnectMapsTheBunkersState(t *testing.T) {
	r := newRig(t, func(c *Config) { c.StartWait = 200 * time.Millisecond })
	r.cp.ChatBunkers.StartAs = "starting"
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_STARTING" {
		t.Fatalf("starting: %v", err)
	}
	if r.fake.count() != 0 {
		t.Fatal("signed in to a Bunker that is not running")
	}
	r.cp.ChatBunkers.Mu.Lock()
	r.cp.ChatBunkers.Bunkers[r.caller.AccountID()].Status = "stopping"
	r.cp.ChatBunkers.Mu.Unlock()
	// A stopping Bunker's keys may be a torn-down one's, so none are
	// reported.
	if status, kept, err := r.remote.Ensure(context.Background(), r.caller, r.keys, testSealed); err != nil || status != StatusStarting || kept != nil {
		t.Fatalf("stopping: %v, %q, %v", status, kept, err)
	}
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_STARTING" {
		t.Fatalf("stopping: %v", err)
	}

	r = newRig(t, nil)
	r.cp.ChatBunkers.StartAs, r.cp.ChatBunkers.SSHPort = "starting", 2222
	go func() {
		time.Sleep(100 * time.Millisecond)
		r.cp.ChatBunkers.Mu.Lock()
		for _, b := range r.cp.ChatBunkers.Bunkers {
			b.Status = "running"
		}
		r.cp.ChatBunkers.Mu.Unlock()
	}()
	r.connect(context.Background())
	if r.dialed[0] != "bunker.test:2222" {
		t.Fatalf("dialed %q", r.dialed[0])
	}

	// A running Bunker without a published SSH port is waited for as a
	// starting one, and never dialed on another port; one reported on a
	// port no TCP port can be is refused.
	for port, want := range map[int]string{0: "BUNKER_STARTING", 70000: "BUNKER_UNAVAILABLE", -1: "BUNKER_UNAVAILABLE"} {
		r = newRig(t, func(c *Config) { c.StartWait = 200 * time.Millisecond })
		r.remote.Ensure(context.Background(), r.caller, r.keys, testSealed)
		r.cp.ChatBunkers.Mu.Lock()
		r.cp.ChatBunkers.Bunkers[r.caller.AccountID()].SSHPort = port
		r.cp.ChatBunkers.Mu.Unlock()
		if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != want || len(r.dialed) != 0 {
			t.Fatalf("port %d: %v, dialed %v", port, err, r.dialed)
		}
	}

	r = newRig(t, nil)
	r.cp.ChatBunkers.StartAs = "failed"
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" {
		t.Fatalf("failed: %v", err)
	}

	r = newRig(t, nil)
	r.cp.ChatBunkers.Fail = http.StatusInternalServerError
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" {
		t.Fatalf("control plane failing: %v", err)
	}
	if _, _, err := r.remote.Ensure(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" {
		t.Fatalf("ensure with the control plane failing: %v", err)
	}

	r = newRig(t, nil)
	r.caller.ChatToken = HeldToken(auth.Secret("not-the-held-token"))
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" || r.bunker().ID != "" {
		t.Fatalf("a token the control plane refuses: %v", err)
	}
	if _, err := r.remote.Connect(context.Background(), r.caller, nil, testSealed); err == nil {
		t.Fatalf("no keys: %v", err)
	}
}

// Whether an account has a Bunker is asked without a chat token when the
// caller holds none, so an account without chat access can still delete
// its chats; reaching the Bunker still needs one.
func TestExistsNeedsNoChatToken(t *testing.T) {
	r := newRig(t, nil)
	tokenless := r.caller
	tokenless.ChatToken = nil
	if exists, err := r.remote.Exists(context.Background(), tokenless); err != nil || exists {
		t.Fatalf("an account without a Bunker: %v, %v", exists, err)
	}
	r.connect(context.Background())
	if exists, err := r.remote.Exists(context.Background(), tokenless); err != nil || !exists {
		t.Fatalf("an account with a Bunker: %v, %v", exists, err)
	}
	if _, err := r.remote.Connect(context.Background(), tokenless, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" {
		t.Fatalf("connect without a chat token: %v", err)
	}
}

// Ensure starts the Bunker without waiting, keeping the sealed keys of the
// ensure that created it and answering them on every later one, and Renew
// extends its lease, each acting on the caller's own chat account.
func TestEnsureAndRenew(t *testing.T) {
	r := newRig(t, nil)
	r.cp.ChatBunkers.StartAs = "starting"
	status, kept, err := r.remote.Ensure(context.Background(), r.caller, r.keys, testSealed)
	if err != nil || status != StatusStarting || r.bunker().OwnerPublicKey != r.keys.OwnerPublicKey() || !bytes.Equal(kept, testSealed.Sealed) {
		t.Fatalf("ensure: %v, %v, owner %q, kept %q", status, err, r.bunker().OwnerPublicKey, kept)
	}
	if b := r.bunker(); b.KeyID != testSealed.KeyID {
		t.Fatalf("the Bunker keeps key id %q", b.KeyID)
	}
	if _, kept, err = r.remote.Ensure(context.Background(), r.caller, r.keys, SealedKeys{Sealed: []byte("other"), KeyID: testSealed.KeyID}); err != nil || !bytes.Equal(kept, testSealed.Sealed) {
		t.Fatalf("a later ensure: %v, kept %q", err, kept)
	}
	if _, _, err := r.remote.Ensure(context.Background(), r.caller, testKeys(9, 101), testSealed); code(err) != "BUNKER_KEY_MISMATCH" {
		t.Fatalf("another owner key: %v", err)
	}
	before := r.bunker().Renewals
	if err := r.remote.Renew(context.Background(), r.caller); err != nil || r.bunker().Renewals != before+1 {
		t.Fatalf("renew: %v, renewals %d", err, r.bunker().Renewals)
	}
	other := r.caller
	other.Account.UserID = "user_bob"
	if err := r.remote.Renew(context.Background(), other); code(err) != "BUNKER_UNAVAILABLE" {
		t.Fatalf("renewing an account without a Bunker: %v", err)
	}
}

// Instances a configuration may bind.
const (
	instanceA = "11111111-1111-4111-8111-111111111111"
	instanceB = "22222222-2222-4222-8222-222222222222"
)

// Two Bunkers of one release share a template digest whatever owner and
// instance they bind, and the digest changes with anything else. Only the
// configuration's one canonical form is accepted, so the digest never
// depends on the Bunker's parser refusing a spelling this one reads
// otherwise.
func TestTheTemplateDigestBlanksOnlyWhatEachInstanceBinds(t *testing.T) {
	a, boundA, err := TemplateDigest(marshal(t, launchConfig("owner-a", instanceA)))
	if err != nil {
		t.Fatal(err)
	}
	b, boundB, err := TemplateDigest(marshal(t, launchConfig("owner-b", instanceB)))
	if err != nil || a != b {
		t.Fatalf("two instances' digests: %s, %s, %v", a, b, err)
	}
	if boundA[envOwnerKey] != "owner-a" || boundB[envInstance] != instanceB || boundA[envNoMonitor] != "1" {
		t.Fatalf("bound %v and %v", boundA, boundB)
	}
	canonical := `{"containers":[{"env":[{"SANDBOX_OWNER_PUBLIC_KEY":"x"},{"SANDBOX_INSTANCE_ID":"` + instanceA + `"},{"NO_MONITOR":"1"}],"image":"i","name":"workspace"}],"cvm-version":"0.15.8"}`
	if _, _, err := TemplateDigest([]byte(canonical)); err != nil {
		t.Fatalf("a canonical config: %v", err)
	}
	for name, config := range map[string]string{
		"reordered members":      strings.Replace(canonical, `"image":"i","name":"workspace"`, `"name":"workspace","image":"i"`, 1),
		"spacing":                strings.Replace(canonical, `,"cvm-version"`, `, "cvm-version"`, 1),
		"an escaped letter":      strings.Replace(canonical, `"name":"workspace"`, `"name":"w\u006frkspace"`, 1),
		"a fraction":             strings.Replace(canonical, `"name":"workspace"`, `"name":"workspace","port":22.0`, 1),
		"an exponent":            strings.Replace(canonical, `"name":"workspace"`, `"name":"workspace","port":22e0`, 1),
		"a huge integer":         strings.Replace(canonical, `"name":"workspace"`, `"name":"workspace","port":9007199254740993`, 1),
		"null":                   strings.Replace(canonical, `"name":"workspace"`, `"name":"workspace","port":null`, 1),
		"an instance not a UUID": strings.Replace(canonical, instanceA, "instance-a", 1),
	} {
		if _, _, err := TemplateDigest([]byte(config)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	other := launchConfig("owner-a", instanceA)
	container(other)["name"] = "other"
	if d, _, _ := TemplateDigest(marshal(t, other)); d == a {
		t.Fatal("a changed container name kept the digest")
	}
	for name, config := range map[string]string{
		"duplicate members": `{"containers":[],"containers":[]}`,
		"no owner key":      `{"containers":[{"env":[{"SANDBOX_INSTANCE_ID":"` + instanceA + `"},{"NO_MONITOR":"1"}]}]}`,
		"a bare name":       `{"containers":[{"env":[{"SANDBOX_OWNER_PUBLIC_KEY":"x"},{"SANDBOX_INSTANCE_ID":"` + instanceA + `"},{"NO_MONITOR":"1"},"PATH"]}]}`,
		"a two-name entry":  `{"containers":[{"env":[{"SANDBOX_INSTANCE_ID":"` + instanceA + `","SANDBOX_OWNER_PUBLIC_KEY":"x"},{"NO_MONITOR":"1"}]}]}`,
	} {
		if _, _, err := TemplateDigest([]byte(config)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := ParseConfigPolicy(" , "); err == nil {
		t.Error("an empty policy was accepted")
	}
	if p, err := ParseConfigPolicy("sha256:" + a); err != nil || len(p.TemplateDigests) != 1 || p.TemplateDigests[0] != a {
		t.Errorf("policy %v, %v", p, err)
	}
}

// A Bunker a start fresh is tearing down is ensured until the reaper has
// deleted it and an ensure creates the account's new one, which then opens.
func TestConnectWaitsOutATornDownBunker(t *testing.T) {
	r := newRig(t, func(c *Config) { c.StartWait = 5 * time.Second; c.Poll = 10 * time.Millisecond })
	account := r.caller.AccountID()
	r.cp.ChatBunkers.Mu.Lock()
	r.cp.ChatBunkers.Bunkers[account] = &cpstub.ChatBunker{ID: "old", Status: "stopping", OwnerPublicKey: testKeys(9, 99).OwnerPublicKey(), SealedKeys: []byte("old"), KeyID: "old", TornDown: true}
	r.cp.ChatBunkers.Mu.Unlock()
	go func() {
		time.Sleep(100 * time.Millisecond)
		r.cp.ChatBunkers.Mu.Lock()
		delete(r.cp.ChatBunkers.Bunkers, account)
		r.cp.ChatBunkers.Mu.Unlock()
	}()
	s, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed)
	if err != nil {
		t.Fatalf("connect through a teardown: %v", err)
	}
	s.Close()
	r.cp.ChatBunkers.Mu.Lock()
	defer r.cp.ChatBunkers.Mu.Unlock()
	if b := r.cp.ChatBunkers.Bunkers[account]; b == nil || b.ID == "old" || b.OwnerPublicKey != r.keys.OwnerPublicKey() {
		t.Fatalf("the account's Bunker is %+v", b)
	}
}

// The configuration the control plane renders for a chat Bunker of sandbox
// release v0.1.61 (its tinfoil-config.yml with the owner key, an instance,
// NO_MONITOR=1, a 32GB workspace and inbound port 22 bound, normalized as
// the control plane normalizes it) has the template digest the README
// gives for that release.
func TestTheTemplateDigestOfRelease0161(t *testing.T) {
	config, err := os.ReadFile("testdata/chat-bunker-v0.1.61.json")
	if err != nil {
		t.Fatal(err)
	}
	digest, bound, err := TemplateDigest(config)
	if err != nil || digest != "1be5f605d30972a15bb54cbf583cf556364e81d944939b79cb6cf411fc15f4a3" || bound[envNoMonitor] != "1" {
		t.Fatalf("digest %s, %v, %v", digest, bound, err)
	}
}
