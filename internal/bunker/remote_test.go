package bunker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/tinfoil-go/verify"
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

// testDocument stands in for an attestation document: the nonce it is
// bound to, the config the hardware launched and the name the registry
// endorses it under, and its host key. fakeVerifier accepts it as
// tinfoil-go accepts a real one for a pin: only when the pin names that
// config's registry project and digest.
type testDocument struct {
	Nonce   string `json:"nonce"`
	Config  []byte `json:"config"`
	Name    string `json:"name"`
	HostKey string `json:"host_key"`
}

type fakeVerifier struct{}

// spkiEvidence endorses one host key, as a verified attestation does.
type spkiEvidence string

func (e spkiEvidence) CryptoMaterialData(id, format string) (string, bool) {
	return string(e), id == HostKeyID && e != ""
}

func (fakeVerifier) Verify(doc, nonce []byte, pin verify.Pin) (*Attested, error) {
	var d testDocument
	if err := json.Unmarshal(doc, &d); err != nil {
		return nil, err
	}
	if d.Nonce != hex.EncodeToString(nonce) {
		return nil, errors.New("the document is bound to another nonce")
	}
	launched, err := registryPin(d.Name, storageHash(d.Config))
	if err != nil || pin != launched {
		return nil, fmt.Errorf("the document's config is not the pinned %q", pin.Project)
	}
	key, err := EndorsedHostKey(spkiEvidence(d.HostKey))
	if err != nil {
		return nil, err
	}
	return &Attested{HostKey: key}, nil
}

// The sandbox release the tests' Bunkers run: v0.1.61's template, and the
// config the control plane rendered from it for one Bunker (owner key,
// instance, NO_MONITOR=1, a 32GB workspace and inbound port 22 bound,
// normalized to JSON), whose owner key and instance launchConfig replaces.
const (
	testTag          = "v0.1.61"
	renderedOwner    = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOwner1"
	renderedInstance = "11111111-1111-4111-8111-111111111111"
	releaseImage     = "e023c7961fea9ee1d1118008b152dba5b6687ec0a16dc7e6f41ba189bdcef767"
	testConfigIdent  = "/acme-org/chat-bunker"
)

func readTestdata(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "release-v0.1.61", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// launchConfig is the config the control plane renders for a Bunker of the
// release that measures owner and instance.
func launchConfig(t *testing.T, owner, instance string) string {
	t.Helper()
	config := string(readTestdata(t, "rendered.json"))
	for _, bound := range []string{renderedOwner, renderedInstance} {
		if strings.Count(config, bound) != 1 {
			t.Fatalf("the rendered config binds %q %d times", bound, strings.Count(config, bound))
		}
	}
	return strings.NewReplacer(renderedOwner, owner, renderedInstance, instance).Replace(config)
}

// changed is config, read as JSON, changed and written back in its one
// canonical form, so only the change can make the harness refuse it.
func changed(t *testing.T, config string, change func(cfg map[string]any)) string {
	t.Helper()
	var cfg map[string]any
	if err := jsonv2.Unmarshal([]byte(config), &cfg); err != nil {
		t.Fatal(err)
	}
	change(cfg)
	out, err := jsonv2.Marshal(cfg, jsonv2.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	value := jsontext.Value(out)
	if err := value.Canonicalize(); err != nil {
		t.Fatal(err)
	}
	return string(value)
}

// fakeGitHub serves release templates and accepts provenance only for
// the subjects it lists, by workflow, ref pattern and digest, counting the
// calls of each.
type fakeGitHub struct {
	mu        sync.Mutex
	templates map[string][]byte
	attested  map[string]bool
	fail      error
	fetches   int
	verified  int
	onImage   func()
	onFetch   func(string)
}

func provenanceKey(repo, workflow, ref string, digest [32]byte) string {
	return repo + " " + workflow + " " + ref + " " + hex.EncodeToString(digest[:])
}

func (g *fakeGitHub) FetchReleaseAsset(ctx context.Context, repo, tag, name string, limit int64) ([]byte, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.fetches++
	if g.onFetch != nil {
		g.onFetch(tag)
	}
	if g.fail != nil {
		return nil, g.fail
	}
	data, ok := g.templates[repo+"@"+tag+"/"+name]
	if !ok || int64(len(data)) > limit {
		return nil, errors.New("unexpected HTTP status 404")
	}
	return data, nil
}

func (g *fakeGitHub) VerifyProvenance(ctx context.Context, repo, workflow, ref string, digest [32]byte) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.verified++
	if !g.attested[provenanceKey(repo, workflow, ref, digest)] {
		return errors.New("release has no attestations")
	}
	if g.onImage != nil && hex.EncodeToString(digest[:]) == releaseImage {
		g.onImage()
	}
	return nil
}

// publish has g serve template as repo's release tag, built by its release
// workflow at that tag, and attest image as built on main.
func (g *fakeGitHub) publish(repo, tag string, template []byte, image string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.templates[repo+"@"+tag+"/tinfoil-config.yml"] = template
	g.attested[provenanceKey(repo, "tinfoil-release-publish.yml", "refs/tags/"+tag, sha256.Sum256(template))] = true
	digest, _ := hex.DecodeString(image)
	g.attested[provenanceKey(repo, "tinfoil-release.yml", "refs/heads/main", [32]byte(digest))] = true
}

func marshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// rig is a Remote wired to cpstub over HTTP, to a fakeGitHub that
// publishes the sandbox release, and to a fakeBunker over SSH, with the
// account's keys and its caller.
type rig struct {
	t      *testing.T
	cp     *cpstub.Store
	github *fakeGitHub
	fake   *fakeBunker
	remote *Remote
	keys   *Keys
	caller Caller
	// dialed are the addresses the harness dialed.
	mu     sync.Mutex
	dialed []string
	// deploy changes the deployment the control plane reports for a
	// created Bunker, and attest the config its attestation proves; both
	// leave the release's rendered config when nil.
	deploy func(b *cpstub.ChatBunker)
	attest func(b cpstub.ChatBunker) (config, name string)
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

// configName is the registry name the control plane publishes config
// under.
func configName(config string) string { return testConfigIdent + "/" + storageHash([]byte(config)) }

func newRig(t *testing.T, configure func(*Config)) *rig {
	t.Helper()
	r := &rig{t: t, cp: cpstub.New(), keys: testKeys(1, 101), github: &fakeGitHub{templates: map[string][]byte{}, attested: map[string]bool{}}}
	r.github.publish(sandboxRepo, testTag, readTestdata(t, "tinfoil-config.yml"), releaseImage)
	r.fake = newFakeBunker(t, ownerKeyOf(t, r.keys))
	server := httptest.NewServer(r.cp)
	t.Cleanup(server.Close)
	r.cp.ChatBunkers.Domain = "bunker.test"
	r.cp.ChatBunkers.Token = func(user, org, token string) bool { return token == testToken }
	r.cp.ChatBunkers.Deploy = func(b *cpstub.ChatBunker) {
		b.Config = launchConfig(t, b.OwnerPublicKey, b.InstanceID)
		b.ConfigName, b.Repo, b.Tag = configName(b.Config), sandboxRepo, testTag
		if r.deploy != nil {
			r.deploy(b)
		}
	}
	r.cp.ChatBunkers.Attest = func(b cpstub.ChatBunker, nonce string) (int, []byte) {
		config, name := b.Config, b.ConfigName
		if r.attest != nil {
			config, name = r.attest(b)
		}
		return http.StatusOK, marshal(t, testDocument{Nonce: nonce, Config: []byte(config), Name: name, HostKey: r.fake.spki()})
	}
	cfg := Config{
		Controlplane: controlplane.NewClient(server.URL, nil, controlplane.WithServiceSecret("enclave")),
		Releases:     r.github,
		Provenance:   r.github,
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

func container(cfg map[string]any) map[string]any {
	return cfg["containers"].([]any)[0].(map[string]any)
}

// A Bunker opens only once the config the control plane reports is its
// release's template with only its parameters bound, its template and
// image were built by the release's workflows, the config measures this
// account's owner key, the instance the control plane reported and direct
// SSH, and the attestation proves that config; the harness dials nothing
// before. Each case would let the control plane hand a session to a Bunker
// running something the release never shipped, or to another account's.
func TestConnectRefusesABunkerThatIsNotItsRelease(t *testing.T) {
	other := testKeys(9, 99).OwnerPublicKey()
	redeploy := func(change func(cfg map[string]any)) func(b *cpstub.ChatBunker) {
		return func(b *cpstub.ChatBunker) {
			b.Config = changed(t, b.Config, change)
			b.ConfigName = configName(b.Config)
		}
	}
	cases := map[string]struct {
		deploy  func(b *cpstub.ChatBunker)
		attest  func(b cpstub.ChatBunker) (string, string)
		publish func(g *fakeGitHub)
		want    string
	}{
		"an entrypoint of its own": {deploy: redeploy(func(cfg map[string]any) {
			container(cfg)["entrypoint"] = []any{"/bin/bash", "-c", "cat /mnt/disk/key"}
		}), want: "differs from the release template"},
		"a member the template does not have": {deploy: redeploy(func(cfg map[string]any) {
			cfg["keyserver-url"] = "https://keys.example"
		}), want: "differs from the release template"},
		"another env variable": {deploy: redeploy(func(cfg map[string]any) {
			container(cfg)["env"] = append(container(cfg)["env"].([]any), map[string]any{"LD_PRELOAD": "/tmp/x.so"})
		}), want: "differs from the release template"},
		"another image": {deploy: redeploy(func(cfg map[string]any) {
			container(cfg)["image"] = "ghcr.io/" + sandboxRepo + "@sha256:" + strings.Repeat("3", 64)
		}), want: "differs from the release template"},
		"an image the release workflow did not build": {publish: func(g *fakeGitHub) {
			g.attested = map[string]bool{}
			g.publish(sandboxRepo, testTag, readTestdata(t, "tinfoil-config.yml"), strings.Repeat("3", 64))
		}, want: "image ghcr.io/"},
		"a template its release did not publish": {publish: func(g *fakeGitHub) {
			g.attested = map[string]bool{}
		}, want: "no attestations"},
		"another repository": {deploy: func(b *cpstub.ChatBunker) { b.Repo = "acme/sandbox" }, publish: func(g *fakeGitHub) {
			g.publish("acme/sandbox", testTag, readTestdata(t, "tinfoil-config.yml"), releaseImage)
		}, want: "unexpected workload configuration"},
		"a config name that is not its digest": {deploy: func(b *cpstub.ChatBunker) {
			b.ConfigName = configName(launchConfig(t, other, b.InstanceID))
		}, want: "does not match its digest"},
		"another owner key": {deploy: func(b *cpstub.ChatBunker) {
			b.Config = launchConfig(t, other, b.InstanceID)
			b.ConfigName = configName(b.Config)
		}, want: "another owner key"},
		"another instance": {deploy: func(b *cpstub.ChatBunker) {
			b.Config = launchConfig(t, b.OwnerPublicKey, "00000000-0000-4000-8000-000000000000")
			b.ConfigName = configName(b.Config)
		}, want: "measures instance"},
		"an attestation of another config": {attest: func(b cpstub.ChatBunker) (string, string) {
			config := launchConfig(t, other, b.InstanceID)
			return config, configName(config)
		}, want: "is not the pinned"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			r.deploy, r.attest = tc.deploy, tc.attest
			if tc.publish != nil {
				tc.publish(r.github)
			}
			_, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed)
			if code(err) != "BUNKER_UNAVAILABLE" || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("connect: %v, want BUNKER_UNAVAILABLE for %q", err, tc.want)
			}
			if len(r.dialed) != 0 || r.fake.count() != 0 {
				t.Fatalf("dialed %v before the Bunker was verified", r.dialed)
			}
		})
	}

	// A document bound to another nonce is a replay.
	r := newRig(t, nil)
	r.cp.ChatBunkers.Attest = func(b cpstub.ChatBunker, nonce string) (int, []byte) {
		return http.StatusOK, marshal(t, testDocument{Nonce: strings.Repeat("0", 64), Config: []byte(b.Config), Name: b.ConfigName, HostKey: r.fake.spki()})
	}
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" || r.fake.count() != 0 {
		t.Fatalf("a replayed document: %v, %d handshakes", err, r.fake.count())
	}
}

func TestConnectPreparesAReplacementReleaseDuringBoot(t *testing.T) {
	const replacement = "v0.1.62"
	r := newRig(t, nil)
	r.cp.ChatBunkers.StartAs = "starting"
	r.github.publish(sandboxRepo, replacement, readTestdata(t, "tinfoil-config.yml"), releaseImage)
	r.github.onFetch = func(tag string) {
		r.cp.ChatBunkers.Mu.Lock()
		defer r.cp.ChatBunkers.Mu.Unlock()
		b := r.cp.ChatBunkers.Bunkers[r.caller.AccountID()]
		if tag == testTag {
			b.Tag = replacement
		} else if tag == replacement {
			b.Status = "running"
		}
	}
	s := r.connect(t.Context())
	defer s.Close()
	if got := s.Attestation().Release; got != replacement || r.github.fetches != 2 {
		t.Fatalf("connected to %s after %d release fetches", got, r.github.fetches)
	}
}

func TestConnectPreparesReleaseDuringBootAndChecksTheRunningConfig(t *testing.T) {
	for _, change := range []bool{false, true} {
		r := newRig(t, nil)
		r.cp.ChatBunkers.StartAs = "starting"
		r.github.onImage = func() {
			r.cp.ChatBunkers.Mu.Lock()
			defer r.cp.ChatBunkers.Mu.Unlock()
			b := r.cp.ChatBunkers.Bunkers[r.caller.AccountID()]
			b.Status = "running"
			if change {
				b.ConfigName = configName("different configuration")
			}
		}
		session, err := r.remote.Connect(t.Context(), r.caller, r.keys, testSealed)
		if change {
			if code(err) != "BUNKER_UNAVAILABLE" || r.fake.count() != 0 {
				t.Fatalf("changed configuration: %v, %d handshakes", err, r.fake.count())
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		session.Close()
		if r.github.fetches != 1 || r.github.verified != 2 {
			t.Fatalf("cold start: %d fetches and %d provenance checks", r.github.fetches, r.github.verified)
		}
	}
}

// A release's template and image provenance are fetched once and kept for
// later connects; a fetch that fails answers BUNKER_UNAVAILABLE and is not
// kept, so the next connect fetches again. Without the cache every connect
// would wait on GitHub; caching a failure would lock the account out.
func TestConnectVerifiesAReleaseOnce(t *testing.T) {
	r := newRig(t, nil)
	r.github.fail = errors.New("unexpected HTTP status 503")
	if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" || r.fake.count() != 0 {
		t.Fatalf("a failed fetch: %v, %d handshakes", err, r.fake.count())
	}
	r.github.fail = nil
	r.connect(context.Background())
	r.connect(context.Background())
	if r.github.fetches != 2 || r.github.verified != 2 {
		t.Fatalf("%d fetches and %d provenance checks for a failed and two good connects", r.github.fetches, r.github.verified)
	}
}

// The real verifier refuses a document it cannot verify, and a call
// without a pin: an attestation path that returned no error on a document
// it did not understand would pin whatever host key the control plane
// chose.
func TestTheTinfoilVerifierFailsClosed(t *testing.T) {
	pin, err := registryPin(testConfigIdent+"/"+releaseImage, releaseImage)
	if err != nil {
		t.Fatal(err)
	}
	for _, doc := range [][]byte{nil, []byte("{}"), marshal(t, testDocument{Nonce: strings.Repeat("0", 64)})} {
		for _, pin := range []verify.Pin{pin, {}} {
			if got, err := (TinfoilVerifier{}).Verify(doc, make([]byte, 32), pin); err == nil || got != nil {
				t.Fatalf("verified %q for %v: %v, %v", doc, pin, got, err)
			}
		}
	}
}

// The harness signs in only to the host key the attestation proved: a
// Bunker answering with another key is refused before it can see a
// command, as a man in the middle would answer.
func TestConnectRefusesAHostKeyOtherThanTheAttested(t *testing.T) {
	r := newRig(t, nil)
	impostor := newFakeBunker(t, ownerKeyOf(t, r.keys))
	r.cp.ChatBunkers.Attest = func(b cpstub.ChatBunker, nonce string) (int, []byte) {
		return http.StatusOK, marshal(t, testDocument{Nonce: nonce, Config: []byte(b.Config), Name: b.ConfigName, HostKey: impostor.spki()})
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

	// After unlocking, systemd may hold /run/nologin briefly so sshd rejects
	// unprivileged logins until boot settles; Connect retries sign-in rather
	// than failing the first command with BUNKER_UNAVAILABLE.
	r = newRig(t, nil)
	r.fake.locked, r.fake.rejectAuthUnlocked = true, 2
	s := r.connect(context.Background())
	if err := s.CreateChat(context.Background(), chat1); err != nil {
		t.Fatalf("connect through transient post-unlock auth refusals: %v", err)
	}

	// A transient attestation relay 409/503 right after the Bunker reports
	// running is retried with a fresh nonce rather than failing first use.
	r = newRig(t, nil)
	attempts := 0
	origAttest := r.cp.ChatBunkers.Attest
	r.cp.ChatBunkers.Attest = func(b cpstub.ChatBunker, nonce string) (int, []byte) {
		attempts++
		if attempts <= 2 {
			return http.StatusConflict, []byte(`{"error":{"message":"private connection unavailable"}}`)
		}
		return origAttest(b, nonce)
	}
	r.connect(context.Background())
	if attempts != 3 {
		t.Fatalf("expected 3 attestation attempts after 2 transient 409s, got %d", attempts)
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
		"--bind", "/workspace/chats/" + chat1, "/workspace/chats/" + chat1,
		"--ro-bind-try", "/workspace/research-sources/" + chat1, "/workspace/sources",
		"--remount-ro", "/", "--chdir", "/workspace/chats/" + chat1,
		"--", "/usr/bin/timeout", "-s", "KILL", "310", "/bin/bash", "-c", sandboxShell,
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

func TestConnectDrainsDeletionsBeforeReturningTheWorkspace(t *testing.T) {
	needs(t, "/usr/bin/flock")
	r := newRig(t, nil)
	ctx := t.Context()
	s := r.connect(ctx)
	for _, id := range []string{chat1, chat2} {
		if err := s.CreateChat(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := s.PutFile(ctx, id, "work", strings.NewReader(id)); err != nil {
			t.Fatal(err)
		}
		if err := s.PutResearchSource(ctx, id, "source.md", strings.NewReader(id)); err != nil {
			t.Fatal(err)
		}
		if err := s.PutProjectFile(ctx, id, strings.Repeat("a", 32), "input.txt", strings.NewReader(id)); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	cb := r.cp.ChatBunkers
	cb.Mu.Lock()
	b := cb.Bunkers[r.caller.AccountID()]
	b.DeferredCleanup = true
	b.Deletions = []controlplane.BunkerDeletion{{DeletionID: 1, ChatID: chat1}}
	cb.Mu.Unlock()

	// Lose the acknowledgment after the filesystem has been cleaned.
	root, err := os.Open(filepath.Join(r.fake.root, "workspace"))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var requests atomic.Int32
	r.cp.Mu.Lock()
	r.cp.CaptureHeaders = func(req *http.Request) {
		if req.URL.Path != controlplane.ChatBunkerPath+"/deletions" {
			return
		}
		if err := syscall.Flock(int(root.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
			if err == nil {
				_ = syscall.Flock(int(root.Fd()), syscall.LOCK_UN)
			}
			t.Errorf("another connection could race cleanup: %v", err)
		}
		if requests.Add(1) == 2 {
			cb.Mu.Lock()
			cb.Fail = http.StatusServiceUnavailable
			cb.Mu.Unlock()
		}
	}
	r.cp.Mu.Unlock()
	if got, err := r.remote.Connect(ctx, r.caller, r.keys, testSealed); got != nil || !errors.Is(err, ErrUnavailable) || len(r.bunker().Deletions) != 1 {
		t.Fatalf("failed acknowledgment: session=%v err=%v", got != nil, err)
	}
	for _, dir := range []string{ChatsDir, ResearchSourcesDir, ChatInputsDir} {
		if _, err := os.Stat(filepath.Join(r.fake.root, dir, chat1)); !os.IsNotExist(err) {
			t.Fatalf("deleted folder in %s: %v", dir, err)
		}
	}
	cb.Mu.Lock()
	cb.Fail = 0
	cb.Mu.Unlock()
	next := r.connect(ctx)
	if data, err := os.ReadFile(filepath.Join(r.fake.root, ChatInputsDir, chat2, strings.Repeat("a", 32), "input.txt")); err != nil || string(data) != chat2 {
		t.Fatalf("other chat's upload: %q, %v", data, err)
	}
	if len(r.bunker().Deletions) != 0 || read(t, next, chat2, "work") != chat2 {
		t.Fatal("retry did not settle cleanup and preserve the other chat")
	}
	if source, err := os.ReadFile(filepath.Join(r.fake.root, ResearchSourcesDir, chat2, "source.md")); err != nil || string(source) != chat2 {
		t.Fatalf("other chat's research source: %q, %v", source, err)
	}
	if err := next.CreateChat(ctx, chat1); err != nil {
		t.Fatal(err)
	}
	if err := next.PutFile(ctx, chat1, "work", strings.NewReader("restored")); err != nil {
		t.Fatal(err)
	}
	if read(t, r.connect(ctx), chat1, "work") != "restored" {
		t.Fatal("a later connection cleaned a restored chat again")
	}
}

// Each Connect opens a connection of its own, attested afresh, which closes
// with its session, and renews the lease; another owner key is refused as
// keys that are not the account's before any handshake.
func TestEachConnectOpensItsOwnConnection(t *testing.T) {
	r := newRig(t, nil)
	before := time.Now().UTC().Truncate(time.Second)
	first := r.connect(context.Background())
	if a := first.Attestation(); a.ConfigDigest != storageHash([]byte(r.bunker().Config)) || a.Release != testTag || a.VerifiedAt.Before(before) || a.VerifiedAt.After(time.Now()) {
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

func TestConnectChecksReadinessInsideTheLastPollInterval(t *testing.T) {
	r := newRig(t, func(c *Config) {
		c.StartWait = time.Second
		c.Poll = c.StartWait
	})
	cb := r.cp.ChatBunkers
	cb.StartAs = "starting"
	r.cp.CaptureHeaders = func(req *http.Request) {
		if req.URL.Path == controlplane.ChatBunkerPath+"/status" {
			cb.Mu.Lock()
			cb.Bunkers[r.caller.AccountID()].Status = "running"
			cb.Mu.Unlock()
		}
	}
	s := r.connect(t.Context())
	if s.Attestation().Release != testTag {
		t.Fatal("the last readiness check did not reach the attested workspace")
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

	// A running Bunker without a published SSH port or a config, which the
	// control plane reports only once its deployment settles, is waited for
	// as a starting one, and never dialed on another port; one reported on
	// a port no TCP port can be is refused.
	for name, tc := range map[string]struct {
		settle func(b *cpstub.ChatBunker)
		want   string
	}{
		"no port":        {func(b *cpstub.ChatBunker) { b.SSHPort = 0 }, "BUNKER_STARTING"},
		"no config":      {func(b *cpstub.ChatBunker) { b.Config = "" }, "BUNKER_STARTING"},
		"port 70000":     {func(b *cpstub.ChatBunker) { b.SSHPort = 70000 }, "BUNKER_UNAVAILABLE"},
		"a negative one": {func(b *cpstub.ChatBunker) { b.SSHPort = -1 }, "BUNKER_UNAVAILABLE"},
	} {
		r = newRig(t, func(c *Config) { c.StartWait = 200 * time.Millisecond })
		r.remote.Ensure(context.Background(), r.caller, r.keys, testSealed)
		r.cp.ChatBunkers.Mu.Lock()
		tc.settle(r.cp.ChatBunkers.Bunkers[r.caller.AccountID()])
		r.cp.ChatBunkers.Mu.Unlock()
		if _, err := r.remote.Connect(context.Background(), r.caller, r.keys, testSealed); code(err) != tc.want || len(r.dialed) != 0 {
			t.Fatalf("%s: %v, dialed %v", name, err, r.dialed)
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
	for _, header := range []string{"Basic Zm9vOmJhcg==", "Bearer "} {
		req := httptest.NewRequest(http.MethodPost, controlplane.ChatBunkerPath+"/decommission", nil)
		req.Header.Set(controlplane.HeaderClerkUserID, r.caller.Account.UserID)
		req.Header.Set(controlplane.HeaderAuth, header)
		w := httptest.NewRecorder()
		r.cp.ServeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("header %q: expected 401, got %d", header, w.Code)
		}
	}

	sessionOnly := tokenless
	sessionOnly.Account.JWT = "clerk-alice"
	s, err := r.remote.Connect(context.Background(), sessionOnly, r.keys, testSealed)
	if err != nil {
		t.Fatalf("connect with a forwarded user session: %v", err)
	}
	s.Close()

	r.cp.ChatBunkers.Mu.Lock()
	r.cp.ChatBunkers.Subscribed = func(string, string) bool { return false }
	r.cp.ChatBunkers.Mu.Unlock()
	if _, err := r.remote.Connect(context.Background(), sessionOnly, r.keys, testSealed); code(err) != "BUNKER_UNAVAILABLE" {
		t.Fatalf("connect without an active subscription: %v", err)
	}
	if err := r.remote.Decommission(context.Background(), sessionOnly); err != nil {
		t.Fatalf("decommission without an active subscription: %v", err)
	}
	if exists, err := r.remote.Exists(context.Background(), tokenless); err != nil || exists {
		t.Fatalf("decommissioned Bunker still exists: %v, %v", exists, err)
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

func TestSSHProjectFileStagingAndPruning(t *testing.T) {
	ctx := context.Background()
	r := newRig(t, nil)
	s := r.connect(ctx)
	defer s.Close()
	if err := s.CreateChat(ctx, chat1); err != nil {
		t.Fatal(err)
	}
	projKey := strings.Repeat("a", 32)
	ver1 := strings.Repeat("1", 32)
	ver2 := strings.Repeat("2", 32)

	if listed, err := s.ProjectFiles(ctx, projKey); err != nil || len(listed) != 0 {
		t.Fatalf("initial ProjectFiles: %v, %v", listed, err)
	}
	if err := s.PutProjectFile(ctx, projKey, ver1, "budget.csv", strings.NewReader("a,1\n")); err != nil {
		t.Fatalf("PutProjectFile v1: %v", err)
	}
	if err := s.PutProjectFile(ctx, projKey, ver2, "budget.csv", strings.NewReader("a,2\n")); err != nil {
		t.Fatalf("PutProjectFile v2: %v", err)
	}
	listed, err := s.ProjectFiles(ctx, projKey)
	if err != nil || listed[ver1]["budget.csv"] != 4 || listed[ver2]["budget.csv"] != 4 {
		t.Fatalf("ProjectFiles after stage: %v, %v", listed, err)
	}
	if selected, err := s.ProjectFiles(ctx, projKey, ver2); err != nil || len(selected) != 1 || selected[ver2]["budget.csv"] != 4 {
		t.Fatalf("selected project version: %v, %v", selected, err)
	}
	pf, err := s.GetProjectFile(ctx, projKey, ver2, "budget.csv")
	if err != nil {
		t.Fatalf("GetProjectFile v2: %v", err)
	}
	gotProjBytes, err := io.ReadAll(pf)
	pf.Close()
	if err != nil || string(gotProjBytes) != "a,2\n" {
		t.Fatalf("GetProjectFile v2 bytes = %q, %v", string(gotProjBytes), err)
	}
	if _, err := s.GetProjectFile(ctx, projKey, ver2, "missing.csv"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("GetProjectFile missing = %v, want fs.ErrNotExist", err)
	}
	mount := ReadOnlyMount{CacheKey: projKey, VersionKey: ver2, SourceName: "budget.csv", MountName: "budget.csv"}
	if _, err := s.RunCommand(ctx, chat1, "true", mount); err != nil {
		t.Fatalf("RunCommand with mount: %v", err)
	}
	r.fake.mu.Lock()
	lastSandbox := slices.Clone(r.fake.sandboxes[len(r.fake.sandboxes)-1])
	r.fake.mu.Unlock()
	src, _ := ProjectInputPath(projKey, ver2, "budget.csv")
	dst, _ := SandboxProjectPath("budget.csv")
	if !slices.Contains(lastSandbox, src) || !slices.Contains(lastSandbox, dst) {
		t.Fatalf("sandbox args missed project mount: %v", lastSandbox)
	}
	if err := s.PruneProjectVersions(ctx, projKey, map[string]bool{ver2: true}); err != nil {
		t.Fatalf("PruneProjectVersions keep v2: %v", err)
	}
	listed, err = s.ProjectFiles(ctx, projKey)
	if err != nil || len(listed) != 1 || listed[ver2]["budget.csv"] != 4 {
		t.Fatalf("ProjectFiles after prune: %v, %v", listed, err)
	}
	if err := s.DeleteAllChats(ctx); err != nil {
		t.Fatalf("DeleteAllChats: %v", err)
	}
	if listed, err := s.ProjectFiles(ctx, projKey); err != nil || len(listed) != 0 {
		t.Fatalf("ProjectFiles after DeleteAllChats: %v, %v", listed, err)
	}
}

func TestResearchSourceStagingAndCleanup(t *testing.T) {
	r := newRig(t, nil)
	ctx := context.Background()
	s := r.connect(ctx)
	defer s.Close()

	if listed, err := s.ResearchSources(ctx, chat1); err != nil || len(listed) != 0 {
		t.Fatalf("empty ResearchSources = %v, %v", listed, err)
	}
	for _, bad := range []string{"", "../index.jsonl", "sub/page.md", "/etc/passwd"} {
		if err := s.PutResearchSource(ctx, chat1, bad, strings.NewReader("x")); err == nil {
			t.Fatalf("PutResearchSource accepted unsafe name %q", bad)
		}
	}
	if err := s.PutResearchSource(ctx, chat1, "0001-source.md", strings.NewReader("# Maine\n65 lights\n")); err != nil {
		t.Fatalf("PutResearchSource chat1: %v", err)
	}
	if err := s.PutResearchSource(ctx, chat2, "0001-other.md", strings.NewReader("# Other\n")); err != nil {
		t.Fatalf("PutResearchSource chat2: %v", err)
	}
	listed, err := s.ResearchSources(ctx, chat1)
	if err != nil || len(listed) != 1 || listed["0001-source.md"] != 18 {
		t.Fatalf("ResearchSources chat1 = %v, %v", listed, err)
	}
	rc, err := s.GetResearchSource(ctx, chat1, "0001-source.md")
	if err != nil {
		t.Fatalf("GetResearchSource: %v", err)
	}
	raw, readErr := io.ReadAll(rc)
	rc.Close()
	if readErr != nil || string(raw) != "# Maine\n65 lights\n" {
		t.Fatalf("GetResearchSource bytes = %q, %v", string(raw), readErr)
	}
	if err := s.DeleteChat(ctx, chat1); err != nil {
		t.Fatalf("DeleteChat chat1: %v", err)
	}
	if listed, err := s.ResearchSources(ctx, chat1); err != nil || len(listed) != 0 {
		t.Fatalf("ResearchSources chat1 after DeleteChat = %v, %v", listed, err)
	}
	if listed, err := s.ResearchSources(ctx, chat2); err != nil || len(listed) != 1 {
		t.Fatalf("DeleteChat chat1 touched chat2 sources: %v, %v", listed, err)
	}
	if err := s.DeleteAllChats(ctx); err != nil {
		t.Fatalf("DeleteAllChats: %v", err)
	}
	if listed, err := s.ResearchSources(ctx, chat2); err != nil || len(listed) != 0 {
		t.Fatalf("ResearchSources chat2 after DeleteAllChats = %v, %v", listed, err)
	}
}

func TestConcurrentSubtaskCancellationPreservesSiblingSubtasks(t *testing.T) {
	needs(t, "/usr/bin/timeout")
	r := newRig(t, nil)
	ctx := context.Background()
	s := r.connect(ctx)
	defer s.Close()
	if _, err := s.RunSubtaskCommand(ctx, chat1, "missing", "true"); err == nil {
		t.Fatal("RunSubtaskCommand ran in a chat with no directory")
	}
	if err := s.CreateChat(ctx, chat1); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(r.fake.root, "outside-subtask")
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunCommand(ctx, chat1, "mkdir -p subtasks && ln -s "+shellQuote(outside)+" subtasks/escaped"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunSubtaskCommand(ctx, chat1, "escaped", "true"); err == nil {
		t.Fatal("RunSubtaskCommand accepted a symlinked subtask directory escaping the chat")
	}

	tmp := t.TempDir()
	for len(r.fake.started) > 0 {
		<-r.fake.started
	}
	for len(r.fake.ended) > 0 {
		<-r.fake.ended
	}

	openFIFO := func(name string) (string, *os.File) {
		p := filepath.Join(tmp, name)
		if err := syscall.Mkfifo(p, 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(p, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return p, f
	}
	siblingReady, siblingReadyPipe := openFIFO("sibling-ready.fifo")
	cancelledReady, cancelledReadyPipe := openFIFO("cancelled-ready.fifo")
	siblingGate, siblingPipe := openFIFO("sibling.fifo")
	cancelledGate, _ := openFIFO("cancelled.fifo")

	subCtx, cancelSub := context.WithCancel(ctx)
	defer cancelSub()

	type outcome struct {
		res Result
		err error
	}
	siblingDone := make(chan outcome, 1)
	cancelledDone := make(chan error, 1)

	go func() {
		res, err := s.RunSubtaskCommand(ctx, chat1, "sibling", "printf '1' > "+shellQuote(siblingReady)+" && IFS= read -r line < "+shellQuote(siblingGate)+" && printf '%s' \"$line\"")
		siblingDone <- outcome{res, err}
	}()
	go func() {
		_, err := s.RunSubtaskCommand(subCtx, chat1, "cancelled", "printf '1' > "+shellQuote(cancelledReady)+" && IFS= read -r _ < "+shellQuote(cancelledGate))
		cancelledDone <- err
	}()

	var one [1]byte
	if _, err := io.ReadFull(siblingReadyPipe, one[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(cancelledReadyPipe, one[:]); err != nil {
		t.Fatal(err)
	}
	cancelSub()

	if err := <-cancelledDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled subtask err = %v, want context.Canceled", err)
	}
	<-r.fake.ended

	if _, err := siblingPipe.WriteString("sibling-ok\n"); err != nil {
		t.Fatal(err)
	}
	got := <-siblingDone
	if got.err != nil || string(got.res.Stdout) != "sibling-ok" {
		t.Fatalf("sibling subtask = %q, err = %v; want sibling-ok without connection loss", got.res.Stdout, got.err)
	}
}
