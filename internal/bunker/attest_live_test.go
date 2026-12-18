//go:build bunker_live

package bunker

import (
	"encoding/hex"
	"os"
	"strings"
	"testing"

	"github.com/tinfoilsh/tinfoil-go/verify"
	"golang.org/x/crypto/ssh"
)

// A saved attestation of a real chat Bunker, verified as Connect does.
// LIVE_ATT is the document, LIVE_NONCE the hex nonce it was asked for and
// LIVE_CONFIG_NAME the config's registry name:
//
//	go test -tags bunker_live -run TestLiveAttestation -v ./internal/bunker/
func liveAttestation(t *testing.T) (doc, nonce []byte, name string) {
	t.Helper()
	doc, err := os.ReadFile(os.Getenv("LIVE_ATT"))
	if err != nil {
		t.Skip(err)
	}
	nonce, _ = hex.DecodeString(strings.TrimSpace(os.Getenv("LIVE_NONCE")))
	return doc, nonce, os.Getenv("LIVE_CONFIG_NAME")
}

func livePin(t *testing.T, name string) verify.Pin {
	t.Helper()
	pin, err := registryPin(name, name[strings.LastIndex(name, "/")+1:])
	if err != nil {
		t.Fatalf("registryPin: %v", err)
	}
	return pin
}

func TestLiveAttestation(t *testing.T) {
	doc, nonce, name := liveAttestation(t)
	registry, err := endorsingRegistry(doc, nonce)
	if err != nil {
		t.Fatalf("endorsingRegistry: %v", err)
	}
	t.Logf("endorsed by %s", registry)
	attested, err := TinfoilVerifier{}.Verify(doc, nonce, livePin(t, name))
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	t.Logf("host key %s expires %s", strings.TrimSpace(string(ssh.MarshalAuthorizedKey(attested.HostKey))), attested.Expires)
}

// The same document is refused for another config's pin: reading the
// registry from the document accepts no other config.
func TestLiveAttestationOfAnotherConfig(t *testing.T) {
	doc, nonce, name := liveAttestation(t)
	other := name[:strings.LastIndex(name, "/")+1] + strings.Repeat("0", 64)
	if _, err := (TinfoilVerifier{}).Verify(doc, nonce, livePin(t, other)); err == nil {
		t.Fatal("verified the document against another config's pin")
	} else {
		t.Log(err)
	}
}
