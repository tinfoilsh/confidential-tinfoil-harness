package bunker

import (
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/tinfoilsh/tinfoil-go/verify"
	"github.com/tinfoilsh/tinfoil-go/verify/document"
	"golang.org/x/crypto/ssh"
)

// How a chat Bunker is trusted, as tinfoil-cli trusts a bunker it reaches
// directly (internal/owner/sandbox.go's attestDirect and SandboxBinding, at
// commit 3f81ebd), before anything is sent to it:
//
//   - resolveWorkload (release.go) checks the config the control plane
//     reports the Bunker runs: it is the sandbox repository's release
//     template with only its parameters bound, its images were built by
//     the release workflow on main, and the release's template by the
//     release's tag (provenance.go). Its SHA-256 and registry name pin the
//     attestation.
//   - TinfoilVerifier verifies the attestation the control plane relays,
//     for a fresh nonce, against that pin, as the CLI's RelayEvidence does
//     for a pinned workload: under the public config registry, so the
//     hardware launched exactly that config.
//   - Connect checks the config's measured environment: the owner key is
//     this account's, the instance is the one the control plane reported,
//     and NO_MONITOR is "1", so the Bunker takes SSH directly. The SSH
//     host key is the one the attestation endorses (EndorsedHostKey).

// Attested is what a verified attestation established about a Bunker.
type Attested struct {
	// HostKey is the SSH host key the Bunker attested, which the harness
	// pins when it signs in.
	HostKey ssh.PublicKey
	// Expires is when the verification stops vouching for the Bunker; zero
	// when it sets no bound.
	Expires time.Time
}

// Verifier verifies a Bunker's relayed attestation document for nonce
// against pin, the workload the harness expects. It never accepts a
// document it could not fully verify.
type Verifier interface {
	Verify(doc, nonce []byte, pin verify.Pin) (*Attested, error)
}

// HostKeyID is the id of the attested SSH host key (the CLI's
// attestedHostKeyID).
const HostKeyID = "host-ssh"

// TinfoilVerifier verifies Bunker attestations with tinfoil-go.
type TinfoilVerifier struct{}

var errUnverified = errors.New("bunker: the attestation established nothing")

// Verify is the CLI's RelayEvidence for a pinned workload: the verifier
// connection.Verification{Pin: pin}.Options builds, with no embedded
// config, no additional registries and no register pins.
func (TinfoilVerifier) Verify(doc, nonce []byte, pin verify.Pin) (*Attested, error) {
	if pin == (verify.Pin{}) {
		return nil, errors.New("bunker: v3 verification requires an expected workload")
	}
	v, err := verify.NewVerifier(nil, verify.Policy{})
	if err != nil {
		return nil, fmt.Errorf("bunker: build the attestation verifier: %w", err)
	}
	report, err := v.VerifyV3(doc, nonce, pin)
	if err != nil {
		return nil, fmt.Errorf("bunker: verify the attestation: %w", err)
	}
	facts := report.VerifiedFacts
	if facts == nil {
		return nil, errUnverified
	}
	key, err := EndorsedHostKey(facts)
	if err != nil {
		return nil, err
	}
	return &Attested{HostKey: key, Expires: facts.FreshnessExpiresAt()}, nil
}

// Evidence is what a verified attestation endorses (the CLI's
// connection.Evidence, without the freshness the caller reads itself).
type Evidence interface {
	CryptoMaterialData(id, format string) (string, bool)
}

// EndorsedHostKey is the CLI's: the host-ssh key the attestation endorses,
// a DER SubjectPublicKeyInfo in hex.
func EndorsedHostKey(verified Evidence) (ssh.PublicKey, error) {
	data, ok := verified.CryptoMaterialData(HostKeyID, document.KeySPKIV1Format)
	if !ok {
		return nil, fmt.Errorf("bunker: the attestation endorses no attested %q key", HostKeyID)
	}
	der, err := hex.DecodeString(data)
	if err != nil {
		return nil, fmt.Errorf("bunker: attested %q key is not hex: %w", HostKeyID, err)
	}
	public, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil, fmt.Errorf("bunker: attested %q key is not SPKI: %w", HostKeyID, err)
	}
	return ssh.NewPublicKey(public)
}

// The env a chat Bunker's launch measures per instance: the owner key and
// instance the control plane binds into the release's template, and the
// direct-SSH switch every chat Bunker sets.
const (
	envOwnerKey  = "SANDBOX_OWNER_PUBLIC_KEY"
	envInstance  = "SANDBOX_INSTANCE_ID"
	envNoMonitor = "NO_MONITOR"
)

// instancePattern is an instance id as the control plane writes one: a
// UUID in lowercase hex (the CLI's validLowerUUID).
var instancePattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
