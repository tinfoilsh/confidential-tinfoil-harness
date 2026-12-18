package bunker

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tinfoilsh/tinfoil-go/verify"
	"github.com/tinfoilsh/tinfoil-go/verify/document"
	"github.com/tinfoilsh/tinfoil-go/verify/document/collateral"
	"golang.org/x/crypto/ssh"
)

// What the attestation of a Bunker is checked for.
//
// Established from the sources (tinfoil-go v0.17.0-rc.15, its verify
// package; confidential-agent-sandbox; the TypeScript reference client):
//
//   - verify.VerifyV3 appraises a nonce-bound document (32-byte nonce, sent
//     as 64 lowercase hex, the form the control plane's attestation route
//     takes) and, on success, returns VerifiedFacts whose CryptoMaterial
//     items are hash-bound into the hardware quote.
//   - Under verify.ConfigAuthorizer, the verifier hands the authorizer the
//     config bytes the document carries and, if it accepts them, binds
//     their SHA-256 to the quote (HOST_DATA or CONFIG_ID in
//     quote.ConfigReferenceValues), so the bytes the authorizer judged are
//     the configuration the hardware launched. The runtime (cvm-version),
//     platform and hardware checks still apply. A document without config
//     bytes (registry-endorsed v2 collateral that omits them), or with
//     v2 code collateral, is rejected, which fails closed.
//   - The authorizer path requires a JSON config (RuntimeFromConfig reads it
//     with encoding/json).
//   - The Bunker's launch config is the sandbox release's template, which
//     the control plane renders (services.ContainerTemplateService.Prepare
//     and renderTemplate) by binding SANDBOX_OWNER_PUBLIC_KEY,
//     SANDBOX_INSTANCE_ID and NO_MONITOR=1 into container env, setting the
//     workspace volume's size, adding inbound port 22, and normalizing it
//     to JSON (tinfoil-config's yamlconfig.Normalize). Only the owner key
//     and instance differ between two chat Bunkers of one release, which
//     ConfigPolicy relies on. It attests a host-ssh key (ecdsa-p256) that
//     entrypoint.sh installs as sshd's host key for both the pre-unlock and
//     the full sshd.
//
// Assumed, not checked against a real Bunker:
//
//   - That the CVM serves attested keys as crypto_material items with the
//     attested-keys id ("host-ssh") in KeySPKIV1Format (DER SPKI in hex).
//     The reference client reads a Perimeter's host-ssh key exactly so; no
//     source reads a sandbox's.
//   - That a chat Bunker's document carries its config bytes as v3
//     collateral. The reference client verifies sandboxes deployed from a
//     config file against embedded config bytes, which suggests their
//     documents carry unsigned config collateral.
//   - The JSON form the control plane renders env entries in: renderTemplate
//     writes bound values as objects of one member ({"NAME": "value"});
//     entries of the form "NAME=value" are read too.
//
// Whatever is wrong in these assumptions makes verification fail, never
// pass: every check below must find what it looks for.

// Expectation is what a Bunker's attested configuration must name: the
// chat account's owner key and the instance the control plane reported.
type Expectation struct {
	OwnerPublicKey string
	InstanceID     string
}

// Attested is what a verified attestation established about a Bunker.
type Attested struct {
	// HostKey is the SSH host key the Bunker attested, which the harness
	// pins when it signs in.
	HostKey ssh.PublicKey
	// Expires is when the verification stops vouching for the Bunker; zero
	// when it sets no bound.
	Expires time.Time
}

// Verifier verifies a Bunker's attestation document for nonce. It must call
// check with the configuration the hardware attests, and fail unless check
// accepts it; it never accepts a document it could not fully verify.
type Verifier interface {
	Verify(doc, nonce []byte, check func(config []byte) error) (*Attested, error)
}

// HostKeyID is the id of the attested SSH host key.
const HostKeyID = "host-ssh"

// TinfoilVerifier verifies Bunker attestations with tinfoil-go.
type TinfoilVerifier struct{}

var errUnverified = errors.New("bunker: the attestation did not establish the Bunker's configuration")

func (TinfoilVerifier) Verify(doc, nonce []byte, check func(config []byte) error) (*Attested, error) {
	if check == nil {
		return nil, errUnverified
	}
	checked := false
	v, err := verify.NewVerifier(verify.ConfigAuthorizer{Authorize: func(e collateral.ConfigEndorsement) error {
		if err := check(e.Config); err != nil {
			return err
		}
		checked = true
		return nil
	}}, verify.Policy{})
	if err != nil {
		return nil, fmt.Errorf("bunker: build the attestation verifier: %w", err)
	}
	report, err := v.VerifyV3(doc, nonce, verify.Pin{})
	if err != nil {
		return nil, fmt.Errorf("bunker: verify the attestation: %w", err)
	}
	facts := report.VerifiedFacts
	if facts == nil || !checked {
		return nil, errUnverified
	}
	if config, ok := facts.Config(); !ok || config.Source != verify.SourcePolicy {
		return nil, errUnverified
	}
	spki, ok := facts.CryptoMaterialData(HostKeyID, document.KeySPKIV1Format)
	if !ok {
		return nil, fmt.Errorf("bunker: the attestation names no %s key", HostKeyID)
	}
	key, err := HostKeyFromSPKI(spki)
	if err != nil {
		return nil, err
	}
	return &Attested{HostKey: key, Expires: facts.FreshnessExpiresAt()}, nil
}

// HostKeyFromSPKI reads an attested SSH host key: a DER SubjectPublicKeyInfo
// in lowercase hex, of an ECDSA P-256 or Ed25519 key.
func HostKeyFromSPKI(spki string) (ssh.PublicKey, error) {
	der, err := hex.DecodeString(spki)
	if err != nil || hex.EncodeToString(der) != spki {
		return nil, fmt.Errorf("bunker: the attested %s key is not lowercase hex", HostKeyID)
	}
	parsed, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil, fmt.Errorf("bunker: read the attested %s key: %w", HostKeyID, err)
	}
	switch k := parsed.(type) {
	case *ecdsa.PublicKey:
		if k.Curve != elliptic.P256() {
			return nil, fmt.Errorf("bunker: the attested %s key is not on P-256", HostKeyID)
		}
	case ed25519.PublicKey:
	default:
		return nil, fmt.Errorf("bunker: the attested %s key is a %T", HostKeyID, parsed)
	}
	return ssh.NewPublicKey(parsed)
}

// The env a chat Bunker's launch measures per instance: the owner key and
// instance the control plane binds into the release's template, and the
// direct-SSH switch every chat Bunker sets.
const (
	envOwnerKey  = "SANDBOX_OWNER_PUBLIC_KEY"
	envInstance  = "SANDBOX_INSTANCE_ID"
	envNoMonitor = "NO_MONITOR"
)

var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// instancePattern is an instance id as the control plane writes one: a
// UUID in lowercase hex.
var instancePattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ConfigPolicy is what the harness accepts a chat Bunker to launch: whole
// configurations, each named by its template digest (TemplateDigest). The
// control plane renders a chat Bunker's configuration from a sandbox
// release, binding only the owner key and the instance into it, so every
// Bunker of a release has the same template digest; the harness accepts a
// configuration only when its whole template is one of these, so no field
// the control plane could set (entrypoint, command, user, volumes, devices,
// networks, keys, cvm-version or anything else) can differ from what the
// harness's measured configuration names.
type ConfigPolicy struct {
	// TemplateDigests are the accepted template digests, as hex SHA-256.
	TemplateDigests []string
}

// ParseConfigPolicy reads the policy from a comma-separated list of template
// digests, refusing an empty one: a harness that accepts none cannot open
// any Bunker.
func ParseConfigPolicy(digests string) (ConfigPolicy, error) {
	var p ConfigPolicy
	for d := range strings.SplitSeq(digests, ",") {
		if d = strings.TrimPrefix(strings.TrimSpace(d), "sha256:"); d != "" {
			if !sha256Hex.MatchString(d) {
				return p, fmt.Errorf("config digest %q is not a lowercase hex SHA-256", d)
			}
			p.TemplateDigests = append(p.TemplateDigests, d)
		}
	}
	if len(p.TemplateDigests) == 0 {
		return p, errors.New("at least one config digest is required")
	}
	return p, nil
}

// errConfig refuses an attested configuration.
func errConfig(format string, args ...any) error {
	return fmt.Errorf("bunker: the attested configuration is not accepted: "+format, args...)
}

// Check accepts an attested configuration only if its template digest is
// one the policy names, and the values the template leaves to each
// instance are this Bunker's: the owner key and instance expect names, and
// no Perimeter. A refused configuration's digest is logged by the caller,
// as it is not secret, so an operator can see what a real Bunker presents.
func (p ConfigPolicy) Check(config []byte, expect Expectation) error {
	if expect.OwnerPublicKey == "" || expect.InstanceID == "" {
		return errConfig("nothing to compare it with")
	}
	digest, bound, err := TemplateDigest(config)
	if err != nil {
		return err
	}
	if !slices.Contains(p.TemplateDigests, digest) {
		return &templateRefused{digest: digest}
	}
	for name, want := range map[string]string{envOwnerKey: expect.OwnerPublicKey, envInstance: expect.InstanceID, envNoMonitor: "1"} {
		if bound[name] != want {
			return errConfig("%s is not this Bunker's", name)
		}
	}
	return nil
}

// templateRefused is a configuration whose template the policy does not
// name.
type templateRefused struct{ digest string }

func (e *templateRefused) Error() string {
	return "bunker: the attested configuration is not accepted: template digest " + e.digest + " is not in BUNKER_CONFIG_DIGESTS"
}

// TemplateDigest is the digest of an attested chat Bunker configuration's
// template, and the values it bound per instance. The template is the
// configuration with the values of its single container's owner-key and
// instance env entries blanked, encoded canonically (RFC 8785), so two
// Bunkers launched from one release share it. The configuration must be
// in the one form a JSON configuration has (checkJSONForm), one JSON
// object without duplicate members, run one container whose env names
// each of the owner key, the instance, a UUID, and NO_MONITOR exactly
// once, and hold no env entry without a value.
func TemplateDigest(config []byte) (string, map[string]string, error) {
	if err := checkJSONForm(config); err != nil {
		return "", nil, errConfig("%v", err)
	}
	// json/v2 refuses duplicate members and invalid UTF-8, either of which
	// could read one way here and another in the Bunker.
	var root map[string]any
	if err := json.Unmarshal(config, &root); err != nil {
		return "", nil, errConfig("%v", err)
	}
	containers, _ := root["containers"].([]any)
	if len(containers) != 1 {
		return "", nil, errConfig("it runs %d containers", len(containers))
	}
	container, _ := containers[0].(map[string]any)
	if container == nil {
		return "", nil, errConfig("its container is not an object")
	}
	entries, _ := container["env"].([]any)
	bound, seen := map[string]string{}, map[string]int{}
	for i, entry := range entries {
		var name, value string
		switch e := entry.(type) {
		case string:
			var found bool
			if name, value, found = strings.Cut(e, "="); !found {
				return "", nil, errConfig("env entry %q has no value", e)
			}
		case map[string]any:
			if len(e) != 1 {
				return "", nil, errConfig("an env entry names %d variables", len(e))
			}
			for n, v := range e {
				s, isString := v.(string)
				if !isString {
					return "", nil, errConfig("env %s is not a string", n)
				}
				name, value = n, s
			}
		default:
			return "", nil, errConfig("an env entry is a %T", entry)
		}
		seen[name]++
		switch name {
		case envOwnerKey, envInstance:
			bound[name] = value
			if _, isString := entry.(string); isString {
				entries[i] = name + "="
			} else {
				entries[i] = map[string]any{name: ""}
			}
		case envNoMonitor:
			bound[name] = value
		}
	}
	for _, name := range []string{envOwnerKey, envInstance, envNoMonitor} {
		if seen[name] != 1 {
			return "", nil, errConfig("it names %s %d times", name, seen[name])
		}
	}
	if !instancePattern.MatchString(bound[envInstance]) {
		return "", nil, errConfig("%s is not a UUID", envInstance)
	}
	encoded, err := json.Marshal(root, json.Deterministic(true))
	if err != nil {
		return "", nil, errConfig("%v", err)
	}
	canonical := jsontext.Value(encoded)
	if err := canonical.Canonicalize(); err != nil {
		return "", nil, errConfig("%v", err)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), bound, nil
}

// maxJSONInteger is the largest integer every JSON implementation reads
// exactly, 2^53-1.
const maxJSONInteger = 1<<53 - 1

var jsonInteger = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)

// checkJSONForm requires the one byte form a JSON configuration has, as
// tinfoil-config's CheckJSONForm does: RFC 8785 canonical JSON whose
// numbers are integers every implementation reads exactly, without null.
// Each configuration then has a single digest, and the template digest
// does not rely on the Bunker's parser refusing a spelling this one reads
// otherwise.
func checkJSONForm(data []byte) error {
	decoder := jsontext.NewDecoder(bytes.NewReader(data))
	for {
		switch decoder.PeekKind() {
		case 'n':
			return errors.New("it holds null")
		case '0':
			number, err := decoder.ReadValue()
			if err != nil {
				return err
			}
			integer, err := strconv.ParseInt(string(number), 10, 64)
			if !jsonInteger.Match(number) || err != nil || integer > maxJSONInteger || integer < -maxJSONInteger {
				return fmt.Errorf("number %s is not an integer between -(2^53-1) and 2^53-1", number)
			}
			continue
		}
		if _, err := decoder.ReadToken(); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
	}
	canonical := jsontext.Value(bytes.Clone(data))
	if err := canonical.Canonicalize(); err != nil {
		return err
	}
	if !bytes.Equal(canonical, data) {
		return errors.New("it is not in canonical form (RFC 8785)")
	}
	return nil
}
