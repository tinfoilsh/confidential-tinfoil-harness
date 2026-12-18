package bunker

// These are tinfoil-cli's tests of its attestation check, from
// internal/selfupdate/attestation_test.go at commit 3f81ebd, with its
// fixture: the real attestation bundle GitHub serves for the published
// tinfoil-cli v0.19.9 linux/amd64 archive, snappy-compressed as the
// attestations API returns it, and that archive's digest. The certificate
// identity is built as VerifyProvenance builds it for a release tag.

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/golang/snappy"
)

const fixtureSubjectDigest = "6c9bbaf8e7dc4cf1502cfa222cf8badf53386157dd8b433ac2855c4650babb77"

//go:embed testdata/attestation/bundle.snappy
var fixtureBundleSnappy []byte

//go:embed testdata/attestation/archive.sha256
var fixtureArchiveSHA256 string

func fixtureDigest(t *testing.T) [sha256.Size]byte {
	t.Helper()
	// Pin the checksum file to the digest the captured bundle attests, so
	// the fixture pair cannot be swapped for a different release unnoticed.
	if strings.TrimSpace(fixtureArchiveSHA256) != fixtureSubjectDigest {
		t.Fatalf("the fixture's digest is %s", fixtureArchiveSHA256)
	}
	raw, _ := hex.DecodeString(fixtureSubjectDigest)
	return [sha256.Size]byte(raw)
}

// fixtureSAN is the identity of tinfoil-cli's release workflow at tag.
func fixtureSAN(tag string) string {
	return workflowSAN("tinfoilsh/tinfoil-cli", "release.yml", releaseTagRef+regexp.QuoteMeta(tag))
}

// serveBundle serves bundle at every path.
func serveBundle(t *testing.T, bundle []byte) *httptest.Server {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(bundle)
	}))
	t.Cleanup(server.Close)
	return server
}

func TestVerifyOneAttestationVerifiesRealBundle(t *testing.T) {
	server := serveBundle(t, fixtureBundleSnappy)
	ok, err := verifyOneAttestation(context.Background(), server.Client(), server.URL, fixtureDigest(t), fixtureSAN("v0.19.9"))
	if err != nil || !ok {
		t.Fatalf("the real bundle: %v, %v", ok, err)
	}
}

func TestVerifyOneAttestationRejects(t *testing.T) {
	decoded, err := snappy.Decode(nil, fixtureBundleSnappy)
	if err != nil {
		t.Fatal(err)
	}
	decoded[len(decoded)-8] ^= 0x01
	tampered := snappy.Encode(nil, decoded)
	// A highly compressible 16 MiB payload decodes far past the 4 MiB
	// limit while staying small on the wire.
	bomb := snappy.Encode(nil, bytes.Repeat([]byte{0x20}, 16<<20))
	for name, tc := range map[string]struct {
		bundle  []byte
		digest  [sha256.Size]byte
		san     string
		http    bool
		message string
	}{
		"another tag":         {fixtureBundleSnappy, fixtureDigest(t), fixtureSAN("v0.19.10"), false, "does not verify"},
		"another workflow":    {fixtureBundleSnappy, fixtureDigest(t), workflowSAN("tinfoilsh/tinfoil-cli", "tinfoil-release.yml", releaseTagRef+"v0\\.19\\.9"), false, "does not verify"},
		"a tampered bundle":   {tampered, fixtureDigest(t), fixtureSAN("v0.19.9"), false, ""},
		"another digest":      {fixtureBundleSnappy, sha256.Sum256([]byte("not the released archive")), fixtureSAN("v0.19.9"), false, "does not verify"},
		"an oversized bundle": {bomb, fixtureDigest(t), fixtureSAN("v0.19.9"), false, "decompressed size limit"},
		"a bundle not on TLS": {fixtureBundleSnappy, fixtureDigest(t), fixtureSAN("v0.19.9"), true, "not HTTPS"},
	} {
		t.Run(name, func(t *testing.T) {
			server := serveBundle(t, tc.bundle)
			url := server.URL
			if tc.http {
				url = strings.Replace(url, "https://", "http://", 1)
			}
			ok, err := verifyOneAttestation(context.Background(), server.Client(), url, tc.digest, tc.san)
			if ok || err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("got %v, %v, want %q", ok, err, tc.message)
			}
		})
	}
}

// verifyAttestation walks GitHub's listing for the digest to its bundles,
// and an empty listing is no provenance.
func TestVerifyAttestationWalksTheListing(t *testing.T) {
	digest := fixtureDigest(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("User-Agent") != fetchUserAgent {
			t.Errorf("sent %v", r.Header)
		}
		var listing attestationEnvelope
		switch r.URL.Path {
		case "/bundle":
			w.Write(fixtureBundleSnappy)
			return
		case "/sha256:" + fixtureSubjectDigest:
			listing.Attestations = append(listing.Attestations, struct {
				BundleURL string `json:"bundle_url"`
			}{"https://" + r.Host + "/bundle"})
		}
		json.NewEncoder(w).Encode(listing)
	}))
	defer server.Close()
	if err := verifyAttestation(context.Background(), server.Client(), digest, server.URL, fixtureSAN("v0.19.9")); err != nil {
		t.Fatalf("the listed bundle: %v", err)
	}
	other := sha256.Sum256([]byte("an unattested archive"))
	if err := verifyAttestation(context.Background(), server.Client(), other, server.URL, fixtureSAN("v0.19.9")); err == nil || !strings.Contains(err.Error(), "no attestations") {
		t.Fatalf("an unlisted digest: %v", err)
	}
}
