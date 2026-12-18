package bunker

// This file mirrors tinfoil-cli at commit 3f81ebd, internal/selfupdate:
// ReleaseAsset, VerifyProvenance, verifyAttestation, verifyOneAttestation,
// fetchUpdateData and updateHTTPClient, with the same constants and the
// same embedded Sigstore trusted root (trusted_root_sigstore.json). It is
// to move to the Tinfoil Go SDK; until then, change it only as the CLI
// changes.
//
// Adapted for the harness: the fetch and the provenance check sit behind
// ReleaseSource and ProvenanceVerifier, so tests serve fixtures; every
// fetch is bounded by fetchTimeout within the caller's context, not the
// CLI's two minutes, as it runs inside a Bunker connect; the requests carry
// the harness's own User-Agent and no credentials. LatestReleaseTag and the
// self-update paths are left out: a chat Bunker is checked against its own
// release, never the latest one.

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/golang/snappy"
	protobundle "github.com/sigstore/protobuf-specs/gen/pb-go/bundle/v1"
	"github.com/sigstore/sigstore-go/pkg/bundle"
	"github.com/sigstore/sigstore-go/pkg/fulcio/certificate"
	"github.com/sigstore/sigstore-go/pkg/root"
	sigverify "github.com/sigstore/sigstore-go/pkg/verify"
)

const (
	attestationsLimit = 4 << 20
	attestationOIDC   = "https://token.actions.githubusercontent.com"
)

const (
	attestationsURLFormat = "https://github-proxy.tinfoil.sh/repos/%s/attestations"
	releaseAssetURLFormat = "https://github.com/%s/releases/download/%s/%s"
	workflowSANFormat     = `^https://github\.com/%s/\.github/workflows/%s@%s$`
)

const (
	// fetchTimeout bounds each fetch, within the connect's own deadline.
	fetchTimeout      = 30 * time.Second
	fetchMaxRedirects = 10
	fetchUserAgent    = "confidential-tinfoil-harness"
	releaseTagRef     = "refs/tags/"
)

//go:embed trusted_root_sigstore.json
var sigstoreTrustedRoot []byte

// ReleaseSource fetches a GitHub release's asset, unverified.
type ReleaseSource interface {
	FetchReleaseAsset(ctx context.Context, repo, tag, name string, limit int64) ([]byte, error)
}

// ProvenanceVerifier requires a Sigstore attestation of digest from repo's
// workflow, run at a ref matching the pattern ref.
type ProvenanceVerifier interface {
	VerifyProvenance(ctx context.Context, repo, workflow, ref string, digest [sha256.Size]byte) error
}

// GitHub fetches release assets from GitHub and verifies their provenance
// from GitHub's attestations, as tinfoil-cli does.
type GitHub struct {
	client *http.Client
}

var (
	_ ReleaseSource      = (*GitHub)(nil)
	_ ProvenanceVerifier = (*GitHub)(nil)
)

// NewGitHub is a GitHub over HTTPS with the CLI's redirect rules.
func NewGitHub() *GitHub { return &GitHub{client: fetchHTTPClient(fetchTimeout)} }

// fetchHTTPClient is updateHTTPClient.
func fetchHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if req.URL.Scheme != "https" || req.URL.User != nil {
			return errors.New("update redirects must use HTTPS without credentials")
		}
		if len(via) >= fetchMaxRedirects {
			return errors.New("too many update redirects")
		}
		return nil
	}}
}

func (g *GitHub) FetchReleaseAsset(ctx context.Context, repo, tag, name string, limit int64) ([]byte, error) {
	return fetchData(ctx, g.client, fmt.Sprintf(releaseAssetURLFormat, repo, url.PathEscape(tag), name), limit)
}

// VerifyProvenance is the CLI's.
func (g *GitHub) VerifyProvenance(ctx context.Context, repo, workflow, ref string, digest [sha256.Size]byte) error {
	return verifyAttestation(ctx, g.client, digest, fmt.Sprintf(attestationsURLFormat, repo), workflowSAN(repo, workflow, ref))
}

// workflowSAN is the signing certificate identity of repo's workflow run
// at a ref matching the pattern ref.
func workflowSAN(repo, workflow, ref string) string {
	return fmt.Sprintf(workflowSANFormat, regexp.QuoteMeta(repo), regexp.QuoteMeta(workflow), ref)
}

// releaseAsset is the CLI's ReleaseAsset: it downloads a GitHub release
// asset and requires its provenance from that tag's run of workflow.
func releaseAsset(ctx context.Context, source ReleaseSource, provenance ProvenanceVerifier, repo, tag, name, workflow string, limit int64) ([]byte, error) {
	data, err := source.FetchReleaseAsset(ctx, repo, tag, name, limit)
	if err != nil {
		return nil, fmt.Errorf("fetching %s: %w", name, err)
	}
	if err := provenance.VerifyProvenance(ctx, repo, workflow, releaseTagRef+regexp.QuoteMeta(tag), sha256.Sum256(data)); err != nil {
		return nil, err
	}
	return data, nil
}

// attestationEnvelope is the GitHub API response for the attestations of one
// digest: a list of bundles, each served snappy-compressed from a short-lived
// URL in Azure blob storage.
type attestationEnvelope struct {
	Attestations []struct {
		BundleURL string `json:"bundle_url"`
	} `json:"attestations"`
}

func verifyAttestation(ctx context.Context, client *http.Client, digest [sha256.Size]byte, endpointBase, expectedSAN string) error {
	endpoint := endpointBase + "/sha256:" + hex.EncodeToString(digest[:])
	data, err := fetchData(ctx, client, endpoint, attestationsLimit)
	if err != nil {
		return fmt.Errorf("fetching attestations: %w", err)
	}
	var envelope attestationEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return fmt.Errorf("decoding attestation list: %w", err)
	}
	if len(envelope.Attestations) == 0 {
		return errors.New("release has no attestations")
	}

	var lastErr error
	for _, att := range envelope.Attestations {
		ok, err := verifyOneAttestation(ctx, client, att.BundleURL, digest, expectedSAN)
		if err != nil {
			lastErr = err
			continue
		}
		if ok {
			return nil
		}
	}
	if lastErr != nil {
		return fmt.Errorf("verifying attestations: %w", lastErr)
	}
	return errors.New("no valid attestation matches")
}

// verifyOneAttestation fetches one bundle and verifies it end to end. It
// returns (true, nil) when the bundle authenticates the digest and (false,
// err) when it does not.
func verifyOneAttestation(ctx context.Context, client *http.Client, bundleURL string, digest [sha256.Size]byte, expectedSAN string) (bool, error) {
	if !strings.HasPrefix(bundleURL, "https://") {
		return false, errors.New("attestation bundle URL is not HTTPS")
	}
	compressed, err := fetchData(ctx, client, bundleURL, attestationsLimit)
	if err != nil {
		return false, fmt.Errorf("fetching attestation bundle: %w", err)
	}
	// The fetch limit bounds compressed bytes; snappy output can be far
	// larger, so bound the decoded length before allocating.
	decodedLen, err := snappy.DecodedLen(compressed)
	if err != nil {
		return false, fmt.Errorf("attestation bundle is not valid snappy data: %w", err)
	}
	if decodedLen > attestationsLimit {
		return false, errors.New("attestation bundle exceeds decompressed size limit")
	}
	bundleJSON, err := snappy.Decode(nil, compressed)
	if err != nil {
		return false, fmt.Errorf("attestation bundle is not valid snappy data: %w", err)
	}

	var b bundle.Bundle
	b.Bundle = new(protobundle.Bundle)
	if err := b.UnmarshalJSON(bundleJSON); err != nil {
		return false, fmt.Errorf("parsing attestation bundle: %w", err)
	}
	// Only the v0.3 single-certificate layout is accepted, matching the
	// SDKs: the legacy x509CertificateChain layout can carry extra CA
	// certificates under the signing certificate.
	if b.GetVerificationMaterial().GetX509CertificateChain() != nil {
		return false, errors.New("legacy bundle format not supported")
	}
	env := b.GetDsseEnvelope()
	if env == nil || len(env.GetSignatures()) != 1 {
		return false, errors.New("attestation bundle must carry exactly one DSSE signature")
	}

	trustRoot, err := root.NewTrustedRootFromJSON(sigstoreTrustedRoot)
	if err != nil {
		return false, fmt.Errorf("loading embedded trust root: %w", err)
	}
	verifier, err := sigverify.NewSignedEntityVerifier(
		trustRoot,
		sigverify.WithSignedCertificateTimestamps(1),
		sigverify.WithTransparencyLog(1),
		sigverify.WithObserverTimestamps(1),
	)
	if err != nil {
		return false, fmt.Errorf("creating verifier: %w", err)
	}

	sanMatcher, err := sigverify.NewSANMatcher("", expectedSAN)
	if err != nil {
		return false, fmt.Errorf("creating SAN matcher: %w", err)
	}
	issuerMatcher, err := sigverify.NewIssuerMatcher(attestationOIDC, "")
	if err != nil {
		return false, fmt.Errorf("creating issuer matcher: %w", err)
	}
	// runner_environment comes from the OIDC token, so a workflow retargeted
	// to self-hosted (operator-controlled) infrastructure cannot claim
	// github-hosted.
	certID, err := sigverify.NewCertificateIdentity(
		sanMatcher,
		issuerMatcher,
		certificate.Extensions{RunnerEnvironment: "github-hosted"},
	)
	if err != nil {
		return false, fmt.Errorf("creating certificate identity: %w", err)
	}

	result, err := verifier.Verify(
		&b,
		sigverify.NewPolicy(
			sigverify.WithArtifactDigest("sha256", digest[:]),
			sigverify.WithCertificateIdentity(certID),
		),
	)
	if err != nil {
		return false, fmt.Errorf("attestation does not verify: %w", err)
	}
	// WithArtifactDigest matches the digest against any subject in the
	// statement: a release workflow attests all it builds in one
	// statement, so the digest must appear among the subjects.
	if result == nil || result.Statement == nil || len(result.Statement.Subject) == 0 {
		return false, errors.New("verified attestation carries no in-toto subject")
	}
	return true, nil
}

// fetchData is fetchUpdateData, bounded by fetchTimeout as well as ctx.
func fetchData(ctx context.Context, client *http.Client, endpoint string, limit int64) (data []byte, err error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", fetchUserAgent)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("closing response: %w", closeErr))
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected HTTP status %d", resp.StatusCode)
	}
	if resp.ContentLength > limit {
		return nil, fmt.Errorf("download exceeds %d bytes", limit)
	}
	data, err = io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("download exceeds %d bytes", limit)
	}
	return data, nil
}
