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
	"time"

	"github.com/tinfoilsh/bunker-verifier"
)

const (
	// fetchTimeout bounds each fetch, within the connect's own deadline.
	fetchTimeout   = 30 * time.Second
	fetchUserAgent = "confidential-tinfoil-harness"
)

type ReleaseSource = bunkerverifier.ReleaseSource
type ProvenanceVerifier = bunkerverifier.ProvenanceVerifier

func NewGitHub() *bunkerverifier.GitHub {
	return bunkerverifier.NewGitHub(fetchUserAgent, fetchTimeout)
}
