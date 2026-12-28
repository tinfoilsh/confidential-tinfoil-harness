package bunker

// This file mirrors tinfoil-cli at commit 3f81ebd: internal/cli/workload.go
// (resolveWorkload, verifyRelease, renderedRelease, renderedJSONRelease,
// bunkerTemplate, bunkerJSONTemplate, takeOwnChoices, readJSONConfig,
// rendered, renderedJSON, overlay, overlayJSON, measuredEnvironment and
// measuredJSONEnvironment, with the same constants), the registry config
// branch of parseConnectionDescriptor (internal/cli/container_connection.go),
// isJSONConfig (internal/cli/local_config.go) and storageHash
// (internal/cli/storage_profile.go). It is to move to the Tinfoil Go SDK;
// until then, change it only as the CLI changes.
//
// A chat Bunker is never custom: the harness, not the control plane, names
// its repository, and the control plane deploys it from that repository's
// release template. So only the CLI's path for a row whose repo is the
// sandbox repository and custom is false is kept: the bunker allowances
// (the direct-SSH settings of NO_MONITOR, the cert-proxy fallback, and the
// sizes, CVM build and GPU container overlay a Bunker chooses). The custom
// and own-config branches, the latest-release lookup, the owner's approval
// of an image Tinfoil did not build, --dangerous, the connection trust
// prompt and the CLI's other repositories are left out. The control plane
// reports no debug flag for a chat Bunker, which is never a debug
// deployment, so the CLI's refusal of one has nothing to read. Results are
// cached in memory (releases), successes only.

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tinfoilsh/bunker-verifier"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/tinfoil-go/verify"
)

// sandboxRepo is the repository every chat Bunker is a release of
// (owner.DefaultSandboxRepo in the CLI).
var sandboxRepo = bunkerverifier.SandboxRepo()

// workload is a chat Bunker's deployment as resolveWorkload checked it: the
// pin its attestation must match, its measured environment, and the
// SHA-256 of its config.
type workload struct {
	pin    verify.Pin
	env    map[string]string
	digest string
}

// releases verifies Bunkers' releases, keeping in memory the templates it
// verified, by repo@tag, and the images whose provenance it verified, by
// image. A failure is not kept, so the next connect fetches again.
type releases struct {
	*bunkerverifier.Releases
}

func newReleases(source ReleaseSource, provenance ProvenanceVerifier) *releases {
	return &releases{bunkerverifier.NewReleases(source, provenance)}
}

// resolveWorkload is the CLI's for a chat Bunker: the control plane
// supplies the config; tinfoil-go verifies its endorsement and measured
// digest before a connection can carry owner credentials.
func (c *releases) resolveWorkload(ctx context.Context, row *controlplane.ChatBunker) (*workload, error) {
	if row.Repo != sandboxRepo || row.Config == "" {
		return nil, errors.New("unexpected workload configuration")
	}
	env, err := bunkerverifier.MeasuredEnvironment(row.Config)
	if err != nil {
		return nil, err
	}
	digest := bunkerverifier.ConfigDigest([]byte(row.Config))
	if !strings.HasSuffix(row.ConfigName, "/"+digest) {
		return nil, errors.New("workload config reference does not match its digest")
	}
	pin, err := registryPin(row.ConfigName, digest)
	if err != nil {
		return nil, err
	}
	if err := c.verifyRelease(ctx, row); err != nil {
		return nil, fmt.Errorf("verifying the Bunker as release %s of %s: %w", row.Tag, sandboxRepo, err)
	}
	return &workload{pin: pin, env: env, digest: digest}, nil
}

// registryPin is parseConnectionDescriptor's registry config reference:
// the config registry project that endorses the config named configName,
// with digest.
func registryPin(configName, digest string) (verify.Pin, error) {
	return bunkerverifier.RegistryPin(configName, digest)
}

// verifyRelease checks that row runs its release's config and images.
func (c *releases) verifyRelease(ctx context.Context, row *controlplane.ChatBunker) error {
	return c.Verify(ctx, bunkerverifier.Deployment{Repo: row.Repo, Tag: row.Tag, Config: row.Config})
}
