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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	tinfoilconfig "github.com/tinfoilsh/tinfoil-config"
	"github.com/tinfoilsh/tinfoil-config/yamlconfig"
	configendorsement "github.com/tinfoilsh/tinfoil-go/endorsement/config"
	"github.com/tinfoilsh/tinfoil-go/verify"
	"go.yaml.in/yaml/v3"
)

// sandboxRepo is the repository every chat Bunker is a release of
// (owner.DefaultSandboxRepo in the CLI).
const sandboxRepo = "tinfoilsh/confidential-agent-sandbox"

const (
	releaseTemplateName     = "tinfoil-config.yml"
	releaseTemplateWorkflow = "tinfoil-release-publish.yml"
	releaseImageWorkflow    = "tinfoil-release.yml"
	releaseImageRef         = "refs/heads/main"
	releaseImageRegistry    = "ghcr.io/"
	releaseDirectSettings   = `{"cvm-network": {"inbound-ports": [22]}}`
	releaseCertProxyTLS     = `{"shim": {"tls-mode": "cert-proxy"}}`
	templateEnvPath         = "containers.env."
	templateVolumeSizePath  = "volumes.size"
)

// Sizes a bunker chooses; its host bounds them.
var customResources = []string{"cpus", "memory", "gpus"}

var customGPUContainer = map[string]any{"runtime": "nvidia", "gpus": "all"}

// cvmimage releases each CVM version as a CPU build and a GPU build with this suffix.
const cvmGPUBuild = "+gpu"

// workload is a chat Bunker's deployment as resolveWorkload checked it: the
// pin its attestation must match, its measured environment, and the
// SHA-256 of its config.
type workload struct {
	pin    verify.Pin
	env    map[string]string
	digest string
}

// releaseCacheEntries bounds each of the caches.
const releaseCacheEntries = 64

// releases verifies Bunkers' releases, keeping in memory the templates it
// verified, by repo@tag, and the images whose provenance it verified, by
// image. A failure is not kept, so the next connect fetches again.
type releases struct {
	source     ReleaseSource
	provenance ProvenanceVerifier

	mu        sync.Mutex
	templates map[string][]byte
	images    map[string]struct{}
}

func newReleases(source ReleaseSource, provenance ProvenanceVerifier) *releases {
	return &releases{source: source, provenance: provenance, templates: map[string][]byte{}, images: map[string]struct{}{}}
}

// remember keeps v under key, making room by dropping an entry when m is
// full.
func remember[V any](m map[string]V, key string, v V) {
	if _, ok := m[key]; !ok && len(m) >= releaseCacheEntries {
		for k := range m {
			delete(m, k)
			break
		}
	}
	m[key] = v
}

// template is the release's template, with its provenance verified.
func (c *releases) template(ctx context.Context, repo, tag string) ([]byte, error) {
	key := repo + "@" + tag
	c.mu.Lock()
	template, ok := c.templates[key]
	c.mu.Unlock()
	if ok {
		return template, nil
	}
	template, err := releaseAsset(ctx, c.source, c.provenance, repo, tag, releaseTemplateName, releaseTemplateWorkflow, configendorsement.MaxConfigSize)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	remember(c.templates, key, template)
	c.mu.Unlock()
	return template, nil
}

// image verifies that repo's release workflow built the image on main.
func (c *releases) image(ctx context.Context, repo string, digest [sha256.Size]byte) error {
	key := releaseImageRegistry + repo + "@sha256:" + hex.EncodeToString(digest[:])
	c.mu.Lock()
	_, ok := c.images[key]
	c.mu.Unlock()
	if ok {
		return nil
	}
	if err := c.provenance.VerifyProvenance(ctx, repo, releaseImageWorkflow, releaseImageRef, digest); err != nil {
		return err
	}
	c.mu.Lock()
	remember(c.images, key, struct{}{})
	c.mu.Unlock()
	return nil
}

// resolveWorkload is the CLI's for a chat Bunker: the control plane
// supplies the config; tinfoil-go verifies its endorsement and measured
// digest before a connection can carry owner credentials.
func (c *releases) resolveWorkload(ctx context.Context, row *controlplane.ChatBunker) (*workload, error) {
	if row.Repo != sandboxRepo || row.Config == "" {
		return nil, errors.New("unexpected workload configuration")
	}
	env, err := measuredEnvironment(row.Config)
	if err != nil {
		return nil, err
	}
	digest := storageHash([]byte(row.Config))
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
	identity, revision, err := configendorsement.ParseName(configName)
	if err != nil {
		return verify.Pin{}, fmt.Errorf("invalid registry config reference %q", configName)
	}
	pin := verify.Pin{Project: strings.TrimPrefix(identity, "/") + "@" + revision + "@sha256:" + digest}
	if _, _, _, err := verify.ParseReference(pin.Project); err != nil {
		return verify.Pin{}, fmt.Errorf("invalid registry config reference: %w", err)
	}
	return pin, nil
}

// verifyRelease checks that row runs its release's config and images.
func (c *releases) verifyRelease(ctx context.Context, row *controlplane.ChatBunker) error {
	repo, tag := row.Repo, row.Tag
	template, err := c.template(ctx, repo, tag)
	if err != nil {
		return err
	}
	var release struct{ Containers []struct{ Image string } }
	if err := errors.Join(renderedRelease(template, row.Config), yaml.Unmarshal([]byte(row.Config), &release)); err != nil {
		return err
	}
	// A tag can be cut from any commit, so the image must also be built from main.
	for _, container := range release.Containers {
		hexDigest, _ := strings.CutPrefix(container.Image, releaseImageRegistry+repo+"@sha256:")
		digest, err := hex.DecodeString(hexDigest)
		if err != nil || len(digest) != sha256.Size {
			return fmt.Errorf("unexpected image %s", container.Image)
		}
		if err := c.image(ctx, repo, [sha256.Size]byte(digest)); err != nil {
			return fmt.Errorf("image %s: %w", container.Image, err)
		}
	}
	return nil
}

// renderedRelease reports an error unless config is the release template
// with only its parameters bound.
func renderedRelease(template []byte, config string) error {
	env, err := measuredEnvironment(config)
	if err == nil && isJSONConfig([]byte(config)) {
		return renderedJSONRelease(template, config, env)
	}
	var want, got yaml.Node
	if err := errors.Join(err, yaml.Unmarshal(template, &want), yaml.Unmarshal([]byte(config), &got)); err != nil {
		return err
	}
	if err := bunkerTemplate(&want, &got, env); err != nil {
		return err
	}
	if !rendered(&want, &got, "") {
		return errors.New("its config differs from the release template")
	}
	return nil
}

// renderedJSONRelease is renderedRelease for a config that is JSON. The
// release template is YAML, so its translation is what the config must match.
func renderedJSONRelease(template []byte, config string, env map[string]string) error {
	translated, err := yamlconfig.ToJSON(template, tinfoilconfig.Options{})
	if err != nil {
		return fmt.Errorf("translating the release template: %w", err)
	}
	var want, got map[string]any
	if err := errors.Join(json.Unmarshal(translated, &want), readJSONConfig(config, &got)); err != nil {
		return err
	}
	if err := bunkerJSONTemplate(want, got, env); err != nil {
		return err
	}
	if !renderedJSON(want, got, "") {
		return errors.New("its config differs from the release template")
	}
	return nil
}

// bunkerTemplate sets in want how a bunker's YAML config may differ from its
// release template.
func bunkerTemplate(want, got *yaml.Node, env map[string]string) error {
	var direct, certProxy yaml.Node
	if err := errors.Join(yaml.Unmarshal([]byte(releaseDirectSettings), &direct), yaml.Unmarshal([]byte(releaseCertProxyTLS), &certProxy)); err != nil {
		return err
	}
	if env["NO_MONITOR"] == "1" && len(want.Content) == 1 {
		overlay(want.Content[0], direct.Content[0])
		// Bunkers created before the owner relay still carry cert-proxy.
		if !rendered(want, got, "") {
			overlay(want.Content[0], certProxy.Content[0])
		}
	}
	return nil
}

// bunkerJSONTemplate is bunkerTemplate for a JSON config, where a bunker also
// picks its own choices.
func bunkerJSONTemplate(want, got map[string]any, env map[string]string) error {
	var direct, certProxy map[string]any
	if err := errors.Join(json.Unmarshal([]byte(releaseDirectSettings), &direct), json.Unmarshal([]byte(releaseCertProxyTLS), &certProxy)); err != nil {
		return err
	}
	takeOwnChoices(want, got)
	if env["NO_MONITOR"] == "1" {
		overlayJSON(want, direct)
		// Bunkers created before the owner relay still carry cert-proxy.
		if !renderedJSON(want, got, "") {
			overlayJSON(want, certProxy)
		}
	}
	return nil
}

// takeOwnChoices sets in want what a bunker picks for itself in got: its sizes
// and the CPU or GPU build of want's CVM version. Attestation checks the CVM
// build. The CLI's custom branch, which also takes the image and extra
// volumes of a Bunker deployed from its own config, is left out.
func takeOwnChoices(want, got map[string]any) {
	build, _ := got["cvm-version"].(string)
	release, _ := want["cvm-version"].(string)
	built, _, _ := strings.Cut(build, "@")
	pinned, _, _ := strings.Cut(release, "@")
	if pinned != "" && strings.TrimSuffix(built, cvmGPUBuild) == pinned {
		want["cvm-version"] = build
	}
	for _, name := range customResources {
		if size, ok := got[name].(float64); ok && size >= 1 {
			want[name] = size
		}
	}
	wanted, _ := want["containers"].([]any)
	running, _ := got["containers"].([]any)
	if len(wanted) == 1 && len(running) == 1 {
		container, _ := wanted[0].(map[string]any)
		if want["gpus"] != nil {
			overlayJSON(container, customGPUContainer)
		}
	}
}

// readJSONConfig decodes a JSON config, which must be in its one byte form so
// that no other reader takes its bytes differently.
func readJSONConfig(raw string, out any) error {
	if err := tinfoilconfig.CheckJSONForm([]byte(raw)); err != nil {
		return fmt.Errorf("reading config: %w", err)
	}
	return json.Unmarshal([]byte(raw), out)
}

// rendered reports whether got is the template want with only its parameters bound.
func rendered(want, got *yaml.Node, path string) bool {
	if want.Kind != got.Kind || want.Tag != got.Tag || len(want.Content) != len(got.Content) {
		return false
	}
	parameter := want.Value == "" && strings.HasPrefix(path, templateEnvPath) || path == templateVolumeSizePath
	if want.Value != got.Value && !parameter {
		return false
	}
	for i, child := range want.Content {
		at := path
		if want.Kind == yaml.MappingNode && i%2 == 1 {
			at = strings.TrimPrefix(path+"."+want.Content[i-1].Value, ".")
		}
		if !rendered(child, got.Content[i], at) {
			return false
		}
	}
	return true
}

// renderedJSON is rendered for the values of two JSON configs. Members are
// matched by name, and a parameter is bound to a string.
func renderedJSON(want, got any, path string) bool {
	switch want := want.(type) {
	case map[string]any:
		got, ok := got.(map[string]any)
		if !ok || len(want) != len(got) {
			return false
		}
		for name, value := range want {
			member, ok := got[name]
			if !ok || !renderedJSON(value, member, strings.TrimPrefix(path+"."+name, ".")) {
				return false
			}
		}
		return true
	case []any:
		got, ok := got.([]any)
		if !ok || len(want) != len(got) {
			return false
		}
		for i, item := range want {
			if !renderedJSON(item, got[i], path) {
				return false
			}
		}
		return true
	case string:
		got, ok := got.(string)
		parameter := want == "" && strings.HasPrefix(path, templateEnvPath) || path == templateVolumeSizePath
		return ok && (want == got || parameter)
	}
	return want == got
}

func overlay(node, patch *yaml.Node) {
	if node.Kind != yaml.MappingNode || patch.Kind != yaml.MappingNode {
		*node = *patch
		return
	}
	for i := 0; i < len(patch.Content); i += 2 {
		j := 0
		for j < len(node.Content) && node.Content[j].Value != patch.Content[i].Value {
			j += 2
		}
		if j < len(node.Content) {
			overlay(node.Content[j+1], patch.Content[i+1])
		} else {
			node.Content = append(node.Content, patch.Content[i:i+2]...)
		}
	}
}

// overlayJSON is overlay for the values of JSON configs.
func overlayJSON(node, patch map[string]any) {
	for name, value := range patch {
		existing, mapping := node[name].(map[string]any)
		members, merge := value.(map[string]any)
		if mapping && merge {
			overlayJSON(existing, members)
		} else {
			node[name] = value
		}
	}
}

func measuredEnvironment(raw string) (map[string]string, error) {
	if isJSONConfig([]byte(raw)) {
		return measuredJSONEnvironment(raw)
	}
	var config struct{ Containers []struct{ Env []yaml.Node } }
	if err := yaml.Unmarshal([]byte(raw), &config); err != nil {
		return nil, err
	}
	values := map[string]string{}
	for _, container := range config.Containers {
		for _, entry := range container.Env {
			if entry.Kind == yaml.ScalarNode {
				continue
			}
			if entry.Kind != yaml.MappingNode || len(entry.Content) != 2 || entry.Content[1].Tag != "!!str" {
				return nil, errors.New("workload requires explicit measured environment mappings")
			}
			name, value := entry.Content[0].Value, entry.Content[1].Value
			if _, seen := values[name]; seen {
				return nil, fmt.Errorf("workload environment %s is ambiguous", name)
			}
			values[name] = value
		}
	}
	return values, nil
}

// measuredJSONEnvironment is measuredEnvironment for a JSON config, whose
// literal values are the text a container receives.
func measuredJSONEnvironment(raw string) (map[string]string, error) {
	var config struct {
		Containers []struct {
			Env []jsontext.Value `json:"env"`
		} `json:"containers"`
	}
	if err := readJSONConfig(raw, &config); err != nil {
		return nil, err
	}
	values := map[string]string{}
	for _, container := range config.Containers {
		for _, entry := range container.Env {
			if entry.Kind() == jsontext.KindString {
				continue
			}
			var mapping map[string]string
			if json.Unmarshal(entry, &mapping) != nil || len(mapping) != 1 {
				return nil, errors.New("workload requires explicit measured environment mappings")
			}
			for name, value := range mapping {
				if _, seen := values[name]; seen {
					return nil, fmt.Errorf("workload environment %s is ambiguous", name)
				}
				values[name] = value
			}
		}
	}
	return values, nil
}

func isJSONConfig(data []byte) bool {
	var pin struct {
		Version *string `json:"cvm-version"`
	}
	return json.Unmarshal(data, &pin) == nil && pin.Version != nil && tinfoilconfig.RequiresJSON(*pin.Version)
}

func storageHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
