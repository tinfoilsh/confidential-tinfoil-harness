package bunker

// The cases below are tinfoil-cli's, from internal/cli/workload_test.go at
// commit 3f81ebd, for the path release.go keeps: a row of the sandbox
// repository that is not custom. The CLI's case for another repository and
// its custom-release test are left out with the code they test; its
// custom test's sizes, GPU build and GPU container become a release's own
// choices here, without its own image.

import (
	"slices"
	"strings"
	"testing"

	"github.com/tinfoilsh/bunker-verifier"
	tinfoilconfig "github.com/tinfoilsh/tinfoil-config"
	"github.com/tinfoilsh/tinfoil-config/yamlconfig"
)

const (
	cvmGPUBuild            = "+gpu"
	registryConfigDigest   = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	earlierConfigVersion   = "0.15.5-rc.0"
	releaseOwnerParameter  = `SANDBOX_OWNER_PUBLIC_KEY: ""`
	releaseDirectParameter = `NO_MONITOR: ""`
	releaseVolumeSize      = "size: 30GiB"
	releaseTLSMode         = "tls-mode: self-signed"
	releaseDirectNetwork   = "cvm-network:\n  inbound-ports: [22]\n"
)

var jsonConfigVersion = strings.TrimPrefix(tinfoilconfig.JSONConfigMinVersion, "v")

// releaseTemplate is a bunker release template that pins version.
func releaseTemplate(version string) string {
	return `# Bunker release template.
cvm-version: ` + version + `@sha256:` + registryConfigDigest + `
cpus: 4
memory: 8192
networks:
  dev:
    egress: open
volumes:
  - name: workspace
    ` + releaseVolumeSize + `
containers:
  - name: workspace
    image: "ghcr.io/` + sandboxRepo + `@sha256:` + registryConfigDigest + `"
    cpus: 1.5
    networks: [dev]
    persistent_volumes: [workspace:/mnt/disk]
    env:
      - ` + releaseOwnerParameter + `
      - ` + releaseDirectParameter + `
      - HOME
shim:
  ` + releaseTLSMode + `
  upstream-port: 8080
  drain_timeout: 5m
`
}

// releaseChange rewrites one line of a release template.
type releaseChange struct{ old, new string }

func changedRelease(t *testing.T, template string, changes ...releaseChange) string {
	t.Helper()
	for _, change := range changes {
		if !strings.Contains(template, change.old) {
			t.Fatalf("the template has no %q", change.old)
		}
		template = strings.Replace(template, change.old, change.new, 1)
	}
	return template
}

var (
	releaseOwnerBound  = releaseChange{releaseOwnerParameter, `SANDBOX_OWNER_PUBLIC_KEY: "owner-key"`}
	releaseSizeBound   = releaseChange{releaseVolumeSize, `size: "64GB"`}
	releaseDirectBound = releaseChange{releaseDirectParameter, `NO_MONITOR: "1"`}
	releaseCertProxy   = releaseChange{releaseTLSMode, "tls-mode: cert-proxy"}
)

// releaseCases are configs that the control plane could store for a release
// template, and whether each is that template with only its parameters bound.
var releaseCases = []struct {
	name    string
	changes []releaseChange
	direct  bool
	message string
}{
	{name: "unbound template"},
	{name: "bound parameters", changes: []releaseChange{releaseOwnerBound, releaseSizeBound}},
	{name: "direct access", changes: []releaseChange{releaseOwnerBound, releaseDirectBound}, direct: true},
	{name: "direct access with the earlier TLS mode", changes: []releaseChange{releaseDirectBound, releaseCertProxy}, direct: true},
	{name: "direct access without its port", changes: []releaseChange{releaseDirectBound}, message: "differs"},
	{name: "direct port without direct access", changes: []releaseChange{releaseOwnerBound}, direct: true, message: "differs"},
	{name: "earlier TLS mode without direct access", changes: []releaseChange{releaseCertProxy}, message: "differs"},
	{name: "another image", changes: []releaseChange{{registryConfigDigest + `"`, strings.Repeat("f", len(registryConfigDigest)) + `"`}}, message: "differs"},
	{name: "open egress to closed", changes: []releaseChange{{"egress: open", "egress: closed"}}, message: "differs"},
	{name: "added environment entry", changes: []releaseChange{{"      - HOME\n", "      - HOME\n      - EXTRA: \"1\"\n"}}, message: "differs"},
	{name: "bound runtime variable", changes: []releaseChange{{"      - HOME\n", "      - HOME: \"/root\"\n"}}, message: "differs"},
	{name: "added container", changes: []releaseChange{{"shim:\n", "  - name: extra\n    image: \"ghcr.io/acme/extra@sha256:" + registryConfigDigest + "\"\nshim:\n"}}, message: "differs"},
	{name: "removed volume size", changes: []releaseChange{{"    " + releaseVolumeSize + "\n", ""}}, message: "differs"},
	{name: "repeated parameter", changes: []releaseChange{{"      - HOME\n", "      - HOME\n      - NO_MONITOR: \"1\"\n"}}, message: "ambiguous"},
}

// storedJSONConfig is what the control plane keeps for a rendered config that
// pins a cvm-version whose config is JSON.
func storedJSONConfig(t *testing.T, rendered string) string {
	t.Helper()
	stored, err := yamlconfig.Normalize([]byte(rendered), tinfoilconfig.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tinfoilconfig.CheckJSONForm(stored); err != nil {
		t.Fatal(err)
	}
	return string(stored)
}

// expect fails t unless err is nil when message is empty, and otherwise
// an error that says message.
func expect(t *testing.T, err error, message string) {
	t.Helper()
	if message == "" && err != nil || message != "" && (err == nil || !strings.Contains(err.Error(), message)) {
		t.Fatalf("got %v, want %q", err, message)
	}
}

func TestReleaseTemplateBindsOnlyParameters(t *testing.T) {
	for _, form := range []struct {
		name    string
		version string
		stored  func(*testing.T, string) string
	}{
		{"YAML", earlierConfigVersion, func(_ *testing.T, rendered string) string { return rendered }},
		{"JSON", jsonConfigVersion, storedJSONConfig},
	} {
		template := releaseTemplate(form.version)
		for _, test := range releaseCases {
			t.Run(form.name+"/"+test.name, func(t *testing.T) {
				config := changedRelease(t, template, test.changes...)
				if test.direct {
					config += releaseDirectNetwork
				}
				expect(t, renderedRelease([]byte(template), form.stored(t, config)), test.message)
			})
		}
	}
}

// A Bunker chooses its sizes and the CPU or GPU build of its release's
// CVM version, with the GPU container settings; nothing else.
func TestReleaseChoosesSizesAndCVMBuild(t *testing.T) {
	const cpu = "0.15.8@sha256:d1855b33bd0c386abe61693a579f19ecdbada2f052bfa9ebc0cd116b5005f9f4"
	const gpu = "0.15.8+gpu@sha256:5f328fdbb69cb1430e15bcc0f4ca11ecffd9afd85301fe27691a147b81511883"
	template := strings.Replace(releaseTemplate(jsonConfigVersion), jsonConfigVersion+"@sha256:"+registryConfigDigest, cpu, 1)
	own := []releaseChange{
		{"cpus: 4", "cpus: 16\ngpus: 1"},
		{"memory: 8192", "memory: 131072"},
		{cpu, gpu},
		{"    cpus: 1.5\n", "    cpus: 1.5\n    runtime: nvidia\n    gpus: all\n"},
	}
	for _, test := range []struct {
		name    string
		changes []releaseChange
		message string
	}{
		{"own sizes and GPU build", nil, ""},
		{"another CVM build", []releaseChange{{cvmGPUBuild + "@", "+debug@"}}, "differs"},
		{"another CVM version", []releaseChange{{gpu, "9.9.9" + cvmGPUBuild + "@sha256:" + registryConfigDigest}}, "differs"},
		{"another image", []releaseChange{{"ghcr.io/" + sandboxRepo + "@", "ghcr.io/acme/box@"}}, "differs"},
		{"another change", []releaseChange{{"egress: open", "egress: closed"}}, "differs"},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := storedJSONConfig(t, changedRelease(t, template, slices.Concat(own, test.changes)...))
			expect(t, renderedRelease([]byte(template), config), test.message)
		})
	}
}

func TestYAMLReleaseParametersAreStrings(t *testing.T) {
	template := releaseTemplate(earlierConfigVersion)
	for name, change := range map[string]releaseChange{
		"number":  {releaseOwnerParameter, "SANDBOX_OWNER_PUBLIC_KEY: 123"},
		"null":    {releaseOwnerParameter, "SANDBOX_OWNER_PUBLIC_KEY:"},
		"boolean": {releaseDirectParameter, "NO_MONITOR: true"},
	} {
		t.Run(name, func(t *testing.T) {
			config := changedRelease(t, template, change)
			expect(t, renderedRelease([]byte(template), config), "explicit measured environment")
		})
	}
}

func TestJSONReleaseConfigIsComparedByValue(t *testing.T) {
	// A literal the template writes as a YAML number is text in the JSON config.
	template := changedRelease(t, releaseTemplate(jsonConfigVersion), releaseChange{"      - HOME\n", "      - HOME\n      - PORT: 8080\n"})
	stored := storedJSONConfig(t, changedRelease(t, template, releaseOwnerBound, releaseSizeBound))
	if !strings.Contains(stored, `{"PORT":"8080"}`) || !strings.Contains(stored, `"cpus":"1.5"`) {
		t.Fatalf("stored %s", stored)
	}
	expect(t, renderedRelease([]byte(template), stored), "")
	env, err := measuredEnvironment(stored)
	if err != nil || len(env) != 3 || env["SANDBOX_OWNER_PUBLIC_KEY"] != "owner-key" || env["NO_MONITOR"] != "" || env["PORT"] != "8080" {
		t.Fatalf("measured %v, %v", env, err)
	}

	for _, test := range []struct {
		name    string
		change  releaseChange
		message string
	}{
		{"changed literal", releaseChange{`{"PORT":"8080"}`, `{"PORT":"8081"}`}, "differs"},
		{"changed decimal", releaseChange{`"cpus":"1.5"`, `"cpus":"2.5"`}, "differs"},
		{"changed duration", releaseChange{`"drain_timeout":"5m"`, `"drain_timeout":"6m"`}, "differs"},
		{"changed integer", releaseChange{`"upstream-port":8080`, `"upstream-port":8081`}, "differs"},
		{"integer as text", releaseChange{`"memory":8192`, `"memory":"8192"`}, "differs"},
		{"added member", releaseChange{`"memory":8192`, `"gpus":1,"memory":8192`}, "differs"},
		{"removed member", releaseChange{`"drain_timeout":"5m",`, ``}, "differs"},
		{"runtime variable for a literal", releaseChange{`{"PORT":"8080"}`, `"PORT"`}, "differs"},
		{"parameter bound to a number", releaseChange{`"SANDBOX_OWNER_PUBLIC_KEY":"owner-key"`, `"SANDBOX_OWNER_PUBLIC_KEY":123`}, "explicit measured environment"},
		{"volume size bound to a number", releaseChange{`"size":"64GB"`, `"size":64`}, "differs"},
		{"environment entry with two names", releaseChange{`{"PORT":"8080"}`, `{"A":"1","PORT":"8080"}`}, "explicit measured environment"},
		{"members out of order", releaseChange{`"name":"workspace","size":"64GB"`, `"size":"64GB","name":"workspace"`}, "canonical form"},
		{"indented", releaseChange{`{"containers":`, "{\n  \"containers\":"}, "canonical form"},
		{"null member", releaseChange{`"memory":8192`, `"memory":null`}, "null"},
		{"repeated member", releaseChange{`"memory":8192`, `"memory":8192,"memory":8192`}, `"memory"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := changedRelease(t, stored, test.change)
			expect(t, renderedRelease([]byte(template), config), test.message)
		})
	}

	t.Run("template that has no JSON config", func(t *testing.T) {
		ambiguous := changedRelease(t, template, releaseChange{"PORT: 8080", "PORT: 0x50"})
		expect(t, renderedRelease([]byte(ambiguous), stored), "translating the release template")
	})
	t.Run("template for an earlier version", func(t *testing.T) {
		earlier := changedRelease(t, template, releaseChange{jsonConfigVersion, earlierConfigVersion})
		expect(t, renderedRelease([]byte(earlier), stored), "translating the release template")
	})
}

func renderedRelease(template []byte, config string) error {
	return bunkerverifier.CheckTemplate(template, bunkerverifier.Deployment{Repo: sandboxRepo, Config: config}, false)
}

func measuredEnvironment(config string) (map[string]string, error) {
	return bunkerverifier.MeasuredEnvironment(config)
}

func storageHash(data []byte) string {
	return bunkerverifier.ConfigDigest(data)
}
