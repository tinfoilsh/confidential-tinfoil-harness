//go:build bunker_live

package bunker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// Checks a real sandbox release against GitHub, as Connect does:
//
//	go test -tags bunker_live -run TestLiveRelease -v ./internal/bunker/
func TestLiveRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	gh := NewGitHub()
	c := newReleases(gh, gh)

	template, err := c.template(ctx, sandboxRepo, "v0.1.61")
	if err != nil {
		t.Fatalf("template with provenance: %v", err)
	}
	t.Logf("template verified, %d bytes", len(template))
	want, _ := os.ReadFile("testdata/release-v0.1.61/tinfoil-config.yml")
	if string(want) != string(template) {
		t.Errorf("the published template differs from the fixture")
	}

	config, err := os.ReadFile("testdata/release-v0.1.61/rendered.json")
	if err != nil {
		t.Fatal(err)
	}
	row := &controlplane.ChatBunker{Repo: sandboxRepo, Tag: "v0.1.61", Config: string(config)}
	if err := c.verifyRelease(ctx, row); err != nil {
		t.Fatalf("verifyRelease: %v", err)
	}
	t.Log("release verified, images included")
}
