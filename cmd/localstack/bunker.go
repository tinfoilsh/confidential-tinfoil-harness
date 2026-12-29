package main

import (
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/tinfoilsh/bunker-verifier"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
)

const (
	bunkerRelease   = "v0.1.61"
	bunkerContainer = "localstack-bunker"
	bunkerSSHPort   = 30022
	// The release's config as the control plane renders it, for the owner and instance below.
	bunkerConfig         = "internal/bunker/testdata/release-" + bunkerRelease + "/rendered.json"
	bunkerConfigOwner    = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOwner1"
	bunkerConfigInstance = "11111111-1111-4111-8111-111111111111"
	bunkerConfigName     = "/acme-org/chat-bunker/"
	// A Bunker's bubblewrap comes from its toolchain volume, which is too large to run locally.
	bunkerImage = "FROM ghcr.io/tinfoilsh/confidential-agent-sandbox:%s\nRUN apt-get update && apt-get install -y --no-install-recommends bubblewrap\n"
)

// runBunkers has the control plane run each Bunker it creates as a container, with its files in dir.
func runBunkers(bunkers *cpstub.ChatBunkers, dir string) error {
	config, err := os.ReadFile(bunkerConfig)
	if err != nil {
		return err
	}
	bunkers.Domain, bunkers.SSHPort, bunkers.StartAs = "127.0.0.1", bunkerSSHPort, "starting"
	bunkers.Deploy = func(b *cpstub.ChatBunker) {
		b.Config = strings.NewReplacer(bunkerConfigOwner, b.OwnerPublicKey, bunkerConfigInstance, b.InstanceID).Replace(string(config))
		b.ConfigName = bunkerConfigName + bunkerverifier.ConfigDigest([]byte(b.Config))
		b.Repo, b.Tag = bunkerverifier.SandboxRepo(), bunkerRelease
		go func() {
			err := startBunker(b.OwnerPublicKey, dir)
			bunkers.Mu.Lock()
			defer bunkers.Mu.Unlock()
			if err != nil {
				slog.Error("start the Bunker", "error", err)
				maps.DeleteFunc(bunkers.Bunkers, func(_ string, other *cpstub.ChatBunker) bool { return other == b })
				return
			}
			b.Status = "running"
		}()
	}
	bunkers.Attest = func(cpstub.ChatBunker, string) (int, []byte) {
		hostKey, err := exec.Command("podman", "exec", bunkerContainer, "ssh-keygen", "-y", "-f", "/run/workspace/host_key").Output()
		if err != nil {
			return http.StatusServiceUnavailable, nil
		}
		return http.StatusOK, hostKey
	}
	return nil
}

func startBunker(owner, dir string) error {
	ownerKey := filepath.Join(dir, "owner.pub")
	if err := os.WriteFile(ownerKey, []byte(owner+"\n"), 0o600); err != nil {
		return err
	}
	build := exec.Command("podman", "build", "--tag", bunkerContainer, "-")
	build.Stdin = strings.NewReader(fmt.Sprintf(bunkerImage, strings.TrimPrefix(bunkerRelease, "v")))
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		return fmt.Errorf("build the Bunker's image: %w", err)
	}
	// Bubblewrap and systemd need the privileges, which rootless podman keeps within the developer's own.
	run := exec.Command("podman", "run", "--detach", "--rm", "--replace", "--name", bunkerContainer, "--privileged", "--systemd=always",
		"--env", "NO_MONITOR=1", "--tmpfs", "/run:rw,nosuid,nodev,mode=755", "--volume", "/mnt/disk",
		"--volume", ownerKey+":/run/perimeter/id.pub:ro", "--publish", fmt.Sprintf("127.0.0.1:%d:22", bunkerSSHPort),
		"localhost/"+bunkerContainer, "--local")
	run.Stderr = os.Stderr
	return run.Run()
}
