//go:build localdev

package bunker

import (
	"context"

	"github.com/tinfoilsh/tinfoil-go/verify"
	"golang.org/x/crypto/ssh"
)

// localBunker vouches for cmd/localstack's container, which runs outside an enclave and has no volume to unlock.
// Its attestation is its bare SSH host key.
type localBunker struct{ WorkspaceUnlock }

func init() { defaultVerifier, defaultUnlocker = localBunker{}, localBunker{} }

func (localBunker) Verify(doc, _ []byte, _ verify.Pin) (*Attested, error) {
	key, _, _, _, err := ssh.ParseAuthorizedKey(doc)
	return &Attested{HostKey: key}, err
}

func (localBunker) Locked(context.Context, *ssh.Client) (bool, error) { return false, nil }
