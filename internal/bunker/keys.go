package bunker

import (
	"crypto/ed25519"
	"crypto/subtle"
	"log/slog"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"golang.org/x/crypto/ssh"
)

// Keys are a chat account's Bunker keys, which its client generates and
// sends beside the content key: Owner is the seed of the Ed25519 key the
// harness signs in to the Bunker with, and Workspace unlocks its volume.
// They are request-scoped, as the content key is: whoever decodes them
// zeroes them once the request or run that sent them ends.
type Keys struct{ Owner, Workspace [32]byte }

func (Keys) LogValue() slog.Value { return slog.StringValue("REDACTED") }

// Zero clears both keys. A nil Keys is left as it is.
func (k *Keys) Zero() {
	if k != nil {
		clear(k.Owner[:])
		clear(k.Workspace[:])
	}
}

// IsZero reports whether k holds no keys: nil, or zeroed.
func (k *Keys) IsZero() bool { return k == nil || *k == Keys{} }

// Equal compares two sets of keys in constant time. Nil equals only nil.
func (k *Keys) Equal(other *Keys) bool {
	if k == nil || other == nil {
		return k == other
	}
	return subtle.ConstantTimeCompare(k.Owner[:], other.Owner[:])&subtle.ConstantTimeCompare(k.Workspace[:], other.Workspace[:]) == 1
}

// OwnerPublicKey is the Bunker's owner key, which the control plane creates
// it with: the public half of the Ed25519 key Owner seeds, in OpenSSH
// authorized_keys form without a comment.
func (k *Keys) OwnerPublicKey() string {
	private := ed25519.NewKeyFromSeed(k.Owner[:])
	defer clear(private)
	public, err := ssh.NewPublicKey(private.Public())
	if err != nil {
		panic(err) // an Ed25519 public key always converts
	}
	return strings.TrimSuffix(string(ssh.MarshalAuthorizedKey(public)), "\n")
}

var errMalformedKeys = api.Err(400, "BAD_REQUEST", "bunkerKeys must hold owner and workspace, each the base64 encoding of 32 bytes")

// FromRequest decodes the Bunker keys a request sent, or nil when it sent
// none. The caller zeroes what it returns, and clears the request's copy
// (api.BunkerKeysRequest.ClearBunkerKeys).
func FromRequest(in *api.BunkerKeysRequest) (*Keys, error) {
	wire, err := in.Wire()
	if wire == nil {
		return nil, err
	}
	defer wire.Clear()
	k := new(Keys)
	if len(wire.Owner) != len(k.Owner) || len(wire.Workspace) != len(k.Workspace) {
		return nil, errMalformedKeys
	}
	copy(k.Owner[:], wire.Owner)
	copy(k.Workspace[:], wire.Workspace)
	return k, nil
}
