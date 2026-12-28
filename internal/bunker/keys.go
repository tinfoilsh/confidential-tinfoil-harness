package bunker

import (
	"crypto/ed25519"
	"crypto/subtle"
	"log/slog"
	"strings"

	"golang.org/x/crypto/ssh"
)

// Keys contains the owner signing seed and workspace key. Only the store
// generates or opens them, and it clears both after connecting.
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
