package seal

import (
	"crypto/sha256"
	"errors"
	"io"

	"golang.org/x/crypto/hkdf"
)

// Artifact-index key derivation.
//
// The control plane files each artifact a chat shows under an id, and
// knows its content by a digest, so it can tell which artifacts a chat's
// write added, changed or dropped without reading any. Both are MACs
// under a key derived from the user's CEK, so neither says anything of
// the artifact to the control plane:
//
//	K_artifact = HKDF-SHA-256(IKM=CEK, salt="", info="tinfoil-artifact-index-v1", L=32)

const (
	artifactIndexKeyInfo = "tinfoil-artifact-index-v1"

	artifactIndexKeySize = 32
)

var ErrArtifactKeyMaterial = errors.New("artifact-key: CEK must be exactly 32 bytes")

// DeriveArtifactIndexKey derives the artifact-index subkey from the
// user's CEK. Callers MUST zero the returned slice when done.
func DeriveArtifactIndexKey(cek []byte) ([]byte, error) {
	if len(cek) != KeySize {
		return nil, ErrArtifactKeyMaterial
	}
	out := make([]byte, artifactIndexKeySize)
	r := hkdf.New(sha256.New, cek, nil, []byte(artifactIndexKeyInfo))
	if _, err := io.ReadFull(r, out); err != nil {
		return nil, err
	}
	return out, nil
}
