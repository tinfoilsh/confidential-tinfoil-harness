package inference

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"math"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
)

// The derivation of the cache_salt that partitions an engine's prompt cache
// between callers, ported from the model router (cachesalt/cachesalt.go and
// its use in cache_salt.go). An engine only reuses cached blocks between
// requests that carry the same salt, so giving each caller its own stops
// other callers from probing, by response timing, whether a prompt is cached.
//
// Every derived value is a domain-tagged, length-prefixed SHA-256:
//
//	Sum(tag, f1, ..., fn) = SHA-256(tag ‖ lp(f1) ‖ ... ‖ lp(fn))
//	lp(x)                 = uint32_be(len(x)) ‖ x
//
// The length prefixes make the encoding prefix-free, so ("org_1", "2345")
// and ("org_12345") hash differently even though they concatenate to the
// same bytes. The construction is pinned by testdata/cachesalt_vectors.json,
// which an independent implementation generated: changing any detail starts
// every caller's cache cold.

// saltDomainTag namespaces cache_salt derivation. Tags are hashed unframed,
// so every tag is a fixed constant and none is a prefix of another.
const saltDomainTag = "tinfoil/cache-salt/v1"

// cacheSaltPaths are the endpoints whose engine request schema accepts a
// cache_salt field. Pooling endpoints (embeddings) do not and would reject
// the unknown field.
var cacheSaltPaths = map[string]bool{
	"/v1/chat/completions": true,
	"/v1/completions":      true,
	"/v1/responses":        true,
	"/v1/decisions":        true,
}

// deriveSalt returns the cache_salt of a request: one namespace for all of
// identity's requests when userCacheSecret is empty, and one within it for
// each secret. identity is a stable name of the caller, never a value the
// caller chooses. Without one there is nothing to anchor a salt to, and the
// salt is empty.
//
// The salt is the unpadded URL-safe base64 of the 32-byte digest: 43
// characters.
func deriveSalt(identity, userCacheSecret string) string {
	if identity == "" {
		return ""
	}
	sum := saltSum(saltDomainTag, identity)
	if userCacheSecret != "" {
		sum = saltSum(saltDomainTag, identity, userCacheSecret)
	}
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// saltSum computes SHA-256(tag ‖ lp(field_1) ‖ ... ‖ lp(field_n)). The tag is
// hashed unframed.
func saltSum(tag string, fields ...string) [sha256.Size]byte {
	h := sha256.New()
	h.Write([]byte(tag))
	var n [4]byte
	for _, f := range fields {
		if len(f) > math.MaxUint32 {
			// Silent truncation would break the prefix-free framing.
			panic("inference: cache salt field exceeds its framing limit")
		}
		binary.BigEndian.PutUint32(n[:], uint32(len(f)))
		h.Write(n[:])
		h.Write([]byte(f))
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

// cacheSaltIdentity anchors a caller's cache to an access token's claimed
// subject, which lasts across the token's renewals; any other credential is
// its own identity. This is not authentication: the enclave that serves the
// request verifies the credential.
func cacheSaltIdentity(credential string) string {
	if sub := jwtSubject(credential); sub != "" {
		return sub
	}
	return credential
}

// jwtSubject returns the sub claim of a compact JWS typed as an access
// token, or "" if s is not one or carries no string subject.
func jwtSubject(s string) string {
	parts := strings.Split(s, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return ""
	}
	if signature, err := base64.RawURLEncoding.DecodeString(parts[2]); err != nil || len(signature) == 0 {
		return ""
	}
	header, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return ""
	}
	var metadata struct {
		Type string `json:"typ"`
	}
	if json.Unmarshal(header, &metadata) != nil ||
		strings.TrimPrefix(strings.ToLower(metadata.Type), "application/") != auth.ChatTokenType {
		return ""
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return ""
	}
	var claims struct {
		Sub string `json:"sub"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return ""
	}
	return claims.Sub
}
