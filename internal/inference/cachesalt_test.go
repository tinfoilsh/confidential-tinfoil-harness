package inference

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// The tests that pin the cache salt, ported from the model router
// (cachesalt/cachesalt_test.go, main_test.go).

// Known-answer values hardcoded in source so the construction stays pinned
// even if testdata/cachesalt_vectors.json is ever wrongly regenerated from
// this package. Recomputable without either implementation:
//
//	printf 'tinfoil/cache-salt/v1\x00\x00\x00\x09org_12345' | \
//	    openssl dgst -sha256 -binary | basenc --base64url | tr -d '='
const (
	// victimSalt = deriveSalt("org_12345", "").
	victimSalt = "_1Jm3ACF8algKU89HHA1hZ57regn5axC7TwCDAkVZNY"
	// attackerSalt = deriveSalt("org_1", "2345"): the same concatenated
	// bytes as the victim's inputs, which must never collide with victimSalt.
	attackerSalt = "pzER3wZKUaTw_ibSyQ5JOh0XepQ0MbQq0Nnp9Ff9VIo"
)

// saltVectors pins the exact construction. The file comes from an
// independent implementation of the same construction.
type saltVectors struct {
	Derive []struct {
		Note            string `json:"note"`
		TenantID        string `json:"tenant_id"`
		UserCacheSecret string `json:"user_cache_secret"`
		Salt            string `json:"salt"`
	} `json:"derive"`
	Sum []struct {
		Tag       string   `json:"tag"`
		Fields    []string `json:"fields"`
		SHA256Hex string   `json:"sha256_hex"`
	} `json:"sum"`
}

func loadSaltVectors(t *testing.T) saltVectors {
	t.Helper()
	raw, err := os.ReadFile("testdata/cachesalt_vectors.json")
	if err != nil {
		t.Fatalf("reading vectors: %v", err)
	}
	var v saltVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("parsing vectors: %v", err)
	}
	// Guard against a truncated or gutted file: require the full suite,
	// and specifically the adversarial boundary-shift pair.
	if len(v.Derive) < 14 || len(v.Sum) < 8 {
		t.Fatalf("vectors file truncated: %d derive / %d sum vectors", len(v.Derive), len(v.Sum))
	}
	salts := make(map[string]bool, len(v.Derive))
	for _, d := range v.Derive {
		salts[d.Salt] = true
	}
	if !salts[victimSalt] || !salts[attackerSalt] {
		t.Fatal("vectors file no longer contains the boundary-shift pair")
	}
	return v
}

func TestDeriveSaltVectors(t *testing.T) {
	seen := make(map[string]string)
	for _, tc := range loadSaltVectors(t).Derive {
		salt := deriveSalt(tc.TenantID, tc.UserCacheSecret)
		if salt != tc.Salt {
			t.Errorf("%s: deriveSalt(%q, %q) = %q, want %q", tc.Note, tc.TenantID, tc.UserCacheSecret, salt, tc.Salt)
		}
		// Every vector with a salt must occupy a distinct namespace: the
		// file includes the adversarial pairs so that this check bites.
		if prev, dup := seen[salt]; dup && salt != "" {
			t.Errorf("salt collision between vectors %q and %q", prev, tc.Note)
		}
		seen[salt] = tc.Note
	}
}

func TestSaltSumVectors(t *testing.T) {
	seen := make(map[string]string)
	for _, tc := range loadSaltVectors(t).Sum {
		sum := saltSum(tc.Tag, tc.Fields...)
		got := hex.EncodeToString(sum[:])
		if got != tc.SHA256Hex {
			t.Errorf("saltSum(%q, %q) = %s, want %s", tc.Tag, tc.Fields, got, tc.SHA256Hex)
		}
		if prev, dup := seen[got]; dup {
			t.Errorf("digest collision between sum vectors %q and %q", prev, tc.Fields)
		}
		seen[got] = strings.Join(tc.Fields, ",")

		// Cross-link the two vector sets: the raw digest for the tenant
		// salt's inputs must encode to the pinned known-answer salt.
		if tc.Tag == saltDomainTag && len(tc.Fields) == 1 && tc.Fields[0] == "org_12345" {
			if enc := base64.RawURLEncoding.EncodeToString(sum[:]); enc != victimSalt {
				t.Errorf("sum vector for org_12345 encodes to %q, want known-answer %q", enc, victimSalt)
			}
		}
	}
}

// accessToken builds a compact JWS typed as an access token with the given
// payload. Its signature is not read: the identity is a classification, and
// the enclave that serves the request verifies the token.
func accessToken(payload string) string {
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	return enc(`{"alg":"EdDSA","typ":"at+jwt"}`) + "." + enc(payload) + ".sig"
}

func TestCacheSaltIdentity(t *testing.T) {
	jwtWithSub := accessToken(`{"sub":"user_42","client_id":"tinfoil-chat"}`)
	jwtNoSub := accessToken(`{"client_id":"tinfoil-chat"}`)

	tests := []struct {
		name   string
		apiKey string
		want   string
	}{
		{"jwt sub extracted", jwtWithSub, "user_42"},
		{"jwt without sub falls back to bearer", jwtNoSub, jwtNoSub},
		{"opaque token key falls back", "tk_abc123", "tk_abc123"},
		{"chat key falls back", "chat_xyz789", "chat_xyz789"},
		{"non-jwt dotted string falls back", "a.b.c", "a.b.c"},
		{"empty stays empty", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := cacheSaltIdentity(tt.apiKey); got != tt.want {
				t.Errorf("cacheSaltIdentity(%q) = %q, want %q", tt.apiKey, got, tt.want)
			}
		})
	}
}
