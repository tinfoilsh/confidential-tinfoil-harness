package seal

import (
	"bytes"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
)

const (
	AADDomain        = "tinfoil-sync-envelope-v2"
	DEKWrapAADDomain = "tinfoil-dek-wrap-v2"
	BundleAADDomain  = "tinfoil-key-bundle-v2"
	EnvelopeVersion  = 2
	AlgAESGCM        = "AES-256-GCM"

	// ProfileSingletonID is the canonical AAD `id` for a user's
	// profile row. The controlplane keys profile blobs by
	// clerk_user_id alone (no `:id` path segment on the wire), but
	// the AAD layer requires an explicit id so the crypto contract
	// is uniform across scopes. Callers writing/reading profile
	// blobs MUST pass this value — the AAD builder no longer
	// substitutes it silently.
	ProfileSingletonID = "profile"

	// BunkerKeysID is the id a chat account's Bunker keys are sealed under,
	// in ScopeBunker.
	BunkerKeysID = "keys"
)

type Scope string

const (
	ScopeChat            Scope = "chat"
	ScopeProfile         Scope = "profile"
	ScopeProject         Scope = "project"
	ScopeProjectDocument Scope = "project_document"
	ScopeConnector       Scope = "connector"
	// A chat's card is what a list shows of it; an artifact's card is
	// what a list shows of the artifact, and its body the arguments it
	// was drawn with. The control plane keeps them beside the chat rather
	// than as rows of their own, so they are sealed but not rows.
	ScopeChatCard     Scope = "chat_card"
	ScopeDocumentCard Scope = "project_document_card"
	ScopeArtifactCard Scope = "artifact_card"
	ScopeArtifact     Scope = "artifact"
	// A chat account's Bunker keys are sealed for the control plane to
	// keep on its Bunker's row, as BunkerKeysID, and are not a row either.
	ScopeBunker Scope = "bunker"
)

// Valid is whether s names a kind of row the control plane stores.
func (s Scope) Valid() bool {
	switch s {
	case ScopeChat, ScopeProfile, ScopeProject, ScopeProjectDocument, ScopeConnector:
		return true
	}
	return false
}

// sealable is whether an envelope may be bound to s: a row, what the
// control plane keeps beside a chat, or a chat account's Bunker keys.
func (s Scope) sealable() bool {
	switch s {
	case ScopeChatCard, ScopeDocumentCard, ScopeArtifactCard, ScopeArtifact, ScopeBunker:
		return true
	}
	return s.Valid()
}

// AAD is what a v2 envelope binds besides its bytes. ClerkUserID is the chat
// account the row belongs to: its user's Clerk id in their personal
// workspace, or an organization workspace's account id.
type AAD struct {
	KeyIDHex    string
	Scope       Scope
	ID          string
	ClerkUserID string
}

var (
	ErrAADInvalid = errors.New("invalid AAD inputs")
)

// CanonicalPayloadAAD returns the AAD that binds the payload layer of a v2
// envelope — the gzipped plaintext sealed under the per-message data key.
// It deliberately omits the CEK key id so the payload ciphertext is
// independent of which CEK is current; rewrapping only needs to reseal
// the data key and can leave the (potentially large) payload untouched.
// JSON: sorted keys, no insignificant whitespace, UTF-8.
func CanonicalPayloadAAD(a AAD) ([]byte, error) {
	if !a.Scope.sealable() {
		return nil, ErrAADInvalid
	}
	if a.ClerkUserID == "" {
		return nil, ErrAADInvalid
	}
	if a.Scope == ScopeProfile && a.ID != ProfileSingletonID {
		return nil, ErrAADInvalid
	}
	if a.Scope == ScopeBunker && a.ID != BunkerKeysID {
		return nil, ErrAADInvalid
	}
	if a.ID == "" {
		return nil, ErrAADInvalid
	}

	fields := []kv{
		{"alg", AlgAESGCM},
		{"clerk_user_id", a.ClerkUserID},
		{"domain", AADDomain},
		{"id", a.ID},
		{"scope", string(a.Scope)},
		{"v", EnvelopeVersion},
	}
	return marshalCanonical(fields)
}

// CanonicalDEKWrapAAD returns the AAD that binds the key-wrap layer of a v2
// envelope — the per-message data key sealed under the user's CEK. It binds
// the wrap to the owning user, the row, the scope, and the specific CEK key
// id, so a stored wrapped data key cannot be lifted onto another row, user,
// scope, or key. The kid lives here, not in the payload AAD, so
// rewrapping can change it without touching the payload ciphertext.
func CanonicalDEKWrapAAD(a AAD) ([]byte, error) {
	if !a.Scope.sealable() {
		return nil, ErrAADInvalid
	}
	if len(a.KeyIDHex) != 32 || !isLowerHex(a.KeyIDHex) {
		return nil, ErrAADInvalid
	}
	if a.ClerkUserID == "" {
		return nil, ErrAADInvalid
	}
	if a.Scope == ScopeProfile && a.ID != ProfileSingletonID {
		return nil, ErrAADInvalid
	}
	if a.Scope == ScopeBunker && a.ID != BunkerKeysID {
		return nil, ErrAADInvalid
	}
	if a.ID == "" {
		return nil, ErrAADInvalid
	}

	fields := []kv{
		{"clerk_user_id", a.ClerkUserID},
		{"domain", DEKWrapAADDomain},
		{"id", a.ID},
		{"kid", a.KeyIDHex},
		{"scope", string(a.Scope)},
		{"v", EnvelopeVersion},
	}
	return marshalCanonical(fields)
}

type BundleAAD struct {
	ClerkUserID  string
	KeyIDHex     string
	CredentialID string
}

func CanonicalBundleAAD(a BundleAAD) ([]byte, error) {
	if a.ClerkUserID == "" || a.CredentialID == "" {
		return nil, ErrAADInvalid
	}
	if len(a.KeyIDHex) != 32 || !isLowerHex(a.KeyIDHex) {
		return nil, ErrAADInvalid
	}
	fields := []kv{
		{"clerk_user_id", a.ClerkUserID},
		{"credential_id", a.CredentialID},
		{"domain", BundleAADDomain},
		{"key_id", a.KeyIDHex},
	}
	return marshalCanonical(fields)
}

type kv struct {
	k string
	v any
}

func marshalCanonical(fields []kv) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, f := range fields {
		if i > 0 {
			buf.WriteByte(',')
		}
		writeJSONString(&buf, f.k)
		buf.WriteByte(':')
		if err := writeCanonicalValue(&buf, f.v); err != nil {
			return nil, err
		}
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func writeCanonicalValue(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if x {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		writeJSONString(buf, x)
	case int:
		buf.WriteString(strconv.FormatInt(int64(x), 10))
	case int64:
		buf.WriteString(strconv.FormatInt(x, 10))
	case float64:
		// JSON numbers from generic decode arrive as float64. Emit without
		// trailing zeros; reject non-finite values.
		if !isFinite(x) {
			return errors.New("non-finite number in canonical JSON")
		}
		// Integer-valued floats serialize without a decimal point so they
		// match how clients typically encode them.
		if x == float64(int64(x)) {
			buf.WriteString(strconv.FormatInt(int64(x), 10))
		} else {
			buf.WriteString(strconv.FormatFloat(x, 'g', -1, 64))
		}
	case json.Number:
		buf.WriteString(string(x))
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeJSONString(buf, k)
			buf.WriteByte(':')
			if err := writeCanonicalValue(buf, x[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	case []any:
		buf.WriteByte('[')
		for i, item := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalValue(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	default:
		return errors.New("unsupported type for canonical JSON")
	}
	return nil
}

func writeJSONString(buf *bytes.Buffer, s string) {
	buf.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		case '\b':
			buf.WriteString(`\b`)
		case '\f':
			buf.WriteString(`\f`)
		default:
			if c < 0x20 {
				buf.WriteString(`\u00`)
				const hexDigits = "0123456789abcdef"
				buf.WriteByte(hexDigits[c>>4])
				buf.WriteByte(hexDigits[c&0x0f])
			} else {
				buf.WriteByte(c)
			}
		}
	}
	buf.WriteByte('"')
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isFinite(f float64) bool {
	return !(f != f || f > 1.7976931348623157e+308 || f < -1.7976931348623157e+308)
}
