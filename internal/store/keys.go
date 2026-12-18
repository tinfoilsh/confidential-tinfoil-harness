package store

import (
	"context"
	"encoding/base64"
	"net/http"
	"regexp"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
)

// The key registry: the caller's current content key as the control plane
// holds it, by id, and the passkey bundles that wrap it. The key itself
// never leaves the request; the control plane checks each change against
// a proof of possession.

// KeyState is the caller's current content key as the control plane holds
// it: its id and etag, the passkey bundles that wrap it, how it was made,
// and whether rows exist that it did not seal.
type KeyState struct {
	KeyID      *string              `json:"key_id"`
	ETag       string               `json:"etag,omitempty"`
	Bundles    map[string]KeyBundle `json:"bundles"`
	CreatedVia string               `json:"created_via,omitempty"`
	CreatedAt  string               `json:"created_at,omitempty"`
	HasData    bool                 `json:"has_data"`
}

// KeyBundle is the content key wrapped under one passkey: the key AES-GCM
// sealed under the passkey's output, hex, with its IV.
type KeyBundle struct {
	CredentialID  string `json:"credential_id"`
	KEKIV         string `json:"kek_iv"`
	EncryptedKeys string `json:"encrypted_keys"`
	CreatedAt     string `json:"created_at,omitempty"`
	UpdatedAt     string `json:"updated_at,omitempty"`
	// HasRemovalVerifier says whether the bundle's passkey's holder can
	// remove it yet; the verifier itself is never returned.
	HasRemovalVerifier      bool     `json:"has_removal_verifier"`
	AAGUID                  string   `json:"aaguid,omitempty"`
	AuthenticatorAttachment string   `json:"authenticator_attachment,omitempty"`
	Transports              []string `json:"transports,omitempty"`
}

// KeyBundleInput is a bundle as a client registers it: the wrap, the
// verifier of its removal secret, the password manager's AAGUID and
// attachment, which are for display only, and the WebAuthn transports the
// passkey reported when it was created, by which clients tell a security
// key.
type KeyBundleInput struct {
	CredentialID            string   `json:"credential_id"`
	KEKIV                   string   `json:"kek_iv"`
	EncryptedKeys           string   `json:"encrypted_keys"`
	RemovalVerifier         string   `json:"removal_verifier,omitempty"`
	AAGUID                  string   `json:"aaguid,omitempty"`
	AuthenticatorAttachment string   `json:"authenticator_attachment,omitempty"`
	Transports              []string `json:"transports,omitempty"`
}

const (
	// A bundle is AES-256-GCM over the 32-byte content key under a
	// 12-byte IV: the IV is 24 hex characters, and the wrapped key with
	// its tag 96.
	bundleIVHexLen         = 24
	bundleWrappedKeyHexLen = 96
	// keyIDHexLen is a key id's length as the registry names it.
	keyIDHexLen = 32
	// removalHexLen is the length of a removal secret and of its verifier,
	// each 32 bytes in hex.
	removalHexLen = 64
	// maxCredentialIDBytes bounds a credential id once decoded, as WebAuthn
	// does.
	maxCredentialIDBytes = 1023
)

// webAuthnTransports are the transport names WebAuthn defines for a
// credential.
var webAuthnTransports = map[string]bool{"usb": true, "nfc": true, "ble": true, "smart-card": true, "hybrid": true, "internal": true}

var aaguidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

var errKeyNotItsID = api.Err(400, "BAD_REQUEST", "The key does not match its id")

// CurrentKey is the caller's registered key with its bundles, or the
// no-key state: no id, no bundles, and whether rows exist that predate
// the registry.
func (s *Store) CurrentKey(ctx context.Context, p *auth.Principal) (*KeyState, error) {
	current, err := s.Controlplane.GetCurrentKey(ctx, CallerOf(p))
	if err != nil {
		return nil, FromControlplane(err)
	}
	state := &KeyState{Bundles: map[string]KeyBundle{}}
	if current == nil || current.KeyID == "" {
		if current != nil {
			state.HasData = current.HasData
		}
		return state, nil
	}
	id := current.KeyID
	state.KeyID, state.ETag, state.CreatedVia, state.CreatedAt, state.HasData = &id, current.ETag, current.CreatedVia, current.CreatedAt, current.HasData
	for cid, b := range current.Bundles {
		state.Bundles[cid] = KeyBundle{
			CredentialID: b.CredentialID, KEKIV: b.KEKIV, EncryptedKeys: b.EncryptedKeys, CreatedAt: b.RegisteredAt, UpdatedAt: b.RegisteredAt,
			HasRemovalVerifier: b.HasRemovalVerifier, AAGUID: b.AAGUID, AuthenticatorAttachment: b.AuthenticatorAttachment, Transports: b.Transports,
		}
	}
	return state, nil
}

// CheckRegisteredKey refuses a key that is not the caller's registered
// current key, naming the registered one when there is one: the control
// plane takes new rows only under it, so a job sealing many would be
// refused row by row.
func (s *Store) CheckRegisteredKey(ctx context.Context, p *auth.Principal, key auth.ContentKey) error {
	defer clear(key[:])
	current, err := s.Controlplane.GetCurrentKey(ctx, CallerOf(p))
	if err != nil {
		return FromControlplane(err)
	}
	if current == nil || current.KeyID != keyID(key) {
		e := api.Err(409, "KEY_MISMATCH", "The key is not the registered content key")
		if current != nil {
			e.KeyID = current.KeyID
		}
		return e
	}
	return nil
}

// CheckKeyNotReplaced refuses a key other than the one the caller has
// registered, naming it. An account with no key registered refuses none:
// its client registers the key it holds.
func (s *Store) CheckKeyNotReplaced(ctx context.Context, p *auth.Principal, key auth.ContentKey) error {
	defer clear(key[:])
	current, err := s.Controlplane.GetCurrentKey(ctx, CallerOf(p))
	if err != nil {
		return FromControlplane(err)
	}
	if current == nil || current.KeyID == "" || current.KeyID == keyID(key) {
		return nil
	}
	e := api.Err(409, "KEY_MISMATCH", "The key is not the registered content key")
	e.KeyID = current.KeyID
	return e
}

// RegisterKey registers key as the caller's current key, with a bundle
// when given, and returns its id. ifMatch is the current key's etag, or
// "*" for an account that must have none. The control plane refuses a
// key that would strand rows another key sealed, unless the key starts
// fresh, which wipes them; the attachments it wiped leave buckets here.
// A key that does not start fresh, over rows from before the registry,
// is refused first when it opens none of them.
func (s *Store) RegisterKey(ctx context.Context, p *auth.Principal, key auth.ContentKey, ifMatch, createdVia, nonce string, bundle *KeyBundleInput) (string, error) {
	defer clear(key[:])
	switch createdVia {
	case "passkey", "manual", "recovery", "start_fresh":
	default:
		return "", api.Err(400, "BAD_REQUEST", "created_via must be passkey, manual, recovery or start_fresh")
	}
	if ifMatch == "" {
		return "", api.Err(400, "BAD_REQUEST", "if_match is required: the current key's etag, or \"*\" without one")
	}
	if nonce == "" {
		return "", api.Err(400, "BAD_REQUEST", "idempotency_key is required")
	}
	var initial *controlplane.RegisterKeyBundle
	if bundle != nil {
		if bundle.CredentialID == "" {
			return "", api.Err(400, "BAD_REQUEST", "initial_bundle.credential_id is required")
		}
		if err := validateBundle(*bundle); err != nil {
			return "", err
		}
		initial = &controlplane.RegisterKeyBundle{
			CredentialID: bundle.CredentialID, KEKIV: bundle.KEKIV, EncryptedKeys: bundle.EncryptedKeys,
			RemovalVerifier: bundle.RemovalVerifier, AAGUID: bundle.AAGUID, AuthenticatorAttachment: bundle.AuthenticatorAttachment, Transports: bundle.Transports,
		}
	}
	kidHex := keyID(key)
	if createdVia != "start_fresh" {
		if err := s.checkKeyOpensLegacyRows(ctx, p, seal.Key{Bytes: key[:], KeyIDHex: kidHex}); err != nil {
			return "", err
		}
	}
	req := controlplane.RegisterKeyRequest{
		Caller:         CallerOf(p),
		KeyIDHex:       kidHex,
		IfMatch:        ifMatch,
		CreatedVia:     createdVia,
		IdempotencyKey: nonce,
		InitialBundle:  initial,
	}
	body, err := controlplane.RegisterKeyBody(req)
	if err != nil {
		return "", FromControlplane(err)
	}
	req.OperationHash = operationHash(key, http.MethodPost, controlplane.RegisterKeyPath, kidHex, ifMatch, nonce, 0, nil, body)
	// A key that replaces another, or starts fresh, fences off the search
	// index the control plane names now; which object that is must be
	// known before the fence clears the name.
	fencedObject := ""
	if s.Search != nil {
		if state, err := s.Controlplane.GetSearchIndexState(ctx, CallerOf(p)); err == nil {
			fencedObject = state.ObjectKey
		}
	}
	resp, err := s.Controlplane.RegisterKey(ctx, req)
	if err != nil {
		return "", FromControlplane(err)
	}
	deleteBucketAttachments(ctx, s.Buckets, p.Account(), resp.WipedV2Attachments)
	if resp.SearchIndexFenced && s.Search != nil {
		s.Search.Forget(ctx, p.Account(), fencedObject)
	}
	return kidHex, nil
}

// AddKeyBundle wraps the current key, named by keyID, under one more
// passkey. With attachVerifierOnly it only attaches the bundle's removal
// verifier to the one stored, and never stores a bundle: one another
// device removed stays removed.
func (s *Store) AddKeyBundle(ctx context.Context, p *auth.Principal, key auth.ContentKey, kid string, bundle KeyBundleInput, attachVerifierOnly bool, nonce string) error {
	defer clear(key[:])
	if err := validateKeyID(kid); err != nil {
		return err
	}
	if bundle.CredentialID == "" || bundle.KEKIV == "" || bundle.EncryptedKeys == "" {
		return api.Err(400, "BAD_REQUEST", "credential_id, kek_iv and encrypted_keys are required")
	}
	if err := validateBundle(bundle); err != nil {
		return err
	}
	if attachVerifierOnly && bundle.RemovalVerifier == "" {
		return api.Err(400, "BAD_REQUEST", "attach_verifier_only needs removal_verifier")
	}
	if nonce == "" {
		return api.Err(400, "BAD_REQUEST", "idempotency_key is required")
	}
	if keyID(key) != kid {
		return errKeyNotItsID
	}
	req := controlplane.AddBundleRequest{
		Caller:                  CallerOf(p),
		KeyIDHex:                kid,
		CredentialID:            bundle.CredentialID,
		KEKIV:                   bundle.KEKIV,
		EncryptedKeys:           bundle.EncryptedKeys,
		RemovalVerifier:         bundle.RemovalVerifier,
		AAGUID:                  bundle.AAGUID,
		AuthenticatorAttachment: bundle.AuthenticatorAttachment,
		Transports:              bundle.Transports,
		AttachVerifierOnly:      attachVerifierOnly,
		IdempotencyKey:          nonce,
	}
	body, err := controlplane.AddBundleBody(req)
	if err != nil {
		return FromControlplane(err)
	}
	req.OperationHash = operationHash(key, http.MethodPost, controlplane.AddBundlePath(kid), kid, "", nonce, 0, nil, body)
	if err := s.Controlplane.AddBundle(ctx, req); err != nil {
		return FromControlplane(err)
	}
	return nil
}

// RemoveKeyBundle drops one passkey's bundle from the current key, named
// by keyID, for a caller that proves it has the passkey with the bundle's
// removal secret.
func (s *Store) RemoveKeyBundle(ctx context.Context, p *auth.Principal, key auth.ContentKey, kid, credentialID, removalSecret, nonce string) error {
	defer clear(key[:])
	if err := validateKeyID(kid); err != nil {
		return err
	}
	if credentialID == "" {
		return api.Err(400, "BAD_REQUEST", "credential_id is required")
	}
	if removalSecret != "" && !isLowerHexOfLen(removalSecret, removalHexLen) {
		return api.Err(400, "BAD_REQUEST", "removal_secret must be 64 lowercase hex characters")
	}
	if nonce == "" {
		return api.Err(400, "BAD_REQUEST", "idempotency_key is required")
	}
	if keyID(key) != kid {
		return errKeyNotItsID
	}
	req := controlplane.RemoveBundleRequest{
		Caller:         CallerOf(p),
		KeyIDHex:       kid,
		CredentialID:   credentialID,
		RemovalSecret:  removalSecret,
		IdempotencyKey: nonce,
	}
	body, err := controlplane.RemoveBundleBody(req)
	if err != nil {
		return FromControlplane(err)
	}
	req.OperationHash = operationHash(key, http.MethodDelete, controlplane.RemoveBundlePath(kid, credentialID), kid, "", nonce, 0, nil, body)
	if err := s.Controlplane.RemoveBundle(ctx, req); err != nil {
		return FromControlplane(err)
	}
	return nil
}

func validateKeyID(id string) error {
	if len(id) != keyIDHexLen || !isLowerHex(id) {
		return api.Err(400, "BAD_REQUEST", "key_id must be 32 lowercase hex characters")
	}
	return nil
}

// validateBundle holds a bundle to the one shape the registry stores, so
// no client can register a bundle another cannot open, under a credential
// id every client can decode: a client keeps a new passkey from replacing
// the one a bundle names only by excluding that id when it creates one.
func validateBundle(bundle KeyBundleInput) error {
	if !canonicalCredentialID(bundle.CredentialID) {
		return api.Err(400, "BAD_REQUEST", "credential_id must be canonical unpadded base64url of at most 1023 bytes")
	}
	if !isLowerHexOfLen(bundle.KEKIV, bundleIVHexLen) {
		return api.Err(400, "BAD_REQUEST", "kek_iv must be 24 lowercase hex characters")
	}
	if !isLowerHexOfLen(bundle.EncryptedKeys, bundleWrappedKeyHexLen) {
		return api.Err(400, "BAD_REQUEST", "encrypted_keys must be 96 lowercase hex characters")
	}
	if bundle.RemovalVerifier != "" && !isLowerHexOfLen(bundle.RemovalVerifier, removalHexLen) {
		return api.Err(400, "BAD_REQUEST", "removal_verifier must be 64 lowercase hex characters")
	}
	if bundle.AAGUID != "" && !aaguidPattern.MatchString(bundle.AAGUID) {
		return api.Err(400, "BAD_REQUEST", "aaguid must be a lowercase UUID")
	}
	switch bundle.AuthenticatorAttachment {
	case "", "platform", "cross-platform":
	default:
		return api.Err(400, "BAD_REQUEST", "authenticator_attachment must be platform or cross-platform")
	}
	seen := make(map[string]bool, len(bundle.Transports))
	for _, transport := range bundle.Transports {
		if !webAuthnTransports[transport] || seen[transport] {
			return api.Err(400, "BAD_REQUEST", "transports must be distinct WebAuthn transport names")
		}
		seen[transport] = true
	}
	return nil
}

// canonicalCredentialID reports whether id is canonical unpadded base64url
// of at most maxCredentialIDBytes.
func canonicalCredentialID(id string) bool {
	decoded, err := base64.RawURLEncoding.DecodeString(id)
	return err == nil && len(decoded) > 0 && len(decoded) <= maxCredentialIDBytes &&
		base64.RawURLEncoding.EncodeToString(decoded) == id
}

func isLowerHexOfLen(s string, n int) bool {
	return len(s) == n && isLowerHex(s)
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
