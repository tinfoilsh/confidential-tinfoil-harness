package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/jobs"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// keyIDOf is the id a content key is registered under.
func keyIDOf(key auth.ContentKey) string {
	return seal.KeyIDHex(mustRead(seal.DeriveKeyID(key[:])))
}

// testBundle is a passkey bundle of the shape the registry stores.
func testBundle(credential string) api.Object {
	return api.Object{"credential_id": credential, "kek_iv": strings.Repeat("0", 24), "encrypted_keys": strings.Repeat("a", 96)}
}

// sealedByAnOlderClient seals a row as the oldest clients did, without a
// key id.
func sealedByAnOlderClient(t *testing.T, key auth.ContentKey, plaintext string) []byte {
	t.Helper()
	nonce, ciphertext, err := seal.GCMSeal(key[:], []byte(plaintext), nil)
	if err != nil {
		t.Fatal(err)
	}
	return api.Raw(api.Object{"iv": base64.StdEncoding.EncodeToString(nonce), "data": base64.StdEncoding.EncodeToString(ciphertext)})
}

func currentKeyOf(t *testing.T, h *harness, user string) store.KeyState {
	t.Helper()
	w := postRoute(h, "/v1/keys/current", api.Object{}, user)
	if w.Code != http.StatusOK {
		t.Fatalf("current key: HTTP %d: %s", w.Code, w.Body.String())
	}
	var state store.KeyState
	if err := json.Unmarshal(w.Body.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	return state
}

func TestRegisteringAKeyShowsItAsTheCurrentOne(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	if before := currentKeyOf(t, h, "alice"); before.KeyID != nil || before.Bundles == nil || len(before.Bundles) != 0 || before.HasData {
		t.Fatalf("a new account's key = %+v, want none", before)
	}
	w := postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(key), "if_match": "*", "created_via": "passkey", "idempotency_key": "reg-1", "initial_bundle": testBundle("AQID")}, "alice")
	var registered struct {
		OK    bool   `json:"ok"`
		KeyID string `json:"key_id"`
	}
	json.Unmarshal(w.Body.Bytes(), &registered)
	if w.Code != http.StatusOK || !registered.OK || registered.KeyID != keyIDOf(key) {
		t.Fatalf("register: HTTP %d: %s", w.Code, w.Body.String())
	}
	current := currentKeyOf(t, h, "alice")
	if current.KeyID == nil || *current.KeyID != keyIDOf(key) || current.ETag != "1" || current.CreatedVia != "passkey" || current.HasData {
		t.Fatalf("current key after register = %+v", current)
	}
	if bundle, ok := current.Bundles["AQID"]; !ok || bundle.EncryptedKeys != strings.Repeat("a", 96) || bundle.CreatedAt == "" {
		t.Fatalf("bundle = %+v (present=%v)", bundle, ok)
	}
	// Another key over the registered one is refused, naming it.
	w = postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(randomKey()), "if_match": "*", "created_via": "passkey", "idempotency_key": "reg-2"}, "alice")
	var refused struct {
		Error api.Error `json:"error"`
	}
	json.Unmarshal(w.Body.Bytes(), &refused)
	if w.Code != http.StatusConflict || refused.Error.Code != "KEY_MISMATCH" || refused.Error.KeyID != keyIDOf(key) {
		t.Fatalf("another key: HTTP %d: %s", w.Code, w.Body.String())
	}
	if w := postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(key), "if_match": "*", "created_via": "passkey"}, "alice"); w.Code != http.StatusBadRequest {
		t.Fatalf("a register without an idempotency key: HTTP %d: %s", w.Code, w.Body.String())
	}
	if w := postRoute(h, "/v1/keys/current", api.Object{}, ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("a signed-out caller's current key: HTTP %d: %s", w.Code, w.Body.String())
	}
}

func TestMigrateAllResealsStoredRowsUnderTheRegisteredKey(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	rows.cp.SetBlob("chat", "c1", cpstub.Blob{ETag: 1, Body: sealedByAnOlderClient(t, key, `{"id":"c1","messages":[]}`)})
	reseal := api.Object{"keys": []api.Object{{"key": keyBase64(key)}}, "target": api.Object{"key": keyBase64(key)}}
	w := postRoute(h, "/v1/keys/migrate-all", reseal, "alice")
	var refused struct {
		Error api.Error `json:"error"`
	}
	json.Unmarshal(w.Body.Bytes(), &refused)
	if w.Code != http.StatusConflict || refused.Error.Code != "KEY_MISMATCH" {
		t.Fatalf("a reseal under a key that is not registered: HTTP %d: %s", w.Code, w.Body.String())
	}
	// A key asserted over rows older clients stored is a recovered one.
	if w := postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(key), "if_match": "*", "created_via": "recovery", "idempotency_key": "reg-1"}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("register: HTTP %d: %s", w.Code, w.Body.String())
	}
	w = postRoute(h, "/v1/keys/migrate-all", reseal, "alice")
	var report store.ResealReport
	json.Unmarshal(w.Body.Bytes(), &report)
	if w.Code != http.StatusOK || report.Status != jobs.Running && report.Status != jobs.Complete {
		t.Fatalf("migrate-all: HTTP %d: %s", w.Code, w.Body.String())
	}
	// A repeated start finds the caller's job, which the next call reports on.
	job, started := h.store.Reseals.Start(context.Background(), "alice", func(context.Context, func(store.ResealReport)) (store.ResealReport, error) {
		return store.ResealReport{}, nil
	})
	if started {
		t.Fatal("the route started no reseal")
	}
	<-job.Done()
	w = postRoute(h, "/v1/keys/migrate-all", reseal, "alice")
	json.Unmarshal(w.Body.Bytes(), &report)
	if w.Code != http.StatusOK || report != (store.ResealReport{Status: jobs.Complete, Migrated: 1}) {
		t.Fatalf("migrate-all after the reseal: HTTP %d: %s", w.Code, w.Body.String())
	}
	rows.cp.Mu.Lock()
	stored := *rows.cp.Blobs["chat/c1"]
	rows.cp.Mu.Unlock()
	if stored.ETag != 2 || stored.KeyID != keyIDOf(key) || seal.Detect(stored.Body) != seal.VersionV2 {
		t.Fatalf("the stored chat = %+v, want it resealed once under %s", stored, keyIDOf(key))
	}
	if current := currentKeyOf(t, h, "alice"); current.HasData {
		t.Fatal("rows remain under another key after the reseal")
	}
}

// A removal secret of 32 0x11 bytes, its verifier (its SHA-256), and
// another passkey's secret.
const (
	removalSecret      = "1111111111111111111111111111111111111111111111111111111111111111"
	removalVerifier    = "02d449a31fbb267c8f352e9968a79e3e5fc95c1bbeaa502fd6454ebde5a4bedc"
	otherRemovalSecret = "2222222222222222222222222222222222222222222222222222222222222222"
	// otherRemovalVerifier is the SHA-256 of otherRemovalSecret.
	otherRemovalVerifier = "9f72ea0cf49536e3c66c787f705186df9a4378083753ae9536d65b3ad7fcddc4"
)

// A bundle keeps the verifier of its removal secret and the facts about the
// password manager it was registered with, and only a caller with the
// secret removes it: without one, or with another passkey's, it stays.
func TestABundleIsRemovedOnlyWithItsRemovalSecret(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	bundle := testBundle("AQID")
	bundle["removal_verifier"] = removalVerifier
	bundle["aaguid"] = "ea9b8d66-4d01-1d21-3ce4-b6b48cb575d4"
	bundle["authenticator_attachment"] = "platform"
	bundle["transports"] = []string{"internal", "hybrid"}
	if w := postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(key), "if_match": "*", "created_via": "passkey", "idempotency_key": "reg-1", "initial_bundle": bundle}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("register: HTTP %d: %s", w.Code, w.Body.String())
	}
	held := currentKeyOf(t, h, "alice").Bundles["AQID"]
	if !held.HasRemovalVerifier || held.AAGUID != "ea9b8d66-4d01-1d21-3ce4-b6b48cb575d4" || held.AuthenticatorAttachment != "platform" || !reflect.DeepEqual(held.Transports, []string{"internal", "hybrid"}) {
		t.Fatalf("bundle = %+v, want its verifier and the password manager's facts", held)
	}
	remove := func(credential, secret string) (int, api.Error) {
		body := api.Object{"key": keyBase64(key), "key_id": keyIDOf(key), "credential_id": credential, "idempotency_key": "remove-" + credential + "-" + secret}
		if secret != "" {
			body["removal_secret"] = secret
		}
		w := postRoute(h, "/v1/keys/remove-bundle", body, "alice")
		var refused struct {
			Error api.Error `json:"error"`
		}
		json.Unmarshal(w.Body.Bytes(), &refused)
		return w.Code, refused.Error
	}
	// A bundle without a verifier cannot be removed until a client that
	// opens it attaches one, whatever secret is sent.
	unclaimed := testBundle("BAUG")
	unclaimed["key"], unclaimed["key_id"], unclaimed["idempotency_key"] = keyBase64(key), keyIDOf(key), "add-1"
	if w := postRoute(h, "/v1/keys/add-bundle", unclaimed, "alice"); w.Code != http.StatusOK {
		t.Fatalf("add a bundle without a verifier: HTTP %d: %s", w.Code, w.Body.String())
	}
	for _, tc := range []struct{ credential, secret string }{{"AQID", ""}, {"AQID", otherRemovalSecret}, {"BAUG", ""}, {"BAUG", removalSecret}} {
		if status, e := remove(tc.credential, tc.secret); status != http.StatusForbidden || e.Code != "BUNDLE_PROOF_FAILED" || e.Action != api.ActionStop {
			t.Fatalf("remove %s with secret %q: HTTP %d %+v, want BUNDLE_PROOF_FAILED", tc.credential, tc.secret, status, e)
		}
		if _, ok := currentKeyOf(t, h, "alice").Bundles[tc.credential]; !ok {
			t.Fatalf("%s was removed with secret %q", tc.credential, tc.secret)
		}
	}
	if status, e := remove("AQID", removalSecret); status != http.StatusOK {
		t.Fatalf("remove with the bundle's secret: HTTP %d %+v", status, e)
	}
	if bundles := currentKeyOf(t, h, "alice").Bundles; len(bundles) != 1 || bundles["BAUG"].CredentialID != "BAUG" {
		t.Fatalf("bundles after the removal = %v, want only the one without a verifier", bundles)
	}
}

// A credential's bundle is never replaced: a different one is refused. The
// stored one sent again with a verifier gets that verifier, as a client that
// opened it sends it.
func TestABundleIsNeverReplacedButTakesItsVerifier(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	if w := postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(key), "if_match": "*", "created_via": "passkey", "idempotency_key": "reg-1", "initial_bundle": testBundle("AQID")}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("register: HTTP %d: %s", w.Code, w.Body.String())
	}
	add := func(bundle api.Object, nonce string) *httptest.ResponseRecorder {
		bundle["key"], bundle["key_id"], bundle["idempotency_key"] = keyBase64(key), keyIDOf(key), nonce
		return postRoute(h, "/v1/keys/add-bundle", bundle, "alice")
	}
	stored := currentKeyOf(t, h, "alice").Bundles["AQID"]
	other := testBundle("AQID")
	other["encrypted_keys"] = strings.Repeat("b", 96)
	w := add(other, "add-1")
	var refused struct {
		Error api.Error `json:"error"`
	}
	json.Unmarshal(w.Body.Bytes(), &refused)
	if w.Code != http.StatusConflict || refused.Error.Code != "BUNDLE_EXISTS" || refused.Error.Action != api.ActionStop {
		t.Fatalf("a different bundle for the credential: HTTP %d: %s", w.Code, w.Body.String())
	}
	if held := currentKeyOf(t, h, "alice").Bundles["AQID"]; !reflect.DeepEqual(held, stored) {
		t.Fatalf("bundle after the refusal = %+v, want it as stored, %+v", held, stored)
	}
	if w := add(testBundle("AQID"), "add-resend"); w.Code != http.StatusOK {
		t.Fatalf("the stored bundle sent again: HTTP %d: %s", w.Code, w.Body.String())
	}
	if held := currentKeyOf(t, h, "alice").Bundles["AQID"]; !reflect.DeepEqual(held, stored) {
		t.Fatalf("bundle after it was sent again = %+v, want it as stored, %+v", held, stored)
	}
	// Only attach_verifier_only attaches a verifier to a stored bundle. Transports are those a
	// bundle was made with: sending it again adds none.
	claimed := testBundle("AQID")
	claimed["removal_verifier"] = removalVerifier
	claimed["transports"] = []string{"usb"}
	if w := add(claimed, "add-plain-claim"); w.Code != http.StatusConflict {
		t.Fatalf("the stored bundle with a verifier, without attach_verifier_only: HTTP %d: %s", w.Code, w.Body.String())
	}
	claimed = testBundle("AQID")
	claimed["removal_verifier"] = removalVerifier
	claimed["transports"] = []string{"usb"}
	claimed["attach_verifier_only"] = true
	if w := add(claimed, "add-2"); w.Code != http.StatusOK {
		t.Fatalf("the stored bundle with a verifier: HTTP %d: %s", w.Code, w.Body.String())
	}
	stored.HasRemovalVerifier = true
	if held := currentKeyOf(t, h, "alice").Bundles["AQID"]; !reflect.DeepEqual(held, stored) {
		t.Fatalf("bundle = %+v, want the stored one, made when it was, with its verifier", held)
	}
	added := testBundle("BAUG")
	added["transports"] = []string{"usb", "nfc"}
	if w := add(added, "add-3"); w.Code != http.StatusOK {
		t.Fatalf("a new bundle with its transports: HTTP %d: %s", w.Code, w.Body.String())
	}
	if held := currentKeyOf(t, h, "alice").Bundles["BAUG"]; !reflect.DeepEqual(held.Transports, []string{"usb", "nfc"}) {
		t.Fatalf("bundle = %+v, want the transports it was added with", held)
	}
	// The verifier kept is the one claimed: another is refused, and the
	// claimed one's secret removes the bundle.
	reclaimed := testBundle("AQID")
	reclaimed["removal_verifier"] = otherRemovalVerifier
	reclaimed["attach_verifier_only"] = true
	w = add(reclaimed, "add-4")
	json.Unmarshal(w.Body.Bytes(), &refused)
	if w.Code != http.StatusConflict || refused.Error.Code != "BUNDLE_EXISTS" {
		t.Fatalf("another verifier for the claimed bundle: HTTP %d: %s", w.Code, w.Body.String())
	}
	removal := api.Object{"key": keyBase64(key), "key_id": keyIDOf(key), "credential_id": "AQID", "idempotency_key": "remove-1", "removal_secret": removalSecret}
	if w := postRoute(h, "/v1/keys/remove-bundle", removal, "alice"); w.Code != http.StatusOK {
		t.Fatalf("remove with the claimed verifier's secret: HTTP %d: %s", w.Code, w.Body.String())
	}
	if _, ok := currentKeyOf(t, h, "alice").Bundles["AQID"]; ok {
		t.Fatal("the bundle is still there after a removal with its claimed verifier's secret")
	}
}

// A verifier backfill only attaches a verifier to the stored bundle. Once
// another device has removed the bundle, a backfill from a client that read
// it before stores nothing and tells the client to stop, so a removed
// passkey never comes back.
func TestAVerifierBackfillAfterARemovalStoresNothing(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	if w := postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(key), "if_match": "*", "created_via": "passkey", "idempotency_key": "reg-1", "initial_bundle": testBundle("AQID")}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("register: HTTP %d: %s", w.Code, w.Body.String())
	}
	backfill := func(verifier, nonce string) *httptest.ResponseRecorder {
		bundle := testBundle("AQID")
		bundle["removal_verifier"], bundle["attach_verifier_only"] = verifier, true
		bundle["key"], bundle["key_id"], bundle["idempotency_key"] = keyBase64(key), keyIDOf(key), nonce
		return postRoute(h, "/v1/keys/add-bundle", bundle, "alice")
	}
	if w := backfill(removalVerifier, "backfill-1"); w.Code != http.StatusOK {
		t.Fatalf("the other device's backfill: HTTP %d: %s", w.Code, w.Body.String())
	}
	removal := api.Object{"key": keyBase64(key), "key_id": keyIDOf(key), "credential_id": "AQID", "idempotency_key": "remove-1", "removal_secret": removalSecret}
	if w := postRoute(h, "/v1/keys/remove-bundle", removal, "alice"); w.Code != http.StatusOK {
		t.Fatalf("remove: HTTP %d: %s", w.Code, w.Body.String())
	}

	w := backfill(otherRemovalVerifier, "backfill-2")
	var refused struct {
		Error api.Error `json:"error"`
	}
	json.Unmarshal(w.Body.Bytes(), &refused)
	if w.Code != http.StatusNotFound || refused.Error.Code != "BUNDLE_NOT_FOUND" || refused.Error.Action != api.ActionStop {
		t.Fatalf("a backfill after the removal: HTTP %d: %s, want BUNDLE_NOT_FOUND with stop", w.Code, w.Body.String())
	}
	if bundles := currentKeyOf(t, h, "alice").Bundles; len(bundles) != 0 {
		t.Fatalf("bundles after the backfill = %v, want the removed one still gone", bundles)
	}
	unverified := testBundle("AQID")
	unverified["attach_verifier_only"] = true
	unverified["key"], unverified["key_id"], unverified["idempotency_key"] = keyBase64(key), keyIDOf(key), "backfill-3"
	if w := postRoute(h, "/v1/keys/add-bundle", unverified, "alice"); w.Code != http.StatusBadRequest {
		t.Fatalf("a backfill without a verifier: HTTP %d: %s", w.Code, w.Body.String())
	}
}
