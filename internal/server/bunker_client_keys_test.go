package server

import (
	"bytes"
	"encoding/base64"
	"net/http"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// Client key formats rejected by the chat harness.

// Keys are a chat account's Bunker keys, which its client generates and
// sends beside the content key: Owner is the seed of the Ed25519 key the
// harness signs in to the Bunker with, and Workspace unlocks its volume.
// They are request-scoped, as the content key is: whoever decodes them
// zeroes them once the request or run that sent them ends.

// BunkerKeysRequest carries a chat account's Bunker keys beside the content
// key, which the harness handles as it does the content key: they are kept
// as sent, read (Wire) only where a route serves Bunkers, so a harness that
// offers none reads past them as any member it does not know, and the
// route clears this copy once it has read it.
// The harness holds no Bunker key between requests: a request or a run
// decodes the keys its client sends, uses them, and zeroes them, as it does
// the content key.

// Wire is the keys the request sent, or nil when it sent none. The caller
// clears them.
// BunkerKeys are the Bunker keys as a request or response carries them:
// each the base64 encoding of 32 bytes.
// Clear wipes both keys.

// FromRequest decodes the Bunker keys a request sent, or nil when it sent
// none. The caller zeroes what it returns, and clears the request's copy
// (api.BunkerKeysRequest.ClearBunkerKeys).

// Keys decode from the wire as the content key does: each exactly 32 bytes,
// a missing half refused rather than read as zeros, and the request's copy
// gone once cleared.

// Malformed Bunker keys are refused, naming them, by a harness that reads
// them; one that offers no Bunkers reads none, so a turn that sends them
// goes on as it did before Bunkers.
// Nor keys that are not base64 at all.

// bunkerToDelete is a session on the account's Bunker for a delete that
// sent its Bunker keys, or nil when there is nothing to delete there: the
// harness offers no Bunkers, the request sent no keys, or the account has
// no Bunker, which a delete never creates. A Bunker that is starting,
// cannot be reached, or does not open with the keys refuses the delete,
// which then deletes nothing. The caller closes the session.

// A JSON route that sends Bunker keys holds them no longer than the content
// key: the body they came in is cleared once decoded, and the request's copy
// once the handler returns.

// testBunkerKeys are a chat account's Bunker keys, different for each seed.
func testBunkerKeys(seed byte) bunker.Keys {
	var keys bunker.Keys
	for i := range keys.Owner {
		keys.Owner[i], keys.Workspace[i] = seed+byte(i), seed^byte(i)^0xff
	}
	return keys
}

// bunkerKeysOf is keys as a JSON request sends them.
func bunkerKeysOf(keys bunker.Keys) api.Object {
	return api.Object{"owner": base64.StdEncoding.EncodeToString(keys.Owner[:]), "workspace": base64.StdEncoding.EncodeToString(keys.Workspace[:])}
}

// bunkerTurn is a new chat's first turn that sends the Bunker keys, which
// has its run reach the Bunker.

// Client behavior excluded from turn admission.

// runBunker is the caller's Bunker as a run reaches it: the client, who the
// calls act for, the run's own Bunker keys, which the run zeroes as it
// ends, the chat whose directory its commands run in, and how long each
// may take.
//

// turnBunkerKeys decodes the Bunker keys a turn sent, and clears the turn's
// copy. A harness that offers no Bunker, and a turn of a device chat or a
// signed-out caller, read none. The caller zeroes what it returns.

// BunkerKeys are the chat account's Bunker keys, which a stored chat's
// turn sends to reach the Bunker; AcceptTurn decodes them into the run
// and clears them here.

// the Bunker keys a stored chat's turn sent; nil without them

// bunkerFor is the Bunker a run's tools reach: a signed-in caller's turn of
// a stored chat, t, that sent the Bunker keys, while the harness offers
// Bunkers, and that the agent loop carries out. Nil for any other run,
// which reaches no Bunker: an ask, and a compaction, a widget call's retry
// or a research, which offer no tools of the agent loop and build their
// prompts as without a Bunker. remote_bash and bunker_export are offered
// to, and run through, exactly the runs it is set for.

// HoldsBunkerKeys reports whether the run still holds its caller's Bunker
// keys.

// A run holds the Bunker keys its turn sent only while it runs, as it holds
// the content key; a turn of a device chat, or one to a harness that offers
// no Bunkers, holds none.

func TestChatBunkerRejectsClientKeysBeforeChangingChats(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	stub := useBunker(h)
	id := chatIDs(1)[0]
	storedThread(rows, "alice", id)
	keys := bunkerKeysOf(testBunkerKeys(42))
	for _, optIn := range []bool{false, true} {
		for path, in := range map[string]api.Object{
			"/v1/threads/turn":       sendInput(key),
			"/v1/threads/delete":     {"key": keyBase64(key), "id": id},
			"/v1/threads/delete-all": {"key": keyBase64(key)},
		} {
			in["bunkerKeys"] = keys
			if optIn {
				in["bunker"] = true
			}
			w := postRoute(h, path, in, "alice")
			if e := refusalOf(w); w.Code != http.StatusBadRequest || e.Code != "BAD_REQUEST" || !strings.Contains(e.Message, "bunkerKeys") {
				t.Errorf("%s with bunker=%t accepted client keys or gave the wrong refusal: HTTP %d", path, optIn, w.Code)
			}
		}
	}
	if got := storedIDs(rows, &auth.Principal{ID: "alice"}, "chat"); len(got) != 1 || got[0] != id || len(stub.Calls()) != 0 {
		t.Fatalf("requests with client keys left chats %v and made Bunker calls %v", got, opsOf(stub))
	}
}

// Client key operations excluded from the route table.

// bunkerRoutes are served only by a harness that offers Bunkers; one that
// offers none answers them as any route it does not serve.
// bunkerKeysRequest is a request that sends the chat account's Bunker keys.
// keys decodes the request's Bunker keys, which it requires; the caller
// zeroes them.

// A harness that offers no Bunkers does not serve the Bunker routes, and
// answers them as any route it does not serve; one that does refuses an
// ensure that sends no Bunker keys.

// currentBunkerKeys answers the Bunker keys the account's Bunker was
// created with, as its control-plane row keeps them sealed, or none when
// the account has no Bunker.
// bunkerKeysAnswer is the answer of /v1/bunker/keys/current: {bunkerKeys},
// null when there are none. It is written as api.SecretResult, so the keys
// are cleared once sent.

// An account without chat access, whose requests carry no chat token,
// still learns whether it has a Bunker and its keys, and deletes a chat
// when it has none; reaching the Bunker still needs the token.

// The keys keys/current answers are cleared once the answer is written.

// ensureBunker creates or starts the account's Bunker, without waiting for
// it to be ready. A Bunker it creates keeps the keys sent, sealed under the
// content key. Keys other than those the Bunker keeps, as a Bunker created
// by another of the account's devices does, are refused, and the client
// fetches the kept keys (/v1/bunker/keys/current) and adopts them.
// A stopping Bunker, which the next ensure starts or creates
// anew, and whose keys are compared then.
// bunkerStatus is the answer of /v1/bunker/ensure.

// The first ensure of a chat account creates its Bunker, which keeps the
// keys it was sent, sealed under the content key, and every device then
// reads those keys (keys/current). Keys other than the kept ones, as a
// second device that generated its own sends, are refused as
// BUNKER_KEY_MISMATCH, and the client adopts the kept ones. Each workspace
// seat is a chat account with its own Bunker and keys, and the keys open
// only under the content key they were sealed under.

// ensure only asks for the Bunker and answers where it is, so a client that
// pre-warms it is not held for its start; a Bunker that cannot be reached
// is refused as BUNKER_UNAVAILABLE.

func TestChatBunkerHasNoClientKeyRoutes(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	useBunker(h)
	served := h.handlers()
	for _, path := range []string{"/v1/bunker/ensure", "/v1/bunker/keys/current"} {
		if served["POST "+path] != nil {
			t.Errorf("a harness offering Bunkers serves %s", path)
		}
	}
}

func TestChatBunkerRefusesSealedClientKeys(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	p := &auth.Principal{ID: "alice"}
	caller := bunker.Caller{Account: store.CallerOf(p)}
	keys := testBunkerKeys(15)
	record := bunkerKeysOf(keys)
	record["recordVersion"] = 1
	kid, _ := seal.DeriveKeyID(key[:])
	aad := seal.AAD{KeyIDHex: seal.KeyIDHex(kid), Scope: seal.ScopeBunker, ID: seal.BunkerKeysID, ClerkUserID: p.Account()}
	sealed, err := seal.Encrypt(key[:], api.Raw(record), aad)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := stub.Ensure(t.Context(), caller, &keys, bunker.SealedKeys{Sealed: sealed, KeyID: aad.KeyIDHex}); err != nil {
		t.Fatal(err)
	}
	model.next(remoteBashCall(0, "list", "ls", "Listing files"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	if result := readBy(t, model, "list"); result.ExitCode != nil || result.Error == "" {
		t.Fatal("a tool call accepted client-generated keys")
	}
	w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key), "bunker": true}, "alice")
	if refusalOf(w).Code != "RECORD_UNSUPPORTED" || len(storedIDs(rows, p, "chat")) != 1 {
		t.Fatal("a deletion accepted client-generated keys")
	}
	if len(stub.CallsOf("Connect")) != 0 || !bytes.Equal(stub.Sealed("alice"), sealed) {
		t.Fatal("the harness used or replaced the client-generated keys")
	}
}
