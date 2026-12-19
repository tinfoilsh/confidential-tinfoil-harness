package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
)

// useBunker has a test harness offer Bunkers through an in-memory stub, as
// BUNKER_ENABLED does with the real client.
func useBunker(h *harness) *bunkerstub.Stub {
	stub := bunkerstub.New()
	h.offerBunker(stub)
	return stub
}

// useControlplaneBunker has a test harness offer Bunkers through the real
// client over the tests' control plane, whose cpstub keeps each chat
// account's Bunker row, for the routes that reach no further.
func useControlplaneBunker(t *testing.T, h *harness) {
	t.Helper()
	client, err := bunker.NewRemote(bunker.Config{Controlplane: h.store.Controlplane})
	if err != nil {
		t.Fatal(err)
	}
	h.offerBunker(client)
}

// chatBunkerOf is a copy of the Bunker the tests' control plane keeps for
// the chat account, or nil.
func chatBunkerOf(cp *cpstub.Store, account string) *cpstub.ChatBunker {
	cp.ChatBunkers.Mu.Lock()
	defer cp.ChatBunkers.Mu.Unlock()
	if b := cp.ChatBunkers.Bunkers[account]; b != nil {
		copied := *b
		return &copied
	}
	return nil
}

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
func bunkerTurn(key auth.ContentKey, keys bunker.Keys) api.Object {
	in := sendInput(key)
	in["bunkerKeys"] = bunkerKeysOf(keys)
	return in
}

// A client acts on features.bunker alone, so it is offered only by a
// harness that offers Bunkers, and only to a signed-in caller, who has an
// account to keep a Bunker for.
func TestTheBunkerFeatureIsOfferedOnlyToSignedInCallersOfAnOfferingHarness(t *testing.T) {
	feature := func(h *harness, user string) any {
		t.Helper()
		w := postRoute(h, "/v1/session", api.Object{}, user)
		var session struct {
			Features map[string]any `json:"features"`
		}
		json.Unmarshal(w.Body.Bytes(), &session)
		if w.Code != http.StatusOK {
			t.Fatalf("session: HTTP %d %s", w.Code, w.Body.String())
		}
		if session.Features["bunkerManagedKeys"] != session.Features["bunker"] {
			t.Fatal("the Bunker and its managed keys were offered to different callers")
		}
		return session.Features["bunker"]
	}
	off, _, _ := testChatHarness(t, nil)
	if got := feature(off, "alice"); got != false {
		t.Errorf("a harness that offers no Bunkers announced bunker %v", got)
	}
	on, _, _ := testChatHarness(t, nil)
	useBunker(on)
	if got := feature(on, "alice"); got != true {
		t.Errorf("a signed-in caller of a harness that offers Bunkers was announced bunker %v", got)
	}
	if got := feature(on, ""); got != false {
		t.Errorf("a signed-out caller was announced bunker %v", got)
	}
}

type simultaneousBunkerStarts struct {
	*bunkerstub.Stub
	read sync.WaitGroup
}

func (s *simultaneousBunkerStarts) StoredKeys(ctx context.Context, caller bunker.Caller) ([]byte, bool, error) {
	kept, exists, err := s.Stub.StoredKeys(ctx, caller)
	if !exists {
		s.read.Done()
		s.read.Wait()
	}
	return kept, exists, err
}

func TestManagedBunkerConcurrentFirstCallsShareOneWorkspace(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	stub := &simultaneousBunkerStarts{Stub: useBunker(h)}
	p := &auth.Principal{ID: "alice"}
	caller := bunker.Caller{Account: controlplane.Caller{UserID: p.ID}}
	const callers = 2
	stub.read.Add(callers)
	var runs sync.WaitGroup
	for range callers {
		runs.Go(func() {
			session, err := h.store.ConnectBunker(t.Context(), p, key, stub, caller, true)
			if err != nil {
				t.Error(err)
				return
			}
			defer session.Close()
			if err := session.CreateChat(t.Context(), domain.RowID()); err != nil {
				t.Error(err)
			}
		})
	}
	runs.Wait()
	if stub.Starts("alice") != 1 || len(stub.Chats("alice")) != callers || len(stub.CallsOf("Connect")) != callers+1 {
		t.Fatalf("the losing call did not retry with the winning keys: %v", opsOf(stub.Stub))
	}
}

func TestManagedBunkerKeysFollowTheAccountAcrossRuns(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	turn := func() api.Object {
		in := sendInput(key)
		in["bunker"] = true
		return in
	}
	in := turn()
	finishedRun(t, h, "/v1/threads/turn", in)
	if len(stub.Calls()) != 0 {
		t.Fatal("a reply without a tool call reached the Bunker")
	}
	id := api.Str(in["threadId"])
	for _, call := range []string{"first", "resumed"} {
		model.next(remoteBashCall(0, call, "ls", "Listing files"))
		next := turn()
		next["threadId"] = id
		finishedRun(t, h, "/v1/threads/turn", next)
		if result := readBy(t, model, call); result.ExitCode == nil || *result.ExitCode != 0 {
			t.Fatalf("command %s: %+v", call, result)
		}
		stub.Lapse("alice")
	}
	sealed := stub.Sealed("alice")
	if len(sealed) == 0 || stub.Starts("alice") != 2 || len(stub.Chats("alice")) != 1 {
		t.Fatal("the second run did not reopen the account's workspace")
	}
	rows.cp.ChatBunkers.Mu.Lock()
	rows.cp.ChatBunkers.Bunkers["alice"] = &cpstub.ChatBunker{SealedKeys: sealed}
	rows.cp.ChatBunkers.Mu.Unlock()
	w := postRoute(h, "/v1/bunker/keys/current", api.Object{"key": keyBase64(key)}, "alice")
	if w.Code != http.StatusUnprocessableEntity || refusalOf(w).Code != "RECORD_UNSUPPORTED" || bytes.Contains(w.Body.Bytes(), []byte(`"workspace"`)) {
		t.Fatal("the client key route did not refuse a harness-generated pair")
	}

	remove := api.Object{"id": id, "key": keyBase64(key), "bunker": true}
	stub.Set(bunkerstub.Unavailable)
	w = postRoute(h, "/v1/threads/delete", remove, "alice")
	if refusalOf(w).Code != "BUNKER_UNAVAILABLE" || len(stub.Chats("alice")) != 1 || len(storedIDs(rows, &auth.Principal{ID: "alice"}, "chat")) != 1 {
		t.Fatal("a failed cleanup did not preserve the chat and its directory")
	}
	stub.Set(bunkerstub.Ready)
	w = postRoute(h, "/v1/threads/delete", remove, "alice")
	if w.Code != http.StatusOK || len(stub.Chats("alice")) != 0 || len(storedIDs(rows, &auth.Principal{ID: "alice"}, "chat")) != 0 {
		t.Fatal("the managed delete did not remove both the directory and the chat")
	}
}

func TestManagedBunkerCleanupExcludesTurnsInBothDirections(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	useControlplaneBunker(t, h)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	in := sendInput(key)
	in["bunker"] = true
	id := api.Str(in["threadId"])
	run, err := h.engine.AcceptTurn(t.Context(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	for route, body := range map[string]api.Object{
		"/v1/threads/delete":     {"id": id, "key": keyBase64(key), "bunker": true},
		"/v1/threads/delete-all": {"key": keyBase64(key), "bunker": true},
	} {
		w := postRoute(h, route, body, "alice")
		if w.Code != http.StatusConflict || refusalOf(w).Code != "RUN_IN_FLIGHT" || len(storedIDs(rows, p, "chat")) != 1 {
			t.Fatalf("%s while a turn could create a directory: HTTP %d %s", route, w.Code, w.Body.String())
		}
	}
	release()
	<-run.Finished

	var refused atomic.Bool
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(r *http.Request) {
		if r.URL.Path != controlplane.ChatBunkerPath+"/status" {
			return
		}
		next := sendInput(key)
		next["threadId"], next["bunker"] = id, true
		_, err := h.engine.AcceptTurn(r.Context(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](next))
		refused.Store(err != nil && api.AsError(err).Code == "THREAD_NOT_FOUND")
	}
	rows.cp.Mu.Unlock()
	w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key), "bunker": true}, "alice")
	if w.Code != http.StatusOK || !refused.Load() || len(storedIDs(rows, p, "chat")) != 0 {
		t.Fatal("a new turn could start during Bunker cleanup or the deletion did not finish")
	}
}

func TestManagedBunkerAdoptsClientKeysAndNeverCreatesOnDelete(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	removeAll := func(key auth.ContentKey) *httptest.ResponseRecorder {
		return postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key), "bunker": true}, "alice")
	}
	storedThread(rows, "alice", chatIDs(1)[0])
	if w := removeAll(key); w.Code != http.StatusOK || stub.Starts("alice") != 0 || len(storedIDs(rows, &auth.Principal{ID: "alice"}, "chat")) != 0 {
		t.Fatal("deletion without a Bunker did not just delete the chat")
	}
	keys := testBunkerKeys(15)
	if w := postRoute(h, "/v1/bunker/ensure", api.Object{"key": keyBase64(key), "bunkerKeys": bunkerKeysOf(keys)}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("ensure: HTTP %d", w.Code)
	}
	in := sendInput(key)
	in["bunker"] = true
	model.next(remoteBashCall(0, "list", "ls", "Listing files"))
	finishedRun(t, h, "/v1/threads/turn", in)
	if stub.OwnerKey("alice") != keys.OwnerPublicKey() || len(stub.Chats("alice")) != 1 || readBy(t, model, "list").ExitCode == nil {
		t.Fatal("the harness did not reuse the client-created Bunker")
	}
	if w := removeAll(randomKey()); refusalOf(w).Code != "KEY_MISMATCH" || len(stub.Chats("alice")) != 1 {
		t.Fatal("the wrong content key did not prevent cleanup")
	}
	if w := removeAll(key); w.Code != http.StatusOK || len(stub.Chats("alice")) != 0 {
		t.Fatal("delete all did not clean up the client-created Bunker")
	}
}

// A run holds the Bunker keys its turn sent only while it runs, as it holds
// the content key; a turn of a device chat, or one to a harness that offers
// no Bunkers, holds none.
func TestARunHoldsItsBunkerKeysOnlyWhileItRuns(t *testing.T) {
	held, release := heldModel()
	h, _, key := testChatHarness(t, held)
	t.Cleanup(release)
	useBunker(h)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	r, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](bunkerTurn(key, testBunkerKeys(2))))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, r.Log, "RUN_STARTED")
	if !r.HoldsBunkerKeys() {
		t.Fatal("the running turn dropped the Bunker keys its tools need")
	}
	release()
	awaitFrame(t, r.Log, "RUN_FINISHED")
	if r.HoldsBunkerKeys() {
		t.Error("the finished run still holds its Bunker keys")
	}

	device := bunkerTurn(key, testBunkerKeys(3))
	device["local"] = true
	delete(device, "key")
	local, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](device))
	if err != nil {
		t.Fatal(err)
	}
	if local.HoldsBunkerKeys() {
		t.Error("a device chat's run holds Bunker keys")
	}
	awaitFrame(t, local.Log, "RUN_FINISHED")

	off, _, offKey := testChatHarness(t, nil)
	unoffered, err := off.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), offKey, requestOf[engine.TurnRequest](bunkerTurn(offKey, testBunkerKeys(4))))
	if err != nil {
		t.Fatal(err)
	}
	if unoffered.HoldsBunkerKeys() {
		t.Error("a run of a harness that offers no Bunkers holds Bunker keys")
	}
	awaitFrame(t, unoffered.Log, "RUN_FINISHED")
}

// Malformed Bunker keys are refused, naming them, by a harness that reads
// them; one that offers no Bunkers reads none, so a turn that sends them
// goes on as it did before Bunkers.
func TestMalformedBunkerKeysAreRefusedOnlyWhereTheyAreRead(t *testing.T) {
	malformed := func(key auth.ContentKey) api.Object {
		in := bunkerTurn(key, testBunkerKeys(5))
		api.Obj(in["bunkerKeys"])["owner"] = base64.StdEncoding.EncodeToString([]byte("too short"))
		return in
	}
	on, _, key := testChatHarness(t, nil)
	useBunker(on)
	w := postRoute(on, "/v1/threads/turn", malformed(key), "alice")
	var refused struct {
		Error api.Error `json:"error"`
	}
	json.Unmarshal(w.Body.Bytes(), &refused)
	if w.Code != http.StatusBadRequest || refused.Error.Code != "BAD_REQUEST" || !strings.Contains(refused.Error.Message, "bunkerKeys") {
		t.Fatalf("malformed Bunker keys: HTTP %d %s", w.Code, w.Body.String())
	}
	off, _, offKey := testChatHarness(t, nil)
	if events := eventsIn(t, postRoute(off, "/v1/threads/turn", malformed(offKey), "alice")); events[len(events)-1].Type != "RUN_FINISHED" {
		t.Fatalf("a harness that offers no Bunkers refused a turn for keys it does not read: %+v", events[len(events)-1])
	}
	// Nor keys that are not base64 at all.
	garbled := bunkerTurn(offKey, testBunkerKeys(5))
	api.Obj(garbled["bunkerKeys"])["owner"] = "not base64 at all!"
	if events := eventsIn(t, postRoute(off, "/v1/threads/turn", garbled, "alice")); events[len(events)-1].Type != "RUN_FINISHED" {
		t.Fatalf("a harness that offers no Bunkers refused a turn for garbled keys: %+v", events[len(events)-1])
	}
}

// A JSON route that sends Bunker keys holds them no longer than the content
// key: the body they came in is cleared once decoded, and the request's copy
// once the handler returns.
func TestRouteBunkerKeysAreClearedAfterDecoding(t *testing.T) {
	keys := testBunkerKeys(6)
	body := api.Raw(api.Object{"key": keyBase64(randomKey()), "bunkerKeys": bunkerKeysOf(keys)})
	var received *bunkerKeysRequest
	handle := decoded(func(_ context.Context, _ *auth.Principal, _ auth.ContentKey, in *bunkerKeysRequest) (any, error) {
		received = in
		decodedKeys, err := bunker.FromRequest(&in.BunkerKeysRequest)
		if err != nil || !decodedKeys.Equal(&keys) {
			t.Fatalf("the decoded request lost its Bunker keys: %v", err)
		}
		return nil, nil
	})
	if _, err := handle(context.Background(), &auth.Principal{ID: "alice"}, randomKey(), body); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), base64.StdEncoding.EncodeToString(keys.Owner[:])) {
		t.Error("the encoded Bunker keys are still in the request buffer")
	}
	if received == nil || received.BunkerKeys != nil {
		t.Fatal("the completed handler retained its decoded Bunker keys")
	}
}

// A harness that offers no Bunkers does not serve the Bunker routes, and
// answers them as any route it does not serve; one that does refuses an
// ensure that sends no Bunker keys.
func TestBunkerRoutesRefuseWhatTheyCannotServe(t *testing.T) {
	off, _, _ := testChatHarness(t, nil)
	served := off.handlers()
	for _, path := range []string{"/v1/bunker/keys/current", "/v1/bunker/ensure"} {
		if served["POST "+path] != nil {
			t.Errorf("a harness that offers no Bunkers serves %s", path)
		}
	}
	on, _, onKey := testChatHarness(t, nil)
	stub := useBunker(on)
	w := postRoute(on, "/v1/bunker/ensure", api.Object{"key": keyBase64(onKey)}, "alice")
	if e := refusalOf(w); w.Code != http.StatusBadRequest || e.Code != "BAD_REQUEST" {
		t.Errorf("ensure without Bunker keys: HTTP %d %s", w.Code, w.Body.String())
	}
	if calls := stub.Calls(); len(calls) != 0 {
		t.Errorf("a refused ensure reached a Bunker: %+v", calls)
	}
}

// The harness ships with Bunkers on before any client sends Bunker keys, so
// a client that sends none is served exactly as before: its upload is kept
// in buckets, its chat is stored as before, its file downloads from
// buckets, and nothing reaches a Bunker or the control plane's Bunker
// routes.
func TestAClientThatSendsNoBunkerKeysIsServedAsBefore(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	stub := useBunker(h)
	var bunkerCalls atomic.Int32
	rows.cp.CaptureHeaders = func(r *http.Request) {
		if strings.HasPrefix(r.URL.Path, controlplane.ChatBunkerPath) {
			bunkerCalls.Add(1)
		}
	}
	w := uploadRoute(h, "/v1/attachments/upload", "notes.txt", []byte("the notes"), map[string]string{"key": keyBase64(key)}, "alice")
	var uploaded struct {
		Attachment map[string]any `json:"attachment"`
	}
	json.Unmarshal(w.Body.Bytes(), &uploaded)
	if _, inBunker := uploaded.Attachment["bunkerPath"]; w.Code != http.StatusOK || inBunker || uploaded.Attachment["original"] == nil {
		t.Fatalf("upload: HTTP %d %s", w.Code, w.Body.String())
	}
	in := sendInput(key)
	in["attachments"] = []any{uploaded.Attachment}
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", in, "alice"))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("the turn ended with %+v", last)
	}
	id := api.Str(in["threadId"])
	row, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", id)
	if err != nil {
		t.Fatal(err)
	}
	thread := mustRead(domain.ReadThreadRow(row))
	if len(thread.Messages) == 0 || len(thread.Messages[0].Attachments) != 1 || thread.Messages[0].Attachments[0].Original == nil {
		t.Fatalf("the chat does not keep the upload in buckets: %s", row.Data)
	}
	w = postRoute(h, "/v1/attachments/get", api.Object{"key": keyBase64(key), "id": thread.Messages[0].Attachments[0].ID, "threadId": id, "original": true}, "alice")
	if w.Code != http.StatusOK || w.Body.String() != "the notes" {
		t.Fatalf("download: HTTP %d %s", w.Code, w.Body.String())
	}
	if calls := stub.Calls(); len(calls) != 0 || bunkerCalls.Load() != 0 {
		t.Errorf("a client that sent no Bunker keys reached a Bunker: %+v, %d control plane calls", calls, bunkerCalls.Load())
	}
}

// The first ensure of a chat account creates its Bunker, which keeps the
// keys it was sent, sealed under the content key, and every device then
// reads those keys (keys/current). Keys other than the kept ones, as a
// second device that generated its own sends, are refused as
// BUNKER_KEY_MISMATCH, and the client adopts the kept ones. Each workspace
// seat is a chat account with its own Bunker and keys, and the keys open
// only under the content key they were sealed under.
func TestTheFirstEnsuredBunkerKeysAreTheOnesEveryDeviceGets(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	useControlplaneBunker(t, h)
	rows.cp.Seat("alice", "org_b", true)
	ensure := func(org string, keys bunker.Keys) *httptest.ResponseRecorder {
		return workspaceRoute(h, "/v1/bunker/ensure", api.Object{"key": keyBase64(key), "bunkerKeys": bunkerKeysOf(keys)}, "alice", org)
	}
	current := func(org string, key auth.ContentKey) (*bunker.Keys, *httptest.ResponseRecorder) {
		w := workspaceRoute(h, "/v1/bunker/keys/current", api.Object{"key": keyBase64(key)}, "alice", org)
		var sent api.BunkerKeysRequest
		json.Unmarshal(w.Body.Bytes(), &sent)
		keys, _ := bunker.FromRequest(&sent)
		return keys, w
	}
	if got, w := current("", key); w.Code != http.StatusOK || got != nil || !strings.Contains(w.Body.String(), `"bunkerKeys":null`) {
		t.Fatalf("keys of an account without a Bunker: HTTP %d %s", w.Code, w.Body.String())
	}

	first, second := testBunkerKeys(10), testBunkerKeys(11)
	w := ensure("", first)
	var answer struct {
		Status string `json:"status"`
	}
	if json.Unmarshal(w.Body.Bytes(), &answer); w.Code != http.StatusOK || answer.Status != "running" {
		t.Fatalf("the first ensure: HTTP %d %s", w.Code, w.Body.String())
	}
	alice := chatBunkerOf(rows.cp, "alice")
	kid, _ := seal.DeriveKeyID(key[:])
	if alice == nil || alice.OwnerPublicKey != first.OwnerPublicKey() || alice.KeyID != seal.KeyIDHex(kid) || len(alice.SealedKeys) == 0 {
		t.Fatalf("the Bunker was created as %+v", alice)
	}
	if bytes.Contains(alice.SealedKeys, first.Owner[:]) || bytes.Contains(alice.SealedKeys, first.Workspace[:]) || strings.Contains(string(alice.SealedKeys), base64.StdEncoding.EncodeToString(first.Owner[:])) {
		t.Fatal("the control plane keeps the Bunker keys in the clear")
	}
	if got, w := current("", key); !got.Equal(&first) {
		t.Fatalf("the kept keys: HTTP %d %s", w.Code, w.Body.String())
	}

	sameOwner := first
	sameOwner.Workspace[0]++
	for name, keys := range map[string]bunker.Keys{"another device's keys": second, "another workspace key": sameOwner} {
		w = ensure("", keys)
		if e := refusalOf(w); w.Code != http.StatusConflict || e.Code != "BUNKER_KEY_MISMATCH" || e.Action != api.ActionReload {
			t.Fatalf("ensure under %s: HTTP %d %s", name, w.Code, w.Body.String())
		}
	}
	if got, _ := current("", key); !got.Equal(&first) {
		t.Fatal("a refused ensure changed the kept keys")
	}
	if w = ensure("", first); w.Code != http.StatusOK {
		t.Fatalf("ensure under the kept keys again: HTTP %d %s", w.Code, w.Body.String())
	}

	if got, w := current("org_b", key); w.Code != http.StatusOK || got != nil {
		t.Fatalf("the workspace's keys before its Bunker: HTTP %d %s", w.Code, w.Body.String())
	}
	if w = ensure("org_b", second); w.Code != http.StatusOK {
		t.Fatalf("ensure of the workspace's Bunker: HTTP %d %s", w.Code, w.Body.String())
	}
	if got, _ := current("org_b", key); !got.Equal(&second) {
		t.Fatal("the workspace does not keep its own keys")
	}
	if got, _ := current("", key); !got.Equal(&first) {
		t.Fatal("the workspace's ensure changed its member's own keys")
	}
	if team := chatBunkerOf(rows.cp, auth.ChatWorkspaceAccountID("alice", "org_b")); team == nil || team.OwnerPublicKey != second.OwnerPublicKey() || team.ID == alice.ID {
		t.Fatalf("the workspace's Bunker is %+v", team)
	}
	if w := postRoute(h, "/v1/bunker/keys/current", api.Object{"key": keyBase64(key)}, "bob"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"bunkerKeys":null`) {
		t.Fatalf("another user's keys: HTTP %d %s", w.Code, w.Body.String())
	}

	if _, w := current("", randomKey()); refusalOf(w).Code != "KEY_MISMATCH" {
		t.Fatalf("the keys under another content key: HTTP %d %s", w.Code, w.Body.String())
	}
}

// An account without chat access, whose requests carry no chat token,
// still learns whether it has a Bunker and its keys, and deletes a chat
// when it has none; reaching the Bunker still needs the token.
func TestACallerWithoutAChatTokenLearnsWhetherItHasABunker(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	useControlplaneBunker(t, h)
	tokenless := func(path string, in api.Object) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", path, bytes.NewReader(api.Raw(in)))
		r.RemoteAddr = "192.0.2.1:1234"
		signIn(r, "alice")
		r.Header.Del(auth.InferenceKeyHeader)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		return w
	}
	keys := testBunkerKeys(12)
	if w := tokenless("/v1/bunker/keys/current", api.Object{"key": keyBase64(key)}); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"bunkerKeys":null`) {
		t.Fatalf("keys without a Bunker: HTTP %d %s", w.Code, w.Body.String())
	}
	id := chatIDs(1)[0]
	storedThread(rows, "alice", id)
	if w := tokenless("/v1/threads/delete", api.Object{"key": keyBase64(key), "id": id, "bunkerKeys": bunkerKeysOf(keys)}); w.Code != http.StatusOK || len(storedIDs(rows, &auth.Principal{ID: "alice"}, "chat")) != 0 {
		t.Fatalf("a delete without a Bunker: HTTP %d %s", w.Code, w.Body.String())
	}
	if chatBunkerOf(rows.cp, "alice") != nil {
		t.Fatal("a delete created a Bunker")
	}
	if w := tokenless("/v1/bunker/ensure", api.Object{"key": keyBase64(key), "bunkerKeys": bunkerKeysOf(keys)}); w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "BUNKER_UNAVAILABLE") {
		t.Fatalf("ensure without a chat token: HTTP %d %s", w.Code, w.Body.String())
	}
	if w := postRoute(h, "/v1/bunker/ensure", api.Object{"key": keyBase64(key), "bunkerKeys": bunkerKeysOf(keys)}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("ensure: HTTP %d %s", w.Code, w.Body.String())
	}
	w := tokenless("/v1/bunker/keys/current", api.Object{"key": keyBase64(key)})
	var sent api.BunkerKeysRequest
	json.Unmarshal(w.Body.Bytes(), &sent)
	if got, _ := bunker.FromRequest(&sent); w.Code != http.StatusOK || !got.Equal(&keys) {
		t.Fatalf("keys of a Bunker without a chat token: HTTP %d %s", w.Code, w.Body.String())
	}
}

// The keys keys/current answers are cleared once the answer is written.
func TestAnsweredBunkerKeysAreClearedOnceWritten(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	useControlplaneBunker(t, h)
	keys := testBunkerKeys(110)
	if w := postRoute(h, "/v1/bunker/ensure", api.Object{"key": keyBase64(key), "bunkerKeys": bunkerKeysOf(keys)}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("ensure: HTTP %d %s", w.Code, w.Body.String())
	}
	answer, err := h.currentBunkerKeys(context.Background(), &auth.Principal{ID: "alice", InferenceKey: auth.Secret(chatTokenOf("alice"))}, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	api.Respond(w, answer, nil)
	var sent api.BunkerKeysRequest
	json.Unmarshal(w.Body.Bytes(), &sent)
	if got, _ := bunker.FromRequest(&sent); !got.Equal(&keys) {
		t.Fatalf("the answer sent %s", w.Body.String())
	}
	if !answer.(*bunkerKeysAnswer).keys.IsZero() {
		t.Error("the answer still holds the keys once written")
	}
}

// ensure only asks for the Bunker and answers where it is, so a client that
// pre-warms it is not held for its start; a Bunker that cannot be reached
// is refused as BUNKER_UNAVAILABLE.
func TestEnsureDoesNotWaitForTheBunker(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	stub := useBunker(h)
	keys := testBunkerKeys(12)
	account := auth.ChatWorkspaceAccountID("alice", "")
	in := api.Object{"key": keyBase64(key), "bunkerKeys": bunkerKeysOf(keys)}

	stub.Set(bunkerstub.Starting)
	w := postRoute(h, "/v1/bunker/ensure", in, "alice")
	var answer struct {
		Status string `json:"status"`
	}
	json.Unmarshal(w.Body.Bytes(), &answer)
	if w.Code != http.StatusOK || answer.Status != "starting" {
		t.Fatalf("ensure of a starting Bunker: HTTP %d %s", w.Code, w.Body.String())
	}
	if connects := stub.CallsOf("Connect"); len(connects) != 0 || stub.Starts(account) != 1 {
		t.Errorf("ensure waited for the Bunker (%d connects) or did not start it (%d starts)", len(connects), stub.Starts(account))
	}

	stub.Set(bunkerstub.Unavailable)
	w = postRoute(h, "/v1/bunker/ensure", in, "alice")
	if e := refusalOf(w); w.Code != http.StatusServiceUnavailable || e.Code != "BUNKER_UNAVAILABLE" || e.Action != api.ActionRetry {
		t.Fatalf("ensure of an unreachable Bunker: HTTP %d %s", w.Code, w.Body.String())
	}
}

// Starting fresh reaches no Bunker: the control plane's wipe retires the
// account's Bunker and the keys it kept.
func TestStartingFreshReachesNoBunker(t *testing.T) {
	h, rows, _ := testChatHarness(t, nil)
	stub := useBunker(h)
	var bunkerCalls atomic.Int32
	rows.cp.CaptureHeaders = func(r *http.Request) {
		if strings.HasPrefix(r.URL.Path, controlplane.ChatBunkerPath) {
			bunkerCalls.Add(1)
		}
	}
	if w := postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(randomKey()), "if_match": "*", "created_via": "start_fresh", "idempotency_key": "alice"}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("start fresh: HTTP %d %s", w.Code, w.Body.String())
	}
	if calls := stub.Calls(); len(calls) != 0 || bunkerCalls.Load() != 0 {
		t.Errorf("starting fresh reached a Bunker: %+v, %d control plane calls", calls, bunkerCalls.Load())
	}
}

// A chat whose turns reach the Bunker keeps its attachments in object
// storage like any other, so it shares as any chat does: the link opens the
// conversation and its files, and sharing reaches no Bunker.
func TestABunkerChatSharesLikeAnyOtherChat(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	stub := useBunker(h)
	shares := fakeShares(t, h)
	w := uploadRoute(h, "/v1/attachments/upload", "notes.txt", []byte("the notes"), map[string]string{"key": keyBase64(key)}, "alice")
	var uploaded struct {
		Attachment map[string]any `json:"attachment"`
	}
	json.Unmarshal(w.Body.Bytes(), &uploaded)
	in := bunkerTurn(key, testBunkerKeys(15))
	in["attachments"] = []any{uploaded.Attachment}
	finishedRun(t, h, "/v1/threads/turn", in)
	id := api.Str(in["threadId"])

	link := postRoute(h, "/v1/threads/share", api.Object{"key": keyBase64(key), "threadId": id}, "alice")
	if _, count := shares.uploaded(id); link.Code != http.StatusOK || count != 1 {
		t.Fatalf("share of a chat whose replies reach the Bunker: HTTP %d %s after %d uploads", link.Code, link.Body.String(), count)
	}
	_, fragment, _ := strings.Cut(api.Str(api.Obj(api.Parsed(link.Body.Bytes()))["url"]), "#")
	var opened domain.SharedThread
	if w := postRoute(h, "/v1/shares/open", api.Object{"shareId": id, "fragment": fragment}, ""); w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &opened) != nil || len(opened.Messages) == 0 || len(opened.Messages[0].Attachments) != 1 {
		t.Fatalf("open the chat's share: HTTP %d %s", w.Code, w.Body.String())
	}
	a := opened.Messages[0].Attachments[0]
	if download := postRoute(h, "/v1/attachments/get-public", api.Object{"id": a.Original.ID, "attKey": a.Original.AttKey, "original": true}, ""); download.Code != http.StatusOK || download.Body.String() != "the notes" {
		t.Fatalf("the shared file: HTTP %d %s", download.Code, download.Body.String())
	}
	if calls := stub.Calls(); len(calls) != 0 {
		t.Errorf("a turn that used no Bunker tool, and its share, reached a Bunker: %+v", calls)
	}
}

// Keys sealed under a content key the account has moved off do not create
// its Bunker: the control plane refuses them as it refuses a sync write's,
// and the client is told to unlock the current key.
func TestEnsureUnderAStaleContentKeyCreatesNoBunker(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	useControlplaneBunker(t, h)
	rows.cp.Mu.Lock()
	rows.cp.CurrentKeyID = strings.Repeat("0", 32)
	rows.cp.Mu.Unlock()
	w := postRoute(h, "/v1/bunker/ensure", api.Object{"key": keyBase64(key), "bunkerKeys": bunkerKeysOf(testBunkerKeys(40))}, "alice")
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), `"KEY_MISMATCH"`) {
		t.Fatalf("ensure under a stale key: HTTP %d %s", w.Code, w.Body.String())
	}
	if chatBunkerOf(rows.cp, "alice") != nil {
		t.Fatal("a Bunker was created with keys sealed under a stale key")
	}
}

// The harness boots with Bunkers off unless BUNKER_ENABLED says true, and
// refuses to boot with a value it cannot read, rather than guess.
func TestBootBunkerReadsItsConfiguration(t *testing.T) {
	for name, tc := range map[string]struct {
		env    map[string]string
		ok, on bool
	}{
		"unset":                          {map[string]string{}, true, false},
		"false":                          {map[string]string{"BUNKER_ENABLED": "false"}, true, false},
		"true":                           {map[string]string{"BUNKER_ENABLED": "true"}, true, true},
		"1, which reads as true":         {map[string]string{"BUNKER_ENABLED": "1"}, true, true},
		"a value neither true nor false": {map[string]string{"BUNKER_ENABLED": "yes"}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			h, _, _ := testChatHarness(t, nil)
			err := h.bootBunker(func(name string) string { return tc.env[name] })
			if (err == nil) != tc.ok || (h.bunker != nil) != tc.on || (h.engine.Bunker != nil) != tc.on {
				t.Fatalf("boot: %v, offering Bunkers %v, its engine %v", err, h.bunker != nil, h.engine.Bunker != nil)
			}
		})
	}
}
