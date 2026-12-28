package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// useBunker has a test harness offer Bunkers through an in-memory stub, as
// BUNKER_ENABLED does with the real client.
func useBunker(h *harness) *bunkerstub.Stub {
	stub := bunkerstub.New()
	h.offerBunker(stub)
	return stub
}

func seedBunker(t *testing.T, h *harness, key auth.ContentKey, stub *bunkerstub.Stub) {
	t.Helper()
	p := &auth.Principal{ID: "alice"}
	session, err := h.store.ConnectBunker(t.Context(), p, key, stub, bunker.Caller{Account: store.CallerOf(p)})
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	stub.ResetCalls()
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

func bunkerTurn(key auth.ContentKey) api.Object {
	in := sendInput(key)
	in["bunker"] = true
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
		if session.Features["bunkerManagedKeys"] != session.Features["bunker"] || session.Features["bunkerSteer"] != session.Features["bunker"] {
			t.Fatal("the Bunker, its managed keys, and live steering were offered to different callers")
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
	w := postRoute(on, "/v1/session", api.Object{}, "alice")
	var session sessionView
	if err := json.Unmarshal(w.Body.Bytes(), &session); err != nil {
		t.Fatal(err)
	}
	if session.Bunker == nil {
		t.Fatal("signed-in Bunker session omitted bunker config")
	}
	if session.Bunker.RunTimeoutSeconds != int(engine.RunTimeout/time.Second) ||
		session.Bunker.CommandTimeoutSeconds != int(bunker.CommandTimeout/time.Second) ||
		session.Bunker.MaxFileBytes != engine.MaxCopiedFile ||
		session.Bunker.MaxExportBytes != engine.MaxBunkerExport ||
		session.Bunker.DedicatedURL != dedicatedBunkerURL {
		t.Fatalf("unexpected session bunker config: %+v", session.Bunker)
	}
	if session.Bunker.MaxFileBytes != 50<<20 {
		t.Fatalf("expected 50 MiB Bunker file limit, got %d", session.Bunker.MaxFileBytes)
	}
	wOff := postRoute(off, "/v1/session", api.Object{}, "alice")
	var offSession sessionView
	if err := json.Unmarshal(wOff.Body.Bytes(), &offSession); err != nil {
		t.Fatal(err)
	}
	if offSession.Bunker != nil {
		t.Fatalf("session without Bunkers still announced bunker config: %+v", offSession.Bunker)
	}
}

type simultaneousBunkerStarts struct {
	*bunkerstub.Stub
	read sync.WaitGroup
}

func (s *simultaneousBunkerStarts) StoredKeys(ctx context.Context, caller bunker.Caller) (*bunker.KeyRecord, error) {
	kept, err := s.Stub.StoredKeys(ctx, caller)
	if kept == nil {
		s.read.Done()
		s.read.Wait()
	}
	return kept, err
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
			session, err := h.store.ConnectBunker(t.Context(), p, key, stub, caller)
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

type createDuringCleanup struct {
	*bunkerstub.Stub
	create func()
}

func (b createDuringCleanup) StoredKeys(ctx context.Context, caller bunker.Caller) (*bunker.KeyRecord, error) {
	b.create()
	return b.Stub.StoredKeys(ctx, caller)
}

func TestBulkCleanupWithExecutionDisabledKeepsNewChats(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	stub := bunkerstub.New()
	seedBunker(t, h, key, stub)
	first := bunkerChats(t, rows, stub, 1)[0]
	second := chatIDs(2)[1]
	h.bunkerCleanup = createDuringCleanup{stub, func() {
		storedThread(rows, "alice", second)
		if err := stub.Put(aliceAccount, second, "saved.txt", []byte("new chat"), nil); err != nil {
			t.Fatal(err)
		}
	}}
	w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key)}, "alice")
	ids := storedIDs(rows, &auth.Principal{ID: "alice"}, "chat")
	if w.Code != http.StatusOK || len(ids) != 1 || ids[0] != second || stub.Files(aliceAccount, first) != nil || string(stub.Files(aliceAccount, second)["saved.txt"]) != "new chat" {
		t.Fatalf("bulk delete: HTTP %d, chats %v, directories %v", w.Code, ids, stub.Chats(aliceAccount))
	}
}

func TestManagedBunkerKeysFollowTheAccountAcrossRuns(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	in := bunkerTurn(key)
	finishedRun(t, h, "/v1/threads/turn", in)
	if len(stub.Calls()) != 0 {
		t.Fatal("a reply without a tool call reached the Bunker")
	}
	id := api.Str(in["threadId"])
	for _, call := range []string{"first", "resumed"} {
		model.next(remoteBashCall(0, call, "ls", "Listing files"))
		next := bunkerTurnOf(key, id)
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
	remove := api.Object{"id": id, "key": keyBase64(key), "bunker": true}
	stub.Set(bunkerstub.Unavailable)
	w := postRoute(h, "/v1/threads/delete", remove, "alice")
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
		"/v1/threads/delete":     {"id": id, "key": keyBase64(key)},
		"/v1/threads/delete-all": {"key": keyBase64(key)},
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

func TestDeferredBunkerDeletionDoesNotStartCompute(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	stub := bunkerstub.New()
	seedBunker(t, h, key, stub)
	useControlplaneBunker(t, h)
	ids := chatIDs(3)
	for _, id := range ids {
		in := sendInput(key)
		in["threadId"] = id
		finishedRun(t, h, "/v1/threads/turn", in)
	}
	cb := rows.cp.ChatBunkers
	cb.Mu.Lock()
	cb.Bunkers["alice"] = &cpstub.ChatBunker{
		ID: "workspace", Status: "stopped", DeferredCleanup: true, OwnerPublicKey: stub.OwnerKey("alice"), SealedKeys: stub.Sealed("alice"),
	}
	cb.Subscribed = func(string, string) bool { return false }
	cb.Mu.Unlock()
	remove := func(id string, k auth.ContentKey, revision string) *httptest.ResponseRecorder {
		body := api.Object{"key": keyBase64(k), "id": id}
		if revision != "" {
			body["revision"] = revision
		}
		return postRoute(h, "/v1/threads/delete", body, "alice")
	}
	if w := remove(ids[0], randomKey(), ""); errorCode(w) != "KEY_MISMATCH" {
		t.Fatalf("wrong content key: %s", w.Body.String())
	}
	if w := remove(ids[1], key, "999"); errorCode(w) != "REVISION_CONFLICT" {
		t.Fatalf("stale transfer: %s", w.Body.String())
	}
	if got := chatBunkerOf(rows.cp, "alice"); len(got.Deletions) != 0 {
		t.Fatal("refused requests queued cleanup")
	}
	for range 2 {
		if w := remove(ids[0], key, ""); w.Code != http.StatusOK {
			t.Fatalf("delete: %s", w.Body.String())
		}
	}
	rows.cp.Mu.Lock()
	removed := rows.cp.Blobs[cpstub.Key("chat", ids[0])] == nil
	kept := rows.cp.Blobs[cpstub.Key("chat", ids[1])]
	rows.cp.Mu.Unlock()
	if !removed || kept == nil {
		t.Fatal("the wrong chat was removed")
	}
	if w := remove(ids[1], key, cpstub.FormatETag(kept.ETag)); w.Code != http.StatusOK {
		t.Fatalf("transfer: %s", w.Body.String())
	}
	if w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key)}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("bulk delete: %s", w.Body.String())
	}
	got := chatBunkerOf(rows.cp, "alice")
	if got.Starts != 0 || got.Status != "stopped" || len(got.Deletions) != len(ids) {
		t.Fatalf("starts=%d status=%s deletions=%v", got.Starts, got.Status, got.Deletions)
	}
	for i, d := range got.Deletions {
		if d.ChatID != ids[i] {
			t.Fatalf("deletion %d targeted %s", i, d.ChatID)
		}
	}
}

func TestUnsubscribedBulkDeleteDecommissionsTheBunkerWithoutStartingCompute(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	stub := bunkerstub.New()
	seedBunker(t, h, key, stub)
	useControlplaneBunker(t, h)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	ids := chatIDs(3)
	for _, id := range ids[:2] {
		storedThread(rows, "alice", id)
	}
	project := "proj"
	projRow := rows.rows[rowMapKey(p, "chat", ids[0])]
	projRow.Project, projRow.ProjectSet = &project, true
	rows.rows[rowMapKey(p, "chat", ids[0])] = projRow
	if _, err := h.store.Controlplane.EnsureChatBunker(t.Context(), store.CallerOf(p), "", controlplane.EnsureChatBunkerRequest{
		OwnerPublicKey: stub.OwnerKey("alice"),
		SealedKeys:     stub.Sealed("alice"),
		KeyID:          keyIDOf(key),
	}); err != nil {
		t.Fatal(err)
	}
	rows.cp.ChatBunkers.Mu.Lock()
	rows.cp.ChatBunkers.Bunkers["alice"].Status = "stopped"
	startsBefore := rows.cp.ChatBunkers.Bunkers["alice"].Starts
	rows.cp.ChatBunkers.Subscribed = func(string, string) bool { return false }
	rows.cp.ChatBunkers.Mu.Unlock()

	postSessionOnly := func(path string, body api.Object) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(api.Raw(body)))
		r.Header.Set("Authorization", "Bearer clerk-alice")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		return w
	}

	if w := postSessionOnly("/v1/threads/delete", api.Object{"id": ids[0], "key": keyBase64(key)}); w.Code != http.StatusServiceUnavailable || refusalOf(w).Code != "BUNKER_UNAVAILABLE" {
		t.Fatalf("single delete while unsubscribed: HTTP %d %s", w.Code, w.Body.String())
	}
	wrongKey := randomKey()
	if w := postSessionOnly("/v1/threads/delete-all", api.Object{"key": keyBase64(wrongKey)}); w.Code != http.StatusConflict || refusalOf(w).Code != "KEY_MISMATCH" {
		t.Fatalf("bulk delete with wrong content key: HTTP %d %s", w.Code, w.Body.String())
	}
	if w := postSessionOnly("/v1/threads/delete-all", api.Object{"key": keyBase64(key), "projectId": project}); w.Code != http.StatusServiceUnavailable || refusalOf(w).Code != "BUNKER_UNAVAILABLE" {
		t.Fatalf("project-scoped bulk delete while unsubscribed: HTTP %d %s", w.Code, w.Body.String())
	}

	// A chat stored after the initial snapshot aborts decommissioning so its
	// workspace cannot be wiped alongside the snapshot.
	var injected sync.Once
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(r *http.Request) {
		if r.URL.Path == controlplane.ChatBunkerPath+"/ensure" {
			injected.Do(func() { storedThread(rows, "alice", ids[2]) })
		}
	}
	rows.cp.Mu.Unlock()
	if w := postSessionOnly("/v1/threads/delete-all", api.Object{"key": keyBase64(key)}); w.Code != http.StatusServiceUnavailable || refusalOf(w).Code != "BUNKER_UNAVAILABLE" {
		t.Fatalf("delete-all racing a newly stored chat: HTTP %d %s", w.Code, w.Body.String())
	}
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = nil
	rows.cp.Mu.Unlock()
	if got := chatBunkerOf(rows.cp, "alice"); got == nil || got.TornDown || got.Starts != startsBefore || len(storedIDs(rows, p, "chat")) != 3 {
		t.Fatalf("Bunker or chats changed before clean full delete-all: %+v", got)
	}

	if w := postSessionOnly("/v1/threads/delete-all", api.Object{"key": keyBase64(key), "projectId": ""}); w.Code != http.StatusOK || len(storedIDs(rows, p, "chat")) != 0 {
		t.Fatalf("full delete-all with empty projectId while unsubscribed: HTTP %d %s", w.Code, w.Body.String())
	}
	if got := chatBunkerOf(rows.cp, "alice"); got == nil || !got.TornDown || got.SealedKeys != nil || got.Starts != startsBefore {
		t.Fatalf("expected decommissioned Bunker without new starts, got %+v", got)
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
	in := bunkerTurn(key)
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
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice", InferenceKey: auth.Secret(chatTokenOf("alice"))}
	caller := bunker.Caller{Account: store.CallerOf(p), ChatToken: bunker.HeldToken(p.InferenceKey)}
	if _, err := h.store.ConnectBunker(t.Context(), p, key, h.bunker, caller); err == nil || api.AsError(err).Code != "KEY_MISMATCH" {
		t.Fatalf("a stale content key got %v", err)
	}
	if chatBunkerOf(rows.cp, "alice") != nil {
		t.Fatal("a Bunker was created with keys sealed under a stale key")
	}
}

func TestBunkerShareContainsOnlySummariesAndDeliveredFiles(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	in := bunkerTurn(key)
	id := api.Str(in["threadId"])
	const script = "process private/input.csv"
	const output = "intermediate values"
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		return bunker.Result{Stdout: []byte(output)}, stub.Put(c.Account, c.ChatID, "private/totals.csv", []byte("total\n19\n"), nil)
	}
	args := string(api.Raw(api.Object{"script": script, "summary": "Calculating totals"})) + "Trailing prose."
	model.next(toolCallChunk(0, "sum", domain.RemoteBashTool, args), exportCall(0, "out", "private/totals.csv"))
	finishedRun(t, h, "/v1/threads/turn", in)
	fakeShares(t, h)
	link := postRoute(h, "/v1/threads/share", api.Object{"key": keyBase64(key), "threadId": id}, "alice")
	_, fragment, ok := strings.Cut(api.Str(api.Obj(api.Parsed(link.Body.Bytes()))["url"]), "#")
	if link.Code != http.StatusOK || !ok {
		t.Fatalf("share: HTTP %d", link.Code)
	}
	opened := postRoute(h, "/v1/shares/open", api.Object{"shareId": id, "fragment": fragment}, "")
	var shared domain.SharedThread
	if opened.Code != http.StatusOK || json.Unmarshal(opened.Body.Bytes(), &shared) != nil || len(shared.Messages) != 2 {
		t.Fatalf("opening share: HTTP %d", opened.Code)
	}
	reply := shared.Messages[1]
	if len(reply.Attachments) != 1 || reply.Attachments[0].FileName != "totals.csv" || len(reply.Timeline) != 3 {
		t.Fatalf("shared reply: %+v", reply)
	}
	for i, summary := range []string{"Calculating totals", "Sharing the file"} {
		block := reply.Timeline[i]
		if block.Arguments != string(api.Raw(api.Object{"summary": summary})) || len(block.Result) != 0 || len(block.Metadata) != 0 {
			t.Errorf("shared step %d: %+v", i, block)
		}
	}
	owner := storedChat(t, rows, key, id).Messages[1].Timeline[0]
	if !strings.Contains(owner.Arguments, script) || !strings.Contains(string(owner.Result), output) || strings.Contains(opened.Body.String(), "private/") || strings.Contains(opened.Body.String(), output) {
		t.Error("the command and output must remain exclusive to the owner's transcript")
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
			if (err == nil) != tc.ok || (h.bunker != nil) != tc.on || (h.engine.Bunker != nil) != tc.on || (h.bunkerCleanup != nil) != tc.ok {
				t.Fatalf("boot: %v, offering Bunkers %v, its engine %v", err, h.bunker != nil, h.engine.Bunker != nil)
			}
		})
	}
}
