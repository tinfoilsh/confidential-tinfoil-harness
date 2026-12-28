package server

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// workspaceTokenOf is a chat token user's client minted for org's workspace.
func workspaceTokenOf(user, org string) string {
	return mintChatToken(user, func(_ map[string]any, claims jwt.MapClaims) { claims["org"] = org })
}

// inWorkspace sends r as user in org's workspace, with the chat token its
// client minted for it, or as signIn does in the personal workspace when org
// is empty.
func inWorkspace(r *http.Request, user, org string) {
	signIn(r, user)
	if org != "" {
		r.Header.Set(auth.WorkspaceHeader, org)
		r.Header.Set(auth.InferenceKeyHeader, workspaceTokenOf(user, org))
	}
}

// workspaceRoute is postRoute in org's workspace.
func workspaceRoute(h *harness, path string, in api.Object, user, org string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(api.Raw(in)))
	inWorkspace(r, user, org)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, r)
	return w
}

// keptAtControlplane has the harness keep its rows at the control plane, as
// it stores them, rather than in memory.
func keptAtControlplane(h *harness) {
	h.store.Rows = &store.Rows{Controlplane: h.store.Controlplane, Buckets: h.store.Buckets}
}

// listedIDs are the chats a list of user's in org's workspace names.
func listedIDs(t *testing.T, h *harness, key auth.ContentKey, user, org string) []string {
	t.Helper()
	w := workspaceRoute(h, "/v1/threads/list", api.Object{"key": keyBase64(key)}, user, org)
	var page struct {
		Threads []domain.ThreadSummary `json:"threads"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil {
		t.Fatalf("list in %q: HTTP %d %s", org, w.Code, w.Body.String())
	}
	ids := []string{}
	for _, thread := range page.Threads {
		ids = append(ids, thread.ID)
	}
	return ids
}

// refusalOf is the error a refused request was answered with.
func refusalOf(w *httptest.ResponseRecorder) api.Error {
	var refused struct {
		Error api.Error `json:"error"`
	}
	json.Unmarshal(w.Body.Bytes(), &refused)
	return refused.Error
}

// A session names the organization whose workspace it serves, and the
// personal workspace's names none, so a client knows which account the
// harness serves before it shows any of its data. The user is the person
// either way.
func TestASessionNamesTheWorkspaceItServes(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	longest := "org_" + strings.Repeat("B", 60)
	for _, org := range []string{"", "org_b", longest} {
		w := workspaceRoute(h, "/v1/session", api.Object{}, "alice", org)
		var session struct {
			User map[string]any `json:"user"`
		}
		json.Unmarshal(w.Body.Bytes(), &session)
		named, ok := session.User["org"]
		if w.Code != http.StatusOK || session.User["id"] != "alice" || ok != (org != "") || ok && named != org {
			t.Fatalf("a session in %q: HTTP %d %s", org, w.Code, w.Body.String())
		}
	}
}

// A workspace is one organization, named by its Clerk id, of a signed-in
// caller. Anything else would act in another workspace or in none, so it is
// refused before the body is read, on a route a signed-out caller may use or
// not.
func TestAWorkspaceIsOneOrganizationOfASignedInCaller(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	for name, tc := range map[string]struct {
		path, bearer string
		values       []string
	}{
		"not an organization":         {"/v1/session", "clerk-alice", []string{"user_b"}},
		"an organization without id":  {"/v1/session", "clerk-alice", []string{"org_"}},
		"an id with other characters": {"/v1/session", "clerk-alice", []string{"org_b/c"}},
		"an id too long":              {"/v1/session", "clerk-alice", []string{"org_" + strings.Repeat("b", 61)}},
		"two organizations":           {"/v1/session", "clerk-alice", []string{"org_b", "org_c"}},
		"a free key's":                {"/v1/session", "free_anonymous-key", []string{"org_b"}},
		"an API key's":                {"/v1/threads/list", testAPIKey, []string{"org_b"}},
	} {
		body := &watchedBody{}
		r := httptest.NewRequest(http.MethodPost, tc.path, body)
		r.Header.Set("Authorization", "Bearer "+tc.bearer)
		for _, value := range tc.values {
			r.Header.Add(auth.WorkspaceHeader, value)
		}
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		if refused := refusalOf(w); w.Code != http.StatusBadRequest || refused.Code != "BAD_REQUEST" || body.read.Load() {
			t.Fatalf("%s: HTTP %d %s, body read: %v", name, w.Code, w.Body.String(), body.read.Load())
		}
	}
}

// A workspace's turn carries the chat token minted for that workspace. A
// client never falls back to its free key or its personal token there, and
// a workspace's token is not the personal workspace's, so each is refused
// before a model is asked, as access the client mints again.
func TestAWorkspaceTurnCarriesItsOwnChatToken(t *testing.T) {
	var modelCalls atomic.Int32
	h, _, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		modelCalls.Add(1)
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n")
	})
	turn := func(org, credential string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/threads/turn", bytes.NewReader(api.Raw(sendInput(key))))
		inWorkspace(r, "alice", org)
		r.Header.Set(auth.InferenceKeyHeader, credential)
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		return w
	}
	for name, tc := range map[string]struct{ org, credential string }{
		"the personal token in a workspace":             {"org_b", chatTokenOf("alice")},
		"another workspace's token":                     {"org_b", workspaceTokenOf("alice", "org_c")},
		"a free key in a workspace":                     {"org_b", "free_anonymous-key"},
		"a workspace's token in the personal workspace": {"", workspaceTokenOf("alice", "org_b")},
	} {
		if w := turn(tc.org, tc.credential); w.Code != http.StatusUnauthorized || refusalOf(w).Code != "CREDENTIAL_REQUIRED" || modelCalls.Load() != 0 {
			t.Fatalf("%s: HTTP %d %s after %d model calls", name, w.Code, w.Body.String(), modelCalls.Load())
		}
	}
	if events := eventsIn(t, turn("org_b", workspaceTokenOf("alice", "org_b"))); events[len(events)-1].Type != "RUN_FINISHED" {
		t.Fatalf("the workspace's own token was refused: %+v", events[len(events)-1])
	}
}

// A run belongs to the workspace it started in: its user, in another
// workspace, does not reach it.
func TestARunIsReachedOnlyFromItsWorkspace(t *testing.T) {
	model, release := heldModel()
	h, _, key := testChatHarness(t, model)
	t.Cleanup(release)
	token := workspaceTokenOf("alice", "org_b")
	p := &auth.Principal{ID: "alice", Org: "org_b", JWT: "clerk-alice", InferenceKey: auth.Secret(token)}
	run, err := h.engine.AcceptTurn(context.Background(), p, auth.Credential{Key: auth.Secret(token), Expires: api.Now().Add(time.Hour), FirstParty: true}, key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	followFrom := func(org string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/threads/follow", bytes.NewReader(api.Raw(api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID})))
		inWorkspace(r, "alice", org)
		return replayOf(h, r)
	}
	for _, org := range []string{"", "org_c"} {
		if w := followFrom(org); w.Code != http.StatusNotFound {
			t.Fatalf("the run was followed from workspace %q: HTTP %d", org, w.Code)
		}
	}
	if events := eventsIn(t, followFrom("org_b")); events[0].RunID != run.Log.ID {
		t.Fatalf("following the run from its workspace replayed %+v", events[0])
	}
}

// A workspace's run has its chat token renewed for that workspace, as its
// user: a token renewed for another workspace is not carried, and a renewal
// the control plane refuses because the seat is gone ends the run with
// SEAT_REQUIRED, whose client leaves the workspace.
func TestAWorkspaceRunRenewsItsTokenForItsWorkspace(t *testing.T) {
	for name, tc := range map[string]struct {
		renewed      string
		refused      *controlplane.Error
		code, action string
	}{
		"renewed for the workspace":          {renewed: tradedTokenOf(workspaceTokenOf("alice", "org_b"))},
		"renewed for the personal workspace": {renewed: issuedChatToken("alice", nil), code: "UPSTREAM_REFUSED", action: api.ActionRetry},
		"refused for the seat":               {refused: &controlplane.Error{StatusCode: http.StatusPaymentRequired, Code: controlplane.StatusChatSeatRequired}, code: "SEAT_REQUIRED", action: api.ActionStop},
	} {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			var presented []string
			h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				presented = append(presented, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
				mu.Unlock()
				io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
			})
			expired := mintChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) {
				claims["org"], claims["exp"] = "org_b", time.Now().Add(-10*time.Second).Unix()
			})
			// The client's token is traded for one that has expired too, as
			// a queued turn's has when it starts, which the run renews.
			traded := issuedChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) {
				claims["org"], claims["exp"] = "org_b", time.Now().Add(-10*time.Second).Unix()
			})
			var calls atomic.Int32
			asked := renewing(rows, func() (string, *controlplane.Error) {
				if calls.Add(1) == 1 {
					return traded, nil
				}
				return tc.renewed, tc.refused
			})
			r := httptest.NewRequest(http.MethodPost, "/v1/threads/turn", bytes.NewReader(api.Raw(sendInput(key))))
			inWorkspace(r, "alice", "org_b")
			r.Header.Set(auth.InferenceKeyHeader, expired)
			w := httptest.NewRecorder()
			h.routes().ServeHTTP(w, r)
			events := eventsIn(t, w)
			if got := asked(); !reflect.DeepEqual(got, []renewal{{"alice", expired}, {"alice", traded}}) {
				t.Fatalf("the control plane was asked for %+v", got)
			}
			last := events[len(events)-1]
			mu.Lock()
			defer mu.Unlock()
			if tc.code == "" && (last.Type != "RUN_FINISHED" || !reflect.DeepEqual(presented, []string{tc.renewed})) {
				t.Fatalf("the run ended with %+v after the model saw %d tokens", last, len(presented))
			}
			if tc.code != "" && (last.Type != "RUN_ERROR" || last.Code != tc.code || last.Action != tc.action || len(presented) != 0) {
				t.Fatalf("the run ended with %+v after the model saw %d tokens", last, len(presented))
			}
		})
	}
}

// A workspace's chats are its chat account's at the control plane, which
// every call for it names by the person and the organization, apart from
// the calls that act for the person in every workspace; the personal
// workspace's calls name no organization, as they always have. Neither
// workspace lists the other's chats.
func TestTheControlPlaneKeepsEachWorkspaceAsAnAccountOfItsOwn(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", true)
	type call struct{ method, path, user, org string }
	var mu sync.Mutex
	phase, calls := "", map[string][]call{}
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls[phase] = append(calls[phase], call{r.Method, r.URL.Path, r.Header.Get(controlplane.HeaderClerkUserID), r.Header.Get(controlplane.HeaderClerkOrgID)})
	}
	rows.cp.Mu.Unlock()
	forThePerson := []string{controlplane.ChatTokenPath, controlplane.SafeguardFlagsPath, controlplane.NotifyImportOutcomePath}
	for _, org := range []string{"", "org_b"} {
		mu.Lock()
		phase = org
		mu.Unlock()
		chat := eventsIn(t, workspaceRoute(h, "/v1/threads/turn", sendInput(key), "alice", org))[0].ThreadID
		if listed := listedIDs(t, h, key, "alice", org); !reflect.DeepEqual(listed, []string{chat}) {
			t.Fatalf("the workspace %q lists %v, want only %s", org, listed, chat)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, org := range []string{"", "org_b"} {
		if len(calls[org]) == 0 {
			t.Fatalf("the workspace %q made no control plane call", org)
		}
		for _, c := range calls[org] {
			named := org
			if !strings.HasPrefix(c.path, "/api/sync/") || slices.Contains(forThePerson, c.path) {
				named = ""
			}
			if c.user != "alice" || c.org != named {
				t.Errorf("in the workspace %q, %s %s named %q in %q, want %q", org, c.method, c.path, c.user, c.org, named)
			}
		}
	}
}

// A workspace whose seat is gone is refused as the control plane refuses
// it, with a code its client leaves the workspace on, whether it lists its
// chats or takes a turn in one.
func TestAWorkspaceWithoutAnActiveSeatIsRefused(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", false)
	for path, in := range map[string]api.Object{"/v1/threads/list": {"key": keyBase64(key)}, "/v1/threads/turn": sendInput(key)} {
		w := workspaceRoute(h, path, in, "alice", "org_b")
		refused := refusalOf(w)
		if w.Code == http.StatusOK {
			events := eventsIn(t, w)
			last := events[len(events)-1]
			refused = api.Error{Code: last.Code, Action: last.Action}
		}
		if refused.Code != "SEAT_REQUIRED" || refused.Action != api.ActionStop {
			t.Fatalf("%s without a seat: HTTP %d %s", path, w.Code, w.Body.String())
		}
	}
}

// A deep research counts against the account it runs in, so the hour a
// person's own research started does not hold back their workspace's.
func TestAResearchCountsAgainstItsWorkspace(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(
		contentChunk("Plan: count the lighthouses.")+toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		contentChunk("Found the count."),
		contentChunk(" Covered."),
		contentChunk("Maine has 65 lighthouses [Lighthouses of maine](https://lights.test/maine)."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	rows.cp.Seat("alice", "org_b", true)
	started := time.Now().Add(-10 * time.Minute).UTC().Truncate(time.Second)
	rows.cp.Mu.Lock()
	rows.cp.ResearchStarts["alice"] = []time.Time{started}
	rows.cp.Mu.Unlock()
	if w := workspaceRoute(h, "/v1/threads/turn", researchInput(key), "alice", ""); refusalOf(w).Code != "RESEARCH_LIMIT_REACHED" {
		t.Fatalf("a personal research within the hour: HTTP %d %s", w.Code, w.Body.String())
	}
	events := eventsIn(t, workspaceRoute(h, "/v1/threads/turn", researchInput(key), "alice", "org_b"))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("the workspace's research ended with %+v", last)
	}
	workspace := rows.cp.Workspace("alice", "org_b")
	workspace.Mu.Lock()
	_, counted := workspace.ResearchStarts[auth.ChatWorkspaceAccountID("alice", "org_b")]
	workspace.Mu.Unlock()
	if personal, _ := researchStarted(rows); !counted || !personal.Equal(started) {
		t.Fatalf("the workspace's research was counted: %v; the person's own last research is %v", counted, personal)
	}
}

// An attachment older clients stored in the control plane itself is the
// person's own, which only their personal workspace reads, even through a
// workspace chat that names it.
func TestALegacyAttachmentIsReadOnlyInThePersonalWorkspace(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	rows.cp.Seat("alice", "org_b", true)
	legacyKey := bytes.Repeat([]byte{7}, 32)
	block, _ := aes.NewCipher(legacyKey)
	gcm, _ := cipher.NewGCM(block)
	nonce := bytes.Repeat([]byte{1}, gcm.NonceSize())
	rows.cp.Mu.Lock()
	rows.cp.LegacyAttachments = map[string][]byte{"legacy-1": append(nonce, gcm.Seal(nil, nonce, []byte("old photo"), nil)...)}
	rows.cp.Mu.Unlock()
	storedThread(rows, "alice", "chat-1", api.Object{"id": "legacy-1", "type": "image", "fileName": "photo.png", "key": base64.StdEncoding.EncodeToString(legacyKey)})
	rows.rows[rowMapKey(&auth.Principal{ID: "alice", Org: "org_b"}, "chat", "chat-1")] = rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat-1")]
	get := api.Object{"key": keyBase64(key), "id": "legacy-1", "threadId": "chat-1"}
	if w := workspaceRoute(h, "/v1/attachments/get", get, "alice", "org_b"); w.Code != http.StatusNotFound {
		t.Fatalf("a workspace read the person's legacy attachment: HTTP %d %q", w.Code, w.Body.String())
	}
	if w := workspaceRoute(h, "/v1/attachments/get", get, "alice", ""); w.Code != http.StatusOK || w.Body.String() != "old photo" {
		t.Fatalf("the personal workspace read its legacy attachment as HTTP %d %q", w.Code, w.Body.String())
	}
}

// A workspace's rows are sealed to its chat account, so a row served from
// another account is not opened there, even under the same content key.
func TestAWorkspacesRowsAreSealedToItsAccount(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", true)
	id := eventsIn(t, workspaceRoute(h, "/v1/threads/turn", sendInput(key), "alice", "org_b"))[0].ThreadID
	workspace := rows.cp.Workspace("alice", "org_b")
	workspace.Mu.Lock()
	sealed := *workspace.Blobs[cpstub.Key("chat", id)]
	workspace.Mu.Unlock()
	rows.cp.SetBlob("chat", id, sealed)
	get := api.Object{"key": keyBase64(key), "id": id}
	if w := workspaceRoute(h, "/v1/threads/get", get, "alice", "org_b"); w.Code != http.StatusOK {
		t.Fatalf("the workspace's chat: HTTP %d %s", w.Code, w.Body.String())
	}
	if w := workspaceRoute(h, "/v1/threads/get", get, "alice", ""); refusalOf(w).Code != "UPSTREAM_REFUSED" {
		t.Fatalf("the personal workspace read the workspace's row: HTTP %d %s", w.Code, w.Body.String())
	}
}

// The same upload stored in a workspace and in the personal workspace is
// two attachments, each under its own account's tenant in buckets, and a
// workspace reads its own back.
func TestAWorkspacesAttachmentsAreItsAccounts(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	rows.cp.Seat("alice", "org_b", true)
	photo := uploadedPhoto(h)
	thread := domain.RowID()
	stored := map[string]domain.Attachment{}
	for _, org := range []string{"", "org_b"} {
		in := photoTurn(key, photo)
		in["threadId"] = thread
		eventsIn(t, workspaceRoute(h, "/v1/threads/turn", in, "alice", org))
		row, err := rows.Load(context.Background(), &auth.Principal{ID: "alice", Org: org}, key, "chat", thread)
		if err != nil {
			t.Fatal(err)
		}
		stored[org] = mustRead(domain.ReadThreadRow(row)).Messages[0].Attachments[0]
	}
	tenant := func(a domain.Attachment) string {
		item, _ := rows.bk.Item(a.ID)
		return item.Tenant
	}
	personal, workspace := stored[""], stored["org_b"]
	if personal.ID == workspace.ID || tenant(personal) != "user-alice" || tenant(workspace) != "user-"+auth.ChatWorkspaceAccountID("alice", "org_b") {
		t.Fatalf("the personal attachment is %s under %q, the workspace's %s under %q", personal.ID, tenant(personal), workspace.ID, tenant(workspace))
	}
	w := workspaceRoute(h, "/v1/attachments/get", api.Object{"key": keyBase64(key), "id": workspace.ID, "threadId": thread}, "alice", "org_b")
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), attachmentBytes(t, rows, workspace)) {
		t.Fatalf("the workspace's attachment read back as HTTP %d", w.Code)
	}
}

// A workspace's chats are searched in an index of its own, which buckets
// holds under the workspace's account, apart from the person's own.
func TestAWorkspaceSearchesAnIndexOfItsOwn(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	stored := &store.Rows{Controlplane: h.store.Controlplane, Buckets: h.store.Buckets, Index: h.search}
	h.store.Rows, h.search.Rows = stored, stored
	rows.cp.Seat("alice", "org_b", true)
	for _, account := range []*cpstub.Store{rows.cp, rows.cp.Workspace("alice", "org_b")} {
		account.Mu.Lock()
		account.CurrentKeyID = keyIDOf(key)
		account.Mu.Unlock()
	}
	chats := map[string]string{}
	for org, text := range map[string]string{"": "the harbor at dusk", "org_b": "the lighthouse keeper"} {
		in := sendInput(key)
		in["content"] = text
		chats[org] = eventsIn(t, workspaceRoute(h, "/v1/threads/turn", in, "alice", org))[0].ThreadID
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if !h.search.Flush(ctx) {
		t.Fatal("the indexes did not take the chats")
	}
	for org, want := range chats {
		w := workspaceRoute(h, "/v1/threads/search", api.Object{"key": keyBase64(key), "query": "lighthouse harbor", "limit": 7}, "alice", org)
		var found struct {
			Results []domain.ThreadSummary `json:"results"`
		}
		json.Unmarshal(w.Body.Bytes(), &found)
		if w.Code != http.StatusOK || len(found.Results) != 1 || found.Results[0].ID != want {
			t.Fatalf("a search in %q: HTTP %d %s, want only %s", org, w.Code, w.Body.String(), want)
		}
	}
	tenants := map[string]bool{}
	for _, token := range rows.sbk.Tokens() {
		item, _ := rows.sbk.Item(token)
		tenants[item.Tenant] = true
	}
	if want := map[string]bool{"user-alice": true, "user-" + auth.ChatWorkspaceAccountID("alice", "org_b"): true}; !reflect.DeepEqual(tenants, want) {
		t.Fatalf("the search indexes are held under %v, want %v", tenants, want)
	}
}

// A reseal in a workspace reseals the workspace's rows, sealed to its
// account, and leaves the person's own as they are.
func TestAWorkspaceResealsOnlyItsOwnRows(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	rows.cp.Seat("alice", "org_b", true)
	workspace := rows.cp.Workspace("alice", "org_b")
	older := cpstub.Blob{ETag: 1, Body: sealedByAnOlderClient(t, key, `{"id":"c1","messages":[]}`)}
	workspace.SetBlob("chat", "c1", older)
	rows.cp.SetBlob("chat", "c1", older)
	if w := workspaceRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(key), "if_match": "*", "created_via": "recovery", "idempotency_key": "reg-1"}, "alice", "org_b"); w.Code != http.StatusOK {
		t.Fatalf("register: HTTP %d: %s", w.Code, w.Body.String())
	}
	reseal := api.Object{"keys": []api.Object{{"key": keyBase64(key)}}, "target": api.Object{"key": keyBase64(key)}}
	if w := workspaceRoute(h, "/v1/keys/migrate-all", reseal, "alice", "org_b"); w.Code != http.StatusOK {
		t.Fatalf("migrate-all: HTTP %d: %s", w.Code, w.Body.String())
	}
	account := auth.ChatWorkspaceAccountID("alice", "org_b")
	job, started := h.store.Reseals.Start(context.Background(), account, func(context.Context, func(store.ResealReport)) (store.ResealReport, error) {
		return store.ResealReport{}, nil
	})
	if started {
		t.Fatal("the route started no reseal for the workspace")
	}
	<-job.Done()
	workspace.Mu.Lock()
	resealed := *workspace.Blobs["chat/c1"]
	workspace.Mu.Unlock()
	if _, err := seal.DecryptV2(resealed.Body, []seal.Key{{Bytes: key[:], KeyIDHex: keyIDOf(key)}}, seal.AAD{Scope: "chat", ID: "c1", ClerkUserID: account}); err != nil || resealed.KeyID != keyIDOf(key) {
		t.Fatalf("the workspace's chat was not resealed to its account under %s: %v", keyIDOf(key), err)
	}
	rows.cp.Mu.Lock()
	personal := *rows.cp.Blobs["chat/c1"]
	rows.cp.Mu.Unlock()
	if personal.ETag != older.ETag || !bytes.Equal(personal.Body, older.Body) {
		t.Fatalf("the person's own chat was resealed: %+v", personal)
	}
}

// uploadedPhoto is a small photo as its upload describes it, which a turn
// stores.
func uploadedPhoto(h *harness) api.Object {
	var source bytes.Buffer
	png.Encode(&source, image.NewRGBA(image.Rect(0, 0, 4, 4)))
	var uploaded struct {
		Attachment api.Object `json:"attachment"`
	}
	json.Unmarshal(uploadRoute(h, "/v1/attachments/upload", "photo.png", source.Bytes(), nil, "alice").Body.Bytes(), &uploaded)
	return uploaded.Attachment
}

// photoTurn is the first turn of a new chat, sending photo.
func photoTurn(key auth.ContentKey, photo api.Object) api.Object {
	in := sendInput(key)
	in["attachments"] = []any{photo}
	api.Obj(in["options"])["model"] = "auto"
	return in
}

// A workspace chat deleted takes its attachments out of buckets, from
// under the workspace's account.
func TestADeletedWorkspaceChatTakesItsAttachmentsWithIt(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", true)
	in := photoTurn(key, uploadedPhoto(h))
	eventsIn(t, workspaceRoute(h, "/v1/threads/turn", in, "alice", "org_b"))
	if stored := attachmentsStored(rows); stored != 1 {
		t.Fatalf("the turn stored %d attachments", stored)
	}
	w := workspaceRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": in["threadId"]}, "alice", "org_b")
	if w.Code != http.StatusOK || attachmentsStored(rows) != 0 {
		t.Fatalf("delete: HTTP %d %s, leaving %d attachments", w.Code, w.Body.String(), attachmentsStored(rows))
	}
}

// A project document's file uploaded in a workspace is held under the
// workspace's account, and downloads from there.
func TestAWorkspacesDocumentFilesAreItsAccounts(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	rows.cp.Seat("alice", "org_b", true)
	rows.rows[rowMapKey(&auth.Principal{ID: "alice", Org: "org_b"}, "project", "trip")] = domain.StoredRow{ID: "trip", ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	r := uploadRequest("/v1/projects/documents/upload", "notes.txt", []byte("Pack light"), map[string]string{"key": keyBase64(key), "projectId": "trip"})
	inWorkspace(r, "alice", "org_b")
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, r)
	var doc domain.DocumentView
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &doc) != nil || !doc.HasFile {
		t.Fatalf("upload: HTTP %d %s", w.Code, w.Body.String())
	}
	tokens := rows.bk.Tokens()
	if len(tokens) != 1 {
		t.Fatalf("the upload stored %d files", len(tokens))
	}
	if item, _ := rows.bk.Item(tokens[0]); item.Tenant != "user-"+auth.ChatWorkspaceAccountID("alice", "org_b") {
		t.Fatalf("the file is held under %q", item.Tenant)
	}
	download := workspaceRoute(h, "/v1/projects/documents/download", api.Object{"key": keyBase64(key), "projectId": "trip", "documentId": doc.ID}, "alice", "org_b")
	if download.Code != http.StatusOK || download.Body.String() != "Pack light" {
		t.Fatalf("download: HTTP %d %q", download.Code, download.Body.String())
	}
}

// A cloud import in a workspace stores the export in the workspace, under
// ids of its own, as a job only the workspace follows; its user is told it
// ended as the person they are.
func TestAWorkspaceImportsIntoItself(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	rows.cp.Seat("alice", "org_b", true)
	workspace := rows.cp.Workspace("alice", "org_b")
	workspace.Mu.Lock()
	workspace.CurrentKeyID = keyIDOf(key)
	workspace.Mu.Unlock()
	export, options := fixture(t, "tinfoil-export.zip"), api.Object{"target": "cloud", "key": keyBase64(key)}
	importEnded(t, h, "alice", importOf(t, h, "alice", export, "tinfoil-export.zip", options).done)
	done := importLines(t, archiveRequest(h, "/v1/import", func(r *http.Request) { inWorkspace(r, "alice", "org_b") }, optionsPart(options), formPart{name: "file", filename: "tinfoil-export.zip", data: export})).done
	account := auth.ChatWorkspaceAccountID("alice", "org_b")
	job := h.archives.Imports.Get(account)
	if done == nil || done.JobID == nil || job == nil || job.ID() != *done.JobID {
		t.Fatalf("the workspace's import runs as %v, not as the workspace's job", done)
	}
	<-job.Done()
	status := api.Object{"jobId": *done.JobID}
	if w := workspaceRoute(h, "/v1/import/status", status, "alice", "org_b"); w.Code != http.StatusOK {
		t.Fatalf("the workspace's import status: HTTP %d %s", w.Code, w.Body.String())
	}
	if w := workspaceRoute(h, "/v1/import/status", status, "alice", ""); w.Code != http.StatusNotFound {
		t.Fatalf("the personal workspace followed the workspace's import: HTTP %d %s", w.Code, w.Body.String())
	}
	ids := func(p *auth.Principal) []string {
		page, _ := rows.List(context.Background(), p, key, "chat", "", "", 0)
		listed := []string{}
		for _, row := range page.Rows {
			listed = append(listed, row.ID)
		}
		slices.Sort(listed)
		return listed
	}
	personal, imported := ids(&auth.Principal{ID: "alice"}), ids(&auth.Principal{ID: "alice", Org: "org_b"})
	if len(imported) != 2 || len(personal) != 2 || slices.ContainsFunc(imported, func(id string) bool { return slices.Contains(personal, id) }) {
		t.Fatalf("the workspace holds %v, the person %v", imported, personal)
	}
	rows.cp.Mu.Lock()
	defer rows.cp.Mu.Unlock()
	if told := rows.cp.ImportOutcomes; len(told) != 2 || told[0].ClerkUserID != "alice" || told[1].ClerkUserID != "alice" {
		t.Fatalf("the control plane was told of %+v", told)
	}
}

// A chat shared, checked or unshared in a workspace names the workspace to
// the control plane, which keeps its shares under the workspace's account,
// and a workspace whose seat is gone is refused there as everywhere else.
func TestAWorkspaceSharesAsItself(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	var mu sync.Mutex
	var named []string
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		org := r.Header.Get(controlplane.HeaderClerkOrgID)
		mu.Lock()
		named = append(named, r.Method+" "+org)
		mu.Unlock()
		if org == "org_c" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `{"error":"an active chat seat is required","code":"CHAT_SEAT_REQUIRED"}`)
			return
		}
		if r.Method == http.MethodGet {
			io.WriteString(w, `{"shared":true}`)
		}
	}))
	t.Cleanup(cp.Close)
	h.atControlplane(cp.URL)
	h.archives.CPClient = &http.Client{Transport: &auth.CallerTransport{Inner: cp.Client().Transport}}
	thread := api.Object{"title": "Local chat", "createdAt": "2026-01-01T00:00:00Z", "messages": []any{api.Object{"id": "m1", "role": "user", "content": "hello"}}}
	share := api.Object{"local": true, "threadId": "0000000000005_local", "thread": thread}
	chat := api.Object{"threadId": "0000000000005_local"}
	for _, step := range []struct {
		path, org string
		in        api.Object
	}{
		{"/v1/threads/share", "org_b", share},
		{"/v1/threads/share/status", "org_b", chat},
		{"/v1/threads/share/revoke", "org_b", chat},
		{"/v1/threads/share", "", share},
	} {
		if w := workspaceRoute(h, step.path, step.in, "alice", step.org); w.Code != http.StatusOK {
			t.Fatalf("%s in %q: HTTP %d %s", step.path, step.org, w.Code, w.Body.String())
		}
	}
	if w := workspaceRoute(h, "/v1/threads/share", share, "alice", "org_c"); refusalOf(w).Code != "SEAT_REQUIRED" || refusalOf(w).Action != api.ActionStop {
		t.Fatalf("a share without a seat: HTTP %d %s", w.Code, w.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"PUT org_b", "GET org_b", "DELETE org_b", "PUT ", "PUT org_c"}; !reflect.DeepEqual(named, want) {
		t.Fatalf("the control plane was asked %v, want %v", named, want)
	}
}

// Every request in a workspace carries a chat token the control plane
// minted for the caller in that workspace, which proves the control plane
// knew of it: a request without one would reach the person's own account
// should the control plane ever not act on the workspace a call names. Such
// a request is refused before its body is read or the control plane asked.
func TestEveryWorkspaceRequestCarriesTheWorkspacesChatToken(t *testing.T) {
	h, rows, _ := testChatHarness(t, nil)
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", true)
	var calls atomic.Int32
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(*http.Request) { calls.Add(1) }
	rows.cp.Mu.Unlock()
	_, forger, _ := ed25519.GenerateKey(rand.Reader)
	forgery := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{"iss": testChatIssuer, "sub": "alice", "org": "org_b", "aud": auth.ChatServiceAudience, "client_id": auth.ChatTokenClient, "scope": auth.ChatTokenScope,
		"product": auth.ChatTokenProduct, "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "jti": "forged"})
	forgery.Header["typ"] = auth.ChatTokenType
	forged, _ := forgery.SignedString(forger)
	for name, credential := range map[string]string{
		"none":                       "",
		"the personal token":         chatTokenOf("alice"),
		"another workspace's token":  workspaceTokenOf("alice", "org_c"),
		"a token another key signed": forged,
		"a token addressed to inference": issuedChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) {
			claims["org"] = "org_b"
		}),
		"a token another issuer minted": mintChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) {
			claims["org"], claims["iss"] = "org_b", "https://evil.example"
		}),
	} {
		for _, path := range []string{"/v1/threads/list", "/v1/keys/register"} {
			body := &watchedBody{}
			r := httptest.NewRequest(http.MethodPost, path, body)
			inWorkspace(r, "alice", "org_b")
			r.Header.Set(auth.InferenceKeyHeader, credential)
			w := httptest.NewRecorder()
			h.routes().ServeHTTP(w, r)
			if refusalOf(w).Code != "CREDENTIAL_REQUIRED" || w.Code != http.StatusUnauthorized || body.read.Load() || calls.Load() != 0 {
				t.Fatalf("%s with %s: HTTP %d %s, body read: %v, %d control plane calls", path, name, w.Code, w.Body.String(), body.read.Load(), calls.Load())
			}
		}
	}
}

// A workspace's chat token is refused in the personal workspace too, before
// the body is read, while the personal token, a free key or no chat access
// at all still reads the person's own chats there.
func TestAWorkspacesChatTokenIsRefusedInThePersonalWorkspace(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	send := func(credential string, body io.Reader) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/threads/list", body)
		signIn(r, "alice")
		r.Header.Set(auth.InferenceKeyHeader, credential)
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		return w
	}
	var calls atomic.Int32
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(*http.Request) { calls.Add(1) }
	rows.cp.Mu.Unlock()
	body := &watchedBody{}
	if w := send(workspaceTokenOf("alice", "org_b"), body); refusalOf(w).Code != "CREDENTIAL_REQUIRED" || w.Code != http.StatusUnauthorized || body.read.Load() || calls.Load() != 0 {
		t.Fatalf("a personal list with a workspace's token: HTTP %d %s, body read: %v, %d control plane calls", w.Code, w.Body.String(), body.read.Load(), calls.Load())
	}
	for name, credential := range map[string]string{"the personal token": chatTokenOf("alice"), "a free key": "free_alice", "none": ""} {
		if w := send(credential, bytes.NewReader(api.Raw(api.Object{"key": keyBase64(key)}))); w.Code != http.StatusOK {
			t.Fatalf("a personal list with %s: HTTP %d %s", name, w.Code, w.Body.String())
		}
	}
}

// A workspace's chat token that has expired still reads the workspace, whose
// seat the control plane checks on every read, so a client its hourly cap
// keeps from minting another still opens the workspace's chats; it takes no
// turn there.
func TestAnExpiredWorkspaceTokenStillReadsTheWorkspace(t *testing.T) {
	var modelCalls atomic.Int32
	h, rows, key := testChatHarness(t, func(http.ResponseWriter, *http.Request) { modelCalls.Add(1) })
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", true)
	expired := mintChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) {
		claims["org"], claims["iat"], claims["exp"] = "org_b", time.Now().Add(-2*time.Hour).Unix(), time.Now().Add(-time.Hour).Unix()
	})
	send := func(path string, in api.Object) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(api.Raw(in)))
		inWorkspace(r, "alice", "org_b")
		r.Header.Set(auth.InferenceKeyHeader, expired)
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		return w
	}
	if w := send("/v1/threads/list", api.Object{"key": keyBase64(key)}); w.Code != http.StatusOK {
		t.Fatalf("a list with an expired token: HTTP %d %s", w.Code, w.Body.String())
	}
	var session struct {
		User map[string]any `json:"user"`
	}
	if w := send("/v1/session", api.Object{}); json.Unmarshal(w.Body.Bytes(), &session) != nil || session.User["org"] != "org_b" {
		t.Fatalf("a session with an expired token: HTTP %d %s", w.Code, w.Body.String())
	}
	if w := send("/v1/threads/turn", sendInput(key)); refusalOf(w).Code != "CREDENTIAL_REQUIRED" || modelCalls.Load() != 0 {
		t.Fatalf("a turn with an expired token: HTTP %d %s after %d model calls", w.Code, w.Body.String(), modelCalls.Load())
	}
}

// A workspace's cloud import whose seat lapses while it runs stops at the
// first refusal, and reports, and has the person told, that it could not be
// authorized, rather than refused row by row and reported completed.
func TestAWorkspaceImportStopsOnceItsSeatLapses(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", true)
	workspace := rows.cp.Workspace("alice", "org_b")
	workspace.Mu.Lock()
	workspace.CurrentKeyID = keyIDOf(key)
	workspace.BeforePutBlob = func(string, string) { rows.cp.Seat("alice", "org_b", false) }
	workspace.Mu.Unlock()
	export := fixture(t, "tinfoil-export.zip")
	done := importLines(t, archiveRequest(h, "/v1/import", func(r *http.Request) { inWorkspace(r, "alice", "org_b") }, optionsPart(api.Object{"target": "cloud", "key": keyBase64(key)}), formPart{name: "file", filename: "tinfoil-export.zip", data: export})).done
	job := h.archives.Imports.Get(auth.ChatWorkspaceAccountID("alice", "org_b"))
	if done == nil || done.JobID == nil || job == nil || job.ID() != *done.JobID {
		t.Fatalf("the workspace's import runs as %v", done)
	}
	<-job.Done()
	var status importStatus
	w := workspaceRoute(h, "/v1/import/status", api.Object{"jobId": *done.JobID}, "alice", "org_b")
	if json.Unmarshal(w.Body.Bytes(), &status) != nil || status.Status != "failed" || status.FailureReason != "authorization_failed" || status.Imported != 1 {
		t.Fatalf("the import ended as HTTP %d %s", w.Code, w.Body.String())
	}
	rows.cp.Mu.Lock()
	defer rows.cp.Mu.Unlock()
	if told := rows.cp.ImportOutcomes; len(told) != 1 || told[0].Status != controlplane.ImportOutcomeFailed || told[0].FailureReason != "authorization_failed" {
		t.Fatalf("the control plane was told of %+v", told)
	}
}
