package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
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
// refused before the body is read.
func TestAWorkspaceIsOneOrganizationOfASignedInCaller(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	for name, tc := range map[string]struct {
		bearer string
		values []string
	}{
		"not an organization":         {"clerk-alice", []string{"user_b"}},
		"an organization without id":  {"clerk-alice", []string{"org_"}},
		"an id with other characters": {"clerk-alice", []string{"org_b/c"}},
		"an id too long":              {"clerk-alice", []string{"org_" + strings.Repeat("b", 61)}},
		"two organizations":           {"clerk-alice", []string{"org_b", "org_c"}},
		"a signed-out caller's":       {"free_anonymous-key", []string{"org_b"}},
	} {
		body := &watchedBody{}
		r := httptest.NewRequest(http.MethodPost, "/v1/session", body)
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
		"renewed for the workspace":          {renewed: workspaceTokenOf("alice", "org_b")},
		"renewed for the personal workspace": {renewed: mintChatToken("alice", nil), code: "UPSTREAM_REFUSED", action: api.ActionRetry},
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
			asked := renewing(rows, func() (string, *controlplane.Error) { return tc.renewed, tc.refused })
			expired := mintChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) {
				claims["org"], claims["exp"] = "org_b", time.Now().Add(-10*time.Second).Unix()
			})
			r := httptest.NewRequest(http.MethodPost, "/v1/threads/turn", bytes.NewReader(api.Raw(sendInput(key))))
			inWorkspace(r, "alice", "org_b")
			r.Header.Set(auth.InferenceKeyHeader, expired)
			w := httptest.NewRecorder()
			h.routes().ServeHTTP(w, r)
			events := eventsIn(t, w)
			if got := asked(); !reflect.DeepEqual(got, []renewal{{"alice", expired}}) {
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
