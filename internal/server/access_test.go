package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
)

// renewal is a chat token the control plane was asked to renew, and for whom.
type renewal struct{ user, held string }

// renewing has the tests' control plane answer every renewal of a run's
// chat token as answer says, and returns the renewals it was asked for.
func renewing(rows *memoryRows, answer func() (token string, refused *controlplane.Error)) (asked func() []renewal) {
	var mu sync.Mutex
	var renewals []renewal
	rows.cp.Mu.Lock()
	rows.cp.RenewChatToken = func(user, held string) (string, *controlplane.Error) {
		mu.Lock()
		renewals = append(renewals, renewal{user, held})
		mu.Unlock()
		return answer()
	}
	rows.cp.Mu.Unlock()
	return func() []renewal {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(renewals)
	}
}

// chatTokenExpiring is a chat token alice's client minted that expires in.
func chatTokenExpiring(in time.Duration) string {
	return mintChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) { claims["exp"] = time.Now().Add(in).Unix() })
}

// turnWith sends a turn as alice with token as the chat access her client minted.
func turnWith(h *harness, in api.Object, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/v1/threads/turn", bytes.NewReader(api.Raw(in)))
	signIn(r, "alice")
	r.Header.Set(auth.InferenceKeyHeader, token)
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, r)
	return w
}

// A signed-out caller's free key is traded at the control plane for the key
// the enclaves accept, which the model is asked with instead. A key the
// control plane knows no trade for, as one expired at the end of its day, is
// refused as its client's cue to fetch another, before any model is asked.
func TestAFreeKeyIsTradedForTheKeyTheEnclavesAccept(t *testing.T) {
	var mu sync.Mutex
	var presented []string
	h, rows, _ := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		presented = append(presented, r.Header.Get("Authorization"))
		mu.Unlock()
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	trade := func(known bool) {
		rows.cp.Mu.Lock()
		defer rows.cp.Mu.Unlock()
		rows.cp.TradeFreeKey = func(key string) (string, *controlplane.Error) {
			if !known || key != "free_anonymous-key" {
				return "", &controlplane.Error{StatusCode: http.StatusNotFound}
			}
			return "free_enclave-key", nil
		}
	}
	trade(true)
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", localInput("", api.Object{}), ""))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("the run ended with %+v", last)
	}
	if !reflect.DeepEqual(presented, []string{"Bearer free_enclave-key"}) {
		t.Fatalf("the model was asked %d times, not once with the traded key", len(presented))
	}
	trade(false)
	w := postRoute(h, "/v1/threads/turn", localInput("", api.Object{}), "")
	if refused := refusalOf(w); w.Code != http.StatusUnauthorized || refused.Code != "UNAUTHENTICATED" || len(presented) != 1 {
		t.Fatalf("a key with no trade was answered HTTP %d %s after %d model calls", w.Code, refused.Code, len(presented))
	}
}

func TestFreeChatChecksTheSavedModelAndWholePromptBeforeSpendingATurn(t *testing.T) {
	var calls, charged atomic.Int32
	var mu sync.Mutex
	var replyLimits []any
	h, rows, _ := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		replyLimits = append(replyLimits, api.Obj(api.Parsed(body))["max_completion_tokens"])
		mu.Unlock()
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	rows.cp.FreeChatTurn = func(_, _, _ string, release bool) (int, *controlplane.Error) {
		if release {
			charged.Add(-1)
		} else {
			charged.Add(1)
		}
		return 2, nil
	}
	c := h.models.Catalog.Get()
	c.Models[0]["budgetWindow"] = 1 << 20
	c.Models[0]["freeChatRestricted"] = true
	// A signed-in caller without a subscription holds a free key, as a
	// signed-out one does.
	session := func(user, key string) ([]any, string) {
		r := httptest.NewRequest(http.MethodPost, "/v1/session", bytes.NewReader(api.Raw(api.Object{})))
		signIn(r, user)
		if key != "" {
			r.Header.Set(auth.InferenceKeyHeader, key)
		}
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		view := api.Obj(api.Parsed(w.Body.Bytes()))
		return api.Arr(view["models"]), api.Str(view["defaultModel"])
	}
	for _, caller := range [][2]string{{"", ""}, {"alice", "free_anonymous-key"}} {
		if models, def := session(caller[0], caller[1]); len(models) != 0 || def != "" {
			t.Fatalf("free models for %q: %v, default %q", caller[0], models, def)
		}
	}
	if models, def := session("alice", ""); len(models) != 2 || api.Obj(models[1])["id"] != "kimi-k3" || def != domain.AutoModelName {
		t.Fatalf("subscriber models: %v, default %q", models, def)
	}
	thread := priorThread()
	thread["model"] = "kimi-k3"
	in := localInput("", thread)
	delete(api.Obj(in["options"]), "model")
	assertRefused := func(w *httptest.ResponseRecorder, status int, code string) {
		t.Helper()
		e := refusalOf(w)
		if w.Code != status || e.Code != code || e.Kind != "free_chat" || e.Action != "revise" || charged.Load() != 0 || calls.Load() != 0 {
			t.Fatalf("got HTTP %d %+v, %d charges and %d model calls", w.Code, e, charged.Load(), calls.Load())
		}
	}
	assertRefused(turnWith(h, in, "free_anonymous-key"), http.StatusForbidden, "MODEL_UNAVAILABLE")
	delete(c.Models[0], "freeChatRestricted")
	if models, def := session("", ""); len(models) != 1 || api.Obj(models[0])["id"] != "kimi-k3" || def != "kimi-k3" {
		t.Fatalf("free models: %v, default %q", models, def)
	}
	auto := localInput("", nil)
	api.Obj(auto["options"])["model"] = domain.AutoModelName
	assertRefused(postRoute(h, "/v1/threads/turn", auto, ""), http.StatusForbidden, "MODEL_UNAVAILABLE")
	assertRefused(turnWith(h, auto, "free_anonymous-key"), http.StatusForbidden, "MODEL_UNAVAILABLE")
	// A prompt over the cap is refused for the message that alone does not
	// fit, or for the chat whose earlier messages fill it.
	assertTooLarge := func(w *httptest.ResponseRecorder, opening string) {
		t.Helper()
		assertRefused(w, http.StatusRequestEntityTooLarge, "CONTEXT_TOO_LARGE")
		if message := refusalOf(w).Message; !strings.HasPrefix(message, opening) {
			t.Fatalf("refused with %q", message)
		}
	}
	attached := localInput("", nil)
	attached["attachments"] = []any{api.Object{"id": "att_notes", "kind": "document", "fileName": "notes.txt", "mimeType": "text/plain", "textContent": strings.Repeat(" word", 17_000)}}
	assertTooLarge(postRoute(h, "/v1/threads/turn", attached, ""), "This message is too long")
	api.Obj(api.Arr(thread["messages"])[0])["content"] = strings.Repeat(" word", 17_000)
	assertTooLarge(postRoute(h, "/v1/threads/turn", in, ""), "This chat is too long")
	long := priorThread()
	answer := api.Obj(api.Arr(long["messages"])[1])
	answer["content"] = strings.Repeat(" word", 17_000)
	api.Obj(api.Arr(answer["timeline"])[0])["content"] = answer["content"]
	continued := localInput("", long)
	continued["kind"], continued["messageId"] = "continue", "m2"
	delete(continued, "content")
	assertTooLarge(postRoute(h, "/v1/threads/turn", continued, ""), "This chat is too long")
	for _, tc := range []struct {
		user string
		in   api.Object
	}{{"alice", in}, {"", localInput("", nil)}} {
		events := eventsIn(t, postRoute(h, "/v1/threads/turn", tc.in, tc.user))
		if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
			t.Fatalf("permitted turn ended with %+v", last)
		}
	}
	if charged.Load() != 1 || calls.Load() != 2 {
		t.Fatalf("got %d free charges and %d calls", charged.Load(), calls.Load())
	}
	// Only the free reply's length is capped.
	if want := []any{nil, float64(8192)}; !reflect.DeepEqual(replyLimits, want) {
		t.Fatalf("reply limits %v, want %v", replyLimits, want)
	}
}

func TestFreeChatStopsBeforeSendingAnOversizedToolExchange(t *testing.T) {
	sent := make(chan []any, 1)
	chunk := toolCallChunk(0, "call", "unknown", `{"text":"`+strings.Repeat(" word", 17_000)+`"}`)
	h, _, _ := testChatHarness(t, toolTurns(chunk, sent))
	h.models.Catalog.Get().Models[0]["budgetWindow"] = 1 << 20
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", localInput("", nil), ""))
	last := events[len(events)-1]
	if last.Type != "RUN_ERROR" || last.Code != "CONTEXT_TOO_LARGE" || last.Kind != "free_chat" || last.Action != "revise" || len(sent) != 0 {
		t.Fatalf("run ended with %s %s after %d follow-up prompts", last.Type, last.Code, len(sent))
	}
}

// Pages a free reply fetched that leave its prompt no room are read in part,
// and the reply goes on: its turn and search are already spent.
func TestFreeChatReadsPartOfPagesThatOutgrowThePromptCap(t *testing.T) {
	// Dense text, about two bytes a token, so two clipped pages pass the free
	// prompt cap.
	page := strings.TrimSpace(strings.Repeat("a ", engine.MaxToolOutput))
	serveWebsearch(t, func(string, map[string]any) (*mcp.CallToolResult, any) {
		return nil, api.Object{
			"pages":   []api.Object{{"url": "https://a.test", "content": page, "injection_check": "passed"}},
			"results": []api.Object{{"url": "https://a.test", "status": "completed", "content": page, "injection_check": "passed"}},
		}
	})
	sent := make(chan []any, 1)
	fetch := func(index int, id string) string {
		return toolCallChunk(index, id, "web_fetch", `{"urls":["https://`+id+`.test"]}`)
	}
	h, _, _ := testChatHarness(t, toolTurns(fetch(0, "f")+fetch(1, "g"), sent))
	h.models.Catalog.Get().Models[0]["budgetWindow"] = 1 << 20
	in := localInput("", nil)
	in["options"] = api.Object{"model": "kimi-k3", "webSearch": true}
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", in, ""))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" || len(sent) != 1 {
		t.Fatalf("free reply ended with %s %s", last.Type, last.Code)
	}
	prompt := <-sent
	read := 0
	for _, id := range []string{"f", "g"} {
		result := toolMessage(prompt, id)
		if !strings.Contains(result, page[:1000]) {
			t.Fatalf("the model read %q of page %s", result[:min(len(result), 80)], id)
		}
		read += inference.Tokens(result)
	}
	if read >= 16_384 {
		t.Fatalf("the model read %d tokens of pages, past the free prompt cap", read)
	}
}

// A free reply cut off by its key's daily spend ends as a new turn would be
// refused, with the free daily quota, not the spend limit's own message.
func TestAFreeReplyOutOfDailySpendEndsWithTheFreeQuota(t *testing.T) {
	h, _, _ := testChatHarness(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"message":"Spend limit reached for this API key.","type":"insufficient_quota","code":"insufficient_quota"}}`)
	})
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", localInput("", nil), ""))
	last := events[len(events)-1]
	if last.Type != "RUN_ERROR" || last.Code != "QUOTA_EXHAUSTED" || last.Kind != "free_daily" || last.Action != "wait" || strings.Contains(last.Message, "API key") {
		t.Fatalf("free reply ended with %s %s kind=%q action=%q: %s", last.Type, last.Code, last.Kind, last.Action, last.Message)
	}
}

func TestFreeChatOmitsWidgetsAndFitsSearchWithinThePromptCap(t *testing.T) {
	serveWebsearch(t, nil)
	model := scripted(contentChunk("answer"))
	h, _, _ := testChatHarness(t, model.ServeHTTP)
	c, prompt := h.models.Catalog.Get(), domain.BuiltInPrompt()
	c.Prompt, c.Rules = prompt.SystemPrompt, prompt.Rules
	c.WidgetHeader, c.EnabledWidgets = prompt.GenUI.Header, prompt.GenUI.EnabledWidgets
	c.Models[0]["budgetWindow"] = 1 << 20
	freeSession := api.Obj(api.Parsed(postRoute(h, "/v1/session", api.Object{}, "").Body.Bytes()))
	if len(api.Arr(freeSession["widgets"])) != 0 {
		t.Fatalf("free session offered widgets: %v", freeSession["widgets"])
	}
	paidSession := api.Obj(api.Parsed(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes()))
	if len(api.Arr(paidSession["widgets"])) != len(c.EnabledWidgets) {
		t.Fatalf("paid session widgets = %v, want %v", paidSession["widgets"], c.EnabledWidgets)
	}
	in := localInput("", nil)
	in["options"] = api.Object{"model": "kimi-k3", "webSearch": true}
	in["widgets"] = c.EnabledWidgets
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", in, ""))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" || len(model.sent()) != 1 {
		t.Fatalf("short free turn ended with %s %s", last.Type, last.Code)
	}
	tools := offered(model.sent()[0])
	if !slices.Contains(tools, "web_search") || slices.Contains(tools, "render_weather") {
		t.Fatalf("free turn offered unexpected tools: %v", tools)
	}
}

func TestFreeTurnReservesForTheVerifiedCallerAndRefundsOnlyUnacceptedWork(t *testing.T) {
	const key = "free_anonymous-key"
	var calls atomic.Int32
	h, rows, _ := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	var traded []string
	var reserved, returned []string
	var interrupted string
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(r *http.Request) {
		if r.URL.Path != controlplane.FreeKeyPath && r.URL.Path != controlplane.FreeChatTurnPath {
			return
		}
		if r.Header.Get(controlplane.HeaderServiceSecret) != testStorageSecret || r.Header.Get("Authorization") != "" {
			t.Error("quota request must use the service identity alone")
		}
		if r.URL.Path == controlplane.FreeKeyPath {
			rows.cp.Mu.Lock()
			traded = append(traded, r.Header.Get(controlplane.HeaderClerkUserID))
			rows.cp.Mu.Unlock()
		}
	}
	rows.cp.FreeChatTurn = func(user, held, turn string, release bool) (int, *controlplane.Error) {
		if user != "alice" || held != key {
			t.Error("reservation did not carry the account and original client key")
		}
		if release {
			if interrupted == "" {
				interrupted = turn
				return 0, &controlplane.Error{StatusCode: http.StatusServiceUnavailable}
			}
			returned = append(returned, turn)
			return 0, nil
		}
		if len(reserved) > len(returned) {
			return 0, &controlplane.Error{StatusCode: http.StatusTooManyRequests}
		}
		reserved = append(reserved, turn)
		return 0, nil
	}
	rows.cp.Mu.Unlock()

	postRoute(h, "/v1/session", api.Object{}, "")
	ask := func() *httptest.ResponseRecorder { return turnWith(h, localInput("", nil), key) }
	failed := eventsIn(t, ask())
	done := eventsIn(t, ask())
	refused := ask()
	if failed[len(failed)-1].Type != "RUN_ERROR" || done[len(done)-1].Type != "RUN_FINISHED" {
		t.Fatal("a refused model attempt must leave the last request available")
	}
	if e := refusalOf(refused); refused.Code != http.StatusTooManyRequests || e.Code != "QUOTA_EXHAUSTED" || e.Kind != "free_daily" || calls.Load() != 2 {
		t.Fatalf("the next turn reached %d model calls, HTTP %d: %+v", calls.Load(), refused.Code, e)
	}
	rows.cp.Mu.Lock()
	defer rows.cp.Mu.Unlock()
	if !slices.Equal(traded, []string{"", "alice", "alice", "alice"}) || len(reserved) != 2 || reserved[0] == reserved[1] || interrupted != reserved[0] || !slices.Equal(returned, reserved[:1]) {
		t.Fatalf("trades %v, reservations %v, releases %v", traded, reserved, returned)
	}
}

// A spent free key's dictation and reading aloud are refused before any
// model is asked, with its quota, as its turns are. All a refused trade
// leaves is the app's own key, which the enclaves would refuse as unknown.
func TestASpentFreeKeyIsRefusedBeforeAnyModelIsAsked(t *testing.T) {
	var routerCalls atomic.Int32
	h := routerHarness(t, func(http.ResponseWriter, *http.Request) { routerCalls.Add(1) })
	stub := h.store.Rows.(*memoryRows).cp
	stub.Mu.Lock()
	stub.TradeFreeKey = func(string) (string, *controlplane.Error) {
		return "", &controlplane.Error{StatusCode: http.StatusTooManyRequests, Code: "insufficient_quota"}
	}
	stub.Mu.Unlock()
	for name, w := range map[string]*httptest.ResponseRecorder{
		"dictation":     uploadRoute(h, "/v1/transcriptions", "memo.mp3", []byte("ID3 audio"), nil, ""),
		"reading aloud": postRoute(h, "/v1/speech", api.Object{"text": "Hello"}, ""),
	} {
		if refused := refusalOf(w); w.Code != http.StatusTooManyRequests || refused.Code != "QUOTA_EXHAUSTED" || refused.Kind != "free_daily" {
			t.Errorf("%s was answered HTTP %d %s of kind %q", name, w.Code, refused.Code, refused.Kind)
		}
	}
	if routerCalls.Load() != 0 {
		t.Fatalf("the router was asked %d times", routerCalls.Load())
	}
}

// A run whose chat token has expired, as a message that waited in a queue
// starts with, has the control plane renew it before it asks the model,
// which never sees the expired one.
func TestARunRenewsAnExpiredChatTokenBeforeItAsksTheModel(t *testing.T) {
	expired, renewed := chatTokenExpiring(-10*time.Second), issuedChatToken("alice", nil)
	// The client's token is traded for one that has expired too, as a queued
	// turn's has when it starts.
	traded := issuedChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) { claims["exp"] = time.Now().Add(-10 * time.Second).Unix() })
	var mu sync.Mutex
	var presented []string
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		presented = append(presented, r.Header.Get("Authorization"))
		mu.Unlock()
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	var calls atomic.Int32
	asked := renewing(rows, func() (string, *controlplane.Error) {
		if calls.Add(1) == 1 {
			return traded, nil
		}
		return renewed, nil
	})
	events := eventsIn(t, turnWith(h, sendInput(key), expired))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("the run ended with %+v", last)
	}
	if !reflect.DeepEqual(presented, []string{"Bearer " + renewed}) {
		t.Fatalf("the model was asked %d times, not once with the renewed token", len(presented))
	}
	if got := asked(); !reflect.DeepEqual(got, []renewal{{"alice", expired}, {"alice", traded}}) {
		t.Fatalf("the control plane was asked for %d renewals, not a trade of the client's token and a renewal of the run's", len(got))
	}
}

// harnessChatToken is a chat token the control plane minted alice's client
// addressed to the harness alone, which no enclave accepts.
func harnessChatToken() string {
	return mintChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) { claims["aud"] = auth.ChatServiceAudience })
}

// A client's chat token addressed to the harness is traded at the control
// plane for one addressed to inference, which the model is asked with; the
// client's never leaves the harness. A later request reuses the trade.
func TestAChatTokenForTheHarnessIsTradedForOneTheModelAccepts(t *testing.T) {
	held, traded := harnessChatToken(), issuedChatToken("alice", nil)
	var mu sync.Mutex
	var presented []string
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		presented = append(presented, r.Header.Get("Authorization"))
		mu.Unlock()
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	asked := renewing(rows, func() (string, *controlplane.Error) { return traded, nil })
	for range 2 {
		if events := eventsIn(t, turnWith(h, sendInput(key), held)); events[len(events)-1].Type != "RUN_FINISHED" {
			t.Fatalf("the run ended with %+v", events[len(events)-1])
		}
	}
	if !reflect.DeepEqual(presented, []string{"Bearer " + traded, "Bearer " + traded}) {
		t.Fatalf("the model was asked %d times, not twice with the traded token", len(presented))
	}
	if got := asked(); !reflect.DeepEqual(got, []renewal{{"alice", held}}) {
		t.Fatalf("the control plane was asked for %d trades, not one of the client's token for its user", len(got))
	}
}

// A trade the control plane refuses refuses the turn as a refused renewal
// ends a run, before the model is asked with the client's token instead.
func TestARefusedTradeRefusesTheTurnBeforeTheModelIsAsked(t *testing.T) {
	var modelCalls atomic.Int32
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) { modelCalls.Add(1) })
	renewing(rows, func() (string, *controlplane.Error) {
		return "", &controlplane.Error{StatusCode: http.StatusPaymentRequired}
	})
	w := turnWith(h, sendInput(key), harnessChatToken())
	if refused := refusalOf(w); w.Code != http.StatusForbidden || refused.Code != "UPSTREAM_REFUSED" || refused.Action != api.ActionStop || modelCalls.Load() != 0 {
		t.Fatalf("the turn was answered HTTP %d %s, to %s, after %d model calls", w.Code, refused.Code, refused.Action, modelCalls.Load())
	}
}

// A model that refuses a run's chat token is asked once more, with the
// token the control plane renews it into and the same body. A token refused
// as it was issued ends the run as a failure to try again, not as a caller
// who must sign in.
func TestARefusedChatTokenIsRenewedAndTheTurnAskedAgain(t *testing.T) {
	for _, rejectAgain := range []bool{false, true} {
		t.Run(strconv.FormatBool(rejectAgain), func(t *testing.T) {
			held, traded, renewed := chatTokenExpiring(10*time.Minute), issuedChatToken("alice", nil), issuedChatToken("alice", nil)
			var modelCalls atomic.Int32
			var original []byte
			h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				call := modelCalls.Add(1)
				if call == 1 {
					original = body
				} else if !bytes.Equal(original, body) || r.Header.Get("Authorization") != "Bearer "+renewed {
					t.Error("the turn asked again changed its body or did not carry the renewed token")
				}
				if call == 1 || rejectAgain {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
			})
			var calls atomic.Int32
			asked := renewing(rows, func() (string, *controlplane.Error) {
				if calls.Add(1) == 1 {
					return traded, nil
				}
				return renewed, nil
			})
			events := eventsIn(t, turnWith(h, sendInput(key), held))
			if modelCalls.Load() != 2 {
				t.Fatalf("the model was asked %d times", modelCalls.Load())
			}
			if got := asked(); !reflect.DeepEqual(got, []renewal{{"alice", held}, {"alice", traded}}) {
				t.Fatalf("the control plane was asked for %d renewals", len(got))
			}
			last := events[len(events)-1]
			if rejectAgain && (last.Code != "UPSTREAM_REFUSED" || last.Action != api.ActionRetry) || !rejectAgain && last.Type != "RUN_FINISHED" {
				t.Fatalf("the run ended with %+v", last)
			}
			row, _ := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", events[0].ThreadID)
			if !rejectAgain && len(mustRead(domain.ReadThreadRow(row)).Messages) != 2 {
				t.Fatal("asking the turn again duplicated it")
			}
		})
	}
}

// A run whose chat access the control plane will not renew ends saying why:
// an account that may no longer chat is told to stop, and a control plane
// that could not answer is worth another try. None asks the caller to sign
// in, which would change nothing.
func TestARunWhoseChatAccessIsNotRenewedSaysWhy(t *testing.T) {
	for _, tc := range []struct {
		refused         int
		message, action string
	}{
		{http.StatusPaymentRequired, "The Tinfoil Chat subscription has ended", api.ActionStop},
		{http.StatusForbidden, "This account is suspended", api.ActionStop},
		{http.StatusInternalServerError, "Chat access is temporarily unavailable", api.ActionRetry},
	} {
		t.Run(strconv.Itoa(tc.refused), func(t *testing.T) {
			var modelCalls atomic.Int32
			h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
				modelCalls.Add(1)
				w.WriteHeader(http.StatusUnauthorized)
			})
			// The client's token is traded, and the traded one's renewal refused.
			var calls atomic.Int32
			renewing(rows, func() (string, *controlplane.Error) {
				if calls.Add(1) == 1 {
					return issuedChatToken("alice", nil), nil
				}
				return "", &controlplane.Error{StatusCode: tc.refused}
			})
			events := eventsIn(t, turnWith(h, sendInput(key), chatTokenExpiring(10*time.Minute)))
			if last := events[len(events)-1]; last.Type != "RUN_ERROR" || last.Code != "UPSTREAM_REFUSED" || last.Message != tc.message || last.Action != tc.action {
				t.Fatalf("the run ended with %s %s %q, to %s", last.Type, last.Code, last.Message, last.Action)
			}
			if modelCalls.Load() != 1 {
				t.Fatalf("the model was asked %d times", modelCalls.Load())
			}
		})
	}
}

// A run paid with API credits that can no longer pay ends as their exhausted
// quota, for the client to say so, not as a subscription that ended.
func TestARunWhoseCreditsCanNoLongerPayEndsWithTheirQuota(t *testing.T) {
	var modelCalls atomic.Int32
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		modelCalls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	})
	held := creditsChatToken("alice")
	traded := tradedTokenOf(held)
	var calls atomic.Int32
	asked := renewing(rows, func() (string, *controlplane.Error) {
		if calls.Add(1) == 1 {
			return traded, nil
		}
		return "", &controlplane.Error{StatusCode: http.StatusPaymentRequired, Code: controlplane.StatusChatCreditsUnavailable}
	})
	events := eventsIn(t, turnWith(h, sendInput(key), held))
	if last := events[len(events)-1]; last.Type != "RUN_ERROR" || last.Code != "QUOTA_EXHAUSTED" || last.Kind != "credits" || last.Action != api.ActionStop {
		t.Fatalf("the run ended with %s %s of kind %q, to %s", last.Type, last.Code, last.Kind, last.Action)
	}
	if got := asked(); !reflect.DeepEqual(got, []renewal{{"alice", held}, {"alice", traded}}) {
		t.Fatalf("the control plane was asked for %d renewals, not a trade of the client's token and a renewal of the run's", len(got))
	}
	if modelCalls.Load() != 1 {
		t.Fatalf("the model was asked %d times", modelCalls.Load())
	}
}

// A search the enclave refuses for a token that expired while the model was
// writing its turn is sent again with the renewed one, so the model reads
// its results and the run's search session goes on.
func TestASearchRefusedForAnExpiredTokenIsSentAgainWithTheNextOne(t *testing.T) {
	held, traded, renewed := chatTokenExpiring(10*time.Minute), issuedChatToken("alice", nil), issuedChatToken("alice", nil)
	var expired atomic.Bool
	enclave := serveWebsearchBehind(t, func(enclave http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if expired.Load() && r.Header.Get("Authorization") == "Bearer "+traded {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			enclave.ServeHTTP(w, r)
		})
	}, func(string, map[string]any) (*mcp.CallToolResult, any) {
		return nil, api.Object{"results": []api.Object{{"title": "Tides", "url": "https://tides.test", "content": "High tide is at noon."}}}
	})
	sent := make(chan []any, 1)
	answer := toolTurns(toolCallChunk(0, "search-call", "web_search", `{"query":"tides"}`), sent)
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		answer(w, r)
		expired.Store(true)
	})
	var calls atomic.Int32
	asked := renewing(rows, func() (string, *controlplane.Error) {
		if calls.Add(1) == 1 {
			return traded, nil
		}
		return renewed, nil
	})
	events := eventsIn(t, turnWith(h, searchInput(key), held))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("the run ended with %+v", last)
	}
	if read := toolMessage(<-sent, "search-call"); !strings.Contains(read, "High tide is at noon.") {
		t.Fatalf("the model read %q of its search", read)
	}
	searches := enclave.list()
	if len(searches) != 1 || searches[0].header.Get("Authorization") != "Bearer "+renewed {
		t.Fatalf("the enclave ran %d searches, not one under the renewed token", len(searches))
	}
	if got := asked(); !reflect.DeepEqual(got, []renewal{{"alice", held}, {"alice", traded}}) {
		t.Fatalf("the control plane was asked for %d renewals", len(got))
	}
}

// A chat token is renewed once it nears its expiry and is still the one sent
// until the next arrives. A control plane that refuses is asked again only
// after a pause, the token held serving until it expires; after that a
// request fails with the refusal, and the run recovers once the control
// plane answers.
func TestAChatTokenIsRenewedAheadOfItsExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var asked []auth.Secret
		var refusal error
		lifetime := 15 * time.Minute
		access := auth.NewAccess(auth.Credential{Key: "first", Expires: time.Now().Add(lifetime)}, func(_ context.Context, held auth.Secret) (auth.Credential, error) {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, held)
			if refusal != nil {
				return auth.Credential{}, refusal
			}
			return auth.Credential{Key: held + "+", Expires: time.Now().Add(lifetime)}, nil
		})
		// sent is the key a request sent now carries, or why it was not
		// sent, and how many renewals the control plane has been asked for
		// once it has answered.
		sent := func() (string, int) {
			key, err := access.Key(t.Context())
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				return err.Error(), len(asked)
			}
			return string(key), len(asked)
		}
		refuse := func(err error) {
			mu.Lock()
			refusal = err
			mu.Unlock()
		}
		expect := func(when, key string, renewals int) {
			t.Helper()
			if got, count := sent(); got != key || count != renewals {
				t.Fatalf("%s: sent %q after %d renewals, want %q after %d", when, got, count, key, renewals)
			}
		}

		expect("a token with most of its life left", "first", 0)
		time.Sleep(11 * time.Minute)
		expect("a token nearing its expiry", "first", 1)
		expect("the request after its renewal", "first+", 1)

		refuse(errors.New("unavailable"))
		time.Sleep(11 * time.Minute)
		expect("a refused renewal of a token that still lasts", "first+", 2)
		expect("a request within the pause", "first+", 2)
		time.Sleep(31 * time.Second)
		expect("a request after the pause", "first+", 3)

		time.Sleep(5 * time.Minute)
		expect("an expired token the control plane will not renew", "unavailable", 4)
		expect("the next request within the pause", "unavailable", 4)

		refuse(nil)
		time.Sleep(31 * time.Second)
		expect("an expired token once the control plane answers", "first++", 5)
	})
}
