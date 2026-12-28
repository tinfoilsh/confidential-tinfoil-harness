package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/jpeg"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
)

const browserTestToken = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

func browserInput() api.Object {
	in := localInput("", priorThread())
	in["browser"] = api.Object{"executorId": uuid.NewString(), "token": browserTestToken}
	return in
}

func awaitBrowser(t *testing.T, log *engine.Log, count int) domain.BrowserToolRequest {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		_, frames, _, wake, closed, done := log.Frames.Read(0)
		var requests []domain.BrowserToolRequest
		for _, raw := range frames {
			var header struct {
				Type string `json:"type"`
			}
			json.Unmarshal(raw, &header)
			if header.Type == "BROWSER_TOOL_REQUEST" {
				var request domain.BrowserToolRequest
				if err := json.Unmarshal(raw, &request); err != nil {
					done()
					t.Fatal(err)
				}
				requests = append(requests, request)
			}
		}
		done()
		if len(requests) >= count {
			return requests[count-1]
		}
		if closed != nil {
			t.Fatalf("run ended before browser action %d: %v", count, closed)
		}
		select {
		case <-wake:
		case <-deadline.C:
			t.Fatalf("no browser action %d", count)
		}
	}
}

func browserReply(run *engine.Run, request domain.BrowserToolRequest, text string) api.Object {
	return api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID, "executorId": request.ExecutorID, "token": browserTestToken, "executionId": request.ExecutionID, "result": api.Object{"text": text}}
}

func TestBrowserToolsRoundTripAndReplay(t *testing.T) {
	sent := make(chan []any, 1)
	h, rows, _ := testChatHarness(t, toolRounds(sent,
		toolCallChunk(0, "read", domain.BrowserTool, `{"action":"read","tabId":1}`),
		toolCallChunk(0, "click", domain.BrowserTool, `{"action":"click","tabId":1,"ref":"page-1:3"}`),
	))
	in := browserInput()
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	first := awaitBrowser(t, run.Log, 1)
	if first.ToolCallID != "read" || first.Action.Action != "read" || first.Action.TabID != 1 || first.ExecutorID != api.Obj(in["browser"])["executorId"] {
		t.Fatalf("wrong browser request: %+v", first)
	}
	result := browserReply(run, first, "[page-1:3] button Save")
	if w := postRoute(h, "/v1/threads/browser/result", result, "bob"); w.Code != 404 {
		t.Fatalf("another account submitted a result: %d", w.Code)
	}
	result["executorId"] = uuid.NewString()
	if w := postRoute(h, "/v1/threads/browser/result", result, "alice"); w.Code != 403 {
		t.Fatalf("another executor used the correct token: %d", w.Code)
	}
	result["executorId"] = first.ExecutorID
	result["token"] = strings.Repeat("0", len(browserTestToken))
	if w := postRoute(h, "/v1/threads/browser/result", result, "alice"); w.Code != 403 {
		t.Fatalf("another executor submitted a result: %d", w.Code)
	}
	result["token"] = browserTestToken
	if w := postRoute(h, "/v1/threads/browser/result", result, "alice"); w.Code != 200 || api.Obj(api.Parsed(w.Body.Bytes()))["accepted"] != true {
		t.Fatalf("result refused: %s", w.Body)
	}
	second := awaitBrowser(t, run.Log, 2)
	if second.ToolCallID != "click" || second.Action.Ref != "page-1:3" || first.ExecutionID == second.ExecutionID {
		t.Fatalf("wrong next operation: %+v", second)
	}
	if w := postRoute(h, "/v1/threads/browser/result", result, "alice"); w.Code != 200 {
		t.Fatalf("identical replay refused: %s", w.Body)
	}
	result["result"] = api.Object{"text": "changed replay"}
	if w := postRoute(h, "/v1/threads/browser/result", result, "alice"); w.Code != 409 {
		t.Fatalf("conflicting replay accepted: %s", w.Body)
	}
	if w := postRoute(h, "/v1/threads/browser/result", browserReply(run, second, "Saved successfully"), "alice"); w.Code != 200 {
		t.Fatalf("second result refused: %s", w.Body)
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished
	messages := <-sent
	if toolMessage(messages, "read") != "[page-1:3] button Save" || toolMessage(messages, "click") != "Saved successfully" {
		t.Fatalf("model did not read the actual observations: %v", messages)
	}
	w := postRoute(h, "/v1/threads/follow", api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}, "alice")
	events := eventsIn(t, w)
	if strings.Contains(w.Body.String(), browserTestToken) || strings.Contains(string(api.Raw(messages)), browserTestToken) {
		t.Fatal("executor secret escaped into events or the prompt")
	}
	var metadata domain.RunMetadata
	if err := json.Unmarshal(events[len(events)-1].Metadata, &metadata); err != nil || metadata.Thread == nil {
		t.Fatalf("no local thread: %s", w.Body)
	}
	if rows.calls != 0 {
		t.Fatalf("browser run persisted a local chat: %d writes", rows.calls)
	}
	conformance(t, "browser", "A device chat executes two browser tools, one per model turn, returning each observation before the model's next turn.", framesOf(t, w.Body.Bytes()), metadata.Thread)
}

func TestBrowserFillRequiresTextAndPreservesAnExplicitClear(t *testing.T) {
	sent := make(chan []any, 1)
	h, _, _ := testChatHarness(t, toolRounds(sent,
		toolCallChunk(0, "missing", domain.BrowserTool, `{"action":"fill","ref":"e1"}`),
		toolCallChunk(0, "write", domain.BrowserTool, `{"action":"fill","ref":"e1","text":"Product 123"}`),
		toolCallChunk(0, "clear", domain.BrowserTool, `{"action":"fill","ref":"e1","text":""}`),
	))
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](browserInput()))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	for index, want := range []struct{ call, text string }{{"write", "Product 123"}, {"clear", ""}} {
		request := awaitBrowser(t, run.Log, index+1)
		if request.ToolCallID != want.call || request.Action.Action != "fill" || request.Action.Ref != "e1" || request.Action.Text == nil || *request.Action.Text != want.text {
			t.Fatalf("expected %s with text %q, got %s", want.call, want.text, api.Raw(request))
		}
		if w := postRoute(h, "/v1/threads/browser/result", browserReply(run, request, "Field updated"), "alice"); w.Code != 200 {
			t.Fatalf("result refused: %s", w.Body)
		}
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	if failure := toolMessage(<-sent, "missing"); !strings.Contains(failure, "text") {
		t.Fatalf("model was not told to supply text: %s", failure)
	}
}

func TestBrowserCancellationRejectsLateResults(t *testing.T) {
	h, _, _ := testChatHarness(t, toolTurns(toolCallChunk(0, "read", domain.BrowserTool, `{"action":"read","tabId":1}`), nil))
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](browserInput()))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	request := awaitBrowser(t, run.Log, 1)
	if w := postRoute(h, "/v1/threads/cancel", api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}, "alice"); w.Code != 200 {
		t.Fatalf("cancel refused: %s", w.Body)
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished
	if w := postRoute(h, "/v1/threads/browser/result", browserReply(run, request, "late result"), "alice"); w.Code != 404 {
		t.Fatalf("late result accepted: %s", w.Body)
	}
}

func TestBrowserAccessOnlyOnExplicitLocalTurns(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	in := sendInput(key)
	in["browser"] = browserInput()["browser"]
	if w := postRoute(h, "/v1/threads/turn", in, "alice"); w.Code != 400 {
		t.Fatalf("cloud browser run accepted: %s", w.Body)
	}
	in = browserInput()
	api.Obj(in["browser"])["token"] = "short"
	if w := postRoute(h, "/v1/threads/turn", in, "alice"); w.Code != 400 {
		t.Fatalf("weak executor token accepted: %s", w.Body)
	}
	features := api.Obj(api.Obj(api.Parsed(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes()))["features"])
	if features["browserTools"] != true {
		t.Fatalf("browser protocol not advertised: %v", features)
	}
}

func TestBrowserScreenshotReachesVisionWithoutEnteringHistory(t *testing.T) {
	sent := make(chan []any, 1)
	h, _, _ := testChatHarness(t, toolTurns(toolCallChunk(0, "screen", domain.BrowserTool, `{"action":"screenshot","tabId":1}`), sent))
	h.models.Catalog.Get().Definition("kimi-k3")["multimodal"] = true
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](browserInput()))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	request := awaitBrowser(t, run.Log, 1)
	var encoded bytes.Buffer
	if err := jpeg.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 2, 2)), nil); err != nil {
		t.Fatal(err)
	}
	screenshot := base64.StdEncoding.EncodeToString(encoded.Bytes())
	input := browserReply(run, request, "Current viewport")
	api.Obj(input["result"])["image"] = "not-base64"
	if w := postRoute(h, "/v1/threads/browser/result", input, "alice"); w.Code != 400 {
		t.Fatalf("invalid screenshot accepted: %s", w.Body)
	}
	api.Obj(input["result"])["image"] = screenshot
	if w := postRoute(h, "/v1/threads/browser/result", input, "alice"); w.Code != 200 {
		t.Fatalf("screenshot refused: %s", w.Body)
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished
	messages := <-sent
	found := false
	for _, message := range messages {
		for _, part := range api.Arr(api.Obj(message)["content"]) {
			if api.Obj(api.Obj(part)["image_url"])["url"] == "data:image/jpeg;base64,"+screenshot {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("vision model did not receive the screenshot: %s", api.Raw(messages))
	}
	w := postRoute(h, "/v1/threads/follow", api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}, "alice")
	if w.Code != 200 || strings.Contains(w.Body.String(), screenshot) || !strings.Contains(w.Body.String(), "Current viewport") {
		t.Fatalf("screenshot history was not text-only: %s", w.Body)
	}
}

func TestBrowserTurnTakesAsManyActionsAsItsTaskNeeds(t *testing.T) {
	// One action a model turn, for more turns than any other turn may take.
	const actions = 3 * engine.MaxTurns
	var turns atomic.Int32
	var toolless atomic.Bool
	sent := make(chan []any, 1)
	h, _, _ := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		json.NewDecoder(r.Body).Decode(&body)
		if body["tools"] == nil {
			toolless.Store(true)
		}
		if turn := turns.Add(1); turn <= actions {
			io.WriteString(w, toolCallChunk(0, fmt.Sprintf("read-%d", turn), domain.BrowserTool, `{"action":"read","tabId":1}`)+"data: [DONE]\n\n")
			return
		}
		sent <- api.Arr(body["messages"])
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n")
	})
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](browserInput()))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	for index := 1; index <= actions; index++ {
		request := awaitBrowser(t, run.Log, index)
		if request.ToolCallID != fmt.Sprintf("read-%d", index) {
			t.Fatalf("wrong action at %d: %+v", index, request)
		}
		if w := postRoute(h, "/v1/threads/browser/result", browserReply(run, request, fmt.Sprintf("Page %d observed", index)), "alice"); w.Code != 200 {
			t.Fatalf("action %d refused: %s", index, w.Body)
		}
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished
	messages := <-sent
	if toolless.Load() {
		t.Fatal("a model turn was asked to answer without its tools")
	}
	if last := toolMessage(messages, fmt.Sprintf("read-%d", actions)); last != fmt.Sprintf("Page %d observed", actions) {
		t.Fatalf("the last action was answered with %q", last)
	}
}

// A later turn of a chat does not read again the pages an earlier reply
// observed: the reply's browser actions are replayed, a page with
// ClearedResult in its place, and a result no longer than that as it was.
func TestALaterTurnDoesNotReadThePagesAnEarlierReplyObserved(t *testing.T) {
	sent := make(chan []any, 2)
	h, _, _ := testChatHarness(t, toolRounds(sent,
		toolCallChunk(0, "read", domain.BrowserTool, `{"action":"read","interactive":true}`),
		toolCallChunk(0, "close", domain.BrowserTool, `{"action":"close","tabId":12}`),
	))
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](browserInput()))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	page := `e1:heading "Tide tables"` + "\n" + filler(10)
	for index, result := range []string{page, "Closed tab 12."} {
		if w := postRoute(h, "/v1/threads/browser/result", browserReply(run, awaitBrowser(t, run.Log, index+1), result), "alice"); w.Code != 200 {
			t.Fatalf("result %d refused: %s", index+1, w.Body)
		}
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished
	if during := <-sent; toolMessage(during, "read") != page {
		t.Fatalf("the run that observed the page was sent %s", api.Raw(during))
	}
	events := eventsIn(t, postRoute(h, "/v1/threads/follow", api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}, "alice"))
	thread := api.Obj(api.Obj(api.Parsed(events[len(events)-1].Metadata))["thread"])
	finishedRun(t, h, "/v1/threads/turn", localInput(run.Thread.ID, thread))
	later := <-sent
	called := map[string]any{}
	for _, m := range later {
		for _, call := range api.Arr(api.Obj(m)["tool_calls"]) {
			called[api.Str(api.Obj(call)["id"])] = api.Obj(api.Obj(call)["function"])["arguments"]
		}
	}
	if called["read"] != `{"action":"read","interactive":true}` || toolMessage(later, "read") != engine.ClearedResult {
		t.Fatalf("the later turn was sent the page the reply observed as %s", api.Raw(later))
	}
	if called["close"] != `{"action":"close","tabId":12}` || toolMessage(later, "close") != `{"text":"Closed tab 12."}` {
		t.Fatalf("the later turn was sent the reply's short result as %s", api.Raw(later))
	}
}

func TestOnlyAResponsesFirstBrowserActionRunsOrIsShown(t *testing.T) {
	// A response that opens more calls than one may.
	var flood strings.Builder
	for index := range 200 {
		flood.WriteString(toolCallChunk(index, fmt.Sprintf("read-%d", index), domain.BrowserTool, `{"action":"read","tabId":1}`))
	}
	sent := make(chan []any, 1)
	h, _, _ := testChatHarness(t, toolRounds(sent, flood.String()))
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](browserInput()))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	request := awaitBrowser(t, run.Log, 1)
	if request.ToolCallID != "read-0" {
		t.Fatalf("the response's first action did not run first: %+v", request)
	}
	if w := postRoute(h, "/v1/threads/browser/result", browserReply(run, request, "Page observed"), "alice"); w.Code != 200 {
		t.Fatalf("result refused: %s", w.Body)
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished
	messages := <-sent
	var called []string
	for _, m := range messages {
		for _, call := range api.Arr(api.Obj(m)["tool_calls"]) {
			called = append(called, api.Str(api.Obj(call)["id"]))
		}
	}
	if !slices.Equal(called, []string{"read-0"}) || toolMessage(messages, "read-0") != "Page observed" {
		t.Fatalf("the model's next turn read its calls as %v: %s", called, api.Raw(messages))
	}
	w := postRoute(h, "/v1/threads/follow", api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}, "alice")
	var shown []string
	for _, e := range eventsIn(t, w) {
		if e.Type == "TOOL_CALL_START" {
			shown = append(shown, e.ToolCallID)
		}
	}
	if !slices.Equal(shown, []string{"read-0"}) {
		t.Fatalf("the caller was shown %v", shown)
	}
}

// A browser task that shows the user questions ends its reply there: the
// model is not asked what to do next, and a browser action its response calls
// after the questions is dropped, since either would act before the user
// answered. An action called before them runs first. Questions their widget
// refuses were never shown, so the task goes on, without the action its
// response called after them, as a chat without a browser goes on once it
// has asked.
func TestABrowserTaskEndsItsReplyOnceItAsksTheUser(t *testing.T) {
	ask := func(index int) string {
		return toolCallChunk(index, "ask", domain.QuestionsWidget, `{"questions":[{"id":"q1","prompt":"Which address?","selection":"single","freeText":true,"options":[{"id":"home","label":"Home"}]}]}`)
	}
	refused := toolCallChunk(0, "refused", domain.QuestionsWidget, `{"questions":[]}`)
	act := func(index int, id string) string {
		return toolCallChunk(index, id, domain.BrowserTool, `{"action":"click","tabId":1,"ref":"e1"}`)
	}
	for name, tc := range map[string]struct {
		turns   []string
		browser bool
		// The model turns the run takes, and the calls its caller is shown.
		taken int
		shown []string
	}{
		"an action called after the questions":  {[]string{ask(0) + act(1, "after"), act(0, "next")}, true, 1, []string{"ask"}},
		"an action called before the questions": {[]string{act(0, "before") + ask(1), act(0, "next")}, true, 1, []string{"before", "ask"}},
		"a completed action without text":       {[]string{act(0, "clicked"), ""}, true, 2, []string{"clicked"}},
		"questions the widget refuses":          {[]string{refused, act(0, "next"), contentChunk("done")}, true, 3, []string{"refused", "next"}},
		"an action called after such questions": {[]string{refused + act(1, "after"), ask(0), act(0, "next")}, true, 2, []string{"refused", "ask"}},
		"a chat without a browser":              {[]string{ask(0), contentChunk("done")}, false, 2, []string{"ask"}},
	} {
		t.Run(name, func(t *testing.T) {
			model := scripted(tc.turns...)
			h, _, _ := testChatHarness(t, model.ServeHTTP)
			h.models.Catalog.Get().EnabledWidgets = []string{domain.QuestionsWidget}
			in := localInput("", priorThread())
			if tc.browser {
				in = browserInput()
			}
			in["widgets"] = []any{domain.QuestionsWidget}
			run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](in))
			if err != nil {
				t.Fatal(err)
			}
			defer run.Log.Frames.Detach()
			// The browser carries out the actions the run should ask it for,
			// and no other.
			acted := 0
			for _, call := range tc.shown {
				if call == "ask" || call == "refused" {
					continue
				}
				acted++
				request := awaitBrowser(t, run.Log, acted)
				if w := postRoute(h, "/v1/threads/browser/result", browserReply(run, request, "Clicked"), "alice"); request.ToolCallID != call || w.Code != 200 {
					t.Fatalf("action %s was asked for as %+v and its result answered %s", call, request, w.Body)
				}
			}
			awaitFrame(t, run.Log, "RUN_FINISHED")
			<-run.Finished
			var shown []string
			for _, e := range eventsIn(t, postRoute(h, "/v1/threads/follow", api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}, "alice")) {
				if e.Type == "TOOL_CALL_START" {
					shown = append(shown, e.ToolCallID)
				}
			}
			if taken := len(model.sent()); taken != tc.taken || !slices.Equal(shown, tc.shown) {
				t.Fatalf("the run took %d model turns and showed its caller %v", taken, shown)
			}
		})
	}
}

func TestBrowserParameterSchemaRejectsInvalidActionsBeforeDispatch(t *testing.T) {
	sent := make(chan []any, 1)
	h, _, _ := testChatHarness(t, toolRounds(sent,
		toolCallChunk(0, "bad-key", domain.BrowserTool, `{"action":"press","tabId":1,"ref":"input","key":"Foo"}`),
		toolCallChunk(0, "no-ref", domain.BrowserTool, `{"action":"fill","tabId":1,"text":"example"}`),
		// A member in another case names the same field as it is sent.
		toolCallChunk(0, "recased", domain.BrowserTool, `{"action":"read","tabId":1,"ACTION":"press","KEY":"F5"}`),
		// A tab the schema refuses is not left out, which would name the current tab.
		toolCallChunk(0, "no-tab", domain.BrowserTool, `{"action":"read","tabId":0}`),
		// Typing goes where the focus is, never to a reference, and needs its text.
		toolCallChunk(0, "type-ref", domain.BrowserTool, `{"action":"type","tabId":1,"ref":"e1","text":"example"}`),
		toolCallChunk(0, "type-empty", domain.BrowserTool, `{"action":"type","tabId":1}`),
	))
	w := postRoute(h, "/v1/threads/turn", browserInput(), "alice")
	events := eventsIn(t, w)
	if eventOfType(events, "BROWSER_TOOL_REQUEST") != nil {
		t.Fatalf("dispatched invalid arguments: %s", w.Body)
	}
	messages := <-sent
	for _, call := range []string{"bad-key", "no-ref", "recased", "no-tab", "type-ref", "type-empty"} {
		if !strings.Contains(toolMessage(messages, call), "parameter schema") {
			t.Fatalf("the model was not told to correct %s: %s", call, api.Raw(messages))
		}
	}
	// The schema the model is sent refuses what dispatch refuses: an empty
	// text, which is not sent, so cannot be typed.
	var declared struct {
		Function struct{ Parameters jsonschema.Schema }
	}
	if err := json.Unmarshal(domain.BrowserDeclaration(), &declared); err != nil {
		t.Fatal(err)
	}
	schema, err := declared.Function.Parameters.Resolve(nil)
	if err != nil {
		t.Fatal(err)
	}
	if schema.Validate(api.Parsed([]byte(`{"action":"type","tabId":1,"text":""}`))) == nil {
		t.Fatal("the model is told it may type an empty text")
	}
}

// Typing at the focus and the keys beyond the arrows reach the executor as
// the model wrote them.
func TestBrowserTypingAndFurtherKeysReachTheExecutor(t *testing.T) {
	h, _, _ := testChatHarness(t, toolRounds(make(chan []any, 1),
		toolCallChunk(0, "type", domain.BrowserTool, `{"action":"type","tabId":1,"text":"Enjoy your life"}`),
		toolCallChunk(0, "space", domain.BrowserTool, `{"action":"press","tabId":1,"ref":"e4","key":"Space"}`),
	))
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](browserInput()))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	typed := awaitBrowser(t, run.Log, 1)
	if typed.Action.Action != "type" || typed.Action.TabID != 1 || typed.Action.Ref != "" || typed.Action.Text == nil || *typed.Action.Text != "Enjoy your life" {
		t.Fatalf("typing reached the executor as %+v", typed.Action)
	}
	if w := postRoute(h, "/v1/threads/browser/result", browserReply(run, typed, "Typed"), "alice"); w.Code != 200 {
		t.Fatalf("result refused: %s", w.Body)
	}
	pressed := awaitBrowser(t, run.Log, 2)
	if pressed.Action != (domain.BrowserAction{Action: "press", TabID: 1, Ref: "e4", Key: "Space"}) {
		t.Fatalf("the key reached the executor as %+v", pressed.Action)
	}
}
