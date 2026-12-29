package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/pages"
)

func TestCanonicalizeWidgetArgumentsRecursive(t *testing.T) {
	var parsed map[string]any
	json.Unmarshal([]byte(domain.CanonicalizeWidgetArguments(`{"outer":"{\"inner\":\"[1,2,3]\"}"}`)), &parsed)
	outer, _ := parsed["outer"].(map[string]any)
	if inner, _ := outer["inner"].([]any); len(inner) != 3 {
		t.Fatalf("expected inner array of length 3, got %v", parsed)
	}
}

func TestCanonicalizeWidgetArgumentsPreservesLargeNumbers(t *testing.T) {
	const large = "9007199254740993"
	got := domain.CanonicalizeWidgetArguments(`{"id":` + large + `,"nested":"{\"id\":` + large + `}"}`)
	if !strings.Contains(got, `"id":`+large) || !strings.Contains(got, `"nested":{"id":`+large+`}`) {
		t.Fatalf("numbers were not preserved: %s", got)
	}
}

func catalogWidgets(names ...string) map[string]domain.Widget {
	widgets := map[string]domain.Widget{}
	for _, w := range domain.WidgetCatalog() {
		for _, name := range names {
			if w.Name == name {
				widgets[name] = w
			}
		}
	}
	return widgets
}

// invokeWidget runs one widget call and returns what the model reads and the
// results the caller was sent.
func invokeWidget(t *testing.T, set *engine.Toolset, call engine.ToolCall) (string, []string) {
	t.Helper()
	out := &engine.Stream{Run: engine.NewLog("00")}
	var results []string
	out.Observe = func(e domain.Event, _ string) {
		if result, ok := e.(domain.ToolCallResult); ok {
			results = append(results, string(result.Content))
		}
	}
	var reply struct {
		Content string `json:"content"`
	}
	json.Unmarshal(engine.Invoke(context.Background(), out, set, call), &reply)
	return reply.Content, results
}

func widgetToolset() *engine.Toolset {
	return &engine.Toolset{Widgets: catalogWidgets("render_artifact_preview"), Local: func(context.Context, engine.ToolCall) (any, error) { return "[rendered for the user]", nil }}
}

func TestWidgetSchemaViolationIsReportedToTheModel(t *testing.T) {
	set := widgetToolset()
	call := engine.ToolCall{ID: "c1", Name: "render_artifact_preview", Args: `{"title":"Demo","source":"<p>hi</p>"}`}
	for attempt := 1; attempt <= domain.MaxWidgetRetries+1; attempt++ {
		model, shown := invokeWidget(t, set, call)
		if len(shown) != 1 || api.Obj(api.Parsed([]byte(shown[0])))["status"] != "error" {
			t.Fatalf("attempt %d: the caller was sent %q", attempt, shown)
		}
		if attempt > domain.MaxWidgetRetries {
			if model != `{"status":"executed"}` {
				t.Fatalf("retries were not capped at %d: %s", domain.MaxWidgetRetries, model)
			}
			continue
		}
		payload := api.Obj(api.Parsed([]byte(model)))
		message := api.Str(payload["error"])
		if payload["status"] != "error" || !strings.HasPrefix(message, "The arguments for render_artifact_preview did not match the tool's parameter schema and the component was not displayed: ") ||
			!strings.Contains(message, "source") || strings.Contains(message, "validating root") || !strings.HasSuffix(message, "Call render_artifact_preview again with corrected arguments that match the schema exactly.") {
			t.Fatalf("attempt %d: the model read %s", attempt, model)
		}
	}
	if model, _ := invokeWidget(t, widgetToolset(), engine.ToolCall{ID: "c2", Name: "render_artifact_preview", Args: `{"source":`}); !strings.Contains(model, "the component was not displayed: arguments are not valid JSON. Call") {
		t.Fatalf("unparseable arguments read as %s", model)
	}
}

func TestRenderImageRefusesSourcesTheClientCannotLoad(t *testing.T) {
	localCalls := 0
	draw := func(source string) (string, []string) {
		// Each call is a distinct attempt, not another retry in the same run.
		set := &engine.Toolset{Widgets: catalogWidgets("render_image"), Local: func(context.Context, engine.ToolCall) (any, error) {
			localCalls++
			return "[rendered for the user]", nil
		}}
		arguments := string(api.Raw(api.Object{"images": []any{api.Object{"url": source, "caption": "A generated image"}}}))
		return invokeWidget(t, set, engine.ToolCall{ID: "image", Name: "render_image", Args: arguments})
	}
	// These identify files or attachments, not images that the client can load
	// through its remote-image route. In particular, an exported Bunker file is
	// already attached to the reply; its id and local path are not image URLs.
	for _, source := range []string{
		"",
		"att_generated",
		"attachment://att_generated",
		"frames/contact-sheet.png",
		"/workspace/chats/example/contact-sheet.png",
		"file:///workspace/chats/example/contact-sheet.png",
		"sandbox:/mnt/data/contact-sheet.png",
		"/v1/attachments/get",
	} {
		model, shown := draw(source)
		if model == "[rendered for the user]" {
			t.Errorf("source %q was acknowledged as rendered", source)
			continue
		}
		payload := api.Obj(api.Parsed([]byte(model)))
		if payload["status"] != "error" || !strings.Contains(api.Str(payload["error"]), "url") {
			t.Errorf("source %q read as %s", source, model)
		}
		if len(shown) != 1 || api.Obj(api.Parsed([]byte(shown[0])))["status"] != "error" {
			t.Errorf("source %q sent the caller %q", source, shown)
		}
	}
	if localCalls != 0 {
		t.Errorf("unreadable image sources reached the renderer %d times", localCalls)
	}
	for _, source := range []string{
		"https://images.example/contact-sheet.png?signature=abc",
		"data:image/png;base64,AQID",
	} {
		model, shown := draw(source)
		if model != "[rendered for the user]" || len(shown) != 1 || shown[0] != `"[rendered for the user]"` {
			t.Errorf("loadable source %q read as %q and showed %q", source, model, shown)
		}
	}
}

func TestWidgetRetriesAreCountedPerNameWithinRun(t *testing.T) {
	set := widgetToolset()
	set.Widgets = catalogWidgets("render_artifact_preview", "render_stat_cards")
	var wg sync.WaitGroup
	var mu sync.Mutex
	told := map[string]int{}
	for range 4 {
		for _, call := range []engine.ToolCall{{ID: "a", Name: "render_artifact_preview", Args: `{}`}, {ID: "s", Name: "render_stat_cards", Args: `{"stats":[]}`}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				out := &engine.Stream{Run: engine.NewLog("00")}
				if strings.Contains(string(engine.Invoke(context.Background(), out, set, call)), "did not match") {
					mu.Lock()
					told[call.Name]++
					mu.Unlock()
				}
			}()
		}
	}
	wg.Wait()
	if told["render_artifact_preview"] != domain.MaxWidgetRetries || told["render_stat_cards"] != domain.MaxWidgetRetries {
		t.Fatalf("the model was told %v", told)
	}
}

func TestCallersCopyReadsRepairedArguments(t *testing.T) {
	for _, tc := range []struct{ name, args, content, want string }{
		{"web_search", `{"query":"cats"} Now searching...`, `{"results":[]}`, `{"query":"cats","results":[]}`},
		{"web_fetch", `{"urls":["https://a.test"]} Now fetching...`, `{"results":[{"url":"https://a.test","status":"failed","error":"timeout"}]}`,
			`{"failed":[{"error":"timeout","url":"https://a.test"}],"pages":[],"text":"","title":"Fetched page","url":"https://a.test"}`},
	} {
		if got := string(api.Raw(domain.NormalizeToolResult(tc.name, tc.args, tc.content))); got != tc.want {
			t.Errorf("%s with arguments %q was shown as %s, want %s", tc.name, tc.args, got, tc.want)
		}
	}
}

// statsThread is a chat with a stat card whose arguments miss a required
// field, one whose arguments are valid, and one with fields no property
// declares. Its stored copy carries marks the
// harness would not set now: on the valid card and on a widget no longer
// declared.
func statsThread() api.Object {
	return api.Object{"title": "Stats", "createdAt": "2026-01-01T00:00:00Z", "model": "kimi-k3", "messages": []any{
		api.Object{"id": "u1", "role": "user", "content": "show the counts", "createdAt": "2026-01-01T00:00:01Z"},
		api.Object{"id": "a1", "role": "assistant", "content": "Here they are.", "createdAt": "2026-01-01T00:00:02Z", "timeline": []any{
			api.Object{"id": "bad", "toolCallId": "bad", "type": "tool_call", "name": "render_stat_cards", "arguments": `{"stats":[{"label":"Count"}]}`, "complete": true},
			api.Object{"id": "good", "toolCallId": "good", "type": "tool_call", "name": "render_stat_cards", "arguments": `{"stats":[{"label":"Count","value":1}]}`, "complete": true, "invalidArguments": true},
			api.Object{"id": "extra", "toolCallId": "extra", "type": "tool_call", "name": "render_stat_cards", "arguments": `{"stats":[{"label":"Count","value":1,"unit":"%"}],"title":"Counts"}`, "complete": true},
			api.Object{"id": "retired", "toolCallId": "retired", "type": "tool_call", "name": "render_retired", "arguments": `{}`, "complete": true, "invalidArguments": true},
			api.Object{"id": "text", "type": "content", "content": "Here they are."},
		}},
	}}
}

// A client offers to regenerate a widget's arguments when the widget's
// current declaration refuses them, wherever it reads the chat from.
func TestEveryViewMarksWidgetArgumentsTheDeclarationRefuses(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	shares := fakeShares(t, h)
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat-1")] = domain.StoredRow{ID: "chat-1", ETag: "1", Data: api.Raw(statsThread())}
	marks := func(view string, messages any) {
		t.Helper()
		list := api.Arr(messages)
		if len(list) < 2 {
			t.Fatalf("%s holds %v", view, messages)
		}
		marked := map[string]any{}
		for _, b := range api.Arr(api.Obj(list[1])["timeline"]) {
			if flag, ok := api.Obj(b)["invalidArguments"]; ok {
				marked[api.Str(api.Obj(b)["id"])] = flag
			}
		}
		if !reflect.DeepEqual(marked, map[string]any{"bad": true}) {
			t.Fatalf("%s marked %v", view, marked)
		}
	}
	body := func(w *httptest.ResponseRecorder) api.Object {
		t.Helper()
		if w.Code != 200 {
			t.Fatalf("HTTP %d %s", w.Code, w.Body.String())
		}
		return api.Obj(api.Parsed(w.Body.Bytes()))
	}
	marks("the thread view", body(postRoute(h, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": "chat-1"}, "alice"))["messages"])
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", continueInput(key, "chat-1"), "alice"))
	marks("the run's snapshot", eventOfType(events, "MESSAGES_SNAPSHOT").Messages)
	marks("the transcript", api.Obj(body(postRoute(h, "/v1/threads/transcript", api.Object{"key": keyBase64(key), "threadId": "chat-1"}, "alice"))["thread"])["messages"])
	link := api.Str(body(postRoute(h, "/v1/threads/share", api.Object{"key": keyBase64(key), "threadId": "chat-1"}, "alice"))["url"])
	uploaded, count := shares.uploaded("chat-1")
	if count != 1 {
		t.Fatalf("%d shares were uploaded", count)
	}
	marks("the share", api.Obj(api.Parsed(sharedPayload(t, link, uploaded)))["messages"])
	marks("the device run", endedThread(t, h, localInput("", statsThread()), "RUN_FINISHED")["messages"])
	marks("the device operation", deviceOperation(t, h, "/v1/threads/update", statsThread(), api.Object{"id": "chat-2", "title": "Renamed"}, "")["messages"])
	device := statsThread()
	device["id"] = "chat-3"
	marks("the upgrade", api.Obj(upgraded(t, h, "alice", device)[0])["messages"])
}

func TestValidWidgetArgumentsAreAcknowledged(t *testing.T) {
	set := widgetToolset()
	model, shown := invokeWidget(t, set, engine.ToolCall{ID: "c1", Name: "render_artifact_preview", Args: `{"title":"Demo","source":{"type":"html","html":"<p>hi</p>"}}`})
	if model != "[rendered for the user]" || len(shown) != 1 || shown[0] != `"[rendered for the user]"` {
		t.Fatalf("a valid widget read as %q and showed %q", model, shown)
	}
	extra := `{"title":"Demo","theme":"dark","source":{"type":"html","html":"<p>hi</p>","language":"html"}}`
	if model, shown := invokeWidget(t, set, engine.ToolCall{ID: "c3", Name: "render_artifact_preview", Args: extra}); model != "[rendered for the user]" || len(shown) != 1 {
		t.Fatalf("a widget with undeclared fields read as %q and showed %q", model, shown)
	}
	for _, source := range []string{
		`{"type":"svg","svg":"<svg viewBox=\"0 0 10 10\"><circle cx=\"5\" cy=\"5\" r=\"4\"/></svg>"}`,
		`{"type":"mermaid","mermaid":"flowchart TD\n  A --> B"}`,
		`{"type":"code","code":"print(1)","language":"python","filename":"one.py"}`,
	} {
		if model, _ := invokeWidget(t, set, engine.ToolCall{ID: "c4", Name: "render_artifact_preview", Args: `{"title":"Kind","source":` + source + `}`}); model != "[rendered for the user]" {
			t.Errorf("an artifact of source %s read as %q", source, model)
		}
	}
	if model, _ := invokeWidget(t, set, engine.ToolCall{ID: "c2", Name: "render_unknown", Args: `{"anything":1}`}); model != `{"error":"unknown tool"}` {
		t.Fatalf("an unknown widget read as %q", model)
	}
}

// The measured prompt enables the weather card, and a turn offers it, with
// its hint, only when its client draws it.
func TestTheWeatherCardIsOfferedOnlyWhenTheClientDrawsIt(t *testing.T) {
	model := scripted(contentChunk("It is sunny."))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	h.models.Catalog.Get().EnabledWidgets = domain.BuiltInPrompt().GenUI.EnabledWidgets
	drawn := sendInput(key)
	drawn["widgets"] = []any{"render_weather"}
	finishedRun(t, h, "/v1/threads/turn", drawn)
	finishedRun(t, h, "/v1/threads/turn", sendInput(key))
	sent := model.sent()
	if len(sent) != 2 || !reflect.DeepEqual(offered(sent[0]), []string{"render_weather"}) || len(offered(sent[1])) != 0 {
		t.Fatalf("the turns were offered %v", sent)
	}
	hint := catalogWidgets("render_weather")["render_weather"].Hint
	if system := api.Str(api.Obj(api.Arr(sent[0]["messages"])[0])["content"]); hint == "" || !strings.Contains(system, "\n- render_weather: "+hint) {
		t.Fatalf("the system prompt gives no weather card hint: %s", system)
	}
}

// A weather card's arguments that the card cannot draw are sent back to the
// model, naming what is wrong.
func TestWeatherArgumentsTheDeclarationRefusesAreSentBackToTheModel(t *testing.T) {
	valid := `{"location":"San Francisco, CA","unit":"fahrenheit","current":{"temperature":64,"condition":"Partly cloudy","icon":"partly_cloudy","isDay":false,"feelsLike":62.5,"humidity":72,"windSpeed":12,"windUnit":"mph","precipitationChance":10},` +
		`"high":68,"low":55,"hourly":[{"time":"3 PM","temperature":65,"icon":"cloudy","precipitationChance":20}],"daily":[{"day":"Mon","high":68,"low":55,"icon":"rain","precipitationChance":60}],"asOf":"Updated 2:15 PM","source":"weather.gov"}`
	draw := func(args string) string {
		set := &engine.Toolset{Widgets: catalogWidgets("render_weather"), Local: func(context.Context, engine.ToolCall) (any, error) { return "[rendered for the user]", nil }}
		model, _ := invokeWidget(t, set, engine.ToolCall{ID: "w", Name: "render_weather", Args: args})
		return model
	}
	if model := draw(valid); model != "[rendered for the user]" {
		t.Fatalf("a weather card the search filled read as %s", model)
	}
	for _, tc := range []struct{ problem, args, field string }{
		{"an icon outside the set", strings.Replace(valid, `"icon":"rain"`, `"icon":"sunny"`, 1), "icon"},
		{"humidity over 100 percent", strings.Replace(valid, `"humidity":72`, `"humidity":140`, 1), "humidity"},
		{"no unit", strings.Replace(valid, `"unit":"fahrenheit",`, "", 1), "unit"},
		{"thirteen hours", strings.Replace(valid, `"hourly":[`, `"hourly":[`+strings.Repeat(`{"time":"4 PM","temperature":66,"icon":"clear"},`, 12), 1), "hourly"},
	} {
		message := api.Str(api.Obj(api.Parsed([]byte(draw(tc.args))))["error"])
		if !strings.HasPrefix(message, "The arguments for render_weather did not match") || !strings.Contains(message, tc.field) {
			t.Errorf("a weather card with %s read as %q", tc.problem, message)
		}
	}
}

func TestTheStockCardIsOfferedOnlyWhenTheClientDrawsIt(t *testing.T) {
	model := scripted(contentChunk("NVDA is at $140."))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	h.models.Catalog.Get().EnabledWidgets = domain.BuiltInPrompt().GenUI.EnabledWidgets
	drawn := sendInput(key)
	drawn["widgets"] = []any{"render_stock"}
	finishedRun(t, h, "/v1/threads/turn", drawn)
	finishedRun(t, h, "/v1/threads/turn", sendInput(key))
	sent := model.sent()
	if len(sent) != 2 || !reflect.DeepEqual(offered(sent[0]), []string{"render_stock"}) || len(offered(sent[1])) != 0 {
		t.Fatalf("the turns were offered %v", sent)
	}
	hint := catalogWidgets("render_stock")["render_stock"].Hint
	if system := api.Str(api.Obj(api.Arr(sent[0]["messages"])[0])["content"]); hint == "" || !strings.Contains(system, "\n- render_stock: "+hint) {
		t.Fatalf("the system prompt gives no stock card hint: %s", system)
	}
}

func TestStockArgumentsTheDeclarationRefusesAreSentBackToTheModel(t *testing.T) {
	valid := `{"symbol":"NVDA","name":"NVIDIA Corporation","exchange":"NASDAQ","currency":"USD","price":140.25,"change":3.15,"changePercent":2.3,"marketState":"open","range":"1D","updatedAt":"Dec 27, 2:15 PM EST","previousClose":137.1,"open":137.8,"dayHigh":141.0,"dayLow":137.4,"fiftyTwoWeekHigh":152.89,"fiftyTwoWeekLow":75.61,"volume":"42.8M","marketCap":"$3.42T","peRatio":54.2,"points":[{"label":"9:30 AM","price":137.8},{"label":"12:00 PM","price":139.5},{"label":"2:15 PM","price":140.25}]}`
	draw := func(args string) string {
		set := &engine.Toolset{Widgets: catalogWidgets("render_stock"), Local: func(context.Context, engine.ToolCall) (any, error) { return "[rendered for the user]", nil }}
		model, _ := invokeWidget(t, set, engine.ToolCall{ID: "w", Name: "render_stock", Args: args})
		return model
	}
	if model := draw(valid); model != "[rendered for the user]" {
		t.Fatalf("a valid stock card read as %s", model)
	}
	for _, tc := range []struct{ problem, args, field string }{
		{"invalid marketState", strings.Replace(valid, `"marketState":"open"`, `"marketState":"halted"`, 1), "marketState"},
		{"missing price", strings.Replace(valid, `"price":140.25,`, "", 1), "price"},
		{"single point series", strings.Replace(valid, `[{"label":"9:30 AM","price":137.8},{"label":"12:00 PM","price":139.5},{"label":"2:15 PM","price":140.25}]`, `[{"label":"9:30 AM","price":137.8}]`, 1), "points"},
	} {
		message := api.Str(api.Obj(api.Parsed([]byte(draw(tc.args))))["error"])
		if !strings.HasPrefix(message, "The arguments for render_stock did not match") || !strings.Contains(message, tc.field) {
			t.Errorf("a stock card with %s read as %q", tc.problem, message)
		}
	}
}

// A retried link preview reads the page its new arguments name, as a first
// call does, and keeps what it read in place of the refusal.
func TestARetriedLinkPreviewReadsItsPage(t *testing.T) {
	original, fixed := `{"url":"https://example.com/post"}`, `{"url":"https://example.com/post","title":"A post"}`
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(api.Object{"choices": []api.Object{{"message": api.Object{"content": fixed}}}})
	})
	asked := make(chan string, 1)
	h.attachments.Pages = &testPages{details: map[string]*pages.Details{"https://example.com/post": detailsOf("The Post", "About it", "Example", "https://example.com/i.png")}, read: asked}
	h.models.Catalog.Get().EnabledWidgets = []string{"render_link_preview"}
	refused := domain.WidgetFailure(catalogWidgets("render_link_preview")["render_link_preview"], original)
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat")] = domain.StoredRow{ID: "chat", ETag: "1", Data: api.Raw(api.Object{"createdAt": api.Timestamp(), "title": "Links", "titleState": "manual", "model": "kimi-k3", "messages": []any{
		api.Object{"id": "user", "role": "user", "content": "link the post", "createdAt": api.Timestamp()},
		api.Object{"id": "assistant", "role": "assistant", "content": "Here it is.", "createdAt": api.Timestamp(), "timeline": []any{
			api.Object{"type": "content", "id": "text", "content": "Here it is."},
			api.Object{"type": "tool_call", "id": "call", "toolCallId": "call", "name": "render_link_preview", "arguments": original, "complete": true, "result": refused},
		}},
	}})}
	in := sendInput(key)
	in["threadId"], in["kind"], in["toolCallId"], in["widgets"] = "chat", "retryToolCall", "call", []any{"render_link_preview"}
	delete(in, "content")
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", in, "alice"))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("the retry failed: %+v", last)
	}
	select {
	case got := <-asked:
		if got != "https://example.com/post" {
			t.Fatalf("the retry read %s", got)
		}
	default:
		t.Fatal("the retry read no page")
	}
	want := api.Parsed(api.Raw(api.Object{"url": "https://example.com/post", "title": "The Post", "description": "About it", "siteName": "Example", "image": "https://example.com/i.png"}))
	if shown := eventOfType(events, "TOOL_CALL_RESULT"); shown == nil || shown.ToolCallID != "call" || !reflect.DeepEqual(api.Parsed(shown.Content), want) {
		t.Fatalf("the retry showed %+v", shown)
	}
	row, _ := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", "chat")
	if call := mustRead(domain.ReadThreadRow(row)).Messages[1].Timeline[1]; call.Arguments != fixed || !reflect.DeepEqual(api.Parsed(call.Result), want) {
		t.Fatalf("the retried widget was stored with arguments %s and result %s", call.Arguments, call.Result)
	}
}

// A link preview in an old chat holds no page details; its client reads
// them for a caller with chat access, signed in or not, as the widget's call
// reads them.
func TestALinkPreviewReadsItsPageDetails(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	asked := make(chan string, 2)
	details := detailsOf("The Post", "About it", "Example", "https://example.com/i.png")
	details.URL = "https://example.com/posts/the-post"
	h.attachments.Pages = &testPages{details: map[string]*pages.Details{"https://example.com/post": details}, read: asked}
	w := postRoute(h, "/v1/metadata/link", api.Object{"url": "https://example.com/post"}, "")
	if want := `{"description":"About it","image":"https://example.com/i.png","siteName":"Example","title":"The Post","url":"https://example.com/post"}` + "\n"; w.Code != 200 || w.Body.String() != want {
		t.Fatalf("the details: HTTP %d %s", w.Code, w.Body.String())
	}
	select {
	case got := <-asked:
		if got != "https://example.com/post" {
			t.Fatalf("the page read was %s", got)
		}
	default:
		t.Fatal("no page was read")
	}
	if w := postRoute(h, "/v1/metadata/link", api.Object{"url": " "}, ""); w.Code != 400 || !strings.Contains(w.Body.String(), "BAD_REQUEST") || len(asked) != 0 {
		t.Fatalf("a link without a URL: HTTP %d %s", w.Code, w.Body.String())
	}
}

// A site's favicon is sent as the protocol names it, and only to a caller
// with chat access.
func TestAFaviconIsReadForACallerWithChatAccess(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	asked := make(chan string, 2)
	h.attachments.Pages = &testPages{favicon: &pages.Favicon{Status: pages.FaviconFound, Bytes: []byte("icon"), ContentType: "image/png"}, read: asked}
	w := postRoute(h, "/v1/metadata/favicon", api.Object{"url": "https://example.com/post"}, "alice")
	if want := `{"status":"found","favicon_bytes":"aWNvbg==","favicon_content_type":"image/png"}` + "\n"; w.Code != 200 || w.Body.String() != want || <-asked != "https://example.com/post" {
		t.Fatalf("the favicon: HTTP %d %s", w.Code, w.Body.String())
	}
	r := httptest.NewRequest("POST", "/v1/metadata/favicon", bytes.NewReader(api.Raw(api.Object{"url": "https://example.com/post"})))
	r.Header.Set("Authorization", "Bearer clerk-alice")
	r.Header.Set("Content-Type", "application/json")
	refused := httptest.NewRecorder()
	h.routes().ServeHTTP(refused, r)
	if refused.Code == 200 || len(asked) != 0 {
		t.Fatalf("a caller without chat access read a favicon: HTTP %d %s", refused.Code, refused.Body.String())
	}
}
