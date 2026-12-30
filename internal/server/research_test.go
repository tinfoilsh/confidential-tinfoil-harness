package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
)

// modelTurns is a model that answers its turns in order, the last of them
// again for every turn after, and keeps what each turn was sent.
type modelTurns struct {
	mu     sync.Mutex
	turns  []string
	bodies []api.Object
}

func scripted(turns ...string) *modelTurns { return &modelTurns{turns: turns} }

func (m *modelTurns) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body api.Object
	json.NewDecoder(r.Body).Decode(&body)
	m.mu.Lock()
	m.bodies = append(m.bodies, body)
	answer := m.turns[min(len(m.bodies), len(m.turns))-1]
	m.mu.Unlock()
	io.WriteString(w, answer+"data: [DONE]\n\n")
}

// sent is what each turn the model took was sent.
func (m *modelTurns) sent() []api.Object {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.bodies)
}

// contentChunk is one streamed chunk of a model's text.
func contentChunk(text string) string {
	return "data: " + string(api.Raw(api.Object{"choices": []api.Object{{"delta": api.Object{"content": text}}}})) + "\n\n"
}

// offered are the names of the tools a model turn was offered.
func offered(body api.Object) []string {
	names := []string{}
	for _, tool := range api.Arr(body["tools"]) {
		names = append(names, api.Str(api.Obj(api.Obj(tool)["function"])["name"]))
	}
	return names
}

// lastMessage is the text of the last message a model turn was sent.
func lastMessage(body api.Object) string {
	messages := api.Arr(body["messages"])
	return api.Str(api.Obj(messages[len(messages)-1])["content"])
}

// researchInput is the first turn of a new chat, researched.
func researchInput(key auth.ContentKey) api.Object {
	in := sendInput(key)
	api.Obj(in["options"])["research"] = true
	return in
}

// lighthouses is a web search enclave whose every search finds the page
// about the query at https://lights.test/<query>.
func lighthouses(t *testing.T, content string) {
	serveWebsearch(t, func(_ string, args map[string]any) (*mcp.CallToolResult, any) {
		query := api.Str(args["query"])
		return nil, api.Object{"results": []api.Object{{"title": "Lighthouses of " + query, "url": "https://lights.test/" + query, "content": query + " " + content}}}
	})
}

// researchStarted is when alice last started a research, as the control
// plane counts them.
func researchStarted(rows *memoryRows) (time.Time, bool) {
	rows.cp.Mu.Lock()
	defer rows.cp.Mu.Unlock()
	starts := rows.cp.ResearchStarts["alice"]
	if len(starts) == 0 {
		return time.Time{}, false
	}
	return starts[len(starts)-1], true
}

// A research plans and searches with what it writes shown as its thinking,
// is asked once to check what it found, then writes its report without
// tools: the reply's only text, citing the page it read. The question and
// the reply record the research, and the caller's hour counts it.
func TestAResearchShowsItsWorkAsThinkingAndAnswersWithACitedReport(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(
		contentChunk("Plan: count the lighthouses.")+toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		contentChunk("Found the count."),
		contentChunk(" Covered."),
		contentChunk("Maine has 65 lighthouses [Lighthouses of maine](https://lights.test/maine)."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	events := finishedRun(t, h, "/v1/threads/turn", researchInput(key))
	chat := storedChat(t, rows, key, events[0].ThreadID)
	if question := chat.Messages[0]; question.Research == nil {
		t.Fatalf("the question was stored as %+v", question)
	}
	reply := chat.Messages[1]
	report := "Maine has 65 lighthouses [Lighthouses of maine](https://lights.test/maine)."
	steps := []string{}
	for _, block := range reply.Timeline {
		steps = append(steps, block.Type+":"+block.Content+block.Name)
	}
	if want := []string{"thinking:Plan: count the lighthouses.", "tool_call:web_search", "thinking:Found the count. Covered.", "content:" + report}; reply.Content != report || !reflect.DeepEqual(steps, want) {
		t.Fatalf("the reply holds %q with the steps %q", reply.Content, steps)
	}
	if reply.Research == nil || reply.Research.Version != 3 || len(reply.Annotations) != 1 || reply.Annotations[0].URLCitation.URL != "https://lights.test/maine" {
		t.Fatalf("the reply records research %+v and annotations %+v", reply.Research, reply.Annotations)
	}
	var metadata domain.RunMetadata
	if json.Unmarshal(events[len(events)-1].Metadata, &metadata) != nil || len(metadata.Messages) != 1 || metadata.Messages[0].Research == nil {
		t.Fatalf("the run committed %s", events[len(events)-1].Metadata)
	}
	sent := model.sent()
	if len(sent) != 4 {
		t.Fatalf("the model took %d turns", len(sent))
	}
	system := api.Str(api.Obj(api.Arr(sent[0]["messages"])[0])["content"])
	wantTools := []string{"web_search", "web_fetch", domain.ResearchSubtopicsTool}
	if !strings.Contains(system, "deep research") || strings.Contains(system, "Avoid repeating equivalent searches") || !reflect.DeepEqual(offered(sent[0]), wantTools) {
		t.Fatalf("the research was offered %v under the system prompt %q", offered(sent[0]), system)
	}
	if !strings.Contains(lastMessage(sent[2]), "Do not conclude prematurely") || !reflect.DeepEqual(offered(sent[2]), wantTools) {
		t.Fatalf("the third turn was told %q", lastMessage(sent[2]))
	}
	if !strings.Contains(lastMessage(sent[3]), "Write the report now") || sent[3]["tools"] != nil {
		t.Fatalf("the report was asked for with %q and the tools %v", lastMessage(sent[3]), offered(sent[3]))
	}
	if _, counted := researchStarted(rows); !counted {
		t.Fatal("the research was not counted")
	}
}

func TestRetryWritesOnlyTheMissingResearchReport(t *testing.T) {
	const route = "/v1/threads/turn"
	const report = "Maine has 65 lighthouses [source](https://lights.test/maine)."
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(
		toolCallChunk(0, "s", "web_search", `{"query":"maine"}`),
		contentChunk("Found the count."), contentChunk("Checked."),
		contentChunk("    "), "", "data: {malformed\n\n", contentChunk(report),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	useBunker(h)
	in := researchInput(key)
	thread := api.Str(in["threadId"])
	var replyID string
	for attempt, code := range []string{"EMPTY_REPLY", "EMPTY_REPLY", "UPSTREAM_REFUSED"} {
		events := eventsIn(t, postRoute(h, route, in, "alice"))
		if last := events[len(events)-1]; last.Type != "RUN_ERROR" || last.Code != code || last.Action != api.ActionRetry {
			t.Fatalf("attempt %d ended with %s %s %s", attempt, last.Type, last.Code, last.Action)
		}
		reply := storedChat(t, rows, key, thread).Messages[1]
		if reply.Research != nil || !domain.ValueOr(reply.IsError, false) || reply.Timeline[0].Name != "web_search" {
			t.Fatalf("empty report left %+v", reply)
		}
		if attempt == 0 {
			replyID = reply.ID
		}
		in = continueTurn(key, thread, "")
		in["kind"], in["widgets"], in["bunker"] = "retry", []string{domain.ArtifactWidget}, true
		in["options"] = api.Object{"webSearch": true, "research": true, "timers": true, "connectors": true}
		h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}
	}
	finishedRun(t, h, route, in)
	sent := model.sent()
	if len(sent) != 7 || !strings.Contains(lastMessage(sent[3]), "Write the report now") {
		t.Fatalf("expected one investigation and three report retries, got %d requests", len(sent))
	}
	for _, retry := range sent[4:] {
		if retry["tools"] != nil || !strings.Contains(lastMessage(retry), "Write the report now") ||
			!strings.Contains(toolMessage(api.Arr(retry["messages"]), "s"), "65 lighthouses") {
			t.Fatalf("report retry did not reuse the search without tools: %v", retry["messages"])
		}
	}
	chat := storedChat(t, rows, key, thread)
	reply := chat.Messages[1]
	if len(chat.Messages) != 2 || reply.ID != replyID || reply.Content != report || reply.Research == nil ||
		domain.ValueOr(reply.IsError, true) || len(reply.Annotations) != 1 {
		t.Fatalf("retry left %+v", reply)
	}
	if w := postRoute(h, route, researchInput(key), "alice"); w.Code != http.StatusTooManyRequests || !strings.Contains(w.Body.String(), "RESEARCH_LIMIT_REACHED") {
		t.Fatalf("a new investigation after recovery: HTTP %d %s", w.Code, w.Body.String())
	}
}

func TestAPublishedArtifactCanBeTheWholeResearchReport(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(
		toolCallChunk(0, "s", "web_search", `{"query":"maine"}`),
		contentChunk("Found the count."), contentChunk("Checked."),
		toolCallChunk(0, "report", domain.ArtifactWidget, markdownArtifact("Maine")), "",
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	events := finishedRun(t, h, "/v1/threads/turn", artifactResearch(h, key))
	reply := storedChat(t, rows, key, events[0].ThreadID).Messages[1]
	if reply.Research == nil || reply.Content != "" || toolResult(events, "report")["artifactId"] == nil {
		t.Fatalf("missing artifact-only report: %+v", reply)
	}
}

func TestRetryAfterACallInsteadOfAReportUsesOnlyRecordedResults(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(
		toolCallChunk(0, "searched", "web_search", `{"query":"maine"}`),
		contentChunk("Found the count."), contentChunk("Checked."),
		toolCallChunk(0, "unexecuted", "web_search", `{"query":"ohio"}`),
		contentChunk("Maine has 65 lighthouses."),
	)
	h, _, key := testChatHarness(t, model.ServeHTTP)
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", researchInput(key), "alice"))
	if last := events[len(events)-1]; last.Code != "MAX_TURNS" {
		t.Fatalf("unexpected end of research: %s %s", last.Type, last.Code)
	}
	retry := continueTurn(key, events[0].ThreadID, "")
	retry["kind"] = "retry"
	finishedRun(t, h, "/v1/threads/turn", retry)
	sent := model.sent()
	last := sent[len(sent)-1]
	messages := api.Arr(last["messages"])
	if last["tools"] != nil || !strings.Contains(toolMessage(messages, "searched"), "65 lighthouses") ||
		strings.Contains(string(api.Raw(messages)), "unexecuted") {
		t.Fatalf("unexpected evidence on retry: %v", messages)
	}
}

// artifactResearch is the first turn of a new chat, researched by a client
// that draws the artifact widget.
func artifactResearch(h *harness, key auth.ContentKey) api.Object {
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}
	in := researchInput(key)
	in["widgets"] = []any{domain.ArtifactWidget}
	return in
}

// A research whose client draws the artifact widget is offered it only once
// the report is asked for, writes the report in it, and then replies with
// what it found without tools: the reply's text, after the artifact.
func TestAResearchWritesItsReportInAnArtifactAndRepliesWithWhatItFound(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	report := `{"title":"Maine lighthouses","source":{"type":"markdown","markdown":"# Maine lighthouses\nMaine has 65 [Lighthouses of maine](https://lights.test/maine)."}}`
	summary := "Maine has 65 lighthouses [Lighthouses of maine](https://lights.test/maine). The full report is above."
	model := scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		contentChunk("Found the count."),
		contentChunk(" Covered."),
		toolCallChunk(0, "a1", domain.ArtifactWidget, report),
		contentChunk(summary),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	events := finishedRun(t, h, "/v1/threads/turn", artifactResearch(h, key))
	sent := model.sent()
	wantTools := []string{"web_search", "web_fetch", domain.ResearchSubtopicsTool}
	if len(sent) != 5 || !reflect.DeepEqual(offered(sent[0]), wantTools) || !reflect.DeepEqual(offered(sent[2]), wantTools) {
		t.Fatalf("the research took %d turns, offered %v first", len(sent), offered(sent[0]))
	}
	if !reflect.DeepEqual(offered(sent[3]), []string{domain.ArtifactWidget}) || !strings.Contains(lastMessage(sent[3]), "call "+domain.ArtifactWidget) || sent[4]["tools"] != nil {
		t.Fatalf("the report was asked for with %q and %v, the reply with %v", lastMessage(sent[3]), offered(sent[3]), offered(sent[4]))
	}
	reply := storedChat(t, rows, key, events[0].ThreadID).Messages[1]
	steps := []string{}
	for _, block := range reply.Timeline {
		steps = append(steps, block.Type+":"+block.Content+block.Name)
	}
	if want := []string{"tool_call:web_search", "thinking:Found the count. Covered.", "tool_call:" + domain.ArtifactWidget, "content:" + summary}; reply.Content != summary || !reflect.DeepEqual(steps, want) {
		t.Fatalf("the reply holds %q with the steps %q", reply.Content, steps)
	}
	if drawn := reply.Timeline[2]; !strings.Contains(drawn.Arguments, "# Maine lighthouses") || reply.Research == nil {
		t.Fatalf("the artifact was drawn with %s, the reply recording research %+v", drawn.Arguments, reply.Research)
	}
}

// A report the artifact widget refuses, for arguments it cannot draw or
// for revising an artifact the user does not hold, is asked for in it once
// more, then written as the reply.
func TestAResearchWhoseArtifactIsRefusedWritesItsReportAsTheReply(t *testing.T) {
	for name, refused := range map[string]string{
		"undrawable":       `{"title":"Maine lighthouses"}`,
		"unknown artifact": `{"title":"Maine lighthouses","source":{"type":"markdown","markdown":"# Maine"},"artifactId":"ffffffffffffffff"}`,
	} {
		t.Run(name, func(t *testing.T) {
			lighthouses(t, "Maine has 65 lighthouses.")
			model := scripted(
				toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
				contentChunk("Covered."),
				contentChunk("Covered."),
				toolCallChunk(0, "a1", domain.ArtifactWidget, refused),
				toolCallChunk(0, "a2", domain.ArtifactWidget, refused),
				contentChunk("Maine has 65 lighthouses."),
			)
			h, rows, key := testChatHarness(t, model.ServeHTTP)
			events := finishedRun(t, h, "/v1/threads/turn", artifactResearch(h, key))
			sent := model.sent()
			if len(sent) != 6 || !reflect.DeepEqual(offered(sent[4]), []string{domain.ArtifactWidget}) || sent[5]["tools"] != nil || !strings.Contains(lastMessage(sent[5]), "Write the report now, without calling any tools") {
				t.Fatalf("the research took %d turns, the last told %q", len(sent), lastMessage(sent[len(sent)-1]))
			}
			if reply := storedChat(t, rows, key, events[0].ThreadID).Messages[1]; reply.Content != "Maine has 65 lighthouses." || reply.Research == nil {
				t.Fatalf("the reply holds %q and records research %+v", reply.Content, reply.Research)
			}
		})
	}
}

// A research may first ask the user what it needs to know, which ends its
// run without counting it as the hour's research. The turn that sends the
// answers continues the research without asking for it, and without being
// offered the questions again.
func TestAResearchMayAskFirstAndStartsOnceAnswered(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	questions := `{"title":"Scope","questions":[{"id":"q1","prompt":"Which state?","selection":"single","options":[{"id":"me","label":"Maine"},{"id":"ma","label":"Massachusetts"}]}]}`
	model := scripted(
		toolCallChunk(0, "ask", domain.QuestionsWidget, questions),
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		contentChunk("Covered."),
		contentChunk("Covered."),
		contentChunk("Maine has 65 lighthouses."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.QuestionsWidget}
	first := researchInput(key)
	first["widgets"] = []any{domain.QuestionsWidget}
	id := finishedRun(t, h, "/v1/threads/turn", first)[0].ThreadID
	asked := storedChat(t, rows, key, id).Messages[1]
	if sent := model.sent(); len(sent) != 1 || !slices.Contains(offered(sent[0]), domain.QuestionsWidget) || asked.Research != nil || len(asked.Timeline) != 1 || asked.Timeline[0].Name != domain.QuestionsWidget {
		t.Fatalf("asking took %d turns and left the reply %+v", len(sent), asked)
	}
	if _, counted := researchStarted(rows); counted {
		t.Fatal("asking counted as the hour's research")
	}
	if w := postRoute(h, "/v1/threads/messages/answer", api.Object{"key": keyBase64(key), "threadId": id, "messageId": asked.ID, "toolCallId": "ask", "answers": api.Object{"q1": []any{"me"}}}, "alice"); w.Code != 200 {
		t.Fatalf("answering: HTTP %d %s", w.Code, w.Body.String())
	}
	answered := continueInput(key, id)
	answered["widgets"] = []any{domain.QuestionsWidget}
	delete(answered, "content")
	finishedRun(t, h, "/v1/threads/turn", answered)
	sent := model.sent()
	if slices.Contains(offered(sent[1]), domain.QuestionsWidget) || !strings.Contains(string(api.Raw(sent[1]["messages"])), "[me] Maine") {
		t.Fatalf("the answered research was offered %v and sent %v", offered(sent[1]), sent[1]["messages"])
	}
	chat := storedChat(t, rows, key, id)
	if question, reply := chat.Messages[2], chat.Messages[3]; question.Research == nil || reply.Research == nil || reply.Content != "Maine has 65 lighthouses." {
		t.Fatalf("the answered research left the question %+v and the reply %+v", question, reply)
	}
	if _, counted := researchStarted(rows); !counted {
		t.Fatal("the answered research was not counted")
	}
}

// A research its caller may not start is refused before its turn is
// applied: within an hour of their last, with when the next may start, to a
// caller without a subscription, and on a turn that answers no question
// anew. A session offers it to a subscriber while the harness can keep a
// research's notes.
func TestAResearchIsRefusedWithinTheHourAndWithoutASubscription(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(contentChunk("never"))
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	started := time.Now().Add(-10 * time.Minute).UTC().Truncate(time.Second)
	rows.cp.Mu.Lock()
	rows.cp.ResearchStarts["alice"] = []time.Time{started}
	rows.cp.Mu.Unlock()
	in := researchInput(key)
	w := postRoute(h, "/v1/threads/turn", in, "alice")
	refusal := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])
	if w.Code != 429 || refusal["code"] != "RESEARCH_LIMIT_REACHED" || refusal["action"] != "wait" || refusal["resetsAt"] != started.Add(time.Hour).Format(time.RFC3339) {
		t.Fatalf("a research within the hour: HTTP %d %s", w.Code, w.Body.String())
	}
	if _, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", api.Str(in["threadId"])); err == nil || len(model.sent()) != 0 {
		t.Fatalf("the refused research stored its chat (%v) or asked the model %d times", err, len(model.sent()))
	}
	anonymous := localInput("", priorThread())
	api.Obj(anonymous["options"])["research"] = true
	if w := postRoute(h, "/v1/threads/turn", anonymous, ""); w.Code != 403 || api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])["code"] != "TOOL_UNAVAILABLE" {
		t.Fatalf("a signed-out research: HTTP %d %s", w.Code, w.Body.String())
	}
	localResearch := localInput("", priorThread())
	api.Obj(localResearch["options"])["research"] = true
	if w := postRoute(h, "/v1/threads/turn", localResearch, "alice"); w.Code != 403 || api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])["code"] != "TOOL_UNAVAILABLE" {
		t.Fatalf("a local signed-in research: HTTP %d %s", w.Code, w.Body.String())
	}
	continued := researchInput(key)
	continued["kind"] = "continue"
	if w := postRoute(h, "/v1/threads/turn", continued, "alice"); w.Code != 400 || api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])["code"] != "BAD_REQUEST" {
		t.Fatalf("a researched continuation: HTTP %d %s", w.Code, w.Body.String())
	}
	offers := func(user string) any {
		return api.Obj(api.Obj(api.Parsed(postRoute(h, "/v1/session", api.Object{}, user).Body.Bytes()))["features"])["research"]
	}
	if withoutNotes := offers("alice"); withoutNotes != false {
		t.Fatalf("research is offered without notes: %v", withoutNotes)
	}
	h.summarizeWith(func(string, string) (string, error) { return "", nil })
	if subscriber, visitor := offers("alice"), offers(""); subscriber != true || visitor != false {
		t.Fatalf("research is offered to a subscriber: %v, to a visitor: %v", subscriber, visitor)
	}
}

func TestResearchUsesPlanDurationAndEnforcesEarlyExitGuards(t *testing.T) {
	for _, tc := range []struct {
		name          string
		seconds       int
		budgetLabel   string
		requiresForce bool
	}{
		{"chat-15m", 15 * 60, "Research session budget: 15 minutes", false},
		{"pro-30m", 30 * 60, "Research session budget: 30 minutes", true},
		{"ultra-60m", 60 * 60, "Research session budget: 60 minutes", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lighthouses(t, "Maine has 65 lighthouses.")
			var turns []string
			turns = append(turns,
				toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
				contentChunk("First pass done."),
			)
			if tc.requiresForce {
				turns = append(turns, contentChunk("Trying to stop early."))
			}
			turns = append(turns,
				contentChunk("All primary sources verified."),
				contentChunk("Maine has 65 lighthouses [Lighthouses of maine](https://lights.test/maine)."),
			)
			model := scripted(turns...)
			h, rows, key := testChatHarness(t, model.ServeHTTP)
			now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
			var clockMu sync.Mutex
			h.engine.Now = func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			}
			rows.cp.Mu.Lock()
			rows.cp.ResearchDurationSeconds = tc.seconds
			rows.cp.Mu.Unlock()

			finishedRun(t, h, "/v1/threads/turn", researchInput(key))
			sent := model.sent()
			promptWithBudget := string(api.Raw(sent[1]["messages"]))
			if !strings.Contains(promptWithBudget, tc.budgetLabel) {
				t.Fatalf("expected %q in second turn prompt, got %s", tc.budgetLabel, promptWithBudget)
			}
			if tc.requiresForce {
				if len(sent) != 5 || !strings.Contains(lastMessage(sent[3]), "Substantial research time remains") || sent[3]["tools"] == nil {
					t.Fatalf("expected forced depth turn on %s, got %d turns; turn 4 message=%q tools=%v", tc.name, len(sent), lastMessage(sent[3]), offered(sent[3]))
				}
			} else if len(sent) != 4 {
				t.Fatalf("expected 4 turns on %s, got %d", tc.name, len(sent))
			}

			// Every plan enforces 1 start per rolling hour.
			w := postRoute(h, "/v1/threads/turn", researchInput(key), "alice")
			refusal := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])
			if w.Code != http.StatusTooManyRequests || refusal["code"] != "RESEARCH_LIMIT_REACHED" {
				t.Fatalf("second research within the hour on %s: HTTP %d %s", tc.name, w.Code, w.Body.String())
			}
		})
	}
}

// A research request sent again once its run ended is the turn already
// applied, not a second research the hour refuses.
func TestAResearchSentAgainIsAlreadyApplied(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	h, _, key := testChatHarness(t, scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		contentChunk("Covered."),
		contentChunk("Covered."),
		contentChunk("Maine has 65 lighthouses."),
	).ServeHTTP)
	in := researchInput(key)
	finishedRun(t, h, "/v1/threads/turn", in)
	if w := postRoute(h, "/v1/threads/turn", in, "alice"); w.Code != 409 || api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])["code"] != "ALREADY_APPLIED" {
		t.Fatalf("the research sent again: HTTP %d %s", w.Code, w.Body.String())
	}
}

// After a research, an edit or a regeneration of its question researches it
// again without asking for it, which the hour then refuses. Continuing the
// report, or asking a new question, does not research.
func TestAnEditOrRegenerationOfAResearchResearchesAgain(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	h, rows, key := testChatHarness(t, scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		contentChunk("Covered."),
		contentChunk("Covered."),
		contentChunk("Maine has 65 lighthouses."),
	).ServeHTTP)
	id := finishedRun(t, h, "/v1/threads/turn", researchInput(key))[0].ThreadID
	researched := storedChat(t, rows, key, id)
	turn := func(fields api.Object) api.Object {
		in := continueInput(key, id)
		maps.Copy(in, fields)
		return in
	}
	for name, in := range map[string]api.Object{
		"edit":       turn(api.Object{"kind": "edit", "messageId": researched.Messages[0].ID, "content": "How many lighthouses has Maine now?"}),
		"regenerate": turn(api.Object{"kind": "regenerate", "messageId": researched.Messages[1].ID, "content": ""}),
	} {
		if w := postRoute(h, "/v1/threads/turn", in, "alice"); w.Code != 429 || api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])["code"] != "RESEARCH_LIMIT_REACHED" {
			t.Fatalf("an %s of the research: HTTP %d %s", name, w.Code, w.Body.String())
		}
	}
	finishedRun(t, h, "/v1/threads/turn", turn(api.Object{"kind": "continue", "messageId": researched.Messages[1].ID, "content": ""}))
	finishedRun(t, h, "/v1/threads/turn", turn(api.Object{"content": "And Vermont?"}))
	chat := storedChat(t, rows, key, id)
	if question, reply := chat.Messages[len(chat.Messages)-2], chat.Messages[len(chat.Messages)-1]; question.Content != "And Vermont?" || question.Research != nil || reply.Research != nil {
		t.Fatalf("the new question was stored as %+v with the reply %+v", question, reply)
	}
}

// A research counts as the hour's once it first searches: one that answers
// without searching is not counted, and its reply is an ordinary one.
func TestAResearchThatNeverSearchesIsNotCounted(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(contentChunk("Plan: recall it."), contentChunk("I know this."), contentChunk("Maine has 65 lighthouses."))
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	events := finishedRun(t, h, "/v1/threads/turn", researchInput(key))
	reply := storedChat(t, rows, key, events[0].ThreadID).Messages[1]
	if _, counted := researchStarted(rows); counted || reply.Research != nil || reply.Content != "Maine has 65 lighthouses." || len(model.sent()) != 3 {
		t.Fatalf("counted %v, after %d turns, a reply %+v", counted, len(model.sent()), reply)
	}
}

// A research that fails before its report keeps its steps for later turns
// to read, rather than being read back as an empty report.
func TestAResearchThatFailsBeforeItsReportIsNotMarkedAsOne(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	searchThenFail := scripted(toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`))
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		if len(searchThenFail.sent()) > 0 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		searchThenFail.ServeHTTP(w, r)
	})
	in := researchInput(key)
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", in, "alice"))
	if last := events[len(events)-1]; last.Type != "RUN_ERROR" {
		t.Fatalf("the run ended with %+v", last)
	}
	reply := storedChat(t, rows, key, api.Str(in["threadId"])).Messages[1]
	if reply.Research != nil || len(reply.Timeline) != 1 || reply.Timeline[0].Name != "web_search" {
		t.Fatalf("the failed research left the reply %+v", reply)
	}
}

// notesOf is research notes in the form their task asks for, whose findings
// are findings.
func notesOf(findings string) string {
	var b strings.Builder
	for _, section := range summarize.ResearchNotes.Sections {
		body := "None"
		if section.Heading == "Findings" {
			body = findings
		}
		fmt.Fprintf(&b, "## %s\n%s\n\n", section.Heading, body)
	}
	return b.String()
}

// A research whose reading outgrows the window folds it into notes, which
// the model goes on from in its place, and the report still cites a page
// read before the fold.
func TestAResearchFoldsWhatItReadIntoNotes(t *testing.T) {
	lighthouses(t, filler(120))
	model := scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		toolCallChunk(0, "s2", "web_search", `{"query":"vermont"}`),
		toolCallChunk(0, "s3", "web_search", `{"query":"ohio"}`),
		contentChunk("Covered."),
		contentChunk("Covered."),
		contentChunk("Maine has 65 [Lighthouses of maine](https://lights.test/maine)."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	var read []string
	var mu sync.Mutex
	h.compactOn(accountFunc(func(_ context.Context, c inference.Completion) (inference.Completed, error) {
		if c.Task != summarize.ResearchNotes.Name {
			return inference.Completed{Text: "Lighthouses", FinishReason: "stop"}, nil
		}
		mu.Lock()
		read = append(read, c.User)
		mu.Unlock()
		return inference.Completed{Text: notesOf("Maine has 65 lighthouses [Lighthouses of maine](https://lights.test/maine)."), FinishReason: "stop"}, nil
	}))
	events := finishedRun(t, h, "/v1/threads/turn", researchInput(key))
	mu.Lock()
	defer mu.Unlock()
	if len(read) != 1 || !strings.Contains(read[0], `<result tool="web_search" query="maine">`) || !strings.Contains(read[0], "maine 0 1 2") {
		t.Fatalf("the notes read %q", read)
	}
	sent := model.sent()
	var after strings.Builder
	for _, m := range api.Arr(sent[3]["messages"]) {
		after.WriteString(api.Str(api.Obj(m)["content"]) + "\n")
	}
	if text := after.String(); !strings.Contains(text, "<research_notes>") || !strings.Contains(text, "Maine has 65 lighthouses") || strings.Contains(text, "maine 0 1 2") {
		t.Fatalf("the turn after the fold was sent %s", text)
	}
	reply := storedChat(t, rows, key, events[0].ThreadID).Messages[1]
	if len(reply.Annotations) != 1 || reply.Annotations[0].URLCitation.URL != "https://lights.test/maine" {
		t.Fatalf("the report cites %+v", reply.Annotations)
	}
}

// A research that keeps searching is asked for its report once its turns
// are used up, and gets no tools to answer with.
func TestAResearchThatKeepsSearchingWritesItsReportWhenItsTurnsRunOut(t *testing.T) {
	lighthouses(t, "A lighthouse.")
	var turns []string
	for i := range 60 {
		turns = append(turns, toolCallChunk(0, fmt.Sprintf("s%d", i), "web_search", fmt.Sprintf(`{"query":"coast %d"}`, i)))
	}
	model := scripted(append(turns, contentChunk("The report."))...)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	events := finishedRun(t, h, "/v1/threads/turn", researchInput(key))
	sent := model.sent()
	if last := sent[len(sent)-1]; len(sent) != 61 || last["tools"] != nil || !strings.Contains(lastMessage(last), "The time for this research is up") {
		t.Fatalf("the research took %d turns, the last sent %q", len(sent), lastMessage(sent[len(sent)-1]))
	}
	if reply := storedChat(t, rows, key, events[0].ThreadID).Messages[1]; reply.Content != "The report." {
		t.Fatalf("the reply holds %q", reply.Content)
	}
}

// researchedReport is the artifact storeResearched's research wrote its
// report in.
const researchedReport = `{"source":{"markdown":"# Maine lighthouses\nThe state counts 65 lights.","type":"markdown"},"title":"Maine lighthouses"}`

// storeResearched stores for alice chat-1, whose question a research
// answered with its steps, its report in an artifact and a reply, followed
// by more messages.
func storeResearched(rows *memoryRows, more ...any) {
	messages := append([]any{
		api.Object{"id": "m1", "role": "user", "createdAt": "2026-01-01T00:00:00Z", "content": "How many lighthouses has Maine?", "research": api.Object{"version": 2}},
		api.Object{"id": "m2", "role": "assistant", "createdAt": "2026-01-01T00:00:01Z", "content": "Maine has 65.", "research": api.Object{"version": 2}, "timeline": []any{
			api.Object{"id": "t1", "type": "thinking", "content": "Plan: count them."},
			api.Object{"id": "s1", "toolCallId": "s1", "type": "tool_call", "name": "web_search", "arguments": `{"query":"maine"}`, "complete": true, "result": api.Object{"query": "maine", "results": []any{}}},
			api.Object{"id": "a1", "toolCallId": "a1", "type": "tool_call", "name": domain.ArtifactWidget, "arguments": researchedReport, "complete": true},
			api.Object{"id": "c1", "type": "content", "content": "Maine has 65."},
		}},
	}, more...)
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat-1")] = domain.StoredRow{ID: "chat-1", ETag: "1", Data: api.Raw(api.Object{"id": "chat-1", "title": "Lighthouses", "titleState": "generated",
		"model": "kimi-k3", "presetId": nil, "pinned": false, "webSearchEnabled": false, "recordVersion": 2, "createdAt": "2026-01-01T00:00:00Z", "messages": messages})}
}

// The model reads a research's reply back as its report alone, and the
// artifact it wrote the report in, without the steps that led to them.
func TestLaterTurnsReadAResearchAsItsReport(t *testing.T) {
	var prompt string
	h, rows, key := testChatHarness(t, capturePrompt(&prompt))
	storeResearched(rows)
	finishedRun(t, h, "/v1/threads/turn", continueInput(key, "chat-1"))
	var sent struct {
		Messages []api.Object `json:"messages"`
	}
	json.Unmarshal([]byte(prompt), &sent)
	drawn := api.Raw([]api.Object{{"id": "a1", "type": "function", "function": api.Object{"name": domain.ArtifactWidget, "arguments": researchedReport}}})
	if len(sent.Messages) != 6 || sent.Messages[2]["content"] != "Maine has 65." || api.Str(sent.Messages[2]["reasoning_content"]) != "" || string(api.Raw(sent.Messages[2]["tool_calls"])) != string(drawn) || sent.Messages[3]["role"] != "tool" {
		t.Fatalf("the model was sent %v", sent.Messages)
	}
	if stored := storedChat(t, rows, key, "chat-1").Messages[1]; stored.Research == nil || stored.Research.Version != 2 {
		t.Fatalf("the research reply was stored back as %+v", stored)
	}
}

// A compaction reads a research's reply as the model does: its report and
// the artifact it wrote the report in, without its searches.
func TestACompactionReadsAResearchAsItsReport(t *testing.T) {
	h, rows, key := testChatHarness(t, capturePrompt(new(string)))
	var asked []string
	h.compactWith(func(task, text string) (string, error) {
		if task == summarize.Compaction.Name {
			asked = append(asked, text)
		}
		return compactionOf("The user counts lighthouses."), nil
	})
	storeResearched(rows,
		api.Object{"id": "m3", "role": "user", "createdAt": "2026-01-01T00:00:02Z", "content": "And Vermont?"},
		api.Object{"id": "m4", "role": "assistant", "createdAt": "2026-01-01T00:00:03Z", "content": "Vermont has 9.", "timeline": []any{api.Object{"id": "b4", "type": "content", "content": "Vermont has 9."}}},
	)
	finishedRun(t, h, "/v1/threads/turn", compactInput(key, "chat-1"))
	if len(asked) != 1 || !strings.Contains(asked[0], "Maine has 65.") || !strings.Contains(asked[0], "# Maine lighthouses") || strings.Contains(asked[0], "Searched the web") {
		t.Fatalf("the compaction read %q", asked)
	}
}

func lengthCutChunk(text string) string {
	return "data: " + string(api.Raw(api.Object{"choices": []api.Object{{"delta": api.Object{"content": text}, "finish_reason": "length"}}})) + "\n\n"
}

func TestAResearchDoesNotStopEarlyOnTruncatedTurnOrMultiWavePauses(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		lengthCutChunk("Long reasoning cut off at token limit..."),
		toolCallChunk(0, "s2", "web_search", `{"query":"vermont"}`),
		contentChunk("Wave 2 notes."),
		toolCallChunk(0, "s3", "web_search", `{"query":"new hampshire"}`),
		contentChunk("Wave 3 notes."),
		contentChunk("All three states verified."),
		contentChunk("Maine has 65 lighthouses [Lighthouses of maine](https://lights.test/maine)."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	events := finishedRun(t, h, "/v1/threads/turn", researchInput(key))
	sent := model.sent()
	if len(sent) != 8 {
		t.Fatalf("expected 8 turns across truncation recovery and 3 reviewed waves, got %d", len(sent))
	}
	if !strings.Contains(lastMessage(sent[2]), "output token limit") || sent[2]["tools"] == nil {
		t.Fatalf("truncated turn was not recovered with tools: %q (%v)", lastMessage(sent[2]), offered(sent[2]))
	}
	if !strings.Contains(lastMessage(sent[4]), "Do not conclude prematurely") || !strings.Contains(lastMessage(sent[6]), "Do not conclude prematurely") {
		t.Fatalf("expected deepening check after both wave 2 and wave 3: wave2=%q wave3=%q", lastMessage(sent[4]), lastMessage(sent[6]))
	}
	reply := storedChat(t, rows, key, events[0].ThreadID).Messages[1]
	if reply.Research == nil || !strings.Contains(reply.Content, "Maine has 65 lighthouses") {
		t.Fatalf("unexpected final reply: %+v", reply)
	}
}

func TestABunkerResearchArchivesSourcesChecksCitationsAndPublishesReport(t *testing.T) {
	var fetchedMaxChars any
	serveWebsearch(t, func(name string, args map[string]any) (*mcp.CallToolResult, any) {
		switch name {
		case "search":
			q := api.Str(args["query"])
			return nil, api.Object{"results": []api.Object{{"title": "Maine Lighthouses", "url": "https://lights.test/" + q, "content": "Official registry summary for " + q}}}
		case "fetch":
			fetchedMaxChars = args["max_content_chars"]
			return nil, api.Object{"pages": []api.Object{{"url": "https://lights.test/maine", "content": "# Official Maine Registry\nTotal active lighthouses: 65.\n" + filler(400)}}}
		}
		return nil, api.Object{}
	})

	var stub *bunkerstub.Stub
	badReport := "# Maine Lighthouses\nMaine has 65 lighthouses [Fake registry](https://unvisited.example/fake).\n"
	goodReport := "# Maine Lighthouses\nMaine has 65 lighthouses [Maine Lighthouses](https://lights.test/maine).\n"
	csvData := "state,count\nMaine,65\n"

	model := scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		toolCallChunk(0, "f1", "web_fetch", `{"urls":["https://lights.test/maine"]}`),
		remoteBashCall(0, "b1", "check-sources", "Checking archived registry in Bunker"),
		contentChunk("Verified 65 lighthouses from archived registry."),
		contentChunk("All primary data verified."),
		remoteBashCall(0, "b2", "write-bad-report", "Drafting initial report")+
			publishArtifactCall(1, "pub-bad", api.Object{"path": "report.md", "title": "Maine Lighthouses", "kind": "markdown", "summary": "Publishing report"}),
		remoteBashCall(0, "b3", "write-good-report", "Fixing citation and exporting CSV")+
			toolCallChunk(1, "exp1", domain.BunkerExportTool, `{"path":"lighthouses.csv","summary":"Sharing lighthouse dataset"}`)+
			publishArtifactCall(2, "pub-good", api.Object{"path": "report.md", "title": "Maine Lighthouses", "kind": "markdown", "summary": "Publishing verified report"}),
		contentChunk("Maine has 65 active lighthouses [Maine Lighthouses](https://lights.test/maine). The full report and CSV dataset are attached above."),
	)

	h, rows, key := testChatHarness(t, model.ServeHTTP)
	stub = useBunker(h)
	h.engine.BunkerRenewal = 15 * time.Millisecond
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}

	var sawArchivedDuringBash bool
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		switch c.Script {
		case "check-sources":
			archived := stub.ResearchSources(c.Account, c.ChatID)
			sawArchivedDuringBash = len(archived["index.jsonl"]) > 0 && len(archived) >= 3
			time.Sleep(35 * time.Millisecond)
			return bunker.Result{Stdout: []byte("count=65\n")}, nil
		case "write-bad-report":
			_ = stub.Put(c.Account, c.ChatID, "report.md", []byte(badReport), nil)
		case "write-good-report":
			_ = stub.Put(c.Account, c.ChatID, "report.md", []byte(goodReport), nil)
			_ = stub.Put(c.Account, c.ChatID, "lighthouses.csv", []byte(csvData), nil)
		}
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}

	var folded bool
	h.compactOn(accountFunc(func(_ context.Context, c inference.Completion) (inference.Completed, error) {
		if c.Task == summarize.ResearchNotes.Name {
			folded = true
			return inference.Completed{Text: notesOf("Maine has 65 lighthouses [Maine Lighthouses](https://lights.test/maine)."), FinishReason: "stop"}, nil
		}
		return inference.Completed{Text: "Maine Lighthouses", FinishReason: "stop"}, nil
	}))

	in := bunkerTurn(key)
	api.Obj(in["options"])["research"] = true
	in["widgets"] = []any{domain.ArtifactWidget}
	chatID := api.Str(in["threadId"])
	events := finishedRun(t, h, "/v1/threads/turn", in)
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("expected RUN_FINISHED, got %+v", last)
	}
	if !sawArchivedDuringBash {
		t.Fatalf("expected archived search, page, and index.jsonl before remote_bash ran; got %v", stub.ResearchSources(aliceAccount, chatID))
	}
	if got, _ := fetchedMaxChars.(float64); got != 250000 {
		t.Fatalf("expected web_fetch max_content_chars=250000 for Bunker vault, got %v (%T)", fetchedMaxChars, fetchedMaxChars)
	}
	if !folded {
		t.Fatal("expected makeRoom to fold long research exchange")
	}
	sent := model.sent()
	// Verify the unverified URL was refused on pub-bad and reported to the model.
	afterBadPub := string(api.Raw(sent[len(sent)-2]["messages"]))
	if !strings.Contains(afterBadPub, "https://unvisited.example/fake") || !strings.Contains(afterBadPub, "/workspace/sources") {
		t.Fatalf("expected citation refusal and /workspace/sources manifest in prompt, got %s", afterBadPub)
	}
	if stub.Renewals(aliceAccount) < 2 {
		t.Fatalf("expected background keepalive/Ensure renewals, got %d", stub.Renewals(aliceAccount))
	}

	chat := storedChat(t, rows, key, chatID)
	reply := chat.Messages[1]
	if reply.Research == nil || len(reply.Attachments) != 1 || reply.Attachments[0].FileName != "lighthouses.csv" {
		t.Fatalf("expected research reply with exported lighthouses.csv, got %+v", reply)
	}
	hasPreview := slices.ContainsFunc(reply.Timeline, func(b domain.Block) bool {
		return b.Name == domain.ArtifactWidget && strings.Contains(b.Arguments, "https://lights.test/maine") && !strings.Contains(b.Arguments, "unvisited.example")
	})
	if !hasPreview {
		t.Fatalf("expected verified render_artifact_preview block on timeline, got %+v", reply.Timeline)
	}

	// Deleting the chat removes both the chat directory and archived research sources.
	if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": chatID}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("delete chat: HTTP %d %s", w.Code, w.Body.String())
	}
	if left := stub.ResearchSources(aliceAccount, chatID); len(left) != 0 {
		t.Fatalf("expected research sources deleted with chat, left %v", left)
	}
}

func criticResponse(verdict, unanswered, weak, nextSteps string) string {
	return fmt.Sprintf("## Verdict\n%s\n\n## Unanswered questions\n%s\n\n## Weak or unverified claims\n%s\n\n## Required next steps\n%s\n",
		verdict, unanswered, weak, nextSteps)
}

func TestBunkerResearchDownloadsPrimaryFilesAndStripsBase64FromEvents(t *testing.T) {
	rawPDF := []byte("%PDF-1.7\n% Maine Coast Guard Registry: 65 active lights\n%%EOF\n")
	encodedPDF := base64.StdEncoding.EncodeToString(rawPDF)

	serveWebsearch(t, func(name string, args map[string]any) (*mcp.CallToolResult, any) {
		switch name {
		case "search":
			return nil, api.Object{"results": []api.Object{{"title": "USCG Light List", "url": "https://uscg.test/redirect-pdf", "content": "Annual PDF registry"}}}
		case "download":
			return nil, api.Object{"result": api.Object{
				"url":          api.Str(args["url"]),
				"final_url":    "https://uscg.test/files/maine-lights-2026.pdf",
				"status":       "completed",
				"content_type": "application/pdf",
				"size_bytes":   len(rawPDF),
				"base64":       encodedPDF,
				"markdown":     "# USCG Light List 2026\nMaine total: 65 active lights.",
			}}
		}
		return nil, api.Object{}
	})

	model := scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine light list pdf"}`),
		toolCallChunk(0, "d1", domain.WebDownloadTool, `{"url":"https://uscg.test/redirect-pdf"}`),
		remoteBashCall(0, "b1", "inspect-pdf", "Inspecting downloaded PDF bytes"),
		contentChunk("Verified PDF bytes and Markdown."),
		contentChunk("Ready to report."),
		contentChunk("Maine operates 65 active lights according to the USCG Light List [USCG 2026 PDF](https://uscg.test/files/maine-lights-2026.pdf)."),
	)

	h, rows, key := testChatHarness(t, model.ServeHTTP)
	stub := useBunker(h)
	enableMetrics(h)

	var foundPDF, foundSidecar bool
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		for name, data := range stub.ResearchSources(c.Account, c.ChatID) {
			if strings.HasSuffix(name, ".pdf") && string(data) == string(rawPDF) {
				foundPDF = true
			}
			if strings.HasSuffix(name, ".pdf.md") && strings.Contains(string(data), "Maine total: 65 active lights.") {
				foundSidecar = true
			}
		}
		return bunker.Result{Stdout: []byte("verified\n")}, nil
	}

	// Non-Bunker research must NOT be offered web_download.
	nonBunkerModel := scripted(
		toolCallChunk(0, "s0", "web_search", `{"query":"maine"}`),
		contentChunk("Done."),
		contentChunk("Done."),
		contentChunk("Report."),
	)
	hNonBunker, _, keyNonBunker := testChatHarness(t, nonBunkerModel.ServeHTTP)
	finishedRun(t, hNonBunker, "/v1/threads/turn", researchInput(keyNonBunker))
	if slices.Contains(offered(nonBunkerModel.sent()[0]), domain.WebDownloadTool) {
		t.Fatalf("expected %s omitted without Bunker, got %v", domain.WebDownloadTool, offered(nonBunkerModel.sent()[0]))
	}

	in := bunkerTurn(key)
	api.Obj(in["options"])["research"] = true
	chatID := api.Str(in["threadId"])
	w := postRoute(h, "/v1/threads/turn", in, "alice")
	if strings.Contains(w.Body.String(), encodedPDF) {
		t.Fatal("raw base64 PDF payload leaked into SSE stream")
	}
	events := eventsIn(t, w)
	if events[len(events)-1].Type != "RUN_FINISHED" {
		t.Fatalf("expected RUN_FINISHED, got %+v", events[len(events)-1])
	}
	if !slices.Contains(offered(model.sent()[0]), domain.WebDownloadTool) {
		t.Fatalf("expected %s offered on Bunker research turn, got %v", domain.WebDownloadTool, offered(model.sent()[0]))
	}
	expectMetric(t, scrapeMetrics(t, h),
		`harness_bunker_task_duration_seconds_count{mode="research",outcome="completed"} 1`,
		`harness_bunker_task_steps_sum{mode="research",outcome="completed"} 1`,
		`harness_bunker_task_steps_count{mode="chat",outcome="completed"} 0`)
	if !foundPDF || !foundSidecar {
		t.Fatalf("expected raw PDF and .pdf.md sidecar staged in Bunker sources (pdf=%v sidecar=%v): %v", foundPDF, foundSidecar, stub.ResearchSources(aliceAccount, chatID))
	}
	promptAfterDownload := string(api.Raw(model.sent()[2]["messages"]))
	if strings.Contains(promptAfterDownload, encodedPDF) || !strings.Contains(promptAfterDownload, ".pdf") {
		t.Fatalf("expected download archive path without base64 in model prompt, got %s", promptAfterDownload)
	}
	reply := storedChat(t, rows, key, chatID).Messages[1]
	if strings.Contains(string(api.Raw(reply)), encodedPDF) {
		t.Fatal("raw base64 PDF payload persisted in stored chat")
	}
	if len(reply.Annotations) != 1 || reply.Annotations[0].URLCitation.URL != "https://uscg.test/files/maine-lights-2026.pdf" {
		t.Fatalf("expected final_url citation annotation on reply, got %+v", reply.Annotations)
	}
}

func TestFreshContextCriticRejectsPrematureCompletionUntilGapsAreClosed(t *testing.T) {
	serveWebsearch(t, func(_ string, args map[string]any) (*mcp.CallToolResult, any) {
		query := api.Str(args["query"])
		count := "65"
		if query == "vermont" {
			count = "9"
		}
		return nil, api.Object{"results": []api.Object{{"title": "Lighthouses of " + query, "url": "https://lights.test/" + query, "content": query + " has " + count + " lighthouses."}}}
	})
	model := scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`),
		contentChunk("Checked Maine."),
		contentChunk("I think I am done."),
		toolCallChunk(0, "s2", "web_search", `{"query":"vermont"}`),
		contentChunk("Checked Vermont too."),
		contentChunk("Both states checked."),
		contentChunk("Maine has 65 [Lighthouses of maine](https://lights.test/maine) and Vermont has 9 [Lighthouses of vermont](https://lights.test/vermont)."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)

	var criticCalls int
	var criticInputs []string
	var mu sync.Mutex
	h.compactOn(accountFunc(func(_ context.Context, c inference.Completion) (inference.Completed, error) {
		if c.Task != summarize.ResearchCritic.Name {
			return inference.Completed{Text: "Lighthouses", FinishReason: "stop"}, nil
		}
		mu.Lock()
		criticCalls++
		n := criticCalls
		criticInputs = append(criticInputs, c.User)
		mu.Unlock()
		if n == 1 {
			return inference.Completed{
				Text:         criticResponse("CONTINUE — Vermont has not been researched yet.", "Vermont lighthouse count is missing.", "None.", "Search for Vermont lighthouses."),
				FinishReason: "stop",
			}, nil
		}
		return inference.Completed{
			Text:         criticResponse("PASS — Both Maine and Vermont are supported by retrieved sources.", "None.", "None.", "None."),
			FinishReason: "stop",
		}, nil
	}))

	in := researchInput(key)
	in["content"] = "Compare lighthouse counts in Maine and Vermont."
	events := finishedRun(t, h, "/v1/threads/turn", in)
	mu.Lock()
	calls := criticCalls
	inputs := slices.Clone(criticInputs)
	mu.Unlock()

	if calls != 2 {
		t.Fatalf("expected 2 fresh-context critic evaluations across 2 waves, got %d", calls)
	}
	if !strings.Contains(inputs[0], "Compare lighthouse counts in Maine and Vermont.") || !strings.Contains(inputs[1], `query="vermont"`) {
		t.Fatalf("unexpected critic inputs: %v", inputs)
	}
	sent := model.sent()
	if len(sent) != 7 || !strings.Contains(lastMessage(sent[3]), "<research_critique>") || !strings.Contains(lastMessage(sent[3]), "Search for Vermont lighthouses.") {
		t.Fatalf("expected critic feedback injected before wave 2, got %d turns; turn 4=%q", len(sent), lastMessage(sent[3]))
	}
	reply := storedChat(t, rows, key, events[0].ThreadID).Messages[1]
	if len(reply.Annotations) != 2 {
		t.Fatalf("expected 2 verified citations after critic follow-up wave, got %+v", reply.Annotations)
	}
}

func TestBunkerResearchSubtopicsRunConcurrentlyInIsolatedSubtaskDirs(t *testing.T) {
	serveWebsearch(t, func(name string, args map[string]any) (*mcp.CallToolResult, any) {
		if name == "search" {
			q := api.Str(args["query"])
			count := "65"
			if strings.Contains(q, "vermont") {
				count = "9"
			}
			return nil, api.Object{"results": []api.Object{{"title": "Registry " + q, "url": "https://lights.test/" + q, "content": q + " has " + count + " lighthouses."}}}
		}
		return nil, api.Object{}
	})

	leadTurn := 0
	var leadMu sync.Mutex
	subStep := map[string]int{}
	modelHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		_ = json.NewDecoder(r.Body).Decode(&body)
		msgs := api.Arr(body["messages"])
		sys := api.Str(api.Obj(msgs[0])["content"])
		if strings.Contains(sys, "focused sub-researcher") {
			subID := "maine"
			if strings.Contains(sys, "subtasks/vermont/") {
				subID = "vermont"
			}
			leadMu.Lock()
			subStep[subID]++
			step := subStep[subID]
			leadMu.Unlock()
			switch step {
			case 1:
				io.WriteString(w, toolCallChunk(0, "sub-s-"+subID, "web_search", fmt.Sprintf(`{"query":%q}`, subID))+
					toolCallChunk(1, "sub-b-"+subID, domain.RemoteBashTool, string(api.Raw(api.Object{
						"script": "compute-" + subID, "summary": "Computing " + subID + " stats", "projectFiles": []string{subID + ".txt"},
						"chatFiles": []string{"registry.csv"},
					})))+"data: [DONE]\n\n")
			default:
				count := "65"
				if subID == "vermont" {
					count = "9"
				}
				io.WriteString(w, contentChunk(fmt.Sprintf("%s has %s lighthouses [Registry %s](https://lights.test/%s).", strings.Title(subID), count, subID, subID))+"data: [DONE]\n\n")
			}
			return
		}
		leadMu.Lock()
		leadTurn++
		turn := leadTurn
		leadMu.Unlock()
		switch turn {
		case 1:
			subtopicsArgs := `{"tasks":[{"id":"maine","title":"Maine registry","question":"Count Maine lighthouses."},{"id":"vermont","title":"Vermont registry","question":"Count Vermont lighthouses."}]}`
			io.WriteString(w, toolCallChunk(0, "fan1", domain.ResearchSubtopicsTool, subtopicsArgs)+"data: [DONE]\n\n")
		case 2:
			io.WriteString(w, contentChunk("Synthesizing both state reports.")+"data: [DONE]\n\n")
		case 3:
			io.WriteString(w, contentChunk("All states verified.")+"data: [DONE]\n\n")
		default:
			io.WriteString(w, contentChunk("Maine has 65 [Registry maine](https://lights.test/maine) and Vermont has 9 [Registry vermont](https://lights.test/vermont).")+"data: [DONE]\n\n")
		}
	})

	h, rows, key := testChatHarness(t, modelHandler)
	stub := useBunker(h)

	const project = "lighthouses"
	p := &auth.Principal{ID: "alice"}
	rows.rows[rowMapKey(p, "project", project)] = domain.StoredRow{ID: project, ETag: "1", Data: api.Raw(api.Object{"name": "Lighthouses"})}
	for _, state := range []string{"maine", "vermont"} {
		id := project + "/" + state
		rows.rows[rowMapKey(p, "project_document", id)] = domain.StoredRow{
			ID: id, ETag: "1", Project: new(project), ProjectSet: true,
			Data: api.Raw(api.Object{"filename": state + ".txt", "content": state}),
		}
	}

	// Barrier proves both subtask remote_bash commands run concurrently under RLock.
	entered := make(chan string, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	stub.Answer = func(ctx context.Context, c bunkerstub.Command) (bunker.Result, error) {
		if c.SubtaskID != "" {
			entered <- c.SubtaskID
			if len(entered) == 2 {
				releaseOnce.Do(func() { close(release) })
			}
			select {
			case <-release:
			case <-ctx.Done():
				return bunker.Result{}, ctx.Err()
			}
			return bunker.Result{Stdout: []byte("subtask=" + c.SubtaskID + "\n")}, nil
		}
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}

	in := bunkerTurn(key)
	in["projectId"] = project
	in["attachments"] = []any{uploaded(t, h, key, "registry.csv", []byte("state,count\n"), nil)}
	api.Obj(in["options"])["research"] = true
	chatID := api.Str(in["threadId"])
	events := finishedRun(t, h, "/v1/threads/turn", in)

	commands := stub.CallsOf("RunSubtaskCommand")
	if len(commands) != 2 {
		t.Fatalf("expected two research commands, got %d", len(commands))
	}
	for _, c := range commands {
		mounted := stub.MountedFiles(aliceAccount, c.Mounts)
		if len(mounted) != 2 || string(mounted[c.Path+".txt"]) != c.Path || string(mounted["registry.csv"]) != "state,count\n" {
			t.Fatalf("subtask %s got the wrong project files: %v", c.Path, mounted)
		}
	}
	ranSubtasks := []string{<-entered, <-entered}
	slices.Sort(ranSubtasks)
	if !slices.Equal(ranSubtasks, []string{"maine", "vermont"}) {
		t.Fatalf("expected isolated subtask executions for maine and vermont, got %v", ranSubtasks)
	}
	files := stub.Files(aliceAccount, chatID)
	if !strings.Contains(string(files["subtasks/maine/findings.md"]), "65 lighthouses") ||
		!strings.Contains(string(files["subtasks/vermont/findings.md"]), "9 lighthouses") {
		t.Fatalf("expected persisted subtask findings.md files in Bunker, got %v", maps.Keys(files))
	}
	sources := stub.ResearchSources(aliceAccount, chatID)
	if len(sources["index.jsonl"]) == 0 || len(sources) < 3 {
		t.Fatalf("expected shared /workspace/sources populated by sub-researchers, got %v", sources)
	}
	hasProgress := slices.ContainsFunc(events, func(e event) bool {
		return e.Type == "ACTIVITY_DELTA" && strings.Contains(string(api.Raw(e.Patch)), "Maine registry")
	})
	if !hasProgress {
		t.Fatal("expected live ACTIVITY_DELTA progress frames for parallel sub-researchers")
	}
	reply := storedChat(t, rows, key, chatID).Messages[1]
	if len(reply.Annotations) != 2 {
		t.Fatalf("expected sub-researcher sources registered for final reply citations, got %+v", reply.Annotations)
	}
}

func TestLiveResearchSteeringRedirectsExplorationAndScreensSteeredNotes(t *testing.T) {
	serveWebsearch(t, func(_ string, args map[string]any) (*mcp.CallToolResult, any) {
		q := api.Str(args["query"])
		return nil, api.Object{"results": []api.Object{{"title": "Lights of " + q, "url": "https://lights.test/" + q, "content": "Official data for " + q}}}
	})

	wave1Started := make(chan struct{})
	allowWave1Finish := make(chan struct{})
	var turnMu sync.Mutex
	var prompts []string
	turnCount := 0

	modelHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		_ = json.NewDecoder(r.Body).Decode(&body)
		turnMu.Lock()
		turnCount++
		n := turnCount
		prompts = append(prompts, lastMessage(body))
		turnMu.Unlock()
		switch n {
		case 1:
			io.WriteString(w, toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`)+"data: [DONE]\n\n")
		case 2:
			close(wave1Started)
			<-allowWave1Finish
			io.WriteString(w, contentChunk("Initial Maine findings.")+"data: [DONE]\n\n")
		case 3:
			io.WriteString(w, toolCallChunk(0, "s2", "web_search", `{"query":"new-hampshire"}`)+"data: [DONE]\n\n")
		case 4:
			io.WriteString(w, contentChunk("Covered Maine and steered New Hampshire.")+"data: [DONE]\n\n")
		case 5:
			io.WriteString(w, contentChunk("All covered.")+"data: [DONE]\n\n")
		default:
			io.WriteString(w, contentChunk("Maine and New Hampshire lighthouses [Lights of maine](https://lights.test/maine) [Lights of new-hampshire](https://lights.test/new-hampshire).")+"data: [DONE]\n\n")
		}
	})

	h, rows, key := testChatHarness(t, modelHandler)
	screened := screenedBy(t, h)
	var criticSawSteer bool
	h.compactOn(accountFunc(func(_ context.Context, c inference.Completion) (inference.Completed, error) {
		if c.Task == summarize.ResearchCritic.Name {
			if strings.Contains(c.User, "Include New Hampshire harbor lights.") {
				criticSawSteer = true
			}
			return inference.Completed{
				Text:         criticResponse("PASS — Both Maine and steered New Hampshire are covered.", "None.", "None.", "None."),
				FinishReason: "stop",
			}, nil
		}
		return inference.Completed{Text: "Lighthouses", FinishReason: "stop"}, nil
	}))

	// Session advertises researchSteer alongside research.
	sess := api.Obj(api.Obj(api.Parsed(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes()))["features"])
	if sess["researchSteer"] != true {
		t.Fatalf("expected features.researchSteer=true for subscriber, got %v", sess["researchSteer"])
	}

	in := researchInput(key)
	chatID := api.Str(in["threadId"])
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(t.Context(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatalf("AcceptTurn: %v", err)
	}
	t.Cleanup(run.Log.Frames.Detach)
	runID := run.Log.ID

	<-wave1Started

	steerID := uuid.NewString()
	steerBody := api.Object{
		"key":             keyBase64(key),
		"threadId":        chatID,
		"runId":           runID,
		"clientRequestId": steerID,
		"content":         "Include New Hampshire harbor lights.",
	}
	// Another user cannot steer Alice's run.
	if w := postRoute(h, "/v1/threads/steer", steerBody, "bob"); w.Code != http.StatusNotFound {
		close(allowWave1Finish)
		t.Fatalf("bob steering alice's run: HTTP %d %s", w.Code, w.Body.String())
	}
	// Alice steers + retries idempotently; conflicting content under same nonce fails 409.
	var steerResp string
	for i := range 2 {
		w := postRoute(h, "/v1/threads/steer", steerBody, "alice")
		if w.Code != http.StatusOK || api.Obj(api.Parsed(w.Body.Bytes()))["accepted"] != true {
			close(allowWave1Finish)
			t.Fatalf("alice steer attempt %d: HTTP %d %s", i+1, w.Code, w.Body.String())
		}
		if i == 0 {
			steerResp = w.Body.String()
		} else if w.Body.String() != steerResp {
			close(allowWave1Finish)
			t.Fatalf("idempotent steer retry body %q != first %q", w.Body.String(), steerResp)
		}
	}
	conflictBody := maps.Clone(steerBody)
	conflictBody["content"] = "Different text under same nonce"
	if w := postRoute(h, "/v1/threads/steer", conflictBody, "alice"); w.Code != http.StatusConflict {
		close(allowWave1Finish)
		t.Fatalf("expected 409 REVISION_CONFLICT on nonce reuse, got HTTP %d %s", w.Code, w.Body.String())
	}

	close(allowWave1Finish)
	followEvents := eventsIn(t, postRoute(h, "/v1/threads/follow", api.Object{"key": keyBase64(key), "threadId": chatID, "runId": runID}, "alice"))
	<-run.Finished
	if last := followEvents[len(followEvents)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("expected RUN_FINISHED, got %+v", last)
	}

	turnMu.Lock()
	sawSteerPrompt := slices.ContainsFunc(prompts, func(p string) bool {
		return strings.Contains(p, "<user_steering>") && strings.Contains(p, "Include New Hampshire harbor lights.")
	})
	turnMu.Unlock()
	if !sawSteerPrompt || !criticSawSteer {
		t.Fatalf("expected steering injected into lead prompt (%v) and critic (%v)", sawSteerPrompt, criticSawSteer)
	}

	reply := storedChat(t, rows, key, chatID).Messages[1]
	steerBlockCount := 0
	for _, b := range reply.Timeline {
		if b.Name == domain.ResearchSteerTool && strings.Contains(b.Arguments, "Include New Hampshire harbor lights.") {
			steerBlockCount++
		}
	}
	if steerBlockCount != 1 {
		t.Fatalf("expected exactly 1 %s block recorded on timeline after idempotent retry, got %d (%+v)", domain.ResearchSteerTool, steerBlockCount, reply.Timeline)
	}

	// Verify steered user content reached safeguards classification.
	submissions := screened()
	sawScreenedSteer := false
	for _, sub := range submissions {
		for _, m := range sub.Messages {
			if m.Role == "user" && strings.Contains(m.Content, "Include New Hampshire harbor lights.") {
				sawScreenedSteer = true
			}
		}
	}
	if !sawScreenedSteer {
		t.Fatalf("expected steered user text in safeguards submission, got %+v", submissions)
	}
}
