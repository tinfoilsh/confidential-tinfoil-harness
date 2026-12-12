package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
)

// quizCall is a questions widget's call: a single-choice question and a
// checklist.
func quizCall() api.Object {
	quiz := api.Object{"title": "Driving quiz", "questions": []any{
		api.Object{"id": "q1", "prompt": "A red curb means", "selection": "single", "options": []any{
			api.Object{"id": "a", "label": "No stopping"}, api.Object{"id": "b", "label": "Buses only"}, api.Object{"id": "c", "label": "Loading only"}}},
		api.Object{"id": "q2", "prompt": "Which lights are on at night?", "selection": "multiple", "options": []any{
			api.Object{"id": "x", "label": "Headlights"}, api.Object{"id": "y", "label": "Hazards"}}},
	}}
	return api.Object{"id": "quiz", "toolCallId": "quiz", "type": "tool_call", "name": domain.QuestionsWidget, "arguments": string(api.Raw(quiz)), "complete": true}
}

// quizThread is a chat whose reply asks the quiz, beside a widget that takes
// no answers.
func quizThread() api.Object {
	return api.Object{"title": "Quiz", "titleState": "manual", "createdAt": "2026-01-01T00:00:00Z", "model": "kimi-k3", "messages": []any{
		api.Object{"id": "u1", "role": "user", "content": "quiz me", "createdAt": "2026-01-01T00:00:01Z"},
		api.Object{"id": "a1", "role": "assistant", "content": "Here you go.", "createdAt": "2026-01-01T00:00:02Z", "timeline": []any{
			api.Object{"id": "text", "type": "content", "content": "Here you go."},
			quizCall(),
			api.Object{"id": "clock", "toolCallId": "clock", "type": "tool_call", "name": "render_clock", "arguments": "{}", "complete": true},
		}},
	}}
}

func storeQuiz(rows *memoryRows, thread api.Object) {
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat-1")] = domain.StoredRow{ID: "chat-1", ETag: "1", Data: api.Raw(thread)}
}

// answer saves answers to the stored quiz's call as alice.
func answer(h *harness, key auth.ContentKey, call string, answers api.Object) *httptest.ResponseRecorder {
	return postRoute(h, "/v1/threads/messages/answer", api.Object{"key": keyBase64(key), "threadId": "chat-1", "messageId": "a1", "toolCallId": call, "answers": answers}, "alice")
}

func savedAnswers(t *testing.T, rows *memoryRows, key auth.ContentKey) map[string][]string {
	t.Helper()
	return storedChat(t, rows, key, "chat-1").Messages[1].Timeline[1].Answers
}

// Answers are saved as the user picks them, and start no turn. The next
// question carries those that changed since one last did, which is how the
// model reads them, and keeps them as they were when it was sent.
func TestAnswersReachTheModelWithTheNextQuestion(t *testing.T) {
	var prompt string
	h, rows, key := testChatHarness(t, capturePrompt(&prompt))
	shares := fakeShares(t, h)
	storeQuiz(rows, quizThread())
	for _, picks := range []api.Object{{"q1": []any{"b"}}, {"q2": []any{}}} {
		if w := answer(h, key, "quiz", picks); w.Code != 200 {
			t.Fatalf("answering %v: HTTP %d %s", picks, w.Code, w.Body.String())
		}
	}
	if saved := savedAnswers(t, rows, key); !reflect.DeepEqual(saved, map[string][]string{"q1": {"b"}, "q2": {}}) || prompt != "" {
		t.Fatalf("the answers were saved as %v, and the model was asked %q", saved, prompt)
	}
	// What the model read last of the user: the question before the time
	// reminder that ends every prompt.
	lastQuestion := func() string {
		t.Helper()
		var sent struct {
			Messages []struct {
				Content any `json:"content"`
			} `json:"messages"`
		}
		json.Unmarshal([]byte(prompt), &sent)
		if len(sent.Messages) < 2 {
			t.Fatalf("the model was asked %s", prompt)
		}
		text, _ := sent.Messages[len(sent.Messages)-2].Content.(string)
		return withoutSent(text)
	}
	answers := "<question_answers>\nThe user's answers to the questions of render_questions call quiz (Driving quiz):\n1. A red curb means\nAnswer: [b] Buses only\n2. Which lights are on at night?\nAnswer: (none selected)\n</question_answers>"
	submit := continueInput(key, "chat-1")
	delete(submit, "content")
	finishedRun(t, h, "/v1/threads/turn", submit)
	if got := lastQuestion(); got != answers {
		t.Fatalf("a question of answers alone read as %q", got)
	}
	next := continueInput(key, "chat-1")
	next["content"] = "what next?"
	finishedRun(t, h, "/v1/threads/turn", next)
	if got := lastQuestion(); got != "what next?" {
		t.Fatalf("answers that did not change were sent again: %q", got)
	}
	if w := answer(h, key, "quiz", api.Object{"q1": []any{"c"}}); w.Code != 200 {
		t.Fatalf("changing an answer: HTTP %d %s", w.Code, w.Body.String())
	}
	again := continueInput(key, "chat-1")
	again["content"] = "grade me"
	finishedRun(t, h, "/v1/threads/turn", again)
	if got, want := lastQuestion(), strings.Replace(answers, "[b] Buses only", "[c] Loading only", 1)+"\n\ngrade me"; got != want {
		t.Fatalf("a changed answer was sent as %q, want %q", got, want)
	}
	stored := storedChat(t, rows, key, "chat-1")
	if len(stored.Messages) != 8 || len(stored.Messages[4].Answers) != 0 {
		t.Fatalf("the chat holds %+v", stored.Messages)
	}
	if first, latest := stored.Messages[2].Answers, stored.Messages[6].Answers; len(first) != 1 || len(latest) != 1 || first[0].Questions[0].Selected[0].Label != "Buses only" || latest[0].Questions[0].Selected[0].Label != "Loading only" {
		t.Fatalf("the questions keep the answers %+v and %+v", first, latest)
	}
	empty := continueInput(key, "chat-1")
	delete(empty, "content")
	if w := postRoute(h, "/v1/threads/turn", empty, "alice"); w.Code != 400 {
		t.Fatalf("a question with nothing to send: HTTP %d %s", w.Code, w.Body.String())
	}
	link := api.Str(api.Obj(api.Parsed(postRoute(h, "/v1/threads/share", api.Object{"key": keyBase64(key), "threadId": "chat-1"}, "alice").Body.Bytes()))["url"])
	uploaded, _ := shares.uploaded("chat-1")
	shared := api.Arr(api.Obj(api.Parsed(sharedPayload(t, link, uploaded)))["messages"])
	if len(shared) != 8 || len(api.Arr(api.Obj(shared[2])["answers"])) != 1 {
		t.Fatalf("the share holds %v", shared)
	}
}

// An answer the widget does not offer is refused and leaves the answers
// saved before it; null leaves a question unanswered.
func TestAnswersTheWidgetDoesNotOfferAreRefused(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	storeQuiz(rows, quizThread())
	if w := answer(h, key, "quiz", api.Object{"q1": []any{"a"}, "q2": []any{"x"}}); w.Code != 200 {
		t.Fatalf("answering: HTTP %d %s", w.Code, w.Body.String())
	}
	for _, tc := range []struct {
		name, message, call string
		answers             api.Object
		code                string
	}{
		{"an option the widget does not offer", "a1", "quiz", api.Object{"q1": []any{"d"}}, "REVISION_CONFLICT"},
		{"a question the widget does not ask", "a1", "quiz", api.Object{"q9": []any{"a"}}, "REVISION_CONFLICT"},
		{"two options for a single choice", "a1", "quiz", api.Object{"q1": []any{"a", "b"}}, "BAD_REQUEST"},
		{"a widget that asks nothing", "a1", "clock", api.Object{"q1": []any{"a"}}, "BAD_REQUEST"},
		{"a message that is not a reply", "u1", "quiz", api.Object{"q1": []any{"a"}}, "BAD_REQUEST"},
	} {
		w := postRoute(h, "/v1/threads/messages/answer", api.Object{"key": keyBase64(key), "threadId": "chat-1", "messageId": tc.message, "toolCallId": tc.call, "answers": tc.answers}, "alice")
		if code := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])["code"]; w.Code == 200 || code != tc.code {
			t.Errorf("%s: HTTP %d %s", tc.name, w.Code, w.Body.String())
		}
	}
	if saved := savedAnswers(t, rows, key); !reflect.DeepEqual(saved, map[string][]string{"q1": {"a"}, "q2": {"x"}}) {
		t.Fatalf("a refused answer left %v", saved)
	}
	if w := answer(h, key, "quiz", api.Object{"q1": nil}); w.Code != 200 {
		t.Fatalf("clearing an answer: HTTP %d %s", w.Code, w.Body.String())
	}
	if saved := savedAnswers(t, rows, key); !reflect.DeepEqual(saved, map[string][]string{"q2": {"x"}}) {
		t.Fatalf("a cleared answer left %v", saved)
	}
}

// Answers given while a reply is continued stay with it once the
// continuation is saved, what the user wrote as what they picked.
func TestAnswersGivenDuringAContinuationAreKept(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	storeQuiz(rows, surveyThread())
	in := continueInput(key, "chat-1")
	in["kind"], in["messageId"] = "continue", "a1"
	delete(in, "content")
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	if w := answerWith(h, key, api.Object{"answers": api.Object{"q3": []any{"m"}}, "written": api.Object{"q1": "By train"}}); w.Code != 200 {
		t.Fatalf("answering during the run: HTTP %d %s", w.Code, w.Body.String())
	}
	release()
	<-run.Finished
	reply := storedChat(t, rows, key, "chat-1").Messages[1]
	if !strings.HasSuffix(reply.Content, "partial done") || !reflect.DeepEqual(reply.Timeline[1].Answers, map[string][]string{"q3": {"m"}}) || !reflect.DeepEqual(reply.Timeline[1].Written, map[string]string{"q1": "By train"}) {
		t.Fatalf("the continued reply was saved as %+v", reply)
	}
}

// The model is told when its questions repeat an id, which would make an
// answer ambiguous, and otherwise that the user answers them in place.
func TestQuestionIDsAreUnique(t *testing.T) {
	set := &engine.Toolset{Widgets: catalogWidgets(domain.QuestionsWidget), Local: func(context.Context, engine.ToolCall) (any, error) { return "[rendered for the user]", nil }}
	for _, args := range []string{
		`{"questions":[{"id":"q1","prompt":"One","selection":"single","options":[{"id":"a","label":"A"}]},{"id":"q1","prompt":"Two","selection":"single","options":[{"id":"a","label":"A"}]}]}`,
		`{"questions":[{"id":"q1","prompt":"One","selection":"multiple","options":[{"id":"a","label":"A"},{"id":"a","label":"B"}]}]}`,
	} {
		if model, _ := invokeWidget(t, set, engine.ToolCall{ID: "c1", Name: domain.QuestionsWidget, Args: args}); !strings.Contains(model, "is used more than once") {
			t.Errorf("questions %s read as %s", args, model)
		}
	}
	if model, _ := invokeWidget(t, set, engine.ToolCall{ID: "c2", Name: domain.QuestionsWidget, Args: api.Str(quizCall()["arguments"])}); model != domain.QuestionsShown {
		t.Fatalf("valid questions read as %s", model)
	}
}

// Regenerated questions start unanswered: the answers were to the
// questions the user was shown.
func TestRetriedQuestionsStartUnanswered(t *testing.T) {
	replacement := `{"questions":[{"id":"q1","prompt":"A blue curb means","selection":"single","options":[{"id":"a","label":"Disabled parking"}]}]}`
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(api.Object{"choices": []api.Object{{"message": api.Object{"content": replacement}}}})
	})
	h.models.Catalog.Get().EnabledWidgets = []string{domain.QuestionsWidget}
	thread := quizThread()
	call := api.Obj(api.Arr(api.Obj(api.Arr(thread["messages"])[1])["timeline"])[1])
	call["answers"], call["written"] = api.Object{"q1": []any{"a"}}, api.Object{"q2": "Fog lights"}
	storeQuiz(rows, thread)
	in := continueInput(key, "chat-1")
	in["kind"], in["toolCallId"], in["widgets"] = "retryToolCall", "quiz", []any{domain.QuestionsWidget}
	delete(in, "content")
	finishedRun(t, h, "/v1/threads/turn", in)
	if retried := storedChat(t, rows, key, "chat-1").Messages[1].Timeline[1]; retried.Arguments != replacement || retried.Answers != nil || retried.Written != nil {
		t.Fatalf("the retried questions were saved as %s with answers %v and written answers %v", retried.Arguments, retried.Answers, retried.Written)
	}
}

// surveyThread is a chat whose reply asks a single-choice question and a
// checklist that also take a written answer, and a question that takes none.
func surveyThread() api.Object {
	survey := api.Object{"title": "Trip", "questions": []any{
		api.Object{"id": "q1", "prompt": "How do you travel?", "selection": "single", "freeText": true, "options": []any{
			api.Object{"id": "a", "label": "By car"}, api.Object{"id": "b", "label": "By plane"}}},
		api.Object{"id": "q2", "prompt": "What do you pack?", "selection": "multiple", "freeText": true, "options": []any{
			api.Object{"id": "x", "label": "Maps"}, api.Object{"id": "y", "label": "Snacks"}}},
		api.Object{"id": "q3", "prompt": "Window or aisle?", "selection": "single", "options": []any{
			api.Object{"id": "m", "label": "Window"}, api.Object{"id": "n", "label": "Aisle"}}},
	}}
	thread := quizThread()
	api.Obj(api.Arr(api.Obj(api.Arr(thread["messages"])[1])["timeline"])[1])["arguments"] = string(api.Raw(survey))
	return thread
}

// answerWith saves picks and written answers to the stored chat's questions
// as alice.
func answerWith(h *harness, key auth.ContentKey, answers api.Object) *httptest.ResponseRecorder {
	in := api.Object{"key": keyBase64(key), "threadId": "chat-1", "messageId": "a1", "toolCallId": "quiz"}
	for member, value := range answers {
		in[member] = value
	}
	return postRoute(h, "/v1/threads/messages/answer", in, "alice")
}

// What the user writes in answer to a question that takes it is saved as
// their picks are, as the session announces, and reaches the model with
// them. A single-choice question holds an option or a written answer, the
// one given last, and a checklist both. A written answer that changed is
// sent again, and a message keeps what it sent.
func TestWrittenAnswersReachTheModelBesideThePicks(t *testing.T) {
	var prompt string
	h, rows, key := testChatHarness(t, capturePrompt(&prompt))
	storeQuiz(rows, surveyThread())
	if features := api.Obj(api.Obj(api.Parsed(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes()))["features"]); features["writtenAnswers"] != true {
		t.Fatalf("the session offers %v", features)
	}
	saved := func() (map[string][]string, map[string]string) {
		t.Helper()
		block := storedChat(t, rows, key, "chat-1").Messages[1].Timeline[1]
		return block.Answers, block.Written
	}
	for _, step := range []struct {
		change  api.Object
		picks   map[string][]string
		written map[string]string
	}{
		{api.Object{"answers": api.Object{"q1": []any{"a"}, "q2": []any{"x"}}}, map[string][]string{"q1": {"a"}, "q2": {"x"}}, nil},
		{api.Object{"written": api.Object{"q1": "By train", "q2": "and a tent"}}, map[string][]string{"q2": {"x"}}, map[string]string{"q1": "By train", "q2": "and a tent"}},
		{api.Object{"answers": api.Object{"q1": []any{"b"}}}, map[string][]string{"q1": {"b"}, "q2": {"x"}}, map[string]string{"q2": "and a tent"}},
		{api.Object{"written": api.Object{"q1": "By train"}, "answers": api.Object{"q2": []any{"y", "x"}}}, map[string][]string{"q2": {"x", "y"}}, map[string]string{"q1": "By train", "q2": "and a tent"}},
	} {
		if w := answerWith(h, key, step.change); w.Code != 200 {
			t.Fatalf("answering %v: HTTP %d %s", step.change, w.Code, w.Body.String())
		}
		if picks, written := saved(); !reflect.DeepEqual(picks, step.picks) || !reflect.DeepEqual(written, step.written) {
			t.Fatalf("answering %v left the picks %v and the written answers %v", step.change, picks, written)
		}
	}
	lastQuestion := func() string {
		t.Helper()
		var sent struct {
			Messages []struct {
				Content any `json:"content"`
			} `json:"messages"`
		}
		json.Unmarshal([]byte(prompt), &sent)
		if len(sent.Messages) < 2 {
			t.Fatalf("the model was asked %s", prompt)
		}
		text, _ := sent.Messages[len(sent.Messages)-2].Content.(string)
		return withoutSent(text)
	}
	answers := "<question_answers>\nThe user's answers to the questions of render_questions call quiz (Trip):\n1. How do you travel?\nWritten answer: By train\n2. What do you pack?\nAnswer: [x] Maps; [y] Snacks\nWritten answer: and a tent\n3. Window or aisle?\nAnswer: (not answered)\n</question_answers>"
	submit := continueInput(key, "chat-1")
	delete(submit, "content")
	finishedRun(t, h, "/v1/threads/turn", submit)
	if got := lastQuestion(); got != answers {
		t.Fatalf("written answers read as %q", got)
	}
	next := continueInput(key, "chat-1")
	next["content"] = "what next?"
	finishedRun(t, h, "/v1/threads/turn", next)
	if got := lastQuestion(); got != "what next?" {
		t.Fatalf("written answers that did not change were sent again: %q", got)
	}
	if w := answerWith(h, key, api.Object{"written": api.Object{"q2": "and a stove"}}); w.Code != 200 {
		t.Fatalf("writing another answer: HTTP %d %s", w.Code, w.Body.String())
	}
	again := continueInput(key, "chat-1")
	again["content"] = "plan it"
	finishedRun(t, h, "/v1/threads/turn", again)
	want := strings.Replace(answers, "and a tent", "and a stove", 1) + "\n\nplan it"
	if got := lastQuestion(); got != want {
		t.Fatalf("a changed written answer was sent as %q, want %q", got, want)
	}
	stored := storedChat(t, rows, key, "chat-1")
	if first, latest := stored.Messages[2].Answers, stored.Messages[6].Answers; len(first) != 1 || len(latest) != 1 ||
		first[0].Questions[0].Written != "By train" || !first[0].Questions[0].Answered || len(first[0].Questions[0].Selected) != 0 ||
		first[0].Questions[1].Written != "and a tent" || latest[0].Questions[1].Written != "and a stove" || len(latest[0].Questions[1].Selected) != 2 || first[0].Questions[2].Answered {
		t.Fatalf("the questions keep the answers %+v and %+v", first, latest)
	}
	if w := answerWith(h, key, api.Object{"written": api.Object{"q1": nil, "q2": nil}}); w.Code != 200 {
		t.Fatalf("taking back what was written: HTTP %d %s", w.Code, w.Body.String())
	}
	if picks, written := saved(); !reflect.DeepEqual(picks, map[string][]string{"q2": {"x", "y"}}) || written != nil {
		t.Fatalf("taking back what was written left the picks %v and the written answers %v", picks, written)
	}
}

// A client that changes a single-choice question's option for a written
// answer, or the reverse, may name the one it takes away as null beside the
// one it gives, as the apps do: only an option and a written answer given
// together are refused.
func TestASingleChoiceAnswerIsChangedForTheOtherKindInOneRequest(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	storeQuiz(rows, surveyThread())
	for _, step := range []struct {
		change  api.Object
		picks   map[string][]string
		written map[string]string
	}{
		{api.Object{"answers": api.Object{"q1": []any{"a"}}}, map[string][]string{"q1": {"a"}}, nil},
		{api.Object{"answers": api.Object{"q1": nil}, "written": api.Object{"q1": "By train"}}, nil, map[string]string{"q1": "By train"}},
		{api.Object{"answers": api.Object{"q1": []any{"b"}}, "written": api.Object{"q1": nil}}, map[string][]string{"q1": {"b"}}, nil},
	} {
		if w := answerWith(h, key, step.change); w.Code != 200 {
			t.Fatalf("answering %v: HTTP %d %s", step.change, w.Code, w.Body.String())
		}
		if block := storedChat(t, rows, key, "chat-1").Messages[1].Timeline[1]; !reflect.DeepEqual(block.Answers, step.picks) || !reflect.DeepEqual(block.Written, step.written) {
			t.Fatalf("answering %v left the picks %v and the written answers %v", step.change, block.Answers, block.Written)
		}
	}
}

// A written answer the widget cannot take is refused and leaves the answers
// saved before it: one to a question that takes none or is not asked, one
// that says nothing or runs past the limit, counted in characters, and one
// sent beside a pick for the same single-choice question.
func TestWrittenAnswersTheWidgetDoesNotTakeAreRefused(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	storeQuiz(rows, surveyThread())
	longest := strings.Repeat("é", domain.MaxWrittenAnswer)
	if w := answerWith(h, key, api.Object{"answers": api.Object{"q3": []any{"m"}}, "written": api.Object{"q2": longest}}); w.Code != 200 {
		t.Fatalf("answering: HTTP %d %s", w.Code, w.Body.String())
	}
	for _, tc := range []struct {
		name   string
		change api.Object
		code   string
	}{
		{"a question that takes no written answer", api.Object{"written": api.Object{"q3": "Either"}}, "REVISION_CONFLICT"},
		{"a question the widget does not ask", api.Object{"written": api.Object{"q9": "Either"}}, "REVISION_CONFLICT"},
		{"white space", api.Object{"written": api.Object{"q1": " \n\t"}}, "BAD_REQUEST"},
		{"a character past the limit", api.Object{"written": api.Object{"q1": longest + "é"}}, "BAD_REQUEST"},
		{"an option and a written answer for a single choice", api.Object{"answers": api.Object{"q1": []any{"a"}}, "written": api.Object{"q1": "By train"}}, "BAD_REQUEST"},
		{"a refused answer beside one that would be saved", api.Object{"answers": api.Object{"q1": []any{"a"}}, "written": api.Object{"q3": "Either"}}, "REVISION_CONFLICT"},
		{"no question named", api.Object{"answers": api.Object{}, "written": api.Object{}}, "BAD_REQUEST"},
	} {
		w := answerWith(h, key, tc.change)
		if code := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])["code"]; w.Code == 200 || code != tc.code {
			t.Errorf("%s: HTTP %d %s", tc.name, w.Code, w.Body.String())
		}
	}
	block := storedChat(t, rows, key, "chat-1").Messages[1].Timeline[1]
	if !reflect.DeepEqual(block.Answers, map[string][]string{"q3": {"m"}}) || !reflect.DeepEqual(block.Written, map[string]string{"q2": longest}) {
		t.Fatalf("a refused answer left the picks %v and the written answers %v", block.Answers, block.Written)
	}
}
