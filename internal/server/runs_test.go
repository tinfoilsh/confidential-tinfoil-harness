package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
)

// The harness holds a chat only while its reply runs: there is no limit on
// how many it runs at once, and nothing stays behind.
func TestManyChatsRunWithoutARegistryLimit(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	const chats, turnsPerChat = 150, 2
	var wg sync.WaitGroup
	results := make(chan []event, chats*turnsPerChat)
	for chat := range chats {
		id := fmt.Sprintf("%013d_local", chat)
		for range turnsPerChat {
			wg.Go(func() {
				w := postRoute(h, "/v1/threads/turn", localInput(id, priorThread()), "alice")
				if w.Code != 200 {
					t.Errorf("%s: HTTP %d %s", id, w.Code, w.Body.String())
					return
				}
				results <- eventsIn(t, w)
			})
		}
	}
	wg.Wait()
	close(results)
	finished := 0
	for events := range results {
		if last := events[len(events)-1]; last.Type == "RUN_FINISHED" {
			finished++
		} else {
			t.Errorf("a turn ended with %+v", last)
		}
	}
	if finished != chats*turnsPerChat {
		t.Fatalf("%d of %d turns finished", finished, chats*turnsPerChat)
	}
	if threads, runs, requests := liveCount(h); threads+runs+requests != 0 {
		t.Fatalf("finished runs left %d chats, %d runs and %d requests behind", threads, runs, requests)
	}
}

func TestChatReplyLimitsApplyOnlyWhenStartingAReply(t *testing.T) {
	model, release := heldModel()
	var calls atomic.Int32
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			model(w, r)
			return
		}
		io.WriteString(w, "data: [DONE]\n\n")
	})
	t.Cleanup(release)
	var active string
	var starts int
	rows.cp.ChatReply = func(user, id, action string) *controlplane.Error {
		if user != "alice" {
			t.Errorf("unexpected caller %q", user)
		}
		switch action {
		case "start":
			starts++
			if active != "" {
				return &controlplane.Error{StatusCode: 429, Code: "CHAT_REPLIES_BUSY", RetryAfterSeconds: 5, MaxActiveReplies: 4}
			}
			if starts > 1 {
				return &controlplane.Error{StatusCode: 429, Code: "CHAT_TOKEN_RATE", RetryAfterSeconds: 17}
			}
			active = id
		case "release":
			if active != id {
				t.Error("released a different reply")
			}
			active = ""
		}
		return nil
	}
	alice := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	start := func(in api.Object) *engine.Run {
		t.Helper()
		run, err := h.engine.AcceptTurn(t.Context(), alice, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	in := sendInput(key)
	first := start(in)
	awaitFrame(t, first.Log, "TEXT_MESSAGE_CHUNK")
	if start(in) != first {
		t.Fatal("retry acquired another slot")
	}
	next := start(continueInput(key, first.Thread.ID))
	rows.cp.Mu.Lock()
	onlyFirst := starts == 1 && active != "" && active != first.Log.ID
	rows.cp.Mu.Unlock()
	if !next.Queued || !onlyFirst {
		t.Fatal("a queued or reattached turn took a slot, or the private run id left the harness")
	}
	w := postRoute(h, "/v1/threads/turn", sendInput(key), "alice")
	e := refusalOf(w)
	if w.Code != 429 || e.Code != "RATE_LIMITED" || e.Action != "retry" || e.RetryAfter != 5 || w.Header().Get("Retry-After") != "5" ||
		e.Display == nil || e.Display.Title != "You already have 4 replies in progress" || !strings.Contains(e.Display.Suggestion, "stop a reply") {
		t.Fatalf("concurrent start: HTTP %d %s", w.Code, w.Body.String())
	}
	release()
	<-next.Finished
	_, frames, _, _, _, done := next.Log.Frames.Read(0)
	defer done()
	var last struct {
		Type string `json:"type"`
		api.Error
	}
	if json.Unmarshal(frames[len(frames)-1], &last) != nil || last.Type != "RUN_ERROR" || last.Code != "RATE_LIMITED" || last.RetryAfter != 17 || calls.Load() != 1 ||
		last.Display == nil || last.Display.Title != "Chat token limit reached" || !strings.Contains(last.Display.Suggestion, "each minute") {
		t.Fatalf("queued turn ended with %+v after %d model calls", last, calls.Load())
	}
}

func TestChatReplyReturnsSlotOnFailedStartAndCancellation(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	var active string
	var releases int
	rows.cp.ChatReply = func(_, id, action string) *controlplane.Error {
		switch action {
		case "start":
			if active != "" {
				t.Error("slot was still held")
			}
			active = id
		case "release":
			if active != id {
				t.Error("released the wrong reply")
			}
			active = ""
			releases++
		}
		return nil
	}
	missing := continueInput(key, "missing")
	if w := postRoute(h, "/v1/threads/turn", missing, "alice"); w.Code != 404 {
		t.Fatalf("missing thread: HTTP %d %s", w.Code, w.Body.String())
	}
	rows.cp.Mu.Lock()
	returned := releases == 1 && active == ""
	rows.cp.Mu.Unlock()
	if !returned {
		t.Fatal("failed preparation did not return its slot")
	}
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(t.Context(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	h.engine.StopThread(p, run.Thread.ID)
	<-run.Finished
	rows.cp.Mu.Lock()
	defer rows.cp.Mu.Unlock()
	if releases != 2 || active != "" {
		t.Fatalf("got %d releases, slot still held: %t", releases, active != "")
	}
}

func TestChatReplyCannotBeCancelledDuringRelease(t *testing.T) {
	model, finish := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(finish)
	releasing, allow := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(allow) })
	t.Cleanup(unblock)
	rows.cp.ChatReply = func(_, _, action string) *controlplane.Error {
		if action == controlplane.ChatReplyRelease {
			close(releasing)
			<-allow
		}
		return nil
	}
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(t.Context(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	finish()
	<-releasing
	cancel := requestOf[engine.RunRequest](api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID})
	if _, err := h.engine.CancelThread(t.Context(), p, key, cancel); err == nil || api.AsError(err).Code != "RUN_IN_FLIGHT" {
		t.Fatalf("late cancellation: %v", err)
	}
	unblock()
	awaitFrame(t, run.Log, "RUN_FINISHED")
}

func TestFreeTurnRetryFollowsTheLastReplyButAQueuedTurnNeedsItsOwnAllowance(t *testing.T) {
	model, release := heldModel()
	h, rows, _ := testChatHarness(t, model)
	t.Cleanup(release)
	const key = "free_anonymous-key"
	var attempts atomic.Int32
	rows.cp.Mu.Lock()
	rows.cp.FreeChatTurn = func(user, held, turn string, refund bool) (int, *controlplane.Error) {
		if user != "" || held != key || refund {
			t.Error("unexpected account, key or refund for an anonymous reply")
		}
		if attempts.Add(1) > 1 {
			return 0, &controlplane.Error{StatusCode: http.StatusTooManyRequests}
		}
		return 0, nil
	}
	rows.cp.Mu.Unlock()
	p := &auth.Principal{Anonymous: true, AnonymousID: api.HashHex([]byte(key)), InferenceKey: key}
	credential, err := h.auth.Inference(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	start := func(in api.Object) *engine.Run {
		t.Helper()
		run, err := h.engine.AcceptTurn(t.Context(), p, credential, auth.ContentKey{}, requestOf[engine.TurnRequest](in))
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	in := localInput("", nil)
	first := start(in)
	awaitFrame(t, first.Log, "TEXT_MESSAGE_CHUNK")
	if retry := start(in); retry != first {
		t.Fatal("a retry did not follow its live run")
	}
	queued := start(localInput(first.Thread.ID, nil))
	if !queued.Queued || attempts.Load() != 1 {
		t.Fatalf("admission spent %d requests before the queued reply started", attempts.Load())
	}
	release()
	awaitFrame(t, first.Log, "RUN_FINISHED")
	awaitFrame(t, queued.Log, "RUN_ERROR")
	<-queued.Finished
	_, frames, _, _, _, done := queued.Log.Frames.Read(0)
	defer done()
	var last event
	if json.Unmarshal(frames[len(frames)-1], &last) != nil || last.Code != "QUOTA_EXHAUSTED" || attempts.Load() != 2 {
		t.Fatalf("queued turn ended with %+v after %d reservations", last, attempts.Load())
	}
}

// A queued turn that cannot start ends with its own error, and the turns
// queued after it still run.
func TestAQueuedTurnThatCannotStartDoesNotStallTheQueue(t *testing.T) {
	model, release := heldModel()
	h, _, key := testChatHarness(t, model)
	t.Cleanup(release)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	first, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, first.Log, "TEXT_MESSAGE_CHUNK")
	broken := continueInput(key, first.Thread.ID)
	broken["kind"], broken["messageId"] = "edit", "no-such-message"
	queue := []*engine.Run{}
	for _, in := range []api.Object{broken, continueInput(key, first.Thread.ID)} {
		run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
		if err != nil || !run.Queued {
			t.Fatalf("turn not queued: %v", err)
		}
		queue = append(queue, run)
	}
	release()
	awaitFrame(t, first.Log, "RUN_FINISHED")
	awaitFrame(t, queue[0].Log, "RUN_ERROR")
	awaitFrame(t, queue[1].Log, "RUN_FINISHED")
	<-queue[1].Finished
	if threads, runs, requests := liveCount(h); threads+runs+requests != 0 {
		t.Fatalf("the queue left %d chats, %d runs and %d requests behind", threads, runs, requests)
	}
}

// A turn past a chat's full queue is refused as such, not as the caller's
// exhausted quota.
func TestAFullQueueIsNotAnExhaustedQuota(t *testing.T) {
	model, release := heldModel()
	h, _, key := testChatHarness(t, model)
	t.Cleanup(release)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	first, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, first.Log, "TEXT_MESSAGE_CHUNK")
	for range engine.MaxQueuedTurns {
		if run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](continueInput(key, first.Thread.ID))); err != nil || !run.Queued {
			t.Fatalf("turn not queued: %v", err)
		}
	}
	_, err = h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](continueInput(key, first.Thread.ID)))
	if e := api.AsError(err); e.HTTP != 429 || e.Code != "QUEUE_FULL" {
		t.Fatalf("a turn past a full queue was refused with %v", err)
	}
}

// Deleting a chat ends every turn queued on it with a terminal frame.
func TestDeletingAChatEndsItsQueuedTurns(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	first, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, first.Log, "TEXT_MESSAGE_CHUNK")
	queued, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](continueInput(key, first.Thread.ID)))
	if err != nil || !queued.Queued {
		t.Fatalf("turn not queued: %v", err)
	}
	if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": first.Thread.ID}, "alice"); w.Code != 200 {
		t.Fatalf("delete: HTTP %d %s", w.Code, w.Body.String())
	}
	awaitFrame(t, queued.Log, "RUN_FINISHED")
	awaitFrame(t, first.Log, "RUN_FINISHED")
	<-first.Finished
	if _, err := rows.Load(context.Background(), p, key, "chat", first.Thread.ID); api.AsError(err).HTTP != 404 {
		t.Fatalf("the deleted chat came back: %v", err)
	}
	if threads, runs, requests := liveCount(h); threads+runs+requests != 0 {
		t.Fatalf("the deleted chat left %d chats, %d runs and %d requests behind", threads, runs, requests)
	}
}

// A chat deleted while its turn starts stays deleted, whether this instance
// deletes it or another does between the turn's read and its write.
func TestAChatDeletedAsItsTurnStartsStaysDeleted(t *testing.T) {
	t.Run("here", func(t *testing.T) {
		h, rows, key := testChatHarness(t, nil)
		// The turn's flag lookup is held while the chat is deleted.
		asked, answer := make(chan struct{}), make(chan struct{})
		var once sync.Once
		cp := httptest.NewServer(trading(func(w http.ResponseWriter, r *http.Request) {
			once.Do(func() {
				close(asked)
				<-answer
			})
			io.WriteString(w, `{"flags":[]}`)
		}))
		t.Cleanup(cp.Close)
		release := sync.OnceFunc(func() { close(answer) })
		t.Cleanup(release)
		h.useAuth(testAuth(cp))
		in := sendInput(key)
		refused := make(chan *httptest.ResponseRecorder, 1)
		go func() { refused <- postRoute(h, "/v1/threads/turn", in, "alice") }()
		<-asked
		if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": in["threadId"]}, "alice"); w.Code != 200 {
			t.Fatalf("delete: HTTP %d %s", w.Code, w.Body.String())
		}
		release()
		if w := <-refused; w.Code != 404 {
			t.Fatalf("a turn on a deleted chat: HTTP %d %s", w.Code, w.Body.String())
		}
		if _, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", api.Str(in["threadId"])); api.AsError(err).HTTP != 404 {
			t.Fatalf("the deleted chat came back: %v", err)
		}
	})
	t.Run("elsewhere", func(t *testing.T) {
		h, rows, key := testChatHarness(t, nil)
		id := domain.RowID()
		name := rowMapKey(&auth.Principal{ID: "alice"}, "chat", id)
		rows.rows[name] = domain.StoredRow{ID: id, ETag: "1", Data: api.Raw(api.Object{"title": "Old", "messages": []any{}})}
		// The control plane removes the chat for another instance just before the
		// turn's write, which then conflicts.
		rows.refuse = func(*domain.StoredRow) error {
			delete(rows.rows, name)
			rows.refuse = nil
			return nil
		}
		in := continueInput(key, id)
		if w := postRoute(h, "/v1/threads/turn", in, "alice"); w.Code != 404 {
			t.Fatalf("a turn on a deleted chat: HTTP %d %s", w.Code, w.Body.String())
		}
		if _, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", id); api.AsError(err).HTTP != 404 {
			t.Fatalf("the deleted chat came back: %v", err)
		}
	})
}

// within fails the test if call does not return promptly, or fails.
func within(t *testing.T, what string, call func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not return promptly", what)
	}
}

// A finishing run's writes hold no lock: while its commit waits on the control plane, its
// chat can still be followed and cancelled, and other chats still run.
func TestAFinishingRunsWritesBlockNothing(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	committing, commit := make(chan struct{}), make(chan struct{})
	var once, released sync.Once
	release := func() { released.Do(func() { close(commit) }) }
	t.Cleanup(release)
	rows.refuse = func(row *domain.StoredRow) error {
		if chat := mustRead(domain.ReadThreadRow(row)); len(chat.Messages) == 2 && chat.ActiveRun == nil {
			once.Do(func() {
				close(committing)
				<-commit
			})
		}
		return nil
	}
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	<-committing
	follow := func(r *engine.Run) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/threads/follow", bytes.NewReader(api.Raw(api.Object{"key": keyBase64(key), "threadId": r.Thread.ID, "runId": r.Log.ID})))
		signIn(req, "alice")
		return replayOf(h, req)
	}
	within(t, "following", func() error {
		if w := follow(run); w.Code != 200 || !strings.HasPrefix(w.Body.String(), `id: 0`+"\n"+`data: {"type":"RUN_STARTED"`) {
			return fmt.Errorf("HTTP %d %s", w.Code, w.Body.String())
		}
		return nil
	})
	within(t, "cancelling", func() error {
		if _, err := h.engine.CancelThread(context.Background(), p, key, requestOf[engine.RunRequest](api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID})); api.AsError(err).Code != "RUN_IN_FLIGHT" {
			return fmt.Errorf("a finishing run answered %v", err)
		}
		return nil
	})
	within(t, "asking to be notified", func() error {
		if w := postRoute(h, "/v1/threads/notify", notifyInput(key, run, firstTag), "alice"); w.Code != 409 || refusalOf(w).Code != "RUN_IN_FLIGHT" {
			return fmt.Errorf("a finishing run answered HTTP %d %s", w.Code, w.Body.String())
		}
		return nil
	})
	within(t, "another chat", func() error {
		if w := postRoute(h, "/v1/threads/turn", localInput("0000000000007_local", priorThread()), "alice"); !strings.Contains(w.Body.String(), `"type":"RUN_FINISHED"`) {
			return fmt.Errorf("HTTP %d %s", w.Code, w.Body.String())
		}
		return nil
	})
	release()
	awaitFrame(t, run.Log, "RUN_FINISHED")
}

// A run names the instance holding it, the same for every run of the
// process, so requests about any of its runs can be routed back to it. The
// chat's hint that the run is streaming names it too, for a client that
// opens the chat again.
func TestARunNamesTheInstanceHoldingIt(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	var named []string
	for range 2 {
		events := eventsIn(t, postRoute(h, "/v1/threads/turn", sendInput(key), "alice"))
		run := api.Obj(api.Obj(api.Obj(eventOfType(events, "STATE_SNAPSHOT").Snapshot)["thread"])["activeRun"])
		if run["instance"] != events[0].Instance {
			t.Fatalf("the chat's running hint is %v, not the run's instance %q", run, events[0].Instance)
		}
		named = append(named, events[0].Instance)
	}
	if named[0] == "" || named[0] != named[1] || named[0] != engine.InstanceID() {
		t.Fatalf("runs named instances %q, not this one, %q", named, engine.InstanceID())
	}
}

// Re-attaching to a live run resumes after the last frame the client applied,
// as Last-Event-ID names it, or replays it from its first frame when the
// client names none. A cursor the run never sent is refused. A run that is no
// longer live is not found.
func TestFollowResumesALiveRunAfterTheClientsCursor(t *testing.T) {
	model, release := heldModel()
	h, _, key := testChatHarness(t, model)
	t.Cleanup(release)
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	request := func(lastEventID string) *http.Request {
		in := api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID}
		req := httptest.NewRequest(http.MethodPost, "/v1/threads/follow", bytes.NewReader(api.Raw(in)))
		signIn(req, "alice")
		if lastEventID != "" {
			req.Header.Set("Last-Event-ID", lastEventID)
		}
		return req
	}
	_, frames, _, _, _, _ := run.Log.Frames.Read(0)
	for _, tc := range []struct {
		lastEventID string
		first       int
	}{{"", 0}, {"1", 2}} {
		w := replayOf(h, request(tc.lastEventID))
		ids := regexp.MustCompile(`(?m)^id: (\d+)$`).FindAllStringSubmatch(w.Body.String(), -1)
		events := eventsIn(t, w)
		if len(ids) != len(frames)-tc.first || len(events) != len(ids) || eventOfType(events, "TEXT_MESSAGE_CHUNK") == nil {
			t.Fatalf("after %q: replayed %d of %d frames: %s", tc.lastEventID, len(events), len(frames), w.Body.String())
		}
		for i, id := range ids {
			if id[1] != strconv.Itoa(tc.first+i) {
				t.Fatalf("after %q: frame %d replayed as id %s", tc.lastEventID, tc.first+i, id[1])
			}
		}
	}
	for _, lastEventID := range []string{strconv.Itoa(len(frames)), "-1", "first"} {
		w := replayOf(h, request(lastEventID))
		if e := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"]); w.Code != 400 || e["code"] != "BAD_REQUEST" || e["action"] != "stop" {
			t.Fatalf("following after %q: HTTP %d %s", lastEventID, w.Code, w.Body.String())
		}
	}
	release()
	<-run.Finished
	if w := replayOf(h, request("")); w.Code != 404 || !strings.Contains(w.Body.String(), "RUN_NOT_FOUND") {
		t.Fatalf("following a finished run: HTTP %d %s", w.Code, w.Body.String())
	}
}

// The deltas a fast model streams leave in fewer frames: each run of them to
// one message, reasoning or call joins into a frame or two, which leave
// before whatever follows them. A client and the chat the run keeps hold the
// reply as the model wrote it, its last deltas included.
func TestDeltasThatFollowEachOtherLeaveTogether(t *testing.T) {
	delta := func(field, text string) string {
		return "data: " + string(api.Raw(api.Object{"choices": []api.Object{{"delta": api.Object{field: text}}}})) + "\n\n"
	}
	var first, answer strings.Builder
	for _, piece := range []string{"Let", " me", " look"} {
		first.WriteString(delta("reasoning_content", piece))
	}
	words := strings.Fields(strings.Repeat("cats are great ", 40))
	for _, word := range words {
		first.WriteString(delta("content", word+" "))
		answer.WriteString(word + " ")
	}
	first.WriteString(toolCallChunk(0, "lookup", "lookup_order", `{"id":`) + toolCallChunk(0, "", "", "1") + toolCallChunk(0, "", "", "}"))
	var turns atomic.Int32
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		if turns.Add(1) == 1 {
			io.WriteString(w, first.String()+"data: [DONE]\n\n")
			return
		}
		io.WriteString(w, delta("content", "Order")+delta("content", " 1")+delta("content", " shipped")+"data: [DONE]\n\n")
	})
	in := sendInput(key)
	events := finishedRun(t, h, "/v1/threads/turn", in)
	var steps []string
	texts := 0
	for _, e := range events {
		if !strings.HasPrefix(e.Type, "TEXT_") && !strings.HasPrefix(e.Type, "REASONING_") && !strings.HasPrefix(e.Type, "TOOL_CALL_") {
			continue
		}
		if e.Type == "TEXT_MESSAGE_CHUNK" {
			texts++
		}
		if len(steps) == 0 || steps[len(steps)-1] != e.Type {
			steps = append(steps, e.Type)
		}
	}
	if want := []string{"REASONING_MESSAGE_CHUNK", "TEXT_MESSAGE_CHUNK", "TOOL_CALL_START", "TOOL_CALL_ARGS", "TOOL_CALL_END", "TEXT_MESSAGE_CHUNK"}; !slices.Equal(steps, want) {
		t.Fatalf("the reply's frames came as %v, not %v", steps, want)
	}
	if texts*4 > len(words) {
		t.Fatalf("the reply's %d text deltas left in %d frames", len(words)+3, texts)
	}
	row, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", events[0].ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	var kept [][2]string
	for _, block := range mustRead(domain.ReadThreadRow(row)).Messages[1].Timeline {
		kept = append(kept, [2]string{block.Type, block.Content + block.Arguments})
	}
	if want := [][2]string{{"thinking", "Let me look"}, {"content", answer.String()}, {"tool_call", `{"id":1}`}, {"content", "Order 1 shipped"}}; !slices.Equal(kept, want) {
		t.Fatalf("the chat kept the reply as %q", kept)
	}
}

// A delta held back to join the ones after it leaves within a moment though
// the model sends nothing more, the reply's first delta leaves alone, and a
// client that rejoins after that first delta ends with the reply once.
func TestARejoiningClientGetsEveryHeldDeltaOnce(t *testing.T) {
	release := make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	t.Cleanup(resume)
	h, _, _ := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		for _, piece := range []string{"Hel", "lo"} {
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\""+piece+"\"}}]}\n\n")
			w.(http.Flusher).Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\", world\"}}]}\n\ndata: [DONE]\n\n")
	})
	alice := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](localInput("", api.Object{"messages": []any{}})))
	if err != nil {
		t.Fatal(err)
	}
	// The client applies the run's frames as they come, noting the cursor
	// after which it showed each text, until it shows all the model sent
	// before it paused.
	shown, cursors := "", map[string]int{}
	for from := 0; shown != "Hello"; {
		_, frames, first, wake, _, done := run.Log.Frames.Read(from)
		for i, frame := range frames {
			var e event
			if err := json.Unmarshal(frame, &e); err != nil {
				done()
				t.Fatal(err)
			}
			if e.Type == "TEXT_MESSAGE_CHUNK" {
				shown += api.Str(e.Delta)
				cursors[shown] = first + i
			}
		}
		done()
		from = first + len(frames)
		if shown == "Hello" {
			break
		}
		select {
		case <-wake:
		case <-time.After(5 * time.Second):
			t.Fatalf("the client shows %q while the model waits", shown)
		}
	}
	after, ok := cursors["Hel"]
	if !ok {
		t.Fatalf("the reply's first delta was held back: the client showed %v", cursors)
	}
	// The app goes to the background, and the reply ends while it is away.
	run.Log.Frames.Detach()
	resume()
	select {
	case <-run.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the reply did not finish")
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/threads/follow", bytes.NewReader(api.Raw(api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID})))
	signIn(req, "alice")
	req.Header.Set("Last-Event-ID", strconv.Itoa(after))
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, req)
	events := eventsIn(t, w)
	rejoined := "Hel"
	for _, e := range events {
		if e.Type == "TEXT_MESSAGE_CHUNK" {
			rejoined += api.Str(e.Delta)
		}
	}
	last := events[len(events)-1]
	messages := api.Arr(api.Obj(api.Obj(api.Parsed(last.Metadata))["thread"])["messages"])
	if rejoined != "Hello, world" || last.Type != "RUN_FINISHED" || len(messages) != 2 || api.Obj(messages[1])["content"] != "Hello, world" {
		t.Fatalf("the rejoined client shows %q, and the run ended %s with %v", rejoined, last.Type, messages)
	}
}

// A retried request is told apart through the chat itself: while its run is
// live it follows that run, and afterwards it is refused as already applied,
// by any instance, without adding its message twice.
func TestARetriedRequestFollowsItsRunOrIsAlreadyApplied(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice", InferenceKey: auth.Secret(chatTokenOf("alice"))}
	in := sendInput(key)
	credential, err := h.auth.Inference(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	run, err := h.engine.AcceptTurn(context.Background(), p, credential, key, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	retry := func(h *harness) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/threads/turn", bytes.NewReader(api.Raw(in)))
		signIn(req, "alice")
		return req
	}
	w := replayOf(h, retry(h))
	events := eventsIn(t, w)
	if _, frames, _, _, _, _ := run.Log.Frames.Read(0); events[0].Type != "RUN_STARTED" || events[0].RunID != run.Log.ID || len(events) != len(frames) {
		t.Fatalf("a retry during the run was not its replay: %s", w.Body.String())
	}
	release()
	<-run.Finished
	fresh, _, _ := testChatHarness(t, nil)
	fresh.store.Rows = rows
	for _, instance := range []*harness{h, fresh} {
		w := httptest.NewRecorder()
		instance.routes().ServeHTTP(w, retry(instance))
		if w.Code != 409 || !strings.Contains(w.Body.String(), "ALREADY_APPLIED") {
			t.Fatalf("a retry after the run: HTTP %d %s", w.Code, w.Body.String())
		}
	}
	row, _ := rows.Load(context.Background(), p, key, "chat", run.Thread.ID)
	chat := mustRead(domain.ReadThreadRow(row))
	if len(chat.Messages) != 2 || chat.Messages[0].ID != in["clientRequestId"] || chat.LastRequestID != in["clientRequestId"] {
		t.Fatalf("the chat holds %s", row.Data)
	}
	// A device chat names its last request in the copy its client sends.
	local := localInput("", priorThread())
	api.Obj(local["thread"])["lastRequestId"] = local["clientRequestId"]
	if w := postRoute(h, "/v1/threads/turn", local, "alice"); w.Code != 409 || !strings.Contains(w.Body.String(), "ALREADY_APPLIED") {
		t.Fatalf("a retried device chat turn: HTTP %d %s", w.Code, w.Body.String())
	}
}

// A new chat's first turn creates its row under the id its client chose; an
// id it did not make that way names a chat that must exist.
func TestAFirstTurnCreatesItsChatUnderTheClientsID(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	in := sendInput(key)
	events := finishedRun(t, h, "/v1/threads/turn", in)
	if events[0].ThreadID != in["threadId"] {
		t.Fatalf("the chat was stored as %s, not %s", events[0].ThreadID, in["threadId"])
	}
	if _, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", api.Str(in["threadId"])); err != nil {
		t.Fatal(err)
	}
	in = sendInput(key)
	in["threadId"] = "not-a-new-chat-id"
	if w := postRoute(h, "/v1/threads/turn", in, "alice"); w.Code != 404 {
		t.Fatalf("a turn on a missing chat with a foreign id: HTTP %d %s", w.Code, w.Body.String())
	}
	delete(in, "threadId")
	if w := postRoute(h, "/v1/threads/turn", in, "alice"); w.Code != 400 {
		t.Fatalf("a turn without a chat id: HTTP %d %s", w.Code, w.Body.String())
	}
}

// A run submits its conversation for screening after its terminal frame,
// so a sidecar that is slow to answer holds up neither the run nor its chat.
func TestASlowSafeguardsSidecarHoldsUpNothing(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	hold := make(chan struct{})
	var once sync.Once
	answer := func() { once.Do(func() { close(hold) }) }
	drained := heldScreening(t, h, hold)
	t.Cleanup(answer)
	first := sendInput(key)
	for _, in := range []api.Object{first, continueInput(key, api.Str(first["threadId"]))} {
		within(t, "a turn", func() error {
			if w := postRoute(h, "/v1/threads/turn", in, "alice"); !strings.Contains(w.Body.String(), `"type":"RUN_FINISHED"`) {
				return fmt.Errorf("HTTP %d %s", w.Code, w.Body.String())
			}
			return nil
		})
	}
	answer()
	if got := drained(); len(got) != 2 {
		t.Fatalf("the sidecar received %d submissions", len(got))
	}
}

// Every route about a live run finds it under its caller, so another
// account's request names nothing, and the same request nonce from another
// account is that account's own new turn.
func TestAnotherCallerReachesNothingOfALiveRun(t *testing.T) {
	// Only the first account's reply is held; the other account's is answered.
	held, release := heldModel()
	h, _, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		for _, m := range lastRequest(r) {
			if api.Str(api.Obj(m)["content"]) == "mine" {
				io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n")
				return
			}
		}
		held(w, r)
	})
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	in := sendInput(key)
	run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { release(); <-run.Finished })
	awaitFrame(t, run.Log, "RUN_STARTED")
	queued := sendInput(key)
	queued["threadId"] = run.Thread.ID
	next, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](queued))
	if err != nil || !next.Queued {
		t.Fatalf("turn not queued: %v", err)
	}
	for path, body := range map[string]api.Object{
		"/v1/threads/cancel":       {"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID},
		"/v1/threads/notify":       notifyInput(key, run, firstTag),
		"/v1/threads/queue/send":   {"key": keyBase64(key), "threadId": run.Thread.ID, "queueId": next.Log.ID},
		"/v1/threads/queue/remove": {"key": keyBase64(key), "threadId": run.Thread.ID, "queueId": next.Log.ID},
		"/v1/threads/transcript":   {"key": keyBase64(key), "threadId": run.Thread.ID},
	} {
		if w := postRoute(h, path, body, "bob"); w.Code != 404 {
			t.Fatalf("%s for another account's chat answered HTTP %d %s", path, w.Code, w.Body.String())
		}
	}
	events := eventsIn(t, postRoute(h, "/v1/threads/turn", api.Object{"key": keyBase64(key), "threadId": domain.RowID(), "clientRequestId": in["clientRequestId"], "content": "mine", "kind": "send", "options": api.Object{"model": "kimi-k3", "webSearch": false}}, "bob"))
	if events[0].Type != "RUN_STARTED" || events[0].RunID == run.Log.ID || events[0].ThreadID == run.Thread.ID || events[len(events)-1].Type != "RUN_FINISHED" {
		t.Fatalf("another account's turn with the same nonce was not its own: %v", events)
	}
	var stillQueued, stillActive bool
	h.engine.Live.Locked(func() { stillQueued, stillActive = slices.Contains(run.Thread.Queue, next), run.Thread.Active == run })
	if !stillQueued || !stillActive {
		t.Fatal("another account's requests changed the run")
	}
}

// A reply whose client leaves before it finishes still finishes and is
// saved, so the chat shows it whole when the client opens it again.
func TestAReplyIsSavedAfterItsClientLeaves(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	request, leave := context.WithCancel(context.Background())
	run, err := h.engine.AcceptTurn(request, p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	// The connection drops: the turn's request ends and stops draining.
	leave()
	run.Log.Frames.Detach()
	release()
	select {
	case <-run.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the reply did not finish once its client left")
	}
	row, err := rows.Load(context.Background(), p, key, "chat", run.Thread.ID)
	if err != nil {
		t.Fatal(err)
	}
	thread := mustRead(domain.ReadThreadRow(row))
	if len(thread.Messages) != 2 || thread.Messages[1].Content != "partial done" || domain.ValueOr(thread.Messages[1].IsInterrupted, false) || thread.ActiveRun != nil {
		t.Fatalf("the chat was saved with messages %+v, run %+v", thread.Messages, thread.ActiveRun)
	}
}

// A client that leaves while its turn starts, as when its connection drops
// or it opens another chat, still has the turn run and its reply saved,
// rather than its message stored without the reply it started.
func TestATurnStartsWhenItsClientLeavesAsItStarts(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	request, leave := context.WithCancel(context.Background())
	// The connection drops as the turn's chat is being saved.
	rows.refuse = func(*domain.StoredRow) error {
		leave()
		return nil
	}
	run, err := h.engine.AcceptTurn(request, p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatalf("the turn did not start once its client left: %v", err)
	}
	select {
	case <-run.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the reply did not finish once its client left")
	}
	row, err := rows.Load(context.Background(), p, key, "chat", run.Thread.ID)
	if err != nil {
		t.Fatal(err)
	}
	thread := mustRead(domain.ReadThreadRow(row))
	if len(thread.Messages) != 2 || thread.Messages[1].Content != "hello" || thread.ActiveRun != nil {
		t.Fatalf("the chat was saved with messages %+v, run %+v", thread.Messages, thread.ActiveRun)
	}
}

// A device chat's run that ends while its client is away is kept for that
// client, which collects the chat the run returns by following the run
// again. Once it has, the run is gone; no other account can follow it.
func TestADeviceChatsEndedRunIsKeptUntilItsClientCollectsIt(t *testing.T) {
	model, release := heldModel()
	h, _, _ := testChatHarness(t, model)
	alice := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](localInput("", api.Object{"messages": []any{}})))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	// The app goes to the background and its stream drops.
	run.Log.Frames.Detach()
	release()
	select {
	case <-run.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the reply did not finish once its client left")
	}
	follow := api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}
	if w := postRoute(h, "/v1/threads/follow", follow, "bob"); w.Code != 404 {
		t.Fatalf("another account followed the run: HTTP %d %s", w.Code, w.Body.String())
	}
	events := eventsIn(t, postRoute(h, "/v1/threads/follow", follow, "alice"))
	last := events[len(events)-1]
	messages := api.Arr(api.Obj(api.Obj(api.Parsed(last.Metadata))["thread"])["messages"])
	if events[0].Type != "RUN_STARTED" || last.Type != "RUN_FINISHED" || len(messages) != 2 || api.Obj(messages[1])["content"] != "partial done" {
		t.Fatalf("following the ended run sent %d events, ending %s with messages %v", len(events), last.Type, messages)
	}
	if w := postRoute(h, "/v1/threads/follow", follow, "alice"); w.Code != 404 || !strings.Contains(w.Body.String(), "RUN_NOT_FOUND") {
		t.Fatalf("the collected run was followed again: HTTP %d %s", w.Code, w.Body.String())
	}
}

// A device chat deleted as its reply runs is not kept for its client.
func TestADeviceChatDeletedAsItsReplyRunsIsNotKept(t *testing.T) {
	model, _ := heldModel()
	h, _, _ := testChatHarness(t, model)
	alice := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](localInput("", api.Object{"messages": []any{}})))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	run.Log.Frames.Detach()
	h.engine.StopThread(alice, run.Thread.ID)
	select {
	case <-run.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the deleted chat's reply did not end")
	}
	if w := postRoute(h, "/v1/threads/follow", api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}, "alice"); w.Code != 404 {
		t.Fatalf("the deleted chat's run was kept: HTTP %d %s", w.Code, w.Body.String())
	}
}

// A device chat's reply stays kept once the stream that started it has been
// sent to its end, which does not tell the harness that its client kept the
// reply: an app that could not store it follows the run again. A turn that
// waited behind a reply is kept as well, and leaves that reply kept, for a
// client that knows only the run it saw start.
func TestADeviceChatsReplyIsKeptAfterItsStreamEnds(t *testing.T) {
	model, release := heldModel()
	h, _, _ := testChatHarness(t, model)
	t.Cleanup(release)
	alice := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	first := localInput("", priorThread())
	run, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](first))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	queued, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](localInput(api.Str(first["threadId"]), nil)))
	if err != nil || !queued.Queued {
		t.Fatalf("turn not queued: %v", err)
	}
	run.Log.Frames.Detach()
	queued.Log.Frames.Detach()
	release()
	<-run.Finished
	<-queued.Finished
	returned := func(in api.Object, runID string) int {
		t.Helper()
		events := eventsIn(t, postRoute(h, "/v1/threads/follow", api.Object{"threadId": in["threadId"], "runId": runID}, "alice"))
		var metadata domain.RunMetadata
		if json.Unmarshal(events[len(events)-1].Metadata, &metadata) != nil || metadata.Thread == nil {
			t.Fatalf("following %s again ended with %s", runID, events[len(events)-1].Type)
		}
		return len(metadata.Thread.Messages)
	}
	if earlier, later := returned(first, run.Log.ID), returned(first, queued.Log.ID); earlier != 4 || later != 6 {
		t.Fatalf("the reply a turn waited behind returned %d messages, and that turn's %d", earlier, later)
	}
	alone := localInput("", priorThread())
	started := eventOfType(eventsIn(t, postRoute(h, "/v1/threads/turn", alone, "alice")), "RUN_STARTED")
	if again := returned(alone, started.RunID); again != 4 {
		t.Fatalf("the reply whose stream ended returned %d messages when followed again", again)
	}
}

// endedUnread runs a turn of a new device chat of alice's whose client left
// before its end, so its reply is kept for her, and names the run.
func endedUnread(t *testing.T, h *harness) api.Object {
	t.Helper()
	in := localInput("", api.Object{"messages": []any{}})
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatal(err)
	}
	run.Log.Frames.Detach()
	<-run.Finished
	return api.Object{"threadId": in["threadId"], "runId": run.Log.ID}
}

// A device chat its client deletes after its reply ended is dropped from
// what the harness keeps, as every device chat is when the client deletes
// them all. Neither touches storage, and another account's delete drops
// nothing.
func TestDeletingADeviceChatDropsTheReplyKeptOfIt(t *testing.T) {
	h, rows, _ := testChatHarness(t, nil)
	ended := func() api.Object { return endedUnread(t, h) }
	followed := func(run api.Object) int {
		t.Helper()
		return postRoute(h, "/v1/threads/follow", run, "alice").Code
	}
	first, second, third := ended(), ended(), ended()
	for _, deletion := range []struct {
		account string
		run     api.Object
	}{{"bob", first}, {"alice", second}} {
		if w := postRoute(h, "/v1/threads/delete", api.Object{"id": deletion.run["threadId"], "local": true}, deletion.account); w.Code != 200 {
			t.Fatalf("%s's delete answered HTTP %d %s", deletion.account, w.Code, w.Body.String())
		}
	}
	if code := followed(second); code != 404 {
		t.Fatalf("the deleted chat's reply was still kept: HTTP %d", code)
	}
	// Device chats are in no project.
	if w := postRoute(h, "/v1/threads/delete-all", api.Object{"local": true, "projectId": "p"}, "alice"); w.Code != 400 {
		t.Fatalf("deleting a project's device chats answered HTTP %d %s", w.Code, w.Body.String())
	}
	w := postRoute(h, "/v1/threads/delete-all", api.Object{"local": true}, "alice")
	var deleted struct{ Deleted int }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &deleted) != nil || deleted.Deleted != 2 {
		t.Fatalf("deleting every device chat answered HTTP %d %s, not the two still kept", w.Code, w.Body.String())
	}
	if first, third := followed(first), followed(third); first != 404 || third != 404 {
		t.Fatalf("after every device chat was deleted, their replies answered HTTP %d and %d", first, third)
	}
	if rows.calls != 0 {
		t.Fatalf("deleting device chats used storage %d times", rows.calls)
	}
}

// A client that keeps its favorite device chats names them, and their
// replies stay kept while the rest are dropped. Only device chats are kept
// by name, and only stored chats by the account's favorites.
func TestDeletingDeviceChatsKeepsTheRepliesOfThoseKept(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	kept, dropped := endedUnread(t, h), endedUnread(t, h)
	for _, refused := range []api.Object{
		{"local": true, "keepPinned": true},
		{"key": keyBase64(key), "keep": []any{kept["threadId"]}},
	} {
		if w := postRoute(h, "/v1/threads/delete-all", refused, "alice"); w.Code != 400 {
			t.Fatalf("delete-all %v answered HTTP %d %s", refused, w.Code, w.Body.String())
		}
	}
	w := postRoute(h, "/v1/threads/delete-all", api.Object{"local": true, "keep": []any{kept["threadId"]}}, "alice")
	var deleted struct{ Deleted int }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &deleted) != nil || deleted.Deleted != 1 {
		t.Fatalf("deleting all but one device chat answered HTTP %d %s", w.Code, w.Body.String())
	}
	if code := postRoute(h, "/v1/threads/follow", kept, "alice").Code; code != 200 {
		t.Fatalf("the kept chat's reply answered HTTP %d", code)
	}
	if code := postRoute(h, "/v1/threads/follow", dropped, "alice").Code; code != 404 {
		t.Fatalf("the deleted chat's reply answered HTTP %d", code)
	}
}

// A device chat kept by name goes on replying while the replies of the rest
// stop.
func TestDeletingDeviceChatsLeavesTheRunningRepliesOfThoseKept(t *testing.T) {
	model, release := heldModel()
	defer release()
	h, _, _ := testChatHarness(t, model)
	alice := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	start := func() *engine.Run {
		t.Helper()
		run, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), auth.ContentKey{}, requestOf[engine.TurnRequest](localInput("", api.Object{"messages": []any{}})))
		if err != nil {
			t.Fatal(err)
		}
		awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
		run.Log.Frames.Detach()
		return run
	}
	kept, dropped := start(), start()
	if w := postRoute(h, "/v1/threads/delete-all", api.Object{"local": true, "keep": []any{kept.Thread.ID}}, "alice"); w.Code != 200 {
		t.Fatalf("deleting all but one device chat answered HTTP %d %s", w.Code, w.Body.String())
	}
	select {
	case <-dropped.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the deleted chat's reply did not end")
	}
	release()
	select {
	case <-kept.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the kept chat's reply did not end")
	}
	events := eventsIn(t, postRoute(h, "/v1/threads/follow", api.Object{"threadId": kept.Thread.ID, "runId": kept.Log.ID}, "alice"))
	last := events[len(events)-1]
	messages := api.Arr(api.Obj(api.Obj(api.Parsed(last.Metadata))["thread"])["messages"])
	if last.Type != "RUN_FINISHED" || len(messages) != 2 || api.Obj(messages[1])["content"] != "partial done" {
		t.Fatalf("the kept chat's reply ended %s with messages %v", last.Type, messages)
	}
}

// A device chat's delete carries no content key, so naming a stored chat
// stops none of its reply.
func TestADeviceChatsDeleteLeavesAStoredChatsReply(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	alice := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	if w := postRoute(h, "/v1/threads/delete", api.Object{"id": run.Thread.ID, "local": true}, "alice"); w.Code != 200 {
		t.Fatalf("the delete answered HTTP %d %s", w.Code, w.Body.String())
	}
	release()
	select {
	case <-run.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the stored chat's reply did not finish")
	}
	row, err := rows.Load(context.Background(), alice, key, "chat", run.Thread.ID)
	if err != nil {
		t.Fatal(err)
	}
	if messages := mustRead(domain.ReadThreadRow(row)).Messages; len(messages) != 2 || messages[1].Content != "partial done" || domain.ValueOr(messages[1].IsInterrupted, false) {
		t.Fatalf("the stored chat was saved with %+v", messages)
	}
}

// While the enclave is low on memory a new turn is refused, to be sent
// again, before it reaches the model; a request for a turn already running
// still follows its run, and turns go through again once memory is free.
func TestATurnIsRefusedWhileTheEnclaveIsLowOnMemory(t *testing.T) {
	model, release := heldModel()
	var calls atomic.Int32
	h, _, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		// Only the first turn is held; one that got through answers at once.
		if calls.Add(1) == 1 {
			model(w, r)
			return
		}
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"an answer\"}}]}\n\ndata: [DONE]\n\n")
	})
	const total = 64 << 30
	var available atomic.Uint64
	available.Store(total / 2)
	h.engine.Memory = func() (uint64, uint64, error) { return available.Load(), total, nil }
	alice := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	first := sendInput(key)
	run, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), key, requestOf[engine.TurnRequest](first))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")

	available.Store(total / 16)
	w := postRoute(h, "/v1/threads/turn", sendInput(key), "alice")
	var refused struct {
		Error struct {
			Code, Action string
			RetryAfter   int
		}
	}
	// The wait is in seconds, as every error's retryAfter is.
	if w.Code != 503 || json.Unmarshal(w.Body.Bytes(), &refused) != nil || refused.Error.Code != "SERVICE_BUSY" || refused.Error.Action != "retry" || refused.Error.RetryAfter != 15 {
		t.Fatalf("a turn while memory was low answered HTTP %d %s", w.Code, w.Body.String())
	}
	if again, err := h.engine.AcceptTurn(context.Background(), alice, chatCredential("alice"), key, requestOf[engine.TurnRequest](first)); err != nil || again != run {
		t.Fatalf("the running turn sent again was not followed: %v", err)
	}
	if again := calls.Load(); again != 1 {
		t.Fatalf("the model was called %d times", again)
	}

	release()
	<-run.Finished
	available.Store(total / 4)
	if events := eventsIn(t, postRoute(h, "/v1/threads/turn", sendInput(key), "alice")); events[len(events)-1].Type != "RUN_FINISHED" {
		t.Fatalf("a turn once memory was free ended with %+v", events[len(events)-1])
	}
}

// A finished run's log is wiped once nothing drains it, whether its last
// reader leaves after the run ends or before. A follower attached as the run
// ends is still sent every frame, and the frames are zeroed, not only
// dropped.
func TestAFinishedRunsLogIsWipedOnceNothingDrainsIt(t *testing.T) {
	for _, tc := range []struct {
		name         string
		leavesBefore bool
	}{{"last reader leaves after the run ends", false}, {"last reader left before the run ends", true}} {
		t.Run(tc.name, func(t *testing.T) {
			model, release := heldModel()
			h, _, key := testChatHarness(t, model)
			p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
			run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
			if err != nil {
				t.Fatal(err)
			}
			readers := run.Log.Frames.Readers
			awaitFrame(t, run.Log, "RUN_STARTED")
			_, first, _, _, _, _ := run.Log.Frames.Read(0)
			kept := first[0]
			if tc.leavesBefore {
				run.Log.Frames.Detach()
				release()
				<-run.Finished
			} else {
				followed := make(chan *httptest.ResponseRecorder, 1)
				go func() {
					followed <- postRoute(h, "/v1/threads/follow", api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID}, "alice")
				}()
				for deadline := time.Now().Add(5 * time.Second); readers() < 2; {
					if time.Now().After(deadline) {
						t.Fatal("the follower never attached")
					}
					time.Sleep(time.Millisecond)
				}
				release()
				<-run.Finished
				events := eventsIn(t, <-followed)
				_, frames, _, _, closed, _ := run.Log.Frames.Read(0)
				if closed != engine.ErrDone || len(frames) == 0 || len(events) != len(frames) || events[len(events)-1].Type != "RUN_FINISHED" {
					t.Fatalf("the follower got %d of %d frames, ending in %v", len(events), len(frames), closed)
				}
				run.Log.Frames.Detach()
			}
			if _, frames, _, _, _, _ := run.Log.Frames.Read(0); frames != nil || readers() != 0 || bytes.ContainsFunc(kept, func(b rune) bool { return b != 0 }) {
				t.Fatalf("the log kept %d frames for %d readers; first frame %q", len(frames), readers(), kept)
			}
		})
	}
}
