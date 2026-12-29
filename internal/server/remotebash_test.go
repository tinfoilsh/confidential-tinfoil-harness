package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/pages"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// remoteBashCall is a model chunk calling remote_bash.
func remoteBashCall(index int, id, script, summary string) string {
	return toolCallChunk(index, id, "remote_bash", string(api.Raw(api.Object{"script": script, "summary": summary})))
}

// commandResult is what a Bunker tool call answered, as JSON text the model
// read or a client was sent.
type commandResult struct {
	ExitCode     *int     `json:"exitCode"`
	Stdout       string   `json:"stdout"`
	Stderr       string   `json:"stderr"`
	Truncated    bool     `json:"truncated"`
	Error        string   `json:"error"`
	Code         string   `json:"code"`
	NotCopied    []string `json:"notCopied"`
	Size         *int64   `json:"size"`
	AttachmentID string   `json:"attachmentId"`
	FileName     string   `json:"fileName"`
}

func readCommandResult(t *testing.T, text string) commandResult {
	t.Helper()
	var r commandResult
	if err := json.Unmarshal([]byte(text), &r); err != nil {
		t.Fatalf("a Bunker tool result is not JSON: %v: %q", err, text)
	}
	return r
}

// readBy is what the model read back of call id on the turn after it.
func readBy(t *testing.T, model *modelTurns, id string) commandResult {
	t.Helper()
	for _, body := range model.sent() {
		if read := toolMessage(api.Arr(body["messages"]), id); read != "" {
			return readCommandResult(t, read)
		}
	}
	t.Fatalf("the model never read call %s back", id)
	return commandResult{}
}

// sentTo is what a client was sent as call id's result.
func sentTo(t *testing.T, events []event, id string) commandResult {
	t.Helper()
	for _, e := range events {
		if e.Type == "TOOL_CALL_RESULT" && e.ToolCallID == id {
			return readCommandResult(t, string(e.Content))
		}
	}
	t.Fatalf("the client was sent no result of call %s", id)
	return commandResult{}
}

// opsOf are the stub's calls by method, in order.
func opsOf(stub *bunkerstub.Stub) []string {
	var ops []string
	for _, c := range stub.Calls() {
		ops = append(ops, c.Op)
	}
	return ops
}

// settled waits for every session the stub opened to close.
func settled(t *testing.T, stub *bunkerstub.Stub) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(stub.CallsOf("Close")) < len(stub.CallsOf("Connect")) {
		if time.Now().After(deadline) {
			t.Fatalf("a session never closed: %v", opsOf(stub))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A reply that reaches the Bunker runs its commands in the chat's
// directory, and the model reads what each printed and its exit code, a
// failing one's too; the client is sent the call, its summary and its
// outcome, and the chat keeps what the model read, which later turns read
// again. The run's commands share one session, which closes as the run
// ends.
func TestTheModelRunsCommandsInTheChatsBunkerAndReadsWhatTheyPrinted(t *testing.T) {
	model := scripted(
		remoteBashCall(0, "count", "wc -l < sales.csv", "Counting the rows in sales.csv"),
		remoteBashCall(0, "check", "grep -c refund sales.csv", "Looking for refunds"),
		contentChunk("There are 12 rows and no refunds."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	stub := useBunker(h)
	var commands []bunkerstub.Command
	var mu sync.Mutex
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		mu.Lock()
		commands = append(commands, c)
		mu.Unlock()
		if strings.HasPrefix(c.Script, "grep") {
			return bunker.Result{ExitCode: 1, Stdout: []byte("0\n"), Stderr: []byte{}}, nil
		}
		return bunker.Result{ExitCode: 0, Stdout: []byte("12\n"), Stderr: []byte("note: <header> & 1 blank line\n")}, nil
	}
	in := bunkerTurn(key)
	id := api.Str(in["threadId"])
	events := finishedRun(t, h, "/v1/threads/turn", in)

	if tools := offered(model.sent()[0]); !slices.Contains(tools, "remote_bash") {
		t.Fatalf("a turn with bunker: true was offered %v", tools)
	}
	want := []bunkerstub.Command{{Account: "alice", ChatID: id, Script: "wc -l < sales.csv"}, {Account: "alice", ChatID: id, Script: "grep -c refund sales.csv"}}
	if !slices.Equal(commands, want) {
		t.Fatalf("the Bunker ran %+v", commands)
	}
	count := readBy(t, model, "count")
	if count.ExitCode == nil || *count.ExitCode != 0 || count.Stdout != "12\n" || count.Stderr != "note: <header> & 1 blank line\n" || count.Truncated {
		t.Fatalf("the model read %+v", count)
	}
	check := readBy(t, model, "check")
	if check.ExitCode == nil || *check.ExitCode != 1 || check.Stdout != "0\n" {
		t.Fatalf("the model read a failing command as %+v", check)
	}

	if got := streamedArgs(t, events, "count"); api.Str(api.Obj(api.Parsed([]byte(strings.Join(got, ""))))["summary"]) != "Counting the rows in sales.csv" {
		t.Fatalf("the client was sent the call's arguments as %q", got)
	}
	started := slices.IndexFunc(events, func(e event) bool { return e.Type == "TOOL_CALL_START" && e.ToolCallID == "count" })
	if started < 0 || events[started].ToolName != "remote_bash" {
		t.Fatal("the client was not sent the call as a remote_bash call")
	}
	if sent := sentTo(t, events, "check"); sent.ExitCode == nil || *sent.ExitCode != 1 {
		t.Fatalf("the client was sent a failing command's result as %+v", sent)
	}

	kept := storedChat(t, rows, key, id)
	blocks := map[string]domain.Block{}
	for _, b := range kept.Messages[len(kept.Messages)-1].Timeline {
		blocks[b.ToolCallID] = b
	}
	if stored := readCommandResult(t, string(blocks["count"].Result)); stored.Stdout != count.Stdout || stored.Stderr != count.Stderr || *stored.ExitCode != 0 || !strings.Contains(blocks["count"].Arguments, "wc -l") {
		t.Fatalf("the chat keeps %s for a call the model read as %+v", blocks["count"].Result, count)
	}

	settled(t, stub)
	if ops := opsOf(stub); !slices.Equal(ops, []string{"Exists", "Connect", "CreateChat", "RunCommand", "RunCommand", "Close"}) {
		t.Fatalf("the run reached its Bunker with %v", ops)
	}
}

// bunkerTools are the tools a turn that reaches a Bunker is offered.
var bunkerTools = []string{"remote_bash", "bunker_export"}

// The Bunker tools are offered exactly to a signed-in caller's turn of a
// stored chat, not an ask, that sends the Bunker keys, while the harness
// offers Bunkers, whatever the chat's earlier turns sent; any other turn
// is offered none, and no turn reaches a Bunker until a tool does.
func TestBunkerToolsAreOfferedOnlyToAStoredChatsTurnThatSendsTheKeys(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bunkers bool
		user    string
		// turn is the turn whose tools are checked, given the chat the
		// case made first, if any.
		turn func(key auth.ContentKey, chat string) api.Object
		// plainChat has that chat made by a turn without the keys.
		plainChat bool
		want      bool
	}{
		{"a stored chat's turn that requests a Bunker", true, "alice", func(key auth.ContentKey, chat string) api.Object {
			return bunkerTurnOf(key, chat)
		}, false, true},
		{"a turn that requests a Bunker on a chat made without one", true, "alice", func(key auth.ContentKey, chat string) api.Object {
			return bunkerTurnOf(key, chat)
		}, true, true},
		{"a new chat's first turn that requests a Bunker", true, "alice", func(key auth.ContentKey, _ string) api.Object { return bunkerTurn(key) }, false, true},
		{"a harness that offers no Bunkers", false, "alice", func(key auth.ContentKey, _ string) api.Object { return bunkerTurn(key) }, false, false},
		{"a device chat", true, "alice", func(key auth.ContentKey, _ string) api.Object {
			in := bunkerTurn(key)
			in["local"] = true
			delete(in, "key")
			return in
		}, false, false},
		{"a signed-out caller", true, "", func(key auth.ContentKey, _ string) api.Object {
			in := bunkerTurn(key)
			in["local"] = true
			delete(in, "key")
			return in
		}, false, false},
		{"an ask", true, "alice", func(key auth.ContentKey, chat string) api.Object {
			in := bunkerTurnOf(key, chat)
			in["kind"], in["quote"] = "ask", "ok"
			delete(in, "content")
			return in
		}, false, false},
		{"a turn without the keys", true, "alice", func(key auth.ContentKey, chat string) api.Object {
			in := bunkerTurnOf(key, chat)
			delete(in, "bunker")
			return in
		}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := scripted(contentChunk("ok"))
			h, _, key := testChatHarness(t, model.ServeHTTP)
			var stub *bunkerstub.Stub
			if tc.bunkers {
				stub = useBunker(h)
			}
			chat := ""
			if tc.bunkers && tc.user != "" {
				first := bunkerTurn(key)
				if tc.plainChat {
					first = sendInput(key)
				}
				finishedRun(t, h, "/v1/threads/turn", first)
				chat = api.Str(first["threadId"])
			}
			before := len(model.sent())
			events := eventsIn(t, postRoute(h, "/v1/threads/turn", tc.turn(key, chat), tc.user))
			if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
				t.Fatalf("the turn ended with %+v", last)
			}
			sent := model.sent()
			if len(sent) != before+1 {
				t.Fatalf("the turn asked the model %d times", len(sent)-before)
			}
			tools := offered(sent[before])
			messages := api.Arr(sent[before]["messages"])
			system := api.Str(api.Obj(messages[0])["content"])
			if strings.Contains(system, "bunker_export") != tc.want || strings.Contains(system, "intermediate output") != tc.want {
				t.Errorf("the file delivery and code instructions did not match tool availability: %s", system)
			}
			if slices.Contains(tools, "bunker_import") {
				t.Errorf("bunker_import is offered: %v", tools)
			}
			for _, name := range bunkerTools {
				if got := slices.Contains(tools, name); got != tc.want {
					t.Errorf("%s offered: %v, want %v (tools %v)", name, got, tc.want, tools)
				}
			}
			if stub != nil && len(stub.Calls()) != 0 {
				t.Errorf("a turn that used no Bunker tool reached a Bunker: %v", opsOf(stub))
			}
		})
	}
}

// A Bunker turn tells the model to prefer render_artifact_preview for live
// previews only when that widget is offered on the turn.
func TestBunkerArtifactInstructionFollowsArtifactWidget(t *testing.T) {
	for _, tc := range []struct {
		name    string
		widgets []any
		want    bool
	}{
		{"artifact widget offered", []any{domain.ArtifactWidget}, true},
		{"no artifact widget offered", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := scripted(contentChunk("ok"))
			h, _, key := testChatHarness(t, model.ServeHTTP)
			h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}
			useBunker(h)
			in := bunkerTurn(key)
			if tc.widgets != nil {
				in["widgets"] = tc.widgets
			}
			finishedRun(t, h, "/v1/threads/turn", in)
			sent := model.sent()
			if len(sent) != 1 {
				t.Fatalf("the turn asked the model %d times", len(sent))
			}
			system := api.Str(api.Obj(api.Arr(sent[0]["messages"])[0])["content"])
			if got := strings.Contains(system, "not rendered as live previews"); got != tc.want {
				t.Errorf("bunker artifact instruction present: %v, want %v", got, tc.want)
			}
			for _, sizing := range []string{"3:2", "viewBox", "width: 100%"} {
				if got := strings.Contains(system, sizing); got != tc.want {
					t.Errorf("artifact sizing guidance for %q present: %v, want %v", sizing, got, tc.want)
				}
			}
		})
	}
}

// A command's output past what the model may read is cut from its middle,
// keeping where it starts and ends and saying so, and the model still reads
// JSON, as the client is sent and the chat keeps it.
func TestACommandsOutputIsClippedForTheModel(t *testing.T) {
	model := scripted(remoteBashCall(0, "dump", "cat big.log", "Reading the log"), contentChunk("done"))
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	h.models.Catalog.Get().Models[0]["budgetWindow"] = 1 << 16
	stub := useBunker(h)
	stdout := "START" + strings.Repeat("a\n", engine.MaxToolOutput) + "END"
	stub.Answer = func(context.Context, bunkerstub.Command) (bunker.Result, error) {
		return bunker.Result{ExitCode: 0, Stdout: []byte(stdout), Stderr: []byte("disk nearly full")}, nil
	}
	in := bunkerTurn(key)
	finishedRun(t, h, "/v1/threads/turn", in)
	var read string
	for _, body := range model.sent() {
		if m := toolMessage(api.Arr(body["messages"]), "dump"); m != "" {
			read = m
		}
	}
	if len(read) > engine.MaxToolOutput {
		t.Fatalf("the model read %d bytes of a command's output", len(read))
	}
	r := readCommandResult(t, read)
	if !r.Truncated || !strings.HasPrefix(r.Stdout, "START") || !strings.HasSuffix(r.Stdout, "END") || !strings.Contains(r.Stdout, "bytes cut]") || r.Stderr != "disk nearly full" {
		t.Fatalf("the model read a clipped output as truncated=%v, stdout %q…%q, stderr %q", r.Truncated, r.Stdout[:min(20, len(r.Stdout))], r.Stdout[max(0, len(r.Stdout)-20):], r.Stderr)
	}
	kept := storedChat(t, rows, key, api.Str(in["threadId"]))
	if stored := kept.Messages[len(kept.Messages)-1].Timeline[0].Result; len(stored) > engine.MaxToolOutput+100 {
		t.Fatalf("the chat keeps %d bytes of the clipped output", len(stored))
	}
}

// Stopping a reply abandons the command it is running: the command's
// context ends, the session closes, and the reply ends without waiting for
// it.
func TestStoppingAReplyAbandonsItsCommand(t *testing.T) {
	h, _, key := testChatHarness(t, toolTurns(remoteBashCall(0, "slow", "sleep 600", "Waiting"), nil))
	enableMetrics(h)
	stub := useBunker(h)
	running, ended := make(chan struct{}), make(chan error, 1)
	stub.Answer = func(ctx context.Context, _ bunkerstub.Command) (bunker.Result, error) {
		close(running)
		select {
		case <-ctx.Done():
			ended <- ctx.Err()
			return bunker.Result{}, ctx.Err()
		case <-time.After(10 * time.Second):
			ended <- nil
			return bunker.Result{}, nil
		}
	}
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	r, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](bunkerTurn(key)))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Log.Frames.Detach()
	<-running
	if w := postRoute(h, "/v1/threads/cancel", api.Object{"key": keyBase64(key), "threadId": r.Thread.ID, "runId": r.Log.ID}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("cancel: HTTP %d %s", w.Code, w.Body.String())
	}
	if err := <-ended; !errors.Is(err, context.Canceled) {
		t.Fatalf("the stopped reply's command was not abandoned: %v", err)
	}
	select {
	case <-r.Finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the stopped reply did not end")
	}
	settled(t, stub)
	if ops := opsOf(stub); ops[len(ops)-1] != "Close" {
		t.Fatalf("the stopped reply left its session open: %v", ops)
	}
	expectMetric(t, scrapeMetrics(t, h),
		`harness_bunker_task_steps_sum{mode="chat",outcome="canceled"} 1`,
		`harness_bunker_task_duration_seconds_count{mode="chat",outcome="canceled"} 1`)
}

// A Bunker that is starting, or cannot be reached, fails the call, not the
// reply: the model is told which, and that it may call again, and the
// client is sent a failed call naming why. A call after the Bunker is ready
// runs.
func TestACommandForABunkerThatIsNotReadyTellsTheModelWhy(t *testing.T) {
	for _, tc := range []struct {
		condition bunkerstub.Condition
		code      string
		says      string
	}{
		{bunkerstub.Starting, "BUNKER_STARTING", "starting"},
		{bunkerstub.Unavailable, "BUNKER_UNAVAILABLE", "could not be reached"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			var stub *bunkerstub.Stub
			model := scripted(remoteBashCall(0, "early", "ls", "Listing the files"), remoteBashCall(0, "again", "ls", "Listing the files"), contentChunk("done"))
			// The Bunker is ready by the model's second turn.
			ready := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if len(model.sent()) == 1 {
					stub.Set(bunkerstub.Ready)
				}
				model.ServeHTTP(w, r)
			})
			h, _, key := testChatHarness(t, ready)
			enableMetrics(h)
			stub = useBunker(h)
			stub.Answer = func(context.Context, bunkerstub.Command) (bunker.Result, error) {
				return bunker.Result{ExitCode: 0, Stdout: []byte("sales.csv\n"), Stderr: []byte{}}, nil
			}
			stub.Set(tc.condition)
			events := finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
			read := readBy(t, model, "early")
			if read.ExitCode != nil || !strings.Contains(read.Error, tc.says) || read.Code != tc.code {
				t.Fatalf("the model read %+v", read)
			}
			if sent := sentTo(t, events, "early"); sent.Code != tc.code || sent.Error == "" {
				t.Fatalf("the client was sent %+v", sent)
			}
			if again := readBy(t, model, "again"); again.ExitCode == nil || again.Stdout != "sales.csv\n" {
				t.Fatalf("a call once the Bunker was ready read %+v", again)
			}
			outcome := "failed"
			if tc.condition == bunkerstub.Starting {
				outcome = "starting"
			}
			expectMetric(t, scrapeMetrics(t, h),
				`harness_bunker_connect_duration_seconds_count{outcome="`+outcome+`"} 1`,
				`harness_bunker_connect_duration_seconds_count{outcome="recovered"} 1`,
				`harness_bunker_first_command_duration_seconds_count 1`)
		})
	}
}

// A call that leaves out its script or its summary does not run: the model
// is told what to send, the client is sent a failed call, and the reply
// goes on.
func TestARemoteBashCallWithoutItsArgumentsIsRefused(t *testing.T) {
	model := scripted(
		toolCallChunk(0, "noscript", "remote_bash", `{"summary":"Listing the files"}`)+
			toolCallChunk(1, "nosummary", "remote_bash", `{"script":"ls"}`)+
			toolCallChunk(2, "blank", "remote_bash", `{"script":"ls","summary":"  "}`),
		contentChunk("done"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	stub := useBunker(h)
	events := finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	for id, names := range map[string]string{"noscript": "script", "nosummary": "summary", "blank": "summary"} {
		if read := readBy(t, model, id); read.ExitCode != nil || !strings.Contains(read.Error, "needs a "+names) {
			t.Errorf("%s: the model read %+v", id, read)
		}
		if sent := sentTo(t, events, id); sent.Error == "" || sent.ExitCode != nil {
			t.Errorf("%s: the client was sent %+v", id, sent)
		}
	}
	if calls := stub.Calls(); len(calls) != 0 {
		t.Errorf("a call without its arguments reached the Bunker: %v", opsOf(stub))
	}
}

// A command that runs past its time is stopped, and the model is told so,
// without the reply failing.
func TestACommandThatRunsTooLongIsStopped(t *testing.T) {
	model := scripted(remoteBashCall(0, "hang", "sleep 600", "Waiting"), contentChunk("done"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	stub := useBunker(h)
	h.engine.RemoteBashTimeout = 50 * time.Millisecond
	stub.Answer = func(ctx context.Context, _ bunkerstub.Command) (bunker.Result, error) {
		<-ctx.Done()
		return bunker.Result{}, ctx.Err()
	}
	events := finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	if read := readBy(t, model, "hang"); read.ExitCode != nil || !strings.Contains(read.Error, "ran longer than 50ms") || read.Code != "" {
		t.Fatalf("the model read %+v", read)
	}
	if sent := sentTo(t, events, "hang"); sent.Error == "" {
		t.Fatalf("the client was sent %+v", sent)
	}
}

// The commands one model turn makes run one after another, in the order it
// made them, since a later one may read what an earlier one wrote.
func TestATurnsCommandsRunInTheOrderTheModelMadeThem(t *testing.T) {
	model := scripted(
		remoteBashCall(0, "write", "echo 1 > n.txt", "Saving a number")+remoteBashCall(1, "read", "cat n.txt", "Reading the number back")+remoteBashCall(2, "last", "rm n.txt", "Cleaning up"),
		contentChunk("done"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	stub := useBunker(h)
	enableMetrics(h)
	var mu sync.Mutex
	var order []string
	inFlight, overlapped := 0, false
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		mu.Lock()
		inFlight++
		overlapped = overlapped || inFlight > 1
		order = append(order, c.Script)
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		inFlight--
		mu.Unlock()
		return bunker.Result{Stdout: []byte{}, Stderr: []byte{}}, nil
	}
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	if overlapped || !slices.Equal(order, []string{"echo 1 > n.txt", "cat n.txt", "rm n.txt"}) {
		t.Fatalf("the turn's commands ran as %q, overlapping: %v", order, overlapped)
	}
	expectMetric(t, scrapeMetrics(t, h),
		`harness_bunker_first_command_duration_seconds_count 1`,
		`harness_bunker_task_duration_seconds_count{mode="chat",outcome="completed"} 1`,
		`harness_bunker_task_steps_count{mode="chat",outcome="completed"} 1`,
		`harness_bunker_task_steps_sum{mode="chat",outcome="completed"} 3`)
}

// A run renews its Bunker's lease while a call reaches the Bunker, as it
// falls due, so a long command keeps its Bunker; nothing renews it once the
// run ends, whether it finished or was stopped mid-command.
func TestARunRenewsItsBunkersLeaseOnlyWhileItCallsIt(t *testing.T) {
	t.Run("finished", func(t *testing.T) {
		model := scripted(remoteBashCall(0, "slow", "sleep 1", "Waiting"), contentChunk("done"))
		h, _, key := testChatHarness(t, model.ServeHTTP)
		stub := useBunker(h)
		h.engine.BunkerRenewal = 20 * time.Millisecond
		stub.Answer = func(context.Context, bunkerstub.Command) (bunker.Result, error) {
			time.Sleep(150 * time.Millisecond)
			return bunker.Result{Stdout: []byte{}, Stderr: []byte{}}, nil
		}
		finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
		settled(t, stub)
		renewed := len(stub.CallsOf("Renew"))
		if renewed < 2 {
			t.Fatalf("a long command renewed the lease %d times: %v", renewed, opsOf(stub))
		}
		time.Sleep(100 * time.Millisecond)
		if after := len(stub.CallsOf("Renew")); after != renewed {
			t.Fatalf("the lease was renewed %d times once the run finished", after-renewed)
		}
	})
	t.Run("stopped", func(t *testing.T) {
		model := scripted(remoteBashCall(0, "hang", "sleep 600", "Waiting"), contentChunk("done"))
		h, _, key := testChatHarness(t, model.ServeHTTP)
		stub := useBunker(h)
		h.engine.BunkerRenewal = 20 * time.Millisecond
		running := make(chan struct{})
		stub.Answer = func(ctx context.Context, c bunkerstub.Command) (bunker.Result, error) {
			close(running)
			<-ctx.Done()
			return bunker.Result{}, ctx.Err()
		}
		p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
		r, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](bunkerTurn(key)))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Log.Frames.Detach()
		<-running
		time.Sleep(100 * time.Millisecond)
		if w := postRoute(h, "/v1/threads/cancel", api.Object{"key": keyBase64(key), "threadId": r.Thread.ID, "runId": r.Log.ID}, "alice"); w.Code != http.StatusOK {
			t.Fatalf("cancel: HTTP %d %s", w.Code, w.Body.String())
		}
		select {
		case <-r.Finished:
		case <-time.After(5 * time.Second):
			t.Fatal("the stopped reply did not end")
		}
		settled(t, stub)
		renewed := len(stub.CallsOf("Renew"))
		if renewed == 0 {
			t.Fatal("a running command did not renew the lease")
		}
		time.Sleep(100 * time.Millisecond)
		if after := len(stub.CallsOf("Renew")); after != renewed {
			t.Fatalf("the lease was renewed %d times once the run was stopped", after-renewed)
		}
	})
}

// A command whose Bunker stopped under it is not run again: the model is
// told it may have partly run. The next call connects again.
func TestACommandCutOffByItsBunkerStoppingIsNotRunAgain(t *testing.T) {
	var stub *bunkerstub.Stub
	model := scripted(remoteBashCall(0, "cut", "make all", "Building"), remoteBashCall(0, "next", "ls", "Listing the files"), contentChunk("done"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	stub = useBunker(h)
	var mu sync.Mutex
	var ran []string
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		mu.Lock()
		ran = append(ran, c.Script)
		mu.Unlock()
		if c.Script == "make all" {
			stub.Lapse("alice")
		}
		return bunker.Result{Stdout: []byte{}, Stderr: []byte{}}, nil
	}
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	if cut := readBy(t, model, "cut"); cut.ExitCode != nil || !strings.Contains(cut.Error, "may have partly run") || cut.Code != "BUNKER_CALL_INTERRUPTED" {
		t.Fatalf("the model read the cut-off command as %+v", cut)
	}
	if next := readBy(t, model, "next"); next.ExitCode == nil {
		t.Fatalf("the call after it read %+v", next)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(ran, []string{"make all", "ls"}) {
		t.Fatalf("the Bunker ran %q", ran)
	}
}

// A call whose session died, as one whose Bunker stopped after its lease
// lapsed, connects again, which starts the Bunker, and runs, once.
func TestACallOnALapsedBunkerConnectsAgain(t *testing.T) {
	var stub *bunkerstub.Stub
	model := scripted(remoteBashCall(0, "one", "ls", "Listing the files"), remoteBashCall(0, "again", "ls", "Listing the files"), contentChunk("done"))
	lapse := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(model.sent()) == 1 {
			stub.Lapse("alice")
		}
		model.ServeHTTP(w, r)
	})
	h, _, key := testChatHarness(t, lapse)
	stub = useBunker(h)
	stub.Answer = func(context.Context, bunkerstub.Command) (bunker.Result, error) {
		return bunker.Result{Stdout: []byte("sales.csv\n"), Stderr: []byte{}}, nil
	}
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	if again := readBy(t, model, "again"); again.ExitCode == nil || again.Stdout != "sales.csv\n" {
		t.Fatalf("the call after the lapse read %+v", again)
	}
	settled(t, stub)
	if connects, commands := stub.CallsOf("Connect"), stub.CallsOf("RunCommand"); len(connects) != 2 || len(commands) != 3 || stub.Starts("alice") != 2 {
		t.Fatalf("the run reached its lapsed Bunker with %v, starting it %d times", opsOf(stub), stub.Starts("alice"))
	}
}

// Bunker keys that are not the ones the account's Bunker was created with,
// as a device holding an old copy sends, fail the call, not the reply: the
// model is told not to call the Bunker tools again and what to tell the
// user, and the client is sent BUNKER_KEY_MISMATCH, on which it fetches the
// account's keys.
func TestACallWithKeysTheBunkerWasNotCreatedWithTellsTheModelAndTheClient(t *testing.T) {
	model := scripted(remoteBashCall(0, "ls", "ls", "Listing the files"), contentChunk("done"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	stub := useBunker(h)
	in := bunkerTurn(key)
	created := testBunkerKeys(30)
	other := bunkerstub.New()
	seedBunker(t, h, key, other)
	caller := bunker.Caller{Account: store.CallerOf(&auth.Principal{ID: "alice"})}
	if _, _, err := stub.Ensure(t.Context(), caller, &created, bunker.SealedKeys{Sealed: other.Sealed("alice"), KeyID: "kid"}); err != nil {
		t.Fatal(err)
	}
	events := finishedRun(t, h, "/v1/threads/turn", in)
	read := readBy(t, model, "ls")
	if read.ExitCode != nil || read.Code != "BUNKER_KEY_MISMATCH" || !strings.Contains(read.Error, "Do not call remote_bash or bunker_export again") || !strings.Contains(read.Error, "could not be opened") {
		t.Fatalf("the model read %+v", read)
	}
	if sent := sentTo(t, events, "ls"); sent.Code != "BUNKER_KEY_MISMATCH" {
		t.Fatalf("the client was sent %+v", sent)
	}
	if len(stub.CallsOf("RunCommand")) != 0 {
		t.Fatal("a command ran on a Bunker the keys did not open")
	}
}

// A workspace seat's turn reaches the Bunker of that workspace's chat
// account, not its member's own.
func TestAWorkspaceTurnReachesTheWorkspacesBunker(t *testing.T) {
	model := scripted(remoteBashCall(0, "ls", "ls", "Listing the files"), contentChunk("done"))
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	rows.cp.Seat("alice", "org_b", true)
	stub := useBunker(h)
	in := bunkerTurn(key)
	events := eventsIn(t, workspaceRoute(h, "/v1/threads/turn", in, "alice", "org_b"))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("the turn ended with %+v", last)
	}
	workspace := auth.ChatWorkspaceAccountID("alice", "org_b")
	connects := stub.CallsOf("Connect")
	if len(connects) != 1 || connects[0].Account != workspace || len(stub.Chats(workspace)) != 1 || stub.Chats("alice") != nil {
		t.Fatalf("the workspace's turn reached %+v; the workspace's Bunker holds %v, alice's %v", connects, stub.Chats(workspace), stub.Chats("alice"))
	}
}

func TestBunkerReassessesScopeWithoutLosingWorkOrWithholdingTools(t *testing.T) {
	base := time.Now()
	var mu sync.Mutex
	now := base
	var batch strings.Builder
	for i := range 5 {
		batch.WriteString(remoteBashCall(i, fmt.Sprintf("call_%d", i), "first", "Checking inputs"))
	}
	model := scripted(batch.String(), remoteBashCall(0, "next", "next", "Checking the result"),
		remoteBashCall(0, "slow", "slow", "Validating output"), contentChunk("Complete"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	h.engine.Now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	stub := useBunker(h)
	stub.Answer = func(_ context.Context, command bunkerstub.Command) (bunker.Result, error) {
		if command.Script == "slow" {
			mu.Lock()
			now = base.Add(3 * time.Minute)
			mu.Unlock()
		}
		return bunker.Result{Stdout: []byte("result of " + command.Script)}, nil
	}
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	sent := model.sent()
	if len(sent) != 4 || len(stub.CallsOf("RunCommand")) != 7 {
		t.Fatalf("got %d model requests and %d commands", len(sent), len(stub.CallsOf("RunCommand")))
	}
	for i, want := range []string{"", "Bunker steps: 5.", "", "Bunker steps: 7. Time in this reply: 3m0s."} {
		prompt := string(api.Raw(sent[i]["messages"]))
		if !strings.Contains(prompt, "Scope the work") || !slices.Contains(offered(sent[i]), "remote_bash") {
			t.Fatalf("turn %d lost its task guidance or command tool", i+1)
		}
		if got := strings.Count(prompt, "Reassess the remaining work"); (want == "" && got != 0) || (want != "" && (got != 1 || !strings.Contains(prompt, want))) {
			t.Fatalf("turn %d: expected progress %q, got %d checks", i+1, want, got)
		}
		if i > 0 && !strings.Contains(prompt, "result of first") {
			t.Fatalf("turn %d lost earlier tool results", i+1)
		}
	}
}

func TestBunkerTurnUsesHigherLimitAndWrapUpNudge(t *testing.T) {
	// Script MaxBunkerTurns remote_bash calls, an export on the export-only turn,
	// and a final answer so we verify:
	// 1. Bunker turns run past standard MaxTurns (16) with tools still offered.
	// 2. BunkerWrapUpInstruction arrives with BunkerWrapUpTurns remaining while tools are still offered.
	// 3. On turn MaxBunkerTurns+1, only deliverable export tools are offered with BunkerExportOnlyInstruction.
	// 4. On turn MaxBunkerTurns+2, tools are withheld and FinalAnswerInstruction arrives.
	turns := make([]string, 0, engine.MaxBunkerTurns+2)
	for i := range engine.MaxBunkerTurns {
		turns = append(turns, remoteBashCall(0, fmt.Sprintf("step_%d", i+1), "echo ok", fmt.Sprintf("Running step %d", i+1)))
	}
	turns = append(turns, exportCall(0, "export_final", "result.txt"), contentChunk("All done"))
	model := scripted(turns...)
	h, _, key := testChatHarness(t, model.ServeHTTP)
	h.models.Catalog.Get().Models[0]["budgetWindow"] = 1 << 18
	stub := useBunker(h)
	seedBunker(t, h, key, stub)
	turn := bunkerTurn(key)
	stub.Put("alice", api.Str(turn["threadId"]), "result.txt", []byte("ready"), nil)

	finishedRun(t, h, "/v1/threads/turn", turn)

	sent := model.sent()
	if len(sent) != engine.MaxBunkerTurns+2 {
		t.Fatalf("expected %d model turns, got %d", engine.MaxBunkerTurns+2, len(sent))
	}
	// Past standard MaxTurns (turn MaxTurns+1, 0-based index MaxTurns), tools must still be offered with no FinalAnswerInstruction.
	afterStandard := sent[engine.MaxTurns]
	if !slices.Contains(offered(afterStandard), "remote_bash") || strings.Contains(string(api.Raw(afterStandard["messages"])), engine.FinalAnswerInstruction) {
		t.Fatalf("Bunker turn was capped at standard MaxTurns (%d); offered %v", engine.MaxTurns, offered(afterStandard))
	}
	// At wrap-up threshold (turn MaxBunkerTurns - BunkerWrapUpTurns + 1, 0-based index MaxBunkerTurns - BunkerWrapUpTurns),
	// BunkerWrapUpInstruction must appear while tools remain offered.
	wrapIdx := engine.MaxBunkerTurns - engine.BunkerWrapUpTurns
	if !slices.Contains(offered(sent[wrapIdx]), "remote_bash") || !strings.Contains(string(api.Raw(sent[wrapIdx]["messages"])), engine.BunkerWrapUpInstruction) {
		t.Fatalf("missing wrap-up nudge with tools at turn %d; offered %v", wrapIdx+1, offered(sent[wrapIdx]))
	}
	if strings.Contains(string(api.Raw(sent[wrapIdx-1]["messages"])), engine.BunkerWrapUpInstruction) {
		t.Fatalf("wrap-up nudge appeared too early at turn %d", wrapIdx)
	}
	// On turn MaxBunkerTurns+1 (index MaxBunkerTurns), only bunker_export is offered with BunkerExportOnlyInstruction.
	exportTurn := sent[engine.MaxBunkerTurns]
	if !slices.Equal(offered(exportTurn), []string{"bunker_export"}) || !strings.Contains(string(api.Raw(exportTurn["messages"])), engine.BunkerExportOnlyInstruction) {
		t.Fatalf("expected export-only turn at %d; offered %v", engine.MaxBunkerTurns+1, offered(exportTurn))
	}
	// On turn MaxBunkerTurns+2 (index MaxBunkerTurns+1), tools must be omitted and FinalAnswerInstruction injected.
	last := sent[engine.MaxBunkerTurns+1]
	if len(offered(last)) != 0 || !strings.Contains(string(api.Raw(last["messages"])), engine.FinalAnswerInstruction) {
		t.Fatalf("Bunker turn did not enforce MaxBunkerTurns (%d) final answer cap; offered %v", engine.MaxBunkerTurns, offered(last))
	}
}

func TestBunkerTimeWrapUpAndExportOnlyBeforeTimeout(t *testing.T) {
	base := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := base
	var modelCalls int
	turns := []string{
		remoteBashCall(0, "step_1", "echo 1", "First step"),
		remoteBashCall(0, "step_2", "echo 2", "Second step"),
		remoteBashCall(0, "disallowed", "echo 3", "Should be refused"),
		contentChunk("Wrapped up in time"),
	}
	var sent []api.Object
	h, _, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		idx := modelCalls
		modelCalls++
		sent = append(sent, body)
		switch idx {
		case 0:
			// After turn 1, advance to 83% of the 30-minute budget (5m left) -> soft time wrap-up.
			clock = base.Add(25 * time.Minute)
		case 1:
			// After turn 2, advance to 93% of the 30-minute budget (2m left) -> export-only turn.
			clock = base.Add(28 * time.Minute)
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, turns[idx]+"data: [DONE]\n\n")
	})
	h.engine.Now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return clock
	}
	stub := useBunker(h)

	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))

	if len(sent) != 4 {
		t.Fatalf("expected 4 model turns, got %d", len(sent))
	}
	// Turn 2: soft time wrap-up reminder arrives with full tools still offered.
	turn2Msgs := string(api.Raw(sent[1]["messages"]))
	if !slices.Contains(offered(sent[1]), "remote_bash") || !strings.Contains(turn2Msgs, engine.BunkerTimeWrapUpInstruction) || !strings.Contains(turn2Msgs, "5 minutes") {
		t.Fatalf("expected time wrap-up nudge with full tools on turn 2; offered %v", offered(sent[1]))
	}
	// Turn 3: export-only turn strips remote_bash and injects BunkerExportOnlyInstruction.
	if !slices.Equal(offered(sent[2]), []string{"bunker_export"}) || !strings.Contains(string(api.Raw(sent[2]["messages"])), engine.BunkerExportOnlyInstruction) {
		t.Fatalf("expected export-only tools on turn 3; offered %v", offered(sent[2]))
	}
	// The hallucinated remote_bash call on turn 3 must not execute on the stub.
	if got := len(stub.CallsOf("RunCommand")); got != 2 {
		t.Fatalf("expected only 2 executed remote_bash commands (turn 3 refused), got %d", got)
	}
	// Turn 4: tools withheld and FinalAnswerInstruction injected.
	if len(offered(sent[3])) != 0 || !strings.Contains(string(api.Raw(sent[3]["messages"])), engine.FinalAnswerInstruction) {
		t.Fatalf("expected final answer turn after export-only turn; offered %v", offered(sent[3]))
	}
}

func TestBunkerStepLimitReportsStructuredStopAndKeepsReplyInterrupted(t *testing.T) {
	turns := make([]string, 0, engine.MaxBunkerTurns+2)
	for i := range engine.MaxBunkerTurns + 2 {
		turns = append(turns, remoteBashCall(0, fmt.Sprintf("step_%d", i+1), "echo loop", fmt.Sprintf("Loop %d", i+1)))
	}
	model := scripted(turns...)
	h, _, key := testChatHarness(t, model.ServeHTTP)
	h.models.Catalog.Get().Models[0]["budgetWindow"] = 1 << 18
	useBunker(h)

	last := lastRunError(t, postRoute(h, "/v1/threads/turn", bunkerTurn(key), "alice"))
	if last.Code != "MAX_TURNS" || last.Kind != api.BunkerTimeoutKind || last.Action != api.ActionStop {
		t.Fatalf("expected bunker MAX_TURNS with stop action, got %+v", last)
	}
	if last.Display == nil || last.Display.Title != "This job reached the step limit" || !strings.Contains(last.Display.Suggestion, "ask Chat to continue") {
		t.Fatalf("unexpected bunker step limit display: %+v", last.Display)
	}
	if last.Metadata == nil || len(last.Metadata.Messages) != 1 || last.Metadata.Messages[0].IsInterrupted == nil || !*last.Metadata.Messages[0].IsInterrupted || last.Metadata.Messages[0].IsError == nil || !*last.Metadata.Messages[0].IsError {
		t.Fatalf("expected interrupted error reply in metadata, got %+v", last.Metadata)
	}
}

func TestBunkerLiveSteeringDeliversMidRunNoteAndRejectsUnauthorized(t *testing.T) {
	step1Started := make(chan struct{})
	allowStep1Finish := make(chan struct{})
	model := scripted(
		remoteBashCall(0, "step_1", "echo working", "Working on image"),
		contentChunk("Switched to a simple cartoon hat as requested."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	stub := useBunker(h)
	stub.Answer = func(ctx context.Context, _ bunkerstub.Command) (bunker.Result, error) {
		close(step1Started)
		select {
		case <-allowStep1Finish:
			return bunker.Result{Stdout: []byte("ok\n")}, nil
		case <-ctx.Done():
			return bunker.Result{}, ctx.Err()
		}
	}
	screened := screenedBy(t, h)

	in := bunkerTurn(key)
	chatID := api.Str(in["threadId"])
	committing := make(chan struct{})
	allowCommit := make(chan struct{})
	resumeCommit := sync.OnceFunc(func() { close(allowCommit) })
	defer resumeCommit()
	waitForRetry := sync.OnceFunc(func() {
		close(committing)
		<-allowCommit
	})
	rows.refuse = func(row *domain.StoredRow) error {
		if row.ID == chatID && mustRead(domain.ReadThreadRow(row)).ActiveRun == nil {
			waitForRetry()
		}
		return nil
	}
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(t.Context(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatalf("AcceptTurn: %v", err)
	}
	t.Cleanup(run.Log.Frames.Detach)
	runID := run.Log.ID

	<-step1Started

	steerID := uuid.NewString()
	steerBody := api.Object{
		"key":             keyBase64(key),
		"threadId":        chatID,
		"runId":           runID,
		"clientRequestId": steerID,
		"content":         "Skip 3D curves and draw a simple cartoon hat instead.",
	}
	if w := postRoute(h, "/v1/threads/steer", steerBody, "bob"); w.Code != http.StatusNotFound {
		close(allowStep1Finish)
		t.Fatalf("bob steering alice's bunker run: HTTP %d %s", w.Code, w.Body.String())
	}
	var steerResp string
	for i := range 2 {
		w := postRoute(h, "/v1/threads/steer", steerBody, "alice")
		if w.Code != http.StatusOK || api.Obj(api.Parsed(w.Body.Bytes()))["accepted"] != true {
			close(allowStep1Finish)
			t.Fatalf("alice steer attempt %d: HTTP %d %s", i+1, w.Code, w.Body.String())
		}
		if i == 0 {
			steerResp = w.Body.String()
		} else if w.Body.String() != steerResp {
			close(allowStep1Finish)
			t.Fatalf("idempotent steer retry body %q != first %q", w.Body.String(), steerResp)
		}
	}
	conflictBody := maps.Clone(steerBody)
	conflictBody["content"] = "Different instruction under same nonce"
	if w := postRoute(h, "/v1/threads/steer", conflictBody, "alice"); w.Code != http.StatusConflict {
		close(allowStep1Finish)
		t.Fatalf("expected 409 REVISION_CONFLICT on nonce reuse, got HTTP %d %s", w.Code, w.Body.String())
	}

	close(allowStep1Finish)
	select {
	case <-committing:
	case <-run.Finished:
		t.Fatal("reply ended before the commit")
	}
	if w := postRoute(h, "/v1/threads/steer", steerBody, "alice"); w.Code != http.StatusOK || w.Body.String() != steerResp {
		t.Fatalf("retry during commit: HTTP %d %s", w.Code, w.Body.String())
	}
	newNote := maps.Clone(steerBody)
	newNote["clientRequestId"] = uuid.NewString()
	if w := postRoute(h, "/v1/threads/steer", newNote, "alice"); w.Code != http.StatusConflict {
		t.Fatalf("new steering during commit: HTTP %d %s", w.Code, w.Body.String())
	}
	resumeCommit()
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished

	sent := model.sent()
	if len(sent) != 2 {
		t.Fatalf("expected 2 model turns, got %d", len(sent))
	}
	sawSteerPrompt := false
	for _, msg := range sent[1]["messages"].([]any) {
		content := api.Str(api.Obj(msg)["content"])
		if strings.Contains(content, "<user_steering>") && strings.Contains(content, "Skip 3D curves and draw a simple cartoon hat instead.") {
			sawSteerPrompt = true
		}
	}
	if !sawSteerPrompt {
		t.Fatalf("steering instruction missing from turn 2 prompt: %s", string(api.Raw(sent[1]["messages"])))
	}
	if !strings.Contains(toolMessage(sent[1]["messages"].([]any), "step_1"), "ok") {
		t.Fatal("the model lost the in-flight command's output when applying steering")
	}
	reply := storedChat(t, rows, key, chatID).Messages[1]
	if len(reply.Timeline) < 3 || reply.Timeline[0].CallID() != "step_1" ||
		!strings.Contains(string(reply.Timeline[0].Result), "ok") || reply.Timeline[1].Name != domain.ResearchSteerTool {
		t.Fatalf("expected the completed step before the steering note, got %+v", reply.Timeline)
	}
	steerBlocks := 0
	for _, b := range reply.Timeline {
		if b.Type == "tool_call" && b.Name == domain.ResearchSteerTool {
			steerBlocks++
		}
	}
	if steerBlocks != 1 {
		t.Fatalf("expected 1 %s timeline block, got %d (%+v)", domain.ResearchSteerTool, steerBlocks, reply.Timeline)
	}
	if id := api.Str(api.Obj(api.Parsed([]byte(steerResp)))["toolCallId"]); id == "" || id != reply.Timeline[1].CallID() {
		t.Fatalf("steering receipt %q did not identify the saved note %q", id, reply.Timeline[1].CallID())
	}
	// Steering after completion must be rejected.
	lateBody := maps.Clone(steerBody)
	lateBody["clientRequestId"] = uuid.NewString()
	lateBody["content"] = "Too late"
	if w := postRoute(h, "/v1/threads/steer", lateBody, "alice"); w.Code != http.StatusNotFound && w.Code != http.StatusConflict {
		t.Fatalf("expected 404 or 409 steering finished bunker run, got HTTP %d %s", w.Code, w.Body.String())
	}
	submissions := screened()
	sawSteer := false
	for _, sub := range submissions {
		for _, m := range sub.Messages {
			if m.Role == "user" && strings.Contains(m.Content, "Skip 3D curves and draw a simple cartoon hat instead.") {
				sawSteer = true
			}
		}
	}
	if !sawSteer {
		t.Fatalf("expected steered instruction in safeguards submission, got %+v", submissions)
	}
}

// A widget call's retry builds its prompt as a run without a Bunker does,
// and offers no tools, whatever keys it sends: its chat's files are not
// listed in notes.
func TestAWidgetRetryReachesNoBunker(t *testing.T) {
	original, fixed := `{"url":"https://example.com/post"}`, `{"url":"https://example.com/post","title":"A post"}`
	var mu sync.Mutex
	var asked []api.Object
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		asked = append(asked, body)
		mu.Unlock()
		json.NewEncoder(w).Encode(api.Object{"choices": []api.Object{{"message": api.Object{"content": fixed}}}})
	})
	stub := useBunker(h)
	h.attachments.Pages = &testPages{details: map[string]*pages.Details{"https://example.com/post": detailsOf("The Post", "About it", "Example", "https://example.com/i.png")}, read: make(chan string, 1)}
	h.models.Catalog.Get().EnabledWidgets = []string{"render_link_preview"}
	refused := domain.WidgetFailure(catalogWidgets("render_link_preview")["render_link_preview"], original)
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat")] = domain.StoredRow{ID: "chat", ETag: "1", Data: api.Raw(api.Object{"createdAt": api.Timestamp(), "title": "Links", "titleState": "manual", "model": "kimi-k3", "messages": []any{
		api.Object{"id": "user", "role": "user", "content": "link the post", "createdAt": api.Timestamp(), "attachments": []any{
			api.Object{"id": "att", "kind": "document", "fileName": "notes.txt", "textContent": "NOTES-BODY"},
		}},
		api.Object{"id": "assistant", "role": "assistant", "content": "Here it is.", "createdAt": api.Timestamp(), "timeline": []any{
			api.Object{"type": "content", "id": "text", "content": "Here it is."},
			api.Object{"type": "tool_call", "id": "call", "toolCallId": "call", "name": "render_link_preview", "arguments": original, "complete": true, "result": refused},
		}},
	}})}
	in := sendInput(key)
	in["threadId"], in["kind"], in["toolCallId"], in["widgets"] = "chat", "retryToolCall", "call", []any{"render_link_preview"}
	in["bunker"] = true
	delete(in, "content")
	finishedRun(t, h, "/v1/threads/turn", in)
	mu.Lock()
	defer mu.Unlock()
	if len(asked) != 1 {
		t.Fatalf("the retry asked the model %d times", len(asked))
	}
	if sent := string(api.Raw(asked[0])); strings.Contains(sent, "Read-only upload:") || len(offered(asked[0])) != 0 || !strings.Contains(sent, "NOTES-BODY") {
		t.Fatalf("the retry was built as a Bunker run: %.600s", sent)
	}
	if len(stub.Calls()) != 0 {
		t.Fatalf("the retry reached the Bunker: %v", opsOf(stub))
	}
}

func lastRunError(t *testing.T, w *httptest.ResponseRecorder) domain.RunError {
	t.Helper()
	events := eventsIn(t, w)
	if len(events) == 0 || events[len(events)-1].Type != "RUN_ERROR" {
		t.Fatalf("expected RUN_ERROR terminal event, got %+v", events)
	}
	var lastLine string
	for _, line := range strings.Split(w.Body.String(), "\n") {
		if data, ok := strings.CutPrefix(line, "data: "); ok {
			lastLine = data
		}
	}
	var ev domain.RunError
	if err := json.Unmarshal([]byte(lastLine), &ev); err != nil {
		t.Fatalf("decode RUN_ERROR: %v", err)
	}
	return ev
}

func TestBunkerRunTimeoutReportsStructuredStopAndKeepsReplyInterrupted(t *testing.T) {
	model := scripted(remoteBashCall(0, "sim", "python sim.py", "Running simulation"), contentChunk("never"))
	h, _, key := testChatHarness(t, model.ServeHTTP)
	enableMetrics(h)
	stub := useBunker(h)
	h.engine.RunTimeout = 1 * time.Second
	h.engine.RemoteBashTimeout = 10 * time.Second
	stub.Answer = func(ctx context.Context, _ bunkerstub.Command) (bunker.Result, error) {
		<-ctx.Done()
		return bunker.Result{}, ctx.Err()
	}
	last := lastRunError(t, postRoute(h, "/v1/threads/turn", bunkerTurn(key), "alice"))
	if last.Code != "RUN_TIMEOUT" || last.Kind != api.BunkerTimeoutKind || last.Action != api.ActionStop {
		t.Fatalf("expected bunker RUN_TIMEOUT with stop action, got %+v", last)
	}
	if last.Display == nil || last.Display.Title != "This job reached the 1-second limit" || !strings.Contains(last.Display.Suggestion, "ask Chat to continue") {
		t.Fatalf("unexpected bunker timeout display: %+v", last.Display)
	}
	expectMetric(t, scrapeMetrics(t, h),
		`harness_bunker_task_duration_seconds_count{mode="chat",outcome="failed"} 1`,
		`harness_bunker_task_steps_sum{mode="chat",outcome="failed"} 1`)
	if last.Metadata == nil || len(last.Metadata.Messages) != 1 || last.Metadata.Messages[0].IsInterrupted == nil || !*last.Metadata.Messages[0].IsInterrupted || last.Metadata.Messages[0].IsError == nil || !*last.Metadata.Messages[0].IsError {
		t.Fatalf("expected interrupted error reply in metadata, got %+v", last.Metadata)
	}
}

func TestNonBunkerRunTimeoutKeepsRetryAction(t *testing.T) {
	done := make(chan struct{})
	h, _, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-done:
		case <-time.After(5 * time.Second):
		}
	})
	t.Cleanup(func() { close(done) })
	h.engine.RunTimeout = 100 * time.Millisecond
	last := lastRunError(t, postRoute(h, "/v1/threads/turn", sendInput(key), "alice"))
	if last.Code != "RUN_TIMEOUT" || last.Kind != "" || last.Action != api.ActionRetry || last.Display != nil {
		t.Fatalf("expected standard retry RUN_TIMEOUT, got %+v", last)
	}
}

func TestBunkerTimeHardWrapCappedToolCallReportsTimeoutNotStepLimit(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	var calls int
	model := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		turn := calls
		if turn == 1 {
			// Advance past the 90% wall-clock export-only threshold after turn 1's Bunker call.
			now = now.Add(28 * time.Minute)
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		switch turn {
		case 1:
			fmt.Fprint(w, remoteBashCall(0, "c1", "echo work", "Working")+"data: [DONE]\n\n")
		case 2:
			// Export-only turn calls bunker_export.
			fmt.Fprint(w, toolCallChunk(0, "c2", "bunker_export", `{"path":"out.txt","summary":"Exporting"}`)+"data: [DONE]\n\n")
		default:
			// Final capped turn ignores tools=nil and still attempts a tool call.
			fmt.Fprint(w, remoteBashCall(0, "c3", "echo stubborn", "Still calling tools")+"data: [DONE]\n\n")
		}
	}
	h, _, key := testChatHarness(t, model)
	useBunker(h)
	h.engine.RunTimeout = 30 * time.Minute
	h.engine.Now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	last := lastRunError(t, postRoute(h, "/v1/threads/turn", bunkerTurn(key), "alice"))
	if last.Code != "RUN_TIMEOUT" || last.Kind != api.BunkerTimeoutKind || last.Action != api.ActionStop {
		t.Fatalf("expected bunker RUN_TIMEOUT after time-capped refusal, got %+v", last)
	}
	if last.Display == nil || !strings.Contains(last.Display.Title, "30-minute limit") {
		t.Fatalf("expected time-limit display, got %+v", last.Display)
	}
	if last.Metadata == nil || len(last.Metadata.Messages) != 1 || last.Metadata.Messages[0].IsInterrupted == nil || !*last.Metadata.Messages[0].IsInterrupted {
		t.Fatalf("expected interrupted reply in metadata, got %+v", last.Metadata)
	}
}
