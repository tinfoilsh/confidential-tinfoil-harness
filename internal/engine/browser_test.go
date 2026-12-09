package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

func TestBrowserTimeoutDoesNotDispatchTheRestOfTheBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := &Stream{Run: NewLog("run")}
		set := &Toolset{browser: newBrowserSession(&BrowserAccess{ExecutorID: "executor", Token: "token"})}
		messages := execute(context.Background(), out, set, []ToolCall{
			{ID: "read", Name: domain.BrowserTool, Args: `{"action":"read","tabId":1}`},
			{ID: "send", Name: domain.BrowserTool, Args: `{"action":"click","tabId":1,"ref":"button"}`},
		})
		if failure := api.AsError(set.failure); failure.Code != "BROWSER_TIMEOUT" || failure.Action != api.ActionStop {
			t.Fatalf("timeout did not stop the browser run: %+v", failure)
		}
		_, frames, _, _, _, done := out.Run.Frames.Read(0)
		defer done()
		var requested []string
		for _, frame := range frames {
			var event struct {
				Type string `json:"type"`
				Call string `json:"toolCallId"`
			}
			if err := json.Unmarshal(frame, &event); err != nil {
				t.Fatal(err)
			}
			if event.Type == "BROWSER_TOOL_REQUEST" {
				requested = append(requested, event.Call)
			}
		}
		if len(requested) != 1 || requested[0] != "read" {
			t.Fatalf("dispatched after timeout: %v", requested)
		}
		if len(messages) != 2 || !strings.Contains(string(messages[1]), "not executed") {
			t.Fatalf("later call was not skipped: %s", api.Raw(messages))
		}
	})
}

// A run stopped while its browser action is pending says so of the action.
func TestARunEndedDuringABrowserActionSaysWhy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		out := &Stream{Run: NewLog("run")}
		set := &Toolset{browser: newBrowserSession(&BrowserAccess{ExecutorID: "executor", Token: "token"})}
		go func() {
			synctest.Wait()
			stop()
		}()
		execute(ctx, out, set, []ToolCall{{ID: "wait", Name: domain.BrowserTool, Args: `{"action":"wait","tabId":1}`}})
		_, frames, _, _, _, done := out.Run.Frames.Read(0)
		defer done()
		var result domain.ToolCallResult
		for _, frame := range frames {
			var event struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(frame, &event) == nil && event.Type == "TOOL_CALL_RESULT" {
				json.Unmarshal(frame, &result)
			}
		}
		want := api.Raw(api.Object{"text": string(api.Raw(api.Object{"error": browserRunEnded}))})
		if result.ToolCallID != "wait" || string(result.Content) != string(want) {
			t.Fatalf("the pending action answered %+v", result)
		}
	})
}

// A browser task that outlasts its run ends it as one out of time, for its
// client to carry the task on with a new turn.
func TestABrowserRunOutOfTimeEndsAsSuch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := runContext(context.Background(), false)
		defer cancel()
		set := &Toolset{browser: newBrowserSession(&BrowserAccess{ExecutorID: "executor", Token: "token"})}
		// Within an action's own wait of the run's end.
		time.Sleep(RunTimeout - time.Minute)
		execute(ctx, &Stream{Run: NewLog("run")}, set, []ToolCall{{ID: "wait", Name: domain.BrowserTool, Args: `{"action":"wait","tabId":1}`}})
		if ended := api.AsError(endedWith(ctx, ctx.Err())); set.failure != nil || ended.Code != "RUN_TIMEOUT" || ended.Action != api.ActionRetry {
			t.Fatalf("a run out of time ended with %+v, its browser with %v", ended, set.failure)
		}
	})
}
