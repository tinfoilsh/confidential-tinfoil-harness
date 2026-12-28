package server

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

func TestSessionAdvertisesTimersFeature(t *testing.T) {
	h, _, _ := testChatHarness(t, scripted(contentChunk("ok")).ServeHTTP)
	features := api.Obj(api.Obj(api.Parsed(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes()))["features"])
	if features["timers"] != true {
		t.Fatalf("session did not advertise timers feature: %v", features)
	}
}

func TestTimerToolsAreOfferedOnlyWhenClientOptsIn(t *testing.T) {
	model := scripted(contentChunk("Done."))
	h, _, key := testChatHarness(t, model.ServeHTTP)

	withTimers := sendInput(key)
	api.Obj(withTimers["options"])["timers"] = true
	finishedRun(t, h, "/v1/threads/turn", withTimers)

	withoutTimers := sendInput(key)
	finishedRun(t, h, "/v1/threads/turn", withoutTimers)

	sent := model.sent()
	if len(sent) != 2 {
		t.Fatalf("expected 2 model requests, got %d", len(sent))
	}
	wantTools := []string{domain.SetTimerTool, domain.CancelTimerTool}
	if !reflect.DeepEqual(offered(sent[0]), wantTools) {
		t.Fatalf("opt-in turn offered %v, want %v", offered(sent[0]), wantTools)
	}
	if len(offered(sent[1])) != 0 {
		t.Fatalf("turn without options.timers offered %v, want none", offered(sent[1]))
	}
	if system := api.Str(api.Obj(api.Arr(sent[0]["messages"])[0])["content"]); !strings.Contains(system, domain.TimerInstructions) {
		t.Fatalf("opt-in turn system prompt missing timer instructions")
	}
}

func TestSetAndCancelTimerToolRoundTrip(t *testing.T) {
	model := scripted(
		toolCallChunk(0, "call_set", domain.SetTimerTool, `{"delaySeconds":300,"repeat":true,"reason":"Check NVDA stock price"}`),
		contentChunk("Timer set for every 5 minutes."),
		toolCallChunk(0, "call_cancel", domain.CancelTimerTool, `{}`),
		contentChunk("Timer cancelled."),
	)
	h, _, key := testChatHarness(t, model.ServeHTTP)

	before := time.Now().UTC()
	in := sendInput(key)
	api.Obj(in["options"])["timers"] = true
	api.Obj(in["options"])["timezone"] = "America/New_York"
	setEvents := finishedRun(t, h, "/v1/threads/turn", in)
	after := time.Now().UTC()

	var setResult api.Object
	for _, ev := range setEvents {
		if ev.Type == "TOOL_CALL_RESULT" && ev.ToolCallID == "call_set" {
			setResult = api.Obj(api.Parsed(ev.Content))
		}
	}
	if setResult == nil {
		t.Fatalf("missing TOOL_CALL_RESULT for set_timer: %+v", setEvents)
	}
	if api.Str(setResult["status"]) != domain.TimerStatusScheduled {
		t.Fatalf("set_timer status = %q, want %q", api.Str(setResult["status"]), domain.TimerStatusScheduled)
	}
	timerObj := api.Obj(setResult["timer"])
	if !strings.HasPrefix(api.Str(timerObj["id"]), "tmr_") {
		t.Fatalf("unexpected timer id: %q", api.Str(timerObj["id"]))
	}
	if api.Int(timerObj["delaySeconds"]) != 300 || !api.Bool(timerObj["repeat"], false) || api.Str(timerObj["reason"]) != "Check NVDA stock price" {
		t.Fatalf("unexpected timer payload: %v", timerObj)
	}
	fireAt, err := time.Parse(time.RFC3339, api.Str(timerObj["fireAt"]))
	if err != nil {
		t.Fatalf("invalid fireAt %q: %v", api.Str(timerObj["fireAt"]), err)
	}
	if fireAt.Before(before.Add(299*time.Second)) || fireAt.After(after.Add(301*time.Second)) {
		t.Fatalf("fireAt %s outside expected 300s window [%s, %s]", fireAt, before, after)
	}

	cancelIn := sendInput(key)
	api.Obj(cancelIn["options"])["timers"] = true
	cancelEvents := finishedRun(t, h, "/v1/threads/turn", cancelIn)

	var cancelResult api.Object
	for _, ev := range cancelEvents {
		if ev.Type == "TOOL_CALL_RESULT" && ev.ToolCallID == "call_cancel" {
			cancelResult = api.Obj(api.Parsed(ev.Content))
		}
	}
	if api.Str(cancelResult["status"]) != domain.TimerStatusCancelled {
		t.Fatalf("cancel_timer status = %q, want %q", api.Str(cancelResult["status"]), domain.TimerStatusCancelled)
	}
}

func TestSetTimerTimeOfDayRollsToNextOccurrence(t *testing.T) {
	loc, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 27, 10, 30, 0, 0, loc)

	laterToday, _ := domain.ScheduleTimer(now, loc, `{"timeOfDay":"14:15","repeat":true,"reason":"Afternoon check"}`)
	if laterToday.Timer == nil {
		t.Fatal("expected scheduled timer for later today")
	}
	wantToday := time.Date(2026, 12, 27, 14, 15, 0, 0, loc).UTC().Format(time.RFC3339)
	if laterToday.Timer.FireAt != wantToday {
		t.Fatalf("later-today fireAt = %q, want %q", laterToday.Timer.FireAt, wantToday)
	}

	earlierToday, _ := domain.ScheduleTimer(now, loc, `{"timeOfDay":"08:00","repeat":true,"reason":"Morning news"}`)
	if earlierToday.Timer == nil {
		t.Fatal("expected scheduled timer for tomorrow")
	}
	wantTomorrow := time.Date(2026, 12, 28, 8, 0, 0, 0, loc).UTC().Format(time.RFC3339)
	if earlierToday.Timer.FireAt != wantTomorrow {
		t.Fatalf("passed-time fireAt = %q, want %q", earlierToday.Timer.FireAt, wantTomorrow)
	}
}

func TestSetTimerRejectsInvalidArgumentsAndRetries(t *testing.T) {
	model := scripted(
		toolCallChunk(0, "call_bad", domain.SetTimerTool, `{"delaySeconds":10,"reason":"Too short"}`),
		toolCallChunk(0, "call_both", domain.SetTimerTool, `{"delaySeconds":60,"timeOfDay":"08:00","reason":"Both set"}`),
		toolCallChunk(0, "call_good", domain.SetTimerTool, `{"delaySeconds":60.0,"reason":"`+strings.Repeat("é", domain.MaxTimerReasonLength)+`"}`),
		contentChunk("Scheduled."),
	)
	h, _, key := testChatHarness(t, model.ServeHTTP)

	in := sendInput(key)
	api.Obj(in["options"])["timers"] = true
	events := finishedRun(t, h, "/v1/threads/turn", in)

	var badStatus, bothStatus, goodStatus string
	for _, ev := range events {
		if ev.Type != "TOOL_CALL_RESULT" {
			continue
		}
		res := api.Obj(api.Parsed(ev.Content))
		switch ev.ToolCallID {
		case "call_bad":
			badStatus = api.Str(res["status"])
		case "call_both":
			bothStatus = api.Str(res["status"])
		case "call_good":
			goodStatus = api.Str(res["status"])
		}
	}
	if badStatus != "error" || bothStatus != "error" || goodStatus != domain.TimerStatusScheduled {
		t.Fatalf("statuses = (bad=%q, both=%q, good=%q), want (error, error, scheduled)", badStatus, bothStatus, goodStatus)
	}
}
