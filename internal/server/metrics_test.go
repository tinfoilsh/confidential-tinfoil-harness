package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
)

func enableMetrics(h *harness) {
	h.metrics = observability.New(h.engine.Live.Stats, h.engine.VoiceSessions)
	h.engine.Metrics = h.metrics
	h.store.LegacyProbes = h.metrics
}

func scrapeMetrics(t *testing.T, h *harness) string {
	t.Helper()
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("metrics: HTTP %d %s", w.Code, w.Body.String())
	}
	return w.Body.String()
}

func expectMetric(t *testing.T, text string, samples ...string) {
	t.Helper()
	for _, sample := range samples {
		if !strings.Contains(text, "\n"+sample+"\n") {
			t.Errorf("missing metric sample %s", sample)
		}
	}
}

func TestBunkerRefusalIsCountedEvenWhenTheTurnFinishes(t *testing.T) {
	model := scripted(remoteBashCall(0, "files", "ls", "Listing the files"), contentChunk("done"))
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	useControlplaneBunker(t, h)
	enableMetrics(h)
	rows.cp.ChatBunkers.Fail = http.StatusForbidden
	finishedRun(t, h, "/v1/threads/turn", bunkerTurn(key))
	expectMetric(t, scrapeMetrics(t, h),
		`harness_bunker_connect_duration_seconds_count{outcome="denied"} 1`,
		`harness_bunker_connect_duration_seconds_count{outcome="connected"} 0`,
		`harness_bunker_first_command_duration_seconds_count 0`,
		`harness_run_duration_seconds_count{outcome="completed"} 1`)
}

func TestMetricsPreserveStreamingAndCountInStreamFailures(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	enableMetrics(h)
	input := sendInput(key)
	input["content"] = "private prompt sentinel"
	rows.refuse = func(row *domain.StoredRow) error {
		if chat := mustRead(domain.ReadThreadRow(row)); chat.ActiveRun == nil {
			return errors.New("private upstream error sentinel")
		}
		return nil
	}
	w := postRoute(h, "/v1/threads/turn", input, "alice")
	frames := eventsIn(t, w)
	if w.Code != http.StatusOK || !w.Flushed || len(frames) == 0 || frames[len(frames)-1].Type != "RUN_ERROR" {
		t.Fatalf("stream lost its terminal failure: HTTP %d %s", w.Code, w.Body.String())
	}
	text := scrapeMetrics(t, h)
	expectMetric(t, text,
		`harness_http_requests_total{code="200",method="post",route="POST /v1/threads/turn"} 1`,
		`harness_http_requests_in_flight{route="POST /v1/threads/turn"} 0`,
		`harness_runs_admitted_total 1`,
		`harness_run_duration_seconds_count{outcome="failed"} 1`,
		`harness_run_duration_seconds_count{outcome="completed"} 0`,
	)
	for _, private := range []string{api.Str(input["content"]), api.Str(input["threadId"]), api.Str(input["clientRequestId"]), keyBase64(key), "clerk-alice", "private upstream error sentinel", frames[0].RunID} {
		if private != "" && strings.Contains(text, private) {
			t.Fatalf("metrics contain private request or error data")
		}
	}
}

// A check of a key against the rows from before the registry is counted
// by how it ended and the scope it ended in, with the rows it tried, and
// names neither the key nor the caller.
func TestMetricsCountKeyChecksByOutcome(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	enableMetrics(h)
	rows.cp.SetBlob("chat", "c1", cpstub.Blob{ETag: 1, Body: sealedByAnOlderClient(t, randomKey(), `{"id":"c1"}`)})
	if w := postRoute(h, "/v1/keys/register", api.Object{"key": keyBase64(key), "if_match": "*", "created_via": "recovery", "idempotency_key": "reg-1"}, "alice"); w.Code != http.StatusConflict {
		t.Fatalf("a key that opens no row: HTTP %d: %s", w.Code, w.Body.String())
	}
	text := scrapeMetrics(t, h)
	expectMetric(t, text,
		`harness_legacy_key_probe_rows_count{outcome="opens_none",scope="connector"} 1`,
		`harness_legacy_key_probe_rows_sum{outcome="opens_none",scope="connector"} 1`,
	)
	for _, private := range []string{keyIDOf(key), keyBase64(key), "alice"} {
		if strings.Contains(text, private) {
			t.Fatalf("metrics contain %q", private)
		}
	}
}

func TestMetricsTrackQueueOutcomesWithoutCountingRetries(t *testing.T) {
	model, release := heldModel()
	h, _, key := testChatHarness(t, model)
	t.Cleanup(release)
	enableMetrics(h)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	accept := func(input api.Object) *engine.Run {
		t.Helper()
		run, err := h.engine.AcceptTurn(t.Context(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](input))
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	input := sendInput(key)
	first := accept(input)
	awaitFrame(t, first.Log, "TEXT_MESSAGE_CHUNK")
	if retry := accept(input); retry != first {
		t.Fatal("retry started another run")
	}
	broken := continueInput(key, first.Thread.ID)
	broken["kind"], broken["messageId"] = "edit", "missing-message"
	failure := accept(broken)
	canceled := accept(continueInput(key, first.Thread.ID))
	expectMetric(t, scrapeMetrics(t, h), "harness_runs_admitted_total 3", "harness_runs_active 1", "harness_runs_queued 2")
	_, err := h.engine.RemoveQueued(t.Context(), p, key, requestOf[engine.RunRequest](api.Object{"key": keyBase64(key), "threadId": first.Thread.ID, "queueId": canceled.Log.ID}))
	if err != nil {
		t.Fatal(err)
	}
	release()
	<-first.Finished
	<-failure.Finished
	<-canceled.Finished
	expectMetric(t, scrapeMetrics(t, h),
		"harness_runs_admitted_total 3", "harness_runs_active 0", "harness_runs_queued 0",
		`harness_run_duration_seconds_count{outcome="completed"} 1`,
		`harness_run_duration_seconds_count{outcome="canceled"} 1`,
		`harness_run_duration_seconds_count{outcome="failed"} 1`,
		`harness_bunker_task_steps_count{mode="chat",outcome="completed"} 0`,
		`harness_bunker_task_duration_seconds_count{mode="chat",outcome="failed"} 0`,
		`harness_bunker_task_duration_seconds_count{mode="chat",outcome="canceled"} 0`,
	)
}

func TestMetricsTrackCanceledAndRetainedDeviceRuns(t *testing.T) {
	model, release := heldModel()
	h, _, key := testChatHarness(t, model)
	t.Cleanup(release)
	enableMetrics(h)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](localInput("0000000000007_local", priorThread())))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	_, err = h.engine.CancelThread(t.Context(), p, key, requestOf[engine.RunRequest](api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID}))
	if err != nil {
		t.Fatal(err)
	}
	<-run.Finished
	expectMetric(t, scrapeMetrics(t, h), "harness_runs_active 0", "harness_runs_retained 1", `harness_run_duration_seconds_count{outcome="canceled"} 1`)
	h.engine.StopDeviceThread(p, run.Thread.ID)
	expectMetric(t, scrapeMetrics(t, h), "harness_runs_retained 0")
}

func TestSessionsAreCountedByTheAppAndVersionThatOpenThem(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	enableMetrics(h)
	// open asks for a session as the app that names itself so does, signed
	// in or not, and returns the answer's status.
	open := func(named string, signedIn bool) int {
		r := httptest.NewRequest("POST", "/v1/session", strings.NewReader("{}"))
		r.RemoteAddr = "192.0.2.1:1234"
		if signedIn {
			signIn(r, "alice")
		}
		r.Header.Set("Content-Type", "application/json")
		if named != "" {
			r.Header.Set("X-Tinfoil-App", named)
		}
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		return w.Code
	}
	for _, named := range []string{
		"ios/2.14.7", "ios/2.14.7", "ios/2.15.0-beta.1", "web/1.3.6", "extension/0.1.10.2",
		// A client that names nothing, an app that is none of the chat apps,
		// and versions that are not versions.
		"", "desktop-sentinel/1.0.0", "ios/latest-sentinel", "ios", "ios/2.14.7/sentinel",
	} {
		if status := open(named, true); status != http.StatusOK {
			t.Fatalf("a session of %q was answered %d", named, status)
		}
	}
	// A session that was refused is not counted.
	if status := open("web/9.9.9", false); status == http.StatusOK {
		t.Fatal("a caller that named nobody was given a session")
	}
	// One app has only so many versions counted apart: the ones seen last.
	// The first of these is seen again before one too many comes, so the
	// second is the one that gives way.
	for number := range observability.MaxAppVersions {
		open("android/1.0."+strconv.Itoa(number), true)
	}
	open("android/1.0.0", true)
	open("android/1.0."+strconv.Itoa(observability.MaxAppVersions), true)
	text := scrapeMetrics(t, h)
	expectMetric(t, text,
		`harness_sessions_total{app="ios",version="2.14.7"} 2`,
		`harness_sessions_total{app="ios",version="2.15.0-beta.1"} 1`,
		`harness_sessions_total{app="web",version="1.3.6"} 1`,
		`harness_sessions_total{app="extension",version="0.1.10.2"} 1`,
		`harness_sessions_total{app="none",version="none"} 1`,
		`harness_sessions_total{app="other",version="other"} 1`,
		`harness_sessions_total{app="ios",version="other"} 3`,
		`harness_sessions_total{app="android",version="1.0.0"} 2`,
		`harness_sessions_total{app="android",version="1.0.`+strconv.Itoa(observability.MaxAppVersions)+`"} 1`,
	)
	for _, unbounded := range []string{"sentinel", "9.9.9", `version="1.0.1"`, `app="android",version="other"`} {
		if strings.Contains(text, unbounded) {
			t.Errorf("the metrics hold %q, which a caller sent or which gave way", unbounded)
		}
	}
	if counted := strings.Count(text, `harness_sessions_total{app="android"`); counted != observability.MaxAppVersions {
		t.Errorf("%d versions of one app are counted apart", counted)
	}
}
