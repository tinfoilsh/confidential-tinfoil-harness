package server

import (
	"cmp"
	"context"
	"io"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
)

// notifyInput asks to be notified of a run's end under tag.
func notifyInput(key auth.ContentKey, run *engine.Run, tag string) api.Object {
	return api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID, "tag": tag}
}

// notified is every reply's end the harness told the control plane of, in
// the order of their tags, once it has nothing left to tell.
func notified(t *testing.T, h *harness, rows *memoryRows) []controlplane.ReplyOutcome {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if !h.engine.Wait(ctx) {
		t.Fatal("the harness is still working")
	}
	rows.cp.Mu.Lock()
	defer rows.cp.Mu.Unlock()
	told := slices.Clone(rows.cp.ReplyOutcomes)
	slices.SortFunc(told, func(a, b controlplane.ReplyOutcome) int { return cmp.Compare(a.Tag, b.Tag) })
	return told
}

// heldReply is alice's reply to a new stored chat, held open by its model
// once it has streamed its first text.
func heldReply(t *testing.T, h *harness, key auth.ContentKey) *engine.Run {
	t.Helper()
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	return run
}

const (
	firstTag  = "tag-0000000000000001"
	latestTag = "tag-0000000000000002"
)

// A reply its caller asked to be notified of is told to the control plane
// once, when it ends and not before, for that caller and under the tag they
// asked with last.
func TestAReplyAskedAboutNotifiesItsCallerOnceItEnds(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	run := heldReply(t, h, key)
	for _, tag := range []string{firstTag, latestTag} {
		if w := postRoute(h, "/v1/threads/notify", notifyInput(key, run, tag), "alice"); w.Code != http.StatusOK {
			t.Fatalf("asking under %s: HTTP %d %s", tag, w.Code, w.Body.String())
		}
	}
	rows.cp.Mu.Lock()
	early := len(rows.cp.ReplyOutcomes)
	rows.cp.Mu.Unlock()
	if early != 0 {
		t.Fatalf("the control plane was told %d times while the reply ran", early)
	}
	release()
	<-run.Finished
	if told := notified(t, h, rows); !reflect.DeepEqual(told, []controlplane.ReplyOutcome{{ClerkUserID: "alice", Status: controlplane.ReplyOutcomeCompleted, Tag: latestTag}}) {
		t.Fatalf("the control plane was told %+v", told)
	}
}

// A reply asked about from a device is told for that device alone, and a
// run asked about again goes to the device of the latest request: another
// device, or every device when the latest request, as an older client's,
// names none.
func TestAReplyAskedAboutFromADeviceNotifiesTheLatestRequestsDevice(t *testing.T) {
	for name, latestDevice := range map[string]string{"another device": "browser-token", "no device": ""} {
		t.Run(name, func(t *testing.T) {
			model, release := heldModel()
			h, rows, key := testChatHarness(t, model)
			t.Cleanup(release)
			run := heldReply(t, h, key)
			for _, ask := range []struct{ tag, device string }{{firstTag, "phone-token"}, {latestTag, latestDevice}} {
				in := notifyInput(key, run, ask.tag)
				if ask.device != "" {
					in["device"] = ask.device
				}
				if w := postRoute(h, "/v1/threads/notify", in, "alice"); w.Code != http.StatusOK {
					t.Fatalf("asking under %s: HTTP %d %s", ask.tag, w.Code, w.Body.String())
				}
			}
			release()
			<-run.Finished
			want := []controlplane.ReplyOutcome{{ClerkUserID: "alice", Status: controlplane.ReplyOutcomeCompleted, Tag: latestTag, Device: latestDevice}}
			if told := notified(t, h, rows); !reflect.DeepEqual(told, want) {
				t.Fatalf("the control plane was told %+v", told)
			}
		})
	}
}

// A reply that fails is told as failed.
func TestAFailedReplyNotifiesItsCallerOfTheFailure(t *testing.T) {
	fail := make(chan struct{})
	failNow := sync.OnceFunc(func() { close(fail) })
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-fail:
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"message":"Daily request limit reached.","type":"insufficient_quota","code":"insufficient_quota"}}`)
	})
	t.Cleanup(failNow)
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "RUN_STARTED")
	if w := postRoute(h, "/v1/threads/notify", notifyInput(key, run, firstTag), "alice"); w.Code != http.StatusOK {
		t.Fatalf("asking: HTTP %d %s", w.Code, w.Body.String())
	}
	failNow()
	<-run.Finished
	events := eventsOf(t, run.Log)
	told := notified(t, h, rows)
	if last := events[len(events)-1]; last.Type != "RUN_ERROR" || !reflect.DeepEqual(told, []controlplane.ReplyOutcome{{ClerkUserID: "alice", Status: controlplane.ReplyOutcomeFailed, Tag: firstTag}}) {
		t.Fatalf("the run ended with %s and the control plane was told %+v", last.Type, told)
	}
}

// A notification the control plane refuses is let go: the reply ends as it
// would have, and the control plane is not told again, since it may have
// notified the caller before it failed.
func TestARefusedNotificationIsNotSentAgain(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	rows.cp.Mu.Lock()
	rows.cp.ReplyOutcomeFailures = []int{http.StatusServiceUnavailable}
	rows.cp.Mu.Unlock()
	run := heldReply(t, h, key)
	if w := postRoute(h, "/v1/threads/notify", notifyInput(key, run, firstTag), "alice"); w.Code != http.StatusOK {
		t.Fatalf("asking: HTTP %d %s", w.Code, w.Body.String())
	}
	release()
	<-run.Finished
	events := eventsOf(t, run.Log)
	told := notified(t, h, rows)
	rows.cp.Mu.Lock()
	unanswered := len(rows.cp.ReplyOutcomeFailures)
	rows.cp.Mu.Unlock()
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" || len(told) != 1 || unanswered != 0 {
		t.Fatalf("the run ended with %s, and the control plane was told %d times with %d refusals left", last.Type, len(told), unanswered)
	}
}

// A reply nobody asked about tells the control plane nothing, and neither
// does a reply stopped after its caller asked, nor the turn queued behind
// it, which ends with it.
func TestARunNotAskedAboutOrStoppedNotifiesNobody(t *testing.T) {
	for name, stopped := range map[string]bool{"not asked about": false, "stopped": true} {
		t.Run(name, func(t *testing.T) {
			model, release := heldModel()
			h, rows, key := testChatHarness(t, model)
			t.Cleanup(release)
			runs := []*engine.Run{heldReply(t, h, key)}
			if stopped {
				queued, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), key, requestOf[engine.TurnRequest](continueInput(key, runs[0].Thread.ID)))
				if err != nil || !queued.Queued {
					t.Fatalf("turn not queued: %v", err)
				}
				runs = append(runs, queued)
				for i, run := range runs {
					if w := postRoute(h, "/v1/threads/notify", notifyInput(key, run, []string{firstTag, latestTag}[i]), "alice"); w.Code != http.StatusOK {
						t.Fatalf("asking: HTTP %d %s", w.Code, w.Body.String())
					}
				}
				if w := postRoute(h, "/v1/threads/cancel", api.Object{"key": keyBase64(key), "threadId": runs[0].Thread.ID, "runId": runs[0].Log.ID}, "alice"); w.Code != http.StatusOK {
					t.Fatalf("stopping: HTTP %d %s", w.Code, w.Body.String())
				}
			}
			release()
			for _, run := range runs {
				<-run.Finished
			}
			if told := notified(t, h, rows); len(told) != 0 {
				t.Fatalf("the control plane was told %+v", told)
			}
		})
	}
}

// A request that does not prove the run is its caller's, whose tag could
// hold more than a random value, or whose device is not a push token, is
// refused and leaves the run with no notification to send.
func TestARefusedRequestLeavesARunWithoutANotification(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	run := heldReply(t, h, key)
	otherKey := key
	otherKey[0] ^= 1
	for name, tc := range map[string]struct {
		edit   func(in api.Object)
		status int
		code   string
	}{
		"another key":           {func(in api.Object) { in["key"] = keyBase64(otherKey) }, http.StatusConflict, "KEY_MISMATCH"},
		"another run":           {func(in api.Object) { in["runId"] = "another-run" }, http.StatusNotFound, "RUN_NOT_FOUND"},
		"a tag that is text":    {func(in api.Object) { in["tag"] = "my chat about cats" }, http.StatusBadRequest, "BAD_REQUEST"},
		"a device that is text": {func(in api.Object) { in["device"] = "my phone" }, http.StatusBadRequest, "BAD_REQUEST"},
	} {
		in := notifyInput(key, run, firstTag)
		tc.edit(in)
		if w := postRoute(h, "/v1/threads/notify", in, "alice"); w.Code != tc.status || refusalOf(w).Code != tc.code {
			t.Fatalf("%s: HTTP %d %s", name, w.Code, w.Body.String())
		}
	}
	release()
	<-run.Finished
	if told := notified(t, h, rows); len(told) != 0 {
		t.Fatalf("the control plane was told %+v", told)
	}
}

// A signed-out caller has no account to notify, so its request about its
// own run is refused.
func TestASignedOutCallerIsNotNotified(t *testing.T) {
	model, release := heldModel()
	h, _, _ := testChatHarness(t, model)
	t.Cleanup(release)
	visitor := &auth.Principal{Anonymous: true, AnonymousID: api.HashHex([]byte("free_anonymous-key")), InferenceKey: "free_anonymous-key"}
	run, err := h.engine.AcceptTurn(context.Background(), visitor, auth.Credential{Key: "free_anonymous-key"}, auth.ContentKey{}, requestOf[engine.TurnRequest](localInput("", api.Object{})))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	w := postRoute(h, "/v1/threads/notify", api.Object{"threadId": run.Thread.ID, "runId": run.Log.ID, "tag": firstTag}, "")
	if refused := refusalOf(w); w.Code != http.StatusUnauthorized || refused.Code != "UNAUTHENTICATED" || refused.Action != api.ActionStop {
		t.Fatalf("a signed-out caller's request: HTTP %d %s", w.Code, w.Body.String())
	}
}

// A turn still queued may be asked about: it is told as any reply is once
// its run ends, and as failed when it cannot start. The reply it waited
// behind, which nobody asked about, is not told.
func TestAQueuedTurnAskedAboutNotifiesItsCallerOfItsEnd(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	first := heldReply(t, h, key)
	broken := continueInput(key, first.Thread.ID)
	broken["kind"], broken["messageId"] = "edit", "no-such-message"
	queue := []*engine.Run{}
	for i, in := range []api.Object{broken, continueInput(key, first.Thread.ID)} {
		run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
		if err != nil || !run.Queued {
			t.Fatalf("turn not queued: %v", err)
		}
		if w := postRoute(h, "/v1/threads/notify", notifyInput(key, run, []string{firstTag, latestTag}[i]), "alice"); w.Code != http.StatusOK {
			t.Fatalf("asking about a queued turn: HTTP %d %s", w.Code, w.Body.String())
		}
		queue = append(queue, run)
	}
	release()
	<-queue[0].Finished
	<-queue[1].Finished
	want := []controlplane.ReplyOutcome{
		{ClerkUserID: "alice", Status: controlplane.ReplyOutcomeFailed, Tag: firstTag},
		{ClerkUserID: "alice", Status: controlplane.ReplyOutcomeCompleted, Tag: latestTag},
	}
	if told := notified(t, h, rows); !reflect.DeepEqual(told, want) {
		t.Fatalf("the control plane was told %+v", told)
	}
}

// A workspace's reply notifies the person who asked, whose browsers the
// control plane knows, and not the workspace's chat account.
func TestAWorkspaceReplyNotifiesThePerson(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	token := workspaceTokenOf("alice", "org_b")
	p := &auth.Principal{ID: "alice", Org: "org_b", JWT: "clerk-alice", InferenceKey: auth.Secret(token)}
	run, err := h.engine.AcceptTurn(context.Background(), p, auth.Credential{Key: auth.Secret(token), Expires: api.Now().Add(time.Hour), FirstParty: true}, key, requestOf[engine.TurnRequest](sendInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	if w := workspaceRoute(h, "/v1/threads/notify", notifyInput(key, run, firstTag), "alice", "org_b"); w.Code != http.StatusOK {
		t.Fatalf("asking: HTTP %d %s", w.Code, w.Body.String())
	}
	release()
	<-run.Finished
	if told := notified(t, h, rows); !reflect.DeepEqual(told, []controlplane.ReplyOutcome{{ClerkUserID: "alice", Status: controlplane.ReplyOutcomeCompleted, Tag: firstTag}}) {
		t.Fatalf("the control plane was told %+v", told)
	}
}
