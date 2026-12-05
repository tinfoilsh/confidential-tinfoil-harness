package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
)

// storageTraffic counts what the harness asks of the control plane's
// storage: the chats it opens, and the artifacts it writes.
type storageTraffic struct {
	chatReads, artifactWrites atomic.Int32
}

func watchStorage(rows *memoryRows) *storageTraffic {
	traffic := &storageTraffic{}
	rows.cp.Mu.Lock()
	defer rows.cp.Mu.Unlock()
	rows.cp.CaptureHeaders = func(r *http.Request) {
		path, chat := strings.CutPrefix(r.URL.Path, "/api/sync/blob/chat/")
		switch {
		case !chat:
		case r.Method == http.MethodGet && !strings.Contains(path, "/artifacts"):
			traffic.chatReads.Add(1)
		case r.Method == http.MethodPut && strings.Contains(path, "/artifacts/"):
			traffic.artifactWrites.Add(1)
		}
	}
	return traffic
}

// drawing is a reply that drew an artifact: when it was written, the call
// it drew it in, and the call's arguments.
type drawing struct{ at, call, args string }

// drawnChat is a chat whose replies drew artifacts, one reply per drawing.
func drawnChat(id, title string, drawings ...drawing) domain.Thread {
	messages := []domain.Message{{ID: "q-" + id, Role: "user", CreatedAt: "2026-03-01T00:00:00Z", Content: "Draw it"}}
	for _, d := range drawings {
		messages = append(messages, domain.Message{ID: "a-" + d.call, Role: "assistant", CreatedAt: d.at,
			Timeline: []domain.Block{{ID: "b-" + d.call, Type: "tool_call", ToolCallID: d.call, Name: domain.ArtifactWidget, Arguments: d.args, Complete: true}}})
	}
	return domain.Thread{ID: id, Title: title, TitleState: "manual", Model: "auto", Messages: messages, RecordVersion: domain.RecordVersion}
}

func markdownArtifact(title string) string {
	return `{"title":"` + title + `","source":{"type":"markdown","markdown":"- ` + title + `"}}`
}

// artifactListing is a page of the artifacts list.
type artifactListing struct {
	Artifacts  []domain.Artifact `json:"artifacts"`
	NextCursor string            `json:"nextCursor"`
	Indexing   bool              `json:"indexing"`
}

func listArtifacts(t *testing.T, h *harness, key auth.ContentKey, project, cursor string) artifactListing {
	t.Helper()
	in := api.Object{"key": keyBase64(key)}
	if project != "" {
		in["projectId"] = project
	}
	if cursor != "" {
		in["cursor"] = cursor
	}
	w := postRoute(h, "/v1/artifacts/list", in, "alice")
	var listed artifactListing
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &listed) != nil {
		t.Fatalf("list: HTTP %d %s", w.Code, w.Body)
	}
	return listed
}

func openArtifact(h *harness, key auth.ContentKey, thread, call string) *httptest.ResponseRecorder {
	return postRoute(h, "/v1/artifacts/get", api.Object{"key": keyBase64(key), "threadId": thread, "messageId": "a-" + call, "toolCallId": call}, "alice")
}

// openedArtifact is an artifact as it opens, with its arguments.
type openedArtifact struct {
	Artifact  domain.Artifact `json:"artifact"`
	Arguments string          `json:"arguments"`
}

func opened(t *testing.T, w *httptest.ResponseRecorder) openedArtifact {
	t.Helper()
	var one openedArtifact
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &one) != nil {
		t.Fatalf("open: HTTP %d %s", w.Code, w.Body)
	}
	return one
}

// The artifacts the harness's writes of chats drew are listed newest first,
// or a project's, and open, without opening a chat. A chat changed takes
// its old artifacts with it, a chat renamed is listed by its new title
// without its artifacts being written again, and a chat deleted takes its
// artifacts with it. A call no client draws is no artifact.
func TestArtifactsListAndOpenWithoutTheirChats(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	p, ctx, trip := &auth.Principal{ID: "alice"}, context.Background(), "trip"
	if _, err := h.store.MutateProject(ctx, p, key, trip, true, func(project *domain.Project) { project.Name = "Trip" }); err != nil {
		t.Fatal(err)
	}
	save := func(thread domain.Thread, project *string, etag string) string {
		t.Helper()
		row := &domain.ThreadRow{Thread: thread, ETag: etag}
		row.ProjectID = project
		if err := h.store.SaveThread(ctx, p, key, row); err != nil {
			t.Fatal(err)
		}
		return row.ETag
	}
	packing, route := markdownArtifact("Packing list"), `{"title":"Route","source":{"type":"url","url":"https://example.com/route"}}`
	c2 := save(drawnChat("c2", "Chat c2", drawing{"2026-03-02T00:00:00Z", "packing", packing}, drawing{"2026-03-03T00:00:00Z", "broken", `{"title":"No source"}`},
		drawing{"2026-03-04T00:00:00Z", "route", route}), &trip, "")
	c3 := save(drawnChat("c3", "Chat c3", drawing{"2026-03-05T00:00:00Z", "map", `{"title":"Map","source":{"type":"html","html":"<p>map</p>"}}`}), &trip, "")
	save(drawnChat("c4", "Chat c4", drawing{"2026-03-06T00:00:00Z", "elsewhere", markdownArtifact("Elsewhere")}), nil, "")
	traffic := watchStorage(rows)

	want := []domain.Artifact{
		{ThreadID: "c4", ThreadTitle: "Chat c4", MessageID: "a-elsewhere", ToolCallID: "elsewhere", Title: "Elsewhere", SourceType: "markdown", CreatedAt: "2026-03-06T00:00:00Z"},
		{ThreadID: "c3", ThreadTitle: "Chat c3", ProjectID: &trip, MessageID: "a-map", ToolCallID: "map", Title: "Map", SourceType: "html", CreatedAt: "2026-03-05T00:00:00Z"},
		{ThreadID: "c2", ThreadTitle: "Chat c2", ProjectID: &trip, MessageID: "a-route", ToolCallID: "route", Title: "Route", SourceType: "url", CreatedAt: "2026-03-04T00:00:00Z"},
		{ThreadID: "c2", ThreadTitle: "Chat c2", ProjectID: &trip, MessageID: "a-packing", ToolCallID: "packing", Title: "Packing list", SourceType: "markdown", CreatedAt: "2026-03-02T00:00:00Z"},
	}
	if got := listArtifacts(t, h, key, "", ""); !reflect.DeepEqual(got.Artifacts, want) || got.Indexing || got.NextCursor != "" {
		t.Fatalf("artifacts = %+v, want %+v", got, want)
	}
	if got := listArtifacts(t, h, key, trip, ""); !reflect.DeepEqual(got.Artifacts, want[1:]) {
		t.Fatalf("the project's artifacts = %+v", got.Artifacts)
	}
	if one := opened(t, openArtifact(h, key, "c2", "packing")); one.Arguments != packing || !reflect.DeepEqual(one.Artifact, want[3]) {
		t.Fatalf("opened %+v", one)
	}
	if reads := traffic.chatReads.Load(); reads != 0 {
		t.Fatalf("listing and opening artifacts read %d chats", reads)
	}

	save(drawnChat("c3", "Chat c3"), &trip, c3)
	save(drawnChat("c2", "Trip plans", drawing{"2026-03-02T00:00:00Z", "packing", packing}, drawing{"2026-03-04T00:00:00Z", "route", route}), &trip, c2)
	if err := h.store.RemoveRow(ctx, p, key, "chat", "c4"); err != nil {
		t.Fatal(err)
	}
	want[2].ThreadTitle, want[3].ThreadTitle = "Trip plans", "Trip plans"
	// A deletion reads the chat's revision, which the listing then must not.
	read := traffic.chatReads.Load()
	if got := listArtifacts(t, h, key, "", ""); !reflect.DeepEqual(got.Artifacts, want[2:]) || traffic.chatReads.Load() != read || traffic.artifactWrites.Load() != 0 {
		t.Fatalf("after the chats changed, artifacts = %+v, with %d chats read and %d artifacts written", got.Artifacts, traffic.chatReads.Load()-read, traffic.artifactWrites.Load())
	}
	if w := openArtifact(h, key, "c2", "broken"); w.Code != http.StatusNotFound {
		t.Errorf("opening a call no client draws: HTTP %d %s", w.Code, w.Body)
	}
}

// sealedChat stores a chat at the control plane as a client wrote it before
// its artifacts were kept apart: sealed, and naming none.
func sealedChat(t *testing.T, rows *memoryRows, key auth.ContentKey, thread domain.Thread, active time.Time) {
	t.Helper()
	envelope, err := seal.Encrypt(key[:], api.Raw(thread), seal.AAD{KeyIDHex: keyIDOf(key), Scope: seal.ScopeChat, ID: thread.ID, ClerkUserID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	rows.cp.SetBlob("chat", thread.ID, cpstub.Blob{ETag: 1, KeyID: keyIDOf(key), Body: envelope, ActivityAt: &active})
}

// A chat stored before its artifacts were kept apart opens its artifacts
// from the chat until a listing indexes it, and is read once: the listings
// and opens after it read no chat, nor one sealed to another key, which
// shows no artifacts.
func TestAChatStoredBeforeArtifactsWereKeptIsReadOnce(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	report := markdownArtifact("Report")
	sealedChat(t, rows, key, drawnChat("c1", "Research", drawing{"2026-03-02T00:00:00Z", "report", report}), time.Now())
	sealedChat(t, rows, randomKey(), drawnChat("locked", "Locked", drawing{"2026-03-03T00:00:00Z", "secret", markdownArtifact("Secret")}), time.Now())
	traffic := watchStorage(rows)

	want := domain.Artifact{ThreadID: "c1", ThreadTitle: "Research", MessageID: "a-report", ToolCallID: "report", Title: "Report", SourceType: "markdown", CreatedAt: "2026-03-02T00:00:00Z"}
	if one := opened(t, openArtifact(h, key, "c1", "report")); one.Arguments != report || !reflect.DeepEqual(one.Artifact, want) || traffic.chatReads.Load() != 1 {
		t.Fatalf("opening before any listing: %+v after %d reads", one, traffic.chatReads.Load())
	}
	if got := listArtifacts(t, h, key, "", ""); !reflect.DeepEqual(got.Artifacts, []domain.Artifact{want}) || got.Indexing || traffic.chatReads.Load() != 3 {
		t.Fatalf("first listing = %+v after %d reads", got, traffic.chatReads.Load())
	}
	listArtifacts(t, h, key, "", "")
	if one := opened(t, openArtifact(h, key, "c1", "report")); one.Arguments != report || traffic.chatReads.Load() != 3 {
		t.Fatalf("after indexing, %d chats were read again", traffic.chatReads.Load()-3)
	}
}

// Chats stored before their artifacts were kept apart are indexed a batch
// at a time: a listing that leaves some says it is indexing, and listing
// again until it stops lists every artifact once, newest first, across
// its pages.
func TestListingAgainIndexesTheChatsLeft(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	const chats = 150
	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for i := range chats {
		at := start.Add(time.Duration(i) * time.Minute)
		sealedChat(t, rows, key, drawnChat(fmt.Sprintf("c%03d", i), "Chat", drawing{at.Format(time.RFC3339), fmt.Sprintf("draw%03d", i), markdownArtifact("Draft")}), at)
	}
	listings := 1
	for listed := listArtifacts(t, h, key, "", ""); listed.Indexing; listed = listArtifacts(t, h, key, "", "") {
		if listings++; listings > chats {
			t.Fatal("listing never stopped indexing")
		}
	}
	if listings < 2 {
		t.Fatal("a listing that left chats to index did not say so")
	}
	var calls []string
	for cursor, more := "", true; more; {
		page := listArtifacts(t, h, key, "", cursor)
		for _, artifact := range page.Artifacts {
			calls = append(calls, artifact.ToolCallID)
		}
		cursor, more = page.NextCursor, page.NextCursor != ""
	}
	want := make([]string, chats)
	for i := range chats {
		want[i] = fmt.Sprintf("draw%03d", chats-1-i)
	}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("listed %d artifacts: %v", len(calls), calls)
	}
}

// An artifact whose write failed after its chat's is written by the next
// listing, which reads that chat alone.
func TestAnArtifactWhoseWriteFailedIsWrittenByTheNextListing(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	rows.cp.Mu.Lock()
	rows.cp.PutArtifactFailures = 1
	rows.cp.Mu.Unlock()
	if err := h.store.SaveThread(context.Background(), &auth.Principal{ID: "alice"}, key, &domain.ThreadRow{Thread: drawnChat("c1", "Chat", drawing{"2026-03-02T00:00:00Z", "plan", markdownArtifact("Plan")})}); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SaveThread(context.Background(), &auth.Principal{ID: "alice"}, key, &domain.ThreadRow{Thread: drawnChat("c2", "Other", drawing{"2026-03-03T00:00:00Z", "other", markdownArtifact("Other")})}); err != nil {
		t.Fatal(err)
	}
	traffic := watchStorage(rows)
	got := listArtifacts(t, h, key, "", "")
	if len(got.Artifacts) != 2 || got.Artifacts[1].ToolCallID != "plan" || got.Indexing || traffic.chatReads.Load() != 1 {
		t.Fatalf("listing after a failed write = %+v after %d reads", got, traffic.chatReads.Load())
	}
}
