package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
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
// storage: the chats it opens, and the versions of artifacts it writes.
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

// revisedArtifact revises an artifact with a new title and content.
func revisedArtifact(title, artifactID string) string {
	return `{"title":"` + title + `","source":{"type":"markdown","markdown":"- ` + title + `"},"artifactId":"` + artifactID + `"}`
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

// withoutIDs are artifacts without their artifacts' ids, which are MACs a
// test cannot write down, and those ids.
func withoutIDs(artifacts []domain.Artifact) ([]domain.Artifact, []string) {
	stripped, ids := slices.Clone(artifacts), make([]string, len(artifacts))
	for i := range stripped {
		ids[i], stripped[i].ArtifactID = stripped[i].ArtifactID, ""
	}
	return stripped, ids
}

func openArtifact(h *harness, key auth.ContentKey, thread, call string) *httptest.ResponseRecorder {
	return postRoute(h, "/v1/artifacts/get", api.Object{"key": keyBase64(key), "threadId": thread, "messageId": "a-" + call, "toolCallId": call}, "alice")
}

func openArtifactByID(h *harness, key auth.ContentKey, artifactID string) *httptest.ResponseRecorder {
	return postRoute(h, "/v1/artifacts/get", api.Object{"key": keyBase64(key), "artifactId": artifactID}, "alice")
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

// chatVersion is a version a chat holds, as /v1/artifacts/thread names it.
type chatVersion struct {
	MessageID  string           `json:"messageId"`
	ToolCallID string           `json:"toolCallId"`
	ArtifactID string           `json:"artifactId"`
	Latest     *domain.Artifact `json:"latest"`
}

func chatVersions(t *testing.T, h *harness, key auth.ContentKey, thread string) []chatVersion {
	t.Helper()
	w := postRoute(h, "/v1/artifacts/thread", api.Object{"key": keyBase64(key), "threadId": thread}, "alice")
	var held struct {
		Artifacts []chatVersion `json:"artifacts"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &held) != nil {
		t.Fatalf("thread artifacts: HTTP %d %s", w.Code, w.Body)
	}
	return held.Artifacts
}

// savedChats saves chats as the harness writes them, at the control plane.
func savedChats(t *testing.T, h *harness, key auth.ContentKey) func(thread domain.Thread, project *string, etag string) string {
	p, ctx := &auth.Principal{ID: "alice"}, context.Background()
	return func(thread domain.Thread, project *string, etag string) string {
		t.Helper()
		row := &domain.ThreadRow{Thread: thread, ETag: etag}
		row.ProjectID = project
		if err := h.store.SaveThread(ctx, p, key, row); err != nil {
			t.Fatal(err)
		}
		return row.ETag
	}
}

// The artifacts the harness's writes of chats drew are listed newest first,
// or a project's, and open by their id, without opening a chat. A chat
// changed takes its old artifacts with it, a chat renamed is listed by its
// new title without its artifacts being written again, and a chat deleted
// takes its artifacts with it. A call no client draws is no artifact.
func TestArtifactsListAndOpenWithoutTheirChats(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	p, ctx, trip := &auth.Principal{ID: "alice"}, context.Background(), "trip"
	if _, err := h.store.MutateProject(ctx, p, key, trip, true, func(project *domain.Project) { project.Name = "Trip" }); err != nil {
		t.Fatal(err)
	}
	save := savedChats(t, h, key)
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
	listed := listArtifacts(t, h, key, "", "")
	got, ids := withoutIDs(listed.Artifacts)
	if !reflect.DeepEqual(got, want) || listed.Indexing || listed.NextCursor != "" || len(slices.Compact(slices.Sorted(slices.Values(ids)))) != len(want) || slices.Contains(ids, "") {
		t.Fatalf("artifacts = %+v, want %+v, with distinct ids", listed, want)
	}
	if got, _ := withoutIDs(listArtifacts(t, h, key, trip, "").Artifacts); !reflect.DeepEqual(got, want[1:]) {
		t.Fatalf("the project's artifacts = %+v", got)
	}
	if one := opened(t, openArtifactByID(h, key, ids[3])); one.Arguments != packing || !reflect.DeepEqual(one.Artifact, listed.Artifacts[3]) {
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
	if got, _ := withoutIDs(listArtifacts(t, h, key, "", "").Artifacts); !reflect.DeepEqual(got, want[2:]) || traffic.chatReads.Load() != read || traffic.artifactWrites.Load() != 0 {
		t.Fatalf("after the chats changed, artifacts = %+v, with %d chats read and %d artifacts written", got, traffic.chatReads.Load()-read, traffic.artifactWrites.Load())
	}
	if w := openArtifact(h, key, "c2", "broken"); w.Code != http.StatusNotFound {
		t.Errorf("opening a call no client draws: HTTP %d %s", w.Code, w.Body)
	}
}

// givingChat is a chat whose reply gave the user a file from its Bunker in
// a bunker_export call with these arguments. Without kept, the chat no
// longer holds the file.
func givingChat(rows *memoryRows, id, at, call, arguments string, kept bool) domain.Thread {
	reply := domain.Message{ID: "a-" + call, Role: "assistant", CreatedAt: at,
		Timeline: []domain.Block{{ID: "b-" + call, Type: "tool_call", ToolCallID: call, Name: domain.BunkerExportTool, Arguments: arguments, Complete: true,
			Result: api.Raw(api.Object{"attachmentId": "att-" + call, "fileName": call + ".pdf", "size": 3})}}}
	if kept {
		file, key := seedAttachment(rows, "alice", id, []byte(call))
		reply.Attachments = []domain.Attachment{{ID: "att-" + call, Kind: "document", FileName: call + ".pdf", MimeType: "application/pdf",
			Original: &domain.OriginalFile{ID: file, EncryptionKey: key, StorageThreadID: id}}}
	}
	chat := drawnChat(id, "Chat "+id)
	chat.Messages = append(chat.Messages, reply)
	return chat
}

// A file a reply gave is an artifact of its own, whatever artifact its
// call's arguments name, so it never becomes the latest version of an
// artifact a reply drew. One its chat no longer holds is not listed.
func TestAFileIsAnArtifactOfItsOwn(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	save := savedChats(t, h, key)
	save(drawnChat("drew", "Chat drew", drawing{"2026-03-02T00:00:00Z", "plan", markdownArtifact("Plan")}), nil, "")
	plan := listArtifacts(t, h, key, "", "").Artifacts
	if len(plan) != 1 {
		t.Fatalf("artifacts = %+v", plan)
	}
	save(givingChat(rows, "gave", "2026-03-03T00:00:00Z", "report", `{"path":"report.pdf","summary":"Sharing the report","artifactId":"`+plan[0].ArtifactID+`"}`, true), nil, "")
	save(givingChat(rows, "lost", "2026-03-04T00:00:00Z", "draft", `{"path":"draft.pdf","summary":"Sharing the draft"}`, false), nil, "")

	want := []domain.Artifact{
		{ThreadID: "gave", ThreadTitle: "Chat gave", MessageID: "a-report", ToolCallID: "report", Title: "report.pdf", SourceType: domain.FileArtifact, CreatedAt: "2026-03-03T00:00:00Z", AttachmentID: "att-report"},
		{ThreadID: "drew", ThreadTitle: "Chat drew", MessageID: "a-plan", ToolCallID: "plan", Title: "Plan", SourceType: "markdown", CreatedAt: "2026-03-02T00:00:00Z"},
	}
	listed := listArtifacts(t, h, key, "", "").Artifacts
	if got, ids := withoutIDs(listed); !reflect.DeepEqual(got, want) || ids[0] == ids[1] || ids[1] != plan[0].ArtifactID {
		t.Fatalf("artifacts = %+v, want %+v, the file apart from artifact %s", listed, want, plan[0].ArtifactID)
	}
}

// An artifact one chat drew and another revised is listed once, as its
// latest version, which it opens as and which the first chat follows it
// to. Deleting the chat of its latest version leaves the version before
// it, and deleting every chat with a version of it removes it.
func TestAnArtifactRevisedInAnotherChatShowsItsLatestVersion(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	p, ctx := &auth.Principal{ID: "alice"}, context.Background()
	save := savedChats(t, h, key)
	save(drawnChat("c1", "Plans", drawing{"2026-03-01T01:00:00Z", "plan", markdownArtifact("Plan")}), nil, "")
	first := listArtifacts(t, h, key, "", "").Artifacts
	if len(first) != 1 {
		t.Fatalf("artifacts before the revision = %+v", first)
	}
	id, revision := first[0].ArtifactID, revisedArtifact("Plan v2", first[0].ArtifactID)
	save(drawnChat("c2", "Edits", drawing{"2026-03-02T00:00:00Z", "edit", revision}), nil, "")
	traffic := watchStorage(rows)

	latest := domain.Artifact{ArtifactID: id, ThreadID: "c2", ThreadTitle: "Edits", MessageID: "a-edit", ToolCallID: "edit", Title: "Plan v2", SourceType: "markdown", CreatedAt: "2026-03-02T00:00:00Z"}
	if got := listArtifacts(t, h, key, "", "").Artifacts; !reflect.DeepEqual(got, []domain.Artifact{latest}) {
		t.Fatalf("artifacts after the revision = %+v", got)
	}
	if got := chatVersions(t, h, key, "c1"); !reflect.DeepEqual(got, []chatVersion{{MessageID: "a-plan", ToolCallID: "plan", ArtifactID: id, Latest: &latest}}) {
		t.Fatalf("the first chat's versions = %+v", got)
	}
	if got := chatVersions(t, h, key, "c2"); !reflect.DeepEqual(got, []chatVersion{{MessageID: "a-edit", ToolCallID: "edit", ArtifactID: id}}) {
		t.Fatalf("the revising chat's versions = %+v", got)
	}
	if one := opened(t, openArtifactByID(h, key, id)); one.Arguments != revision || !reflect.DeepEqual(one.Artifact, latest) || traffic.chatReads.Load() != 0 {
		t.Fatalf("opened %+v after %d chat reads", one, traffic.chatReads.Load())
	}

	if err := h.store.RemoveRow(ctx, p, key, "chat", "c2"); err != nil {
		t.Fatal(err)
	}
	if got := listArtifacts(t, h, key, "", "").Artifacts; !reflect.DeepEqual(got, first) {
		t.Fatalf("after deleting the revising chat, artifacts = %+v, want %+v", got, first)
	}
	if err := h.store.RemoveRow(ctx, p, key, "chat", "c1"); err != nil {
		t.Fatal(err)
	}
	if got := listArtifacts(t, h, key, "", "").Artifacts; len(got) != 0 {
		t.Fatalf("after deleting every chat with a version, artifacts = %+v", got)
	}
	if w := openArtifactByID(h, key, id); w.Code != http.StatusNotFound {
		t.Fatalf("opening an artifact no chat holds: HTTP %d %s", w.Code, w.Body)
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

// A chat stored before its artifacts were kept apart opens a version from
// the chat until a listing indexes it, which reads it once: the listings and
// opens after it read no chat, nor one sealed to another key, which shows
// no artifacts.
func TestAChatStoredBeforeArtifactsWereKeptIsIndexedOnce(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	report := markdownArtifact("Report")
	sealedChat(t, rows, key, drawnChat("c1", "Research", drawing{"2026-03-02T00:00:00Z", "report", report}), time.Now())
	sealedChat(t, rows, randomKey(), drawnChat("locked", "Locked", drawing{"2026-03-03T00:00:00Z", "secret", markdownArtifact("Secret")}), time.Now())
	traffic := watchStorage(rows)

	before := opened(t, openArtifact(h, key, "c1", "report"))
	want := domain.Artifact{ArtifactID: before.Artifact.ArtifactID, ThreadID: "c1", ThreadTitle: "Research", MessageID: "a-report", ToolCallID: "report", Title: "Report", SourceType: "markdown", CreatedAt: "2026-03-02T00:00:00Z"}
	if before.Arguments != report || want.ArtifactID == "" || !reflect.DeepEqual(before.Artifact, want) || traffic.chatReads.Load() != 1 {
		t.Fatalf("opening before any listing: %+v after %d reads", before, traffic.chatReads.Load())
	}
	if got := listArtifacts(t, h, key, "", ""); !reflect.DeepEqual(got.Artifacts, []domain.Artifact{want}) || got.Indexing || traffic.chatReads.Load() != 3 {
		t.Fatalf("first listing = %+v after %d reads", got, traffic.chatReads.Load())
	}
	listArtifacts(t, h, key, "", "")
	if one := opened(t, openArtifactByID(h, key, want.ArtifactID)); one.Arguments != report || traffic.chatReads.Load() != 3 {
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
	save := savedChats(t, h, key)
	save(drawnChat("c1", "Chat", drawing{"2026-03-02T00:00:00Z", "plan", markdownArtifact("Plan")}), nil, "")
	save(drawnChat("c2", "Other", drawing{"2026-03-03T00:00:00Z", "other", markdownArtifact("Other")}), nil, "")
	traffic := watchStorage(rows)
	got := listArtifacts(t, h, key, "", "")
	if len(got.Artifacts) != 2 || got.Artifacts[1].ToolCallID != "plan" || got.Indexing || traffic.chatReads.Load() != 1 {
		t.Fatalf("listing after a failed write = %+v after %d reads", got, traffic.chatReads.Load())
	}
}

// artifactModel answers a chat's model turns as a script does: by the
// marker in the run's question, and by the result the model last read.
type artifactModel struct {
	mu       sync.Mutex
	bodies   map[string][]api.Object // the requests each marker's run sent
	artifact string                  // the artifact find_artifacts last named
}

func (m *artifactModel) serve(w http.ResponseWriter, r *http.Request) {
	var body api.Object
	json.NewDecoder(r.Body).Decode(&body)
	messages := api.Arr(body["messages"])
	marker := ""
	for i := len(messages) - 1; i >= 0 && marker == ""; i-- {
		for _, candidate := range []string{"DRAW", "REVISE", "AGAIN", "FIND"} {
			if message := api.Obj(messages[i]); api.Str(message["role"]) == "user" && strings.Contains(fmt.Sprint(message["content"]), candidate) {
				marker = candidate
			}
		}
	}
	last := api.Obj(messages[len(messages)-1])
	read := ""
	if api.Str(last["role"]) == "tool" {
		read = api.Str(last["content"])
	}
	m.mu.Lock()
	m.bodies[marker] = append(m.bodies[marker], body)
	answer := "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\n"
	switch {
	case marker == "DRAW" && read == "":
		answer = toolCallChunk(0, "draw", domain.ArtifactWidget, markdownArtifact("Plan"))
	case marker == "REVISE" && read == "":
		answer = toolCallChunk(0, "find", "find_artifacts", `{"query":"plan"}`)
	case marker == "FIND" && read == "":
		answer = toolCallChunk(0, "find", "find_artifacts", `{"query":"garden"}`)
	case marker == "REVISE" && strings.Contains(read, `"artifacts"`):
		var found struct {
			Artifacts []struct {
				ArtifactID string `json:"artifactId"`
			} `json:"artifacts"`
		}
		json.Unmarshal([]byte(read), &found)
		if len(found.Artifacts) > 0 {
			m.artifact = found.Artifacts[0].ArtifactID
		}
		answer = toolCallChunk(0, "read", "read_artifact", `{"artifactId":"`+m.artifact+`"}`)
	case marker == "REVISE" && strings.Contains(read, `"source"`):
		answer = toolCallChunk(0, "stray", domain.ArtifactWidget, revisedArtifact("Plan v2", "ffffffffffffffff"))
	case marker == "REVISE" && strings.Contains(read, "No artifact"):
		answer = toolCallChunk(0, "revise", domain.ArtifactWidget, revisedArtifact("Plan v2", m.artifact))
	}
	m.mu.Unlock()
	io.WriteString(w, answer+"data: [DONE]\n\n")
}

// A model in one chat finds an artifact another chat drew, reads it and
// revises it, after being refused a revision of an artifact the user does
// not hold. The artifact then shows the revision, and the first chat's
// model is told, on its next turn, that its artifact changed elsewhere.
// The revising chat, waiting for its title, is untitled until it is named.
func TestAModelRevisesAnArtifactAnotherChatDrew(t *testing.T) {
	model := &artifactModel{bodies: map[string][]api.Object{}}
	h, _, key := testChatHarness(t, model.serve)
	keptAtControlplane(h)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}
	turn := func(thread, marker string) []event {
		t.Helper()
		in := sendInput(key)
		in["threadId"], in["content"], in["widgets"] = thread, marker, []any{domain.ArtifactWidget}
		return finishedRun(t, h, "/v1/threads/turn", in)
	}
	first, second := domain.RowID(), domain.RowID()
	drawn := toolResult(turn(first, "DRAW"), "draw")
	listed := listArtifacts(t, h, key, "", "").Artifacts
	if len(listed) != 1 || !reflect.DeepEqual(drawn, api.Object{"artifactId": listed[0].ArtifactID}) {
		t.Fatalf("a drawing answered %v, and the artifacts are %+v", drawn, listed)
	}
	id := listed[0].ArtifactID

	revising := turn(second, "REVISE")
	tools := fmt.Sprint(model.bodies["REVISE"][0]["tools"])
	if !strings.Contains(tools, "find_artifacts") || !strings.Contains(tools, "read_artifact") {
		t.Fatalf("a stored chat's run was not offered the artifact tools: %s", tools)
	}
	if refused := toolResult(revising, "stray"); refused["status"] != "error" {
		t.Fatalf("a revision of an artifact the user does not hold answered %v", refused)
	}
	if got := toolResult(revising, "revise"); !reflect.DeepEqual(got, api.Object{"artifactId": id}) {
		t.Fatalf("the revision answered %v", got)
	}
	listed = listArtifacts(t, h, key, "", "").Artifacts
	if len(listed) != 1 || listed[0].ArtifactID != id || listed[0].ThreadID != second || listed[0].Title != "Plan v2" || listed[0].ThreadTitle != "" {
		t.Fatalf("after the revision in a chat waiting for its title, artifacts = %+v", listed)
	}

	toldChanged := func(want string) {
		t.Helper()
		turn(first, "AGAIN")
		runs := model.bodies["AGAIN"]
		if messages := api.Raw(runs[len(runs)-1]["messages"]); !strings.Contains(string(messages), string(api.Raw(want))) {
			t.Fatalf("the first chat's model was not told its artifact changed: %s", messages)
		}
	}
	toldChanged(fmt.Sprintf(artifactChangedUntitledNote, id))
	if w := postRoute(h, "/v1/threads/update", api.Object{"key": keyBase64(key), "id": second, "title": "Edits"}, "alice"); w.Code != 200 {
		t.Fatalf("renaming the revising chat: HTTP %d %s", w.Code, w.Body)
	}
	toldChanged(fmt.Sprintf(artifactChangedNote, id, "Edits"))
}

// artifactChangedNote is what a model reads of an artifact its chat drew
// that another chat changed since, and artifactChangedUntitledNote that
// for another chat with no title.
const (
	artifactChangedNote         = "[rendered for the user as artifact %s, which has since been changed in another chat (%q): call read_artifact before you revise it]"
	artifactChangedUntitledNote = "[rendered for the user as artifact %s, which has since been changed in another chat: call read_artifact before you revise it]"
)

// Finding artifacts finds those of a chat stored before artifacts were kept
// apart, which it indexes first.
func TestFindingArtifactsIndexesTheChatsStoredBefore(t *testing.T) {
	model := &artifactModel{bodies: map[string][]api.Object{}}
	h, rows, key := testChatHarness(t, model.serve)
	keptAtControlplane(h)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}
	sealedChat(t, rows, key, drawnChat("old", "Garden", drawing{"2026-03-02T00:00:00Z", "plan", markdownArtifact("Garden plan")}), time.Now())
	in := sendInput(key)
	in["content"], in["widgets"] = "FIND", []any{domain.ArtifactWidget}
	found := toolResult(finishedRun(t, h, "/v1/threads/turn", in), "find")
	artifacts := api.Arr(found["artifacts"])
	if len(artifacts) != 1 || api.Obj(artifacts[0])["title"] != "Garden plan" || api.Obj(artifacts[0])["chat"] != "Garden" {
		t.Fatalf("finding artifacts answered %v", found)
	}
}
