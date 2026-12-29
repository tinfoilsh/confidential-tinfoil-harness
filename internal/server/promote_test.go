package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// Let a second client commit after the first has read an empty row.
type pausedProjectWrite struct {
	store.RowStore
	paused atomic.Bool
	ready  chan struct{}
	resume chan struct{}
}

func (s *pausedProjectWrite) Push(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope string, row *domain.StoredRow, nonce string) (string, error) {
	if scope == "project_document" && s.paused.CompareAndSwap(false, true) {
		close(s.ready)
		<-s.resume
	}
	return s.RowStore.Push(ctx, p, key, scope, row, nonce)
}

func TestPromoteBunkerExportAndArtifactIntoProject(t *testing.T) {
	h, _, key, stub, model := fileHarness(t)
	keptAtControlplane(h)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}
	p := &auth.Principal{ID: "alice"}

	// Create a project for Alice.
	createProj := postRoute(h, "/v1/projects/create", api.Object{"key": keyBase64(key), "name": "Research"}, "alice")
	if createProj.Code != http.StatusOK {
		t.Fatalf("create project: HTTP %d %s", createProj.Code, createProj.Body.String())
	}
	projectID := api.Str(api.Obj(api.Parsed(createProj.Body.Bytes()))["id"])

	// Run a Bunker chat in the project that exports a CSV and a Parquet file, and publishes a Markdown artifact.
	csvData := []byte("quarter,revenue\nQ4,12000000\n")
	parquetData := append(append([]byte("PAR1"), bytes.Repeat([]byte("a"), 32)...), []byte("PAR1")...)
	reportMD := "# Executive Summary\n\nRevenue reached $12M in Q4.\n"
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		if c.Script == "build" {
			_ = stub.Put(c.Account, c.ChatID, "out/revenue.csv", csvData, nil)
			_ = stub.Put(c.Account, c.ChatID, "out/metrics.parquet", parquetData, nil)
			_ = stub.Put(c.Account, c.ChatID, "report.md", []byte(reportMD), nil)
		}
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	model.next(
		remoteBashCall(0, "gen", "build", "Generating outputs") +
			exportCall(1, "exp-csv", "out/revenue.csv") +
			exportCall(2, "exp-pq", "out/metrics.parquet") +
			publishArtifactCall(3, "pub-md", api.Object{
				"path":    "report.md",
				"title":   "Q4 Summary",
				"kind":    "markdown",
				"summary": "Publishing Q4 summary",
			}),
	)
	in := bunkerTurn(key)
	in["projectId"] = projectID
	in["widgets"] = []any{domain.ArtifactWidget}
	chatID := api.Str(in["threadId"])
	events := finishedRun(t, h, "/v1/threads/turn", in)

	var csvAttID, pqAttID, artifactID string
	var drawing domain.ProjectDocumentSource
	for _, e := range events {
		if e.Type == "TOOL_CALL_START" && e.ToolName == domain.ArtifactWidget {
			drawing = domain.ProjectDocumentSource{ThreadID: chatID, MessageID: e.ParentID, ToolCallID: e.ToolCallID}
		}
		if e.Type != "TOOL_CALL_RESULT" {
			continue
		}
		switch e.ToolCallID {
		case "exp-csv":
			csvAttID = api.Str(api.Obj(api.Parsed(e.Content))["attachmentId"])
		case "exp-pq":
			pqAttID = api.Str(api.Obj(api.Parsed(e.Content))["attachmentId"])
		case "pub-md":
			artifactID = api.Str(api.Obj(api.Parsed(e.Content))["artifactId"])
		}
	}
	if csvAttID == "" || pqAttID == "" || !domain.IsArtifactID(artifactID) {
		t.Fatalf("missing exported ids: csv=%q pq=%q artifact=%q", csvAttID, pqAttID, artifactID)
	}

	// Promote exported CSV into project files.
	w := postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":          keyBase64(key),
		"projectId":    projectID,
		"threadId":     chatID,
		"attachmentId": csvAttID,
	}, "alice")
	if w.Code != http.StatusOK {
		t.Fatalf("promote csv: HTTP %d %s", w.Code, w.Body.String())
	}
	var csvDoc domain.DocumentView
	if err := json.Unmarshal(w.Body.Bytes(), &csvDoc); err != nil {
		t.Fatal(err)
	}
	if csvDoc.Filename != "revenue.csv" || !csvDoc.HasFile || csvDoc.SizeBytes != len(csvData) || csvDoc.Content != string(csvData) {
		t.Fatalf("unexpected promoted csv document: %+v", csvDoc)
	}
	dl := postRoute(h, "/v1/projects/documents/download", api.Object{"key": keyBase64(key), "projectId": projectID, "documentId": csvDoc.ID}, "alice")
	if dl.Code != http.StatusOK || !bytes.Equal(dl.Body.Bytes(), csvData) {
		t.Fatalf("downloaded promoted csv mismatch: HTTP %d %q", dl.Code, dl.Body.String())
	}

	// Promote exported binary Parquet data file into project files.
	w = postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":          keyBase64(key),
		"projectId":    projectID,
		"threadId":     chatID,
		"attachmentId": pqAttID,
	}, "alice")
	if w.Code != http.StatusOK {
		t.Fatalf("promote parquet: HTTP %d %s", w.Code, w.Body.String())
	}
	var pqDoc domain.DocumentView
	if err := json.Unmarshal(w.Body.Bytes(), &pqDoc); err != nil {
		t.Fatal(err)
	}
	if pqDoc.Filename != "metrics.parquet" || !pqDoc.HasFile || pqDoc.HasText || pqDoc.SizeBytes != len(parquetData) {
		t.Fatalf("unexpected promoted parquet document: %+v", pqDoc)
	}

	// Promote published Markdown artifact by artifactId.
	paused := &pausedProjectWrite{RowStore: h.store.Rows, ready: make(chan struct{}), resume: make(chan struct{})}
	h.store.Rows = paused
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		first <- postRoute(h, "/v1/projects/documents/promote", api.Object{
			"key": keyBase64(key), "projectId": projectID, "artifactId": artifactID,
		}, "alice")
	}()
	select {
	case <-paused.ready:
	case early := <-first:
		t.Fatalf("promotion finished before the write: HTTP %d %s", early.Code, early.Body.String())
	}
	drawn := api.Object{
		"key": keyBase64(key), "projectId": projectID, "threadId": chatID,
		"messageId": drawing.MessageID, "toolCallId": drawing.ToolCallID,
	}
	winner := postRoute(h, "/v1/projects/documents/promote", drawn, "alice")
	close(paused.resume)
	w = <-first
	h.store.Rows = paused.RowStore
	if w.Code != http.StatusOK {
		t.Fatalf("promote artifact: HTTP %d %s", w.Code, w.Body.String())
	}
	retry := postRoute(h, "/v1/projects/documents/promote", drawn, "alice")
	if winner.Code != http.StatusOK || retry.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), winner.Body.Bytes()) || !bytes.Equal(w.Body.Bytes(), retry.Body.Bytes()) {
		t.Fatalf("concurrent promotion or retry changed the saved file: %s, %s, %s", w.Body, winner.Body, retry.Body)
	}
	var artDoc domain.DocumentView
	if err := json.Unmarshal(w.Body.Bytes(), &artDoc); err != nil {
		t.Fatal(err)
	}
	if artDoc.Filename != "Q4 Summary.md" || !artDoc.HasFile || artDoc.Content != reportMD {
		t.Fatalf("unexpected promoted artifact document: %+v", artDoc)
	}
	if csvDoc.PromotedFrom == nil || *csvDoc.PromotedFrom != (domain.ProjectDocumentSource{ThreadID: chatID, AttachmentID: csvAttID}) {
		t.Fatalf("missing attachment source: %+v", csvDoc.PromotedFrom)
	}
	if drawing.MessageID == "" || drawing.ToolCallID == "" || artDoc.PromotedFrom == nil || *artDoc.PromotedFrom != drawing {
		t.Fatalf("wrong drawing for latest artifact: %+v, want %+v", artDoc.PromotedFrom, drawing)
	}

	// Replace the promoted CSV document using documentId + filename override.
	w = postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":        keyBase64(key),
		"projectId":  projectID,
		"documentId": csvDoc.ID,
		"filename":   "summary-v2.md",
		"artifactId": artifactID,
	}, "alice")
	if w.Code != http.StatusOK {
		t.Fatalf("replace document via promote: HTTP %d %s", w.Code, w.Body.String())
	}
	var replaced domain.DocumentView
	if err := json.Unmarshal(w.Body.Bytes(), &replaced); err != nil {
		t.Fatal(err)
	}
	if replaced.ID != csvDoc.ID || replaced.Filename != "summary-v2.md" || replaced.Content != reportMD {
		t.Fatalf("unexpected replaced document: %+v", replaced)
	}
	metadata := postRoute(h, "/v1/projects/get", api.Object{"key": keyBase64(key), "id": projectID, "metadataOnly": true}, "alice")
	var project struct {
		Documents []domain.DocumentView `json:"documents"`
	}
	if err := json.Unmarshal(metadata.Body.Bytes(), &project); err != nil {
		t.Fatal(err)
	}
	sources := make(map[string]domain.ProjectDocumentSource)
	for _, doc := range project.Documents {
		if doc.PromotedFrom != nil {
			sources[doc.ID] = *doc.PromotedFrom
		}
	}
	parquet := domain.ProjectDocumentSource{ThreadID: chatID, AttachmentID: pqAttID}
	if len(project.Documents) != 3 || sources[csvDoc.ID] != drawing || sources[artDoc.ID] != drawing || sources[pqDoc.ID] != parquet {
		t.Fatalf("incorrect sources after replacement: %+v", sources)
	}

	// Verify a fresh chat in the project can mount the promoted files under /workspace/project.
	stub.Answer = func(_ context.Context, _ bunkerstub.Command) (bunker.Result, error) {
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	model.next(projectBashCall("check", "ls /workspace/project", "Checking promoted files", "summary-v2.md", "metrics.parquet", "Q4 Summary.md"))
	in2 := bunkerTurn(key)
	in2["projectId"] = projectID
	finishedRun(t, h, "/v1/threads/turn", in2)
	calls := stub.CallsOf("RunCommand")
	mounted := stub.MountedFiles(p.ID, calls[len(calls)-1].Mounts)
	if string(mounted["summary-v2.md"]) != reportMD || !bytes.Equal(mounted["metrics.parquet"], parquetData) || string(mounted["Q4 Summary.md"]) != reportMD {
		t.Fatalf("fresh chat did not mount promoted project files: %v", mounted)
	}
	csv := api.Object{"key": keyBase64(key), "projectId": projectID, "threadId": chatID, "attachmentId": csvAttID}
	again := postRoute(h, "/v1/projects/documents/promote", csv, "alice")
	var restored domain.DocumentView
	if err := json.Unmarshal(again.Body.Bytes(), &restored); err != nil || restored.ID == csvDoc.ID || restored.Content != string(csvData) {
		t.Fatalf("re-adding the attachment after replacement: %s", again.Body)
	}
	if got := postRoute(h, "/v1/projects/documents/promote", csv, "alice"); !bytes.Equal(got.Body.Bytes(), again.Body.Bytes()) {
		t.Fatalf("retry did not recognize the saved attachment: %s", got.Body)
	}
	if deleted := postRoute(h, "/v1/projects/documents/delete", api.Object{"key": keyBase64(key), "projectId": projectID, "documentId": restored.ID}, "alice"); deleted.Code != http.StatusOK {
		t.Fatalf("delete: %s", deleted.Body)
	}
	csv["filename"] = "new.csv"
	if got := postRoute(h, "/v1/projects/documents/promote", csv, "alice"); api.Str(api.Obj(api.Parsed(got.Body.Bytes()))["filename"]) != "new.csv" {
		t.Fatalf("a deleted file prevented a new save: %s", got.Body)
	}
	if deleted := postRoute(h, "/v1/projects/documents/delete", api.Object{"key": keyBase64(key), "projectId": projectID, "documentId": artDoc.ID}, "alice"); deleted.Code != http.StatusOK {
		t.Fatalf("delete original drawing: %s", deleted.Body)
	}
	if got := postRoute(h, "/v1/projects/documents/promote", drawn, "alice"); api.Str(api.Obj(api.Parsed(got.Body.Bytes()))["id"]) != replaced.ID {
		t.Fatalf("failed to recognize the drawing held under a different document ID: %s", got.Body)
	}
}

func TestPromoteRefusesInvalidSourcesAndRespectsSessionFeature(t *testing.T) {
	h, _, key, _, _ := fileHarness(t)
	keptAtControlplane(h)
	p := &auth.Principal{ID: "alice"}

	// Feature flag is true for signed-in callers and false for anonymous callers.
	var signedIn, anon struct {
		Features map[string]bool `json:"features"`
	}
	if err := json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes(), &signedIn); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "").Body.Bytes(), &anon); err != nil {
		t.Fatal(err)
	}
	if !signedIn.Features["projectDocumentPromote"] || anon.Features["projectDocumentPromote"] {
		t.Fatalf("projectDocumentPromote feature flags: signedIn=%v anon=%v", signedIn.Features["projectDocumentPromote"], anon.Features["projectDocumentPromote"])
	}

	createProj := postRoute(h, "/v1/projects/create", api.Object{"key": keyBase64(key), "name": "Ops"}, "alice")
	projectID := api.Str(api.Obj(api.Parsed(createProj.Body.Bytes()))["id"])

	// Seed a stored chat containing a URL artifact and a code artifact.
	urlArgs := string(api.Raw(api.Object{
		"title":  "Docs",
		"source": api.Object{"type": "url", "url": "https://docs.tinfoil.sh"},
	}))
	codeArgs := string(api.Raw(api.Object{
		"title":  "Parser",
		"source": api.Object{"type": "code", "language": "python", "filename": "parse.py", "code": "print('hi')\n"},
	}))
	chatRow := domain.Thread{
		ID: "chat-art", Title: "Artifacts", TitleState: "manual", Model: "gpt-oss-120b",
		CreatedAt: "2026-01-01T00:00:00Z", UpdatedAt: "2026-01-01T00:00:00Z",
		Messages: []domain.Message{
			{ID: "u1", Role: "user", Content: "draw", CreatedAt: "2026-01-01T00:00:00Z"},
			{ID: "a1", Role: "assistant", Content: "done", CreatedAt: "2026-01-01T00:00:01Z", Timeline: []domain.Block{
				{Type: "tool_call", ToolCallID: "call-url", Name: domain.ArtifactWidget, Arguments: urlArgs, Complete: true},
				{Type: "tool_call", ToolCallID: "call-code", Name: domain.ArtifactWidget, Arguments: codeArgs, Complete: true},
			}},
		},
	}
	if err := h.store.SaveThread(context.Background(), p, key, &domain.ThreadRow{Thread: chatRow}); err != nil {
		t.Fatal(err)
	}

	// Promoting a drawn code artifact by (threadId, messageId, toolCallId) succeeds with its code filename.
	ok := postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":        keyBase64(key),
		"projectId":  projectID,
		"threadId":   "chat-art",
		"messageId":  "a1",
		"toolCallId": "call-code",
	}, "alice")
	if ok.Code != http.StatusOK {
		t.Fatalf("promote drawn code artifact: HTTP %d %s", ok.Code, ok.Body.String())
	}
	var codeDoc domain.DocumentView
	if err := json.Unmarshal(ok.Body.Bytes(), &codeDoc); err != nil {
		t.Fatal(err)
	}
	if codeDoc.Filename != "parse.py" || codeDoc.Content != "print('hi')\n" {
		t.Fatalf("unexpected promoted code doc: %+v", codeDoc)
	}
	if codeDoc.PromotedFrom == nil || *codeDoc.PromotedFrom != (domain.ProjectDocumentSource{ThreadID: "chat-art", MessageID: "a1", ToolCallID: "call-code"}) {
		t.Fatalf("wrong drawing: %+v", codeDoc.PromotedFrom)
	}

	// URL artifact is refused with 415 ATTACHMENT_UNSUPPORTED.
	urlRes := postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":        keyBase64(key),
		"projectId":  projectID,
		"threadId":   "chat-art",
		"messageId":  "a1",
		"toolCallId": "call-url",
	}, "alice")
	if urlRes.Code != http.StatusUnsupportedMediaType || api.Str(api.Obj(api.Obj(api.Parsed(urlRes.Body.Bytes()))["error"])["code"]) != "ATTACHMENT_UNSUPPORTED" {
		t.Fatalf("expected 415 ATTACHMENT_UNSUPPORTED for URL artifact, got HTTP %d %s", urlRes.Code, urlRes.Body.String())
	}

	// Bad requests: missing source, conflicting source, traversal filename.
	for name, body := range map[string]api.Object{
		"missing source": {"key": keyBase64(key), "projectId": projectID},
		"both sources":   {"key": keyBase64(key), "projectId": projectID, "threadId": "chat-art", "attachmentId": "att-1", "artifactId": "0123456789abcdef"},
		"bad filename":   {"key": keyBase64(key), "projectId": projectID, "threadId": "chat-art", "messageId": "a1", "toolCallId": "call-code", "filename": "../escape.py"},
	} {
		w := postRoute(h, "/v1/projects/documents/promote", body, "alice")
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s: expected 400, got HTTP %d %s", name, w.Code, w.Body.String())
		}
	}

	// Anonymous caller is refused with 401.
	anonRes := postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":        keyBase64(key),
		"projectId":  projectID,
		"threadId":   "chat-art",
		"messageId":  "a1",
		"toolCallId": "call-code",
	}, "")
	if anonRes.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous promote: expected 401, got HTTP %d %s", anonRes.Code, anonRes.Body.String())
	}

	// Wrong content key is refused with 409 KEY_MISMATCH.
	wrongKey := key
	wrongKey[0] ^= 0xff
	wrongRes := postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":        keyBase64(wrongKey),
		"projectId":  projectID,
		"threadId":   "chat-art",
		"messageId":  "a1",
		"toolCallId": "call-code",
	}, "alice")
	if wrongRes.Code != http.StatusConflict || !strings.Contains(wrongRes.Body.String(), "KEY_MISMATCH") {
		t.Fatalf("wrong key promote: expected 409 KEY_MISMATCH, got HTTP %d %s", wrongRes.Code, wrongRes.Body.String())
	}

	// Missing project or attachment returns 404.
	missingProj := postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":        keyBase64(key),
		"projectId":  "no-such-project",
		"threadId":   "chat-art",
		"messageId":  "a1",
		"toolCallId": "call-code",
	}, "alice")
	if missingProj.Code != http.StatusNotFound {
		t.Fatalf("missing project promote: expected 404, got HTTP %d %s", missingProj.Code, missingProj.Body.String())
	}
	missingAttachment := postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":          keyBase64(key),
		"projectId":    projectID,
		"threadId":     "chat-art",
		"attachmentId": "no-such-attachment",
	}, "alice")
	if missingAttachment.Code != http.StatusNotFound || api.Str(api.Obj(api.Obj(api.Parsed(missingAttachment.Body.Bytes()))["error"])["code"]) != "THREAD_NOT_FOUND" {
		t.Fatalf("missing attachment promote: expected 404 THREAD_NOT_FOUND, got HTTP %d %s", missingAttachment.Code, missingAttachment.Body.String())
	}

	// Another user cannot open Alice's sealed project or chat rows (AAD binds owner).
	bobRes := postRoute(h, "/v1/projects/documents/promote", api.Object{
		"key":        keyBase64(key),
		"projectId":  projectID,
		"threadId":   "chat-art",
		"messageId":  "a1",
		"toolCallId": "call-code",
	}, "bob")
	if bobRes.Code == http.StatusOK {
		t.Fatalf("cross-user promote unexpectedly succeeded: %s", bobRes.Body.String())
	}
}
