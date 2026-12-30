package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
)

// fileHarness is a harness offering Bunkers whose model answers the turns
// a test queues, and whose router converts every document to "# Report".
func fileHarness(t *testing.T) (*harness, *memoryRows, auth.ContentKey, *bunkerstub.Stub, *modelTurns) {
	t.Helper()
	model := scripted(contentChunk("ok"))
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	h.models.Catalog.Get().Definition("kimi-k3")["multimodal"] = true
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"document":{"md_content":"# Report","pages":null},"status":"success"}`)
	}))
	t.Cleanup(router.Close)
	h.models.Services["router"] = &inference.Service{URL: router.URL, Client: &http.Client{Transport: &auth.CallerTransport{Inner: router.Client().Transport, UsageSecret: "test-usage-secret"}}}
	stub := useBunker(h)
	return h, rows, key, stub, model
}

// next has the model answer its next turns with these, then "done".
func (m *modelTurns) next(turns ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.turns = make([]string, len(m.bodies), len(m.bodies)+len(turns)+1)
	for i := range m.turns {
		m.turns[i] = contentChunk("ok")
	}
	m.turns = append(append(m.turns, turns...), contentChunk("done"))
}

// bunkerChatWith is a new chat, whose first turn sends the Bunker keys and
// whose first message attaches files, and the attachments it stored, by
// file name, in the order sent.
func bunkerChatWith(t *testing.T, h *harness, rows *memoryRows, key auth.ContentKey, files ...any) (string, []domain.Attachment) {
	t.Helper()
	in := bunkerTurn(key)
	if len(files) > 0 {
		in["attachments"] = files
	}
	finishedRun(t, h, "/v1/threads/turn", in)
	id := api.Str(in["threadId"])
	return id, storedChat(t, rows, key, id).Messages[0].Attachments
}

// bunkerTurnOf is a later turn of a chat that sends the Bunker keys.
func bunkerTurnOf(key auth.ContentKey, chat string) api.Object {
	in := bunkerTurn(key)
	in["threadId"] = chat
	return in
}

func exportCall(index int, id, path string) string {
	return toolCallChunk(index, id, "bunker_export", string(api.Raw(api.Object{"path": path, "summary": "Sharing the file"})))
}

func pngFile() []byte {
	var b bytes.Buffer
	png.Encode(&b, image.NewGray(image.Rect(0, 0, 8, 8)))
	return b.Bytes()
}

// putPaths are the names the stub's PutFile calls wrote, from the nth on.
func putPaths(stub *bunkerstub.Stub, n int) []string {
	var paths []string
	for _, c := range stub.CallsOf("PutFile")[n:] {
		paths = append(paths, c.Path)
	}
	slices.Sort(paths)
	return paths
}

func chatBashCall(index int, id, script, summary string, names ...string) string {
	return toolCallChunk(index, id, domain.RemoteBashTool, string(api.Raw(api.Object{
		"script": script, "summary": summary, "chatFiles": names,
	})))
}

func lastInputs(t *testing.T, stub *bunkerstub.Stub) map[string][]byte {
	t.Helper()
	calls := stub.CallsOf("RunCommand")
	if len(calls) == 0 {
		t.Fatal("expected a command to run")
	}
	return stub.MountedFiles(aliceAccount, calls[len(calls)-1].Mounts)
}

func TestChatInputsFetchOnlySelectedBlobsAndExpireAfterEdits(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	var reads atomic.Int32
	objects := http.NewServeMux()
	objects.HandleFunc("/"+testBucket+"/{key}", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			reads.Add(1)
		}
		rows.bk.Handle(w, r)
	})
	server := httptest.NewServer(objects)
	t.Cleanup(server.Close)
	h.store.Buckets = buckets.NewClient(server.URL, testBucket, nil)
	chat, attachments := bunkerChatWith(t, h, rows, key,
		uploaded(t, h, key, "report.pdf", []byte("%PDF-1.7 report"), nil),
		uploaded(t, h, key, "photo.png", pngFile(), nil),
		uploaded(t, h, key, "large.txt", []byte(largeText), nil))
	reads.Store(0)
	model.next(
		remoteBashCall(0, "empty", "pwd", "Checking directory"),
		chatBashCall(0, "unsafe", "true", "Checking paths", "large.txt", "../photo.png"),
		chatBashCall(0, "list", "cat /workspace/uploads/.files.jsonl", "Listing uploads", ".files.jsonl"),
	)
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	if reads.Load() != 0 || len(stub.CallsOf("RunCommand")) != 2 || len(stub.CallsOf("PutProjectFile")) != 1 {
		t.Fatalf("catalog and unrelated calls read %d blobs, operations: %v", reads.Load(), opsOf(stub))
	}
	catalog := string(lastInputs(t, stub)[".files.jsonl"])
	if strings.Count(catalog, "\n") != len(attachments) || !strings.Contains(catalog, `"textName":"report.pdf.md"`) ||
		strings.Contains(catalog, largeTail) || strings.Contains(catalog, attachments[0].EncryptionKey) {
		t.Fatal("expected a catalog of upload names without file contents or keys")
	}
	model.next(
		chatBashCall(0, "text", "cat /workspace/uploads/report.pdf.md", "Reading text", "report.pdf.md", "/workspace/uploads/report.pdf.md"),
		chatBashCall(0, "again", "wc /workspace/uploads/report.pdf.md", "Counting words", "report.pdf.md"),
	)
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	if got := lastInputs(t, stub); len(got) != 1 || string(got["report.pdf.md"]) != "# Report" || reads.Load() != 1 {
		t.Fatalf("two reads of Markdown fetched %d blobs, mounted %v", reads.Load(), slices.Collect(maps.Keys(got)))
	}
	model.next(viewImageCall(0, "photo", "/workspace/uploads/photo.png", "Inspecting photo"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	sent := model.sent()
	if reads.Load() != 2 || countSentImages(sent[len(sent)-1]) != 1 {
		t.Fatalf("direct image inspection fetched %d blobs in total and sent %d images", reads.Load(), countSentImages(sent[len(sent)-1]))
	}
	edit := bunkerTurnOf(key, chat)
	edit["kind"], edit["messageId"], edit["attachments"] = "edit", storedChat(t, rows, key, chat).Messages[0].ID, []any{}
	model.next(chatBashCall(0, "removed", "true", "Checking a removed upload", "report.pdf.md"))
	finishedRun(t, h, "/v1/threads/turn", edit)
	if !strings.Contains(readBy(t, model, "removed").Error, "chatFiles") || len(stub.ProjectVersions(aliceAccount, chat)) != 0 {
		t.Fatal("an edited-out upload remained available or cached")
	}
}

// The run's first Bunker call copies the chat's files into its directory
// before the command runs: a document as it was uploaded with its text
// beside it, a text file as itself, and an image as it was uploaded. A
// later run finds them there and copies nothing again; a file attached in
// a later turn arrives at that run's first call; and a file the model
// exported is never copied back in.
func TestTheChatsFilesAreInTheDirectoryWhenACommandRuns(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	pdf, notes, photo := []byte("%PDF-1.7 report"), []byte("buy milk\n"), pngFile()
	chat, stored := bunkerChatWith(t, h, rows, key, uploaded(t, h, key, "report.pdf", pdf, nil), uploaded(t, h, key, "notes.txt", notes, nil), uploaded(t, h, key, "photo.png", photo, nil))
	if calls := stub.Calls(); len(calls) != 0 {
		t.Fatalf("a turn without a Bunker call reached the Bunker: %v", opsOf(stub))
	}
	model.next(chatBashCall(0, "ls", "ls /workspace/uploads", "Listing the files", "report.pdf", "report.pdf.md", "notes.txt", "photo.png"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))

	files := lastInputs(t, stub)
	if len(stub.Files(aliceAccount, chat)) != 0 {
		t.Fatal("the writable directory contains copies of the uploads")
	}
	original := attachmentBytes(t, rows, domain.Attachment{ID: stored[2].Original.ID, EncryptionKey: stored[2].Original.EncryptionKey})
	if string(files["report.pdf"]) != string(pdf) || string(files["report.pdf.md"]) != "# Report" || string(files["notes.txt"]) != string(notes) || !bytes.Equal(files["photo.png"], original) || len(files) != 4 {
		t.Fatalf("the chat's directory holds %v", slices.Sorted(maps.Keys(files)))
	}
	ops := opsOf(stub)
	if i := slices.Index(ops, "RunCommand"); i < 0 || slices.Index(ops, "ProjectFiles") > i || slices.Index(ops[i:], "PutProjectFile") >= 0 {
		t.Fatalf("the files were not copied before the command ran: %v", ops)
	}
	if read := readBy(t, model, "ls"); read.ExitCode == nil || len(read.NotCopied) != 0 {
		t.Fatalf("the model read %+v", read)
	}

	stub.Put("alice", chat, "summary.csv", []byte("total\n19\n"), nil)
	puts := len(stub.CallsOf("PutProjectFile"))
	model.next(chatBashCall(0, "again", "ls /workspace/uploads", "Listing the files", "notes.txt"), exportCall(0, "out", "summary.csv"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	if got := lastInputs(t, stub); len(stub.CallsOf("PutProjectFile")) != puts || len(got) != 1 || !bytes.Equal(got["notes.txt"], notes) {
		t.Fatal("a later turn restaged files or mounted an unrequested input")
	}

	// The model replaces the export's file, which a copy back would undo.
	stub.Put("alice", chat, "summary.csv", []byte("changed\n"), nil)
	later := bunkerTurnOf(key, chat)
	later["attachments"] = []any{uploaded(t, h, key, "later.txt", []byte("one more\n"), nil)}
	model.next(chatBashCall(0, "later", "ls /workspace/uploads", "Listing the files", "later.txt"))
	finishedRun(t, h, "/v1/threads/turn", later)
	if got := lastInputs(t, stub); len(stub.CallsOf("PutProjectFile")) != puts+1 || len(got) != 1 || string(got["later.txt"]) != "one more\n" {
		t.Fatalf("the run with a new file mounted %v", got)
	}
	if files := stub.Files("alice", chat); len(files) != 1 || string(files["summary.csv"]) != "changed\n" {
		t.Fatalf("the chat's directory holds %q", files)
	}
}

// A document already in the directory whose text is not beside it has its
// text copied in, so the note's "Text also at" holds.
func TestADocumentsMissingTextIsCopiedIn(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	seedBunker(t, h, key, stub)
	pdf := []byte("%PDF-1.7 report")
	chat, _ := bunkerChatWith(t, h, rows, key, uploaded(t, h, key, "report.pdf", pdf, nil))
	stub.Put("alice", chat, "report.pdf", pdf, nil)
	model.next(chatBashCall(0, "ls", "cat /workspace/uploads/report.pdf.md", "Reading the text", "report.pdf.md"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	if got := lastInputs(t, stub); len(got) != 1 || string(got["report.pdf.md"]) != "# Report" || len(putPaths(stub, 0)) != 0 {
		t.Fatalf("the run mounted %v", got)
	}
}

// Files that share a name are copied in under names of their own, which
// the note gives the model as the copy has them: the first keeps the name,
// and a later one is named for its attachment id too. A name that would
// leave the directory or hide is made plain. A file the model wrote under
// a file's name is not replaced.
func TestFilesThatShareANameAreCopiedInUnderTheNamesTheNoteGives(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	seedBunker(t, h, key, stub)
	chat, stored := bunkerChatWith(t, h, rows, key, uploaded(t, h, key, "data.csv", []byte("a,b\n"), nil), uploaded(t, h, key, "data.csv", []byte("c,d\n"), nil), uploaded(t, h, key, ".env", []byte("X=1\n"), nil), uploaded(t, h, key, "mine.txt", []byte("theirs\n"), nil))
	stub.Put("alice", chat, "mine.txt", []byte("the model's own\n"), nil)
	second := stored[1].ID[:8] + "-data.csv"
	model.next(chatBashCall(0, "ls", "ls /workspace/uploads", "Listing the files", "data.csv", second, "_env", "mine.txt"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	files := lastInputs(t, stub)
	if string(files["data.csv"]) != "a,b\n" || string(files[second]) != "c,d\n" || string(files["_env"]) != "X=1\n" || string(files["mine.txt"]) != "theirs\n" || len(files) != 4 {
		t.Fatalf("the chat's directory holds %q", files)
	}
	if string(stub.Files(aliceAccount, chat)["mine.txt"]) != "the model's own\n" {
		t.Fatal("the chat's own file was overwritten")
	}
	prompt := string(api.Raw(model.sent()[len(model.sent())-1]["messages"]))
	for _, name := range []string{"data.csv", second, "_env", "mine.txt"} {
		if !strings.Contains(prompt, `Read-only upload: /workspace/uploads/`+name+`\n`) {
			t.Errorf("the note does not name %s:\n%s", name, prompt)
		}
	}
}

func TestAWorkingFileOfTheSameLengthDoesNotStandInForAnUpload(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	seedBunker(t, h, key, stub)
	chat, _ := bunkerChatWith(t, h, rows, key)
	const name = "totals.csv"
	const working = "total\n10\n"
	if err := stub.Put(aliceAccount, chat, name, []byte(working), nil); err != nil {
		t.Fatal(err)
	}
	later := bunkerTurnOf(key, chat)
	later["attachments"] = []any{uploaded(t, h, key, name, []byte("total\n99\n"), nil)}
	model.next(chatBashCall(0, "check", "ls /workspace/uploads", "Listing results", name))
	finishedRun(t, h, "/v1/threads/turn", later)
	if got := lastInputs(t, stub); string(got[name]) != "total\n99\n" || string(stub.Files(aliceAccount, chat)[name]) != working {
		t.Fatalf("the command must see the original and preserve the draft: %+v", got)
	}
}

func TestForkStagesOnlyTheUploadsAndExportsThroughTheSelectedReply(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	seedBunker(t, h, key, stub)
	const name = "totals.csv"
	chat, _ := bunkerChatWith(t, h, rows, key, uploaded(t, h, key, name, []byte("input"), nil))
	if err := stub.Put(aliceAccount, chat, "results/"+name, []byte("export"), nil); err != nil {
		t.Fatal(err)
	}
	model.next(exportCall(0, "deliver", "results/"+name))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	source := storedChat(t, rows, key, chat)
	reply := source.Messages[len(source.Messages)-1]
	if err := stub.Put(aliceAccount, chat, "later.txt", []byte("later"), nil); err != nil {
		t.Fatal(err)
	}
	model.next(exportCall(0, "later", "later.txt"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	stub.Set(bunkerstub.Unavailable)
	w := postRoute(h, "/v1/threads/fork", api.Object{"key": keyBase64(key), "threadId": chat, "messageId": reply.ID}, "alice")
	fork := api.Str(api.Obj(api.Parsed(w.Body.Bytes()))["id"])
	if w.Code != http.StatusOK || fork == "" {
		t.Fatalf("fork with Bunker offline: HTTP %d", w.Code)
	}
	cloned := storedChat(t, rows, key, fork)
	if cloned.RecordVersion != domain.ForkRecordVersion || source.RecordVersion != domain.RecordVersion {
		t.Fatalf("record versions: fork %d, source %d", cloned.RecordVersion, source.RecordVersion)
	}
	copied := cloned.Messages[len(cloned.Messages)-1]
	export := copied.Attachments[0]
	step := copied.Timeline[0]
	result := readCommandResult(t, string(step.Result))
	metadata := api.Obj(api.Parsed(step.Metadata))
	if export.ID == reply.Attachments[0].ID || result.AttachmentID != export.ID || api.Obj(metadata["attachment"])["id"] != export.ID {
		t.Fatalf("the fork's export references disagree: %+v, %+v", result, export)
	}
	stub.Set(bunkerstub.Ready)
	if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": chat}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("delete original: HTTP %d", w.Code)
	}
	model.next(chatBashCall(0, "ls", "ls /workspace/uploads", "Checking files", name))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, fork))
	staged := stub.Files(aliceAccount, fork)
	exportName := export.ID[:8] + "-" + name
	if len(staged) != 1 || string(lastInputs(t, stub)[name]) != "input" || string(staged[exportName]) != "export" {
		t.Fatalf("fork files: %q", staged)
	}
	sent := model.sent()
	prompt := string(api.Raw(sent[len(sent)-1]["messages"]))
	if !strings.Contains(prompt, exportName) || strings.Contains(prompt, "later.txt") {
		t.Fatal("the model did not get the fork's file names")
	}
}

// A file that cannot be read from storage is not copied, and the model is
// told which; the command still runs, and the other files are copied.
func TestAFileThatCannotBeCopiedIsNamedAndTheCommandRuns(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	chat, stored := bunkerChatWith(t, h, rows, key, uploaded(t, h, key, "report.pdf", []byte("%PDF-1.7 report"), nil), uploaded(t, h, key, "notes.txt", []byte("hi\n"), nil))
	// The uploaded file opens with another key; the text read from it, which
	// the prompt shows, is kept apart and still opens.
	item, _ := rows.bk.Item(stored[0].Original.ID)
	item.EncryptionKeys = [][]byte{bytes.Repeat([]byte{7}, 32)}
	rows.bk.Put(stored[0].Original.ID, item)
	model.next(chatBashCall(0, "ls", "ls", "Checking the original", "report.pdf"), chatBashCall(0, "again", "ls", "Listing the files", "notes.txt", "report.pdf.md"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	if read := readBy(t, model, "ls"); !strings.Contains(read.Error, "could not be read") || len(stub.CallsOf("RunCommand")) != 1 {
		t.Fatalf("the model read %+v", read)
	}
	if read := readBy(t, model, "again"); read.ExitCode == nil || len(read.NotCopied) != 0 {
		t.Fatalf("the next command read %+v", read)
	}
	if files := lastInputs(t, stub); string(files["notes.txt"]) != "hi\n" || string(files["report.pdf.md"]) != "# Report" || len(files) != 2 {
		t.Fatalf("the chat's directory holds %q", files)
	}
}

// A file the model exports is an attachment of its reply, which the client
// is sent as the call's result arrives and as the run finishes, and which
// the reply's view lists whenever the chat is loaded. It downloads through
// the attachment route with the content key alone, while the Bunker is
// down, as the file it was and as its text; a fork carries it, and deleting
// the chat removes it.
func TestAnExportedFileIsAttachedToTheReplyAndDownloads(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	// Rows kept as the store keeps them, so the control plane keeps the
	// attachments the chat names and drops them with it.
	keptAtControlplane(h)
	loaded := func(id string) domain.Thread {
		t.Helper()
		row, err := h.store.LoadThread(context.Background(), &auth.Principal{ID: "alice"}, key, id)
		if err != nil {
			t.Fatal(err)
		}
		return row.Thread
	}
	seedBunker(t, h, key, stub)
	first := bunkerTurn(key)
	finishedRun(t, h, "/v1/threads/turn", first)
	chat := api.Str(first["threadId"])
	chart, table := pngFile(), []byte("region,total\nnorth,12\n")
	stub.Put("alice", chat, "out/chart.png", chart, nil)
	stub.Put("alice", chat, "summary.csv", table, nil)
	blob := []byte{0, 1, 2, 0xff}
	stub.Put("alice", chat, "model.bin", blob, nil)
	dir, _ := bunker.ChatDir(chat)
	model.next(exportCall(0, "chart", "out/chart.png")+exportCall(1, "table", dir+"/summary.csv")+exportCall(2, "blob", "model.bin"), "")
	events := finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	stub.Set(bunkerstub.Unavailable)

	kept := loaded(chat)
	reply := kept.Messages[len(kept.Messages)-1]
	if reply.Role != "assistant" || len(reply.Attachments) != 3 {
		t.Fatalf("the reply carries %+v", reply.Attachments)
	}
	var window struct {
		Messages []domain.MessageView `json:"messages"`
	}
	json.Unmarshal(postRoute(h, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": chat}, "alice").Body.Bytes(), &window)
	if len(window.Messages) == 0 {
		t.Fatal("the chat could not be loaded")
	}
	shown := window.Messages[len(window.Messages)-1]
	var finished struct {
		Messages []domain.CommittedReply `json:"messages"`
	}
	json.Unmarshal(events[len(events)-1].Metadata, &finished)
	if len(finished.Messages) != 1 || finished.Messages[0].ID != shown.ID {
		t.Fatalf("the run finished with %s", events[len(events)-1].Metadata)
	}
	// An image's content is its copy for display, a JPEG, as an upload's
	// is; a text file's is its text.
	for _, tc := range []struct {
		call, name, kind, mimeType string
		data                       []byte
		content                    func([]byte) bool
	}{
		{"chart", "chart.png", "image", "image/png", chart, func(b []byte) bool { return bytes.HasPrefix(b, []byte{0xff, 0xd8}) }},
		{"table", "summary.csv", "document", "text/csv; charset=utf-8", table, func(b []byte) bool { return bytes.Equal(b, table) }},
		// A file that is not text reads as a note that it is a file.
		{"blob", "model.bin", "document", "application/octet-stream", blob, func(b []byte) bool {
			return string(b) == "[model.bin, a file from the chat's Tinfoil Bunker. Download the original file to open it.]"
		}},
	} {
		read := readBy(t, model, tc.call)
		if read.FileName != tc.name || read.Size == nil || *read.Size != int64(len(tc.data)) || read.AttachmentID == "" {
			t.Fatalf("the model read %s's export as %+v", tc.name, read)
		}
		var live struct {
			Attachment domain.AttachmentView `json:"attachment"`
		}
		for _, e := range events {
			if e.Type == "TOOL_CALL_RESULT" && e.ToolCallID == tc.call {
				json.Unmarshal(e.Metadata, &live)
			}
		}
		if sent := sentTo(t, events, tc.call); sent.AttachmentID != read.AttachmentID || live.Attachment.ID != read.AttachmentID || live.Attachment.FileName != tc.name || live.Attachment.MimeType != tc.mimeType || live.Attachment.Kind != tc.kind || !live.Attachment.HasOriginal || (tc.kind == "image") != (live.Attachment.Thumbnail != "") {
			t.Fatalf("the client was sent %s's export as %+v with %+v", tc.name, sent, live.Attachment)
		}
		listed := func(views []domain.AttachmentView) bool {
			return slices.ContainsFunc(views, func(a domain.AttachmentView) bool {
				return a.ID == read.AttachmentID && a.Kind == tc.kind && a.FileName == tc.name && a.MimeType == tc.mimeType && a.Size != nil && *a.Size == int64(len(tc.data)) && a.HasOriginal
			})
		}
		if !listed(shown.Attachments) || shown.Role != "assistant" {
			t.Fatalf("the loaded reply lists %+v", shown.Attachments)
		}
		if !listed(finished.Messages[0].Attachments) {
			t.Fatalf("the finished run lists %+v", finished.Messages[0].Attachments)
		}
		w := postRoute(h, "/v1/attachments/get", api.Object{"key": keyBase64(key), "id": read.AttachmentID, "threadId": chat, "original": true}, "alice")
		if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), tc.data) {
			t.Fatalf("%s downloads as HTTP %d %q", tc.name, w.Code, w.Body.String())
		}
		w = postRoute(h, "/v1/attachments/get", api.Object{"key": keyBase64(key), "id": read.AttachmentID, "threadId": chat}, "alice")
		if w.Code != http.StatusOK || !tc.content(w.Body.Bytes()) {
			t.Fatalf("%s's content downloads as HTTP %d %.40q", tc.name, w.Code, w.Body.String())
		}
	}

	w := postRoute(h, "/v1/threads/fork", api.Object{"key": keyBase64(key), "threadId": chat, "messageId": reply.ID}, "alice")
	fork := api.Str(api.Obj(api.Parsed(w.Body.Bytes()))["id"])
	if w.Code != http.StatusOK || fork == "" {
		t.Fatalf("fork: HTTP %d %s", w.Code, w.Body.String())
	}
	forked := loaded(fork)
	copied := forked.Messages[len(forked.Messages)-1].Attachments
	if len(copied) != 3 || copied[0].Original == nil || copied[0].Original.StorageThreadID != fork {
		t.Fatalf("the fork's reply carries %+v", copied)
	}
	if w := postRoute(h, "/v1/attachments/get", api.Object{"key": keyBase64(key), "id": copied[0].ID, "threadId": fork, "original": true}, "alice"); w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), chart) {
		t.Fatalf("the fork's copy downloads as HTTP %d %q", w.Code, w.Body.String())
	}

	stub.Set(bunkerstub.Ready)
	if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": chat}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("delete: HTTP %d %s", w.Code, w.Body.String())
	}
	for _, a := range reply.Attachments {
		if under := rows.indexedUnder(a.Original.ID); under != "" {
			t.Errorf("the deleted chat's export %s is still kept under %s", a.FileName, under)
		}
	}
	// A later turn of the fork reads the chat as before, but not the
	// reply's files, which the model made and read when it exported them.
	model.next()
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, fork))
	sent := model.sent()
	later := string(api.Raw(sent[len(sent)-1]["messages"]))
	if strings.Contains(later, "north,12") || strings.Contains(later, "image_url") || strings.Contains(later, "Read-only upload:") {
		t.Fatalf("a later turn read the reply's exported files: %s", later)
	}
}

func projectBashCall(id, script, summary string, files ...string) string {
	return toolCallChunk(0, id, "remote_bash", string(api.Raw(api.Object{"script": script, "summary": summary, "projectFiles": files})))
}

func TestProjectFilesLoadOnlyTheRequestedRepresentations(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	p := &auth.Principal{ID: "alice"}
	const project = "library"
	rows.rows[rowMapKey(p, "project", project)] = domain.StoredRow{ID: project, ETag: "1", Data: api.Raw(api.Object{"name": "Library"})}
	const documents = 200
	for i := range documents {
		id := fmt.Sprintf("%s/%d", project, i)
		rows.rows[rowMapKey(p, "project_document", id)] = domain.StoredRow{
			ID: id, ETag: "1", Project: new(project), ProjectSet: true,
			Data: api.Raw(api.Object{"filename": fmt.Sprintf("paper-%d.pdf", i), "content": "research notes"}),
		}
	}
	pdf := []byte("%PDF-1.7 quarterly results")
	w := uploadRoute(h, "/v1/projects/documents/upload", "results.pdf", pdf, map[string]string{"key": keyBase64(key), "projectId": project}, "alice")
	if w.Code != http.StatusOK {
		t.Fatal(w.Body.String())
	}
	first := bunkerTurn(key)
	first["projectId"] = project
	before := rows.loads["project_document"]
	model.next(remoteBashCall(0, "unrelated", "pwd", "Checking the directory"))
	finishedRun(t, h, "/v1/threads/turn", first)
	prompt := string(api.Raw(model.sent()[0]["messages"]))
	if !strings.Contains(prompt, ".files.jsonl") || strings.Contains(prompt, "paper-199") || strings.Contains(prompt, "research notes") || len(stub.CallsOf("PutProjectFile")) != 0 {
		t.Fatal("an unrelated command staged project files or the prompt did not use a compact catalog")
	}
	if reads := rows.loads["project_document"] - before; reads != 0 {
		t.Fatalf("unrelated turn opened %d document bodies", reads)
	}
	model.next(projectBashCall("catalog", "cat /workspace/project/.files.jsonl", "Listing documents", ".files.jsonl"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, api.Str(first["threadId"])))
	before = rows.loads["project_document"]
	model.next(
		projectBashCall("text", "cat /workspace/project/results.pdf.md", "Reading results", "results.pdf.md", "results.pdf.md"),
		projectBashCall("again", "wc /workspace/project/results.pdf.md", "Checking results", "/workspace/project/results.pdf.md"),
		projectBashCall("invalid", "true", "Checking inputs", "results.pdf", "../other.pdf"),
	)
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, api.Str(first["threadId"])))
	calls := stub.CallsOf("RunCommand")
	if len(calls) != 4 || len(stub.CallsOf("PutProjectFile")) != 2 || len(calls[2].Mounts) != 1 || len(calls[3].Mounts) != 1 {
		t.Fatalf("unexpected project selections or cache misses: %v", calls)
	}
	index := stub.MountedFiles("alice", calls[1].Mounts)[".files.jsonl"]
	if bytes.Count(index, []byte("\n")) != documents+1 || !bytes.Contains(index, []byte(`"textName":"results.pdf.md"`)) || bytes.Contains(index, []byte("research notes")) {
		t.Fatal("catalog lost documents, omitted the Markdown path or exposed a body")
	}
	if got := stub.MountedFiles("alice", calls[2].Mounts); len(got) != 1 || string(got["results.pdf.md"]) != "# Report" {
		t.Fatalf("requesting text also staged the original or returned the wrong bytes: %v", got)
	}
	if reads := rows.loads["project_document"] - before; reads != 1 {
		t.Fatalf("warm turn opened %d document rows, want only the requested text", reads)
	}
	if got := readBy(t, model, "invalid"); !strings.Contains(got.Error, "projectFiles") {
		t.Fatalf("an unknown file did not stop the command: %+v", got)
	}
}

func TestProjectReplacementBeforeLazyReadDoesNotMixVersions(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	p := &auth.Principal{ID: "alice"}
	const project = "trip"
	rows.rows[rowMapKey(p, "project", project)] = domain.StoredRow{ID: project, ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	fields := map[string]string{"key": keyBase64(key), "projectId": project}
	upload := func(text string) {
		w := uploadRoute(h, "/v1/projects/documents/upload", "plan.txt", []byte(text), fields, "alice")
		if w.Code != http.StatusOK {
			t.Errorf("upload: %s", w.Body.String())
		}
		fields["documentId"] = api.Str(api.Obj(api.Parsed(w.Body.Bytes()))["id"])
	}
	upload("first")
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		if c.Script == "pwd" {
			upload("other")
		}
		return bunker.Result{}, nil
	}
	model.next(remoteBashCall(0, "start", "pwd", "Checking directory"), projectBashCall("read", "cat /workspace/project/plan.txt", "Reading plan", "plan.txt"))
	in := bunkerTurn(key)
	in["projectId"] = project
	finishedRun(t, h, "/v1/threads/turn", in)
	if got := readBy(t, model, "read"); !strings.Contains(got.Error, "changed") || len(stub.CallsOf("RunCommand")) != 1 || len(stub.CallsOf("PutProjectFile")) != 0 {
		t.Fatalf("read a replacement in the same turn: %+v", got)
	}
}

func TestProjectDocumentsMountReadOnlyInBunkerAndTrackChanges(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	p := &auth.Principal{ID: "alice"}
	projectID := "proj-1"
	rows.rows[rowMapKey(p, "project", projectID)] = domain.StoredRow{
		ID: projectID, ETag: "1",
		Data: api.Raw(api.Object{"name": "Q4 Analysis", "systemInstructions": "Always cite exact figures."}),
	}
	uploadProjectDoc := func(name string, data []byte, replaced string) domain.DocumentView {
		t.Helper()
		fields := map[string]string{"key": keyBase64(key), "projectId": projectID}
		if replaced != "" {
			fields["documentId"] = replaced
		}
		w := uploadRoute(h, "/v1/projects/documents/upload", name, data, fields, "alice")
		if w.Code != http.StatusOK {
			t.Fatalf("upload %s: HTTP %d %s", name, w.Code, w.Body.String())
		}
		var doc domain.DocumentView
		if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil {
			t.Fatal(err)
		}
		return doc
	}

	pdfBytes := []byte("%PDF-1.4\nproject report bytes\n")
	specDoc := uploadProjectDoc("spec.pdf", pdfBytes, "")
	notesA := uploadProjectDoc("notes.txt", []byte("version one\n"), "")
	notesB := uploadProjectDoc("notes.txt", []byte("second note\n"), "")
	second := notesB
	if notesA.CreatedAt > notesB.CreatedAt || notesA.CreatedAt == notesB.CreatedAt && notesA.ID > notesB.ID {
		second = notesA
	}
	duplicate := second.ID[:8] + "-notes.txt"
	// Legacy text-only project document with no original file in buckets.
	legacyID := "legacy-doc-id"
	rows.rows[rowMapKey(p, "project_document", projectID+"/"+legacyID)] = domain.StoredRow{
		ID: projectID + "/" + legacyID, ETag: "1", Project: &projectID, ProjectSet: true,
		Data: api.Raw(api.Object{"filename": "legacy.pdf", "contentType": "application/pdf", "sizeBytes": 11, "content": "legacy text"}),
	}

	// Chat 1 runs a Bunker command and writes a working copy in its own directory.
	model.next(projectBashCall("c1", "ls /workspace/project", "Listing project files", "spec.pdf", "spec.pdf.md", "notes.txt", duplicate, "legacy.pdf.md"))
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		if c.Script == "ls /workspace/project" {
			_ = stub.Put(c.Account, c.ChatID, "notes.txt", []byte("chat1 scratch edit\n"), nil)
		}
		return bunker.Result{Stdout: []byte("ok\n")}, nil
	}
	in1 := bunkerTurn(key)
	in1["projectId"] = projectID
	finishedRun(t, h, "/v1/threads/turn", in1)
	chat1 := api.Str(in1["threadId"])

	sysPrompt := api.Str(api.Obj(api.Arr(model.sent()[0]["messages"])[0])["content"])
	for _, want := range []string{
		"Always cite exact figures.",
		"Read-only in the Bunker at: /workspace/project/spec.pdf",
		"Text also at: /workspace/project/spec.pdf.md",
		"Read-only in the Bunker at: /workspace/project/legacy.pdf.md",
		"Original file: unavailable (extracted text only)",
		"mounted read-only under /workspace/project",
	} {
		if !strings.Contains(sysPrompt, want) {
			t.Fatalf("system prompt missing %q:\n%s", want, sysPrompt)
		}
	}
	for _, unwanted := range []string{"version one", "second note", "legacy text", "# Report"} {
		if strings.Contains(sysPrompt, unwanted) {
			t.Fatalf("bunker system prompt unexpectedly inlined project document text %q:\n%s", unwanted, sysPrompt)
		}
	}

	runCalls := stub.CallsOf("RunCommand")
	if len(runCalls) != 1 {
		t.Fatalf("expected 1 RunCommand call, got %d", len(runCalls))
	}
	mounted := stub.MountedFiles("alice", runCalls[0].Mounts)
	if !bytes.Equal(mounted["spec.pdf"], pdfBytes) || string(mounted["spec.pdf.md"]) != "# Report" || string(mounted["legacy.pdf.md"]) != "legacy text" {
		t.Fatalf("chat 1 mounted unexpected project files: %v", maps.Keys(mounted))
	}
	// Both notes.txt documents must be individually mounted without overwriting each other.
	noteContents := []string{}
	for name, data := range mounted {
		if strings.HasSuffix(name, "notes.txt") {
			noteContents = append(noteContents, string(data))
		}
	}
	slices.Sort(noteContents)
	if !slices.Equal(noteContents, []string{"second note\n", "version one\n"}) {
		t.Fatalf("duplicate filenames collided in project mounts: %q", noteContents)
	}
	projectKey := runCalls[0].Mounts[0].CacheKey
	putsAfterChat1 := len(stub.CallsOf("PutProjectFile"))
	if putsAfterChat1 != 5 {
		t.Fatalf("expected 5 staged project files (spec.pdf, spec.pdf.md, 2 notes, legacy.pdf.md), got %d", putsAfterChat1)
	}

	// Chat 2 in the same project reuses cached staged files without re-uploading
	// and does not see Chat 1's scratch edit.
	model.next(projectBashCall("c2", "cat /workspace/project/notes.txt", "Reading project notes", "notes.txt"))
	in2 := bunkerTurn(key)
	in2["projectId"] = projectID
	finishedRun(t, h, "/v1/threads/turn", in2)
	chat2 := api.Str(in2["threadId"])
	if got := len(stub.CallsOf("PutProjectFile")); got != putsAfterChat1 {
		t.Fatalf("chat 2 re-uploaded cached project files: got %d puts, want %d", got, putsAfterChat1)
	}
	if stub.Files("alice", chat2)["notes.txt"] != nil {
		t.Fatalf("chat 2 inherited chat 1's scratch file")
	}

	// Replace notesA with a file of the exact same name and exact same byte length (12 bytes).
	uploadProjectDoc("notes.txt", []byte("version two\n"), notesA.ID)
	// Simulate a Bunker restart (lease lapse) before the next turn.
	stub.Lapse("alice")
	model.next(projectBashCall("c2b", "cat /workspace/project/*notes.txt", "Reading updated notes", "notes.txt", duplicate))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat2))
	runCalls = stub.CallsOf("RunCommand")
	mounted = stub.MountedFiles("alice", runCalls[len(runCalls)-1].Mounts)
	noteContents = nil
	for name, data := range mounted {
		if strings.HasSuffix(name, "notes.txt") {
			noteContents = append(noteContents, string(data))
		}
	}
	slices.Sort(noteContents)
	if !slices.Equal(noteContents, []string{"second note\n", "version two\n"}) {
		t.Fatalf("replaced same-size project doc did not update mount: %q", noteContents)
	}
	if versions := stub.ProjectVersions("alice", projectKey); len(versions) != 4 {
		t.Fatalf("stale replaced version was not pruned; kept %d versions", len(versions))
	}

	// Moving Chat 1 out of the project removes all project mounts on its next turn.
	if w := postRoute(h, "/v1/threads/update", api.Object{"key": keyBase64(key), "id": chat1, "projectId": nil}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("remove chat1 from project: HTTP %d %s", w.Code, w.Body.String())
	}
	model.next(remoteBashCall(0, "c1b", "ls", "Checking workspace after leaving project"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat1))
	runCalls = stub.CallsOf("RunCommand")
	if len(runCalls[len(runCalls)-1].Mounts) != 0 {
		t.Fatalf("chat that left project still mounted %+v", runCalls[len(runCalls)-1].Mounts)
	}

	// Deleting a project document drops its mount and prunes its cached version on the next turn.
	if w := postRoute(h, "/v1/projects/documents/delete", api.Object{"key": keyBase64(key), "projectId": projectID, "documentId": specDoc.ID}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("delete specDoc: HTTP %d %s", w.Code, w.Body.String())
	}
	model.next(projectBashCall("c2c", "ls /workspace/project", "Listing remaining project files", "notes.txt", duplicate, "legacy.pdf.md"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat2))
	runCalls = stub.CallsOf("RunCommand")
	mounted = stub.MountedFiles("alice", runCalls[len(runCalls)-1].Mounts)
	if _, stillThere := mounted["spec.pdf"]; stillThere {
		t.Fatalf("deleted project document spec.pdf was still mounted")
	}
	if versions := stub.ProjectVersions("alice", projectKey); len(versions) != 3 {
		t.Fatalf("deleted document version was not pruned; kept %d versions", len(versions))
	}
}

func TestProjectInlineContextCapAndNonBunkerUnchanged(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	h.models.Catalog.Get().Models[0]["budgetWindow"] = 1 << 16
	p := &auth.Principal{ID: "alice"}
	projectID := "proj-cap"
	rows.rows[rowMapKey(p, "project", projectID)] = domain.StoredRow{
		ID: projectID, ETag: "1",
		Data: api.Raw(api.Object{"name": "Big Project", "systemInstructions": "Keep instructions always."}),
	}
	seedDoc := func(id, filename, marker string, size int) {
		body := marker + strings.Repeat("x", size-len(marker))
		rows.rows[rowMapKey(p, "project_document", projectID+"/"+id)] = domain.StoredRow{
			ID: projectID + "/" + id, ETag: "1", Project: &projectID, ProjectSet: true,
			Data: api.Raw(api.Object{"filename": filename, "contentType": "text/plain", "sizeBytes": len(body), "content": body}),
		}
	}
	// Three 18 KB docs (combined 54 KB > 40 KB cap, each <= 20 KB) + one 25 KB doc (> 20 KB per-doc cap).
	seedDoc("01", "doc1.txt", "MARKER_ONE_", 18000)
	seedDoc("02", "doc2.txt", "MARKER_TWO_", 18000)
	seedDoc("03", "doc3.txt", "MARKER_THREE_", 18000)
	seedDoc("04", "doc4.txt", "MARKER_FOUR_", 25000)

	// Bunker turn: project documents are listed by path only and never inlined into <project_context>.
	model.next(projectBashCall("cap", "ls /workspace/project", "Listing big project", "doc1.txt", "doc2.txt", "doc3.txt", "doc4.txt"))
	inBunker := bunkerTurn(key)
	inBunker["projectId"] = projectID
	finishedRun(t, h, "/v1/threads/turn", inBunker)

	bunkerSys := api.Str(api.Obj(api.Arr(model.sent()[0]["messages"])[0])["content"])
	if !strings.Contains(bunkerSys, "Keep instructions always.") {
		t.Fatalf("bunker prompt missing project instructions")
	}
	for _, marker := range []string{"MARKER_ONE_", "MARKER_TWO_", "MARKER_THREE_", "MARKER_FOUR_"} {
		if strings.Contains(bunkerSys, marker) {
			t.Fatalf("expected %s omitted from inline prompt on Bunker turn", marker)
		}
	}
	for _, name := range []string{"/workspace/project/doc1.txt", "/workspace/project/doc2.txt", "/workspace/project/doc3.txt", "/workspace/project/doc4.txt"} {
		if !strings.Contains(bunkerSys, name) {
			t.Fatalf("bunker prompt missing path %s", name)
		}
	}
	mounted := stub.MountedFiles("alice", stub.CallsOf("RunCommand")[0].Mounts)
	if len(mounted) != 4 {
		t.Fatalf("expected all 4 docs mounted read-only, got %d", len(mounted))
	}

	// Non-Bunker turn (prod web / iOS): all 4 docs remain inline, with no Bunker path notes.
	model.next()
	inPlain := sendInput(key)
	inPlain["projectId"] = projectID
	finishedRun(t, h, "/v1/threads/turn", inPlain)

	plainSent := model.sent()
	plainSys := api.Str(api.Obj(api.Arr(plainSent[len(plainSent)-1]["messages"])[0])["content"])
	for _, marker := range []string{"MARKER_ONE_", "MARKER_TWO_", "MARKER_THREE_", "MARKER_FOUR_"} {
		if !strings.Contains(plainSys, marker) {
			t.Fatalf("non-Bunker prompt dropped %s", marker)
		}
	}
	if strings.Contains(plainSys, "/workspace/project/") {
		t.Fatalf("non-Bunker prompt unexpectedly mentioned Bunker project paths")
	}
}

// Only a regular file inside the chat's directory, and no larger than an
// upload may be, is exported; a path that leaves the directory, names no
// file, or names a directory is refused, and nothing is stored. The
// refusals are the model's to act on, not a Bunker that failed: the run
// keeps its session.
// A file a reply gives from the chat's Bunker is listed among the user's
// artifacts by the attachment a client downloads it as, and an export that
// gave nothing is not. The model's search of the artifacts it may revise
// leaves the file out.
func TestAFileAReplyGivesIsListedAmongTheArtifacts(t *testing.T) {
	h, _, key, stub, model := fileHarness(t)
	keptAtControlplane(h)
	h.models.Catalog.Get().EnabledWidgets = []string{domain.ArtifactWidget}
	seedBunker(t, h, key, stub)
	first := bunkerTurn(key)
	finishedRun(t, h, "/v1/threads/turn", first)
	chat := api.Str(first["threadId"])
	report := []byte("%PDF-1.7 the report")
	stub.Put("alice", chat, "report.pdf", report, nil)
	model.next(exportCall(0, "report", "report.pdf")+exportCall(1, "missing", "nothing.pdf"), "")
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	given := readBy(t, model, "report")

	listed := listArtifacts(t, h, key, "", "").Artifacts
	if len(listed) != 1 || listed[0].SourceType != domain.FileArtifact || listed[0].Title != "report.pdf" || listed[0].ThreadID != chat || listed[0].ToolCallID != "report" || given.AttachmentID == "" || listed[0].AttachmentID != given.AttachmentID {
		t.Fatalf("artifacts = %+v, want the file the reply gave as attachment %q", listed, given.AttachmentID)
	}
	w := postRoute(h, "/v1/attachments/get", api.Object{"key": keyBase64(key), "id": listed[0].AttachmentID, "threadId": listed[0].ThreadID, "original": true}, "alice")
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), report) {
		t.Fatalf("the listed file downloads as HTTP %d %q", w.Code, w.Body.String())
	}
	if one := opened(t, openArtifactByID(h, key, listed[0].ArtifactID)); !reflect.DeepEqual(one.Artifact, listed[0]) {
		t.Fatalf("the file opens as %+v, listed as %+v", one.Artifact, listed[0])
	}

	find := bunkerTurnOf(key, chat)
	find["widgets"] = []any{domain.ArtifactWidget}
	model.next(toolCallChunk(0, "find", "find_artifacts", `{}`))
	found := toolResult(finishedRun(t, h, "/v1/threads/turn", find), "find")
	if artifacts, searched := found["artifacts"]; !searched || len(api.Arr(artifacts)) != 0 {
		t.Fatalf("the model's search of artifacts answered %v", found)
	}
}

func TestOnlyAFileOfTheChatsDirectoryWithinTheLimitIsExported(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	seedBunker(t, h, key, stub)
	chat, _ := bunkerChatWith(t, h, rows, key)
	stub.Put("alice", chat, "huge.bin", make([]byte, engine.MaxBunkerExport+1), nil)
	stub.Put("alice", chat, "out/chart.png", pngFile(), nil)
	stored := attachmentsStored(rows)
	model.next(exportCall(0, "up", "../other/secret.txt") + exportCall(1, "abs", "/etc/passwd") + exportCall(2, "huge", "huge.bin") + exportCall(3, "none", "missing.txt") + exportCall(4, "dir", "out"))
	events := finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	if connects := stub.CallsOf("Connect"); len(connects) != 1 {
		t.Errorf("refused exports connected %d times", len(connects))
	}
	for call, says := range map[string]string{"up": "inside the working directory", "abs": "inside the working directory", "huge": "larger than 50 MB", "none": "no file", "dir": `"out" is not a regular file in the working directory`} {
		if read := readBy(t, model, call); read.AttachmentID != "" || !strings.Contains(read.Error, says) {
			t.Errorf("%s: the model read %+v", call, read)
		}
		if sent := sentTo(t, events, call); sent.Error == "" {
			t.Errorf("%s: the client was sent %+v", call, sent)
		}
	}
	for _, c := range stub.CallsOf("GetFile") {
		if strings.Contains(c.Path, "..") || strings.HasPrefix(c.Path, "/") {
			t.Errorf("a path outside the chat's directory reached the Bunker: %q", c.Path)
		}
	}
	if attachmentsStored(rows) != stored {
		t.Error("a refused export stored an attachment")
	}
	kept := storedChat(t, rows, key, chat)
	if n := len(kept.Messages[len(kept.Messages)-1].Attachments); n != 0 {
		t.Errorf("the reply carries %d refused exports", n)
	}
}

// A Bunker that is starting or cannot be reached fails a command or an
// export, and the reply goes on.
func TestFileCallsForABunkerThatIsNotReadyTellTheModelWhy(t *testing.T) {
	for _, tc := range []struct {
		condition bunkerstub.Condition
		code      string
	}{{bunkerstub.Starting, "BUNKER_STARTING"}, {bunkerstub.Unavailable, "BUNKER_UNAVAILABLE"}} {
		t.Run(tc.code, func(t *testing.T) {
			h, rows, key, stub, model := fileHarness(t)
			chat, _ := bunkerChatWith(t, h, rows, key, uploaded(t, h, key, "notes.txt", []byte("hi"), nil))
			stub.Set(tc.condition)
			model.next(remoteBashCall(0, "in", "cat notes.txt", "Reading the notes") + exportCall(1, "out", "notes.txt"))
			finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
			for _, call := range []string{"in", "out"} {
				if read := readBy(t, model, call); read.Code != tc.code || read.ExitCode != nil || read.AttachmentID != "" {
					t.Errorf("%s: the model read %+v", call, read)
				}
			}
		})
	}
}

// A reply that works on an attached file and gives the user the result,
// recorded for clients to replay.
func TestABunkerFilesRunShowsTheChatTheHarnessKeeps(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	chat, _ := bunkerChatWith(t, h, rows, key, uploaded(t, h, key, "sales.csv", []byte("region,total\nnorth,12\nsouth,7\n"), nil))
	stub.Answer = func(_ context.Context, c bunkerstub.Command) (bunker.Result, error) {
		stub.Put(c.Account, c.ChatID, "totals.csv", []byte("19\n"), nil)
		return bunker.Result{ExitCode: 0, Stdout: []byte("19\n"), Stderr: []byte{}}, nil
	}
	model.next(remoteBashCall(0, "sum", "awk -F, 'NR>1{s+=$2}END{print s}' sales.csv | tee totals.csv", "Adding up the totals"), exportCall(0, "out", "totals.csv"))
	w := postRoute(h, "/v1/threads/turn", bunkerTurnOf(key, chat), "alice")
	events := eventsIn(t, w)
	if last := events[len(events)-1].Type; last != "RUN_FINISHED" {
		t.Fatalf("the run ended with %s", last)
	}
	kept := storedChat(t, rows, key, chat)
	// What the prompt fills varies by a token or so from run to run.
	frames := framesOf(t, w.Body.Bytes())
	for i := range frames {
		frames[i].Event = contextFilled.ReplaceAll(frames[i].Event, []byte(`"contextUsage":{"usedTokens":250,"limitTokens":6553,"percentage":3.8150465435678317}`))
	}
	conformance(t, "bunker-files", "A stored turn with bunker: true. Its reply runs a command with remote_bash on a file the user attached, which the harness copied into the chat's directory in the Bunker, and gives the user the result with bunker_export, which attaches it to the reply.", frames, &kept)
}

func TestAnUnavailableBunkerDoesNotAttachAFile(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	chat, _ := bunkerChatWith(t, h, rows, key)
	stub.Set(bunkerstub.Unavailable)
	model.next(exportCall(0, "out", "totals.csv"))
	w := postRoute(h, "/v1/threads/turn", bunkerTurnOf(key, chat), "alice")
	if result := sentTo(t, eventsIn(t, w), "out"); result.Code != "BUNKER_UNAVAILABLE" || result.AttachmentID != "" {
		t.Fatalf("failed export: %+v", result)
	}
	kept := storedChat(t, rows, key, chat)
	frames := framesOf(t, w.Body.Bytes())
	for i := range frames {
		frames[i].Event = contextFilled.ReplaceAll(frames[i].Event, []byte(`"contextUsage":{"usedTokens":250,"limitTokens":6553,"percentage":3.8150465435678317}`))
	}
	conformance(t, "bunker-unavailable", "An export fails because the Bunker is unavailable. Keep the failed step without adding a reply attachment.", frames, &kept)
}

// Each Bunker call's result tells the client which accepted configuration
// the Bunker attested and when the run verified it, beside an export's
// attachment, and the chat keeps it with the call; the model never reads
// it. A call that reached no Bunker carries none.
func TestABunkerCallsResultNamesTheVerifiedConfiguration(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	seedBunker(t, h, key, stub)
	chat, _ := bunkerChatWith(t, h, rows, key)
	stub.Put("alice", chat, "notes.txt", []byte("hi\n"), nil)
	model.next(remoteBashCall(0, "ls", "ls", "Listing the files"), exportCall(0, "out", "notes.txt"))
	events := finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	type verified struct {
		Bunker struct {
			ConfigDigest string `json:"configDigest"`
			Release      string `json:"release"`
			VerifiedAt   string `json:"verifiedAt"`
		} `json:"bunker"`
		Attachment *domain.AttachmentView `json:"attachment"`
	}
	want := func(raw json.RawMessage, export bool) bool {
		var m verified
		return json.Unmarshal(raw, &m) == nil && m.Bunker.ConfigDigest == bunkerstub.ConfigDigest && m.Bunker.Release == bunkerstub.Release && m.Bunker.VerifiedAt == "2026-12-17T12:00:00Z" && (m.Attachment != nil) == export
	}
	sent := map[string]json.RawMessage{}
	for _, e := range events {
		if e.Type == "TOOL_CALL_RESULT" {
			sent[e.ToolCallID] = e.Metadata
		}
	}
	if !want(sent["ls"], false) || !want(sent["out"], true) {
		t.Fatalf("the client was sent %s and %s", sent["ls"], sent["out"])
	}
	kept := storedChat(t, rows, key, chat)
	for _, b := range kept.Messages[len(kept.Messages)-1].Timeline {
		if b.ToolCallID != "" && !want(b.Metadata, b.ToolCallID == "out") {
			t.Errorf("the chat keeps call %s with %s", b.ToolCallID, b.Metadata)
		}
	}
	for _, body := range model.sent() {
		if strings.Contains(string(api.Raw(body)), bunkerstub.ConfigDigest) {
			t.Fatal("the model read the configuration's digest")
		}
	}

	stub.Set(bunkerstub.Unavailable)
	model.next(remoteBashCall(0, "down", "ls", "Listing the files"))
	for _, e := range finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat)) {
		if e.Type == "TOOL_CALL_RESULT" && e.ToolCallID == "down" && len(e.Metadata) != 0 {
			t.Errorf("a call that reached no Bunker was sent %s", e.Metadata)
		}
	}
}

// contextFilled is a chat's context usage as a frame carries it.
var contextFilled = regexp.MustCompile(`"contextUsage":\{"usedTokens":\d+,"limitTokens":6553,"percentage":[0-9.]+\}`)

// A file the model exported stays an attachment of its reply when the run
// then stops or fails, as the client was shown it as it was exported; the
// blob is not left for the control plane to sweep.
func TestAnExportOutlivesTheRunStoppingOrFailing(t *testing.T) {
	exported := func(t *testing.T, rows *memoryRows, key auth.ContentKey, chat string) domain.Message {
		t.Helper()
		kept := storedChat(t, rows, key, chat)
		reply := kept.Messages[len(kept.Messages)-1]
		if reply.Role != "assistant" || len(reply.Attachments) != 1 || reply.Attachments[0].FileName != "summary.csv" {
			t.Fatalf("the reply carries %+v", reply.Attachments)
		}
		return reply
	}
	t.Run("stopped", func(t *testing.T) {
		h, rows, key, stub, model := fileHarness(t)
		seedBunker(t, h, key, stub)
		chat, _ := bunkerChatWith(t, h, rows, key)
		stub.Put("alice", chat, "summary.csv", []byte("total\n19\n"), nil)
		running := make(chan struct{})
		stub.Answer = func(ctx context.Context, _ bunkerstub.Command) (bunker.Result, error) {
			close(running)
			<-ctx.Done()
			return bunker.Result{}, ctx.Err()
		}
		model.next(exportCall(0, "out", "summary.csv"), remoteBashCall(0, "hang", "sleep 600", "Waiting"))
		p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
		r, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](bunkerTurnOf(key, chat)))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Log.Frames.Detach()
		<-running
		if w := postRoute(h, "/v1/threads/cancel", api.Object{"key": keyBase64(key), "threadId": chat, "runId": r.Log.ID}, "alice"); w.Code != http.StatusOK {
			t.Fatalf("cancel: HTTP %d %s", w.Code, w.Body.String())
		}
		<-r.Finished
		reply := exported(t, rows, key, chat)
		if reply.IsInterrupted == nil || !*reply.IsInterrupted {
			t.Fatalf("the stopped reply was kept as %+v", reply)
		}
		// The call the stop abandoned is kept as stopped, which a client
		// tells from a failure by its code.
		hang := slices.IndexFunc(reply.Timeline, func(b domain.Block) bool { return b.ToolCallID == "hang" })
		if hang < 0 {
			t.Fatal("the reply does not keep the stopped call")
		}
		if stopped := readCommandResult(t, string(reply.Timeline[hang].Result)); stopped.Code != "BUNKER_CALL_STOPPED" || stopped.ExitCode != nil {
			t.Fatalf("the stopped call was kept as %s", reply.Timeline[hang].Result)
		}
	})
	t.Run("failed", func(t *testing.T) {
		var turns atomic.Int32
		h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if turns.Add(1) == 1 {
				io.WriteString(w, exportCall(0, "out", "summary.csv")+"data: [DONE]\n\n")
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":{"message":"refused"}}`)
		})
		stub := useBunker(h)
		seedBunker(t, h, key, stub)
		in := bunkerTurn(key)
		chat := api.Str(in["threadId"])
		stub.Put("alice", chat, "summary.csv", []byte("total\n19\n"), nil)
		events := eventsIn(t, postRoute(h, "/v1/threads/turn", in, "alice"))
		if last := events[len(events)-1]; last.Type != "RUN_ERROR" {
			t.Fatalf("the run ended with %+v", last)
		}
		if reply := exported(t, rows, key, chat); reply.IsError == nil || !*reply.IsError {
			t.Fatalf("the failed reply was kept as %+v", reply)
		}
	})
}

func TestBunkerTurnOmitsStoredPDFPageImages(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	seedBunker(t, h, key, stub)
	chat := domain.RowID()
	blobID, blobKey, err := h.store.PutAttachment(context.Background(), &auth.Principal{ID: "alice"}, key, chat, "att_pdf",
		api.Raw(api.Object{"pages": []api.Object{{"page": 1, "text": "Quarterly revenue", "image": "cGFnZQ=="}}}))
	if err != nil {
		t.Fatal(err)
	}
	origID, origKey, err := h.store.PutAttachment(context.Background(), &auth.Principal{ID: "alice"}, key, chat, "original/att_pdf", []byte("%PDF-1.7 report"))
	if err != nil {
		t.Fatal(err)
	}
	storedThread(rows, "alice", chat, api.Object{
		"id": blobID, "kind": "document", "fileName": "report.pdf", "mimeType": "application/pdf",
		"encryptionKey": blobKey, "storageThreadId": chat,
		"original": api.Object{"id": origID, "encryptionKey": origKey, "storageThreadId": chat},
	})

	model.next(chatBashCall(0, "ls", "ls /workspace/uploads", "Listing files", "report.pdf", "report.pdf.md"))
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, chat))
	bunkerReq := string(api.Raw(model.sent()[0]))
	if strings.Contains(bunkerReq, "image_url") {
		t.Fatalf("Bunker turn sent PDF page images in context: %s", bunkerReq)
	}
	if strings.Contains(bunkerReq, "Quarterly revenue") || !strings.Contains(bunkerReq, "Read-only upload: /workspace/uploads/report.pdf") || string(lastInputs(t, stub)["report.pdf.md"]) != "Quarterly revenue" {
		t.Fatalf("Bunker turn missed PDF text or file note: %s", bunkerReq)
	}
	if got := lastInputs(t, stub)["report.pdf"]; !bytes.Equal(got, []byte("%PDF-1.7 report")) {
		t.Fatalf("Bunker did not stage raw PDF original: got %q", got)
	}

	nonBunker := bunkerTurnOf(key, chat)
	delete(nonBunker, "bunker")
	finishedRun(t, h, "/v1/threads/turn", nonBunker)
	plainReq := string(api.Raw(model.sent()[len(model.sent())-1]))
	if !strings.Contains(plainReq, "image_url") {
		t.Fatalf("non-Bunker turn dropped legacy stored PDF page image: %s", plainReq)
	}

	// A legacy stored PDF without an original retains its stored page image on Bunker turns.
	legacyChat := domain.RowID()
	legacyBlobID, legacyBlobKey, err := h.store.PutAttachment(context.Background(), &auth.Principal{ID: "alice"}, key, legacyChat, "att_legacy",
		api.Raw(api.Object{"pages": []api.Object{{"page": 1, "text": "Legacy scan", "image": "cGFnZQ==", "is_scanned": true}}}))
	if err != nil {
		t.Fatal(err)
	}
	storedThread(rows, "alice", legacyChat, api.Object{
		"id": legacyBlobID, "kind": "document", "fileName": "scan.pdf", "mimeType": "application/pdf",
		"encryptionKey": legacyBlobKey, "storageThreadId": legacyChat,
	})
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, legacyChat))
	legacyReq := string(api.Raw(model.sent()[len(model.sent())-1]))
	if !strings.Contains(legacyReq, "image_url") {
		t.Fatalf("Bunker turn dropped page image for legacy PDF without original: %s", legacyReq)
	}
}

func TestBunkerDataFileUploads(t *testing.T) {
	h, rows, key, stub, model := fileHarness(t)
	seedBunker(t, h, key, stub)

	// Session composer exposes binary data extensions only when Bunkers are offered.
	hasExt := func(groups []api.Object, ext string) bool {
		for _, g := range groups {
			for _, v := range api.Arr(g["accept"]) {
				if api.Str(v) == ext {
					return true
				}
			}
		}
		return false
	}
	var sessionWith struct {
		Composer struct {
			Attachments      []api.Object `json:"attachments"`
			ProjectDocuments []api.Object `json:"projectDocuments"`
		} `json:"composer"`
	}
	w := postRoute(h, "/v1/session", api.Object{}, "alice")
	if err := json.Unmarshal(w.Body.Bytes(), &sessionWith); err != nil {
		t.Fatal(err)
	}
	for _, ext := range []string{".parquet", ".zip", ".sqlite", ".sqlite3", ".db", ".gz", ".tgz", ".arrow", ".feather"} {
		if !hasExt(sessionWith.Composer.Attachments, ext) || !hasExt(sessionWith.Composer.ProjectDocuments, ext) {
			t.Fatalf("session with Bunkers omitted %s from composer", ext)
		}
	}
	var anonSession struct {
		Composer struct {
			Attachments []api.Object `json:"attachments"`
		} `json:"composer"`
	}
	w = postRoute(h, "/v1/session", api.Object{}, "")
	if err := json.Unmarshal(w.Body.Bytes(), &anonSession); err != nil {
		t.Fatal(err)
	}
	if hasExt(anonSession.Composer.Attachments, ".parquet") {
		t.Fatal("anonymous session exposed binary data uploads")
	}

	parquet := []byte("PAR1sample-parquet-bodyPAR1")
	zipData := []byte("PK\x03\x04sample-zip-body")
	sqlite := []byte("SQLite format 3\x00sample-db")

	// Reject mismatched signatures and keyless/anonymous uploads.
	keyFields := map[string]string{"key": keyBase64(key)}
	if bad := uploadRoute(h, "/v1/attachments/upload", "bad.parquet", []byte("not parquet"), keyFields, "alice"); bad.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("mismatched parquet got %d: %s", bad.Code, bad.Body.String())
	}
	if local := uploadRoute(h, "/v1/attachments/upload", "sales.parquet", parquet, nil, "alice"); local.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("keyless parquet upload got %d: %s", local.Code, local.Body.String())
	}

	// Upload binary data files to a stored chat and to a project, then verify the Bunker mounts raw bytes with no .md companion.
	projectID := "proj-data"
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "project", projectID)] = domain.StoredRow{
		ID: projectID, ETag: "1", Data: api.Raw(api.Object{"name": "Analytics"}),
	}
	projUpload := uploadRoute(h, "/v1/projects/documents/upload", "warehouse.parquet", parquet, map[string]string{"key": keyBase64(key), "projectId": projectID}, "alice")
	if projUpload.Code != http.StatusOK {
		t.Fatalf("project parquet upload got %d: %s", projUpload.Code, projUpload.Body.String())
	}

	model.next(toolCallChunk(0, "ls", domain.RemoteBashTool, string(api.Raw(api.Object{
		"script": "ls /workspace/uploads /workspace/project", "summary": "Listing files",
		"chatFiles": []string{"sales.parquet", "bundle.zip", "app.sqlite"}, "projectFiles": []string{"warehouse.parquet"},
	}))))
	in := bunkerTurn(key)
	in["projectId"] = projectID
	in["attachments"] = []api.Object{
		uploaded(t, h, key, "sales.parquet", parquet, nil),
		uploaded(t, h, key, "bundle.zip", zipData, nil),
		uploaded(t, h, key, "app.sqlite", sqlite, nil),
	}
	chat := api.Str(in["threadId"])
	finishedRun(t, h, "/v1/threads/turn", in)

	files := lastInputs(t, stub)
	if !bytes.Equal(files["sales.parquet"], parquet) || !bytes.Equal(files["bundle.zip"], zipData) || !bytes.Equal(files["app.sqlite"], sqlite) || len(stub.Files("alice", chat)) != 0 {
		t.Fatalf("Bunker chat files mismatch: %v", slices.Collect(maps.Keys(files)))
	}
	runCalls := stub.CallsOf("RunCommand")
	if len(runCalls) != 1 {
		t.Fatalf("expected 1 RunCommand call, got %d", len(runCalls))
	}
	mounted := stub.MountedFiles("alice", runCalls[0].Mounts)
	if !bytes.Equal(mounted["warehouse.parquet"], parquet) || len(mounted) != 4 {
		t.Fatalf("Bunker project files mismatch: %v", slices.Collect(maps.Keys(mounted)))
	}
	prompt := string(api.Raw(model.sent()[0]))
	if strings.Contains(prompt, "Document content:") || strings.Contains(prompt, "Download the original file") {
		t.Fatalf("Bunker prompt inlined binary placeholder text: %s", prompt)
	}
	if !strings.Contains(prompt, "Read-only upload: /workspace/uploads/sales.parquet") || !strings.Contains(prompt, "Read-only in the Bunker at: /workspace/project/warehouse.parquet") {
		t.Fatalf("Bunker prompt missed mounted binary file notes: %s", prompt)
	}
}
