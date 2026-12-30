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
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker/bunkerstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
)

// The text of the files the tests attach: a small text file's, a PDF's,
// and a large text file's, whose tail a Bunker run's model reads only by
// importing it.
const (
	notesText  = "NOTES-BODY the meeting notes\n"
	reportBody = "REPORT-BODY quarterly revenue rose"
	largeTail  = "LARGE-TAIL past the inline limit"
)

// bunkerFilesNote ends the note block of a question's files.
const bunkerFilesNote = "Request exact upload names in chatFiles on each remote_bash call."

var largeText = strings.Repeat("a row of the large file\n", attach.BunkerInlineLimit/24) + largeTail + "\n"

// filesHarness is a harness whose model sees images, whose converter turns a
// PDF into two pages of text, and whose model's every prompt is kept, as
// its messages and as the whole request.
func filesHarness(t *testing.T) (*harness, *memoryRows, auth.ContentKey, func() [][]any, func() [][]byte) {
	t.Helper()
	var mu sync.Mutex
	var prompts [][]any
	var bodies [][]byte
	h, rows, key := testChatHarness(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		prompt := lastRequest(r)
		mu.Lock()
		prompts, bodies = append(prompts, prompt), append(bodies, body)
		mu.Unlock()
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n")
	})
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(api.Raw(api.Object{"document": api.Object{"md_content": "# Report\n" + reportBody, "pages": []any{
			api.Object{"page": 1, "text": "# Report", "image": "", "is_scanned": false},
			api.Object{"page": 2, "text": reportBody, "image": "", "is_scanned": false},
		}}, "status": "success"}))
	}))
	t.Cleanup(router.Close)
	h.models.Services["router"] = &inference.Service{URL: router.URL, Client: &http.Client{Transport: &auth.CallerTransport{Inner: router.Client().Transport, UsageSecret: "test-usage-secret"}}}
	definition := h.models.Catalog.Get().Models[0]
	definition["multimodal"], definition["budgetWindow"] = true, 65536
	return h, rows, key, func() [][]any {
			mu.Lock()
			defer mu.Unlock()
			return append([][]any(nil), prompts...)
		}, func() [][]byte {
			mu.Lock()
			defer mu.Unlock()
			return append([][]byte(nil), bodies...)
		}
}

// uploaded is the descriptor an upload returned.
func uploaded(t *testing.T, h *harness, key auth.ContentKey, name string, data []byte, fields map[string]string) api.Object {
	t.Helper()
	all := map[string]string{"key": keyBase64(key)}
	for k, v := range fields {
		all[k] = v
	}
	w := uploadRoute(h, "/v1/attachments/upload", name, data, all, "alice")
	var body struct {
		Attachment api.Object `json:"attachment"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &body) != nil {
		t.Fatalf("upload %s: HTTP %d %s", name, w.Code, w.Body.String())
	}
	return body.Attachment
}

// fourFiles are a small text file, a PDF, a text file over the inline
// limit and a photo, as their uploads returned them.
func fourFiles(t *testing.T, h *harness, key auth.ContentKey) []any {
	t.Helper()
	return []any{
		uploaded(t, h, key, "notes.txt", []byte(notesText), nil),
		uploaded(t, h, key, "report.pdf", []byte("%PDF-1.7 report"), nil),
		uploaded(t, h, key, "large.txt", []byte(largeText), nil),
		uploaded(t, h, key, "photo.png", pngOf(banded(64, 64)), nil),
	}
}

// question is the text a prompt's user message holds that names marker,
// and how many images it carries.
func question(t *testing.T, prompt []any, marker string) (string, int) {
	t.Helper()
	for _, m := range prompt {
		message := api.Obj(m)
		if message["role"] != "user" {
			continue
		}
		text, images := "", 0
		switch content := message["content"].(type) {
		case string:
			text = content
		case []any:
			for _, part := range content {
				p := api.Obj(part)
				if p["type"] == "text" {
					text += api.Str(p["text"]) + "\n"
				} else if p["type"] == "image_url" {
					images++
				}
			}
		}
		if strings.Contains(text, marker) {
			return text, images
		}
	}
	t.Fatalf("no question names %q in %v", marker, prompt)
	return "", 0
}

// storedAttachments are the attachments of a stored chat's first message.
func storedAttachments(t *testing.T, rows *memoryRows, key auth.ContentKey, id string) []domain.Attachment {
	t.Helper()
	row, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", id)
	if err != nil {
		t.Fatal(err)
	}
	thread := mustRead(domain.ReadThreadRow(row))
	if len(thread.Messages) == 0 {
		t.Fatalf("the chat holds no messages: %s", row.Data)
	}
	return thread.Messages[0].Attachments
}

// A turn that reaches the Bunker has a small document's text in the prompt
// as before and leaves a large one's out, and lists every file, a photo
// too, in a note naming it as the working directory has it and saying for
// a document which, so the model can work on any of them, as it does a
// photo to crop or convert it. Images are read as images as before. The files
// are stored and download as any chat's, no description is written for
// them, and no turn reaches the Bunker until a tool does.
func TestABunkerRunReadsSmallFilesAndNotesEveryFile(t *testing.T) {
	h, rows, key, prompts, _ := filesHarness(t)
	stub := useBunker(h)
	in := bunkerTurn(key)
	in["content"] = "first question"
	in["attachments"] = fourFiles(t, h, key)
	finishedRun(t, h, "/v1/threads/turn", in)
	id := api.Str(in["threadId"])
	stored := storedAttachments(t, rows, key, id)
	if len(stored) != 4 {
		t.Fatalf("the chat stored %d attachments", len(stored))
	}
	large, photo := stored[2], stored[3]
	text, images := question(t, prompts()[len(prompts())-1], "first question")
	for _, want := range []string{
		"Attached files:\nFile: notes.txt\nRead-only upload: /workspace/uploads/notes.txt\nType: text/plain; charset=utf-8\nSize: " + strconv.Itoa(len(notesText)) + " bytes\nText: included in this message",
		"File: report.pdf\nRead-only upload: /workspace/uploads/report.pdf\nText also at: /workspace/uploads/report.pdf.md\nType: application/pdf\nSize: 15 bytes\nText: included in this message",
		"File: large.txt\nRead-only upload: /workspace/uploads/large.txt\nType: text/plain; charset=utf-8\nSize: " + strconv.Itoa(len(largeText)) + " bytes\nText: not included; request the file with chatFiles",
		"File: photo.png\nRead-only upload: /workspace/uploads/photo.png\nType: " + photo.MimeType + "\nSize: " + strconv.FormatInt(*photo.Size, 10) + " bytes\n\n" + bunkerFilesNote,
		notesText, reportBody,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the question does not hold %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, largeTail) {
		t.Errorf("the model read the large file:\n%s", text)
	}
	if images != 1 {
		t.Errorf("the photo reached the model as %d images", images)
	}
	for _, a := range stored {
		if a.EncryptionKey == "" || a.TextContent != "" || !a.IsImage() && a.Description != "" {
			t.Fatalf("a file is not stored as before: %+v", a)
		}
	}
	w := postRoute(h, "/v1/attachments/get", api.Object{"key": keyBase64(key), "id": large.ID, "threadId": id}, "alice")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), largeTail) {
		t.Fatalf("download: HTTP %d %s", w.Code, w.Body.String())
	}
	if calls := stub.Calls(); len(calls) != 0 {
		t.Errorf("an upload or a turn without tool calls reached the Bunker: %+v", calls)
	}
}

// Each file is shown the same way on every turn, so the earlier messages of
// a prompt, which its cache holds, do not change from turn to turn.
func TestBunkerFollowupKeepsUploadPathsWithoutReplayingBodies(t *testing.T) {
	h, _, key, prompts, _ := filesHarness(t)
	useBunker(h)
	first := bunkerTurn(key)
	first["content"] = "first question"
	first["attachments"] = fourFiles(t, h, key)
	finishedRun(t, h, "/v1/threads/turn", first)
	before, _ := question(t, prompts()[len(prompts())-1], "first question")

	later := bunkerTurn(key)
	later["threadId"], later["content"] = first["threadId"], "second question"
	finishedRun(t, h, "/v1/threads/turn", later)
	again, images := question(t, prompts()[len(prompts())-1], "first question")
	for _, name := range []string{"notes.txt", "report.pdf", "report.pdf.md", "large.txt", "photo.png"} {
		if !strings.Contains(before, "/workspace/uploads/"+name) || !strings.Contains(again, "/workspace/uploads/"+name) {
			t.Errorf("missing upload path for %s", name)
		}
	}
	if images != 0 || strings.Contains(again, notesText) || strings.Contains(again, reportBody) || strings.Contains(again, largeTail) {
		t.Errorf("a later turn replayed upload contents: %s", again)
	}
}

// sentReminders are the reminders of when a question was sent, which the
// clock decides, as a request's JSON writes them: its angle brackets escaped.
var sentReminders = regexp.MustCompile(`(<|\\u003c)system-reminder(>|\\u003e)Sent: [^<\\]*(<|\\u003c)/system-reminder(>|\\u003e)(\\n)*`)

// The closing reminder's clock can cross a minute between runs. Keep the
// time zone and context usage in the comparison.
var promptClock = regexp.MustCompile(`(system-reminder(?:>|\\u003e)Current time: )[^<"\\]+( UTC \(UTC\)\\nContext used:)`)

// The harness ships before any client sends Bunker keys, so a run that
// reaches no Bunker, whether the harness offers Bunkers or not, sends the
// model exactly what it did before Bunkers: the same prompt and tools, byte
// for byte, on a first turn and a later one.
func TestARunWithoutABunkerSendsTheModelWhatItDidBefore(t *testing.T) {
	chat := domain.RowID()
	requests := func(on, optIn bool) []string {
		t.Helper()
		h, _, key, _, bodies := filesHarness(t)
		if on {
			useBunker(h)
		}
		for i, content := range []string{"first question", "second question"} {
			in := sendInput(key)
			in["threadId"], in["content"] = chat, content
			if i == 0 {
				in["attachments"] = fourFiles(t, h, key)
			}
			if optIn {
				in["bunker"] = true
			}
			finishedRun(t, h, "/v1/threads/turn", in)
		}
		var sent []string
		for _, body := range bodies() {
			prompt := sentReminders.ReplaceAllString(string(body), "")
			sent = append(sent, promptClock.ReplaceAllString(prompt, "${1}<time>${2}"))
		}
		return sent
	}
	before := requests(false, false)
	if !strings.Contains(strings.Join(before, ""), "Current time: <time> UTC (UTC)") {
		t.Fatal("the closing reminder's clock was not normalized")
	}
	if strings.Contains(strings.Join(before, ""), "Sent: ") {
		t.Fatalf("a reminder of when a question was sent is still compared: %q", before)
	}
	if len(before) < 2 || !strings.Contains(before[len(before)-1], largeTail) || !strings.Contains(before[len(before)-1], reportBody) {
		t.Fatalf("the files were not read into the prompt: %q", before)
	}
	for name, got := range map[string][]string{
		"Bunkers offered, no opt-in":    requests(true, false),
		"Bunkers not offered, opted in": requests(false, true),
	} {
		if !slices.Equal(got, before) {
			t.Errorf("%s: the model was sent\n%q\nwas\n%q", name, got, before)
		}
	}
}

var aliceAccount = auth.ChatWorkspaceAccountID("alice", "")

// chatIDs are n ids of the shape a client gives the chats it creates.
func chatIDs(n int) []string {
	var ids []string
	for i := range n {
		ids = append(ids, fmt.Sprintf("000000000000%d_00000000-0000-4000-8000-00000000000%d", i, i))
	}
	return ids
}

// bunkerChats stores n chats for alice and, with keys, seeds each a
// directory in her Bunker.
func bunkerChats(t *testing.T, rows *memoryRows, stub *bunkerstub.Stub, n int) []string {
	t.Helper()
	ids := chatIDs(n)
	for _, id := range ids {
		storedThread(rows, "alice", id)
		if stub != nil {
			if err := stub.Put(aliceAccount, id, "notes.txt", []byte("imported"), nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	return ids
}

// Deleting a chat that sent its Bunker keys removes the chat's directory
// and then the chat, on one connection, leaving every other chat's files;
// a delete that sent none deletes the chat as before and reaches no
// Bunker, and neither does a fork.
func TestADeleteWithBunkerKeysRemovesTheChatsDirectory(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	stub := useBunker(h)
	p := &auth.Principal{ID: "alice"}
	seedBunker(t, h, key, stub)
	ids := bunkerChats(t, rows, stub, 3)

	thread := storedThreadRow(t, rows, key, ids[0])
	fork := api.Object{"key": keyBase64(key), "threadId": ids[0], "messageId": thread.Messages[len(thread.Messages)-1].ID}
	if w := postRoute(h, "/v1/threads/fork", fork, "alice"); w.Code != http.StatusOK {
		t.Fatalf("fork: HTTP %d %s", w.Code, w.Body.String())
	}
	if calls := stub.Calls(); len(calls) != 0 {
		t.Errorf("a fork reached the Bunker: %+v", calls)
	}
	if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": ids[1]}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("delete without keys: HTTP %d %s", w.Code, w.Body.String())
	}
	if slices.Contains(storedIDs(rows, p, "chat"), ids[1]) || stub.Files(aliceAccount, ids[1]) != nil {
		t.Fatalf("a delete without keys left chats %v and the directory %v", storedIDs(rows, p, "chat"), stub.Files(aliceAccount, ids[1]))
	}

	stub.ResetCalls()
	w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": ids[2], "bunker": true}, "alice")
	if w.Code != http.StatusOK {
		t.Fatalf("delete with keys: HTTP %d %s", w.Code, w.Body.String())
	}
	if got := opsOf(stub); !slices.Equal(got, []string{"Exists", "Connect", "DeleteChat", "Close"}) {
		t.Errorf("the delete made the calls %v", got)
	}
	if slices.Contains(storedIDs(rows, p, "chat"), ids[2]) || stub.Files(aliceAccount, ids[2]) != nil {
		t.Errorf("a delete with keys left chats %v and the directory %v", storedIDs(rows, p, "chat"), stub.Files(aliceAccount, ids[2]))
	}
	if stub.Files(aliceAccount, ids[0]) == nil {
		t.Error("another chat's directory went with the deleted one")
	}

	// A chat whose row is already gone still has its directory removed.
	if err := stub.Put(aliceAccount, ids[1], "stray.txt", []byte("left behind"), nil); err != nil {
		t.Fatal(err)
	}
	if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": ids[1], "bunker": true}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("delete of a gone chat: HTTP %d %s", w.Code, w.Body.String())
	}
	if stub.Files(aliceAccount, ids[1]) != nil {
		t.Error("the directory of a chat already gone was kept")
	}
}

// Moving a chat to the device deletes it from the cloud, so with keys it
// takes the chat's directory with it.
func TestMovingAChatToTheDeviceRemovesItsDirectory(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	stub := useBunker(h)
	seedBunker(t, h, key, stub)
	id := bunkerChats(t, rows, stub, 1)[0]
	copy := postRoute(h, "/v1/threads/transcript", api.Object{"key": keyBase64(key), "threadId": id}, "alice")
	revision := api.Str(api.Obj(api.Parsed(copy.Body.Bytes()))["revision"])
	if copy.Code != http.StatusOK || revision == "" {
		t.Fatalf("copy: HTTP %d %s", copy.Code, copy.Body.String())
	}
	if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": id, "revision": revision}, "alice"); w.Code != http.StatusOK {
		t.Fatalf("move: HTTP %d %s", w.Code, w.Body.String())
	}
	if stub.Files(aliceAccount, id) != nil || len(storedIDs(rows, &auth.Principal{ID: "alice"}, "chat")) != 0 {
		t.Errorf("the move left the directory %v and the chats %v", stub.Files(aliceAccount, id), storedIDs(rows, &auth.Principal{ID: "alice"}, "chat"))
	}
}

// A document a Bunker run could not read back for its prompt is noted as
// one to read from its file, not as text the prompt holds.
func TestADocumentNotReadBackIsNotedAsOneToReadFromItsFile(t *testing.T) {
	var prompt string
	h, rows, key := testChatHarness(t, capturePrompt(&prompt))
	useBunker(h)
	storedThread(rows, "alice", "chat-1", api.Object{"id": strings.Repeat("a", 36), "type": "document", "fileName": "gone.pdf", "encryptionKey": keyBase64(randomKey())})
	in := continueInput(key, "chat-1")
	in["bunker"] = true
	finishedRun(t, h, "/v1/threads/turn", in)
	// The prompt is the request's JSON, whose newlines are escaped.
	sent := strings.ReplaceAll(prompt, `\n`, "\n")
	if !strings.Contains(sent, "File: gone.pdf\nRead-only upload: /workspace/uploads/gone.pdf.md\nOriginal unavailable; extracted text only.\nText: not included; request the file with chatFiles") || strings.Contains(sent, "no longer available") {
		t.Fatalf("the prompt notes the document as %s", prompt)
	}
}

// A move refused while the chat's reply runs leaves the reply its files.
func TestAMoveRefusedWhileAReplyRunsKeepsTheDirectory(t *testing.T) {
	model, release := heldModel()
	h, rows, key := testChatHarness(t, model)
	t.Cleanup(release)
	stub := useBunker(h)
	seedBunker(t, h, key, stub)
	id := bunkerChats(t, rows, stub, 1)[0]
	copy := postRoute(h, "/v1/threads/transcript", api.Object{"key": keyBase64(key), "threadId": id}, "alice")
	revision := api.Str(api.Obj(api.Parsed(copy.Body.Bytes()))["revision"])
	in := sendInput(key)
	in["threadId"] = id
	run, err := h.engine.AcceptTurn(context.Background(), &auth.Principal{ID: "alice", JWT: "clerk-alice"}, chatCredential("alice"), key, requestOf[engine.TurnRequest](in))
	if err != nil {
		t.Fatal(err)
	}
	awaitFrame(t, run.Log, "TEXT_MESSAGE_CHUNK")
	w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": id, "revision": revision, "bunker": true}, "alice")
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "RUN_IN_FLIGHT") {
		t.Fatalf("move while a reply runs: HTTP %d %s", w.Code, w.Body.String())
	}
	if stub.Files(aliceAccount, id) == nil || len(stub.CallsOf("DeleteChat")) != 0 {
		t.Errorf("a refused move removed the directory: %v", opsOf(stub))
	}
	release()
	<-run.Finished
}

// A delete never creates a Bunker: keys for an account that has none, or
// sent to a harness that offers none, delete the chat as before.
func TestADeleteWithKeysButNoBunkerDeletesAsBefore(t *testing.T) {
	p := &auth.Principal{ID: "alice"}
	t.Run("no Bunker yet", func(t *testing.T) {
		h, rows, key := testChatHarness(t, nil)
		stub := useBunker(h)
		ids := bunkerChats(t, rows, nil, 2)
		if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": ids[0], "bunker": true}, "alice"); w.Code != http.StatusOK {
			t.Fatalf("delete: HTTP %d %s", w.Code, w.Body.String())
		}
		if w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key), "bunker": true}, "alice"); w.Code != http.StatusOK {
			t.Fatalf("delete-all: HTTP %d %s", w.Code, w.Body.String())
		}
		if got := opsOf(stub); !slices.Equal(got, []string{"Exists", "Exists"}) {
			t.Errorf("the deletes made the calls %v", got)
		}
		if _, ok := stub.Status(aliceAccount); ok {
			t.Error("a delete created a Bunker")
		}
		if left := storedIDs(rows, p, "chat"); len(left) != 0 {
			t.Errorf("the deletes left %v", left)
		}
	})
	t.Run("Bunkers not offered", func(t *testing.T) {
		h, rows, key := testChatHarness(t, nil)
		ids := bunkerChats(t, rows, nil, 2)
		if w := postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": ids[0], "bunker": true}, "alice"); w.Code != http.StatusOK {
			t.Fatalf("delete: HTTP %d %s", w.Code, w.Body.String())
		}
		if w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key), "bunker": true}, "alice"); w.Code != http.StatusOK {
			t.Fatalf("delete-all: HTTP %d %s", w.Code, w.Body.String())
		}
		if left := storedIDs(rows, p, "chat"); len(left) != 0 {
			t.Errorf("the deletes left %v", left)
		}
	})
}

// A Bunker that is starting, cannot be reached, or does not open with the
// keys refuses the delete with its error, and the chats stay as they were,
// files and all.
func TestABunkerThatCannotDeleteKeepsTheChats(t *testing.T) {
	for _, tc := range []struct {
		name      string
		condition bunkerstub.Condition
		other     bool
		code      string
	}{
		{"starting", bunkerstub.Starting, false, "BUNKER_STARTING"},
		{"unavailable", bunkerstub.Unavailable, false, "BUNKER_UNAVAILABLE"},
		{"wrong content key", bunkerstub.Ready, true, "KEY_MISMATCH"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, rows, key := testChatHarness(t, nil)
			stub := useBunker(h)
			seedBunker(t, h, key, stub)
			ids := bunkerChats(t, rows, stub, 2)
			stub.Set(tc.condition)
			sent := key
			if tc.other {
				sent = randomKey()
			}
			for _, route := range []api.Object{{"id": ids[0]}, {}} {
				path := "/v1/threads/delete"
				if len(route) == 0 {
					path = "/v1/threads/delete-all"
				}
				route["key"] = keyBase64(sent)
				w := postRoute(h, path, route, "alice")
				if w.Code == http.StatusOK || errorCode(w) != tc.code {
					t.Errorf("%s: HTTP %d %s, want %s", path, w.Code, w.Body.String(), tc.code)
				}
			}
			if left := storedIDs(rows, &auth.Principal{ID: "alice"}, "chat"); len(left) != 2 {
				t.Errorf("a refused delete left only %v", left)
			}
			for _, id := range ids {
				if stub.Files(aliceAccount, id) == nil {
					t.Errorf("a refused delete removed chat %s's directory", id)
				}
			}
		})
	}
}

// Deleting every chat with keys clears the Bunker on one connection; one
// that keeps the favorites, or deletes a project's chats, removes only the
// directories of the chats that go.
func TestDeletingEveryChatWithBunkerKeysClearsTheirDirectories(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	stub := useBunker(h)
	p := &auth.Principal{ID: "alice"}
	seedBunker(t, h, key, stub)
	ids := bunkerChats(t, rows, stub, 3)
	rows.rows[rowMapKey(p, "profile", "profile")] = domain.StoredRow{ID: "profile", ETag: "1", Data: api.Raw(api.Object{"pinnedChatIds": []string{ids[0]}})}

	w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key), "keepPinned": true, "bunker": true}, "alice")
	if w.Code != http.StatusOK || !slices.Equal(storedIDs(rows, p, "chat"), ids[:1]) {
		t.Fatalf("keeping favorites: HTTP %d %s, leaving %v", w.Code, w.Body.String(), storedIDs(rows, p, "chat"))
	}
	if got := opsOf(stub); !slices.Equal(got, []string{"Exists", "Connect", "DeleteChat", "DeleteChat", "Close"}) {
		t.Errorf("keeping favorites made the calls %v", got)
	}
	if got := stub.Chats(aliceAccount); !slices.Equal(got, ids[:1]) {
		t.Errorf("keeping favorites left the directories %v", got)
	}

	if err := stub.Put(aliceAccount, ids[1], "stray.txt", []byte("left behind"), nil); err != nil {
		t.Fatal(err)
	}
	before := len(stub.Calls())
	w = postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key)}, "alice")
	if w.Code != http.StatusOK || len(storedIDs(rows, p, "chat")) != 0 {
		t.Fatalf("every chat: HTTP %d %s, leaving %v", w.Code, w.Body.String(), storedIDs(rows, p, "chat"))
	}
	if got := opsOf(stub)[before:]; !slices.Equal(got, []string{"Exists", "Connect", "DeleteChat", "Close"}) {
		t.Errorf("deleting every chat made the calls %v", got)
	}
	if got := stub.Chats(aliceAccount); !slices.Equal(got, ids[1:2]) {
		t.Errorf("deleting every chat left the directories %v", got)
	}
}

func TestTransferReservesTheCopiedRevisionBeforeRemovingFiles(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	stub := useBunker(h)
	seedBunker(t, h, key, stub)
	in := bunkerTurn(key)
	id := api.Str(in["threadId"])
	finishedRun(t, h, "/v1/threads/turn", in)
	if err := stub.Put(aliceAccount, id, "work.txt", []byte("saved"), nil); err != nil {
		t.Fatal(err)
	}
	move := func(revision string) *httptest.ResponseRecorder {
		return postRoute(h, "/v1/threads/delete", api.Object{"key": keyBase64(key), "id": id, "revision": revision}, "alice")
	}
	copied := func() string {
		w := postRoute(h, "/v1/threads/transcript", api.Object{"key": keyBase64(key), "threadId": id}, "alice")
		revision := api.Str(api.Obj(api.Parsed(w.Body.Bytes()))["revision"])
		if w.Code != http.StatusOK || revision == "" {
			t.Fatalf("transcript: HTTP %d", w.Code)
		}
		return revision
	}
	stale := copied()
	finishedRun(t, h, "/v1/threads/turn", bunkerTurnOf(key, id))
	if w := move(stale); w.Code != http.StatusConflict || errorCode(w) != "REVISION_CONFLICT" || string(stub.Files(aliceAccount, id)["work.txt"]) != "saved" {
		t.Fatalf("stale move: HTTP %d %s, files %v", w.Code, w.Body.String(), stub.Files(aliceAccount, id))
	}
	if w := move(copied()); w.Code != http.StatusOK || stub.Files(aliceAccount, id) != nil {
		t.Fatalf("fresh move: HTTP %d %s, files %v", w.Code, w.Body.String(), stub.Files(aliceAccount, id))
	}
}

func storedThreadRow(t *testing.T, rows *memoryRows, key auth.ContentKey, id string) *domain.ThreadRow {
	t.Helper()
	row, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", id)
	if err != nil {
		t.Fatal(err)
	}
	return mustRead(domain.ReadThreadRow(row))
}

// A research turn that opts into the Bunker lists large uploaded files in
// the working directory so remote_bash can inspect them; one from a client
// that does not send bunker: true still reads the full text inline.
func TestAResearchStagesLargeFilesInBunkerWhenOptedInAndInlinesOtherwise(t *testing.T) {
	lighthouses(t, "Maine has 65 lighthouses.")
	model := scripted(
		toolCallChunk(0, "s1", "web_search", `{"query":"maine"}`)+
			chatBashCall(1, "b1", "wc /workspace/uploads/large.txt", "Reading uploaded large file", "large.txt"),
		contentChunk("Checked."),
		contentChunk("Checked."),
		contentChunk("Maine has 65 lighthouses."),
		contentChunk("Plain reply."),
		contentChunk("Plain reply."),
		contentChunk("Plain reply."),
	)
	h, rows, key := testChatHarness(t, model.ServeHTTP)
	h.models.Catalog.Get().Models[0]["budgetWindow"] = 65536
	stub := useBunker(h)

	withBunker := bunkerTurn(key)
	api.Obj(withBunker["options"])["research"] = true
	withBunker["content"] = "first question"
	withBunker["attachments"] = []any{uploaded(t, h, key, "large.txt", []byte(largeText), nil)}
	chatID := api.Str(withBunker["threadId"])
	finishedRun(t, h, "/v1/threads/turn", withBunker)
	bunkerPromptText := string(api.Raw(model.sent()[0]["messages"]))
	if strings.Contains(bunkerPromptText, largeTail) || !strings.Contains(bunkerPromptText, "Read-only upload: /workspace/uploads/large.txt") {
		t.Fatalf("a Bunker research read its large file as:\n%.400s", bunkerPromptText)
	}
	if got := string(lastInputs(t, stub)["large.txt"]); got != largeText || len(stub.Files(aliceAccount, chatID)) != 0 {
		t.Fatalf("expected read-only large.txt (%d bytes), got %d bytes", len(largeText), len(got))
	}

	rows.cp.Mu.Lock()
	delete(rows.cp.ResearchStarts, "alice")
	rows.cp.Mu.Unlock()
	before := len(model.sent())
	withoutBunker := researchInput(key)
	withoutBunker["content"] = "second question"
	withoutBunker["attachments"] = []any{uploaded(t, h, key, "large.txt", []byte(largeText), nil)}
	finishedRun(t, h, "/v1/threads/turn", withoutBunker)
	inlineText := string(api.Raw(model.sent()[before]["messages"]))
	if !strings.Contains(inlineText, largeTail) || strings.Contains(inlineText, "Read-only upload:") {
		t.Fatalf("a non-Bunker research read its large file as:\n%.400s", inlineText)
	}
}

// A compaction with Bunker keys summarizes the chat's documents as it did
// before Bunkers.
func TestACompactionWithBunkerKeysReadsLargeFilesAsBefore(t *testing.T) {
	h, _, key, _, _ := filesHarness(t)
	useBunker(h)
	var asked []string
	h.compactWith(func(task, text string) (string, error) {
		if task == summarize.Compaction.Name {
			asked = append(asked, text)
		}
		return compactionOf("The user shared a large file."), nil
	})
	first := bunkerTurn(key)
	first["content"] = "first question"
	first["attachments"] = []any{uploaded(t, h, key, "large.txt", []byte(largeText), nil)}
	finishedRun(t, h, "/v1/threads/turn", first)
	chat := api.Str(first["threadId"])
	later := bunkerTurnOf(key, chat)
	later["content"] = "second question"
	finishedRun(t, h, "/v1/threads/turn", later)
	compact := compactInput(key, chat)
	compact["bunker"] = true
	finishedRun(t, h, "/v1/threads/turn", compact)
	if len(asked) != 1 || !strings.Contains(asked[0], largeTail) || strings.Contains(asked[0], "Read-only upload:") {
		t.Fatalf("the compaction summarized %d texts: %.400q", len(asked), asked)
	}
}
