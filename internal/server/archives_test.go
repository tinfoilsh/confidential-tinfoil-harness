package server

import (
	"archive/zip"
	"bufio"
	"bytes"
	"compress/flate"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

type formPart struct {
	name, filename string
	data           []byte
}

func optionsPart(options api.Object) formPart {
	return formPart{name: "options", data: api.Raw(options)}
}
func threadPart(thread any) formPart { return formPart{name: "thread", data: api.Raw(thread)} }

func archiveRoute(h *harness, path, user string, parts ...formPart) *httptest.ResponseRecorder {
	return archiveRequest(h, path, func(r *http.Request) { signIn(r, user) }, parts...)
}

// archiveRequest posts an archive form with the credentials sign sets.
func archiveRequest(h *harness, path string, sign func(*http.Request), parts ...formPart) *httptest.ResponseRecorder {
	body, contentType := archiveForm(parts...)
	r := httptest.NewRequest("POST", path, bytes.NewReader(body))
	r.Header.Set("Content-Type", contentType)
	sign(r)
	w := httptest.NewRecorder()
	h.routes().ServeHTTP(w, r)
	return w
}

// archiveForm is a multipart body of parts and its content type.
func archiveForm(parts ...formPart) ([]byte, string) {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for _, part := range parts {
		var w io.Writer
		if part.filename != "" {
			w, _ = form.CreateFormFile(part.name, part.filename)
		} else {
			w, _ = form.CreateFormField(part.name)
		}
		w.Write(part.data)
	}
	form.Close()
	return body.Bytes(), form.FormDataContentType()
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// unzipped is an archive's entries by name, in the order it holds them.
func unzipped(t *testing.T, data []byte) (map[string][]byte, []string) {
	t.Helper()
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("not a ZIP archive: %v: %.200s", err, data)
	}
	files, names := map[string][]byte{}, []string{}
	for _, f := range zr.File {
		r, _ := f.Open()
		b, _ := io.ReadAll(r)
		r.Close()
		files[f.Name] = b
		names = append(names, f.Name)
	}
	return files, names
}

type imported struct {
	threads []domain.Thread
	// originals are the original bytes of the threads' images by attachment
	// id, which a client keeps apart from its threads.
	originals map[string][]byte
	done      *archives.ImportDone
}

// importOf posts an archive to /v1/import and reads its lines.
func importOf(t *testing.T, h *harness, user string, archive []byte, name string, options api.Object) imported {
	t.Helper()
	return importLines(t, archiveRoute(h, "/v1/import", user, optionsPart(options), formPart{name: "file", filename: name, data: archive}))
}

// importLines reads the lines an import answered with.
func importLines(t *testing.T, w *httptest.ResponseRecorder) imported {
	t.Helper()
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("import: HTTP %d: %s", w.Code, w.Body.String())
	}
	out := imported{originals: map[string][]byte{}}
	reader := bufio.NewReader(w.Body)
	for {
		raw, readErr := reader.ReadBytes('\n')
		if len(raw) == 0 && readErr == io.EOF {
			break
		}
		if readErr != nil && readErr != io.EOF {
			t.Fatalf("read import line: %v", readErr)
		}
		raw = bytes.TrimSpace(raw)
		if len(raw) == 0 {
			continue
		}
		var line struct {
			Thread *domain.Thread       `json:"thread"`
			Done   *archives.ImportDone `json:"done"`
		}
		var originals struct {
			Thread *archives.ImportThread `json:"thread"`
		}
		if err := json.Unmarshal(raw, &line); err != nil || json.Unmarshal(raw, &originals) != nil || out.done != nil {
			t.Fatalf("a line after the last, or not JSON: %s", raw)
		}
		switch {
		case line.Thread != nil:
			out.threads = append(out.threads, *line.Thread)
			for _, m := range originals.Thread.Messages {
				for _, a := range m.Attachments {
					if a.OriginalBase64 != "" {
						out.originals[a.ID] = base64Bytes(t, a.OriginalBase64)
					}
				}
			}
		case line.Done != nil:
			out.done = line.Done
		default:
			t.Fatalf("import failed: %s", raw)
		}
		if readErr == io.EOF {
			break
		}
	}
	if out.done == nil {
		t.Fatalf("the import never said it was done: %s", w.Body.String())
	}
	return out
}

// cloudImportHarness is a chat harness whose test key is the registered
// content key, which a cloud import stores under.
func cloudImportHarness(t *testing.T) (*harness, *memoryRows, auth.ContentKey) {
	t.Helper()
	h, rows, key := testChatHarness(t, nil)
	rows.cp.Mu.Lock()
	rows.cp.CurrentKeyID = keyIDOf(key)
	rows.cp.Mu.Unlock()
	return h, rows, key
}

// importStatus is an import job as its client polls it.
type importStatus struct {
	JobID  string `json:"jobId"`
	Status string `json:"status"`
	archives.ImportReport
}

// importStatusOf reads a job's status as a client does.
func importStatusOf(t *testing.T, h *harness, user, jobID string) (importStatus, *httptest.ResponseRecorder) {
	t.Helper()
	w := postRoute(h, "/v1/import/status", api.Object{"jobId": jobID}, user)
	var status importStatus
	if w.Code == 200 {
		if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
	}
	return status, w
}

// importEnded is the status of a user's import once its job has ended,
// which a client polls for; an import that failed fails the test.
func importEnded(t *testing.T, h *harness, user string, done *archives.ImportDone) importStatus {
	t.Helper()
	if done == nil || done.JobID == nil {
		t.Fatalf("the import started no cloud job: %+v", done)
	}
	job := h.archives.Imports.Get(user)
	if job == nil || job.ID() != *done.JobID {
		t.Fatalf("the harness runs no job %s for %s", *done.JobID, user)
	}
	<-job.Done()
	status, w := importStatusOf(t, h, user, *done.JobID)
	if w.Code != 200 || status.Status != "completed" || status.FailureReason != "" {
		t.Fatalf("import status: HTTP %d %s", w.Code, w.Body.String())
	}
	return status
}

// storedChats are a user's stored chats read as the harness reads them.
func storedChats(rows *memoryRows, user string) map[string]domain.Thread {
	chats := map[string]domain.Thread{}
	page, _ := rows.List(context.Background(), &auth.Principal{ID: user}, rows.key, "chat", "", "", 0)
	for _, row := range page.Rows {
		t := mustRead(domain.ReadThreadRow(&row)).Thread
		chats[t.Title] = t
	}
	return chats
}

func base64Bytes(t *testing.T, encoded string) []byte {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func pngFixture(t *testing.T, w, h int, shade uint8) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for i := range img.Pix {
		img.Pix[i] = shade
	}
	var b bytes.Buffer
	if err := png.Encode(&b, img); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// decodedImage is the format and size of an image given as base64.
func decodedImage(encoded string) string {
	data, _ := base64.StdEncoding.DecodeString(encoded)
	config, format, err := image.DecodeConfig(bytes.NewReader(data))
	return fmt.Sprintf("%s %dx%d %v", format, config.Width, config.Height, err)
}

// withEntries is an archive with the contents of some of its entries
// replaced.
func withEntries(t *testing.T, archive []byte, replaced map[string][]byte) []byte {
	t.Helper()
	files, names := unzipped(t, archive)
	for name := range replaced {
		if _, ok := files[name]; !ok {
			t.Fatalf("the archive holds no %s", name)
		}
		files[name] = replaced[name]
	}
	var out bytes.Buffer
	zw := zip.NewWriter(&out)
	for _, name := range names {
		w, _ := zw.Create(name)
		w.Write(files[name])
	}
	zw.Close()
	return out.Bytes()
}

// withBackupEntries is a native backup with the contents of some of its
// entries replaced, and its manifest listing them as they are.
func withBackupEntries(t *testing.T, archive []byte, replaced map[string][]byte) []byte {
	t.Helper()
	files, _ := unzipped(t, archive)
	var manifest archives.BackupManifest
	if err := json.Unmarshal(files[archives.ManifestPath], &manifest); err != nil {
		t.Fatal(err)
	}
	for i, file := range manifest.Files {
		if data, ok := replaced[file.Path]; ok {
			manifest.Files[i].SHA256, manifest.Files[i].SizeBytes = api.HashHex(data), int64(len(data))
		}
	}
	replaced[archives.ManifestPath] = api.Raw(manifest)
	return withEntries(t, archive, replaced)
}

// A backup holds the cloud and the device: export it, import it elsewhere,
// and the cloud holds the same projects and chats while the device gets its
// chats back with the copies uploads make of their images, and the
// originals beside them.
func TestNativeBackupRoundTrips(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	alice := &auth.Principal{ID: "alice"}
	project := "project-1"
	rows.rows[rowMapKey(alice, "project", project)] = domain.StoredRow{ID: project, ETag: "1", Data: api.Raw(api.Object{"name": "Research", "description": "Notes", "systemInstructions": "Cite sources", "color": "teal", "createdAt": "2026-01-01T00:00:00Z"})}
	rows.rows[rowMapKey(alice, "project_document", project+"/doc-1")] = domain.StoredRow{ID: project + "/doc-1", ETag: "1", Data: api.Raw(api.Object{"filename": "paper.md", "contentType": "text/markdown", "sizeBytes": 12, "content": "Paper text"}), Project: &project, ProjectSet: true}
	stored := pngFixture(t, 8, 6, 40)
	imageID, imageKey := seedAttachment(rows, "alice", "chat-1", stored)
	docID, docKey := seedAttachment(rows, "alice", "chat-1", []byte(`{"textContent":"Stored document"}`))
	timeline := []domain.Block{{ID: "think", Type: "thinking", Content: "Check sources"}, {ID: "call", Type: "tool_call", ToolCallID: "call", Name: "web_search", Arguments: `{"query":"growth"}`, Complete: true, Result: api.Raw(api.Object{"query": "growth", "results": []api.Object{{"url": "https://example.com", "title": "Example"}}})}, {ID: "text", Type: "content", Content: "It grew."}}
	cloudChat := api.Object{"title": "Evidence", "titleState": "manual", "createdAt": "2026-01-02T00:00:00Z", "updatedAt": "2026-01-02T01:00:00Z", "model": "kimi-k3", "pinned": true, "messages": []any{
		api.Object{"id": "m1", "role": "user", "createdAt": "2026-01-02T00:00:00Z", "content": "Explain", "attachments": []any{
			api.Object{"id": imageID, "kind": "image", "fileName": "chart.png", "mimeType": "image/png", "encryptionKey": imageKey, "thumbnail": "dGh1bWI=", "description": "A chart"},
			api.Object{"id": docID, "kind": "document", "fileName": "report.txt", "mimeType": "text/plain", "encryptionKey": docKey},
			api.Object{"id": strings.Repeat("e", 36), "kind": "image", "fileName": "gone.png", "encryptionKey": keyBase64(randomKey())},
		}},
		api.Object{"id": "m2", "role": "assistant", "createdAt": "2026-01-02T00:01:00Z", "content": "It grew.", "timeline": timeline, "annotations": []any{api.Object{"type": "url_citation", "url_citation": api.Object{"url": "https://example.com", "title": "Example", "start_index": 0, "end_index": 2}}}},
	}}
	rows.rows[rowMapKey(alice, "chat", "chat-1")] = domain.StoredRow{ID: "chat-1", ETag: "1", Data: api.Raw(cloudChat), Project: &project, ProjectSet: true}

	modelCopy, original, page := pngFixture(t, 4, 4, 90), pngFixture(t, 2048, 1024, 90), pngFixture(t, 3, 9, 200)
	device := api.Object{"id": "9999990000000_00000000-0000-4000-8000-00000000000d", "title": "On my device", "titleState": "generated", "createdAt": "2026-02-01T00:00:00Z", "updatedAt": "2026-02-01T00:00:00Z", "model": "auto", "webSearchEnabled": false, "messages": []any{
		api.Object{"id": "d1", "role": "user", "createdAt": "2026-02-01T00:00:00Z", "content": "Look", "attachments": []any{
			api.Object{"id": "att_photo", "kind": "image", "fileName": "photo.png", "mimeType": "image/jpeg", "size": 900, "thumbnail": "dGh1bWI=", "base64": base64.StdEncoding.EncodeToString(modelCopy)},
			api.Object{"id": "att_scan", "kind": "document", "fileName": "scan.pdf", "mimeType": "application/pdf", "textContent": "Scanned", "pages": []any{api.Object{"page": 1, "text": "One", "is_scanned": true, "image": base64.StdEncoding.EncodeToString(page)}}},
		}},
		api.Object{"id": "d2", "role": "assistant", "createdAt": "2026-02-01T00:00:01Z", "content": "Seen", "timeline": []any{api.Object{"id": "d2-content", "type": "content", "content": "Seen"}}},
	}}
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native", "key": keyBase64(key)}), threadPart(device), formPart{name: "file", filename: "att_photo", data: original})
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/zip" {
		t.Fatalf("export: HTTP %d: %s", w.Code, w.Body.String())
	}
	files, _ := unzipped(t, w.Body.Bytes())
	var manifest archives.BackupManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	for _, file := range manifest.Files {
		if data, ok := files[file.Path]; !ok || api.HashHex(data) != file.SHA256 || int64(len(data)) != file.SizeBytes || archives.BackupKind(file.Path) != file.Kind {
			t.Fatalf("the manifest does not describe %s", file.Path)
		}
	}
	want := archives.BackupCounts{Projects: 1, ProjectDocuments: 1, CloudChats: 1, LocalChats: 1, Relationships: 5, Images: 3, Files: len(files) - 1}
	if manifest.Format != archives.NativeBackupFormat || manifest.Version != 4 || manifest.Counts != want || len(manifest.Files) != len(files)-1 || manifest.Complete ||
		len(manifest.Omissions) != 1 || manifest.Omissions[0].ParentSourceID != "chat-1" || len(manifest.Warnings) != 1 || manifest.Warnings[0].Count != 1 {
		t.Fatalf("manifest: %+v", manifest)
	}

	restored, restoredRows, _ := cloudImportHarness(t)
	result := importOf(t, restored, "alice", w.Body.Bytes(), "tinfoil-backup.zip", api.Object{"target": "cloud", "key": keyBase64(key)})
	if result.done.JobID == nil || len(result.threads) != 1 || !reflect.DeepEqual(result.done.Warnings, []string{"The backup left out 1 items when it was made."}) {
		t.Fatalf("restore: %+v %v", result.done, result.threads)
	}
	status := importEnded(t, restored, "alice", result.done)
	if status.Phase != "complete" || status.Imported != 3 || status.Failed != 0 || status.Total != 3 || len(status.Warnings) != 0 ||
		!reflect.DeepEqual(status.Counts, map[string]archives.ImportKindCounts{"project": {Imported: 1}, "document": {Imported: 1}, "chat": {Imported: 1}}) {
		t.Fatalf("job status: %+v", status)
	}
	thread := result.threads[0]
	photo, scan := thread.Messages[0].Attachments[0], thread.Messages[0].Attachments[1]
	if !domain.RowIDPattern.MatchString(thread.ID) || thread.ID == device["id"] || thread.Title != "On my device" || thread.WebSearchEnabled || len(thread.Messages) != 2 || thread.Messages[1].Content != "Seen" {
		t.Fatalf("device chat: %+v", thread)
	}
	if decodedImage(photo.Base64) != "jpeg 4x4 <nil>" || !bytes.Equal(result.originals[photo.ID], original) || photo.MimeType != "image/png" || !bytes.Equal(base64Bytes(t, scan.Pages[0].Image), page) || scan.TextContent != "Scanned" {
		t.Fatalf("device chat lost its images: %+v %+v", photo, scan)
	}
	again := importOf(t, restored, "alice", w.Body.Bytes(), "tinfoil-backup.zip", api.Object{"target": "device"})
	if len(again.threads) != 2 || again.threads[1].ID != thread.ID || again.done.JobID != nil {
		t.Fatalf("a second restore named the device chat anew, or kept cloud chats off the device: %+v", again)
	}

	chats := storedChats(restoredRows, "alice")
	chat, ok := chats["Evidence"]
	if !ok || len(chat.Messages) != 2 || !chat.Pinned || chat.Model != "kimi-k3" || chat.TitleState != "manual" || chat.ImportedFrom == nil || chat.ImportedFrom.Source != manifest.BackupID || chat.ImportedFrom.SourceID != "chat-1" {
		t.Fatalf("cloud chat: %+v", chats)
	}
	// The stored chat records where it came from; its client is not told.
	if view := postRoute(restored, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": chat.ID}, "alice"); view.Code != 200 || strings.Contains(view.Body.String(), "_restore") {
		t.Fatalf("the restored chat's view: HTTP %d %s", view.Code, view.Body.String())
	}
	if !reflect.DeepEqual(api.Parsed(api.Raw(chat.Messages[1].Timeline)), api.Parsed(api.Raw(mustRead(domain.ReadThread("chat-1", api.Raw(cloudChat))).Messages[1].Timeline))) || len(chat.Messages[1].Annotations) != 1 {
		t.Fatalf("the reply changed: %s", api.Raw(chat.Messages[1]))
	}
	attachments := chat.Messages[0].Attachments
	if len(attachments) != 2 || attachments[0].Description != "A chart" || attachments[0].Thumbnail != "dGh1bWI=" || !bytes.Equal(attachmentBytes(t, restoredRows, attachments[0]), stored) || attachments[1].TextContent != "Stored document" {
		t.Fatalf("cloud attachments: %+v", attachments)
	}
	projects, _ := restoredRows.List(context.Background(), alice, key, "project", "", "", 0)
	if len(projects.Rows) != 1 || domain.ValueOr(chat.ProjectID, "") != projects.Rows[0].ID {
		t.Fatalf("the chat lost its project: %v", chat.ProjectID)
	}
	restoredProject := mustRead(domain.ReadProject(&projects.Rows[0]))
	docs, _ := restored.store.ProjectDocuments(context.Background(), alice, key, restoredProject.ID, store.RefuseUnreadable)
	if restoredProject.Name != "Research" || restoredProject.SystemInstructions != "Cite sources" || domain.ValueOr(restoredProject.Color, "") != "teal" || len(docs) != 1 || docs[0].Content != "Paper text" || docs[0].Filename != "paper.md" {
		t.Fatalf("project: %+v %+v", restoredProject, docs)
	}
}

// A backup holds the largest image uploads take, and its writer refuses
// what no restore would take: an image or a whole backup that is larger,
// or an entry it already holds.
func TestBackupsHoldWhatRestoresTake(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	largest := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, attach.ImageUploads.MaxBytes-8)...)
	device := api.Object{"id": "local-chat", "title": "Large photo", "messages": []any{api.Object{"id": "m", "role": "user", "content": "Look", "attachments": []any{api.Object{"id": "att_large", "kind": "image", "fileName": "large.png"}}}}}
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native"}), threadPart(device), formPart{name: "file", filename: "att_large", data: largest})
	if w.Code != 200 {
		t.Fatalf("export: HTTP %d %.300s", w.Code, w.Body.String())
	}
	result := importOf(t, h, "alice", w.Body.Bytes(), "tinfoil-backup.zip", api.Object{"target": "device"})
	if len(result.threads) != 1 || len(result.threads[0].Messages[0].Attachments) != 1 || !bytes.Equal(result.originals[result.threads[0].Messages[0].Attachments[0].ID], largest) {
		t.Fatalf("the largest image was not restored: %+v", result.done)
	}

	tooLarge := func(err error) bool { return err != nil && api.AsError(err).Code == "ARCHIVE_TOO_LARGE" }
	if err := archives.NewBackupWriter(io.Discard).Add("images", archives.BackupImagePath("larger", ".bin"), append(largest, 0)); !tooLarge(err) {
		t.Fatalf("a backup held an image no restore takes: %v", err)
	}
	b, written := archives.NewBackupWriter(io.Discard), 0
	for ; written+len(largest) <= archives.MaxArchiveExpansion; written += len(largest) {
		if err := b.Add("images", archives.BackupImagePath(strconv.Itoa(written), ".bin"), largest); err != nil {
			t.Fatalf("a backup of %d bytes was refused: %v", written+len(largest), err)
		}
	}
	if err := b.Add("images", archives.BackupImagePath("past", ".bin"), largest); !tooLarge(err) {
		t.Fatalf("a backup expanded past what a restore takes: %v", err)
	}
	twice, entry := archives.NewBackupWriter(io.Discard), archives.BackupEntityPath("cloud_chats", "chat-1")
	if err := twice.Add("cloud_chats", entry, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err := twice.Add("cloud_chats", entry, []byte("{}")); err == nil {
		t.Fatal("a backup held an entry twice")
	}
}

// A device chat a backup cannot restore fails the restore before anything
// goes to the cloud.
func TestARestoreReadsDeviceChatsBeforeStoringTheCloud(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat-1")] = domain.StoredRow{ID: "chat-1", ETag: "1", Data: api.Raw(api.Object{"title": "Stored", "messages": []any{api.Object{"id": "m", "role": "user", "content": "hi"}}})}
	device := api.Object{"id": "local-chat", "title": "On my device", "messages": []any{api.Object{"id": "d", "role": "user", "content": "hello", "attachments": []api.Object{
		{"id": "notes", "kind": "document", "fileName": "notes.pdf", "mimeType": "application/pdf", "textContent": "notes"},
	}}}}
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native", "key": keyBase64(key)}), threadPart(device), formPart{name: "file", filename: "notes", data: []byte("original")})
	if w.Code != 200 {
		t.Fatalf("export: HTTP %d %s", w.Code, w.Body.String())
	}
	for refusal, tc := range map[string]struct {
		status int
		chat   []byte
	}{
		"a chat is filed under another id": {http.StatusBadRequest, api.Raw(api.Object{"id": "another-chat", "title": "On my device"})},
		"missing attachment original":      {http.StatusBadRequest, []byte(`{"id":"local-chat","messages":[{"role":"user","attachments":[{"originalPath":"originals/id-00.bin"}]}]}`)},
		"IMPORT_TOO_LARGE":                 {http.StatusRequestEntityTooLarge, []byte(`{"id":"local-chat","messages":[` + strings.Repeat("{},", domain.MaxRecordValues) + `{}]}`)},
	} {
		archive := withBackupEntries(t, w.Body.Bytes(), map[string][]byte{archives.BackupEntityPath("local_chats", "local-chat"): tc.chat})
		restored, restoredRows, _ := cloudImportHarness(t)
		r := archiveRoute(restored, "/v1/import", "alice", optionsPart(api.Object{"target": "cloud", "key": keyBase64(key)}), formPart{name: "file", filename: "backup.zip", data: archive})
		if r.Code != tc.status || !strings.Contains(r.Body.String(), refusal) {
			t.Fatalf("restore: HTTP %d %.300s, want %d %s", r.Code, r.Body.String(), tc.status, refusal)
		}
		if stored := storedChats(restoredRows, "alice"); len(stored) != 0 || restored.archives.Imports.Get("alice") != nil {
			t.Fatalf("a restore refused for %q stored the cloud's chats: %v", refusal, stored)
		}
	}
}

// A cloud import stores rows under the registered content key alone, so
// one under another key is refused before the archive is read.
func TestACloudImportUnderAnUnregisteredKeyIsRefused(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	for name, offered := range map[string]auth.ContentKey{"another key": randomKey(), "the key once replaced": key} {
		if name == "the key once replaced" {
			rows.cp.Mu.Lock()
			rows.cp.CurrentKeyID = keyIDOf(randomKey())
			rows.cp.Mu.Unlock()
		}
		w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "cloud", "key": keyBase64(offered)}), formPart{name: "file", filename: "projects.json", data: fixture(t, "claude-projects.json")})
		if e := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"]); w.Code != http.StatusConflict || e["code"] != "KEY_MISMATCH" || e["keyId"] == "" {
			t.Fatalf("an import under %s: HTTP %d %s", name, w.Code, w.Body.String())
		}
	}
	if stored, _ := rows.List(context.Background(), &auth.Principal{ID: "alice"}, key, "project", "", "", 0); len(stored.Rows) != 0 || h.archives.Imports.Get("alice") != nil {
		t.Fatalf("a refused import stored %d projects", len(stored.Rows))
	}
}

// A restore counts each image it leaves out as not a supported image once,
// whether an attachment, a scanned page or an old message showed it.
func TestRestoresCountTheImagesTheyLeaveOut(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	notImage := base64.StdEncoding.EncodeToString([]byte("plain text, not an image"))
	device := api.Object{"id": "local-chat", "title": "Pictures", "messages": []any{api.Object{"id": "m", "role": "user", "content": "Look", "attachments": []any{
		api.Object{"id": "att_photo", "kind": "image", "fileName": "photo.png", "base64": notImage},
		api.Object{"id": "att_scan", "kind": "document", "fileName": "scan.pdf", "textContent": "Scanned", "pages": []any{api.Object{"page": 1, "text": "One", "image": notImage}}},
	}}}}
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native"}), threadPart(device))
	if w.Code != 200 {
		t.Fatalf("export: HTTP %d %s", w.Code, w.Body.String())
	}
	result := importOf(t, h, "alice", w.Body.Bytes(), "tinfoil-backup.zip", api.Object{"target": "device"})
	if want := []string{"2 images were left out: the archive does not hold them, or they are not supported images."}; !reflect.DeepEqual(result.done.Warnings, want) {
		t.Fatalf("warnings: %v", result.done.Warnings)
	}

	old := withBackupEntries(t, fixture(t, "web-backup-v1.zip"), map[string][]byte{archives.BackupImagePath("legacy:local-1:0:0", ".bin"): []byte("plain text, not an image")})
	result = importOf(t, h, "alice", old, "backup.zip", api.Object{"target": "device"})
	if len(result.done.Warnings) != 3 || !strings.HasPrefix(result.done.Warnings[0], "1 images were left out") {
		t.Fatalf("warnings of an old backup: %v", result.done.Warnings)
	}
}

// An image an old message showed is restored as the type its bytes are,
// whatever type the message named.
func TestOldBackupImagesKeepTheirType(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	var photo bytes.Buffer
	if err := jpeg.Encode(&photo, image.NewGray(image.Rect(0, 0, 4, 4)), nil); err != nil {
		t.Fatal(err)
	}
	backup := withBackupEntries(t, fixture(t, "web-backup-v1.zip"), map[string][]byte{archives.BackupImagePath("legacy:local-1:0:0", ".bin"): photo.Bytes()})
	result := importOf(t, h, "alice", backup, "backup.zip", api.Object{"target": "device"})
	for _, thread := range result.threads {
		if thread.Title != "Old device chat" {
			continue
		}
		if pictures := thread.Messages[0].Attachments; len(pictures) != 2 || pictures[1].MimeType != "image/jpeg" || !bytes.Equal(result.originals[pictures[1].ID], photo.Bytes()) {
			t.Fatalf("the old picture: %+v", pictures)
		}
		return
	}
	t.Fatalf("the old chat was not restored: %d chats", len(result.threads))
}

// Backups the web app made before the harness wrote them hold chats in its
// old format, including chats it kept on the device.
func TestWebAppBackupsRestore(t *testing.T) {
	green, blue := "web-backup green", "web-backup blue"
	for _, tc := range []struct {
		fixture  string
		warnings []string
	}{
		{"web-backup-v1.zip", []string{}},
		{"web-backup-v2.zip", []string{"The backup left out 1 items when it was made."}},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			h, rows, key := cloudImportHarness(t)
			result := importOf(t, h, "alice", fixture(t, tc.fixture), tc.fixture, api.Object{"target": "cloud", "key": keyBase64(key)})
			if result.done.JobID == nil || !reflect.DeepEqual(result.done.Warnings, tc.warnings) || len(result.threads) != 2 {
				t.Fatalf("restore: %+v, %d device chats", result.done, len(result.threads))
			}
			if status := importEnded(t, h, "alice", result.done); status.Imported != 3 || status.Total != 3 {
				t.Fatalf("job status: %+v", status)
			}
			legacy, scanned := result.threads[0], result.threads[1]
			if legacy.Title != "Old device chat" || scanned.Title != "Scanned notes" {
				t.Fatalf("device chats: %s, %s", legacy.Title, scanned.Title)
			}
			pictures := legacy.Messages[0].Attachments
			if len(pictures) != 2 || pictures[0].TextContent != "Legacy document text" || pictures[1].Kind != "image" || !strings.HasPrefix(string(result.originals[pictures[1].ID]), "\x89PNG") {
				t.Fatalf("%s: the legacy picture was lost: %+v", green, pictures)
			}
			reply := legacy.Messages[1].Timeline
			if len(reply) != 3 || reply[0].Content != "It is green" || reply[1].Name != "web_search" || reply[1].Display == nil || reply[1].Display.Query != "green squares" || reply[2].Content != "A green square." {
				t.Fatalf("the old reply was not read: %s", api.Raw(reply))
			}
			scan := scanned.Messages[0].Attachments[0]
			if scan.TextContent != "Scanned text" || len(scan.Pages) != 1 || !strings.HasPrefix(string(base64Bytes(t, scan.Pages[0].Image)), "\x89PNG") {
				t.Fatalf("%s: the scanned page was lost: %+v", blue, scanned.Messages)
			}

			chat := storedChats(rows, "alice")["Evidence"]
			if len(chat.Messages) != 2 || chat.ProjectID == nil || chat.Model != "gpt-oss-120b" {
				t.Fatalf("cloud chat: %+v", chat)
			}
			image := chat.Messages[0].Attachments[0]
			if image.Description != "A red chart" || image.FileName != "chart.png" || !strings.HasPrefix(string(attachmentBytes(t, rows, image)), "\x89PNG") {
				t.Fatalf("cloud image: %+v", image)
			}
			names := []string{}
			for _, block := range chat.Messages[1].Timeline {
				names = append(names, block.Type+":"+block.Name)
			}
			if strings.Join(names, " ") != "thinking: tool_call:web_search tool_call:web_fetch tool_call:python content:" || len(chat.Messages[1].Annotations) != 1 {
				t.Fatalf("the old timeline was not read: %v", names)
			}
			projects, _ := rows.List(context.Background(), &auth.Principal{ID: "alice"}, key, "project", "", "", 0)
			docs, _ := h.store.ProjectDocuments(context.Background(), &auth.Principal{ID: "alice"}, key, *chat.ProjectID, store.RefuseUnreadable)
			if len(projects.Rows) != 1 || mustRead(domain.ReadProject(&projects.Rows[0])).Name != "Research" || len(docs) != 1 || docs[0].Content != "Extracted paper text" {
				t.Fatalf("project: %v %v", projects.Rows, docs)
			}
		})
	}
	h, _, _ := testChatHarness(t, nil)
	result := importOf(t, h, "alice", fixture(t, "web-backup-v1.zip"), "backup.zip", api.Object{"target": "device"})
	if len(result.threads) != 3 || result.threads[0].Title != "Evidence" || result.threads[0].ProjectID != nil || result.done.JobID != nil ||
		!reflect.DeepEqual(result.done.Warnings, []string{"Projects skipped: 1. This import includes chats only.", "1 chats were imported without their project."}) {
		t.Fatalf("a restore to the device: %d chats, %+v", len(result.threads), result.done)
	}
}

// sameForm is a thread as both destinations keep it: the cloud stores an
// image under a blob and names it anew, and records where the chat came
// from; a device keeps its original apart from the copy and thumbnail an
// upload makes.
func sameForm(t *testing.T, rows *memoryRows, originals map[string][]byte, thread domain.Thread) string {
	t.Helper()
	thread = thread.Clone()
	for i := range thread.Messages {
		for j := range thread.Messages[i].Attachments {
			a := &thread.Messages[i].Attachments[j]
			if a.EncryptionKey != "" {
				a.Base64 = base64.StdEncoding.EncodeToString(attachmentBytes(t, rows, *a))
			} else if original, ok := originals[a.ID]; ok {
				a.Base64 = base64.StdEncoding.EncodeToString(original)
			}
			if a.IsImage() {
				a.ID, a.Thumbnail = "", ""
			}
			a.EncryptionKey = ""
		}
	}
	thread.ID, thread.ProjectID, thread.UpdatedAt, thread.RecordVersion, thread.ImportedFrom = "", nil, "", 0, nil
	return string(api.Raw(thread))
}

// Exports of other apps import into the same threads in the cloud and on
// the device.
func TestExportsImportAlikeToCloudAndDevice(t *testing.T) {
	documentLeftOut := []string{"1 documents were left out: the archive holds no text for them."}
	large, broken := pngFixture(t, 2048, 1024, 120), []byte("\x89PNG\r\n\x1a\nnot an image")
	for _, tc := range []struct {
		fixture                  string
		images                   map[string][]byte
		chats                    int
		onDevice, inCloud, inJob []string
		check                    func(t *testing.T, threads map[string]domain.Thread, originals map[string][]byte)
	}{
		{"chatgpt-export.zip", map[string][]byte{"file_00000000abc-cat.png": large}, 2, documentLeftOut, documentLeftOut, nil, func(t *testing.T, threads map[string]domain.Thread, originals map[string][]byte) {
			branch := threads["Branching"]
			if len(branch.Messages) != 2 || branch.Messages[1].Content != "The second one." || branch.Messages[1].Timeline[0].Content != "Compare the two sizes" {
				t.Fatalf("not the current branch: %s", api.Raw(branch.Messages))
			}
			photo := threads["Photo question"].Messages[0]
			if photo.Content != "What is in this picture?" || len(photo.Attachments) != 1 || photo.Attachments[0].FileName != "cat.png" {
				t.Fatalf("the photo was lost: %s", api.Raw(photo))
			}
			if cat := photo.Attachments[0]; decodedImage(cat.Base64) != "jpeg 1536x768 <nil>" || !bytes.Equal(originals[cat.ID], large) || cat.MimeType != "image/png" {
				t.Fatalf("the photo came as %s, its original as %d bytes", decodedImage(cat.Base64), len(originals[cat.ID]))
			}
		}},
		{"claude-export.zip", nil, 1, []string{"Projects skipped: 1. This import includes chats only."}, []string{}, nil, func(t *testing.T, threads map[string]domain.Thread, _ map[string][]byte) {
			messages := threads["Reading a spec"].Messages
			if len(messages) != 2 || messages[0].Attachments[0].TextContent != "The contents" || messages[0].Attachments[1].FileName != "diagram.png" || messages[1].Timeline[0].Content != "Reading carefully" {
				t.Fatalf("claude chat: %s", api.Raw(messages))
			}
		}},
		{"tinfoil-export.zip", map[string][]byte{"attachments/tf-sketch/sketch.png": broken}, 2, []string{}, []string{}, []string{"image attachment stored without a thumbnail"}, func(t *testing.T, threads map[string]domain.Thread, originals map[string][]byte) {
			trip := threads["Trip plans"].Messages
			if len(trip) != 2 || trip[0].Attachments[0].ID != "tf-photo" || trip[0].Attachments[1].TextContent != "# Packing list" || trip[1].Timeline[0].Content != "It is sunny" || trip[0].CreatedAt != "2026-04-01T08:00:00Z" {
				t.Fatalf("tinfoil chat: %s", api.Raw(trip))
			}
			// An image that does not decode has no copy for models, and
			// keeps its original; the cloud keeps it without a thumbnail.
			if sketches := threads["Sketches"].Messages[0].Attachments; len(sketches) != 1 || sketches[0].Base64 != "" || !bytes.Equal(originals[sketches[0].ID], broken) {
				t.Fatalf("the sketch was lost: %+v", sketches)
			}
		}},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			h, rows, key := cloudImportHarness(t)
			archive := withEntries(t, fixture(t, tc.fixture), tc.images)
			onDevice := importOf(t, h, "alice", archive, tc.fixture, api.Object{"target": "device"})
			inCloud := importOf(t, h, "alice", archive, tc.fixture, api.Object{"target": "cloud", "key": keyBase64(key)})
			if len(onDevice.threads) != tc.chats || inCloud.threads != nil || onDevice.done.JobID != nil || inCloud.done.JobID == nil || !reflect.DeepEqual(onDevice.done.Warnings, tc.onDevice) || !reflect.DeepEqual(inCloud.done.Warnings, tc.inCloud) {
				t.Fatalf("device %d chats %+v, cloud %+v", len(onDevice.threads), onDevice.done, inCloud.done)
			}
			if status := importEnded(t, h, "alice", inCloud.done); status.Counts["chat"].Imported != tc.chats || !slices.Equal(status.Warnings, tc.inJob) {
				t.Fatalf("job status: %+v", status)
			}
			cloud := storedChats(rows, "alice")
			byTitle := map[string]domain.Thread{}
			for _, thread := range onDevice.threads {
				byTitle[thread.Title] = thread
				stored, ok := cloud[thread.Title]
				if !ok || !domain.RowIDPattern.MatchString(thread.ID) || sameForm(t, rows, nil, stored) != sameForm(t, rows, onDevice.originals, thread) {
					t.Fatalf("the cloud and the device differ:\n%s\n%s", sameForm(t, rows, nil, stored), sameForm(t, rows, onDevice.originals, thread))
				}
			}
			if len(cloud) != tc.chats {
				t.Fatalf("cloud chats: %d", len(cloud))
			}
			tc.check(t, byTitle, onDevice.originals)
		})
	}
}

// An image a cloud import stores is shown by the thumbnail an upload
// makes, and reads back whole.
func TestCloudImportedImagesAreShownByThumbnails(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	large := pngFixture(t, 2048, 1024, 120)
	archive := withEntries(t, fixture(t, "chatgpt-export.zip"), map[string][]byte{"file_00000000abc-cat.png": large})
	importEnded(t, h, "alice", importOf(t, h, "alice", archive, "chatgpt-export.zip", api.Object{"target": "cloud", "key": keyBase64(key)}).done)
	chat, ok := storedChats(rows, "alice")["Photo question"]
	if !ok {
		t.Fatal("the chat with the photo was not stored")
	}
	var window struct {
		Messages []struct {
			Attachments []domain.Attachment `json:"attachments"`
		} `json:"messages"`
	}
	w := postRoute(h, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": chat.ID}, "alice")
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &window) != nil || len(window.Messages) == 0 || len(window.Messages[0].Attachments) != 1 {
		t.Fatalf("the chat's view: HTTP %d %s", w.Code, w.Body.String())
	}
	photo := window.Messages[0].Attachments[0]
	if thumbnail := decodedImage(photo.Thumbnail); thumbnail != "jpeg 256x128 <nil>" {
		t.Fatalf("the photo is shown by a thumbnail of %s", thumbnail)
	}
	whole := postRoute(h, "/v1/attachments/get", api.Object{"key": keyBase64(key), "id": photo.ID, "threadId": chat.ID}, "alice")
	if whole.Code != 200 || !bytes.Equal(whole.Body.Bytes(), large) {
		t.Fatalf("the photo reads back as HTTP %d with %d bytes, want the %d imported", whole.Code, whole.Body.Len(), len(large))
	}
}

// A ChatGPT turn's first reply keeps the reasoning recorded nearest to it in
// its turn, and a reply without any keeps none of an earlier turn's.
func TestChatGPTRepliesKeepTheirTurnsReasoning(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	node := func(parent, role, kind string, content api.Object) api.Object {
		content["content_type"] = kind
		return api.Object{"parent": parent, "message": api.Object{"author": api.Object{"role": role}, "content": content}}
	}
	thoughts := func(text string) api.Object { return api.Object{"thoughts": []api.Object{{"content": text}}} }
	text := func(text string) api.Object { return api.Object{"parts": []string{text}} }
	hidden := node("prior", "user", "text", text("Hidden"))
	hidden["message"].(api.Object)["metadata"] = api.Object{"is_visually_hidden_from_conversation": true}
	conversation := api.Object{"id": "turns", "title": "Two turns", "current_node": "a2", "mapping": api.Object{
		"u1":     node("", "user", "text", text("First question")),
		"older":  node("u1", "assistant", "thoughts", thoughts("Older thought")),
		"nearer": node("older", "assistant", "thoughts", thoughts("Nearer thought")),
		"a1":     node("nearer", "assistant", "text", text("First answer")),
		"more":   node("a1", "assistant", "text", text("More of the first answer")),
		"u2":     node("more", "user", "text", text("Second question")),
		"prior":  node("u2", "assistant", "thoughts", thoughts("Before the hidden turn")),
		"hidden": hidden,
		"a2":     node("hidden", "assistant", "text", text("Second answer")),
	}}
	result := importOf(t, h, "alice", api.Raw([]api.Object{conversation}), "conversations.json", api.Object{"target": "device"})
	if len(result.threads) != 1 || len(result.threads[0].Messages) != 5 {
		t.Fatalf("threads: %s", api.Raw(result.threads))
	}
	// Only the turn's first reply carries its reasoning.
	if messages := result.threads[0].Messages; archives.TimelineText(messages[1].Timeline, "thinking") != "Nearer thought" || archives.TimelineText(messages[2].Timeline, "thinking") != "" || archives.TimelineText(messages[4].Timeline, "thinking") != "" {
		t.Fatalf("reasoning: %s", api.Raw(messages))
	}
}

func TestChatGPTNumberedFilesShareTheArchiveImages(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	files, _ := unzipped(t, fixture(t, "chatgpt-export.zip"))
	var chats []json.RawMessage
	if err := json.Unmarshal(files["conversations.json"], &chats); err != nil || len(chats) != 2 {
		t.Fatalf("ChatGPT fixture: %v", err)
	}
	photo := files["file_00000000abc-cat.png"]
	archive := zipOf(map[string][]byte{
		"export_manifest.json":   []byte(`{"export_files":[{"path":"conversations-000.json"},{"path":"conversations-001.json"}]}`),
		"conversations-001.json": api.Raw(chats[1:]),
		"conversations-000.json": api.Raw(chats[:1]),
		"file_00000000abc.dat":   photo,
	})
	result := importOf(t, h, "alice", archive, "chatgpt.zip", api.Object{"target": "device"})
	if len(result.threads) != 2 || result.threads[0].Title != "Branching" || result.threads[1].Title != "Photo question" {
		t.Fatalf("numbered conversations: %s", api.Raw(result.threads))
	}
	images := result.threads[1].Messages[0].Attachments
	if len(images) != 1 || images[0].FileName != "cat.png" || !bytes.Equal(result.originals[images[0].ID], photo) {
		t.Fatalf("photo in the second part: %s", api.Raw(images))
	}
}

func TestChatGPTPrivacyExportOpensOnlyConversationParts(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	part := func(title string) []byte {
		chat := api.Object{"id": title, "title": title, "current_node": "m", "mapping": api.Object{
			"m": api.Object{"message": api.Object{"author": api.Object{"role": "user"}, "content": api.Object{"content_type": "text", "parts": []string{title}}}},
		}}
		return zipOf(map[string][]byte{"ChatGPT/conversations.json": api.Raw([]api.Object{chat})})
	}
	archive := zipOf(map[string][]byte{
		"User Online Activity/Conversations__export-chatgpt-0002.zip": part("Second"),
		"User Online Activity/Conversations__export-chatgpt-0001.zip": part("First"),
		"User Online Activity/Files.zip":                              part("Unrelated"),
		"../conversations-002.zip":                                    part("Unsafe"),
	})
	result := importOf(t, h, "alice", archive, "privacy.zip", api.Object{"target": "device"})
	if len(result.threads) != 2 || result.threads[0].Title != "First" || result.threads[1].Title != "Second" {
		t.Fatalf("imported threads: %s", api.Raw(result.threads))
	}
	deeper := zipOf(map[string][]byte{"conversations-000.zip": archive})
	w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "device"}), formPart{name: "file", filename: "deep.zip", data: deeper})
	if w.Code != 400 || !strings.Contains(w.Body.String(), "IMPORT_INVALID") {
		t.Fatalf("export nested twice: %d %s", w.Code, w.Body.String())
	}
}

func TestChatGPTWrapperReleasesSpaceForTheCloudArchive(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	report := make([]byte, 128<<10)
	rand.Read(report)
	part := zipOf(map[string][]byte{
		"file-DOC1.dat": report,
		"conversations.json": []byte(`[{"title":"Report","current_node":"n","mapping":{"n":{"message":{
			"author":{"role":"user"},"content":{"content_type":"text","parts":["Read this"]},
			"metadata":{"attachments":[{"id":"file-DOC1","name":"report.pdf","mime_type":"application/pdf"}]}
		}}}}]`),
	})
	wrapper := zipOf(map[string][]byte{"conversations-000.zip": part})
	// Enough for two copies and the form overhead, but not three.
	h.archives.Scratch = archives.NewScratch(t.TempDir(), 2*int64(len(wrapper))+(16<<10))
	result := importOf(t, h, "alice", wrapper, "privacy.zip", api.Object{"target": "cloud", "key": keyBase64(key)})
	importEnded(t, h, "alice", result.done)
	chat := storedChats(rows, "alice")["Report"]
	if len(chat.Messages) != 1 || len(chat.Messages[0].Attachments) != 1 || !h.archives.Scratch.Empty() {
		t.Fatalf("imported chat or scratch cleanup incomplete: %s", api.Raw(chat))
	}
	got := postRoute(h, "/v1/attachments/get", api.Object{"threadId": chat.ID, "id": chat.Messages[0].Attachments[0].ID, "key": keyBase64(key), "original": true}, "alice")
	if got.Code != 200 || !bytes.Equal(got.Body.Bytes(), report) {
		t.Fatalf("cloud document: %d %d bytes", got.Code, got.Body.Len())
	}
}

func TestChatGPTTranscriptsAndUploadedDocuments(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	pdf := []byte("%PDF-1.7\nOriginal report")
	archive := zipOf(map[string][]byte{
		"file-DOC.dat":   pdf,
		"file-empty.dat": nil,
		"user.json":      []byte(`{"name":"Account"}`),
		"conversations.json": []byte(`[{"id":"voice","title":"Voice","current_node":"reply","mapping":{
			"hidden":{"parent":null,"message":{"author":{"role":"user"},"content":{"content_type":"text","parts":["hidden context"]},"metadata":{"is_visually_hidden_from_conversation":true}}},
			"ask":{"parent":"hidden","message":{"author":{"role":"user"},"content":{"content_type":"multimodal_text","parts":[{"content_type":"audio_transcription","text":"Read my report."},{"content_type":"audio_asset_pointer","asset_pointer":"file-service://file-speech"}]},"metadata":{"attachments":[{"id":"file-DOC","name":"report.pdf","mime_type":"application/pdf"},{"id":"user","name":"other.json"},{"id":"file-empty","name":"missing.pdf"}]}}},
			"reply":{"parent":"ask","message":{"author":{"role":"assistant"},"content":{"content_type":"multimodal_text","parts":[{"content_type":"audio_transcription","text":"Here it is."}]}}}
		}}]`),
	})
	result := importOf(t, h, "alice", archive, "chatgpt.zip", api.Object{"target": "device"})
	if !slices.Equal(result.done.Warnings, []string{"1 original files were missing or unreadable."}) {
		t.Fatalf("document warnings: %v", result.done.Warnings)
	}
	if len(result.threads) != 1 || len(result.threads[0].Messages) != 2 {
		t.Fatalf("imported threads: %s", api.Raw(result.threads))
	}
	messages := result.threads[0].Messages
	if messages[0].Content != "Read my report." || messages[1].Content != "Here it is." || len(messages[0].Attachments) != 1 {
		t.Fatalf("transcript: %s", api.Raw(messages))
	}
	if a := messages[0].Attachments[0]; a.FileName != "report.pdf" || a.MimeType != "application/pdf" || !bytes.Equal(result.originals[a.ID], pdf) {
		t.Fatalf("device document: %s", api.Raw(a))
	}
	importEnded(t, h, "alice", importOf(t, h, "alice", archive, "chatgpt.zip", api.Object{"target": "cloud", "key": keyBase64(key)}).done)
	chat := storedChats(rows, "alice")["Voice"]
	if len(chat.Messages) != 2 || len(chat.Messages[0].Attachments) != 1 {
		t.Fatalf("cloud messages: %s", api.Raw(chat.Messages))
	}
	got := postRoute(h, "/v1/attachments/get", api.Object{"threadId": chat.ID, "id": chat.Messages[0].Attachments[0].ID, "key": keyBase64(key), "original": true}, "alice")
	if got.Code != 200 || !bytes.Equal(got.Body.Bytes(), pdf) {
		t.Fatalf("cloud document: %d %q", got.Code, got.Body.String())
	}
}

func TestClaudeConversationPartKeepsTextBlocks(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	archive := zipOf(map[string][]byte{"conversations.json": []byte(`[{"uuid":"blocks","chat_messages":[
		{"sender":"human","text":"Read this","content":[{"type":"text","text":"Read this"}]},
		{"sender":"assistant","text":"","content":[
			{"type":"thinking","thinking":"Comparing"},
			{"type":"text","text":"First."},
			{"type":"tool_result","text":"Internal result"},
			{"type":"text","text":"Second."}
		]}
	]}]`)})
	result := importOf(t, h, "alice", archive, "conversations-000.zip", api.Object{"target": "device"})
	if len(result.threads) != 1 || len(result.threads[0].Messages) != 2 {
		t.Fatalf("imported threads: %s", api.Raw(result.threads))
	}
	messages := result.threads[0].Messages
	if messages[0].Content != "Read this" || messages[1].Content != "First.\n\nSecond." || len(messages[1].Timeline) != 2 || messages[1].Timeline[0].Content != "Comparing" {
		t.Fatalf("imported messages: %s", api.Raw(messages))
	}
}

// A Claude image is found by its file id before its name, which another
// conversation's image may share.
func TestClaudeImagesAreFoundByTheirID(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	ours, theirs := pngFixture(t, 3, 3, 200), pngFixture(t, 2, 2, 10)
	conversation := api.Object{"uuid": "photo-chat", "name": "Photo", "chat_messages": []api.Object{{"sender": "human", "text": "Look", "files": []api.Object{{"file_name": "image.png", "file_uuid": "file-ours"}}}}}
	var archive bytes.Buffer
	zw := zip.NewWriter(&archive)
	for name, data := range map[string][]byte{"conversations.json": api.Raw([]api.Object{conversation}), "image.png": theirs, "file-ours.png": ours} {
		w, _ := zw.Create(name)
		w.Write(data)
	}
	zw.Close()
	result := importOf(t, h, "alice", archive.Bytes(), "claude.zip", api.Object{"target": "device"})
	if len(result.threads) != 1 || len(result.threads[0].Messages[0].Attachments) != 1 {
		t.Fatalf("threads: %s", api.Raw(result.threads))
	}
	if image := result.threads[0].Messages[0].Attachments[0]; !bytes.Equal(result.originals[image.ID], ours) {
		t.Fatalf("the chat holds another image of %d bytes", len(result.originals[image.ID]))
	}
}

// zipOf is a ZIP archive of the files given.
func zipOf(files map[string][]byte) []byte {
	var archive bytes.Buffer
	zw := zip.NewWriter(&archive)
	for name, data := range files {
		w, _ := zw.Create(name)
		w.Write(data)
	}
	zw.Close()
	return archive.Bytes()
}

func TestRecoveryFilesSurviveBothArchiveFormats(t *testing.T) {
	page := pngFixture(t, 4, 5, 76)
	preview := pngFixture(t, 6, 4, 123)
	photo := pngFixture(t, 9, 10, 65)
	pdf, recording := []byte("%PDF-1.7\nsource"), []byte("OggSrecording")
	files := map[string][]byte{
		"attachments/001-001-001.txt":  []byte("Scanned"),
		"attachments/001-001-001.json": api.Raw(attach.DocumentBlob{Pages: []domain.DocumentPage{{Page: 1, Text: "Scanned", Image: base64.StdEncoding.EncodeToString(page), IsScanned: true}}}),
		"originals/001-001-001.pdf":    pdf,
		"attachments/001-001-002.txt":  []byte("Spoken"),
		"originals/001-001-002.ogg":    recording,
		"attachments/001-001-003.png":  preview,
		"originals/001-001-003.png":    photo,
	}
	conversation := api.Object{"uuid": "restored", "name": "Files", "chat_messages": []api.Object{{"sender": "human", "text": "Read these", "attachments": []api.Object{
		{"id": "001-001-001", "type": "document", "fileName": "scan.pdf", "textContent": "Scanned", "exportPath": "attachments/001-001-001.txt"},
		{"id": "001-001-002", "type": "document", "fileName": "voice.ogg", "textContent": "Spoken", "exportPath": "attachments/001-001-002.txt"},
		{"id": "001-001-003", "type": "image", "fileName": "photo.png", "exportPath": "attachments/001-001-003.png"},
	}}}}
	files["conversations.json"] = api.Raw([]api.Object{conversation})
	check := func(t *testing.T, data []byte) (*harness, auth.ContentKey) {
		t.Helper()
		h, rows, key := cloudImportHarness(t)
		device := importOf(t, h, "alice", data, "chats.zip", api.Object{"target": "device"})
		if len(device.threads) != 1 || len(device.threads[0].Messages[0].Attachments) != 3 || len(device.done.Warnings) != 0 {
			t.Fatalf("device import: %+v", device.done)
		}
		local := device.threads[0].Messages[0].Attachments
		if len(local[0].Pages) != 1 || !bytes.Equal(base64Bytes(t, local[0].Pages[0].Image), page) || local[1].Kind != "audio" || local[1].TextContent != "Spoken" {
			t.Fatal("lost the scanned page or audio transcript")
		}
		status := importEnded(t, h, "alice", importOf(t, h, "alice", data, "chats.zip", api.Object{"target": "cloud", "key": keyBase64(key)}).done)
		if status.Imported != 1 || status.Failed != 0 || len(status.Warnings) != 0 {
			t.Fatalf("cloud import: %+v", status)
		}
		chat := storedChats(rows, "alice")["Files"]
		if len(chat.Messages) != 1 || len(chat.Messages[0].Attachments) != 3 {
			t.Fatal("cloud chat lost attachments")
		}
		cloud := chat.Messages[0].Attachments
		for i, want := range [][]byte{pdf, recording, photo} {
			a := cloud[i]
			if !bytes.Equal(device.originals[local[i].ID], want) || local[i].Original != nil {
				t.Fatalf("device original %d missing or contains storage coordinates", i)
			}
			if a.Original == nil || a.Original.StorageThreadID != chat.ID || rows.indexedUnder(a.Original.ID) != chat.ID {
				t.Fatalf("original %d not stored under the imported chat", i)
			}
			got := postRoute(h, "/v1/attachments/get", api.Object{"threadId": chat.ID, "id": a.ID, "key": keyBase64(key), "original": true}, "alice")
			if got.Code != 200 || !bytes.Equal(got.Body.Bytes(), want) {
				t.Fatalf("original %d: HTTP %d, %d bytes", i, got.Code, got.Body.Len())
			}
		}
		doc, err := attach.DecodeDocument(attachmentBytes(t, rows, cloud[0]))
		if err != nil || len(doc.Pages) != 1 || !bytes.Equal(base64Bytes(t, doc.Pages[0].Image), page) || !bytes.Equal(attachmentBytes(t, rows, cloud[2]), preview) {
			t.Fatal("cloud scan or preview changed")
		}
		return h, key
	}
	h, key := check(t, zipOf(files))
	for _, format := range []string{"native", "conversations"} {
		t.Run(format, func(t *testing.T) {
			w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": format, "key": keyBase64(key)}))
			entries, _ := unzipped(t, w.Body.Bytes())
			for name, entry := range entries {
				if strings.HasSuffix(name, ".json") && (bytes.Contains(entry, []byte(`"encryptionKey"`)) || bytes.Contains(entry, []byte(`"storageThreadId"`))) {
					t.Fatalf("storage coordinates exported in %s", name)
				}
			}
			check(t, w.Body.Bytes())
		})
	}
}

func TestImportKeepsRepeatedIDsSeparateAndReportsMissingFiles(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	files := map[string][]byte{"originals/one.bin": []byte("first"), "originals/two.bin": []byte("second")}
	var attachments []api.Object
	for _, name := range []string{"one", "two", "missing"} {
		attachments = append(attachments, api.Object{"id": "same", "type": "document", "fileName": "paper.pdf", "textContent": name, "originalPath": "originals/" + name + ".bin"})
	}
	files["conversations.json"] = api.Raw([]api.Object{{"uuid": "doc", "name": "Documents", "chat_messages": []api.Object{{"sender": "human", "attachments": attachments}}}})
	device := importOf(t, h, "alice", zipOf(files), "chats.zip", api.Object{"target": "device"})
	if len(device.threads) != 1 || len(device.threads[0].Messages) != 1 || len(device.done.Warnings) != 1 {
		t.Fatalf("import: %+v", device.done)
	}
	got := device.threads[0].Messages[0].Attachments
	if len(got) != 3 || len(device.originals) != 2 || string(device.originals[got[0].ID]) != "first" || string(device.originals[got[1].ID]) != "second" || device.originals[got[2].ID] != nil || got[2].TextContent != "missing" {
		t.Fatal("originals were mixed up or missing text was discarded")
	}
}

func TestNativeBackupKeepsProjectAndLocalOriginals(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	p := &auth.Principal{ID: "alice"}
	rows.rows[rowMapKey(p, "project", "trip")] = domain.StoredRow{ID: "trip", ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	source := []byte("Notes \xff")
	uploaded := uploadRoute(h, "/v1/projects/documents/upload", "notes.txt", source, map[string]string{"key": keyBase64(key), "projectId": "trip"}, "alice")
	if uploaded.Code != 200 {
		t.Fatal(uploaded.Body.String())
	}
	device := api.Object{"id": "device", "title": "Local", "messages": []api.Object{{"id": "m", "role": "user", "content": "read", "attachments": []api.Object{{"id": "local-file", "kind": "document", "fileName": "notes.pdf", "mimeType": "application/pdf", "textContent": "Local notes"}}}}}
	local := []byte("%PDF-1.7\nlocal")
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native", "key": keyBase64(key)}), threadPart(device), formPart{name: "file", filename: "local-file", data: local})
	files, _ := unzipped(t, w.Body.Bytes())
	metadata := files[archives.BackupEntityPath("local_chats", "device")]
	if !bytes.Contains(metadata, []byte(`"originalFileName":"notes.pdf"`)) || !bytes.Contains(metadata, []byte(`"originalMimeType":"application/pdf"`)) {
		t.Fatalf("missing original file metadata: %s", metadata)
	}
	restored, rr, rk := cloudImportHarness(t)
	result := importOf(t, restored, "alice", w.Body.Bytes(), "backup.zip", api.Object{"target": "cloud", "key": keyBase64(rk)})
	status := importEnded(t, restored, "alice", result.done)
	if status.Imported != 2 || !bytes.Equal(result.originals["local-file"], local) || len(result.done.Warnings) != 0 {
		t.Fatalf("backup restore: %+v, %+v", result.done, status)
	}
	projects, err := rr.List(context.Background(), p, rk, "project", "", "", 0)
	if err != nil || len(projects.Rows) != 1 {
		t.Fatalf("restore project: %v", err)
	}
	project := projects.Rows[0].ID
	docs, err := restored.store.ProjectDocuments(context.Background(), p, rk, project, store.RefuseUnreadable)
	if err != nil || len(docs) != 1 || docs[0].File == nil {
		t.Fatalf("restored document: %v", err)
	}
	file := postRoute(restored, "/v1/projects/documents/download", api.Object{"projectId": project, "documentId": docs[0].ID, "key": keyBase64(rk)}, "alice")
	if file.Code != 200 || !bytes.Equal(file.Body.Bytes(), source) {
		t.Fatalf("project download: HTTP %d %q", file.Code, file.Body.Bytes())
	}
}

// largestImage is the largest image an archive holds, a bitmap of nothing
// that compresses to a few kilobytes.
func largestImage() []byte {
	return append([]byte("BM"), make([]byte, attach.MaxUploadBytes-2)...)
}

// An export's chat whose attachments name one image again and again is
// read once, and refused once the chat would write more of it than an
// import does; one that names an image twice imports with it on both.
func TestAnImageAnExportNamesAgainIsReadOnceAndBounded(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	export := func(image []byte, times int) []byte {
		attachments := []api.Object{}
		for i := range times {
			attachments = append(attachments, api.Object{"id": "photo-" + strconv.Itoa(i), "type": "image", "fileName": "photo", "exportPath": "attachments/photo"})
		}
		conversation := api.Object{"uuid": "photos", "name": "Photos", "chat_messages": []api.Object{{"sender": "human", "text": "Look", "attachments": attachments}}}
		return zipOf(map[string][]byte{"conversations.json": api.Raw([]api.Object{conversation}), "attachments/photo": image})
	}
	photo := pngFixture(t, 3, 3, 90)
	result := importOf(t, h, "alice", export(photo, 2), "tinfoil-export.zip", api.Object{"target": "device"})
	if attachments := result.threads[0].Messages[0].Attachments; len(attachments) != 2 || !bytes.Equal(result.originals[attachments[0].ID], photo) || !bytes.Equal(result.originals[attachments[1].ID], photo) {
		t.Fatalf("the twice named image imported as %+v", attachments)
	}
	if w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "device"}), formPart{name: "file", filename: "tinfoil-export.zip", data: export(largestImage(), 12)}); w.Code != http.StatusRequestEntityTooLarge || refusalOf(w).Code != "IMPORT_TOO_LARGE" {
		t.Fatalf("an image named past what a chat writes: HTTP %d %.300s", w.Code, w.Body.String())
	}
}

// A backup's document whose pages name one image again and again is
// refused once the chat would write more of it than an import does; one
// whose two attachments name an image restores with it on both.
func TestAnImageABackupNamesAgainIsBounded(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	photo := base64.StdEncoding.EncodeToString(pngFixture(t, 3, 3, 90))
	device := api.Object{"id": "local-chat", "title": "Scans", "messages": []any{api.Object{"id": "m", "role": "user", "content": "Look", "attachments": []any{
		api.Object{"id": "att_photo", "kind": "image", "fileName": "photo.png", "base64": photo},
		api.Object{"id": "att_scan", "kind": "document", "fileName": "scan.pdf", "textContent": "Scanned", "pages": []any{api.Object{"page": 1, "text": "One", "image": photo}}},
	}}}}
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native"}), threadPart(device))
	files, _ := unzipped(t, w.Body.Bytes())
	chatPath := archives.BackupEntityPath("local_chats", "local-chat")
	var chat api.Object
	json.Unmarshal(files[chatPath], &chat)
	attachments := api.Arr(api.Obj(api.Arr(chat["messages"])[0])["attachments"])
	photoID, page := api.Str(api.Obj(attachments[0])["imageId"]), api.Obj(api.Arr(api.Obj(attachments[1])["pages"])[0])
	// The scan's page and a second attachment show the photo.
	second := api.Obj(api.Parsed(api.Raw(attachments[0])))
	second["id"] = "att_again"
	page["imageId"] = photoID
	api.Obj(api.Arr(chat["messages"])[0])["attachments"] = append(attachments, second)
	twice := withBackupEntries(t, w.Body.Bytes(), map[string][]byte{chatPath: api.Raw(chat)})
	result := importOf(t, h, "alice", twice, "backup.zip", api.Object{"target": "device"})
	restored := result.threads[0].Messages[0].Attachments
	if len(restored) != 3 || result.originals[restored[0].ID] == nil || !bytes.Equal(result.originals[restored[2].ID], result.originals[restored[0].ID]) || restored[1].Pages[0].Image == "" {
		t.Fatalf("the image shown twice restored as %+v", restored)
	}
	pages := []any{}
	for i := range 12 {
		pages = append(pages, api.Object{"page": i + 1, "text": "Page", "imageId": photoID})
	}
	api.Obj(attachments[1])["pages"] = pages
	api.Obj(api.Arr(chat["messages"])[0])["attachments"] = attachments
	again := withBackupEntries(t, w.Body.Bytes(), map[string][]byte{chatPath: api.Raw(chat), archives.BackupImagePath(photoID, ".bin"): largestImage()})
	if w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "device"}), formPart{name: "file", filename: "backup.zip", data: again}); w.Code != http.StatusRequestEntityTooLarge || refusalOf(w).Code != "IMPORT_TOO_LARGE" {
		t.Fatalf("an image shown past what a chat writes: HTTP %d %.300s", w.Code, w.Body.String())
	}
}

// A conversation or a backup's chat holding more values than a chat is read
// with is refused before it is read: here as many empty messages, each of
// which would be read into a whole message.
func TestAnArchivesChatTooLargeToReadIsRefused(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	empty := strings.Repeat("{},", domain.MaxRecordValues) + "{}"
	for name, archive := range map[string][]byte{
		"conversations.json": []byte(`[{"uuid":"c","name":"Large","chat_messages":[` + empty + `]}]`),
		"backup.zip":         withBackupEntries(t, fixture(t, "web-backup-v1.zip"), map[string][]byte{archives.BackupEntityPath("cloud_chats", "chat-1"): []byte(`{"id":"chat-1","messages":[` + empty + `]}`)}),
	} {
		if w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "device"}), formPart{name: "file", filename: name, data: archive}); w.Code != http.StatusRequestEntityTooLarge || refusalOf(w).Code != "IMPORT_TOO_LARGE" {
			t.Errorf("%s: HTTP %d %.300s", name, w.Code, w.Body.String())
		}
	}
}

// A record whose format's key is null is not an export of that format.
func TestNullFormatKeysAreNotExports(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	for _, record := range []string{`{"mapping":null}`, `[{"chat_messages":null}]`, `{"prompt_template":null,"docs":null}`} {
		w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "device"}), formPart{name: "file", filename: "conversations.json", data: []byte(record)})
		if w.Code != 400 || !strings.Contains(w.Body.String(), "IMPORT_INVALID") {
			t.Errorf("%s imported: HTTP %d %s", record, w.Code, w.Body.String())
		}
	}
}

// Claude's projects go to the cloud with their documents' text; on the
// device alone they cannot be imported.
func TestClaudeProjectsRequireTheCloud(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	projects := fixture(t, "claude-projects.json")
	w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "device"}), formPart{name: "file", filename: "projects.json", data: projects})
	if w.Code != 400 || !strings.Contains(w.Body.String(), "PROJECTS_REQUIRE_CLOUD") {
		t.Fatalf("projects imported to the device: HTTP %d %s", w.Code, w.Body.String())
	}
	result := importOf(t, h, "alice", projects, "projects.json", api.Object{"target": "cloud", "key": keyBase64(key)})
	status := importEnded(t, h, "alice", result.done)
	stored, _ := rows.List(context.Background(), &auth.Principal{ID: "alice"}, key, "project", "", "", 0)
	if len(stored.Rows) != 1 || status.Counts["project"].Imported != 1 || status.Counts["document"].Imported != 1 {
		t.Fatalf("projects: %d stored, status %+v", len(stored.Rows), status)
	}
	project := mustRead(domain.ReadProject(&stored.Rows[0]))
	docs, _ := h.store.ProjectDocuments(context.Background(), &auth.Principal{ID: "alice"}, key, project.ID, store.RefuseUnreadable)
	if project.Name != "Release Notes" || project.SystemInstructions != "Write concise release notes." || len(docs) != 1 || docs[0].Filename != "style-guide.md" || docs[0].Content != "# Style guide" {
		t.Fatalf("project: %+v %+v", project, docs)
	}
	// The same export imported again finds what it stored.
	again := importOf(t, h, "alice", projects, "projects.json", api.Object{"target": "cloud", "key": keyBase64(key)})
	if status := importEnded(t, h, "alice", again.done); *again.done.JobID == *result.done.JobID || status.Imported != 0 || status.Counts["project"].Skipped != 1 || status.Counts["document"].Skipped != 1 {
		t.Fatalf("the import run again: %+v", status)
	}
	if stored, _ := rows.List(context.Background(), &auth.Principal{ID: "alice"}, key, "project", "", "", 0); len(stored.Rows) != 1 {
		t.Fatalf("the import run again stored %d projects", len(stored.Rows))
	}
	// Claude's newer exports hold each project in a file of its own.
	var split []json.RawMessage
	json.Unmarshal(projects, &split)
	one := importOf(t, h, "bob", split[0], "release-notes.json", api.Object{"target": "cloud", "key": keyBase64(key)})
	importEnded(t, h, "bob", one.done)
	if stored, _ := rows.List(context.Background(), &auth.Principal{ID: "bob"}, key, "project", "", "", 0); len(stored.Rows) != 1 {
		t.Fatalf("a project file of its own was not imported: %+v", one.done)
	}
	for owner, path := range map[string]string{"carol": "projects/release-notes.json", "dan": "export/projects/release-notes.json"} {
		part := zipOf(map[string][]byte{path: split[0]})
		zipped := importOf(t, h, owner, part, "projects-000.zip", api.Object{"target": "projects", "key": keyBase64(key)})
		if status := importEnded(t, h, owner, zipped.done); status.Counts["project"].Imported != 1 || status.Counts["document"].Imported != 1 {
			t.Fatalf("project part: %+v", status)
		}
	}
	full := importOf(t, h, "alice", fixture(t, "claude-export.zip"), "claude.zip", api.Object{"target": "device"})
	if len(full.threads) != 1 || !reflect.DeepEqual(full.done.Warnings, []string{"Projects skipped: 1. This import includes chats only."}) {
		t.Fatalf("a full export to the device: %+v", full.done)
	}
}

func TestProjectPickerNeverStoresChats(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	combined := fixture(t, "claude-export.zip")
	options := api.Object{"target": "projects", "key": keyBase64(key)}
	result := importOf(t, h, "alice", combined, "claude.zip", options)
	status := importEnded(t, h, "alice", result.done)
	if status.Counts["project"].Imported != 1 || status.Counts["document"].Imported != 1 || len(storedChats(rows, "alice")) != 0 {
		t.Fatalf("projects only: %+v", status)
	}
	files, _ := unzipped(t, combined)
	for name, data := range map[string][]byte{
		"project.json":     files["conversations.json"],
		"projects-000.zip": zipOf(map[string][]byte{"projects/chat.json": files["conversations.json"]}),
	} {
		w := archiveRoute(h, "/v1/import", "alice", optionsPart(options), formPart{name: "file", filename: name, data: data})
		if w.Code != 400 || !strings.Contains(w.Body.String(), "IMPORT_INVALID") {
			t.Fatalf("chat in %s: %d %s", name, w.Code, w.Body.String())
		}
	}
	w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "projects"}), formPart{name: "file", filename: "claude.zip", data: combined})
	if w.Code != 401 || !strings.Contains(w.Body.String(), "KEY_REQUIRED") {
		t.Fatalf("projects without key: %d %s", w.Code, w.Body.String())
	}
}

func TestClaudeProjectImportedTogetherAndSeparatelyIsStoredOnce(t *testing.T) {
	combined := fixture(t, "claude-export.zip")
	files, _ := unzipped(t, combined)
	const owner = "alice"
	var firstIDs []string
	for _, order := range [][]string{{"cloud", "projects"}, {"projects", "cloud"}} {
		h, rows, key := cloudImportHarness(t)
		for i, target := range order {
			data, name := combined, "claude.zip"
			if target == "projects" {
				data, name = files["projects.json"], "projects.json"
			}
			result := importOf(t, h, owner, data, name, api.Object{"target": target, "key": keyBase64(key)})
			status := importEnded(t, h, owner, result.done)
			want := archives.ImportKindCounts{Imported: 1}
			if i > 0 {
				want = archives.ImportKindCounts{Skipped: 1}
			}
			if status.Counts["project"] != want || status.Counts["document"] != want || (target == "cloud" && status.Counts["chat"].Imported != 1) {
				t.Fatalf("%s after %v: %+v", target, order[:i], status)
			}
		}
		var ids []string
		for _, scope := range []string{"project", "project_document"} {
			keys, err := rows.IDs(t.Context(), &auth.Principal{ID: owner}, scope, "")
			if err != nil || len(keys) != 1 {
				t.Fatalf("%s IDs: %v, %v", scope, keys, err)
			}
			ids = append(ids, keys[0])
		}
		if firstIDs != nil && !slices.Equal(firstIDs, ids) {
			t.Fatalf("the two layouts wrote different rows: %v and %v", firstIDs, ids)
		}
		firstIDs = ids
	}
}

// Chats a cloud import stored, and their user then deleted, are stored
// again when the same export is imported again, though the control plane
// answers a write under an idempotency key it has seen with that write's
// outcome instead of making it again.
func TestDeletedChatsAreImportedAgain(t *testing.T) {
	h, _, key := cloudImportHarness(t)
	// The rows are stored at the control plane, as the harness stores
	// them, rather than in memory.
	stored := &store.Rows{Controlplane: h.store.Controlplane, Buckets: h.store.Buckets, Index: h.search}
	h.store.Rows, h.search.Rows = stored, stored
	listed := func() []string {
		t.Helper()
		var page struct {
			Threads []domain.ThreadSummary `json:"threads"`
		}
		w := postRoute(h, "/v1/threads/list", api.Object{"key": keyBase64(key)}, "alice")
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatalf("list: HTTP %d %s", w.Code, w.Body.String())
		}
		titles := []string{}
		for _, thread := range page.Threads {
			titles = append(titles, thread.Title)
		}
		slices.Sort(titles)
		return titles
	}
	export, want := fixture(t, "tinfoil-export.zip"), []string{"Sketches", "Trip plans"}
	imported := func(run string) {
		t.Helper()
		result := importOf(t, h, "alice", export, "tinfoil-export.zip", api.Object{"target": "cloud", "key": keyBase64(key)})
		if status := importEnded(t, h, "alice", result.done); status.Imported != len(want) || status.Counts["chat"] != (archives.ImportKindCounts{Imported: len(want)}) {
			t.Fatalf("the %s import: %+v", run, status)
		}
		if titles := listed(); !slices.Equal(titles, want) {
			t.Fatalf("after the %s import the chats listed are %v, want %v", run, titles, want)
		}
	}
	imported("first")
	w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key)}, "alice")
	if titles := listed(); w.Code != 200 || api.Obj(api.Parsed(w.Body.Bytes()))["deleted"] != float64(len(want)) || len(titles) != 0 {
		t.Fatalf("delete all chats: HTTP %d %s, leaving %v", w.Code, w.Body.String(), titles)
	}
	imported("second")
}

// An account's own backup or export imported back into it stores only what
// the account no longer holds and skips what it still does, which a copy
// would duplicate, however often it is imported. A document is matched
// within its project, since another project's may share its id.
func TestAnAccountsOwnArchiveStoresOnlyWhatItLacks(t *testing.T) {
	// A backup holds the account's projects with their documents, and files
	// a chat it restores under the project it held; the conversations
	// export holds only the chats.
	for format, want := range map[string]struct {
		projects  archives.ImportKindCounts
		documents [2]archives.ImportKindCounts
		held      int
		project   string
	}{
		"native":        {archives.ImportKindCounts{Skipped: 2}, [2]archives.ImportKindCounts{{Imported: 1, Skipped: 1}, {Skipped: 2}}, 2, "project-1"},
		"conversations": {held: 1},
	} {
		t.Run(format, func(t *testing.T) {
			h, rows, key := cloudImportHarness(t)
			alice := &auth.Principal{ID: "alice"}
			for _, project := range []string{"project-1", "project-2"} {
				rows.rows[rowMapKey(alice, "project", project)] = domain.StoredRow{ID: project, ETag: "1", Data: api.Raw(api.Object{"name": project, "createdAt": "2026-01-01T00:00:00Z"})}
				rows.rows[rowMapKey(alice, "project_document", project+"/doc-1")] = domain.StoredRow{ID: project + "/doc-1", ETag: "1", Data: api.Raw(api.Object{"filename": "paper.md", "contentType": "text/markdown", "sizeBytes": 10, "content": "Paper text"}), Project: &project, ProjectSet: true}
			}
			project := "project-1"
			chat := func(id, title string) json.RawMessage {
				return api.Raw(api.Object{"title": title, "createdAt": "2026-01-02T00:00:00Z", "updatedAt": "2026-01-02T00:01:00Z", "messages": []any{
					api.Object{"id": id + "-question", "role": "user", "createdAt": "2026-01-02T00:00:00Z", "content": "What changed?"},
					api.Object{"id": id + "-answer", "role": "assistant", "createdAt": "2026-01-02T00:01:00Z", "content": "Nothing yet."},
				}})
			}
			rows.rows[rowMapKey(alice, "chat", "chat-1")] = domain.StoredRow{ID: "chat-1", ETag: "1", Data: chat("chat-1", "Evidence"), Project: &project, ProjectSet: true}
			rows.rows[rowMapKey(alice, "chat", "chat-2")] = domain.StoredRow{ID: "chat-2", ETag: "1", Data: chat("chat-2", "Notes"), Project: &project, ProjectSet: true}
			w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": format, "key": keyBase64(key)}))
			if w.Code != 200 {
				t.Fatalf("export: HTTP %d: %s", w.Code, w.Body.String())
			}
			archive := w.Body.Bytes()
			// The account has lost one of its chats since, and the second
			// project's document.
			delete(rows.rows, rowMapKey(alice, "chat", "chat-2"))
			delete(rows.rows, rowMapKey(alice, "project_document", "project-2/doc-1"))

			for i, run := range []struct {
				name  string
				chats archives.ImportKindCounts
			}{{"first", archives.ImportKindCounts{Imported: 1, Skipped: 1}}, {"second", archives.ImportKindCounts{Skipped: 2}}} {
				result := importOf(t, h, "alice", archive, "tinfoil-"+format+".zip", api.Object{"target": "cloud", "key": keyBase64(key)})
				status := importEnded(t, h, "alice", result.done)
				counts := map[string]archives.ImportKindCounts{"project": want.projects, "document": want.documents[i], "chat": run.chats}
				if status.Failed != 0 || !reflect.DeepEqual(status.Counts, counts) {
					t.Fatalf("the %s import: %+v", run.name, status)
				}
				chats, _ := rows.List(context.Background(), alice, key, "chat", "", "", 0)
				projects, _ := rows.List(context.Background(), alice, key, "project", "", "", 0)
				documents, _ := rows.IDs(context.Background(), alice, "project_document", "")
				byTitle := storedChats(rows, "alice")
				evidence, notes := byTitle["Evidence"], byTitle["Notes"]
				if len(chats.Rows) != 2 || len(projects.Rows) != 2 || len(documents) != want.held || !slices.Contains(documents, "project-1/doc-1") ||
					evidence.ID != "chat-1" || evidence.ImportedFrom != nil || notes.ID == "chat-2" || notes.ImportedFrom == nil || notes.ImportedFrom.SourceID != "chat-2" ||
					domain.ValueOr(notes.ProjectID, "") != want.project {
					t.Fatalf("after the %s import the account holds %d chats (%+v, %+v), %d projects and documents %v", run.name, len(chats.Rows), evidence, notes, len(projects.Rows), documents)
				}
				for _, document := range documents {
					if document != "project-1/doc-1" && !strings.HasPrefix(document, "project-2/") {
						t.Fatalf("a document was restored outside its project: %v", documents)
					}
				}
			}
		})
	}
}

// An export of more chats than a page holds each once, though reading a
// chat written before the control plane kept its activity files it behind
// the pages already listed, which the next pages list again. Its backup
// restores.
func TestAnExportOfManyChatsHoldsEachOnce(t *testing.T) {
	// One more than the chats a page of an export holds.
	const chats = 101
	for _, format := range []string{"native", "conversations"} {
		t.Run(format, func(t *testing.T) {
			h, rows, key := cloudImportHarness(t)
			stored := &store.Rows{Controlplane: h.store.Controlplane, Buckets: h.store.Buckets, Index: h.search}
			h.store.Rows, h.search.Rows = stored, stored
			kid, written := keyIDOf(key), time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
			for i := range chats {
				id := fmt.Sprintf("chat-%03d", i)
				envelope, err := seal.Encrypt(key[:], api.Raw(searchTestThread(id, "hello")), seal.AAD{KeyIDHex: kid, Scope: "chat", ID: id, ClerkUserID: "alice"})
				if err != nil {
					t.Fatal(err)
				}
				rows.cp.SetBlob("chat", id, cpstub.Blob{ETag: 1, KeyID: kid, Body: envelope, UpdatedAt: written.Add(time.Duration(i) * time.Second)})
			}
			w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": format, "key": keyBase64(key)}))
			if w.Code != 200 {
				t.Fatalf("export: HTTP %d: %s", w.Code, w.Body.String())
			}
			entries, _ := unzipped(t, w.Body.Bytes())
			if format == "conversations" {
				var conversations []struct {
					UUID string `json:"uuid"`
				}
				json.Unmarshal(entries["conversations.json"], &conversations)
				ids := map[string]bool{}
				for _, c := range conversations {
					ids[c.UUID] = true
				}
				if len(conversations) != chats || len(ids) != chats {
					t.Fatalf("the export holds %d conversations of %d chats", len(conversations), len(ids))
				}
				return
			}
			var manifest archives.BackupManifest
			json.Unmarshal(entries[archives.ManifestPath], &manifest)
			if manifest.Counts.CloudChats != chats {
				t.Fatalf("the backup holds %d chats", manifest.Counts.CloudChats)
			}
			restored := importOf(t, h, "alice", w.Body.Bytes(), "tinfoil-backup.zip", api.Object{"target": "cloud", "key": keyBase64(key)})
			if status := importEnded(t, h, "alice", restored.done); status.Failed != 0 || status.Counts["chat"] != (archives.ImportKindCounts{Skipped: chats}) {
				t.Fatalf("the backup restored as %+v", status)
			}
		})
	}
}

// An import that cannot list the chats the account holds fails without
// storing any, since any of them might copy one it holds.
func TestAnImportThatCannotListTheAccountsChatsStoresNone(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	stored := &store.Rows{Controlplane: h.store.Controlplane, Buckets: h.store.Buckets, Index: h.search}
	h.store.Rows, h.search.Rows = stored, stored
	rows.cp.Mu.Lock()
	rows.cp.ListStatusFailures["chat"] = 1
	rows.cp.Mu.Unlock()

	result := importOf(t, h, "alice", fixture(t, "tinfoil-export.zip"), "tinfoil-export.zip", api.Object{"target": "cloud", "key": keyBase64(key)})
	if result.done == nil || result.done.JobID == nil {
		t.Fatalf("the import started no cloud job: %+v", result.done)
	}
	<-h.archives.Imports.Get("alice").Done()
	status, w := importStatusOf(t, h, "alice", *result.done.JobID)
	rows.cp.Mu.Lock()
	chats := 0
	for key := range rows.cp.Blobs {
		if strings.HasPrefix(key, cpstub.Key("chat", "")) {
			chats++
		}
	}
	rows.cp.Mu.Unlock()
	if w.Code != 200 || status.Status != "failed" || status.FailureReason != "internal" || status.Imported != 0 || chats != 0 {
		t.Fatalf("the import ended %s (%s) with %d chats stored: HTTP %d %s", status.Status, status.FailureReason, chats, w.Code, w.Body.String())
	}
}

// The conversations export is the one the web app wrote for the same chats.
func TestConversationsExportMatchesTheWebApp(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	var threads struct {
		Device []json.RawMessage `json:"device"`
		Stored domain.Thread     `json:"stored"`
	}
	if err := json.Unmarshal(fixture(t, "conversations-threads.json"), &threads); err != nil {
		t.Fatal(err)
	}
	// The stored chat keeps its image and document in blobs.
	stored := threads.Stored
	for i := range stored.Messages {
		for j := range stored.Messages[i].Attachments {
			a := &stored.Messages[i].Attachments[j]
			blobKey := randomKey()
			a.EncryptionKey = keyBase64(blobKey)
			rows.storeAttachment("alice", stored.ID, a.ID, blobKey[:], decodedOr(a.Base64, api.Raw(attach.DocumentBlob{TextContent: a.TextContent})))
			a.Base64, a.TextContent = "", ""
		}
	}
	project := domain.ValueOr(stored.ProjectID, "")
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", stored.ID)] = domain.StoredRow{ID: stored.ID, ETag: "1", Data: api.Raw(stored), Project: &project, ProjectSet: true}
	parts := []formPart{optionsPart(api.Object{"format": "conversations", "key": keyBase64(key)})}
	for _, thread := range threads.Device {
		parts = append(parts, formPart{name: "thread", data: thread})
	}
	w := archiveRoute(h, "/v1/export", "alice", parts...)
	if w.Code != 200 {
		t.Fatalf("export: HTTP %d: %s", w.Code, w.Body.String())
	}
	got, gotNames := unzipped(t, w.Body.Bytes())
	want, wantNames := unzipped(t, fixture(t, "web-conversations-export.zip"))
	// Readers find entries by name; the harness writes the conversations
	// first, as it reads them, and the web app wrote them after the images.
	if !reflect.DeepEqual(slices.Sorted(slices.Values(gotNames)), slices.Sorted(slices.Values(wantNames))) {
		t.Fatalf("entries %v, want %v", gotNames, wantNames)
	}
	for _, name := range wantNames {
		gotEntry, wantEntry := got[name], want[name]
		if name == archives.ManifestPath {
			var gotManifest, wantManifest archives.ConversationsManifest
			json.Unmarshal(gotEntry, &gotManifest)
			json.Unmarshal(wantEntry, &wantManifest)
			if _, err := time.Parse(time.RFC3339, gotManifest.CreatedAt); err != nil {
				t.Fatalf("manifest time: %q", gotManifest.CreatedAt)
			}
			gotManifest.CreatedAt, wantManifest.CreatedAt = "", ""
			gotEntry, wantEntry = api.Raw(gotManifest), api.Raw(wantManifest)
		}
		if !bytes.Equal(gotEntry, wantEntry) {
			t.Fatalf("%s differs from the web app's:\n%s\nwant\n%s", name, gotEntry, wantEntry)
		}
	}
	// Images of one id and name are numbered on, past a name one of them
	// already has.
	photo := base64.StdEncoding.EncodeToString(pngFixture(t, 2, 2, 1))
	attachments := []any{}
	for _, name := range []string{"photo.png", "photo-2.png", "photo.png", "photo.png"} {
		attachments = append(attachments, api.Object{"id": "att", "kind": "image", "fileName": name, "base64": photo})
	}
	w = archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "conversations"}), threadPart(api.Object{"id": "photos", "title": "Photos", "messages": []any{api.Object{"id": "m", "role": "user", "content": "Look", "attachments": attachments}}}))
	files, _ := unzipped(t, w.Body.Bytes())
	var manifest archives.ConversationsManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	paths := []string{}
	for _, file := range manifest.Attachments {
		paths = append(paths, strings.TrimPrefix(file.ExportPath, "attachments/att/"))
	}
	if !slices.Equal(paths, []string{"photo.png", "photo-2.png", "photo-3.png", "photo-4.png"}) {
		t.Fatalf("the images were written to %v", paths)
	}
}

// decodedOr is base64 text decoded, or fallback when there is none.
func decodedOr(encoded string, fallback []byte) []byte {
	if encoded == "" {
		return fallback
	}
	b, _ := base64.StdEncoding.DecodeString(encoded)
	return b
}

func TestProjectExportProducesOpenArchive(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	alice := &auth.Principal{ID: "alice"}

	var signedIn, anon struct {
		Features map[string]bool `json:"features"`
	}
	json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes(), &signedIn)
	json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "").Body.Bytes(), &anon)
	if !signedIn.Features["projectExport"] || anon.Features["projectExport"] {
		t.Fatalf("projectExport feature flags: signedIn=%v anon=%v", signedIn.Features["projectExport"], anon.Features["projectExport"])
	}

	// Missing key, missing projectId, and unknown projectId fail before streaming.
	if w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "project", "projectId": "proj-1"})); w.Code != 401 {
		t.Fatalf("missing key: HTTP %d %s", w.Code, w.Body.String())
	}
	if w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "project", "key": keyBase64(key)})); w.Code != 400 {
		t.Fatalf("missing projectId: HTTP %d %s", w.Code, w.Body.String())
	}
	if w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "project", "projectId": "missing", "key": keyBase64(key)})); w.Code != 404 {
		t.Fatalf("missing project: HTTP %d %s", w.Code, w.Body.String())
	}

	projectID := "proj-1"
	rows.rows[rowMapKey(alice, "project", projectID)] = domain.StoredRow{
		ID:   projectID,
		ETag: "1",
		Data: api.Raw(api.Object{
			"id":                 projectID,
			"name":               "Atmos Research",
			"description":        "Notes on TrueHD decoders.",
			"systemInstructions": "Cite sources clearly.",
			"color":              "teal",
			"createdAt":          "2026-10-01T10:00:00Z",
			"updatedAt":          "2026-10-05T12:00:00Z",
		}),
	}

	// One document with original bytes in buckets and one legacy document with extracted text only.
	docBytes := []byte("%PDF-1.4 sample spec bytes")
	docFile, err := h.store.PutDocumentFile(context.Background(), alice, projectID, "doc-pdf", docBytes)
	if err != nil {
		t.Fatal(err)
	}
	rows.rows[rowMapKey(alice, "project_document", projectID+"/doc-pdf")] = domain.StoredRow{
		ID:         projectID + "/doc-pdf",
		ETag:       "1",
		Project:    &projectID,
		ProjectSet: true,
		Data: api.Raw(domain.StoredDocument{
			ProjectDocument: domain.ProjectDocument{
				ID:          "doc-pdf",
				ProjectID:   projectID,
				Filename:    "spec.pdf",
				ContentType: "application/pdf",
				SizeBytes:   len(docBytes),
				Content:     "Extracted PDF text",
				CreatedAt:   "2026-10-01T10:05:00Z",
				UpdatedAt:   "2026-10-01T10:05:00Z",
			},
			File:          docFile,
			RecordVersion: domain.RecordVersion,
		}),
	}
	rows.rows[rowMapKey(alice, "project_document", projectID+"/doc-legacy")] = domain.StoredRow{
		ID:         projectID + "/doc-legacy",
		ETag:       "1",
		Project:    &projectID,
		ProjectSet: true,
		Data: api.Raw(api.Object{
			"id":          "doc-legacy",
			"projectId":   projectID,
			"filename":    "notes.docx",
			"contentType": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
			"sizeBytes":   18,
			"content":     "# Legacy notes\n",
			"createdAt":   "2026-10-02T10:00:00Z",
			"updatedAt":   "2026-10-02T10:00:00Z",
		}),
	}

	// Project chat with an image attachment, thinking, two versions of an HTML artifact, and a Python artifact.
	photoBytes := pngFixture(t, 2, 2, 1)
	imgKey := randomKey()
	rows.storeAttachment("alice", "chat-proj", "img-1", imgKey[:], photoBytes)

	v1Args := string(api.Raw(api.Object{
		"title":       "Decoder Dashboard",
		"description": "First draft",
		"source":      api.Object{"type": "html", "html": "<h1>v1</h1>"},
	}))
	artID, err := store.DrawnArtifactID(key, "chat-proj", "m-2", "tc-v1", v1Args)
	if err != nil {
		t.Fatal(err)
	}
	v2Args := string(api.Raw(api.Object{
		"artifactId":  artID,
		"title":       "Decoder Dashboard",
		"description": "Final draft",
		"source":      api.Object{"type": "html", "html": "<h1>v2</h1>"},
	}))
	pyArgs := string(api.Raw(api.Object{
		"title":  "Parser Script",
		"source": api.Object{"type": "code", "language": "python", "code": "print('ok')\n"},
	}))

	projChat := domain.Thread{
		ID:               "chat-proj",
		Title:            "Decoder Findings",
		TitleState:       "manual",
		CreatedAt:        "2026-10-03T09:00:00Z",
		UpdatedAt:        "2026-10-03T09:10:00Z",
		Model:            "kimi-k3",
		ProjectID:        &projectID,
		WebSearchEnabled: true,
		RecordVersion:    domain.RecordVersion,
		Messages: []domain.Message{
			{
				ID:        "m-1",
				Role:      "user",
				CreatedAt: "2026-10-03T09:00:00Z",
				Content:   "Summarize this diagram.",
				Attachments: []domain.Attachment{
					{ID: "img-1", Kind: "image", FileName: "diagram.png", MimeType: "image/png", Size: new(int64(len(photoBytes))), EncryptionKey: keyBase64(imgKey)},
				},
			},
			{
				ID:               "m-2",
				Role:             "assistant",
				CreatedAt:        "2026-10-03T09:01:00Z",
				Model:            "kimi-k3",
				ModelDisplayName: "Kimi K3",
				Content:          "Here is the first draft.",
				Timeline: []domain.Block{
					{ID: "b-think", Type: "thinking", Content: "Checking layout details."},
					{ID: "b-text", Type: "content", Content: "Here is the first draft."},
					{ID: "b-art1", Type: "tool_call", ToolCallID: "tc-v1", Name: domain.ArtifactWidget, Arguments: v1Args, Complete: true},
				},
			},
			{
				ID:               "m-3",
				Role:             "assistant",
				CreatedAt:        "2026-10-03T09:05:00Z",
				Model:            "kimi-k3",
				ModelDisplayName: "Kimi K3",
				Content:          "Updated the dashboard and added a parser.",
				Timeline: []domain.Block{
					{ID: "b-text2", Type: "content", Content: "Updated the dashboard and added a parser."},
					{ID: "b-art2", Type: "tool_call", ToolCallID: "tc-v2", Name: domain.ArtifactWidget, Arguments: v2Args, Complete: true},
					{ID: "b-art3", Type: "tool_call", ToolCallID: "tc-py", Name: domain.ArtifactWidget, Arguments: pyArgs, Complete: true},
				},
			},
		},
	}
	rows.rows[rowMapKey(alice, "chat", projChat.ID)] = domain.StoredRow{ID: projChat.ID, ETag: "1", Data: api.Raw(projChat), Project: &projectID, ProjectSet: true}

	// An unrelated chat outside the project must not be included.
	otherProject := "proj-other"
	otherChat := domain.Thread{
		ID:            "chat-other",
		Title:         "Private Other Chat",
		TitleState:    "manual",
		CreatedAt:     "2026-10-04T09:00:00Z",
		UpdatedAt:     "2026-10-04T09:00:00Z",
		Model:         "kimi-k3",
		ProjectID:     &otherProject,
		RecordVersion: domain.RecordVersion,
		Messages:      []domain.Message{{ID: "om-1", Role: "user", CreatedAt: "2026-10-04T09:00:00Z", Content: "Secret"}},
	}
	rows.rows[rowMapKey(alice, "chat", otherChat.ID)] = domain.StoredRow{ID: otherChat.ID, ETag: "1", Data: api.Raw(otherChat), Project: &otherProject, ProjectSet: true}

	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "project", "projectId": projectID, "key": keyBase64(key)}))
	if w.Code != 200 {
		t.Fatalf("project export: HTTP %d %s", w.Code, w.Body.String())
	}
	if cd := w.Header().Get("Content-Disposition"); cd != "attachment; filename=tinfoil-project-export.zip" {
		t.Fatalf("unexpected Content-Disposition (must be fixed generic name without project title): %q", cd)
	}

	entries, _ := unzipped(t, w.Body.Bytes())
	var manifest archives.ProjectExportManifest
	if err := json.Unmarshal(entries[archives.ManifestPath], &manifest); err != nil {
		t.Fatalf("manifest json: %v", err)
	}
	if manifest.Format != archives.ProjectExportFormat || !manifest.Complete || manifest.ProjectID != projectID ||
		manifest.Counts.Documents != 2 || manifest.Counts.Chats != 1 || manifest.Counts.Attachments != 1 ||
		manifest.Counts.Artifacts != 2 || manifest.Counts.ArtifactVersions != 3 {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	for _, f := range manifest.Files {
		data, ok := entries[f.Path]
		if !ok {
			t.Fatalf("manifest names missing entry %s", f.Path)
		}
		if api.HashHex(data) != f.SHA256 {
			t.Fatalf("checksum mismatch for %s", f.Path)
		}
	}
	if !bytes.Equal(entries["documents/spec.pdf"], docBytes) {
		t.Fatalf("original PDF bytes mismatch: %q", entries["documents/spec.pdf"])
	}
	if string(entries["documents/notes.docx.md"]) != "# Legacy notes\n" {
		t.Fatalf("legacy doc fallback mismatch: %q", entries["documents/notes.docx.md"])
	}
	if !bytes.Equal(entries["chats/attachments/2026-10-03-decoder-findings/diagram.png"], photoBytes) {
		t.Fatalf("chat attachment bytes mismatch")
	}
	if string(entries["artifacts/decoder-dashboard.html"]) != "<h1>v2</h1>" {
		t.Fatalf("latest html artifact mismatch: %q", entries["artifacts/decoder-dashboard.html"])
	}
	if string(entries["artifacts/history/decoder-dashboard-v1.html"]) != "<h1>v1</h1>" {
		t.Fatalf("historical html artifact mismatch: %q", entries["artifacts/history/decoder-dashboard-v1.html"])
	}
	if string(entries["artifacts/parser-script.py"]) != "print('ok')\n" {
		t.Fatalf("python artifact mismatch: %q", entries["artifacts/parser-script.py"])
	}
	readme := string(entries["README.md"])
	if !strings.Contains(readme, "# Atmos Research") || !strings.Contains(readme, "Cite sources clearly.") || strings.Contains(readme, "Private Other Chat") {
		t.Fatalf("unexpected README.md:\n%s", readme)
	}
	chatMD := string(entries["chats/2026-10-03-decoder-findings.md"])
	if !strings.Contains(chatMD, "Checking layout details.") || !strings.Contains(chatMD, "diagram.png") || !strings.Contains(chatMD, "Decoder Dashboard") {
		t.Fatalf("unexpected chat markdown:\n%s", chatMD)
	}
	if strings.Contains(string(entries["project.json"]), "chat-other") {
		t.Fatalf("other project's chat leaked into project.json")
	}
}

// An export without the content key holds the chats its client sends, and
// nothing is read from the cloud for it.
func TestAnExportWithoutTheKeyHoldsOnlyItsDeviceChats(t *testing.T) {
	h, rows, _ := testChatHarness(t, nil)
	thread := api.Object{"id": "local-chat", "title": "Tab chat", "messages": []any{api.Object{"id": "m", "role": "user", "content": "hi"}}}
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native"}), threadPart(thread))
	if w.Code != 200 {
		t.Fatalf("export: HTTP %d %s", w.Code, w.Body.String())
	}
	files, _ := unzipped(t, w.Body.Bytes())
	var manifest archives.BackupManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	if manifest.Counts != (archives.BackupCounts{LocalChats: 1, Files: 2}) || files[archives.BackupEntityPath("local_chats", "local-chat")] == nil || rows.calls != 0 {
		t.Fatalf("manifest %+v after %d store calls", manifest.Counts, rows.calls)
	}
}

// An archive calls no model: a signed-in caller without chat access, a free
// user or a subscriber at its hourly cap, backs up its chats. Only a
// subscriber restores them, one at its cap with the chat token it last
// held, which the control plane renews until the subscription ends.
func TestArchivesNeedNoChatAccessButImportsASubscription(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	rows.rows[rowMapKey(&auth.Principal{ID: "alice"}, "chat", "chat-1")] = domain.StoredRow{ID: "chat-1", ETag: "1", Data: api.Raw(api.Object{"title": "Stored", "messages": []any{api.Object{"id": "m", "role": "user", "content": "hi"}}})}
	expired := mintChatToken("alice", func(_ map[string]any, claims jwt.MapClaims) {
		claims["iat"], claims["exp"] = time.Now().Add(-2*time.Hour).Unix(), time.Now().Add(-time.Hour).Unix()
	})
	ended := &controlplane.Error{StatusCode: http.StatusPaymentRequired}
	unseated := &controlplane.Error{StatusCode: http.StatusPaymentRequired, Code: controlplane.StatusChatSeatRequired}
	outOfCredits := &controlplane.Error{StatusCode: http.StatusPaymentRequired, Code: controlplane.StatusChatCreditsUnavailable}
	for name, tc := range map[string]struct {
		credential string
		renewal    *controlplane.Error
		refused    string
	}{
		"a free user":                       {"free_anonymous-key", nil, "SUBSCRIPTION_REQUIRED"},
		"a caller without chat access":      {"", nil, "SUBSCRIPTION_REQUIRED"},
		"a subscriber at its cap":           {expired, nil, ""},
		"a subscriber out of API credits":   {expired, outOfCredits, ""},
		"a subscriber whose plan has ended": {expired, ended, "SUBSCRIPTION_REQUIRED"},
		"a member whose seat has ended":     {expired, unseated, "SEAT_REQUIRED"},
	} {
		signedIn := func(r *http.Request) {
			r.Header.Set("Authorization", "Bearer clerk-alice")
			if tc.credential != "" {
				r.Header.Set(auth.InferenceKeyHeader, tc.credential)
			}
		}
		export := archiveRequest(h, "/v1/export", signedIn, optionsPart(api.Object{"format": "native", "key": keyBase64(key)}))
		if export.Code != 200 {
			t.Fatalf("%s exported: HTTP %d %s", name, export.Code, export.Body.String())
		}
		restored, restoredRows, _ := cloudImportHarness(t)
		restoredRows.cp.Mu.Lock()
		restoredRows.cp.RenewChatToken = func(user, held string) (string, *controlplane.Error) {
			if user != "alice" || held != expired {
				return "", ended
			}
			return chatTokenOf("alice"), tc.renewal
		}
		restoredRows.cp.Mu.Unlock()
		w := archiveRequest(restored, "/v1/import", signedIn, optionsPart(api.Object{"target": "cloud", "key": keyBase64(key)}), formPart{name: "file", filename: "tinfoil-backup.zip", data: export.Body.Bytes()})
		if tc.refused != "" {
			if e := refusalOf(w); w.Code != http.StatusForbidden || e.Code != tc.refused || restoredRows.calls != 0 {
				t.Fatalf("%s imported: HTTP %d %s after %d store calls", name, w.Code, w.Body.String(), restoredRows.calls)
			}
			continue
		}
		result := importLines(t, w)
		importEnded(t, restored, "alice", result.done)
		chats := storedChats(restoredRows, "alice")
		if chat := chats["Stored"]; len(chats) != 1 || len(chat.Messages) != 1 || chat.Messages[0].Role != "user" || chat.Messages[0].Content != "hi" {
			t.Fatalf("%s restored %+v: %+v", name, result.done, chats)
		}
	}
}

// A stored attachment the storage services fail to serve is read again, and
// left out once they keep failing, as a chat this harness or the key cannot
// read is: the export goes on, and lists what it left out.
func TestExportsLeaveOutWhatStorageDoesNotServe(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	alice := &auth.Principal{ID: "alice"}
	recovered := pngFixture(t, 2, 2, 10)
	recoveredID, recoveredKey := seedAttachment(rows, "alice", "chat-1", recovered)
	failingID, failingKey := seedAttachment(rows, "alice", "chat-1", pngFixture(t, 3, 3, 20))
	storedThread(rows, "alice", "chat-1",
		api.Object{"id": recoveredID, "kind": "image", "fileName": "recovered.png", "encryptionKey": recoveredKey},
		api.Object{"id": failingID, "kind": "image", "fileName": "failing.png", "encryptionKey": failingKey})
	sealed := rowMapKey(alice, "chat", "chat-sealed")
	rows.rows[sealed] = domain.StoredRow{ID: "chat-sealed", ETag: "1", Data: api.Raw(api.Object{"title": "Sealed", "messages": []any{}})}
	rows.sealed[sealed] = randomKey()
	rows.rows[rowMapKey(alice, "chat", "chat-future")] = domain.StoredRow{ID: "chat-future", ETag: "1", Data: api.Raw(api.Object{"recordVersion": 99, "messages": []any{}})}
	failReads := func() {
		rows.cp.Mu.Lock()
		defer rows.cp.Mu.Unlock()
		rows.cp.AttachmentOwnerFailures[recoveredID] = []int{http.StatusServiceUnavailable}
		rows.cp.AttachmentOwnerFailures[failingID] = []int{http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusServiceUnavailable}
	}

	failReads()
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "conversations", "key": keyBase64(key)}))
	if w.Code != 200 {
		t.Fatalf("export: HTTP %d %s", w.Code, w.Body.String())
	}
	files, _ := unzipped(t, w.Body.Bytes())
	var manifest archives.ConversationsManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	slices.Sort(manifest.Warnings)
	want := []string{"Could not fetch attachment " + failingID, "Could not read chat chat-future", "Could not read chat chat-sealed"}
	if manifest.ChatCount != 1 || len(manifest.Attachments) != 1 || !bytes.Equal(files[manifest.Attachments[0].ExportPath], recovered) || !reflect.DeepEqual(manifest.Warnings, want) {
		t.Fatalf("conversations manifest: %+v", manifest)
	}

	failReads()
	w = archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native", "key": keyBase64(key)}))
	if w.Code != 200 {
		t.Fatalf("backup: HTTP %d %s", w.Code, w.Body.String())
	}
	files, _ = unzipped(t, w.Body.Bytes())
	var backup archives.BackupManifest
	json.Unmarshal(files[archives.ManifestPath], &backup)
	omitted := map[string]string{}
	for _, o := range backup.Omissions {
		omitted[o.Kind+" "+o.SourceID] = o.Reason
	}
	wantOmitted := map[string]string{"attachment chat-1/0/1": "attachment_unreadable", "cloud_chat chat-sealed": "row_unreadable", "cloud_chat chat-future": "row_unreadable"}
	if backup.Counts.CloudChats != 1 || backup.Counts.Images != 1 || !bytes.Equal(files[archives.BackupImagePath("chat-1/0/0", ".bin")], recovered) || !reflect.DeepEqual(omitted, wantOmitted) {
		t.Fatalf("backup manifest: %+v", backup)
	}
}

// pagedRows lists a user's rows in pages of size, by id, and grants an
// operation its rows for lifetime; listing each page after the first takes
// pause, and waits for later, when set.
type pagedRows struct {
	*memoryRows
	size            int
	lifetime, pause time.Duration
	later           func()
}

func (s *pagedRows) AuthorizeStorage(_ context.Context, _ *auth.Principal, _ auth.ContentKey, operation, project, document string) (*auth.StorageGrant, error) {
	return &auth.StorageGrant{Operation: operation, ProjectID: project, DocumentID: document, ExpiresAt: api.Now().Add(s.lifetime)}, nil
}

func (s *pagedRows) List(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, cursor, project string, limit int) (store.Page, error) {
	all, err := s.memoryRows.List(ctx, p, key, scope, "", project, limit)
	if err != nil {
		return all, err
	}
	slices.SortFunc(all.Rows, func(a, b domain.StoredRow) int { return strings.Compare(a.ID, b.ID) })
	start, _ := strconv.Atoi(cursor)
	page := store.Page{Rows: all.Rows[start:min(start+s.size, len(all.Rows))], Unreadable: map[string]error{}}
	if start == 0 {
		page.Unreadable = all.Unreadable
	} else {
		time.Sleep(s.pause)
		if s.later != nil {
			s.later()
		}
	}
	if end := start + len(page.Rows); end < len(all.Rows) {
		page.Next = strconv.Itoa(end)
	}
	return page, nil
}

// An export reads the attachments of a page of stored chats a few at a
// time, ahead of the chat it writes, and writes the chats as the page lists
// them, whichever read ends first.
func TestExportsReadAttachmentsAheadOfTheChatTheyWrite(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	h.store.Rows = &pagedRows{memoryRows: rows, size: 100, lifetime: time.Hour}
	const chats = 10
	var first string
	want := []string{}
	for i := range chats {
		chat := fmt.Sprintf("chat-%02d", i)
		id, blobKey := seedAttachment(rows, "alice", chat, pngFixture(t, 2, 2, uint8(i)))
		storedThread(rows, "alice", chat, api.Object{"id": id, "kind": "image", "fileName": "photo.png", "encryptionKey": blobKey})
		if i == 0 {
			first = id
		}
		want = append(want, chat)
	}
	// The first chat's image is first served once every other has been
	// asked for, or a second has passed.
	others := make(chan struct{}, chats)
	var askedMeanwhile atomic.Int32
	var served atomic.Bool
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(r *http.Request) {
		id, ok := strings.CutPrefix(r.URL.Path, "/api/sync/attachment-owner/")
		if !ok || served.Load() {
			return
		}
		if id != first {
			others <- struct{}{}
			return
		}
		defer served.Store(true)
		timeout := time.After(time.Second)
		for askedMeanwhile.Load() < chats-1 {
			select {
			case <-others:
				askedMeanwhile.Add(1)
			case <-timeout:
				return
			}
		}
	}
	rows.cp.Mu.Unlock()

	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "conversations", "key": keyBase64(key)}))
	if w.Code != 200 {
		t.Fatalf("export: HTTP %d %s", w.Code, w.Body.String())
	}
	files, _ := unzipped(t, w.Body.Bytes())
	var conversations []struct {
		UUID string `json:"uuid"`
	}
	json.Unmarshal(files["conversations.json"], &conversations)
	written := []string{}
	for _, c := range conversations {
		written = append(written, c.UUID)
	}
	var manifest archives.ConversationsManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	if asked := askedMeanwhile.Load(); asked == 0 || asked == chats-1 {
		t.Fatalf("%d other images were read while the first was", asked)
	}
	if !reflect.DeepEqual(written, want) || len(manifest.Attachments) != chats || len(manifest.Warnings) != 0 {
		t.Fatalf("chats written in the order %v, with %+v", written, manifest)
	}
}

// An export renews its storage grant from each page of chats it lists, so
// one that outlives the grant it began with still reads every attachment.
func TestExportsOutliveTheirFirstGrant(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	h.store.Rows = &pagedRows{memoryRows: rows, size: 1, lifetime: time.Second, pause: 1500 * time.Millisecond}
	for _, chat := range []string{"chat-1", "chat-2"} {
		id, blobKey := seedAttachment(rows, "alice", chat, pngFixture(t, 2, 2, 1))
		storedThread(rows, "alice", chat, api.Object{"id": id, "kind": "image", "fileName": "photo.png", "encryptionKey": blobKey})
	}
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native", "key": keyBase64(key)}))
	if w.Code != 200 {
		t.Fatalf("export: HTTP %d %s", w.Code, w.Body.String())
	}
	files, _ := unzipped(t, w.Body.Bytes())
	var manifest archives.BackupManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	if manifest.Counts.CloudChats != 2 || manifest.Counts.Images != 2 || len(manifest.Omissions) != 0 {
		t.Fatalf("manifest: %+v", manifest)
	}
}

// A conversations export sends its chats as it reads them, though none
// shows an image: its client receives the first chat while the store still
// lists the chats that follow.
func TestConversationsExportsSendChatsAsTheyAreRead(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	received := make(chan struct{})
	h.store.Rows = &pagedRows{memoryRows: rows, size: 1, lifetime: time.Hour, later: func() {
		select {
		case <-received:
		case <-time.After(5 * time.Second):
			t.Error("the client received nothing while later chats were listed")
		}
	}}
	for _, chat := range []string{"chat-1", "chat-2"} {
		storedThread(rows, "alice", chat)
	}
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)
	body, contentType := archiveForm(optionsPart(api.Object{"format": "conversations", "key": keyBase64(key)}))
	conn := postRaw(t, server, "/v1/export", contentType, len(body))
	conn.Write(body)
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	r, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	stream := io.TeeReader(r.Body, &archive)
	// The archive opens with the conversations: an entry's fixed header,
	// which ends with the lengths of its name and extra fields, then those,
	// then its compressed bytes.
	const entryHeader, nameLength, extraLength = 30, 26, 28
	header := make([]byte, entryHeader)
	if _, err := io.ReadFull(stream, header); err != nil {
		t.Fatal(err)
	}
	name := make([]byte, binary.LittleEndian.Uint16(header[nameLength:])+binary.LittleEndian.Uint16(header[extraLength:]))
	if _, err := io.ReadFull(stream, name); err != nil || !bytes.HasPrefix(name, []byte("conversations.json")) {
		t.Fatalf("the archive opened with %q: %v", name, err)
	}
	conversation, text := flate.NewReader(stream), []byte{}
	for !bytes.Contains(text, []byte(`"uuid": "chat-1"`)) {
		chunk := make([]byte, 512)
		n, err := conversation.Read(chunk)
		if text = append(text, chunk[:n]...); err != nil {
			t.Fatalf("the conversations ended at %q: %v", text, err)
		}
	}
	close(received)
	if _, err := io.Copy(&archive, r.Body); err != nil {
		t.Fatal(err)
	}
	files, _ := unzipped(t, archive.Bytes())
	var conversations []struct {
		UUID string `json:"uuid"`
	}
	json.Unmarshal(files["conversations.json"], &conversations)
	if len(conversations) != 2 || conversations[0].UUID != "chat-1" || conversations[1].UUID != "chat-2" {
		t.Fatalf("conversations: %+v", conversations)
	}
}

// A conversations export renews its grant before it reads its images again,
// so one whose chats outlive the grant still writes every image: one
// storage keeps, and one its chat holds, read from the chat again.
func TestConversationsExportsReadImagesAgainUnderARenewedGrant(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	const lifetime = time.Second
	h.store.Rows = &pagedRows{memoryRows: rows, size: 1, lifetime: lifetime}
	image, held := pngFixture(t, 2, 2, 1), pngFixture(t, 3, 3, 2)
	id, blobKey := seedAttachment(rows, "alice", "chat-1", image)
	storedThread(rows, "alice", "chat-1", api.Object{"id": id, "kind": "image", "fileName": "photo.png", "encryptionKey": blobKey},
		api.Object{"id": "held", "kind": "image", "fileName": "held.png", "base64": base64.StdEncoding.EncodeToString(held)})
	// The image is first read for longer than a grant lasts.
	var read atomic.Bool
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(r *http.Request) {
		if r.URL.Path == "/api/sync/attachment-owner/"+id && read.CompareAndSwap(false, true) {
			time.Sleep(lifetime + lifetime/2)
		}
	}
	rows.cp.Mu.Unlock()
	// An export that fails once it has begun cuts its response off.
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)
	body, contentType := archiveForm(optionsPart(api.Object{"format": "conversations", "key": keyBase64(key)}))
	conn := postRaw(t, server, "/v1/export", contentType, len(body))
	conn.Write(body)
	_, archive := rawResponse(t, conn)
	files, _ := unzipped(t, []byte(archive))
	var manifest archives.ConversationsManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	if len(manifest.Attachments) != 2 || !bytes.Equal(files[manifest.Attachments[0].ExportPath], image) || !bytes.Equal(files[manifest.Attachments[1].ExportPath], held) || len(manifest.Warnings) != 0 {
		t.Fatalf("manifest: %+v", manifest)
	}
}

// A signed-out caller exports the chats its tab sends, which a subscriber
// imports back, the web app's plain conversations.json among them; the cloud
// and imports stay out of its reach.
func TestSignedOutCallersExportTheirTabsChats(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	thread := api.Object{"id": "tab-chat", "title": "Tab chat", "messages": []any{api.Object{"id": "m", "role": "user", "content": "hello"}}}
	w := archiveRoute(h, "/v1/export", "", optionsPart(api.Object{"format": "conversations"}), threadPart(thread))
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/zip" {
		t.Fatalf("export: HTTP %d %s", w.Code, w.Body.String())
	}
	result := importOf(t, h, "alice", w.Body.Bytes(), "tinfoil-chats.zip", api.Object{"target": "device"})
	if len(result.threads) != 1 || result.threads[0].Title != "Tab chat" || result.threads[0].Messages[0].Content != "hello" || result.done.JobID != nil {
		t.Fatalf("the export imported back: %+v", result)
	}
	plain, _ := unzipped(t, fixture(t, "web-conversations-export.zip"))
	old := importOf(t, h, "alice", plain["conversations.json"], "conversations.json", api.Object{"target": "device"})
	titles := []string{}
	for _, thread := range old.threads {
		titles = append(titles, thread.Title)
	}
	if !slices.Contains(titles, "Quarterly chart") || !slices.Contains(titles, "Trip 🌅 plans (fork)") {
		t.Fatalf("the web app's conversations.json imported %v", titles)
	}
	calls := rows.calls
	file := formPart{name: "file", filename: "conversations.json", data: plain["conversations.json"]}
	for _, refused := range []struct {
		path   string
		parts  []formPart
		action string
	}{
		{"/v1/export", []formPart{optionsPart(api.Object{"format": "native", "key": keyBase64(key)})}, api.ActionStop},
		{"/v1/import", []formPart{optionsPart(api.Object{"target": "cloud"}), file}, api.ActionReauthenticate},
		{"/v1/import", []formPart{optionsPart(api.Object{"target": "device"}), file}, api.ActionReauthenticate},
	} {
		w := archiveRoute(h, refused.path, "", refused.parts...)
		if e := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"]); w.Code != 401 || e["code"] != "UNAUTHENTICATED" || e["action"] != refused.action {
			t.Fatalf("%s %s: HTTP %d %s", refused.path, refused.parts[0].data, w.Code, w.Body.String())
		}
	}
	if rows.calls != calls {
		t.Fatalf("signed-out archives made %d store calls", rows.calls-calls)
	}
}

// A signed-out caller's archive is smaller than a signed-in caller's, one
// runs per caller at a time, and only a few run at once, while signed-in
// callers' archives still do.
func TestSignedOutArchivesAreBounded(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"ok":true,"key":"free_enclave-key"}`)
	}))
	t.Cleanup(cp.Close)
	h.useAuth(testAuth(cp))
	dir := t.TempDir()
	h.archives.Scratch = archives.NewScratch(dir, 1<<30)
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)
	as := func(key string) func(*http.Request) {
		return func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+key) }
	}

	for _, tc := range []struct {
		sign    func(*http.Request)
		refused bool
	}{{as("free_large-tab"), true}, {func(r *http.Request) { signIn(r, "alice") }, false}} {
		r := httptest.NewRequest(http.MethodPost, "/v1/export", strings.NewReader(""))
		r.ContentLength = 40 << 20
		tc.sign(r)
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, r)
		if refused := w.Code == http.StatusRequestEntityTooLarge; refused != tc.refused {
			t.Fatalf("a declared 40 MiB export: HTTP %d %s", w.Code, w.Body.String())
		}
	}

	chat := func(id string) formPart {
		return threadPart(api.Object{"id": id, "title": "Tab chat", "messages": []any{api.Object{"id": "m", "role": "user", "content": "hi"}}})
	}
	options := optionsPart(api.Object{"format": "conversations"})
	exportAs := func(key string) *httptest.ResponseRecorder {
		return archiveRequest(h, "/v1/export", as(key), options, chat("tab-chat"))
	}
	// stall starts a caller's export, and sends one chat whole and only the
	// start of the next, so the first is spooled and the form never ends.
	stall := func(key string) net.Conn {
		body, contentType := archiveForm(options, chat("tab-chat"), chat("next-chat"))
		conn, err := net.Dial("tcp", server.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		fmt.Fprintf(conn, "POST /v1/export HTTP/1.1\r\nHost: harness\r\nAuthorization: Bearer %s\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n", key, contentType, len(body))
		conn.Write(body[:bytes.LastIndex(body, []byte("\r\n--"))])
		return conn
	}
	first := stall("free_tab-1")
	waitForSpooled(t, dir, 1)
	if w := exportAs("free_tab-1"); w.Code != http.StatusTooManyRequests || !strings.Contains(w.Body.String(), "RATE_LIMITED") {
		t.Fatalf("a second archive of the same caller: HTTP %d %s", w.Code, w.Body.String())
	}
	running := 1
	for ; ; running++ {
		if w := exportAs("free_another-tab"); w.Code == http.StatusServiceUnavailable && strings.Contains(w.Body.String(), "TEMP_SPACE_BUSY") {
			break
		} else if w.Code != 200 || running > 16 {
			t.Fatalf("with %d signed-out archives running: HTTP %d %s", running, w.Code, w.Body.String())
		}
		stall(fmt.Sprintf("free_tab-%d", running+1))
		waitForSpooled(t, dir, running+1)
	}
	if w := archiveRoute(h, "/v1/export", "alice", options, chat("tab-chat")); w.Code != 200 || running < 2 {
		t.Fatalf("a signed-in export beside %d signed-out archives: HTTP %d %s", running, w.Code, w.Body.String())
	}
	first.Close()
	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		w := exportAs("free_tab-1")
		if w.Code == 200 {
			break
		}
		if time.Since(start) > 10*time.Second {
			t.Fatalf("the caller's ended archive still holds its place: HTTP %d %s", w.Code, w.Body.String())
		}
	}
}

// An account runs one import at a time, and only a few accounts import at
// once; another is told to retry.
func TestImportsRunOneAnAccountAndAFewAtOnce(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	dir := t.TempDir()
	h.archives.Scratch = archives.NewScratch(dir, 1<<30)
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)
	options := optionsPart(api.Object{"target": "device"})
	conversation := formPart{name: "file", filename: "conversations.json", data: api.Raw([]api.Object{{"uuid": "c", "name": "Hi", "chat_messages": []api.Object{{"sender": "human", "text": "hi"}}}})}
	// stall starts an account's import, and sends its archive but not the
	// end of the form.
	stall := func(user string) net.Conn {
		body, contentType := archiveForm(options, conversation)
		conn := postRawAs(t, server, user, "/v1/import", contentType, len(body))
		conn.Write(body[:bytes.LastIndex(body, []byte("\r\n--"))])
		return conn
	}
	first := stall("user-0")
	waitForSpooled(t, dir, 1)
	if w := archiveRoute(h, "/v1/import", "user-0", options, conversation); w.Code != http.StatusTooManyRequests || refusalOf(w).Code != "RATE_LIMITED" {
		t.Fatalf("a second import of the same account: HTTP %d %s", w.Code, w.Body.String())
	}
	running := 1
	for ; ; running++ {
		if w := archiveRoute(h, "/v1/import", "another", options, conversation); w.Code == http.StatusServiceUnavailable && refusalOf(w).Code == "TEMP_SPACE_BUSY" {
			break
		} else if w.Code != 200 || running > 16 {
			t.Fatalf("with %d imports running: HTTP %d %s", running, w.Code, w.Body.String())
		}
		stall("user-" + strconv.Itoa(running))
		waitForSpooled(t, dir, running+1)
	}
	first.Close()
	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		if w := archiveRoute(h, "/v1/import", "another", options, conversation); w.Code == 200 {
			break
		} else if time.Since(start) > 10*time.Second || running < 2 {
			t.Fatalf("with %d imports running and one ended: HTTP %d %s", running, w.Code, w.Body.String())
		}
	}
}

// Archives share the scratch space: a request that could never fit is
// refused, one that fits waits for space, and one that waits too long is
// told to retry.
func TestArchivesWaitForScratchSpace(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	h.archives.Scratch = archives.NewScratch(t.TempDir(), 64<<10)
	thread := threadPart(api.Object{"id": "local-chat", "title": "Tab chat", "messages": []any{api.Object{"id": "m", "role": "user", "content": strings.Repeat("x", 8<<10)}}})
	if w := archiveRoute(h, "/v1/import", "alice", optionsPart(api.Object{"target": "device"}), formPart{name: "file", filename: "big.json", data: bytes.Repeat([]byte(" "), 40<<10)}); w.Code != 413 || !strings.Contains(w.Body.String(), "ARCHIVE_TOO_LARGE") {
		t.Fatalf("an import that cannot fit: HTTP %d %s", w.Code, w.Body.String())
	}
	// An export takes the space its request does, and none for the
	// conversations it writes, which it sends as it goes.
	content := strings.Repeat("x", 40<<10)
	large := threadPart(api.Object{"id": "local-chat", "title": "Tab chat", "messages": []any{api.Object{"id": "m", "role": "user", "content": content}}})
	if w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "conversations"}), large); w.Code != 200 {
		t.Fatalf("an export whose request fits: HTTP %d %s", w.Code, w.Body.String())
	} else if files, _ := unzipped(t, w.Body.Bytes()); !strings.Contains(string(files["conversations.json"]), content) {
		t.Fatalf("the export left out its chat: %.200s", files["conversations.json"])
	}
	held := heldScratch(t, h, 60<<10)
	done := make(chan *httptest.ResponseRecorder)
	go func() {
		done <- archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "conversations"}), thread)
	}()
	for h.archives.Scratch.Waiting() == 0 {
		select {
		case w := <-done:
			t.Fatalf("an export ran without space: HTTP %d", w.Code)
		case <-time.After(time.Millisecond):
		}
	}
	held.Release()
	if w := <-done; w.Code != 200 {
		t.Fatalf("the waiting export: HTTP %d %s", w.Code, w.Body.String())
	}
	held = heldScratch(t, h, 60<<10)
	defer held.Release()
	h.archives.Scratch.Wait = 10 * time.Millisecond
	if w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "conversations"}), thread); w.Code != 503 || w.Header().Get("Retry-After") == "" || !strings.Contains(w.Body.String(), "TEMP_SPACE_BUSY") {
		t.Fatalf("an export that waited too long: HTTP %d %s", w.Code, w.Body.String())
	}
}

// heldScratch holds n bytes of the harness's scratch space.
func heldScratch(t *testing.T, h *harness, n int64) *archives.Lease {
	t.Helper()
	held, err := h.archives.Scratch.Lease(context.Background(), n)
	if err == nil {
		err = held.Take(n)
	}
	if err != nil {
		t.Fatal(err)
	}
	return held
}

// A process that ends mid-archive leaves its spool file; the next one
// removes it as it measures the directory, and nothing else in there.
func TestStartupRemovesTheSpoolFilesAPreviousProcessLeft(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	left, other := filepath.Join(dir, "harness-archive-123"), filepath.Join(dir, "other")
	for _, name := range []string{left, other} {
		if err := os.WriteFile(name, []byte("bytes"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if scratch, err := archives.MeasuredScratch(); err != nil || scratch.Dir != dir {
		t.Fatalf("measured %v: %v", scratch, err)
	}
	if _, err := os.Stat(left); !os.IsNotExist(err) {
		t.Fatalf("the spool file is still there: %v", err)
	}
	if _, err := os.Stat(other); err != nil {
		t.Fatalf("the other file was removed: %v", err)
	}
}

// A request whose body stops arriving holds only the space its bytes take,
// and only until it has sent nothing for a while, while one whose body
// keeps arriving, however slowly, is served.
func TestStalledArchivesFreeTheirSpace(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	dir := t.TempDir()
	h.archives.Scratch = archives.NewScratch(dir, 64<<10)
	h.archives.Scratch.Wait, h.archives.Scratch.Idle = time.Millisecond, 500*time.Millisecond
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)

	// The stalled import declares a body the space fits and sends part of it.
	stalled := postRaw(t, server, "/v1/import", "multipart/form-data; boundary=stall", 30<<10)
	fmt.Fprintf(stalled, "--stall\r\nContent-Disposition: form-data; name=\"options\"\r\n\r\n{\"target\":\"device\"}\r\n--stall\r\nContent-Disposition: form-data; name=\"file\"; filename=\"chats.json\"\r\n\r\n%s", strings.Repeat(" ", 4<<10))
	waitForSpooled(t, dir, 1)
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	options, _ := writer.CreateFormField("options")
	options.Write(api.Raw(api.Object{"target": "device"}))
	file, _ := writer.CreateFormFile("file", "conversations.json")
	file.Write(api.Raw([]api.Object{{"uuid": "slow-chat", "name": "Slow", "chat_messages": []api.Object{{"sender": "human", "text": "hi"}}}}))
	writer.Close()
	// Another account's, as an account runs one import at a time.
	slow := postRawAs(t, server, "bob", "/v1/import", writer.FormDataContentType(), form.Len())
	trickled := make(chan struct{})
	go func() {
		defer close(trickled)
		body := form.Bytes()
		for piece := (len(body) + 7) / 8; len(body) > 0; body = body[min(piece, len(body)):] {
			slow.Write(body[:min(piece, len(body))])
			time.Sleep(h.archives.Scratch.Idle / 5)
		}
	}()

	thread := threadPart(api.Object{"id": "local-chat", "title": "Tab chat", "messages": []any{api.Object{"id": "m", "role": "user", "content": strings.Repeat("x", 16<<10)}}})
	if w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "conversations"}), thread); w.Code != 200 {
		t.Fatalf("an export waited for a stalled import's space: HTTP %d %s", w.Code, w.Body.String())
	}
	if r, body := rawResponse(t, stalled); r.StatusCode != http.StatusRequestTimeout || !strings.Contains(body, "REQUEST_TIMEOUT") {
		t.Fatalf("the stalled import: HTTP %d %s", r.StatusCode, body)
	}
	<-trickled
	if r, body := rawResponse(t, slow); r.StatusCode != 200 || !strings.Contains(body, `"title":"Slow"`) || !strings.Contains(body, `"done"`) {
		t.Fatalf("an import whose body kept arriving: HTTP %d %s", r.StatusCode, body)
	}
	for start := time.Now(); !h.archives.Scratch.Empty(); time.Sleep(time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatal("the stalled import kept its space")
		}
	}
}

// Two archives that each hold space and together need more than there is
// do not wait for each other: the one that cannot grow is told to retry at
// once, and the space it frees lets the other finish.
func TestArchivesHoldingSpaceDoNotWaitForMore(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	dir := t.TempDir()
	h.archives.Scratch = archives.NewScratch(dir, 64<<10)
	server := httptest.NewServer(h.routes())
	t.Cleanup(server.Close)
	chat := func(id string) formPart {
		return threadPart(api.Object{"id": id, "title": id, "messages": []any{api.Object{"id": "m", "role": "user", "content": strings.Repeat("x", 24<<10)}}})
	}
	// Each export sends its first chat and holds the space it takes, and
	// keeps back its second.
	start := func(name string) (net.Conn, []byte) {
		second := chat(name + "-2")
		body, contentType := archiveForm(optionsPart(api.Object{"format": "native"}), chat(name+"-1"), second)
		split := bytes.Index(body, second.data)
		conn := postRaw(t, server, "/v1/export", contentType, len(body))
		conn.Write(body[:split])
		return conn, body[split:]
	}
	first, firstRest := start("first")
	second, secondRest := start("second")
	waitForSpooled(t, dir, 2)

	first.Write(firstRest)
	if r, body := rawResponse(t, first); r.StatusCode != http.StatusServiceUnavailable || r.Header.Get("Retry-After") == "" || !strings.Contains(body, "TEMP_SPACE_BUSY") {
		t.Fatalf("the export that could not grow: HTTP %d %s", r.StatusCode, body)
	}
	second.Write(secondRest)
	r, body := rawResponse(t, second)
	if r.StatusCode != 200 {
		t.Fatalf("the export left the space: HTTP %d %s", r.StatusCode, body)
	}
	files, _ := unzipped(t, []byte(body))
	var manifest archives.BackupManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	if manifest.Counts.LocalChats != 2 {
		t.Fatalf("the export left the space holds %+v", manifest.Counts)
	}
}

// postRaw starts a request to server whose body the caller writes to the
// connection it returns.
func postRaw(t *testing.T, server *httptest.Server, path, contentType string, length int) net.Conn {
	t.Helper()
	return postRawAs(t, server, "alice", path, contentType, length)
}

// postRawAs is postRaw for user.
func postRawAs(t *testing.T, server *httptest.Server, user, path, contentType string, length int) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: harness\r\nAuthorization: Bearer clerk-%s\r\n%s: %s\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n", path, user, auth.InferenceKeyHeader, chatTokenOf(user), contentType, length)
	return conn
}

// rawResponse reads the response to a request postRaw started, failing a
// test whose request is not answered promptly.
func rawResponse(t *testing.T, conn net.Conn) (*http.Response, string) {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	r, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(r.Body)
	return r, string(body)
}

// waitForSpooled waits until count archives have spooled bytes to dir.
func waitForSpooled(t *testing.T, dir string, count int) {
	t.Helper()
	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		spooled, _ := filepath.Glob(filepath.Join(dir, archives.ScratchPattern))
		written := 0
		for _, name := range spooled {
			if info, err := os.Stat(name); err == nil && info.Size() > 0 {
				written++
			}
		}
		if written >= count {
			return
		}
		if time.Since(start) > 10*time.Second {
			t.Fatalf("%d of %d archives spooled their bytes", written, count)
		}
	}
}
