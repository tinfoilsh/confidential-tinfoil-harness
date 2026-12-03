package server

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// A deletion names a row and never opens it: a chat sealed to a retired
// key goes too. Deleting a project's chats lists every id before any is
// deleted; deleting every project is one step of the control plane's,
// which leaves the chats.
func TestDeletionsNeverOpenTheRowsTheyRemove(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	p := &auth.Principal{ID: "alice"}
	project := "project-1"
	rows.rows[rowMapKey(p, "project", project)] = domain.StoredRow{ID: project, ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	for _, id := range []string{"one", "two", "sealed-to-a-retired-key", "other"} {
		storedThread(rows, "alice", id)
		row := rows.rows[rowMapKey(p, "chat", id)]
		if id != "other" {
			row.Project, row.ProjectSet = &project, true
		}
		rows.rows[rowMapKey(p, "chat", id)] = row
	}
	rows.sealed[rowMapKey(p, "chat", "sealed-to-a-retired-key")] = randomKey()
	for _, tc := range []struct {
		path string
		in   api.Object
		left []string
	}{
		{"/v1/threads/delete", api.Object{"id": "missing"}, []string{"one", "other", "sealed-to-a-retired-key", "two"}},
		{"/v1/threads/delete", api.Object{"id": "sealed-to-a-retired-key"}, []string{"one", "other", "two"}},
		{"/v1/projects/delete", api.Object{"id": project}, []string{"one", "other", "two"}},
		{"/v1/threads/delete-all", api.Object{"projectId": project}, []string{"other"}},
	} {
		tc.in["key"] = keyBase64(key)
		w := postRoute(h, tc.path, tc.in, "alice")
		if w.Code != 200 || !slices.Equal(storedIDs(rows, p, "chat"), tc.left) {
			t.Fatalf("%s %v: HTTP %d %s, leaving %v, want %v", tc.path, tc.in["id"], w.Code, w.Body.String(), storedIDs(rows, p, "chat"), tc.left)
		}
	}
	if left := storedIDs(rows, p, "project"); len(left) != 0 {
		t.Fatalf("the project is still there: %v", left)
	}
	if w := postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key)}, ""); w.Code != 401 {
		t.Fatalf("anonymous bulk deletion accepted: %d", w.Code)
	}
	// The control plane deletes every project and document in one step,
	// without any being opened, and the chats stay.
	for _, seeded := range []struct{ scope, id string }{{"project", "p1"}, {"project", "p2"}, {"project_document", "p1/d1"}, {"chat", "c1"}} {
		rows.cp.SetBlob(seeded.scope, seeded.id, cpstub.Blob{ETag: 1, Body: []byte("sealed")})
	}
	w := postRoute(h, "/v1/projects/delete-all", api.Object{"key": keyBase64(key)}, "alice")
	rows.cp.Mu.Lock()
	left := slices.Sorted(maps.Keys(rows.cp.Blobs))
	rows.cp.Mu.Unlock()
	if w.Code != 200 || api.Obj(api.Parsed(w.Body.Bytes()))["deleted"] != float64(2) || !reflect.DeepEqual(left, []string{"chat/c1"}) {
		t.Fatalf("delete all projects: HTTP %d %s, leaving %v", w.Code, w.Body.String(), left)
	}
}

// Deleting every chat can keep the account's favorites, which are read
// before any chat goes: favorites this key cannot open delete nothing,
// rather than go with the rest. Without keepPinned they go too.
func TestDeletingEveryChatCanKeepTheFavorites(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	p := &auth.Principal{ID: "alice"}
	features := api.Obj(api.Obj(api.Parsed(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes()))["features"])
	if features["keepPinned"] != true {
		t.Fatalf("the session does not offer keeping favorites: %v", features)
	}
	for _, id := range []string{"favorite", "other", "sealed-to-a-retired-key"} {
		storedThread(rows, "alice", id)
	}
	rows.sealed[rowMapKey(p, "chat", "sealed-to-a-retired-key")] = randomKey()
	profile := rowMapKey(p, "profile", "profile")
	rows.rows[profile] = domain.StoredRow{ID: "profile", ETag: "1", Data: api.Raw(api.Object{"pinnedChatIds": []string{"favorite"}})}
	rows.sealed[profile] = randomKey()
	keeping := api.Object{"key": keyBase64(key), "keepPinned": true}
	if w := postRoute(h, "/v1/threads/delete-all", keeping, "alice"); w.Code != 409 || len(storedIDs(rows, p, "chat")) != 3 {
		t.Fatalf("with unreadable favorites: HTTP %d %s, leaving %v", w.Code, w.Body.String(), storedIDs(rows, p, "chat"))
	}
	delete(rows.sealed, profile)
	w := postRoute(h, "/v1/threads/delete-all", keeping, "alice")
	if w.Code != 200 || api.Obj(api.Parsed(w.Body.Bytes()))["deleted"] != float64(2) || !slices.Equal(storedIDs(rows, p, "chat"), []string{"favorite"}) {
		t.Fatalf("keeping favorites: HTTP %d %s, leaving %v", w.Code, w.Body.String(), storedIDs(rows, p, "chat"))
	}
	if pins := mustRead(domain.ReadProfile(rows.rows[profile].Data)).PinnedChatIDs; !slices.Equal(pins, []string{"favorite"}) {
		t.Fatalf("the kept chat left the favorites: %v", pins)
	}
	w = postRoute(h, "/v1/threads/delete-all", api.Object{"key": keyBase64(key)}, "alice")
	if w.Code != 200 || len(storedIDs(rows, p, "chat")) != 0 {
		t.Fatalf("without keepPinned: HTTP %d %s, leaving %v", w.Code, w.Body.String(), storedIDs(rows, p, "chat"))
	}
}

// storedIDs are the ids of a user's rows of a scope, in order.
func storedIDs(rows *memoryRows, p *auth.Principal, scope string) []string {
	ids, _ := rows.IDs(context.Background(), p, scope, "")
	slices.Sort(ids)
	return ids
}

// The rows the harness writes name the format they are in, which a later
// format tells apart from rows older clients wrote.
func TestStoredRowsNameTheirFormat(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	finishedRun(t, h, "/v1/threads/turn", sendInput(key))
	if w := postRoute(h, "/v1/profile/update", api.Object{"key": keyBase64(key), "patch": api.Object{"nickname": "Sam"}}, "alice"); w.Code != 200 {
		t.Fatalf("profile: HTTP %d %s", w.Code, w.Body)
	}
	var project domain.Project
	if w := postRoute(h, "/v1/projects/create", api.Object{"key": keyBase64(key), "name": "Trip"}, "alice"); w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &project) != nil {
		t.Fatalf("project: HTTP %d %s", w.Code, w.Body)
	}
	if w := uploadRoute(h, "/v1/projects/documents/upload", "notes.txt", []byte("Pack light"), map[string]string{"key": keyBase64(key), "projectId": project.ID}, "alice"); w.Code != 200 {
		t.Fatalf("document: HTTP %d %s", w.Code, w.Body)
	}
	rows.mu.Lock()
	defer rows.mu.Unlock()
	written := map[string]bool{}
	for name, row := range rows.rows {
		var stored struct {
			RecordVersion int `json:"recordVersion"`
		}
		json.Unmarshal(row.Data, &stored)
		if stored.RecordVersion != domain.RecordVersion {
			t.Errorf("%s was stored in format %d", name, stored.RecordVersion)
		}
		written[strings.Split(name, "/")[1]] = true
	}
	for _, scope := range []string{"chat", "profile", "project", "project_document"} {
		if !written[scope] {
			t.Errorf("no %s row was stored", scope)
		}
	}
}

// laterRecordVersion is a format newer than any this harness reads.
const laterRecordVersion = 3

// A record is read by the format it names: the current one as written, and
// one older clients wrote, naming none, through the legacy reader. One naming
// another format is refused, as is one in the current format leaving out or
// nulling a member it requires, or giving one a value of another type; a
// member the format does not name, which another client of the same rows
// may have added, is read past. A list or a
// backup leaves out what it cannot read; a project's turns read every
// document, so a project with one it cannot read is refused.
func TestRecordsAreReadByTheFormatTheyName(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	p := &auth.Principal{ID: "alice"}
	current := func(data api.Object) {
		data["recordVersion"], data["titleState"], data["model"], data["presetId"], data["pinned"], data["webSearchEnabled"] = domain.RecordVersion, "manual", "auto", nil, false, true
		for _, message := range api.Arr(data["messages"]) {
			api.Obj(message)["createdAt"] = "2026-01-01T00:00:00Z"
		}
	}
	formats := map[string]func(api.Object){
		"legacy":  func(api.Object) {},
		"current": current,
		"later":   func(data api.Object) { data["recordVersion"] = laterRecordVersion },
		"extra": func(data api.Object) {
			current(data)
			data["mood"] = "sunny"
		},
		"incomplete": func(data api.Object) {
			current(data)
			delete(data, "webSearchEnabled")
		},
		"nulled": func(data api.Object) {
			current(data)
			data["messages"] = nil
		},
		"mistyped": func(data api.Object) {
			current(data)
			data["pinned"] = "yes"
		},
		"unrecorded marker": func(data api.Object) {
			current(data)
			data["messages"] = append(api.Arr(data["messages"]), api.Object{"id": "c1", "role": "compaction", "createdAt": "2026-01-01T00:00:00Z", "content": "a summary"})
		},
	}
	// A member another client of the same rows added does not make a record
	// unreadable; a missing or nulled one the format requires does.
	readable := map[string]bool{"legacy": true, "current": true, "extra": true}
	refused := func(w *httptest.ResponseRecorder) bool {
		e := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])
		return w.Code == http.StatusConflict && e["code"] == "RECORD_UNSUPPORTED" && e["action"] == "stop"
	}
	for format, edit := range formats {
		storedThread(rows, "alice", format)
		row := rows.rows[rowMapKey(p, "chat", format)]
		editRow(&row, func(data api.Object) {
			data["id"] = format
			edit(data)
		})
		rows.rows[rowMapKey(p, "chat", format)] = row
		w := postRoute(h, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": format}, "alice")
		if readable[format] && w.Code != http.StatusOK || !readable[format] && !refused(w) {
			t.Errorf("opening the %s chat: HTTP %d %s", format, w.Code, w.Body)
		}
		id := domain.RowID()
		thread := api.Object{"id": id, "title": "On my device", "messages": []any{api.Object{"id": "m1", "role": "user", "content": "hi"}}}
		edit(thread)
		w = postRoute(h, "/v1/threads/turn", localInput(id, thread), "alice")
		// A transcript its client sends with a member of another type is the
		// request's fault, refused before any record is read.
		if format == "mistyped" {
			if w.Code != http.StatusBadRequest {
				t.Errorf("a turn of the mistyped device chat: HTTP %d %s", w.Code, w.Body)
			}
		} else if readable[format] && w.Code != http.StatusOK || !readable[format] && !refused(w) {
			t.Errorf("a turn of the %s device chat: HTTP %d %s", format, w.Code, w.Body)
		}
	}
	var list struct {
		Threads []domain.ThreadSummary `json:"threads"`
	}
	json.Unmarshal(postRoute(h, "/v1/threads/list", api.Object{"key": keyBase64(key)}, "alice").Body.Bytes(), &list)
	listed := []string{}
	for _, thread := range list.Threads {
		listed = append(listed, thread.ID)
	}
	if slices.Sort(listed); !slices.Equal(listed, []string{"current", "extra", "legacy"}) {
		t.Errorf("the list holds %v", listed)
	}
	rows.rows[rowMapKey(p, "project", "later")] = domain.StoredRow{ID: "later", ETag: "1", Data: api.Raw(api.Object{"name": "Trip", "recordVersion": laterRecordVersion})}
	if w := postRoute(h, "/v1/projects/get", api.Object{"key": keyBase64(key), "id": "later"}, "alice"); !refused(w) {
		t.Errorf("opening a project in a later format: HTTP %d %s", w.Code, w.Body)
	}
	trip := "trip"
	rows.rows[rowMapKey(p, "project", trip)] = domain.StoredRow{ID: trip, ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	for doc, data := range map[string]api.Object{"notes": {"filename": "notes.md"}, "later": {"filename": "later.md", "recordVersion": laterRecordVersion}} {
		rows.rows[rowMapKey(p, "project_document", trip+"/"+doc)] = domain.StoredRow{ID: trip + "/" + doc, ETag: "1", Data: api.Raw(data), Project: &trip, ProjectSet: true}
	}
	if w := postRoute(h, "/v1/projects/get", api.Object{"key": keyBase64(key), "id": trip}, "alice"); !refused(w) {
		t.Errorf("opening a project with a document in a later format: HTTP %d %s", w.Code, w.Body)
	}
	storedThread(rows, "alice", "trip-chat")
	row := rows.rows[rowMapKey(p, "chat", "trip-chat")]
	row.Project, row.ProjectSet = &trip, true
	rows.rows[rowMapKey(p, "chat", "trip-chat")] = row
	if w := postRoute(h, "/v1/threads/turn", continueInput(key, "trip-chat"), "alice"); !refused(w) {
		t.Errorf("a turn in a project with a document in a later format: HTTP %d %s", w.Code, w.Body)
	}
	w := archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native", "key": keyBase64(key)}))
	files, _ := unzipped(t, w.Body.Bytes())
	var manifest archives.BackupManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	if left := (archives.BackupOmission{Kind: "project_document", SourceID: "later", ParentSourceID: trip, Category: "invalid", Reason: "row_unreadable"}); w.Code != http.StatusOK || manifest.Counts.ProjectDocuments != 1 || !slices.Contains(manifest.Omissions, left) {
		t.Errorf("backing up a project with a document in a later format: HTTP %d %+v", w.Code, manifest)
	}
	rows.rows[rowMapKey(p, "profile", "profile")] = domain.StoredRow{ID: "profile", ETag: "1", Data: api.Raw(api.Object{"nickname": "Sam", "recordVersion": laterRecordVersion})}
	if w := postRoute(h, "/v1/profile/get", api.Object{"key": keyBase64(key)}, "alice"); !refused(w) {
		t.Errorf("opening a profile in a later format: HTTP %d %s", w.Code, w.Body)
	}
}

// pagedDocuments serves a project's documents in the pages a test scripts,
// as the control plane lists them, and every other scope from the rows.
type pagedDocuments struct {
	*memoryRows
	pages []store.Page
}

func (s *pagedDocuments) List(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, cursor, project string, limit int) (store.Page, error) {
	if scope != "project_document" {
		return s.memoryRows.List(ctx, p, key, scope, cursor, project, limit)
	}
	page, _ := strconv.Atoi(cmp.Or(cursor, "0"))
	return s.pages[page], nil
}

// A document sealed to another key is handled as one this harness cannot
// read: opening its project fails with the reason, and a backup leaves it
// out and says so. A page that lists a document again holds its newer copy.
func TestADocumentTheKeyCannotOpenIsNeverLeftOutUnsaid(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	p := &auth.Principal{ID: "alice"}
	trip := "trip"
	rows.rows[rowMapKey(p, "project", trip)] = domain.StoredRow{ID: trip, ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	doc := func(id, filename string) domain.StoredRow {
		return domain.StoredRow{ID: trip + "/" + id, ETag: "1", Data: api.Raw(api.Object{"filename": filename}), Project: &trip, ProjectSet: true}
	}
	h.store.Rows = &pagedDocuments{memoryRows: rows, pages: []store.Page{
		{Rows: []domain.StoredRow{doc("notes", "draft.md"), doc("map", "map.md")}, Next: "1"},
		{Rows: []domain.StoredRow{doc("notes", "notes.md")}, Unreadable: map[string]error{trip + "/map": api.Err(409, "KEY_MISMATCH", "sealed to another key")}},
	}}
	w := postRoute(h, "/v1/projects/get", api.Object{"key": keyBase64(key), "id": trip}, "alice")
	if e := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"]); w.Code != http.StatusConflict || e["code"] != "KEY_MISMATCH" || e["action"] != "unlock" {
		t.Errorf("opening the project: HTTP %d %s", w.Code, w.Body)
	}
	w = archiveRoute(h, "/v1/export", "alice", optionsPart(api.Object{"format": "native", "key": keyBase64(key)}))
	files, _ := unzipped(t, w.Body.Bytes())
	var manifest archives.BackupManifest
	json.Unmarshal(files[archives.ManifestPath], &manifest)
	var notes archives.BackupDocument
	json.Unmarshal(files[archives.BackupDocumentPath(trip, "notes")], &notes)
	left := archives.BackupOmission{Kind: "project_document", SourceID: "map", ParentSourceID: trip, Category: "invalid", Reason: "row_unreadable"}
	if manifest.Counts.ProjectDocuments != 1 || notes.Filename != "notes.md" || !reflect.DeepEqual(manifest.Omissions, []archives.BackupOmission{left}) {
		t.Errorf("backup: %+v, notes %+v", manifest, notes)
	}
}

// A project document keeps the file it was read from, which downloads byte
// for byte, and an upload naming a document is a new version of it: the
// same document, added when it was, with the new file's name, text and
// file. A document stored before files were kept has only its text.
func TestProjectDocumentsKeepTheFileTheyWereReadFrom(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	p := &auth.Principal{ID: "alice"}
	trip := "trip"
	rows.rows[rowMapKey(p, "project", trip)] = domain.StoredRow{ID: trip, ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	upload := func(name string, data []byte, replaced string) (domain.DocumentView, int) {
		t.Helper()
		fields := map[string]string{"key": keyBase64(key), "projectId": trip}
		if replaced != "" {
			fields["documentId"] = replaced
		}
		w := uploadRoute(h, "/v1/projects/documents/upload", name, data, fields, "alice")
		var doc domain.DocumentView
		json.Unmarshal(w.Body.Bytes(), &doc)
		return doc, w.Code
	}
	download := func(id string) *httptest.ResponseRecorder {
		return postRoute(h, "/v1/projects/documents/download", api.Object{"key": keyBase64(key), "projectId": trip, "documentId": id}, "alice")
	}

	// The text reads what is not UTF-8 as U+FFFD; the file keeps it.
	notes := []byte("Pack light \xff")
	added, code := upload("notes.txt", notes, "")
	if code != 200 || !added.HasFile || added.Content != "Pack light \uFFFD" {
		t.Fatalf("upload: HTTP %d %+v", code, added)
	}
	if w := download(added.ID); w.Code != 200 || !bytes.Equal(w.Body.Bytes(), notes) {
		t.Fatalf("download: HTTP %d %q", w.Code, w.Body.Bytes())
	}

	replaced, code := upload("packing.md", []byte("Bring boots"), added.ID)
	if code != 200 || replaced.ID != added.ID || replaced.CreatedAt != added.CreatedAt || replaced.Filename != "packing.md" || replaced.Content != "Bring boots" || !replaced.HasFile {
		t.Fatalf("new version: HTTP %d %+v, first %+v", code, replaced, added)
	}
	var project struct {
		Documents []domain.DocumentView `json:"documents"`
	}
	if w := postRoute(h, "/v1/projects/get", api.Object{"key": keyBase64(key), "id": trip}, "alice"); json.Unmarshal(w.Body.Bytes(), &project) != nil || len(project.Documents) != 1 || project.Documents[0].Content != "Bring boots" {
		t.Fatalf("project: HTTP %d %s", w.Code, w.Body)
	}
	if w := download(added.ID); w.Code != 200 || w.Body.String() != "Bring boots" {
		t.Fatalf("download of the new version: HTTP %d %q", w.Code, w.Body.Bytes())
	}

	// A new version of a document that is not there stores nothing.
	stored := attachmentsStored(rows)
	if _, code := upload("ghost.md", []byte("Boo"), "missing"); code != 404 || attachmentsStored(rows) != stored {
		t.Fatalf("a new version of a missing document: HTTP %d, %d files stored, was %d", code, attachmentsStored(rows), stored)
	}

	rows.rows[rowMapKey(p, "project_document", trip+"/old")] = domain.StoredRow{ID: trip + "/old", ETag: "1", Data: api.Raw(api.Object{"filename": "old.txt", "contentType": "text/plain", "sizeBytes": 3, "content": "old"}), Project: &trip, ProjectSet: true}
	if w := download("old"); w.Code != 404 {
		t.Fatalf("a document without its file: HTTP %d %s", w.Code, w.Body)
	}
}

// The artifacts list holds the artifacts the replies in the stored chats
// drew, or in a project's: the calls a client draws, each chat's newest
// first. Listing again opens no unchanged chat, and a chat changed since
// takes its old artifacts with it. An artifact opens with the arguments its
// reply drew it with.
func TestTheArtifactsListHoldsWhatTheChatsDrew(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	p := &auth.Principal{ID: "alice"}
	trip := "trip"
	rows.rows[rowMapKey(p, "project", trip)] = domain.StoredRow{ID: trip, ETag: "1", Data: api.Raw(api.Object{"name": "Trip"})}
	chat := func(id, etag, project string, blocks ...any) {
		data := api.Object{"id": id, "title": "Chat " + id, "titleState": "manual", "model": "auto", "presetId": nil, "pinned": false, "webSearchEnabled": false, "recordVersion": domain.RecordVersion,
			"messages": []any{api.Object{"id": "q", "role": "user", "createdAt": "2026-03-01T00:00:00Z", "content": "Draw it"},
				api.Object{"id": "a-" + id, "role": "assistant", "createdAt": "2026-03-0" + id[1:] + "T00:00:00Z", "content": "", "timeline": blocks}}}
		row := domain.StoredRow{ID: id, ETag: etag, Data: api.Raw(data)}
		if project != "" {
			row.Project, row.ProjectSet = &project, true
		}
		rows.rows[rowMapKey(p, "chat", id)] = row
	}
	draw := func(id, args string) api.Object {
		return api.Object{"id": "b-" + id, "type": "tool_call", "toolCallId": id, "name": domain.ArtifactWidget, "arguments": args, "complete": true}
	}
	packing := `{"title":"Packing list","source":{"type":"markdown","markdown":"- boots"}}`
	chat("c2", "1", trip, draw("packing", packing), draw("broken", `{"title":"No source"}`), api.Object{"id": "b-search", "type": "tool_call", "toolCallId": "search", "name": "web_search", "arguments": `{"query":"boots"}`},
		draw("route", `{"title":"Route","source":{"type":"url","url":"https://example.com/route"}}`))
	chat("c3", "1", trip, draw("map", `{"title":"Map","source":{"type":"html","html":"<p>map</p>"}}`))
	chat("c4", "1", "", draw("elsewhere", `{"title":"Elsewhere","source":{"type":"url","url":"https://example.com"}}`))
	// The chats come in the order their list shows them, which the stand-in
	// store does not keep, so the artifacts are compared chat by chat.
	list := func(project string) []domain.Artifact {
		t.Helper()
		in := api.Object{"key": keyBase64(key)}
		if project != "" {
			in["projectId"] = project
		}
		w := postRoute(h, "/v1/artifacts/list", in, "alice")
		var listed struct {
			Artifacts  []domain.Artifact `json:"artifacts"`
			NextCursor string            `json:"nextCursor"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &listed) != nil || listed.NextCursor != "" {
			t.Fatalf("list: HTTP %d %s", w.Code, w.Body)
		}
		slices.SortStableFunc(listed.Artifacts, func(a, b domain.Artifact) int { return strings.Compare(a.ThreadID, b.ThreadID) })
		return listed.Artifacts
	}
	want := []domain.Artifact{
		{ThreadID: "c2", ThreadTitle: "Chat c2", ProjectID: &trip, MessageID: "a-c2", ToolCallID: "route", Title: "Route", SourceType: "url", CreatedAt: "2026-03-02T00:00:00Z"},
		{ThreadID: "c2", ThreadTitle: "Chat c2", ProjectID: &trip, MessageID: "a-c2", ToolCallID: "packing", Title: "Packing list", SourceType: "markdown", CreatedAt: "2026-03-02T00:00:00Z"},
		{ThreadID: "c3", ThreadTitle: "Chat c3", ProjectID: &trip, MessageID: "a-c3", ToolCallID: "map", Title: "Map", SourceType: "html", CreatedAt: "2026-03-03T00:00:00Z"},
		{ThreadID: "c4", ThreadTitle: "Chat c4", MessageID: "a-c4", ToolCallID: "elsewhere", Title: "Elsewhere", SourceType: "url", CreatedAt: "2026-03-04T00:00:00Z"},
	}
	if got := list(""); !reflect.DeepEqual(got, want) {
		t.Fatalf("artifacts = %+v, want %+v", got, want)
	}
	opened := rows.loads["chat"]
	if got := list(trip); !reflect.DeepEqual(got, want[:3]) || rows.loads["chat"] != opened {
		t.Fatalf("the project's artifacts, opening %d chats again: %+v", rows.loads["chat"]-opened, got)
	}
	chat("c3", "2", trip)
	rows.unfetched = "c3"
	unavailable := postRoute(h, "/v1/artifacts/list", api.Object{"key": keyBase64(key), "projectId": trip}, "alice")
	if response := api.Obj(api.Obj(api.Parsed(unavailable.Body.Bytes()))["error"]); unavailable.Code != http.StatusBadGateway || response["code"] != "UPSTREAM_REFUSED" {
		t.Fatalf("listing a page storage could not read: HTTP %d %s", unavailable.Code, unavailable.Body)
	}
	rows.unfetched = ""
	if got := list(trip); !reflect.DeepEqual(got, want[:2]) {
		t.Fatalf("after the chat changed, artifacts = %+v", got)
	}

	open := func(thread, call string) *httptest.ResponseRecorder {
		return postRoute(h, "/v1/artifacts/get", api.Object{"key": keyBase64(key), "threadId": thread, "messageId": "a-" + thread, "toolCallId": call}, "alice")
	}
	var one struct {
		Artifact  domain.Artifact `json:"artifact"`
		Arguments string          `json:"arguments"`
	}
	if w := open("c2", "packing"); w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &one) != nil || one.Arguments != packing || !reflect.DeepEqual(one.Artifact, want[1]) {
		t.Fatalf("open: HTTP %d %s", w.Code, w.Body)
	}
	if w := open("c2", "broken"); w.Code != 404 {
		t.Errorf("opening an artifact no client draws: HTTP %d %s", w.Code, w.Body)
	}
	// A model may name calls in different replies alike; each reply's opens.
	later := `{"title":"Later","source":{"type":"markdown","markdown":"later"}}`
	row := rows.rows[rowMapKey(p, "chat", "c2")]
	editRow(&row, func(data api.Object) {
		data["messages"] = append(api.Arr(data["messages"]), api.Object{"id": "a-later", "role": "assistant", "createdAt": "2026-03-09T00:00:00Z", "content": "", "timeline": []any{draw("packing", later)}})
	})
	rows.rows[rowMapKey(p, "chat", "c2")] = row
	w := postRoute(h, "/v1/artifacts/get", api.Object{"key": keyBase64(key), "threadId": "c2", "messageId": "a-later", "toolCallId": "packing"}, "alice")
	if json.Unmarshal(w.Body.Bytes(), &one) != nil || one.Arguments != later {
		t.Fatalf("open the later reply's artifact: HTTP %d %s", w.Code, w.Body)
	}
}

// Listing again opens no chat that is unchanged, and reads the favorites
// once: a favorite the page lists is not opened again, and one another
// client marked in the profile alone still shows.
func TestListingAgainOpensNoUnchangedChat(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	for _, id := range []string{"c1", "c2", "c3"} {
		storedThread(rows, "alice", id)
	}
	list := func() (threads, pinned map[string]bool) {
		t.Helper()
		var page struct {
			Threads []domain.ThreadSummary `json:"threads"`
			Pinned  []domain.ThreadSummary `json:"pinned"`
		}
		w := postRoute(h, "/v1/threads/list", api.Object{"key": keyBase64(key)}, "alice")
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatalf("listing: HTTP %d %s", w.Code, w.Body)
		}
		threads, pinned = map[string]bool{}, map[string]bool{}
		for _, summary := range page.Threads {
			threads[summary.ID] = summary.Pinned
		}
		for _, summary := range page.Pinned {
			pinned[summary.ID] = summary.Pinned
		}
		return threads, pinned
	}
	list()
	rows.mu.Lock()
	rows.rows["user:alice/profile/profile"] = domain.StoredRow{ID: "profile", ETag: "1", Data: api.Raw(api.Object{"pinnedChatIds": []string{"c2"}})}
	clear(rows.loads)
	rows.mu.Unlock()
	threads, pinned := list()
	if !reflect.DeepEqual(threads, map[string]bool{"c1": false, "c2": true, "c3": false}) || !reflect.DeepEqual(pinned, map[string]bool{"c2": true}) {
		t.Fatalf("listed %v with favorites %v, want c2 a favorite", threads, pinned)
	}
	rows.mu.Lock()
	defer rows.mu.Unlock()
	if !reflect.DeepEqual(rows.loads, map[string]int{"profile": 1}) {
		t.Fatalf("listing again opened %v, want the profile once and no chat", rows.loads)
	}
}

// Every write of a chat tells the control plane when the chat was created,
// as the chat itself says: an imported chat when it was created where it
// came from, which is neither when its row is written nor when its last
// message was, and a fork when it was forked, which none of the messages
// it copies says.
func TestAChatsWritesReportWhenItWasCreated(t *testing.T) {
	h, rows, key := cloudImportHarness(t)
	keptAtControlplane(h)
	// The creation time each chat's last write carried, by the chat's id.
	var mu sync.Mutex
	carried := map[string]string{}
	rows.cp.Mu.Lock()
	rows.cp.CaptureHeaders = func(r *http.Request) {
		if id, ok := strings.CutPrefix(r.URL.Path, "/api/sync/blob/chat/"); ok && r.Method == http.MethodPut {
			mu.Lock()
			carried[id] = r.Header.Get(controlplane.HeaderChatCreatedAt)
			mu.Unlock()
		}
	}
	rows.cp.Mu.Unlock()
	reported := func(id string) string {
		mu.Lock()
		defer mu.Unlock()
		return carried[id]
	}

	result := importOf(t, h, "alice", fixture(t, "tinfoil-export.zip"), "tinfoil-export.zip", api.Object{"target": "cloud", "key": keyBase64(key)})
	importEnded(t, h, "alice", result.done)
	var page struct {
		Threads []domain.ThreadSummary `json:"threads"`
	}
	json.Unmarshal(postRoute(h, "/v1/threads/list", api.Object{"key": keyBase64(key)}, "alice").Body.Bytes(), &page)
	ids, created := map[string]string{}, map[string]string{}
	for _, thread := range page.Threads {
		ids[thread.Title], created[thread.Title] = thread.ID, reported(thread.ID)
	}
	if want := map[string]string{"Trip plans": "2026-04-01T08:00:00Z", "Sketches": "2026-04-02T08:00:00Z"}; !reflect.DeepEqual(created, want) {
		t.Fatalf("the imported chats were reported created at %v, want %v as their export dates them", created, want)
	}

	var source domain.ThreadWindow
	json.Unmarshal(postRoute(h, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": ids["Trip plans"]}, "alice").Body.Bytes(), &source)
	if len(source.Messages) != 2 {
		t.Fatalf("the imported chat reads as %+v", source)
	}
	var fork domain.ThreadSummary
	w := postRoute(h, "/v1/threads/fork", api.Object{"key": keyBase64(key), "threadId": source.ID, "messageId": source.Messages[1].ID}, "alice")
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &fork) != nil || fork.CreatedAt == nil || *fork.CreatedAt == created["Trip plans"] || reported(fork.ID) != *fork.CreatedAt {
		t.Fatalf("fork: HTTP %d %s, reported created at %q, want when it was forked", w.Code, w.Body, reported(fork.ID))
	}
}

// A chat whose row holds no creation time, as one written before the
// control plane kept them, has its own reported when it is read, at the
// revision read, to the account it is read in: a workspace's chat to the
// workspace's, and nothing to the person's own. A row that holds one is
// told nothing more, nor is a row told the activity time it already holds.
func TestReadingAChatReportsTheCreationTimeItsRowLacks(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", true)
	workspace := rows.cp.Workspace("alice", "org_b")
	chat := searchTestThread("old", "hello")
	chat.CreatedAt, chat.Messages[0].CreatedAt = "2025-03-01T00:00:00Z", "2025-06-01T00:00:00Z"
	kid, active := keyIDOf(key), time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	envelope, err := seal.Encrypt(key[:], api.Raw(chat), seal.AAD{KeyIDHex: kid, Scope: "chat", ID: chat.ID, ClerkUserID: auth.ChatWorkspaceAccountID("alice", "org_b")})
	if err != nil {
		t.Fatal(err)
	}
	workspace.SetBlob("chat", chat.ID, cpstub.Blob{ETag: 3, KeyID: kid, Body: envelope, ActivityAt: &active})
	for _, read := range []string{"first", "second"} {
		var got domain.ThreadSummary
		w := workspaceRoute(h, "/v1/threads/get", api.Object{"key": keyBase64(key), "id": chat.ID}, "alice", "org_b")
		if json.Unmarshal(w.Body.Bytes(), &got); w.Code != 200 || got.ID != chat.ID {
			t.Fatalf("the %s read: HTTP %d %s", read, w.Code, w.Body)
		}
	}
	workspace.Mu.Lock()
	created, activity := workspace.CreatedAtBackfills, workspace.ActivityBackfills
	workspace.Mu.Unlock()
	rows.cp.Mu.Lock()
	personal := rows.cp.CreatedAtBackfills
	rows.cp.Mu.Unlock()
	if want := []cpstub.CreatedAtBackfill{{ID: "old", ETag: "3", ChatCreatedAt: "2025-03-01T00:00:00Z"}}; !reflect.DeepEqual(created, want) || len(activity) != 0 || len(personal) != 0 {
		t.Fatalf("two reads reported the workspace creation times %+v and activity times %+v, and the person's own account %+v, want %+v once and nothing else", created, activity, personal, want)
	}
}

// The chat list comes newest first by each chat's latest activity, or by
// when each was created when asked, page after page, for the account and
// for a project. An order the harness does not know is refused, and lists
// nothing.
func TestChatsListByTheirLatestActivityOrByWhenTheyWereCreated(t *testing.T) {
	h, _, key := testChatHarness(t, nil)
	// The rows are stored at the control plane, which orders the list.
	keptAtControlplane(h)
	var project domain.Project
	if w := postRoute(h, "/v1/projects/create", api.Object{"key": keyBase64(key), "name": "Trip"}, "alice"); w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &project) != nil {
		t.Fatalf("project: HTTP %d %s", w.Code, w.Body)
	}
	// The chats were created in the order of their names, and each was
	// last active in another; all but c are in the project.
	chats := []struct {
		id, created, active string
		filed               bool
	}{
		{"a", "2025-01-01T00:00:00Z", "2025-08-01T00:00:00Z", true},
		{"b", "2025-02-01T00:00:00Z", "2025-05-01T00:00:00Z", true},
		{"c", "2025-03-01T00:00:00Z", "2025-07-01T00:00:00Z", false},
		{"d", "2025-04-01T00:00:00Z", "2025-06-01T00:00:00Z", true},
	}
	for _, chat := range chats {
		thread := searchTestThread(chat.id, "hello")
		thread.CreatedAt, thread.Messages[0].CreatedAt = chat.created, chat.active
		if w := postRoute(h, "/v1/threads/import", api.Object{"key": keyBase64(key), "threadId": chat.id, "thread": thread}, "alice"); w.Code != 200 {
			t.Fatalf("storing %s: HTTP %d %s", chat.id, w.Code, w.Body)
		}
		if !chat.filed {
			continue
		}
		if w := postRoute(h, "/v1/threads/update", api.Object{"key": keyBase64(key), "id": chat.id, "projectId": project.ID}, "alice"); w.Code != 200 {
			t.Fatalf("filing %s: HTTP %d %s", chat.id, w.Code, w.Body)
		}
	}
	// listed are the chats a client pages through, two to a page.
	listed := func(in api.Object) []string {
		t.Helper()
		in["key"], in["limit"] = keyBase64(key), 2
		ids := []string{}
		for len(ids) <= len(chats) {
			var page struct {
				Threads    []domain.ThreadSummary `json:"threads"`
				NextCursor string                 `json:"nextCursor"`
			}
			w := postRoute(h, "/v1/threads/list", in, "alice")
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Threads) > 2 {
				t.Fatalf("listing after %v: HTTP %d %s", ids, w.Code, w.Body)
			}
			for _, thread := range page.Threads {
				ids = append(ids, thread.ID)
			}
			if page.NextCursor == "" {
				break
			}
			in["cursor"] = page.NextCursor
		}
		return ids
	}
	for _, tc := range []struct {
		name string
		in   api.Object
		want []string
	}{
		{"with no order named", api.Object{}, []string{"a", "c", "d", "b"}},
		{"by activity", api.Object{"sort": "activity"}, []string{"a", "c", "d", "b"}},
		{"by creation", api.Object{"sort": "created"}, []string{"d", "c", "b", "a"}},
		{"of the project by creation", api.Object{"sort": "created", "projectId": project.ID}, []string{"d", "b", "a"}},
	} {
		if got := listed(tc.in); !slices.Equal(got, tc.want) {
			t.Errorf("the chats listed %s are %v, want %v", tc.name, got, tc.want)
		}
	}
	w := postRoute(h, "/v1/threads/list", api.Object{"key": keyBase64(key), "sort": "title"}, "alice")
	if answer := api.Obj(api.Parsed(w.Body.Bytes())); w.Code != http.StatusBadRequest || api.Obj(answer["error"])["code"] != "BAD_REQUEST" || answer["threads"] != nil {
		t.Errorf("listing in an order the harness does not know: HTTP %d %s", w.Code, w.Body)
	}
}

// The project list comes in the order the control plane lists it, newest
// first by when each project or one of its chats was last active, and says
// when that was for each project: the time the control plane reports for
// it, in UTC, or when the project was last updated where the control plane
// reports none, as an older one does. A project the key cannot open is
// left out without another taking its time, and one the control plane
// serves only when asked again keeps its place.
func TestProjectsListByTheirLatestActivity(t *testing.T) {
	h, rows, key := testChatHarness(t, nil)
	// The rows are stored at the control plane, which orders the list.
	keptAtControlplane(h)
	create := func(name string, sealedWith auth.ContentKey) domain.Project {
		t.Helper()
		var project domain.Project
		if w := postRoute(h, "/v1/projects/create", api.Object{"key": keyBase64(sealedWith), "name": name}, "alice"); w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &project) != nil {
			t.Fatalf("creating %s: HTTP %d %s", name, w.Code, w.Body)
		}
		return project
	}
	// Created in another order than they were last active in.
	trip, garden, taxes, retired := create("Trip", key), create("Garden", key), create("Taxes", key), create("Retired", randomKey())
	reported := map[string]time.Time{
		trip.ID:    time.Date(2025, 8, 1, 9, 30, 0, 123_000_000, time.FixedZone("CEST", 2*60*60)),
		retired.ID: time.Date(2025, 7, 1, 0, 0, 0, 0, time.UTC),
		garden.ID:  time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC),
	}
	rows.cp.Mu.Lock()
	for id, at := range reported {
		rows.cp.Blobs[cpstub.Key("project", id)].ActivityAt = &at
	}
	rows.cp.GetBlobFailures[cpstub.Key("project", taxes.ID)] = []int{http.StatusServiceUnavailable}
	rows.cp.Mu.Unlock()
	var page struct {
		Projects []domain.ListedProject `json:"projects"`
	}
	w := postRoute(h, "/v1/projects/list", api.Object{"key": keyBase64(key)}, "alice")
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil {
		t.Fatalf("list: HTTP %d %s", w.Code, w.Body)
	}
	listed := [][2]string{}
	for _, project := range page.Projects {
		listed = append(listed, [2]string{project.ID, project.ActivityAt})
	}
	if want := [][2]string{{taxes.ID, taxes.UpdatedAt}, {trip.ID, "2025-08-01T07:30:00.123Z"}, {garden.ID, "2025-05-01T00:00:00Z"}}; !reflect.DeepEqual(listed, want) {
		t.Fatalf("the projects listed as %v, want %v", listed, want)
	}
}
