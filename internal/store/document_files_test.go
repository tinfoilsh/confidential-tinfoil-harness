package store

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
)

func TestDocumentMetricsCountOperationsWithoutDocumentDetails(t *testing.T) {
	h := newRowsHarness(t)
	ctx := t.Context()
	metrics := func() *observability.Metrics {
		return observability.New(func() (int, int, int) { return 0, 0, 0 }, func() int { return 0 })
	}
	worker, front := metrics(), metrics()
	h.rows.DocumentMetrics, h.store.DocumentMetrics = worker, worker
	var events []observability.Event
	worker.Forward = func(e observability.Event) {
		events = append(events, e)
		front.Apply(e)
	}
	const project = "private-project"
	const changed = project + "/private-first"
	for _, id := range []string{changed, project + "/private-second", project + "/private-third"} {
		h.push(t, "project_document", id, `{"filename":"private.txt","content":"private text"}`)
		if id != project+"/private-third" {
			blob := h.stored("project_document", id)
			blob.DocumentCard = nil
			h.cp.SetBlob("project_document", id, blob)
		}
	}
	// One revision moves after the listing has read both bodies but before
	// the control plane accepts their metadata.
	h.cp.CaptureHeaders = func(r *http.Request) {
		if r.URL.Path == controlplane.DocumentCardsPath {
			h.cp.Mu.Lock()
			h.cp.Blobs[cpstub.Key("project_document", changed)].ETag++
			h.cp.Mu.Unlock()
		}
	}
	list := func() {
		t.Helper()
		snapshot, err := h.store.ProjectSnapshot(ctx, h.p, project)
		if err != nil {
			t.Fatal(err)
		}
		if docs, err := h.store.ProjectDocumentSummaries(ctx, h.p, h.key, snapshot); err != nil || len(docs) != 3 {
			t.Fatalf("a missed write interrupted the catalog: %v", err)
		}
	}
	list()
	list()
	h.cp.Mu.Lock()
	h.cp.CaptureHeaders = nil
	h.cp.Blobs[cpstub.Key("project_document", changed)].DocumentCard = []byte("private broken card")
	h.cp.Mu.Unlock()
	list()
	list()
	save := observability.Event{Kind: "document_index_write", Scope: "save", Outcome: "indexed"}
	want := []observability.Event{
		save, save, save,
		{Kind: "document_catalog", Catalog: &observability.DocumentCatalog{IndexHit: true, Missing: true}},
		{Kind: "document_index_write", Scope: "backfill", Outcome: "partial"},
		{Kind: "document_catalog", Catalog: &observability.DocumentCatalog{CacheHit: true, Missing: true}},
		{Kind: "document_index_write", Scope: "backfill", Outcome: "rejected"},
		{Kind: "document_catalog", Catalog: &observability.DocumentCatalog{CacheHit: true, Invalid: true}},
		{Kind: "document_index_write", Scope: "backfill", Outcome: "indexed"},
		{Kind: "document_catalog", Catalog: &observability.DocumentCatalog{CacheHit: true}},
	}
	worker.ObserveDocumentWrite("private-operation", "indexed")
	worker.ObserveDocumentWrite("save", "private-error")
	if !reflect.DeepEqual(events, want) {
		t.Fatal("worker forwarded unexpected indexing data")
	}
	front.Apply(observability.Event{Kind: save.Kind, Scope: "private-operation", Outcome: save.Outcome})
	front.Apply(observability.Event{Kind: save.Kind, Scope: save.Scope, Outcome: "private-error"})
	w := httptest.NewRecorder()
	front.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	text := w.Body.String()
	for _, sample := range []string{
		`harness_project_document_catalogs_total{outcome="cache_hit"} 3`,
		`harness_project_document_catalogs_total{outcome="missing"} 2`,
		`harness_project_document_index_writes_total{operation="backfill",outcome="partial"} 1`,
		`harness_project_document_index_writes_total{operation="backfill",outcome="rejected"} 1`,
		`harness_project_document_index_writes_total{operation="backfill",outcome="indexed"} 1`,
	} {
		if !strings.Contains(text, "\n"+sample+"\n") {
			t.Errorf("missing metric: %s", sample)
		}
	}
	for _, private := range []string{"private", h.p.ID, string(h.p.JWT), h.kid} {
		if strings.Contains(text, private) {
			t.Fatal("metrics exposed private data")
		}
	}
}

func TestFirstProjectListingCanResealButCannotSubstituteADocument(t *testing.T) {
	for _, replace := range []bool{false, true} {
		h := newRowsHarness(t)
		h.cp.CurrentKeyID = h.kid
		ctx := t.Context()
		const id = "trip/notes"
		seed := func(revision int64, text string) {
			h.cp.SetBlob("project_document", id, cpstub.Blob{ETag: revision,
				Body: sealLegacyV0(t, h.key, []byte(`{"filename":"notes.txt","content":"`+text+`"}`))})
		}
		seed(1, "Rome")
		snapshot, err := h.store.ProjectSnapshot(ctx, h.p, "trip")
		if err != nil {
			t.Fatal(err)
		}
		if replace {
			seed(2, "Oslo")
		}
		entries, err := h.store.ProjectDocumentSummaries(ctx, h.p, h.key, snapshot)
		if replace {
			if !errors.Is(err, ErrDocumentChanged) || len(entries) != 0 {
				t.Fatalf("a replacement resealed during the read was accepted: %v", err)
			}
			continue
		}
		if err != nil || len(entries) != 1 || entries[0].etag != "2" {
			t.Fatalf("first listing after reseal: entries=%d, err=%v", len(entries), err)
		}
		doc, err := h.store.OpenProjectDocument(ctx, h.p, h.key, entries[0])
		if err != nil || doc.Content != "Rome" || len(h.stored("project_document", id).DocumentCard) == 0 {
			t.Fatalf("resealed document was not readable and indexed: %v", err)
		}
	}
}

func TestProjectCatalogRequiresTheSameKeyAndRevision(t *testing.T) {
	h := newRowsHarness(t)
	ctx := context.Background()
	h.push(t, "project_document", "trip/plan", `{"filename":"plan.txt","content":"Rome"}`)
	h.push(t, "project_document", "other/plan", `{"filename":"notes.txt","content":"Lima"}`)
	snapshot, err := h.store.ProjectSnapshot(ctx, h.p, "trip")
	if err != nil {
		t.Fatal(err)
	}
	entries, err := h.store.ProjectDocumentSummaries(ctx, h.p, h.key, snapshot)
	if err != nil || len(entries) != 1 || entries[0].Filename != "plan.txt" {
		t.Fatalf("project catalog: %+v, %v", entries, err)
	}
	if got, err := h.store.ProjectDocumentSummaries(ctx, h.p, randomKey(), snapshot); codeOf(err) != "KEY_MISMATCH" || len(got) != 0 {
		t.Fatalf("a different key read the cached catalog: %+v, %v", got, err)
	}
	_, err = h.store.SaveProjectDocument(ctx, h.p, h.key, domain.ProjectDocument{ID: "plan", ProjectID: "trip", Filename: "plan.txt", Content: "Oslo"}, true)
	if err != nil {
		t.Fatal(err)
	}
	if old, err := h.store.ProjectDocumentSummaries(ctx, h.p, h.key, snapshot); err != nil || len(old) != 1 || old[0].Version != entries[0].Version {
		t.Fatalf("old snapshot lost the pinned catalog: %v", err)
	}
	if _, err := h.store.OpenProjectDocument(ctx, h.p, h.key, entries[0]); !errors.Is(err, ErrDocumentChanged) {
		t.Fatalf("old catalog read a replacement: %v", err)
	}
}

func TestColdProjectCatalogAndOriginalDoNotReadDocumentBodies(t *testing.T) {
	h := newRowsHarness(t)
	ctx := t.Context()
	const project, id = "library", "report"
	const rowID = project + "/" + id
	file, err := h.store.PutDocumentFile(ctx, h.p, project, id, []byte("pdf bytes"))
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Repeat("extracted text\n", 10_000)
	_, err = h.store.SaveProjectDocument(ctx, h.p, h.key, domain.ProjectDocument{
		ID: id, ProjectID: project, Filename: "private.pdf", ContentType: "application/pdf",
		SizeBytes: len("pdf bytes"), Content: text, File: file,
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	blob := h.stored("project_document", rowID)
	if len(blob.DocumentCard) == 0 || bytes.Contains(blob.DocumentCard, []byte("private.pdf")) || bytes.Contains(blob.DocumentCard, []byte(file.Key)) {
		t.Fatal("upload did not publish sealed metadata")
	}
	var bodyReads atomic.Int32
	h.cp.CaptureHeaders = func(r *http.Request) {
		if r.URL.Path == "/api/sync/list-status" && r.URL.Query().Get("project_id") != project {
			t.Error("unscoped project listing")
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/sync/blob/project_document/") {
			bodyReads.Add(1)
		}
	}
	cold := func() DocumentSummary {
		t.Helper()
		s := &Store{Rows: h.rows, Controlplane: h.store.Controlplane, Buckets: h.store.Buckets}
		snap, err := s.ProjectSnapshot(ctx, h.p, project)
		if err != nil {
			t.Fatal(err)
		}
		entries, err := s.ProjectDocumentSummaries(ctx, h.p, h.key, snap)
		if err != nil || len(entries) != 1 || entries[0].Filename != "private.pdf" || entries[0].TextBytes != len(text) || !entries[0].HasFile {
			t.Fatalf("cold catalog lost document metadata: %v", err)
		}
		return entries[0]
	}
	entry := cold()
	original, err := h.store.OpenProjectOriginal(ctx, h.p, h.key, entry)
	if err != nil || string(original) != "pdf bytes" || bodyReads.Load() != 0 {
		t.Fatalf("listing and downloading original fetched %d document bodies: %v", bodyReads.Load(), err)
	}
	doc, err := h.store.OpenProjectDocument(ctx, h.p, h.key, entry)
	if err != nil || doc.Content != text || bodyReads.Load() != 1 {
		t.Fatalf("reading extracted text fetched %d document bodies: %v", bodyReads.Load(), err)
	}
	for _, broken := range [][]byte{nil, []byte("bad metadata")} {
		blob.DocumentCard = broken
		h.cp.SetBlob("project_document", rowID, blob)
		bodyReads.Store(0)
		if cold().Version != entry.Version || cold().Version != entry.Version || bodyReads.Load() != 1 {
			t.Fatalf("missing or invalid metadata was not repaired in one body read: %d", bodyReads.Load())
		}
	}
}

// A document's write names the file it keeps, so the purge sweep deletes
// a version's file once a newer version replaces it, and the last file
// once the document is deleted, while the file the document names stays
// readable under the key its row seals.
func TestADocumentKeepsOnlyTheFileItsLatestWriteNames(t *testing.T) {
	h := newRowsHarness(t)
	ctx := context.Background()
	h.push(t, "project", "trip", `{"name":"Trip"}`)
	upload := func(document string, replace bool, data string) domain.ProjectDocument {
		t.Helper()
		replaced := ""
		if replace {
			replaced = document
		}
		p := *h.p
		var err error
		if p.Grant, err = h.rows.AuthorizeStorage(ctx, h.p, h.key, "project-upload", "trip", replaced); err != nil {
			t.Fatal(err)
		}
		file, err := h.store.PutDocumentFile(ctx, &p, "trip", document, []byte(data))
		if err != nil {
			t.Fatalf("store %s's file: %v", document, err)
		}
		doc, err := h.store.SaveProjectDocument(ctx, &p, h.key, domain.ProjectDocument{ID: document, ProjectID: "trip", Filename: "plan.md", ContentType: "text/markdown", SizeBytes: len(data), Content: data, File: file}, replace)
		if err != nil {
			t.Fatalf("save %s: %v", document, err)
		}
		return doc
	}
	read := func(document string) string {
		t.Helper()
		doc, err := h.store.ProjectDocument(ctx, h.p, h.key, "trip", document)
		if err != nil {
			t.Fatalf("load %s: %v", document, err)
		}
		data, err := h.store.DocumentFile(ctx, h.p, &doc)
		if err != nil {
			t.Fatalf("read %s's file: %v", document, err)
		}
		return string(data)
	}

	first := upload("plan", false, "Day one")
	second := upload("plan", true, "Day one and two")
	if second.CreatedAt != first.CreatedAt || read("plan") != "Day one and two" {
		t.Fatalf("the new version was added %q (first %q) and reads %q", second.CreatedAt, first.CreatedAt, read("plan"))
	}
	if deleted, err := h.store.purgeUnreferenced(ctx); deleted != 1 || err != nil || h.bk.Has(first.File.ID) || !h.bk.Has(second.File.ID) {
		t.Fatalf("sweep = (%d, %v); buckets holds the first version=%v, the second=%v", deleted, err, h.bk.Has(first.File.ID), h.bk.Has(second.File.ID))
	}
	if read("plan") != "Day one and two" {
		t.Fatal("the sweep took the file the document names")
	}

	// A replacement may store a file for its own document alone.
	p := *h.p
	p.Grant, _ = h.rows.AuthorizeStorage(ctx, h.p, h.key, "project-upload", "trip", "plan")
	if _, err := h.store.PutDocumentFile(ctx, &p, "trip", "other", []byte("x")); !errors.Is(err, errRunScope) {
		t.Fatalf("a replacement of plan stored a file for another document: %v", err)
	}

	if err := h.store.RemoveRow(ctx, h.p, h.key, "project_document", "trip/plan"); err != nil {
		t.Fatal(err)
	}
	if deleted, err := h.store.purgeUnreferenced(ctx); deleted != 1 || err != nil || h.bk.Has(second.File.ID) {
		t.Fatalf("sweep after the delete = (%d, %v); buckets still holds the file=%v", deleted, err, h.bk.Has(second.File.ID))
	}
}
