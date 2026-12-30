package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
)

// The filename and extracted text share one sealed row. Keep only the
// directory entry across turns, never document bodies, thumbnails or keys.
type DocumentSummary struct {
	ID, ProjectID, Filename, ContentType, CreatedAt string
	UpdatedAt                                       string
	SizeBytes, TextBytes                            int
	HasFile                                         bool
	PromotedFrom                                    *domain.ProjectDocumentSource `json:"promotedFrom,omitempty"`
	Version                                         string
	etag                                            string
	sealed                                          []byte
}

const maxDocumentSummaries = 10_000

var ErrDocumentChanged = api.Err(409, "REVISION_CONFLICT", "A project document changed. Try again to read the current version.")

func (s *Store) documentCache() *expirable.LRU[summaryKey, DocumentSummary] {
	s.documentsOnce.Do(func() {
		s.documents = expirable.NewLRU[summaryKey, DocumentSummary](maxDocumentSummaries, nil, summaryLifetime)
	})
	return s.documents
}

func documentVersion(doc domain.ProjectDocument) string {
	h := sha256.New()
	if doc.File != nil {
		h.Write([]byte("file\x00"))
	} else {
		h.Write([]byte("text\x00"))
	}
	h.Write([]byte(doc.ProjectID))
	h.Write([]byte{0})
	h.Write([]byte(doc.ID))
	h.Write([]byte{0})
	if doc.File != nil {
		h.Write([]byte(doc.File.ID))
		h.Write([]byte{0})
	}
	h.Write([]byte(doc.Content))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func (s *Store) keepDocumentSummary(p *auth.Principal, kid string, row *domain.StoredRow, doc domain.ProjectDocument) DocumentSummary {
	entry := cardFor(doc, row.ETag).DocumentSummary
	if row.ETag != "" {
		s.documentCache().Add(summaryKey{p.Scope(), kid, row.ID}, entry)
	}
	return entry
}

// ProjectSnapshot pins membership before the first model call without
// opening any document. A repeated row on a later page supersedes the first.
type ProjectSnapshot struct {
	project   string
	revisions map[string]Revision
	order     []string
}

func (snap *ProjectSnapshot) Len() int { return len(snap.revisions) }

func (s *Store) ProjectSnapshot(ctx context.Context, p *auth.Principal, project string) (*ProjectSnapshot, error) {
	snap := &ProjectSnapshot{project: project, revisions: make(map[string]Revision)}
	for cursor := ""; ; {
		page, next, err := s.Rows.Revisions(ctx, p, "project_document", cursor, project, controlplane.ListByActivity, maxListPage)
		if err != nil {
			return nil, err
		}
		for _, rev := range page {
			if _, ok := snap.revisions[rev.ID]; !ok {
				snap.order = append(snap.order, rev.ID)
			}
			snap.revisions[rev.ID] = rev
		}
		if next == "" {
			return snap, nil
		}
		if next == cursor {
			return nil, api.Err(502, "UPSTREAM_REFUSED", "The document cursor did not advance")
		}
		cursor = next
	}
}

// On a cold listing only one batch of decrypted rows needs to fit in memory.
func (s *Store) ProjectDocumentSummaries(ctx context.Context, p *auth.Principal, key auth.ContentKey, snap *ProjectSnapshot) ([]DocumentSummary, error) {
	kid, cache := keyID(key), s.documentCache()
	found := make(map[string]DocumentSummary, snap.Len())
	var missing []string
	var catalog observability.DocumentCatalog
	for id, rev := range snap.revisions {
		cacheKey := summaryKey{p.Scope(), kid, id}
		if entry, ok := cache.Get(cacheKey); ok && entry.etag == rev.ETag {
			catalog.CacheHit = true
			entry.sealed = rev.DocumentCard
			found[id] = entry
			continue
		}
		if len(rev.DocumentCard) != 0 {
			if card, err := openDocumentCard(key, p.Account(), snap.project, rev); err == nil {
				catalog.IndexHit = true
				cache.Add(cacheKey, card.DocumentSummary)
				card.sealed = rev.DocumentCard
				found[id] = card.DocumentSummary
				continue
			}
			catalog.Invalid = true
		} else {
			catalog.Missing = true
		}
		missing = append(missing, id)
	}
	s.DocumentMetrics.ObserveDocumentCatalog(catalog)
	var backfill []documentCard
	for batch := range slices.Chunk(missing, pullConcurrency) {
		rows, failed, err := s.Rows.Pull(ctx, p, key, "project_document", batch)
		if err != nil {
			return nil, err
		}
		for _, id := range batch {
			if err := failed[id]; err != nil {
				return nil, err
			}
		}
		if len(rows) != len(batch) {
			return nil, ErrDocumentChanged
		}
		for i := range rows {
			row := &rows[i]
			pinned := snap.revisions[row.ID].ETag
			if row.ETag != pinned && (row.RewrappedFrom == "" || row.RewrappedFrom != pinned) {
				return nil, ErrDocumentChanged
			}
			doc, err := domain.ReadProjectDocument(row, snap.project)
			if err != nil {
				return nil, err
			}
			entry := s.keepDocumentSummary(p, kid, row, doc)
			found[row.ID] = entry
			backfill = append(backfill, documentCard{DocumentSummary: entry, File: doc.File})
		}
	}
	if len(backfill) > 0 {
		outcome := indexDocumentCards(ctx, s.Controlplane, p, key, snap.project, backfill)
		s.DocumentMetrics.ObserveDocumentWrite(observability.DocumentBackfill, outcome)
	}
	entries := make([]DocumentSummary, 0, snap.Len())
	for _, id := range snap.order {
		entries = append(entries, found[id])
	}
	return entries, nil
}

func (s *Store) OpenProjectDocument(ctx context.Context, p *auth.Principal, key auth.ContentKey, entry DocumentSummary) (domain.ProjectDocument, error) {
	doc, err := s.ProjectDocument(ctx, p, key, entry.ProjectID, entry.ID)
	if err != nil {
		if api.AsError(err).HTTP == 404 {
			return domain.ProjectDocument{}, ErrDocumentChanged
		}
		return domain.ProjectDocument{}, err
	}
	if documentVersion(doc) != entry.Version {
		return domain.ProjectDocument{}, ErrDocumentChanged
	}
	return doc, nil
}
