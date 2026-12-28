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
)

// The filename and extracted text share one sealed row. Keep only the
// directory entry across turns, never document bodies, thumbnails or keys.
type DocumentSummary struct {
	ID, ProjectID, Filename, ContentType, CreatedAt string
	SizeBytes, TextBytes                            int
	HasFile                                         bool
	Version                                         string
	etag                                            string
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
	entry := DocumentSummary{
		ID: doc.ID, ProjectID: doc.ProjectID, Filename: doc.Filename, ContentType: doc.ContentType,
		CreatedAt: doc.CreatedAt, SizeBytes: doc.SizeBytes, TextBytes: len(doc.Content),
		HasFile: doc.File != nil, Version: documentVersion(doc), etag: row.ETag,
	}
	if row.ETag != "" {
		s.documentCache().Add(summaryKey{p.Scope(), kid, row.ID}, entry)
	}
	return entry
}

// ProjectSnapshot pins membership before the first model call without
// opening any document. A repeated row on a later page supersedes the first.
type ProjectSnapshot struct {
	project   string
	revisions map[string]string
}

func (snap *ProjectSnapshot) Len() int { return len(snap.revisions) }

func (s *Store) ProjectSnapshot(ctx context.Context, p *auth.Principal, project string) (*ProjectSnapshot, error) {
	snap := &ProjectSnapshot{project: project, revisions: make(map[string]string)}
	for cursor := ""; ; {
		page, next, err := s.Rows.Revisions(ctx, p, "project_document", cursor, project, controlplane.ListByActivity, maxListPage)
		if err != nil {
			return nil, err
		}
		for _, rev := range page {
			snap.revisions[rev.ID] = rev.ETag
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
	entries := make([]DocumentSummary, 0, snap.Len())
	var missing []string
	for id, etag := range snap.revisions {
		if entry, ok := cache.Get(summaryKey{p.Scope(), kid, id}); ok && entry.etag == etag {
			entries = append(entries, entry)
		} else {
			missing = append(missing, id)
		}
	}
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
			if row.ETag != snap.revisions[row.ID] {
				return nil, ErrDocumentChanged
			}
			doc, err := domain.ReadProjectDocument(row, snap.project)
			if err != nil {
				return nil, err
			}
			entries = append(entries, s.keepDocumentSummary(p, kid, row, doc))
		}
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
