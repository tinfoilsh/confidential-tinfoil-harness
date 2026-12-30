package store

import (
	"context"
	"slices"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
)

// The authenticated identity binds the card to one account, project,
// document and revision. Only the sealed form can leave the worker.
type documentCard struct {
	DocumentSummary
	File *domain.DocumentFile `json:"file,omitempty"`
}

func cardFor(doc domain.ProjectDocument, etag string) documentCard {
	return documentCard{DocumentSummary: DocumentSummary{
		ID: doc.ID, ProjectID: doc.ProjectID, Filename: doc.Filename, ContentType: doc.ContentType,
		CreatedAt: doc.CreatedAt, UpdatedAt: doc.UpdatedAt, SizeBytes: doc.SizeBytes, TextBytes: len(doc.Content),
		HasFile: doc.File != nil, Version: documentVersion(doc), etag: etag,
		PromotedFrom: doc.PromotedFrom,
	}, File: doc.File}
}

const documentIndexTimeout = 5 * time.Second

// Indexing is recoverable. A missing or unreadable card is rebuilt from
// the authoritative row, even if a write ended before indexing.
func indexDocumentCards(ctx context.Context, cp *controlplane.Client, p *auth.Principal, key auth.ContentKey, project string, docs []documentCard) string {
	defer clear(key[:])
	ctx, cancel := context.WithTimeout(ctx, documentIndexTimeout)
	defer cancel()
	var submitted, indexed int
	for batch := range slices.Chunk(docs, controlplane.MaxDocumentCards) {
		req := controlplane.DocumentCardsRequest{ProjectID: project}
		for _, doc := range batch {
			id := project + "/" + doc.ID + "/" + doc.etag
			encrypted, err := sealRecordPart(key, p.Account(), seal.ScopeDocumentCard, id, doc)
			if err != nil || len(encrypted) > controlplane.MaxDocumentCardBytes {
				continue
			}
			req.Cards = append(req.Cards, controlplane.DocumentCard{ID: doc.ID, ETag: doc.etag, Card: encrypted})
		}
		if len(req.Cards) != 0 {
			written, err := cp.PutDocumentCards(ctx, CallerOf(p), keyID(key), req)
			if err != nil {
				return observability.IndexFailed
			}
			submitted += len(req.Cards)
			indexed += written
		}
	}
	switch {
	case submitted == 0:
		return observability.IndexUnsealable
	case indexed == 0:
		return observability.IndexRejected
	case indexed < len(docs):
		return observability.IndexPartial
	default:
		return observability.IndexComplete
	}
}

func openDocumentCard(key auth.ContentKey, owner, project string, rev Revision) (documentCard, error) {
	defer clear(key[:])
	var card documentCard
	if err := openRecordPart(key, owner, seal.ScopeDocumentCard, rev.ID+"/"+rev.ETag, rev.DocumentCard, &card); err != nil {
		return documentCard{}, err
	}
	if card.ProjectID != project || project+"/"+card.ID != rev.ID || card.Version == "" || card.HasFile != (card.File != nil) || card.TextBytes < 0 {
		return documentCard{}, errRowUnreadable
	}
	card.etag = rev.ETag
	return card, nil
}

func (s *Store) OpenProjectOriginal(ctx context.Context, p *auth.Principal, key auth.ContentKey, entry DocumentSummary) ([]byte, error) {
	if len(entry.sealed) != 0 {
		id := entry.ProjectID + "/" + entry.ID
		if p.Grant != nil && !(*grantScope)(p.Grant).permitsPull(key, "project_document", []string{id}) {
			return nil, errRunScope
		}
		rev := Revision{ID: id, ETag: entry.etag, DocumentCard: entry.sealed}
		if card, err := openDocumentCard(key, p.Account(), entry.ProjectID, rev); err == nil && card.Version == entry.Version {
			return s.DocumentFile(ctx, p, &domain.ProjectDocument{File: card.File})
		}
	}
	doc, err := s.OpenProjectDocument(ctx, p, key, entry)
	if err != nil {
		return nil, err
	}
	return s.DocumentFile(ctx, p, &doc)
}
