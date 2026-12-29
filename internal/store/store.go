package store

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"sync"

	"github.com/google/uuid"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/jobs"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
)

type Store struct {
	Repair Repairer
	Rows   RowStore
	// Controlplane keeps the attachment index, the key registry and the
	// change ledger; Buckets holds attachment bytes.
	Controlplane *controlplane.Client
	Buckets      *buckets.Client
	// Reseals runs each caller's reseal of the rows an older key sealed.
	Reseals *jobs.Runner[ResealReport]
	// Search forgets a caller's search index when a new key fences it off.
	Search SearchResetter
	// LegacyProbes counts the checks of keys registered over rows from
	// before the registry.
	LegacyProbes    LegacyProbeObserver
	DocumentMetrics *observability.Metrics

	summariesOnce sync.Once
	summaries     *expirable.LRU[summaryKey, keptSummary]
	documentsOnce sync.Once
	documents     *expirable.LRU[summaryKey, DocumentSummary]
}

// CallerOf is who the control plane's calls for p's request act for: the
// person, in the workspace their request names.
func CallerOf(p *auth.Principal) controlplane.Caller {
	return controlplane.Caller{JWT: string(p.JWT), UserID: p.ID, OrgID: p.Org}
}

// Busy reports whether the store holds an active or retained reseal job.
func (s *Store) Busy() bool {
	return s != nil && s.Reseals.Busy()
}

// SearchResetter drops what is held for a caller's search index once the
// control plane has fenced it off, and the object it named.
type SearchResetter interface {
	Forget(ctx context.Context, owner, objectKey string)
}

// The store is the harness's typed view of what a caller keeps: chats, the
// profile, projects and their documents, attachments and keys. Nothing
// else reaches the rows. Rows are read through the legacy reader, so a row any
// client wrote reads in the current format.

var errEveryCommitConflicted = api.Err(409, "REVISION_CONFLICT", "The row changed during every commit attempt")

// Push writes a row at the revision it was read at; an empty one creates
// it. A push whose outcome is unknown is sent again under the same
// idempotency key, which the control plane answers with the first push's outcome.
func (s *Store) Push(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope string, row *domain.StoredRow) error {
	nonce := uuid.NewString()
	for attempt := 1; ; attempt++ {
		etag, err := s.Rows.Push(ctx, p, key, scope, row, nonce)
		if err == nil {
			row.ETag = etag
			return nil
		}
		if api.AsError(err).Code != "SYNC_OUTCOME_UNKNOWN" || attempt == MaxCommitAttempts {
			return err
		}
	}
}

// CommitRow applies edit to a row as read now and pushes it at that
// revision, again after a conflict, so a conflict never overwrites another
// writer's change with an old copy. With create, a missing row is made.
func (s *Store) CommitRow(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, id string, create bool, edit func(row *domain.StoredRow, exists bool) error) error {
	for attempt := 0; attempt < MaxCommitAttempts; attempt++ {
		row, err := s.Rows.Load(ctx, p, key, scope, id)
		exists := err == nil
		if !exists {
			if !create || api.AsError(err).HTTP != 404 {
				return err
			}
			row = &domain.StoredRow{ID: id}
		}
		if err := edit(row, exists); err != nil {
			return err
		}
		err = s.Push(ctx, p, key, scope, row)
		if err == nil || api.AsError(err).Code != "REVISION_CONFLICT" {
			return err
		}
	}
	return errEveryCommitConflicted
}

// EachRowOrUnreadable visits every row of a scope, or of a project's chats,
// and names each row the control plane holds that the key cannot open.
func (s *Store) EachRowOrUnreadable(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, project string, visit func(*domain.StoredRow) error, unreadable func(string)) error {
	return s.EachPage(ctx, p, key, scope, project, func(rows []domain.StoredRow, unopened []string) error {
		for _, id := range unopened {
			unreadable(id)
		}
		for _, row := range rows {
			if err := visit(&row); err != nil {
				return err
			}
		}
		return nil
	})
}

// EachPage visits every page of a scope's rows, or of a project's chats,
// with the ids of the rows on it the key cannot open. Each row is visited
// once: reading a chat written before the control plane kept its activity
// records it, which files the chat behind the pages already listed, and
// the next pages list it again.
func (s *Store) EachPage(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, project string, visit func(rows []domain.StoredRow, unreadable []string) error) error {
	cursor, seen := "", map[string]bool{}
	again := func(id string) bool {
		listed := seen[id]
		seen[id] = true
		return listed
	}
	for {
		page, err := s.Rows.List(ctx, p, key, scope, cursor, project, 100)
		if err != nil {
			return err
		}
		rows := slices.DeleteFunc(page.Rows, func(row domain.StoredRow) bool { return again(row.ID) })
		unreadable := slices.DeleteFunc(slices.Sorted(maps.Keys(page.Unreadable)), again)
		if err := visit(rows, unreadable); err != nil {
			return err
		}
		if page.Next == "" {
			return nil
		}
		if cursor == page.Next {
			return api.Err(502, "UPSTREAM_REFUSED", "The storage cursor did not advance")
		}
		cursor = page.Next
	}
}

func (s *Store) EachRow(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, project string, visit func(*domain.StoredRow) error) error {
	return s.EachRowOrUnreadable(ctx, p, key, scope, project, visit, func(string) {})
}

// RefuseUnreadable fails a read that would leave out a row this harness
// cannot read, as a turn of a project does: it reads every document, and one
// left out would change what the model is told.
func RefuseUnreadable(_ string, err error) error { return err }

// Chats

func (s *Store) LoadThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, id string) (*domain.ThreadRow, error) {
	row, err := s.Rows.Load(ctx, p, key, "chat", id)
	if err != nil {
		return nil, err
	}
	return domain.ReadThreadRow(row)
}

func (s *Store) ThreadBatch(ctx context.Context, p *auth.Principal, key auth.ContentKey, ids []string) ([]*domain.ThreadRow, error) {
	rows, failed, err := s.Rows.Pull(ctx, p, key, "chat", ids)
	if err != nil {
		return nil, err
	}
	for _, err := range failed {
		if api.AsError(err).HTTP != 409 {
			return nil, err
		}
	}
	threads := make([]*domain.ThreadRow, 0, len(rows))
	for i := range rows {
		// A chat this harness cannot read is left out, as one the key cannot
		// open is.
		if t, err := domain.ReadThreadRow(&rows[i]); err == nil {
			threads = append(threads, t)
		}
	}
	return threads, nil
}

func (s *Store) RemoveThreadRevision(ctx context.Context, p *auth.Principal, key auth.ContentKey, id, revision string) error {
	return s.Rows.RemoveRevision(ctx, p, key, id, revision)
}

// Repairer places the attachments a pushed chat names that the control
// plane does not hold under it.
type Repairer interface {
	RepairAttachments(context.Context, *auth.Principal, auth.ContentKey, *domain.Thread, []string) error
}

// SaveThread pushes a chat at the revision it was read at. A chat naming
// attachments the control plane does not hold under it is repaired once and pushed again.
// Its summary is kept at the new revision, so a listing need not open it.
func (s *Store) SaveThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, row *domain.ThreadRow) error {
	row.RecordVersion = domain.RecordVersion
	if row.ForkExports != nil {
		row.RecordVersion = domain.ForkRecordVersion
	}
	row.UpdatedAt = api.Timestamp()
	for repaired := false; ; repaired = true {
		stored := domain.StoredRow{ID: row.ID, ETag: row.ETag, Data: api.Raw(row.Thread), Project: row.ProjectID, ProjectSet: true}
		err := s.Push(ctx, p, key, "chat", &stored)
		if err == nil {
			row.ETag = stored.ETag
			s.keepSummary(p, keyID(key), row)
			return nil
		}
		if e := api.AsError(err); e.Code != "MISSING_ATTACHMENT" || repaired {
			return err
		} else if err := s.Repair.RepairAttachments(ctx, p, key, &row.Thread, e.Missing); err != nil {
			return err
		}
	}
}

// MutateThread applies change to a stored chat as read now, again after a
// conflict, so a conflict never overwrites another writer's change.
func (s *Store) MutateThread(ctx context.Context, p *auth.Principal, key auth.ContentKey, id string, change func(*domain.Thread) error) (*domain.ThreadRow, error) {
	for attempt := 0; attempt < MaxCommitAttempts; attempt++ {
		row, err := s.LoadThread(ctx, p, key, id)
		if err != nil {
			return nil, err
		}
		if err := change(&row.Thread); err != nil {
			return nil, err
		}
		err = s.SaveThread(ctx, p, key, row)
		if err == nil {
			return row, nil
		}
		if api.AsError(err).Code != "REVISION_CONFLICT" {
			return nil, err
		}
	}
	return nil, errEveryCommitConflicted
}

// A deletion needs no revision: the store reads the row's, retries a race, and
// treats a missing row as deleted.
func (s *Store) RemoveRow(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, id string) error {
	return s.Rows.Remove(ctx, p, key, scope, id)
}

// ChatIDs lists every chat id of a user, or of a project, unopened.
func (s *Store) ChatIDs(ctx context.Context, p *auth.Principal, project string) ([]string, error) {
	return s.Rows.IDs(ctx, p, "chat", project)
}

// SearchResults are the chats a search found, in its order, and how many of
// them this harness cannot open, which are left out. A chat deleted since
// it was indexed is not a result. One the control plane could not serve in
// time fails the search, which may find it when run again.
func (s *Store) SearchResults(ctx context.Context, p *auth.Principal, key auth.ContentKey, ids []string) ([]*domain.ThreadRow, int, error) {
	rows, failed, err := s.Rows.Pull(ctx, p, key, "chat", ids)
	if err != nil {
		return nil, 0, err
	}
	pulled := map[string]*domain.StoredRow{}
	for i := range rows {
		pulled[rows[i].ID] = &rows[i]
	}
	found, unreadable := []*domain.ThreadRow{}, 0
	for _, id := range ids {
		row, pulledRow := pulled[id]
		switch err := failed[id]; {
		case errors.Is(err, ErrRowNotFetched):
			return nil, 0, err
		case err != nil:
			unreadable++
		case pulledRow:
			if thread, err := domain.ReadThreadRow(row); err != nil {
				unreadable++
			} else {
				found = append(found, thread)
			}
		}
	}
	return found, unreadable, nil
}

// Profile

// LoadProfile is the user's profile, or nil without one.
func (s *Store) LoadProfile(ctx context.Context, p *auth.Principal, key auth.ContentKey) (*domain.StoredProfile, error) {
	row, err := s.Rows.Load(ctx, p, key, "profile", "profile")
	if err != nil {
		if api.AsError(err).HTTP == 404 {
			return nil, nil
		}
		return nil, err
	}
	profile, err := domain.ReadProfile(row.Data)
	if err != nil {
		return nil, err
	}
	return &profile, nil
}

func (s *Store) MutateProfile(ctx context.Context, p *auth.Principal, key auth.ContentKey, change func(*domain.StoredProfile) error) (domain.StoredProfile, error) {
	var profile domain.StoredProfile
	err := s.CommitRow(ctx, p, key, "profile", "profile", true, func(row *domain.StoredRow, exists bool) error {
		profile = domain.StoredProfile{}
		if exists {
			var err error
			if profile, err = domain.ReadProfile(row.Data); err != nil {
				return err
			}
		}
		before := api.Raw(profile)
		if err := change(&profile); err != nil {
			return err
		}
		if bytes.Equal(before, api.Raw(profile)) {
			return errProfileUnchanged
		}
		profile.PrepareWrite(row.Data, nextRevision(row, exists), api.Now())
		row.Data = api.Raw(profile)
		return nil
	})
	if errors.Is(err, errProfileUnchanged) {
		err = nil
	}
	return profile, err
}

var errProfileUnchanged = errors.New("profile unchanged")

// nextRevision is the revision a push of row creates, as the control plane
// counts them, or 0 when its revision is not a count. A row created where one
// was deleted continues the deleted row's count, which a load cannot see.
func nextRevision(row *domain.StoredRow, exists bool) int {
	if !exists {
		return 1
	}
	n, err := strconv.Atoi(row.ETag)
	if err != nil {
		return 0
	}
	return n + 1
}

// Projects

func (s *Store) LoadProject(ctx context.Context, p *auth.Principal, key auth.ContentKey, id string) (domain.Project, error) {
	row, err := s.Rows.Load(ctx, p, key, "project", id)
	if err != nil {
		return domain.Project{}, err
	}
	return domain.ReadProject(row)
}

// ProjectPage is one page of the projects, in the order the control plane
// lists them, each with when the control plane says it was last active.
func (s *Store) ProjectPage(ctx context.Context, p *auth.Principal, key auth.ContentKey, cursor string, limit int) ([]domain.ListedProject, string, error) {
	listed, next, err := s.Rows.Revisions(ctx, p, "project", cursor, "", controlplane.ListByActivity, limit)
	if err != nil {
		return nil, "", err
	}
	rows, _, err := s.Rows.Pull(ctx, p, key, "project", revisionIDs(listed))
	if err != nil {
		return nil, "", err
	}
	// A row fetched again comes after the others, so the rows are put back
	// in the order listed.
	opened := make(map[string]*domain.StoredRow, len(rows))
	for i := range rows {
		opened[rows[i].ID] = &rows[i]
	}
	projects := make([]domain.ListedProject, 0, len(rows))
	for _, revision := range listed {
		row, ok := opened[revision.ID]
		if !ok {
			continue
		}
		delete(opened, revision.ID)
		// A project this harness cannot read is left out, as one the key cannot
		// open is.
		if project, err := domain.ReadProject(row); err == nil {
			projects = append(projects, project.Listed(revision.ActivityAt))
		}
	}
	return projects, next, nil
}

// MutateProject applies change to a project, or with create to a new one.
func (s *Store) MutateProject(ctx context.Context, p *auth.Principal, key auth.ContentKey, id string, create bool, change func(*domain.Project)) (domain.Project, error) {
	var project domain.Project
	err := s.CommitRow(ctx, p, key, "project", id, create, func(row *domain.StoredRow, exists bool) error {
		project = domain.Project{ID: id, CreatedAt: api.Timestamp()}
		var origin *domain.ImportOrigin
		if exists {
			var err error
			if project, err = domain.ReadProject(row); err != nil {
				return err
			}
			origin = domain.ReadImportOrigin(row)
		}
		change(&project)
		project.UpdatedAt = api.Timestamp()
		row.Data = api.Raw(domain.StoredProject{Project: project, RecordVersion: domain.RecordVersion, ImportedFrom: origin})
		return nil
	})
	return project, err
}

// RemoveAllProjects deletes every project and project document in one
// step, and is how many projects went.
func (s *Store) RemoveAllProjects(ctx context.Context, p *auth.Principal, key auth.ContentKey) (int, error) {
	defer clear(key[:])
	if p.Grant != nil && !(*grantScope)(p.Grant).allows(opRemove) {
		return 0, errRunScope
	}
	kidHex, nonce := keyID(key), uuid.NewString()
	resp, err := s.Controlplane.DeleteAllProjects(ctx, controlplane.DeleteAllProjectsRequest{
		Caller:         CallerOf(p),
		KeyIDHex:       kidHex,
		IdempotencyKey: nonce,
		OperationHash:  operationHash(key, http.MethodDelete, controlplane.DeleteAllProjectsPath, kidHex, "", nonce, 0, nil, nil),
	})
	if err != nil {
		return 0, FromControlplane(err)
	}
	if !resp.OK {
		return 0, api.Err(502, "UPSTREAM_REFUSED", "The projects were not deleted")
	}
	return resp.Deleted, nil
}

// ProjectDocuments are every document of a project. A document the key cannot
// open, or this harness cannot read, is passed to unreadable with why, which
// fails the read by returning an error or leaves the document out by
// returning nil.
func (s *Store) ProjectDocuments(ctx context.Context, p *auth.Principal, key auth.ContentKey, id string, unreadable func(row string, err error) error) ([]domain.ProjectDocument, error) {
	// Unfiltered pages can repeat a row that changed while listing; the
	// later copy is the newer one.
	var order []string
	latest := map[string]documentCopy{}
	keep := func(rowID string, listed documentCopy) {
		if _, ok := latest[rowID]; !ok {
			order = append(order, rowID)
		}
		latest[rowID] = listed
	}
	for cursor := ""; ; {
		page, err := s.Rows.List(ctx, p, key, "project_document", cursor, id, 100)
		if err != nil {
			return nil, err
		}
		for i := range page.Rows {
			keep(page.Rows[i].ID, documentCopy{row: &page.Rows[i]})
		}
		for _, rowID := range slices.Sorted(maps.Keys(page.Unreadable)) {
			keep(rowID, documentCopy{err: page.Unreadable[rowID]})
		}
		if page.Next == "" {
			break
		}
		if page.Next == cursor {
			return nil, api.Err(502, "UPSTREAM_REFUSED", "The document cursor did not advance")
		}
		cursor = page.Next
	}
	list := []domain.ProjectDocument{}
	kid := keyID(key)
	for _, rowID := range order {
		listed := latest[rowID]
		doc, err := domain.ProjectDocument{}, listed.err
		if err == nil {
			doc, err = domain.ReadProjectDocument(listed.row, id)
		}
		if err != nil {
			if err := unreadable(rowID, err); err != nil {
				return nil, err
			}
			continue
		}
		s.keepDocumentSummary(p, kid, listed.row, doc)
		list = append(list, doc)
	}
	return list, nil
}

// documentCopy is a document row as a page listed it, or why it could not
// be opened.
type documentCopy struct {
	row *domain.StoredRow
	err error
}

// ProjectDocument is one document of a project.
func (s *Store) ProjectDocument(ctx context.Context, p *auth.Principal, key auth.ContentKey, projectID, documentID string) (domain.ProjectDocument, error) {
	row, err := s.Rows.Load(ctx, p, key, "project_document", projectID+"/"+documentID)
	if err != nil {
		return domain.ProjectDocument{}, err
	}
	return domain.ReadProjectDocument(row, projectID)
}

var errAlreadyPromoted = errors.New("project already contains this source")

// SaveProjectDocument stores a document under its project: a new one, or
// with replace, a new version of one stored, which keeps its id and when it
// was added.
func (s *Store) SaveProjectDocument(ctx context.Context, p *auth.Principal, key auth.ContentKey, doc domain.ProjectDocument, replace bool) (domain.ProjectDocument, error) {
	id := doc.ProjectID + "/" + doc.ID
	var written *domain.StoredRow
	err := s.CommitRow(ctx, p, key, "project_document", id, !replace, func(row *domain.StoredRow, exists bool) error {
		written = row
		row.Project, row.ProjectSet = &doc.ProjectID, true
		doc.CreatedAt = api.Timestamp()
		var origin *domain.ImportOrigin
		if exists {
			stored, err := domain.ReadProjectDocument(row, doc.ProjectID)
			if err != nil {
				return err
			}
			if !replace {
				if doc.PromotedFrom == nil || stored.PromotedFrom == nil || *doc.PromotedFrom != *stored.PromotedFrom {
					return ErrDocumentChanged
				}
				doc = stored
				return errAlreadyPromoted
			}
			doc.CreatedAt = stored.CreatedAt
			origin = domain.ReadImportOrigin(row)
		}
		doc.UpdatedAt = api.Timestamp()
		row.Data, row.Project, row.ProjectSet = api.Raw(domain.StoredDocument{ProjectDocument: doc, File: doc.File, RecordVersion: domain.RecordVersion, ImportedFrom: origin}), &doc.ProjectID, true
		return nil
	})
	if errors.Is(err, errAlreadyPromoted) {
		return doc, nil
	}
	if err == nil {
		s.keepDocumentSummary(p, keyID(key), written, doc)
	}
	return doc, err
}

// Archives

func (s *Store) AuthorizeArchive(ctx context.Context, p *auth.Principal, keyBytes []byte, operation string) error {
	if len(keyBytes) == 0 {
		return nil
	}
	key, err := auth.DecodeContentKey(keyBytes)
	if err != nil {
		return err
	}
	defer clear(key[:])
	grant, err := s.Rows.AuthorizeStorage(ctx, p, key, operation, "", "")
	if err != nil {
		return err
	}
	p.Grant = grant
	return nil
}
