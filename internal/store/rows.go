package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
	"golang.org/x/sync/errgroup"
)

// Rows is what the control plane stores for a caller, sealed under the
// caller's content key: read, written and deleted here, in the enclave,
// with the key the request carried.
type Rows struct {
	Controlplane    *controlplane.Client
	DocumentMetrics *observability.Metrics
	// Buckets holds attachments; a legacy row's attachments move into it
	// as the row is resealed, and a deleted chat's leave it.
	Buckets *buckets.Client
	// Index keeps the search index in step with chats, when search is on.
	Index ChatIndexer // nil until search moves in
}

// ChatIndexer keeps a caller's search index in step with the chats stored:
// each chat as it is stored, and each as it is removed, after the write
// returns.
type ChatIndexer interface {
	ChatStored(p *auth.Principal, key auth.ContentKey, id string, plaintext []byte, etag string, at time.Time, revision int64)
	ChatRemoved(p *auth.Principal, key auth.ContentKey, id string, revision int64)
}

// RowStore is what the store reads and writes rows through: Rows, or a
// test's stand-in for it.
type RowStore interface {
	AuthorizeRun(context.Context, *auth.Principal, auth.ContentKey, string, *string, time.Duration) (*auth.StorageGrant, error)
	AuthorizeStorage(context.Context, *auth.Principal, auth.ContentKey, string, string, string) (*auth.StorageGrant, error)
	Load(context.Context, *auth.Principal, auth.ContentKey, string, string) (*domain.StoredRow, error)
	Pull(context.Context, *auth.Principal, auth.ContentKey, string, []string) ([]domain.StoredRow, map[string]error, error)
	List(context.Context, *auth.Principal, auth.ContentKey, string, string, string, int) (Page, error)
	// Revisions is one page of the rows List would open, unopened.
	Revisions(context.Context, *auth.Principal, string, string, string, controlplane.ListSort, int) ([]Revision, string, error)
	Push(context.Context, *auth.Principal, auth.ContentKey, string, *domain.StoredRow, string) (string, error)
	// Remove deletes a row whatever its revision; a missing row is gone.
	Remove(context.Context, *auth.Principal, auth.ContentKey, string, string) error
	ReserveTransfer(context.Context, *auth.Principal, string, string) error
	RemoveRevision(context.Context, *auth.Principal, auth.ContentKey, string, string) error
	// IDs lists every row of a scope, or a project's chats, unopened.
	IDs(context.Context, *auth.Principal, string, string) ([]string, error)
}

// Page is one page of rows, and the cursor of the next.
type Page struct {
	Rows []domain.StoredRow
	Next string
	// Rows the control plane holds but this harness cannot open, such as
	// one sealed to a retired key, and why. A page lists them rather than
	// failing, so one row cannot hide the rest.
	Unreadable map[string]error
}

// Revision is a row as a listing names it, unopened: its id and revision,
// and for a chat the project the control plane files it under.
type Revision struct {
	ID, ETag     string
	DocumentCard []byte
	Project      *string
	// ActivityAt is when the control plane says the row was last active,
	// a project's counting its chats; nil when it does not say.
	ActivityAt *time.Time
}

const (
	// PullBatch is the most rows one fetch from the control plane opens.
	PullBatch = 100
	// ListStatusPage is the largest page of row ids the control plane
	// lists.
	ListStatusPage = 500
	// MaxCommitAttempts bounds the pushes of one change to a row.
	MaxCommitAttempts = 3
	// grantLifetime is how long an operation may use the rows. A run's
	// grant lasts as long as the engine gives the run.
	grantLifetime = time.Hour
	// pullConcurrency bounds the rows fetched from the control plane at
	// once, so a full batch finishes well within a request without
	// saturating the connection pool.
	pullConcurrency = 8
	// removeAttempts bounds the deletes of a row another writer keeps
	// changing under them.
	removeAttempts = 3
	// profileSyncProtocol is the profile merge protocol this harness
	// writes, which the control plane refuses older writers for.
	profileSyncProtocol = controlplane.ProfileSyncProtocolV2
	// A page of rows is at most maxListPage; a page size outside that is
	// defaultListPage.
	maxListPage     = 100
	defaultListPage = 50
)

// AuthorizeRun grants a run the chat it is for and the project its context
// reads, for lifetime: an existing chat's own project, including one a move
// changed only in storage metadata, or the project a new chat names.
func (r *Rows) AuthorizeRun(ctx context.Context, p *auth.Principal, key auth.ContentKey, threadID string, projectID *string, lifetime time.Duration) (*auth.StorageGrant, error) {
	defer clear(key[:])
	project := domain.ValueOr(projectID, "")
	if !runIDValid(threadID) || project != "" && !runIDValid(project) {
		return nil, api.Err(400, "BAD_REQUEST", "invalid chat or project id")
	}
	rows, failed, err := r.Pull(ctx, p, key, "chat", []string{threadID})
	if err != nil {
		return nil, err
	}
	if err := failed[threadID]; err != nil {
		return nil, err
	}
	for i := range rows {
		row := &rows[i]
		var chat struct {
			ProjectID string `json:"projectId"`
		}
		err := json.Unmarshal(row.Data, &chat)
		seal.Zero(row.Data)
		switch {
		case row.ProjectSet:
			project = domain.ValueOr(row.Project, "")
		case err != nil:
			return nil, api.Err(400, "BAD_REQUEST", "invalid chat")
		default:
			project = chat.ProjectID
		}
	}
	if project != "" && !runIDValid(project) {
		return nil, api.Err(400, "BAD_REQUEST", "invalid project id")
	}
	return &auth.StorageGrant{ChatID: threadID, ProjectID: project, KeyID: keyID(key), ExpiresAt: api.Now().Add(lifetime)}, nil
}

// AuthorizeStorage grants an operation its rows: an import's writes, an
// export's reads, or a project upload's documents, which may replace the
// one document it names.
func (r *Rows) AuthorizeStorage(ctx context.Context, p *auth.Principal, key auth.ContentKey, operation, projectID, documentID string) (*auth.StorageGrant, error) {
	defer clear(key[:])
	switch operation {
	case "import", "export":
	case "project-upload":
		if !runIDValid(projectID) || documentID != "" && !runIDValid(documentID) {
			return nil, api.Err(400, "BAD_REQUEST", "invalid project or document id")
		}
	default:
		return nil, api.Err(400, "BAD_REQUEST", "invalid storage operation")
	}
	return &auth.StorageGrant{Operation: operation, ProjectID: projectID, DocumentID: documentID, KeyID: keyID(key), ExpiresAt: api.Now().Add(grantLifetime)}, nil
}

// Push seals a row under key and writes it at the revision it was read at,
// or creates it when it has none. The proof of possession the control
// plane checks covers the plaintext, not the sealed bytes, so a retry
// under the same nonce after a lost answer replays the first write.
func (r *Rows) Push(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope string, row *domain.StoredRow, nonce string) (string, error) {
	defer clear(key[:])
	if !seal.Scope(scope).Valid() {
		return "", api.Err(400, "BAD_REQUEST", "invalid scope")
	}
	if row.ID == "" || nonce == "" {
		return "", api.Err(400, "BAD_REQUEST", "a row id and an idempotency key are required")
	}
	if p.Grant != nil && !(*grantScope)(p.Grant).permitsPush(key, scope, row) {
		return "", errRunScope
	}
	// A row holding more values than a record is read with could not be
	// read back, so it is not stored in place of one that can.
	if api.Values(row.Data) > domain.MaxRecordValues {
		return "", rowTooLarge()
	}
	path, err := controlplane.PathFor(scope, row.ID)
	if err != nil {
		return "", api.Err(400, "BAD_REQUEST", "invalid row id")
	}
	kidHex := keyID(key)
	aad := seal.AAD{KeyIDHex: kidHex, Scope: seal.Scope(scope), ID: row.ID, ClerkUserID: p.Account()}
	payloadAAD, err := seal.CanonicalPayloadAAD(aad)
	if err != nil {
		return "", api.Err(400, "BAD_REQUEST", "invalid envelope inputs")
	}
	envelope, err := seal.Encrypt(key[:], row.Data, aad)
	if err != nil {
		return "", FromControlplane(err)
	}
	ifMatch := controlplane.IfMatchCreateOnly
	if row.ETag != "" {
		ifMatch = row.ETag
	}
	var artifacts *chatArtifacts
	protocol := 0
	if scope == "profile" {
		protocol = profileSyncProtocol
	}
	req := controlplane.PutBlobRequest{
		Scope:               scope,
		ID:                  row.ID,
		Caller:              CallerOf(p),
		KeyIDHex:            kidHex,
		IfMatch:             ifMatch,
		IdempotencyKey:      nonce,
		OperationHash:       operationHash(key, http.MethodPut, path, kidHex, ifMatch, nonce, protocol, payloadAAD, row.Data),
		ProfileSyncProtocol: protocol,
		Ciphertext:          envelope,
	}
	if scope == "chat" {
		// The project is metadata beside the sealed row, so a move shows
		// in a listing without opening it; an empty one clears it. Which
		// attachments the chat still names tells the control plane what
		// to keep under it, and the activity time orders the chat list.
		// Both come from the plaintext the proof of possession covers.
		req.ProjectIDSet = true
		if row.Project != nil && *row.Project != "" {
			project := *row.Project
			req.ProjectID = &project
		}
		req.AttachmentRefs = chatAttachmentRefs(row.Data)
		if len(req.AttachmentRefs) > maxAttachmentRefsPerChat {
			return "", api.Err(400, "BAD_REQUEST", fmt.Sprintf("The chat references more than %d attachments", maxAttachmentRefsPerChat))
		}
		createdAt, activityAt := chatTimes(row.Data)
		if !activityAt.IsZero() {
			req.ActivityAt = &activityAt
		}
		// The creation time orders the list by the date chats were created.
		if !createdAt.IsZero() {
			req.ChatCreatedAt = &createdAt
		}
		// The artifacts the chat shows go with it, so a listing need not
		// open it. Without them the chat is indexed when a listing finds
		// it.
		if indexed, err := artifactsOf(key, p.Account(), row); err == nil {
			artifacts, req.ArtifactRefs, req.ChatCard = indexed, indexed.refs, indexed.card
		}
	}
	if scope == "project_document" {
		// The file the document keeps tells the control plane which of
		// those registered under it to keep.
		file := documentFileRef(row.Data)
		req.DocumentFile = &file
	}
	resp, err := r.Controlplane.PutBlob(ctx, req)
	if err != nil {
		return "", FromControlplane(err)
	}
	if scope == "project_document" {
		project, _, ok := strings.Cut(row.ID, "/")
		if ok {
			if doc, err := domain.ReadProjectDocument(row, project); err == nil {
				outcome := indexDocumentCards(ctx, r.Controlplane, p, key, project, []documentCard{cardFor(doc, resp.ETag)})
				r.DocumentMetrics.ObserveDocumentWrite(observability.DocumentSave, outcome)
			}
		}
	}
	if artifacts != nil && len(resp.PendingArtifacts) > 0 {
		// A failure leaves the chat to be indexed when a listing finds it,
		// rather than failing a stored write.
		_ = writeArtifacts(ctx, r.Controlplane, p, key, row.ID, artifacts, resp.PendingArtifacts)
	}
	if scope == "chat" && r.Index != nil {
		// The plaintext and key exist only for this request, so the index
		// reads the chat now, and takes it once the write has returned; a
		// failure degrades search, which a rebuild repairs, rather than
		// failing a stored write.
		r.Index.ChatStored(p, key, row.ID, row.Data, resp.ETag, api.Now(), resp.SourceRevision)
	}
	return resp.ETag, nil
}

// operationHash is the proof of possession a change to a row carries: a
// MAC under a key derived from the content key, over the request as the
// control plane sees it and the plaintext, so the control plane can match
// a retry without reading either.
func operationHash(key auth.ContentKey, method, path, kidHex, ifMatch, nonce string, protocol int, aad, plaintext []byte) string {
	opKey, _ := seal.DeriveOpHashKey(key[:])
	defer seal.Zero(opKey)
	protocolValue := ""
	if protocol > 0 {
		protocolValue = strconv.Itoa(protocol)
	}
	return seal.ComputeOperationHash(opKey, seal.CanonicalInput{
		Method:              method,
		Path:                path,
		KeyIDHex:            kidHex,
		IfMatch:             ifMatch,
		IdempotencyKey:      nonce,
		Body:                plaintext,
		AAD:                 aad,
		ProfileSyncProtocol: protocolValue,
	})
}

// Pull returns the rows it could open, one per distinct id in request
// order, and the error for each it could not. An absent id is neither.
func (r *Rows) Pull(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope string, ids []string) ([]domain.StoredRow, map[string]error, error) {
	defer clear(key[:])
	rows, failed := []domain.StoredRow{}, map[string]error{}
	if len(ids) == 0 {
		return rows, failed, nil
	}
	if !seal.Scope(scope).Valid() {
		return nil, nil, api.Err(400, "BAD_REQUEST", "invalid scope")
	}
	if p.Grant != nil && !(*grantScope)(p.Grant).permitsPull(key, scope, ids) {
		return nil, nil, errRunScope
	}
	target := seal.Key{Bytes: key[:], KeyIDHex: keyID(key)}
	// A legacy row is resealed under the key as it is read, but the control
	// plane accepts that only under the registered current key. One probe
	// per pull, made only once a legacy row is read, spares every row a
	// refused reseal when the key is another.
	canRewrap := sync.OnceValue(func() bool { return r.currentPrimaryKeyIs(ctx, p, target.KeyIDHex) })
	for start := 0; start < len(ids); start += PullBatch {
		r.pullBatch(ctx, p, target, scope, ids[start:min(len(ids), start+PullBatch)], canRewrap, true, &rows, failed)
	}
	return rows, failed, nil
}

// pulled is one row as a fetch found it: opened, absent (neither row nor
// error), or failed; transient marks a failure a second fetch may not meet.
type pulled struct {
	row       *domain.StoredRow
	err       error
	transient bool
}

// pullBatch fetches each distinct id once, concurrently, and appends the
// rows opened in request order. Ids the control plane could not serve are
// fetched once more together; those it still cannot are reported as such.
func (r *Rows) pullBatch(ctx context.Context, p *auth.Principal, target seal.Key, scope string, ids []string, canRewrap func() bool, retry bool, rows *[]domain.StoredRow, failed map[string]error) {
	// Concurrent reads of one legacy id would race their reseal, leaving
	// one copy at a stale revision.
	results := make(map[string]*pulled, len(ids))
	var group errgroup.Group
	group.SetLimit(pullConcurrency)
	for _, id := range ids {
		if _, seen := results[id]; seen {
			continue
		}
		item := &pulled{}
		results[id] = item
		group.Go(func() error {
			*item = r.pullOne(ctx, p, target, scope, id, canRewrap)
			return nil
		})
	}
	_ = group.Wait()
	again, seen := []string{}, map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		item := results[id]
		switch {
		case item.transient && retry:
			again = append(again, id)
		case item.transient:
			failed[id] = ErrRowNotFetched
		case item.err != nil:
			failed[id] = item.err
		case item.row != nil:
			*rows = append(*rows, *item.row)
		}
	}
	if len(again) > 0 {
		r.pullBatch(ctx, p, target, scope, again, canRewrap, false, rows, failed)
	}
}

func (r *Rows) pullOne(ctx context.Context, p *auth.Principal, target seal.Key, scope, id string, canRewrap func() bool) pulled {
	blob, err := r.Controlplane.GetBlob(ctx, scope, id, CallerOf(p))
	if err != nil {
		var cpe *controlplane.Error
		switch {
		case errors.As(err, &cpe) && cpe.StatusCode == http.StatusNotFound:
			return pulled{}
		case errors.As(err, &cpe) && cpe.StatusCode/100 == 4:
			return pulled{err: FromControlplane(err)}
		}
		return pulled{err: FromControlplane(err), transient: true}
	}
	keys := []seal.Key{target}
	row := &domain.StoredRow{ID: id, ETag: blob.ETag, Project: blob.ProjectID, ProjectSet: blob.ProjectIDSet, UpdatedAt: blob.UpdatedAt}
	legacy := false
	switch seal.Detect(blob.Ciphertext) {
	case seal.VersionV2:
		dec, err := seal.DecryptV2(blob.Ciphertext, keys, seal.AAD{Scope: seal.Scope(scope), ID: aadID(scope, id), ClerkUserID: p.Account()})
		if errors.Is(err, seal.ErrNoMatchingKey) {
			e := api.Err(409, "KEY_MISMATCH", "The stored data uses another content key")
			e.KeyID = dec.KeyIDHex
			return pulled{err: e}
		}
		if err != nil {
			return pulled{err: errRowUnreadable}
		}
		row.Data = dec.Plaintext
	case seal.VersionV0, seal.VersionV1:
		dec, err := seal.DecryptLegacy(blob.Ciphertext, keys)
		if err != nil {
			return pulled{err: api.Err(409, "KEY_MISMATCH", "The stored data uses another content key")}
		}
		row.Data, legacy = dec.Plaintext, true
	default:
		return pulled{err: errRowUnreadable}
	}
	if trimmed := bytes.TrimSpace(row.Data); len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		seal.Zero(row.Data)
		return pulled{err: errRowUnreadable}
	}
	if legacy && canRewrap() {
		// Best effort: a row that stays legacy is still read, and the
		// next read reseals it.
		if etag, err := r.rewrapRow(ctx, p, scope, id, row.Data, blob.ETag, target); err == nil {
			row.RewrappedFrom, row.ETag = blob.ETag, etag
		}
	}
	r.backfillChatTimes(ctx, p, scope, id, blob, row.ETag, row.Data)
	return pulled{row: row}
}

// aadID is the id a row is sealed under. The control plane files a user's
// profile under the user id, and lists it so, while its envelope names the
// profile singleton.
func aadID(scope, id string) string {
	if scope == "profile" {
		return seal.ProfileSingletonID
	}
	return id
}

// currentPrimaryKeyIs is whether the caller's registered current key is
// kidHex. A probe that fails answers no, which leaves rows as they are.
func (r *Rows) currentPrimaryKeyIs(ctx context.Context, p *auth.Principal, kidHex string) bool {
	current, err := r.Controlplane.GetCurrentKey(ctx, CallerOf(p))
	return err == nil && current != nil && current.KeyID == kidHex
}

func (r *Rows) Load(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, id string) (*domain.StoredRow, error) {
	rows, failed, err := r.Pull(ctx, p, key, scope, []string{id})
	if err != nil {
		return nil, err
	}
	if err := failed[id]; err != nil {
		return nil, err
	}
	for i := range rows {
		if rows[i].ID == id {
			return &rows[i], nil
		}
	}
	return nil, api.Err(404, "THREAD_NOT_FOUND", "The requested data was not found")
}

// listStatus is one page of rows, newest first: a project's chats, or a
// project's documents, or every row of a scope. It leaves deletes out,
// which would otherwise page it and serve the same rows again.
func (r *Rows) listStatus(ctx context.Context, p *auth.Principal, scope, cursor, project string, sort controlplane.ListSort, limit int) ([]Revision, string, error) {
	if !seal.Scope(scope).Valid() {
		return nil, "", api.Err(400, "BAD_REQUEST", "invalid scope")
	}
	if p.Grant != nil && !(*grantScope)(p.Grant).permitsList(scope, project) {
		return nil, "", errRunScope
	}
	filter := ""
	if scope == "chat" || scope == "project_document" {
		filter = project
	}
	list, err := r.Controlplane.ListStatus(ctx, scope, cursor, limit, CallerOf(p), filter, "desc", sort, true)
	if err != nil {
		return nil, "", FromControlplane(err)
	}
	listed := []Revision{}
	for _, item := range list.Updates {
		// The control plane files only chats by project. Document ids name
		// their project, so select them before any document is opened.
		if scope == "project_document" && project != "" && !strings.HasPrefix(item.ID, project+"/") {
			continue
		}
		listed = append(listed, Revision{ID: item.ID, ETag: item.ETag, Project: item.ProjectID, ActivityAt: item.ActivityAt, DocumentCard: item.DocumentCard})
	}
	return listed, list.NextCursor, nil
}

// revisionIDs are the ids of listed rows, in order.
func revisionIDs(listed []Revision) []string {
	ids := make([]string, len(listed))
	for i, row := range listed {
		ids[i] = row.ID
	}
	return ids
}

func (r *Rows) IDs(ctx context.Context, p *auth.Principal, scope, project string) ([]string, error) {
	all, cursor := []string{}, ""
	for {
		listed, next, err := r.listStatus(ctx, p, scope, cursor, project, controlplane.ListByActivity, ListStatusPage)
		if err != nil {
			return nil, err
		}
		all = append(all, revisionIDs(listed)...)
		if next == "" {
			return all, nil
		}
		if next == cursor {
			return nil, api.Err(502, "UPSTREAM_REFUSED", "The storage cursor did not advance")
		}
		cursor = next
	}
}

func (r *Rows) Revisions(ctx context.Context, p *auth.Principal, scope, cursor, project string, sort controlplane.ListSort, limit int) ([]Revision, string, error) {
	if limit <= 0 || limit > maxListPage {
		limit = defaultListPage
	}
	return r.listStatus(ctx, p, scope, cursor, project, sort, limit)
}

func (r *Rows) List(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, cursor, project string, limit int) (Page, error) {
	defer clear(key[:])
	listed, next, err := r.Revisions(ctx, p, scope, cursor, project, controlplane.ListByActivity, limit)
	if err != nil {
		return Page{}, err
	}
	page := Page{Rows: []domain.StoredRow{}, Next: next}
	if len(listed) != 0 {
		page.Rows, page.Unreadable, err = r.Pull(ctx, p, key, scope, revisionIDs(listed))
	}
	return page, err
}

// Remove deletes a row whatever its revision: it reads the revision,
// deletes at it, and tries again when another writer got in between. A
// missing row is gone. A chat's attachments go with it.
func (r *Rows) Remove(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, id string) error {
	defer clear(key[:])
	if !seal.Scope(scope).Valid() {
		return api.Err(400, "BAD_REQUEST", "invalid scope")
	}
	if id == "" {
		return api.Err(400, "BAD_REQUEST", "a row id is required")
	}
	if p.Grant != nil && !(*grantScope)(p.Grant).allows(opRemove) {
		return errRunScope
	}
	path, err := controlplane.PathFor(scope, id)
	if err != nil {
		return api.Err(400, "BAD_REQUEST", "invalid row id")
	}
	// Each attempt is its own operation to the control plane: a replay of
	// the first could otherwise answer for a later one that deleted a
	// newer revision.
	nonce := uuid.NewString()
	for attempt := 0; attempt < removeAttempts; attempt++ {
		blob, err := r.Controlplane.GetBlob(ctx, scope, id, CallerOf(p))
		if err != nil {
			var cpe *controlplane.Error
			if errors.As(err, &cpe) && cpe.StatusCode == http.StatusNotFound {
				// The row may be gone while the search index still names
				// it, after an earlier delete that got no further.
				if scope == "chat" && r.Index != nil {
					r.Index.ChatRemoved(p, key, id, 0)
				}
				return nil
			}
			return FromControlplane(err)
		}
		attemptNonce := nonce
		if attempt > 0 {
			attemptNonce = fmt.Sprintf("%s:retry:%d", nonce, attempt)
		}
		resp, err := r.removeAt(ctx, p, key, scope, path, id, blob.ETag, attemptNonce)
		if err == nil {
			r.finishRemove(ctx, p, key, scope, id, resp)
			return nil
		}
		if controlplane.IsCode(err, controlplane.StatusStaleBlob) {
			continue
		}
		return FromControlplane(err)
	}
	return api.Err(409, "REVISION_CONFLICT", "The row changed during every delete attempt")
}

func (r *Rows) ReserveTransfer(ctx context.Context, p *auth.Principal, id, revision string) error {
	if p.Grant != nil && !(*grantScope)(p.Grant).allows(opRemove) {
		return errRunScope
	}
	if err := r.Controlplane.ReserveChatTransfer(ctx, CallerOf(p), id, revision); err != nil {
		return FromControlplane(err)
	}
	return nil
}

// RemoveRevision deletes a chat at a revision; one that changed since is a
// conflict.
func (r *Rows) RemoveRevision(ctx context.Context, p *auth.Principal, key auth.ContentKey, id, revision string) error {
	defer clear(key[:])
	if id == "" || revision == "" {
		return api.Err(400, "BAD_REQUEST", "a row id and a revision are required")
	}
	if p.Grant != nil && !(*grantScope)(p.Grant).allows(opRemove) {
		return errRunScope
	}
	path, err := controlplane.PathFor("chat", id)
	if err != nil {
		return api.Err(400, "BAD_REQUEST", "invalid row id")
	}
	resp, err := r.removeAt(ctx, p, key, "chat", path, id, revision, uuid.NewString())
	if err != nil {
		return FromControlplane(err)
	}
	r.finishRemove(ctx, p, key, "chat", id, resp)
	return nil
}

type deferredCleanupKey struct{}

// Only a control plane that advertised transactional cleanup may handle
// a deletion for which the harness left the directory in place.
func WithDeferredBunkerCleanup(ctx context.Context) context.Context {
	return context.WithValue(ctx, deferredCleanupKey{}, true)
}

func (r *Rows) removeAt(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, path, id, revision, nonce string) (*controlplane.DeleteBlobResponse, error) {
	deferred := scope == "chat" && ctx.Value(deferredCleanupKey{}) == true && domain.RowIDPattern.MatchString(id)
	if deferred {
		path += controlplane.DeferredCleanupSuffix
	}
	return r.Controlplane.DeleteBlob(ctx, controlplane.DeleteBlobRequest{
		DeferredCleanup: deferred,
		Scope:           scope,
		ID:              id,
		Caller:          CallerOf(p),
		IfMatch:         revision,
		IdempotencyKey:  nonce,
		OperationHash:   operationHash(key, http.MethodDelete, path, keyID(key), revision, nonce, 0, nil, nil),
	})
}

// finishRemove sees a deleted chat out: its attachments, as the control
// plane names them, leave buckets, and the search index forgets it.
func (r *Rows) finishRemove(ctx context.Context, p *auth.Principal, key auth.ContentKey, scope, id string, resp *controlplane.DeleteBlobResponse) {
	if scope != "chat" {
		return
	}
	deleteBucketAttachments(ctx, r.Buckets, p.Account(), resp.WipedV2Attachments)
	if r.Index != nil {
		r.Index.ChatRemoved(p, key, id, resp.SourceRevision)
	}
}
