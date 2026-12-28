// Package cpstub is an in-memory stand-in for the control plane's storage
// API as the harness uses it: sealed blobs with their revisions and
// metadata, the key registry with its passkey bundles, the legacy
// attachments and the attachment index with the purges, pending writes
// and orphans its maintenance reclaims, project documents' files, the
// versions of artifacts each chat names with their cards, chat activity and
// creation times, the rows left to
// reseal with their cooldowns, the search index's publication with the
// objects retired from it, the imports and the replies reported ended, and
// the answers to changes made under an idempotency key, which a retry gets
// again.
// Each organization workspace a user holds a seat in is a store of its
// own. Tests seed its state, read it back after a call, and inject the
// failures the control plane can answer with.
package cpstub

import (
	"cmp"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// Blob is one stored row: its revision, the key id it was sealed under,
// the sealed bytes, and the metadata the control plane keeps beside it.
type Blob struct {
	TransferReserved bool
	ETag             int64
	KeyID            string
	Body             []byte
	ProjectIDSet     bool
	ProjectID        *string
	UpdatedAt        time.Time
	// ActivityAt is when a chat's writes said it was last active, or, as
	// a test seeds it, when a project or one of its chats was; nil when
	// none was recorded, as for a project from an older control plane.
	ActivityAt *time.Time
	// ChatCreatedAt is when a chat's writes said it was created; nil when
	// none did.
	ChatCreatedAt *time.Time
	// CreatedAt is when the row was first written, which is when a chat
	// with no ChatCreatedAt lists as created.
	CreatedAt time.Time
	// AttachmentRefs is the attachments a chat's last write said it
	// still names; nil when the write did not say.
	AttachmentRefs []string
	// DocumentFile is the file a project document's writes last named;
	// empty when none did.
	DocumentFile string
	DocumentCard []byte
	// Card is a chat's sealed card, and ArtifactRefsETag the revision its
	// artifacts were last named at; 0 when they never were.
	Card             []byte
	ArtifactRefsETag int64
}

// DocumentFile is a project document's file the control plane knows of:
// whose it is, and the document it was registered for.
type DocumentFile struct {
	Owner, ProjectID, DocumentID string
}

// ActivityBackfill is one request to record a chat's activity time.
type ActivityBackfill struct {
	ID         string `json:"id"`
	ETag       string `json:"etag"`
	ActivityAt string `json:"activity_at"`
}

// CreatedAtBackfill is one request to record when a chat was created.
type CreatedAtBackfill struct {
	ID            string `json:"id"`
	ETag          string `json:"etag"`
	ChatCreatedAt string `json:"chat_created_at"`
}

// Store is the stub's state. Handlers run under Mu, and a test holds it
// while reading or changing the state once the server is up.
type Store struct {
	Mu sync.Mutex
	// Blobs by "scope/id"; a profile's id is "profile".
	Blobs map[string]*Blob
	// The registered current key: its id, the revision a register names
	// to replace it, how and when it was made, and the passkey bundles by
	// key id and credential id.
	CurrentKeyID    string
	KeyETag         int64
	KeyCreatedVia   string
	KeyRegisteredAt time.Time
	Bundles         map[string]map[string]controlplane.CurrentKeyBundle
	// RemovalVerifiers are the bundles' removal verifiers, by "kid/cid",
	// which the registry checks a removal against and never returns.
	RemovalVerifiers  map[string]string
	LegacyAttachments map[string][]byte // attachment id to ciphertext
	GoneAttachments   map[string]bool   // attachment ids already moved to buckets
	AttachmentIndex   map[string]string // attachment id to chat id
	AttachmentOwners  map[string]string // attachment id to the user it was registered for
	// DocumentFiles are the project documents' files registered, by id. A
	// purge reclaims each its document does not name, at once: the stub
	// keeps no grace for a registration whose document is still to be
	// written.
	DocumentFiles map[string]DocumentFile
	// AttachmentPurges are the attachments dropped from the index whose
	// bytes are still to be deleted, in order; a claim leases a batch of
	// them under a token, and an ack under that token drops them.
	AttachmentPurges []controlplane.AttachmentPurge
	purgeClaims      map[string]string // attachment id to the token that claimed it
	// PendingAttachmentWrites are the writes the control plane releases to
	// the next sweep, and OrphanAttachments the index entries without an
	// owner it drops for the next, each handed over once.
	PendingAttachmentWrites []controlplane.PendingAttachmentRow
	OrphanAttachments       []controlplane.OrphanAttachmentRow
	// Versions are the versions of artifacts each chat's writes named, by
	// chat id and version id.
	Versions map[string]map[string]*Version
	// MigrationFailures counts the recorded reseal failures by "scope/id",
	// the id as the needs-migration list names it; a row with one is in
	// its cooldown and is not listed.
	MigrationFailures map[string]int
	// SourceRevision counts the chat writes and deletes, which the search
	// index's publication is measured against.
	SourceRevision int64
	// SearchState is the search index's publication: the object that
	// holds it, under which key and model, at which generation and fence,
	// and through which source revision it covers. SourceRevision and the
	// derived Incomplete are filled in as it is served.
	SearchState controlplane.SearchIndexState
	// SearchIndexDeletions are the index objects retired from publication
	// and not yet acknowledged as deleted, by id; a claim leases a batch
	// of them under a token, and an ack under that token drops them.
	SearchIndexDeletions []controlplane.SearchIndexDeletion
	searchClaims         map[string]string // deletion id to the token that claimed it
	// ImportOutcomes are the imports the enclave reported ended, in order.
	ImportOutcomes []controlplane.ImportOutcome
	// ReplyOutcomes are the replies the enclave reported ended, in order,
	// whatever the stub answered each report with.
	ReplyOutcomes []controlplane.ReplyOutcome
	// ResearchStarts are when each user last started a deep research, by
	// user id, or by chat account in a workspace's store; the stub allows one
	// a researchWindow, as the control plane does.
	ResearchStarts          map[string][]time.Time
	ResearchStartsPerHour   int
	ResearchDurationSeconds int
	// RenewChatToken answers a renewal of the chat token a user's run holds
	// with the next token, or with the status and code the control plane
	// refuses it by. Unset, every renewal is refused as not found.
	RenewChatToken func(user, held string) (token string, refused *controlplane.Error)
	ChatReply      func(user, id, action string) *controlplane.Error
	// TradeFreeKey answers the trade of the free key a chat app holds with
	// the key the enclaves accept in its place, or with the status and code
	// the control plane refuses it by. Unset, every free key is unknown.
	TradeFreeKey func(key string) (inner string, refused *controlplane.Error)
	FreeChatTurn func(user, key, turn string, release bool) (remaining int, refused *controlplane.Error)
	// answered are the changes made under an idempotency key, by the
	// caller and the key. The control plane keeps them for a day, the
	// stub for its life.
	answered map[string]idempotentAnswer
	// MinimumProfileSyncProtocol refuses profile overwrites by older
	// writers when set.
	MinimumProfileSyncProtocol int
	ActivityBackfills          []ActivityBackfill
	CreatedAtBackfills         []CreatedAtBackfill
	// Secret signs the claim on a legacy attachment, as the control plane
	// does when it shares one with the enclave. Empty omits the claim.
	Secret string
	// seats are the organizations whose Tinfoil Chat seat each user holds,
	// by seatKey; workspaces are the stores of the workspaces' chat
	// accounts, by account id. A request naming a workspace is refused
	// without the seat, and otherwise served by the workspace's store.
	seats      map[string]bool
	workspaces map[string]*Store
	// account is the chat account a workspace's store keeps; empty for the
	// store of the users' personal workspaces.
	account string

	// Failure injection. A count is how many calls fail before the next
	// succeeds; a list of statuses is answered in turn. A reservation
	// purge refuses the reservation of an id while its earlier copy is
	// still being purged. A search conflict is another replica's
	// publication landing just before the next one, which is then
	// refused with the state that replica left.
	BeforePutBlob    func(scope, id string)
	BeforeDeleteBlob func(scope, id string)
	PutBlobFailures  map[string]int
	GetBlobFailures  map[string][]int
	// ListStatusFailures is how many listings of each scope are answered
	// with a server error before the stub lists the scope again.
	ListStatusFailures map[string]int
	// NeedsMigrationFailures is the status a listing of rows to reseal
	// answers with, by the listing's number since the stub was made.
	NeedsMigrationFailures          map[int]int
	needsMigrationListings          int
	DeleteAttachmentIndexFailures   map[string]int
	RegisterAttachmentIndexFailures map[string][]int
	AttachmentOwnerFailures         map[string][]int
	ReplyOutcomeFailures            []int
	ReserveAttachmentPurges         map[string]int
	SearchConflict                  func(controlplane.SearchIndexState) controlplane.SearchIndexState
	// PutArtifactFailures is how many artifact writes are answered with a
	// server error before the stub stores one again.
	PutArtifactFailures int
	// CaptureHeaders sees every request before it is served, outside Mu.
	CaptureHeaders func(r *http.Request)
	// ChatBunkers are the chat accounts' Bunkers, which the personal store
	// and every workspace's share, each keeping its own account's.
	ChatBunkers *ChatBunkers

	mux *http.ServeMux
}

func New() *Store {
	s := &Store{
		Blobs:                           map[string]*Blob{},
		Bundles:                         map[string]map[string]controlplane.CurrentKeyBundle{},
		RemovalVerifiers:                map[string]string{},
		AttachmentIndex:                 map[string]string{},
		AttachmentOwners:                map[string]string{},
		DocumentFiles:                   map[string]DocumentFile{},
		Versions:                        map[string]map[string]*Version{},
		MigrationFailures:               map[string]int{},
		PutBlobFailures:                 map[string]int{},
		ListStatusFailures:              map[string]int{},
		GetBlobFailures:                 map[string][]int{},
		NeedsMigrationFailures:          map[int]int{},
		DeleteAttachmentIndexFailures:   map[string]int{},
		RegisterAttachmentIndexFailures: map[string][]int{},
		AttachmentOwnerFailures:         map[string][]int{},
		ReserveAttachmentPurges:         map[string]int{},
		ResearchStarts:                  map[string][]time.Time{},
		purgeClaims:                     map[string]string{},
		searchClaims:                    map[string]string{},
		answered:                        map[string]idempotentAnswer{},
		seats:                           map[string]bool{},
		workspaces:                      map[string]*Store{},
		mux:                             http.NewServeMux(),
		ChatBunkers:                     &ChatBunkers{Bunkers: map[string]*ChatBunker{}},
	}
	s.registerChatBunkerRoutes()
	s.mux.HandleFunc("PUT /api/sync/blob/chat/{id}", s.idempotent(s.handlePutBlob("chat")))
	s.mux.HandleFunc("PUT /api/sync/blob/profile", s.idempotent(s.handlePutBlob("profile")))
	s.mux.HandleFunc("PUT /api/sync/blob/project/{id}", s.idempotent(s.handlePutBlob("project")))
	s.mux.HandleFunc("PUT /api/sync/blob/connector/{id}", s.idempotent(s.handlePutBlob("connector")))
	s.mux.HandleFunc("PUT /api/sync/blob/project_document/{pid}/{did}", s.idempotent(s.handlePutBlob("project_document")))
	s.mux.HandleFunc("GET /api/sync/blob/chat/{id}", s.handleGetBlob("chat"))
	s.mux.HandleFunc("GET /api/sync/blob/profile", s.handleGetBlob("profile"))
	s.mux.HandleFunc("GET /api/sync/blob/project/{id}", s.handleGetBlob("project"))
	s.mux.HandleFunc("GET /api/sync/blob/connector/{id}", s.handleGetBlob("connector"))
	s.mux.HandleFunc("GET /api/sync/blob/project_document/{pid}/{did}", s.handleGetBlob("project_document"))
	s.mux.HandleFunc("HEAD /api/sync/blob/chat/{id}", s.handleHeadBlob("chat"))
	s.mux.HandleFunc("POST /api/sync/blob/chat/{id}/reserve-transfer", s.reserveChatTransfer)
	s.mux.HandleFunc("HEAD /api/sync/blob/profile", s.handleHeadBlob("profile"))
	s.mux.HandleFunc("HEAD /api/sync/blob/project/{id}", s.handleHeadBlob("project"))
	s.mux.HandleFunc("HEAD /api/sync/blob/connector/{id}", s.handleHeadBlob("connector"))
	s.mux.HandleFunc("HEAD /api/sync/blob/project_document/{pid}/{did}", s.handleHeadBlob("project_document"))
	s.mux.HandleFunc("DELETE /api/sync/blob/chat/{id}", s.idempotent(s.handleDeleteBlob("chat")))
	s.mux.HandleFunc("DELETE /api/sync/blob/chat/{id}"+controlplane.DeferredCleanupSuffix, s.idempotent(s.handleDeleteBlob("chat")))
	s.mux.HandleFunc("DELETE /api/sync/blob/profile", s.idempotent(s.handleDeleteBlob("profile")))
	s.mux.HandleFunc("DELETE /api/sync/blob/project/{id}", s.idempotent(s.handleDeleteBlob("project")))
	s.mux.HandleFunc("DELETE /api/sync/blob/connector/{id}", s.idempotent(s.handleDeleteBlob("connector")))
	s.mux.HandleFunc("DELETE /api/sync/blob/project_document/{pid}/{did}", s.idempotent(s.handleDeleteBlob("project_document")))
	s.mux.HandleFunc("PUT /api/sync/blob/chat/{id}/artifacts", s.handleSetChatArtifacts)
	s.mux.HandleFunc("GET /api/sync/blob/chat/{id}/artifacts", s.handleChatArtifacts)
	s.mux.HandleFunc("PUT /api/sync/blob/chat/{id}/artifacts/{vid}", s.handlePutArtifact)
	s.mux.HandleFunc("GET "+controlplane.ArtifactsPath, s.handleListArtifacts)
	s.mux.HandleFunc("GET "+controlplane.ArtifactsPath+"/{aid}", s.handleGetArtifact)
	s.mux.HandleFunc("DELETE "+controlplane.DeleteAllProjectsPath, s.idempotent(s.handleDeleteAllProjects))
	s.mux.HandleFunc("POST "+controlplane.RewrapPath, s.idempotent(s.handleRewrap))
	s.mux.HandleFunc("POST "+controlplane.ChatActivityPath, s.handleBackfillChatActivity)
	s.mux.HandleFunc("POST "+controlplane.ChatCreatedAtPath, s.handleBackfillChatCreatedAt)
	s.mux.HandleFunc("GET /api/sync/list-status", s.handleListStatus)
	s.mux.HandleFunc("PUT "+controlplane.DocumentCardsPath, s.handleDocumentCards)
	s.mux.HandleFunc("GET "+controlplane.RevisionSummaryPath, s.handleRevisionSummary)
	s.mux.HandleFunc("GET /api/sync/needs-migration", s.handleNeedsMigration)
	s.mux.HandleFunc("POST /api/sync/migration-failure", s.handleMigrationFailure)
	s.mux.HandleFunc("GET "+controlplane.SearchIndexStatePath, s.handleGetSearchIndexState)
	s.mux.HandleFunc("PUT "+controlplane.SearchIndexStatePath, s.handlePublishSearchIndex)
	s.mux.HandleFunc("POST "+controlplane.ClaimSearchIndexDeletionsPath, s.handleClaimSearchIndexDeletions)
	s.mux.HandleFunc("POST "+controlplane.AckSearchIndexDeletionsPath, s.handleAckSearchIndexDeletions)
	s.mux.HandleFunc("GET /api/sync/keys/current", s.handleCurrentKey)
	s.mux.HandleFunc("POST "+controlplane.RegisterKeyPath, s.idempotent(s.handleRegisterKey))
	s.mux.HandleFunc("POST /api/sync/keys/{kid}/bundles", s.idempotent(s.handleAddBundle))
	s.mux.HandleFunc("DELETE /api/sync/keys/{kid}/bundles/{cid}", s.idempotent(s.handleRemoveBundle))
	s.mux.HandleFunc("GET /api/storage/attachment/{aid}", s.handleLegacyAttachment)
	s.mux.HandleFunc("POST /api/sync/attachment-index/{aid}", s.handleRegisterAttachmentIndex)
	s.mux.HandleFunc("DELETE /api/sync/attachment-index/{aid}", s.handleDeleteAttachmentIndex)
	s.mux.HandleFunc("GET /api/sync/attachment-owner/{aid}", s.handleAttachmentOwner)
	s.mux.HandleFunc("POST "+controlplane.DocumentFilesPath+"{fid}", s.handleRegisterDocumentFile)
	s.mux.HandleFunc("POST /api/sync/pending-attachments/{aid}", s.handleReservePendingAttachment)
	s.mux.HandleFunc("POST /api/sync/pending-attachments/sweep", s.handleSweepPendingAttachments)
	s.mux.HandleFunc("DELETE /api/sync/orphan-attachments", s.handleOrphanAttachments)
	s.mux.HandleFunc("POST /api/sync/attachment-purges/purge", s.handlePurgeAttachments)
	s.mux.HandleFunc("POST /api/sync/attachment-purges/claim", s.handleClaimAttachmentPurges)
	s.mux.HandleFunc("POST /api/sync/attachment-purges/ack", s.handleAckAttachmentPurges)
	s.mux.HandleFunc("POST "+controlplane.NotifyImportOutcomePath, s.handleNotifyImportOutcome)
	s.mux.HandleFunc("POST "+controlplane.NotifyReplyOutcomePath, s.handleNotifyReplyOutcome)
	s.mux.HandleFunc("GET "+controlplane.ResearchPath, s.handleResearchAllowance)
	s.mux.HandleFunc("POST "+controlplane.ResearchPath, s.handleStartResearch)
	s.mux.HandleFunc("POST "+controlplane.ChatTokenPath, s.handleRenewChatToken)
	s.mux.HandleFunc("POST "+controlplane.ChatReplyPath, s.handleChatReply)
	s.mux.HandleFunc("POST "+controlplane.FreeKeyPath, s.handleTradeFreeKey)
	s.mux.HandleFunc("POST "+controlplane.FreeChatTurnPath, s.handleFreeChatTurn)
	s.mux.HandleFunc("DELETE "+controlplane.FreeChatTurnPath, s.handleFreeChatTurn)
	return s
}

func (s *Store) handleFreeChatTurn(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Key    string `json:"key"`
		TurnID string `json:"turn_id"`
	}
	if json.NewDecoder(r.Body).Decode(&in) != nil || in.Key == "" || in.TurnID == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if s.FreeChatTurn == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	release := r.Method == http.MethodDelete
	left, refused := s.FreeChatTurn(r.Header.Get(controlplane.HeaderClerkUserID), in.Key, in.TurnID, release)
	if refused != nil {
		writeJSON(w, refused.StatusCode, map[string]string{"code": refused.Code})
		return
	}
	if release {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"remaining": left})
}

func (s *Store) handleTradeFreeKey(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Key string `json:"key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || s.TradeFreeKey == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	inner, refused := s.TradeFreeKey(in.Key)
	if refused != nil {
		writeJSON(w, refused.StatusCode, map[string]any{"error": map[string]string{"code": refused.Code, "message": refused.Message}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key": inner})
}

func (s *Store) handleChatReply(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ID     string `json:"reply_id"`
		Action string `json:"action"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ID == "" || r.Header.Get(controlplane.HeaderChatToken) == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if s.ChatReply != nil {
		if refused := s.ChatReply(r.Header.Get(controlplane.HeaderClerkUserID), in.ID, in.Action); refused != nil {
			writeJSON(w, refused.StatusCode, refused)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Store) handleRenewChatToken(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || s.RenewChatToken == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	token, refused := s.RenewChatToken(r.Header.Get(controlplane.HeaderClerkUserID), in.Token)
	if refused != nil {
		writeJSON(w, refused.StatusCode, map[string]string{"error": "refused", "code": refused.Code})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"key": token})
}

// researchWindow is how long after a user starts a deep research the
// control plane refuses them another.
const researchWindow = time.Hour
const defaultResearchStartsPerHour = 1
const defaultResearchDurationSeconds = 15 * 60

func (s *Store) researchDurationSeconds() int {
	if s.ResearchDurationSeconds > 0 {
		return s.ResearchDurationSeconds
	}
	return defaultResearchDurationSeconds
}

// researchLimit is when a user's last deep research stops refusing another,
// and whether it still does.
func (s *Store) researchLimit(user string) (time.Time, bool) {
	limit := max(s.ResearchStartsPerHour, defaultResearchStartsPerHour)
	starts := s.ResearchStarts[user]
	if len(starts) < limit {
		return time.Time{}, false
	}
	resets := starts[len(starts)-limit].Add(researchWindow)
	return resets, time.Now().Before(resets)
}

func (s *Store) handleResearchAllowance(w http.ResponseWriter, r *http.Request) {
	resets, limited := s.researchLimit(s.owner(r))
	duration := s.researchDurationSeconds()
	if !limited {
		writeJSON(w, http.StatusOK, controlplane.ResearchAllowance{Available: true, DurationSeconds: duration})
		return
	}
	writeJSON(w, http.StatusOK, controlplane.ResearchAllowance{DurationSeconds: duration, ResetsAt: resets.UTC().Format(time.RFC3339), RetryAfterSeconds: int64(time.Until(resets).Seconds()) + 1})
}

func (s *Store) handleStartResearch(w http.ResponseWriter, r *http.Request) {
	user := s.owner(r)
	if resets, limited := s.researchLimit(user); limited {
		writeJSON(w, http.StatusTooManyRequests, map[string]any{"code": controlplane.StatusDeepResearchLimitReached, "error": "deep research limit reached",
			"resets_at": resets.UTC().Format(time.RFC3339), "retry_after_seconds": int64(time.Until(resets).Seconds()) + 1})
		return
	}
	now := time.Now()
	s.ResearchStarts[user] = append(s.ResearchStarts[user], now)
	writeJSON(w, http.StatusOK, map[string]any{"started_at": now.UTC().Format(time.RFC3339), "duration_seconds": s.researchDurationSeconds()})
}

func (s *Store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.Mu.Lock()
	capture := s.CaptureHeaders
	s.Mu.Unlock()
	if capture != nil {
		capture(r)
	}
	if org := r.Header.Get(controlplane.HeaderClerkOrgID); org != "" && s.account == "" && gated(r.URL.Path) {
		user := r.Header.Get(controlplane.HeaderClerkUserID)
		s.Mu.Lock()
		seated := s.seats[seatKey(user, org)]
		s.Mu.Unlock()
		if !seated {
			writeJSON(w, http.StatusForbidden, map[string]string{"code": controlplane.StatusChatSeatRequired, "error": "an active chat seat is required"})
			return
		}
		s.Workspace(user, org).ServeHTTP(w, r)
		return
	}
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.mux.ServeHTTP(w, r)
}

// syncPrefix begins the routes the control plane puts behind its workspace
// gate, apart from beforeTheGate, which it registers ahead of the gate: the
// person's, which act for them in every workspace, and the service's own,
// which no user calls. It serves those whatever workspace a request names,
// as it does every route outside syncPrefix. A route ending in "/" stands for
// every path below it.
const syncPrefix = "/api/sync/"

var beforeTheGate = []string{
	controlplane.ChatTokenPath, controlplane.SafeguardFlagsPath, controlplane.NotifyImportOutcomePath, controlplane.NotifyReplyOutcomePath,
	"/api/sync/attachment-owner/", "/api/sync/orphan-attachments", "/api/sync/pending-attachments/sweep", "/api/sync/attachment-purges/",
	controlplane.ClaimSearchIndexDeletionsPath, controlplane.AckSearchIndexDeletionsPath, controlplane.FreeKeyPath,
	controlplane.FreeChatTurnPath, controlplane.ChatReplyPath,
}

// gated is whether the control plane serves path for the workspace a request
// names, once it has checked the seat.
func gated(path string) bool {
	return strings.HasPrefix(path, syncPrefix) && !slices.ContainsFunc(beforeTheGate, func(route string) bool {
		return path == route || strings.HasSuffix(route, "/") && strings.HasPrefix(path, route)
	})
}

func seatKey(user, org string) string { return user + "\x00" + org }

// Seat gives user an active Tinfoil Chat seat in org, or takes it away.
// The workspace's store keeps its data either way.
func (s *Store) Seat(user, org string, active bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.seats[seatKey(user, org)] = active
}

// Workspace is the store of user's workspace in org: its chat account's
// own rows, keys, attachments and search index, as the control plane
// keeps them apart from the user's.
func (s *Store) Workspace(user, org string) *Store {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	account := auth.ChatWorkspaceAccountID(user, org)
	workspace := s.workspaces[account]
	if workspace == nil {
		workspace = New()
		workspace.account, workspace.Secret, workspace.ChatBunkers = account, s.Secret, s.ChatBunkers
		s.workspaces[account] = workspace
	}
	return workspace
}

// owner is the chat account a request's data belongs to: the workspace's
// this store keeps, or the user a personal request names.
func (s *Store) owner(r *http.Request) string {
	if s.account != "" {
		return s.account
	}
	return r.Header.Get(controlplane.HeaderClerkUserID)
}

// Key is the Blobs key of a row.
func Key(scope, id string) string { return scope + "/" + id }

// SetBlob seeds a row as written now, under Mu.
func (s *Store) SetBlob(scope, id string, blob Blob) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if blob.UpdatedAt.IsZero() {
		blob.UpdatedAt = time.Now().UTC()
	}
	if blob.CreatedAt.IsZero() {
		blob.CreatedAt = blob.UpdatedAt
	}
	s.Blobs[Key(scope, id)] = &blob
}

// FormatETag is a revision as the control plane sends it.
func FormatETag(n int64) string { return strconv.FormatInt(n, 10) }

func extractID(scope string, r *http.Request) string {
	switch scope {
	case "profile":
		return "profile"
	case "project_document":
		return r.PathValue("pid") + "/" + r.PathValue("did")
	}
	return r.PathValue("id")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func staleBlob(w http.ResponseWriter, currentETag string) {
	writeJSON(w, http.StatusPreconditionFailed, map[string]string{"code": controlplane.StatusStaleBlob, "current_etag": currentETag})
}

// Every write and delete names the revision it expects, as the control
// plane requires.
func preconditionRequired(w http.ResponseWriter) {
	writeJSON(w, http.StatusPreconditionRequired, map[string]string{"code": controlplane.StatusPreconditionRequired, "message": "If-Match is required"})
}

// idempotentAnswer is a change made under an idempotency key: the request
// a retry must repeat, and what the control plane answered.
type idempotentAnswer struct {
	method, path, operationHash string
	status                      int
	etag                        string
	body                        []byte
}

// idempotent serves a change as the control plane does under an
// idempotency key: a change without an operation hash is refused, a retry
// of a change made under the caller's key is answered as the change was
// and not made again, another request under the key is refused, and a new
// change is made and, once it succeeds, its answer kept.
func (s *Store) idempotent(change http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(controlplane.HeaderIdempotency)
		if key == "" {
			change(w, r)
			return
		}
		if r.Header.Get(controlplane.HeaderOperationHash) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "X-Operation-Hash is required"})
			return
		}
		key = s.owner(r) + "\x00" + key
		request := idempotentAnswer{method: r.Method, path: r.URL.Path, operationHash: r.Header.Get(controlplane.HeaderOperationHash)}
		if answer, ok := s.answered[key]; ok {
			for _, compared := range []struct{ field, expected, got string }{
				{"method", answer.method, request.method}, {"path", answer.path, request.path}, {"operation_hash", answer.operationHash, request.operationHash},
			} {
				if compared.expected != compared.got {
					writeJSON(w, http.StatusConflict, map[string]string{"code": controlplane.StatusIdempotencyConflict, "error": "idempotency conflict", "field": compared.field, "expected": compared.expected, "got": compared.got})
					return
				}
			}
			if answer.etag != "" {
				w.Header().Set(controlplane.HeaderETag, answer.etag)
			}
			var cached struct {
				KeyID string `json:"key_id"`
			}
			if json.Unmarshal(answer.body, &cached) == nil && cached.KeyID != "" {
				w.Header().Set(controlplane.HeaderKeyID, cached.KeyID)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(answer.status)
			_, _ = w.Write(answer.body)
			return
		}
		served := httptest.NewRecorder()
		change(served, r)
		if served.Code/100 == 2 {
			request.status, request.etag, request.body = served.Code, served.Header().Get(controlplane.HeaderETag), served.Body.Bytes()
			s.answered[key] = request
		}
		maps.Copy(w.Header(), served.Header())
		w.WriteHeader(served.Code)
		_, _ = w.Write(served.Body.Bytes())
	}
}

func (s *Store) handlePutBlob(scope string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := extractID(scope, r)
		key := Key(scope, id)
		if s.BeforePutBlob != nil {
			s.BeforePutBlob(scope, id)
		}
		if s.PutBlobFailures[key] > 0 {
			s.PutBlobFailures[key]--
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		ifMatch := r.Header.Get(controlplane.HeaderIfMatch)
		if ifMatch == "" {
			preconditionRequired(w)
			return
		}
		blob := s.Blobs[key]
		if scope == "profile" && blob != nil && s.MinimumProfileSyncProtocol > 0 {
			protocol, _ := strconv.Atoi(r.Header.Get(controlplane.HeaderProfileSyncProtocol))
			if protocol < s.MinimumProfileSyncProtocol {
				writeJSON(w, http.StatusUpgradeRequired, map[string]any{"code": controlplane.StatusProfileSyncUpgradeRequired, "minimum_protocol": s.MinimumProfileSyncProtocol})
				return
			}
		}
		if blob != nil && (blob.TransferReserved || ifMatch != FormatETag(blob.ETag)) {
			staleBlob(w, FormatETag(blob.ETag))
			return
		}
		if blob == nil && ifMatch != controlplane.IfMatchCreateOnly {
			staleBlob(w, "0")
			return
		}
		body, _ := io.ReadAll(r.Body)
		var nextETag int64 = 1
		if blob != nil {
			nextETag = blob.ETag + 1
		}
		stored := &Blob{ETag: nextETag, KeyID: r.Header.Get(controlplane.HeaderKeyID), Body: body, UpdatedAt: time.Now().UTC()}
		stored.CreatedAt = stored.UpdatedAt
		if blob != nil {
			// A write that says nothing about the project leaves it as it is.
			stored.ProjectIDSet, stored.ProjectID = blob.ProjectIDSet, blob.ProjectID
		}
		if scope == "chat" && r.Header.Get(controlplane.HeaderProjectIDSet) == "1" {
			stored.ProjectIDSet, stored.ProjectID = true, nil
			if projectID := r.Header.Get(controlplane.HeaderProjectID); projectID != "" {
				stored.ProjectID = &projectID
			}
		}
		if activityAt, err := time.Parse(time.RFC3339Nano, r.Header.Get(controlplane.HeaderActivityAt)); err == nil {
			stored.ActivityAt = &activityAt
		}
		// A write that does not say when the chat was created keeps the
		// time an earlier one gave, and a row keeps when it was created.
		if blob != nil {
			stored.ChatCreatedAt, stored.CreatedAt = blob.ChatCreatedAt, blob.CreatedAt
		}
		if createdAt, err := time.Parse(time.RFC3339Nano, r.Header.Get(controlplane.HeaderChatCreatedAt)); err == nil {
			stored.ChatCreatedAt = &createdAt
		}
		if refs, sent := r.Header[controlplane.HeaderAttachmentRefs]; sent {
			stored.AttachmentRefs = []string{}
			if refs[0] != "" {
				stored.AttachmentRefs = strings.Split(refs[0], ",")
			}
		}
		// A write that does not name the chat's artifacts leaves them, and
		// its card, as they were.
		if blob != nil {
			stored.Card, stored.ArtifactRefsETag = blob.Card, blob.ArtifactRefsETag
		}
		artifacts, refused := readArtifactRefs(r)
		if scope == "chat" && refused != "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": refused})
			return
		}
		if scope == "project_document" {
			// A write that does not name a file keeps the one named before.
			if blob != nil {
				stored.DocumentFile = blob.DocumentFile
			}
			if file, sent := r.Header[controlplane.HeaderDocumentFile]; sent {
				named := DocumentFile{s.owner(r), r.PathValue("pid"), r.PathValue("did")}
				if file[0] != "" && s.DocumentFiles[file[0]] != named {
					writeJSON(w, http.StatusConflict, map[string]any{"code": controlplane.StatusMissingAttachment, "missing_attachments": []string{file[0]}})
					return
				}
				stored.DocumentFile = file[0]
			}
		}
		s.Blobs[key] = stored
		answer := map[string]any{"etag": FormatETag(nextETag)}
		if scope == "chat" {
			s.SourceRevision++
			if artifacts != nil {
				answer["pending_artifacts"] = s.nameArtifacts(s.owner(r), id, stored, artifacts)
			}
		}
		answer["source_revision"] = s.SourceRevision
		w.Header().Set(controlplane.HeaderETag, FormatETag(nextETag))
		w.Header().Set(controlplane.HeaderKeyID, stored.KeyID)
		writeJSON(w, http.StatusOK, answer)
	}
}

func (s *Store) handleGetBlob(scope string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := Key(scope, extractID(scope, r))
		if pending := s.GetBlobFailures[key]; len(pending) > 0 {
			s.GetBlobFailures[key] = pending[1:]
			w.WriteHeader(pending[0])
			return
		}
		blob, ok := s.Blobs[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set(controlplane.HeaderETag, FormatETag(blob.ETag))
		w.Header().Set(controlplane.HeaderKeyID, blob.KeyID)
		if scope == "chat" && blob.ProjectIDSet {
			w.Header().Set(controlplane.HeaderProjectIDSet, "1")
			if blob.ProjectID != nil {
				w.Header().Set(controlplane.HeaderProjectID, *blob.ProjectID)
			}
		}
		if scope == "chat" && blob.ActivityAt != nil {
			w.Header().Set(controlplane.HeaderActivityAt, blob.ActivityAt.Format(time.RFC3339Nano))
		}
		if scope == "chat" && blob.ChatCreatedAt != nil {
			w.Header().Set(controlplane.HeaderChatCreatedAt, blob.ChatCreatedAt.Format(time.RFC3339Nano))
		}
		w.Header().Set(controlplane.HeaderUpdatedAt, blob.UpdatedAt.UTC().Format(time.RFC3339Nano))
		_, _ = w.Write(blob.Body)
	}
}

// handleHeadBlob answers a row's revision and key id without its bytes.
func (s *Store) handleHeadBlob(scope string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		blob, ok := s.Blobs[Key(scope, extractID(scope, r))]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set(controlplane.HeaderETag, FormatETag(blob.ETag))
		w.Header().Set(controlplane.HeaderKeyID, blob.KeyID)
		w.WriteHeader(http.StatusOK)
	}
}

func (s *Store) reserveChatTransfer(w http.ResponseWriter, r *http.Request) {
	blob := s.Blobs[Key("chat", r.PathValue("id"))]
	if blob == nil {
		staleBlob(w, "0")
		return
	}
	if r.Header.Get(controlplane.HeaderIfMatch) != FormatETag(blob.ETag) {
		staleBlob(w, FormatETag(blob.ETag))
		return
	}
	blob.TransferReserved = true
	w.WriteHeader(http.StatusNoContent)
}

func (s *Store) handleDeleteBlob(scope string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := extractID(scope, r)
		key := Key(scope, id)
		if s.BeforeDeleteBlob != nil {
			s.BeforeDeleteBlob(scope, id)
		}
		ifMatch := r.Header.Get(controlplane.HeaderIfMatch)
		if ifMatch == "" {
			preconditionRequired(w)
			return
		}
		blob, ok := s.Blobs[key]
		if !ok {
			staleBlob(w, "0")
			return
		}
		if ifMatch != FormatETag(blob.ETag) {
			staleBlob(w, FormatETag(blob.ETag))
			return
		}
		delete(s.Blobs, key)
		// A chat's delete drops its attachment index rows and names them,
		// so the enclave can wipe the bytes in buckets.
		wiped := []string{}
		if scope == "chat" {
			if strings.HasSuffix(r.Pattern, controlplane.DeferredCleanupSuffix) {
				cb := s.ChatBunkers
				cb.Mu.Lock()
				if b := cb.Bunkers[s.owner(r)]; b != nil && !b.TornDown {
					b.nextDeletion++
					b.Deletions = append(b.Deletions, controlplane.BunkerDeletion{ChatID: id, DeletionID: b.nextDeletion})
				}
				cb.Mu.Unlock()
			}
			s.SourceRevision++
			delete(s.Versions, id)
			for aid, cid := range s.AttachmentIndex {
				if cid == id {
					wiped = append(wiped, aid)
					delete(s.AttachmentIndex, aid)
					delete(s.AttachmentOwners, aid)
				}
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "wiped_v2_attachments": wiped, "source_revision": s.SourceRevision})
	}
}

// handleDeleteAllProjects removes every project and project document, and
// answers how many projects went.
func (s *Store) handleDeleteAllProjects(w http.ResponseWriter, r *http.Request) {
	deleted := 0
	for key := range s.Blobs {
		switch scope, _, _ := strings.Cut(key, "/"); scope {
		case "project":
			deleted++
			delete(s.Blobs, key)
		case "project_document":
			delete(s.Blobs, key)
		}
	}
	writeJSON(w, http.StatusOK, controlplane.DeleteAllProjectsResponse{OK: true, Deleted: deleted})
}

// handleRewrap replaces a row's sealed bytes and key id at a revision
// without the write counting as a change to the row.
func (s *Store) handleRewrap(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Scope         string `json:"scope"`
		ID            string `json:"id"`
		KeyID         string `json:"key_id"`
		IfMatch       string `json:"if_match"`
		CiphertextB64 string `json:"ciphertext_b64"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ciphertext, err := base64.StdEncoding.DecodeString(req.CiphertextB64)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	id := req.ID
	if req.Scope == "profile" {
		id = "profile"
	}
	key := Key(req.Scope, id)
	blob, ok := s.Blobs[key]
	if !ok {
		staleBlob(w, "0")
		return
	}
	// Only a row sealed under no key is resealed. One the target key
	// already seals is answered as resealed, and one another key seals
	// is refused like a stale revision.
	if blob.KeyID != "" && blob.KeyID == req.KeyID {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "etag": FormatETag(blob.ETag), "key_id": blob.KeyID})
		return
	}
	if blob.TransferReserved || blob.KeyID != "" || req.IfMatch != FormatETag(blob.ETag) {
		staleBlob(w, FormatETag(blob.ETag))
		return
	}
	resealed := *blob
	resealed.ETag, resealed.KeyID, resealed.Body = blob.ETag+1, req.KeyID, ciphertext
	resealed.DocumentCard = nil
	s.Blobs[key] = &resealed
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "etag": FormatETag(resealed.ETag), "key_id": req.KeyID})
}

func (s *Store) handleBackfillChatActivity(w http.ResponseWriter, r *http.Request) {
	var req ActivityBackfill
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.ActivityBackfills = append(s.ActivityBackfills, req)
	updated := false
	activityAt, err := time.Parse(time.RFC3339Nano, req.ActivityAt)
	if blob := s.Blobs[Key("chat", req.ID)]; err == nil && blob != nil && blob.ActivityAt == nil && FormatETag(blob.ETag) == req.ETag {
		// As the control plane does, it records no time after the write.
		if activityAt.After(blob.UpdatedAt) {
			activityAt = blob.UpdatedAt
		}
		blob.ActivityAt = &activityAt
		updated = true
	}
	writeJSON(w, http.StatusOK, map[string]bool{"updated": updated})
}

// handleBackfillChatCreatedAt records when a chat was created while its
// row is at the revision named and no write has said.
func (s *Store) handleBackfillChatCreatedAt(w http.ResponseWriter, r *http.Request) {
	var req CreatedAtBackfill
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.CreatedAtBackfills = append(s.CreatedAtBackfills, req)
	updated := false
	createdAt, err := time.Parse(time.RFC3339Nano, req.ChatCreatedAt)
	if blob := s.Blobs[Key("chat", req.ID)]; err == nil && blob != nil && blob.ChatCreatedAt == nil && FormatETag(blob.ETag) == req.ETag {
		blob.ChatCreatedAt = &createdAt
		updated = true
	}
	writeJSON(w, http.StatusOK, map[string]bool{"updated": updated})
}

// listCursor is the last row a page listed, by the time it was listed by
// and its id.
type listCursor struct {
	At time.Time `json:"at"`
	ID string    `json:"id"`
	// Sort is the order the page was listed in, which the cursor continues.
	Sort controlplane.ListSort `json:"sort"`
}

func (s *Store) handleDocumentCards(w http.ResponseWriter, r *http.Request) {
	var batch controlplane.DocumentCardsRequest
	if json.NewDecoder(r.Body).Decode(&batch) != nil || batch.ProjectID == "" || len(batch.Cards) == 0 || len(batch.Cards) > controlplane.MaxDocumentCards {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	indexed := 0
	for _, item := range batch.Cards {
		blob := s.Blobs[Key("project_document", batch.ProjectID+"/"+item.ID)]
		if blob != nil && FormatETag(blob.ETag) == item.ETag && blob.KeyID == r.Header.Get(controlplane.HeaderKeyID) {
			blob.DocumentCard = item.Card
			indexed++
		}
	}
	writeJSON(w, http.StatusOK, map[string]int{"indexed": indexed})
}

// handleListStatus lists a scope's rows, the last written first unless
// asked for the oldest, in pages of limit; chats can be narrowed to a
// project. As the control plane does, a page that fills names a cursor at
// its last row, and the next page lists the rows that sort after it as
// they sort then.
func (s *Store) handleListStatus(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	scope, project := query.Get("scope"), query.Get("project_id")
	if s.ListStatusFailures[scope] > 0 {
		s.ListStatusFailures[scope]--
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	limit, _ := strconv.Atoi(query.Get("limit"))
	// As the control plane does, it lists by creation only chats, newest
	// first and without their deletes, and refuses an order it does not
	// know and a cursor another order issued.
	order := controlplane.ListSort(cmp.Or(query.Get("sort"), string(controlplane.ListByActivity)))
	byCreation := order == controlplane.ListByCreation
	if order != controlplane.ListByActivity && !(byCreation && scope == "chat" && query.Get("direction") == "desc" && query.Get("deletes") == "omit") {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var after *listCursor
	if raw := query.Get("cursor"); raw != "" {
		after = &listCursor{}
		decoded, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(decoded, after) != nil || after.Sort != order {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	}
	type listed struct {
		id   string
		blob *Blob
	}
	var all []listed
	for key, blob := range s.Blobs {
		rowScope, id, _ := strings.Cut(key, "/")
		if rowScope != scope {
			continue
		}
		if project != "" {
			if scope == "project_document" {
				if !strings.HasPrefix(id, project+"/") {
					continue
				}
			} else if blob.ProjectID == nil || *blob.ProjectID != project {
				continue
			}
		}
		all = append(all, listed{id, blob})
	}
	// Newest activity first, as the control plane lists: a chat's or a
	// project's activity time when it has one, else its write time, then
	// id.
	listedAt := func(b *Blob) time.Time {
		if b.ActivityAt != nil {
			return *b.ActivityAt
		}
		return b.UpdatedAt
	}
	if byCreation {
		// Newest created first: a chat's creation time when it has one,
		// else its row's, then id.
		listedAt = func(b *Blob) time.Time {
			if b.ChatCreatedAt != nil {
				return *b.ChatCreatedAt
			}
			return b.CreatedAt
		}
	}
	ascending := query.Get("direction") == "asc"
	first := func(at time.Time, id string, other time.Time, otherID string) bool {
		if !at.Equal(other) {
			return at.After(other) != ascending
		}
		return id != otherID && id > otherID != ascending
	}
	sort.Slice(all, func(i, j int) bool {
		return first(listedAt(all[i].blob), all[i].id, listedAt(all[j].blob), all[j].id)
	})
	if after != nil {
		all = slices.DeleteFunc(all, func(item listed) bool { return !first(after.At, after.ID, listedAt(item.blob), item.id) })
	}
	page, next := all, ""
	if limit > 0 && len(page) >= limit {
		page = page[:limit]
		last := page[len(page)-1]
		raw, _ := json.Marshal(listCursor{listedAt(last.blob), last.id, order})
		next = base64.RawURLEncoding.EncodeToString(raw)
	}
	updates := []controlplane.BlobMeta{}
	for _, item := range page {
		meta := controlplane.BlobMeta{ID: item.id, ETag: FormatETag(item.blob.ETag), KeyID: item.blob.KeyID, ProjectID: item.blob.ProjectID, UpdatedAt: item.blob.UpdatedAt, ActivityAt: item.blob.ActivityAt}
		if scope == "project_document" && project != "" {
			meta.DocumentCard = item.blob.DocumentCard
		}
		updates = append(updates, meta)
	}
	writeJSON(w, http.StatusOK, controlplane.ListStatusResponse{Updates: updates, NextCursor: next})
}

// handleRevisionSummary is where the chats' ledger stands.
func (s *Store) handleRevisionSummary(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, controlplane.RevisionSummaryResponse{CurrentRevision: strconv.FormatInt(s.SourceRevision, 10)})
}

// The needs-migration list is at most maxMigrationPage ids, by id, and
// defaultMigrationPage without a limit.
const (
	maxMigrationPage     = 500
	defaultMigrationPage = 100
)

// handleNeedsMigration lists a scope's rows not sealed under the current
// key and outside their cooldown, by id, with how many such rows remain
// and how many are in a cooldown. The control plane files a profile under
// its user, so it is named by the user id.
func (s *Store) handleNeedsMigration(w http.ResponseWriter, r *http.Request) {
	listing := s.needsMigrationListings
	s.needsMigrationListings++
	if status, failed := s.NeedsMigrationFailures[listing]; failed {
		w.WriteHeader(status)
		return
	}
	scope := r.URL.Query().Get("scope")
	switch scope {
	case "chat", "profile", "project", "project_document", "connector":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid scope"})
		return
	}
	limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || limit <= 0 {
		limit = defaultMigrationPage
	}
	limit = min(limit, maxMigrationPage)
	resp := controlplane.ListNeedsMigrationResponse{IDs: []string{}}
	for key, blob := range s.Blobs {
		rowScope, id, _ := strings.Cut(key, "/")
		if rowScope != scope || blob.KeyID != "" {
			continue
		}
		if scope == "profile" {
			id = s.owner(r)
		}
		if s.MigrationFailures[Key(scope, id)] > 0 {
			resp.BlockedUnmigrated++
			continue
		}
		resp.RetryableRemaining++
		resp.IDs = append(resp.IDs, id)
	}
	sort.Strings(resp.IDs)
	resp.IDs = resp.IDs[:min(len(resp.IDs), limit)]
	writeJSON(w, http.StatusOK, resp)
}

func (s *Store) handleMigrationFailure(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Scope string `json:"scope"`
		ID    string `json:"id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	s.MigrationFailures[Key(body.Scope, body.ID)]++
	w.WriteHeader(http.StatusNoContent)
}

// The search index's publication, as the control plane keeps it: one
// object key per publication, named for the fence it was published under.

// searchIndexObjectKey is the shape of an index object's key: the prefix,
// the fence it was published under, and a random suffix.
var searchIndexObjectKey = regexp.MustCompile(`^search-index-v1-([0-9]+)-[a-f0-9]{32}$`)

const (
	maxSearchIndexObjectKeyLength = 256
	maxSearchIndexModelLength     = 128
	// A claim of retired index objects is defaultSearchDeletionBatch
	// without a batch size, and at most maxSearchDeletionBatch.
	defaultSearchDeletionBatch = 25
	maxSearchDeletionBatch     = 100
)

// searchState is the publication as the control plane serves it: with the
// source revision, and incomplete when the publication says so or covers
// less than the source.
func (s *Store) searchState() controlplane.SearchIndexState {
	state := s.SearchState
	state.SourceRevision = s.SourceRevision
	state.Incomplete = state.PublicationIncomplete || state.PublishedSourceRevision < state.SourceRevision
	return state
}

// fenceSearchIndex retires the published index object when the caller's
// key changes or starts fresh: the publication and fence generations
// advance, and nothing is published until a new object is.
func (s *Store) fenceSearchIndex() {
	state := s.searchState()
	s.SearchState = controlplane.SearchIndexState{
		PublicationGeneration: state.PublicationGeneration + 1,
		FenceGeneration:       state.FenceGeneration + 1,
		PublicationIncomplete: true,
	}
}

func (s *Store) handleGetSearchIndexState(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.searchState())
}

func searchIndexConflict(w http.ResponseWriter, state controlplane.SearchIndexState) {
	writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "code": controlplane.StatusSearchIndexConflict, "state": state})
}

// handlePublishSearchIndex publishes an index object at the generation and
// fence the publisher expects, covering a source revision no earlier than
// the published one and no later than the source, and incomplete when it
// covers less than the source; a publication under another key than the
// registered one, or at another generation, is a conflict that answers
// with the current state.
func (s *Store) handlePublishSearchIndex(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ExpectedGeneration    int64  `json:"expected_generation"`
		ExpectedFence         int64  `json:"expected_fence"`
		CoveredSourceRevision int64  `json:"covered_source_revision"`
		ObjectKey             string `json:"object_key"`
		KeyID                 string `json:"key_id"`
		Model                 string `json:"model"`
		Incomplete            bool   `json:"incomplete"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid request body"})
		return
	}
	if req.ExpectedGeneration < 0 || req.ExpectedFence < 0 || req.CoveredSourceRevision < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "search index revisions must be non-negative"})
		return
	}
	match := searchIndexObjectKey.FindStringSubmatch(req.ObjectKey)
	if len(req.ObjectKey) > maxSearchIndexObjectKeyLength || len(match) != 2 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid search index object_key"})
		return
	}
	if fence, err := strconv.ParseInt(match[1], 10, 64); err != nil || fence != req.ExpectedFence {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "search index object_key fence mismatch"})
		return
	}
	if !isLowerHex32(req.KeyID) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid key_id"})
		return
	}
	if strings.TrimSpace(req.Model) == "" || len(req.Model) > maxSearchIndexModelLength {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid model"})
		return
	}
	if s.SearchConflict != nil {
		conflict := s.SearchConflict
		s.SearchConflict = nil
		s.SearchState = conflict(s.searchState())
		searchIndexConflict(w, s.searchState())
		return
	}
	state := s.searchState()
	if req.ExpectedGeneration != state.PublicationGeneration || req.ExpectedFence != state.FenceGeneration ||
		req.CoveredSourceRevision < state.PublishedSourceRevision || req.CoveredSourceRevision > state.SourceRevision ||
		req.KeyID != s.CurrentKeyID {
		searchIndexConflict(w, state)
		return
	}
	s.SearchState = controlplane.SearchIndexState{
		PublicationGeneration:   state.PublicationGeneration + 1,
		FenceGeneration:         state.FenceGeneration,
		PublishedSourceRevision: req.CoveredSourceRevision,
		ObjectKey:               req.ObjectKey,
		KeyID:                   req.KeyID,
		Model:                   req.Model,
		PublicationIncomplete:   req.Incomplete || req.CoveredSourceRevision < state.SourceRevision,
	}
	writeJSON(w, http.StatusOK, s.searchState())
}

// handleClaimSearchIndexDeletions leases a batch of the retired index
// objects not yet claimed under a fresh token.
func (s *Store) handleClaimSearchIndexDeletions(w http.ResponseWriter, r *http.Request) {
	var req struct {
		BatchSize int `json:"batch_size"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.BatchSize < 0 || req.BatchSize > maxSearchDeletionBatch {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid batch_size"})
		return
	}
	if req.BatchSize == 0 {
		req.BatchSize = defaultSearchDeletionBatch
	}
	claim := controlplane.SearchIndexDeletionClaim{ClaimToken: uuid.NewString(), Deletions: []controlplane.SearchIndexDeletion{}}
	for _, deletion := range s.SearchIndexDeletions {
		if len(claim.Deletions) == req.BatchSize {
			break
		}
		if _, claimed := s.searchClaims[deletion.ID]; claimed {
			continue
		}
		s.searchClaims[deletion.ID] = claim.ClaimToken
		claim.Deletions = append(claim.Deletions, deletion)
	}
	writeJSON(w, http.StatusOK, claim)
}

// handleAckSearchIndexDeletions drops the retired objects acknowledged
// under the token that claimed them.
func (s *Store) handleAckSearchIndexDeletions(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClaimToken string   `json:"claim_token"`
		IDs        []string `json:"ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ClaimToken == "" || len(req.IDs) == 0 || len(req.IDs) > maxSearchDeletionBatch {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid claim_token or ids"})
		return
	}
	for _, id := range req.IDs {
		if s.searchClaims[id] != req.ClaimToken {
			continue
		}
		delete(s.searchClaims, id)
		s.SearchIndexDeletions = slices.DeleteFunc(s.SearchIndexDeletions, func(d controlplane.SearchIndexDeletion) bool { return d.ID == id })
	}
	w.WriteHeader(http.StatusNoContent)
}

// keyTimestamp is a time as the control plane reports when a key or a
// bundle was registered.
func keyTimestamp(at time.Time) string { return at.UTC().Format("2006-01-02T15:04:05.000Z") }

// currentKeyAnswer is the control plane's answer about the current key;
// without one it names no key and leaves out when it was made.
type currentKeyAnswer struct {
	KeyID      string                                   `json:"key_id"`
	ETag       string                                   `json:"etag"`
	Bundles    map[string]controlplane.CurrentKeyBundle `json:"bundles"`
	CreatedVia string                                   `json:"created_via"`
	CreatedAt  string                                   `json:"created_at,omitempty"`
	HasData    bool                                     `json:"has_data"`
}

func (s *Store) handleCurrentKey(w http.ResponseWriter, r *http.Request) {
	answer := currentKeyAnswer{Bundles: map[string]controlplane.CurrentKeyBundle{}, HasData: s.hasDataUnderOtherKey(s.CurrentKeyID, true)}
	if s.CurrentKeyID != "" {
		answer.KeyID, answer.ETag, answer.CreatedVia, answer.CreatedAt = s.CurrentKeyID, FormatETag(s.KeyETag), s.KeyCreatedVia, keyTimestamp(s.KeyRegisteredAt)
		for cid, bundle := range s.Bundles[s.CurrentKeyID] {
			answer.Bundles[cid] = bundle
		}
	}
	writeJSON(w, http.StatusOK, answer)
}

// hasDataUnderOtherKey is whether any row is sealed under a key other
// than claim, counting rows sealed under none when legacy is set.
func (s *Store) hasDataUnderOtherKey(claim string, legacy bool) bool {
	for _, blob := range s.Blobs {
		if blob.KeyID == "" && legacy || blob.KeyID != "" && blob.KeyID != claim {
			return true
		}
	}
	return false
}

func keyConflict(w http.ResponseWriter, code string, details map[string]string) {
	body := map[string]string{"code": code, "error": strings.ToLower(strings.ReplaceAll(code, "_", " "))}
	for k, v := range details {
		body[k] = v
	}
	writeJSON(w, http.StatusConflict, body)
}

func isLowerHex32(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// handleRegisterKey registers a key as the control plane does. Without a
// key, If-Match must be "*", and a key that is not a recovery or a manual
// one is refused over existing rows unless it starts fresh, which wipes
// them. Over a key, If-Match must be its revision; "*" re-asserts the same
// key and refuses another. A key change drops the bundles of the old key
// and the cooldowns of the rows left to reseal.
func (s *Store) handleRegisterKey(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get(controlplane.HeaderIdempotency) == "" || r.Header.Get(controlplane.HeaderOperationHash) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "X-Idempotency-Key and X-Operation-Hash are required"})
		return
	}
	var body struct {
		KeyID         string                          `json:"key_id"`
		CreatedVia    string                          `json:"created_via"`
		InitialBundle *controlplane.RegisterKeyBundle `json:"initial_bundle"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !isLowerHex32(body.KeyID) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid key_id"})
		return
	}
	switch body.CreatedVia {
	case "passkey", "manual", "recovery", "start_fresh":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid created_via"})
		return
	}
	ifMatch := r.Header.Get(controlplane.HeaderIfMatch)
	if ifMatch == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "If-Match is required"})
		return
	}
	if body.InitialBundle != nil && (body.InitialBundle.CredentialID == "" || body.InitialBundle.KEKIV == "" || body.InitialBundle.EncryptedKeys == "") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "initial_bundle requires credential_id, kek_iv, encrypted_keys"})
		return
	}
	asserting := body.CreatedVia == "recovery" || body.CreatedVia == "manual"
	wiped := []string{}
	switch {
	case s.CurrentKeyID == "":
		if ifMatch != controlplane.IfMatchAnyKey {
			keyConflict(w, controlplane.StatusStaleKey, map[string]string{"current_etag": ""})
			return
		}
		if !asserting && s.hasDataUnderOtherKey(body.KeyID, true) {
			if body.CreatedVia != "start_fresh" {
				keyConflict(w, controlplane.StatusExistingDataUnderOtherKey, map[string]string{"current_key_id": ""})
				return
			}
			wiped = s.wipeAll()
		}
	case ifMatch == controlplane.IfMatchAnyKey:
		if s.CurrentKeyID == body.KeyID && body.CreatedVia != "start_fresh" {
			if s.bundleConflicts(body.KeyID, body.InitialBundle) {
				keyConflict(w, controlplane.StatusBundleExists, nil)
				return
			}
			s.addBundle(body.KeyID, body.InitialBundle)
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key_id": s.CurrentKeyID, "etag": FormatETag(s.KeyETag), "wiped_v2_attachments": wiped})
			return
		}
		keyConflict(w, controlplane.StatusExistingDataUnderOtherKey, map[string]string{"current_key_id": s.CurrentKeyID})
		return
	default:
		if ifMatch != FormatETag(s.KeyETag) {
			keyConflict(w, controlplane.StatusStaleKey, map[string]string{"current_etag": FormatETag(s.KeyETag), "current_key_id": s.CurrentKeyID})
			return
		}
		if s.CurrentKeyID != body.KeyID && s.hasDataUnderOtherKey(body.KeyID, !asserting) {
			if asserting || body.CreatedVia != "start_fresh" {
				keyConflict(w, controlplane.StatusExistingDataUnderOtherKey, map[string]string{"current_key_id": s.CurrentKeyID})
				return
			}
			wiped = s.wipeAll()
		}
	}
	changed := s.CurrentKeyID != body.KeyID
	if !changed && s.bundleConflicts(body.KeyID, body.InitialBundle) {
		keyConflict(w, controlplane.StatusBundleExists, nil)
		return
	}
	// A search index sealed under the key that was registered, or built
	// over rows a fresh start wipes, is fenced off: a key registered over
	// none fences only when it starts fresh, since no index could have
	// been published without a key.
	fenced := body.CreatedVia == "start_fresh" || s.CurrentKeyID != "" && changed
	if changed {
		s.KeyRegisteredAt = time.Now()
	}
	s.CurrentKeyID, s.KeyCreatedVia = body.KeyID, body.CreatedVia
	s.KeyETag++
	if changed {
		for kid := range s.Bundles {
			if kid != body.KeyID {
				delete(s.Bundles, kid)
			}
		}
		for at := range s.RemovalVerifiers {
			if !strings.HasPrefix(at, body.KeyID+"/") {
				delete(s.RemovalVerifiers, at)
			}
		}
		clear(s.MigrationFailures)
	}
	if fenced {
		s.fenceSearchIndex()
		w.Header().Set(controlplane.HeaderSearchIndexFenced, "true")
	}
	s.addBundle(body.KeyID, body.InitialBundle)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key_id": s.CurrentKeyID, "etag": FormatETag(s.KeyETag), "wiped_v2_attachments": wiped})
}

// wipeAll drops every row and attachment, and names the attachments held
// in buckets so the caller can drop those too.
func (s *Store) wipeAll() []string {
	for key := range s.Blobs {
		if strings.HasPrefix(key, "chat/") {
			s.SourceRevision++
		}
		delete(s.Blobs, key)
	}
	wiped := []string{}
	for aid := range s.AttachmentIndex {
		wiped = append(wiped, aid)
	}
	sort.Strings(wiped)
	clear(s.AttachmentIndex)
	clear(s.AttachmentOwners)
	clear(s.LegacyAttachments)
	clear(s.Versions)
	return wiped
}

// bundleConflicts is whether the control plane refuses bundle under kid:
// its credential has a different bundle, or the same one with another
// removal verifier.
func (s *Store) bundleConflicts(kid string, bundle *controlplane.RegisterKeyBundle) bool {
	if bundle == nil {
		return false
	}
	stored, ok := s.Bundles[kid][bundle.CredentialID]
	if !ok {
		return false
	}
	if stored.KEKIV != bundle.KEKIV || stored.EncryptedKeys != bundle.EncryptedKeys {
		return true
	}
	// Only attach_verifier_only attaches a verifier to a stored bundle.
	held, ok := s.RemovalVerifiers[kid+"/"+bundle.CredentialID]
	return bundle.RemovalVerifier != "" && (!ok || held != bundle.RemovalVerifier)
}

// addBundle stores a new bundle bundleConflicts accepts, with what was sent
// with it; a stored one is left as it is.
func (s *Store) addBundle(kid string, bundle *controlplane.RegisterKeyBundle) {
	if bundle == nil {
		return
	}
	if s.Bundles[kid] == nil {
		s.Bundles[kid] = map[string]controlplane.CurrentKeyBundle{}
	}
	if _, ok := s.Bundles[kid][bundle.CredentialID]; ok {
		return
	}
	stored := controlplane.CurrentKeyBundle{CredentialID: bundle.CredentialID, KEKIV: bundle.KEKIV, EncryptedKeys: bundle.EncryptedKeys, RegisteredAt: keyTimestamp(time.Now()), AuthenticatorAttachment: bundle.AuthenticatorAttachment, Transports: bundle.Transports}
	if bundle.AAGUID != undisclosedAAGUID {
		stored.AAGUID = bundle.AAGUID
	}
	if bundle.RemovalVerifier != "" {
		s.RemovalVerifiers[kid+"/"+bundle.CredentialID] = bundle.RemovalVerifier
		stored.HasRemovalVerifier = true
	}
	s.Bundles[kid][bundle.CredentialID] = stored
}

// undisclosedAAGUID is the AAGUID of an authenticator that does not say
// which it is, which the control plane keeps as none.
const undisclosedAAGUID = "00000000-0000-0000-0000-000000000000"

// bundleKey is the key a bundle request names, once it is the current
// one: without a key the request is not found, and with another it is
// stale.
func (s *Store) bundleKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	kid := r.PathValue("kid")
	switch {
	case r.Header.Get(controlplane.HeaderIdempotency) == "" || r.Header.Get(controlplane.HeaderOperationHash) == "":
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "X-Idempotency-Key and X-Operation-Hash are required"})
	case !isLowerHex32(kid):
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid key id"})
	case s.CurrentKeyID == "":
		writeJSON(w, http.StatusNotFound, map[string]string{"code": "NOT_FOUND", "error": "no current key registered"})
	case kid != s.CurrentKeyID:
		keyConflict(w, controlplane.StatusStaleKey, map[string]string{"current_key_id": s.CurrentKeyID, "current_etag": FormatETag(s.KeyETag)})
	default:
		return kid, true
	}
	return "", false
}

func (s *Store) handleAddBundle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		controlplane.RegisterKeyBundle
		AttachVerifierOnly bool `json:"attach_verifier_only"`
	}
	bundle := &body.RegisterKeyBundle
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || bundle.CredentialID == "" || bundle.KEKIV == "" || bundle.EncryptedKeys == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "credential_id, kek_iv, encrypted_keys are required"})
		return
	}
	if body.AttachVerifierOnly && bundle.RemovalVerifier == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "attach_verifier_only needs removal_verifier"})
		return
	}
	kid, ok := s.bundleKey(w, r)
	if !ok {
		return
	}
	if body.AttachVerifierOnly {
		s.attachVerifier(w, kid, bundle)
		return
	}
	if s.bundleConflicts(kid, bundle) {
		keyConflict(w, controlplane.StatusBundleExists, nil)
		return
	}
	s.addBundle(kid, bundle)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// attachVerifier gives the stored bundle, sent again byte for byte, the
// removal verifier sent with it, as the registry does for
// attach_verifier_only. It never stores a bundle: one the key no longer
// has is refused with BUNDLE_NOT_FOUND, and one that differs, or keeps
// another verifier, with BUNDLE_EXISTS.
func (s *Store) attachVerifier(w http.ResponseWriter, kid string, bundle *controlplane.RegisterKeyBundle) {
	stored, ok := s.Bundles[kid][bundle.CredentialID]
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"code": controlplane.StatusBundleNotFound, "error": "bundle not found"})
		return
	}
	held, verified := s.RemovalVerifiers[kid+"/"+bundle.CredentialID]
	if stored.KEKIV != bundle.KEKIV || stored.EncryptedKeys != bundle.EncryptedKeys || verified && held != bundle.RemovalVerifier {
		keyConflict(w, controlplane.StatusBundleExists, nil)
		return
	}
	s.RemovalVerifiers[kid+"/"+bundle.CredentialID] = bundle.RemovalVerifier
	stored.HasRemovalVerifier = true
	s.Bundles[kid][bundle.CredentialID] = stored
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleRemoveBundle drops a credential's bundle for a caller whose
// removal secret hashes to the bundle's verifier; one the key does not
// have is already gone.
func (s *Store) handleRemoveBundle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RemovalSecret string `json:"removal_secret"`
	}
	if r.ContentLength != 0 {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid request body"})
			return
		}
	}
	kid, ok := s.bundleKey(w, r)
	if !ok {
		return
	}
	cid := r.PathValue("cid")
	if _, held := s.Bundles[kid][cid]; held {
		verifier := s.RemovalVerifiers[kid+"/"+cid]
		secret, err := hex.DecodeString(body.RemovalSecret)
		digest := sha256.Sum256(secret)
		if verifier == "" || body.RemovalSecret == "" || err != nil || hex.EncodeToString(digest[:]) != verifier {
			writeJSON(w, http.StatusForbidden, map[string]string{"code": controlplane.StatusBundleProofFailed, "error": "removal proof failed"})
			return
		}
	}
	delete(s.Bundles[kid], cid)
	delete(s.RemovalVerifiers, kid+"/"+cid)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleLegacyAttachment serves an attachment as older clients stored it,
// with the control plane's claim on it when a secret is set.
func (s *Store) handleLegacyAttachment(w http.ResponseWriter, r *http.Request) {
	aid := r.PathValue("aid")
	if s.GoneAttachments[aid] {
		w.WriteHeader(http.StatusGone)
		return
	}
	body, ok := s.LegacyAttachments[aid]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if s.Secret != "" {
		w.Header().Set(controlplane.HeaderLegacyClaim, legacyClaim(s.Secret, r.Header.Get(controlplane.HeaderClerkUserID), aid, body))
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(body)
}

// legacyClaim signs who may move an attachment: the user, the id and a
// digest of the bytes, as the control plane does.
func legacyClaim(secret, clerkUserID, aid string, ciphertext []byte) string {
	digest := sha256.Sum256(ciphertext)
	payload, _ := json.Marshal(struct {
		ClerkUserID string `json:"clerk_user_id"`
		ID          string `json:"id"`
		Scope       string `json:"scope"`
		SHA256      string `json:"sha256"`
	}{clerkUserID, aid, "attachment", hex.EncodeToString(digest[:])})
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// handleRegisterAttachmentIndex records an attachment as held in buckets
// for the user the request names, and drops the legacy bytes, so a later
// legacy read answers not found.
func (s *Store) handleRegisterAttachmentIndex(w http.ResponseWriter, r *http.Request) {
	aid := r.PathValue("aid")
	var body struct {
		ChatID string `json:"chat_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if pending := s.RegisterAttachmentIndexFailures[aid]; len(pending) > 0 {
		s.RegisterAttachmentIndexFailures[aid] = pending[1:]
		w.WriteHeader(pending[0])
		return
	}
	if s.AttachmentIndex == nil {
		s.AttachmentIndex = map[string]string{}
	}
	s.AttachmentIndex[aid] = body.ChatID
	s.AttachmentOwners[aid] = s.owner(r)
	delete(s.LegacyAttachments, aid)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Store) handleDeleteAttachmentIndex(w http.ResponseWriter, r *http.Request) {
	aid := r.PathValue("aid")
	if s.DeleteAttachmentIndexFailures[aid] > 0 {
		s.DeleteAttachmentIndexFailures[aid]--
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if _, ok := s.AttachmentIndex[aid]; !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	delete(s.AttachmentIndex, aid)
	delete(s.AttachmentOwners, aid)
	w.WriteHeader(http.StatusNoContent)
}

// handleAttachmentOwner names the user an indexed attachment belongs to.
func (s *Store) handleAttachmentOwner(w http.ResponseWriter, r *http.Request) {
	aid := r.PathValue("aid")
	if pending := s.AttachmentOwnerFailures[aid]; len(pending) > 0 {
		s.AttachmentOwnerFailures[aid] = pending[1:]
		w.WriteHeader(pending[0])
		return
	}
	owner, ok := s.AttachmentOwners[aid]
	// The lookup is the service's own, across every chat account.
	for _, workspace := range s.workspaces {
		if ok {
			break
		}
		workspace.Mu.Lock()
		owner, ok = workspace.AttachmentOwners[aid]
		workspace.Mu.Unlock()
	}
	if !ok || owner == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"clerk_user_id": owner})
}

// handleRegisterDocumentFile records a file as about to be written for a
// project document of the user the request names. It refuses an id a
// chat's attachment holds, one queued for purging, and one registered for
// another document; registering the same again is a retry.
func (s *Store) handleRegisterDocumentFile(w http.ResponseWriter, r *http.Request) {
	fid := r.PathValue("fid")
	var body struct {
		ProjectID  string `json:"project_id"`
		DocumentID string `json:"document_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.ProjectID == "" || body.DocumentID == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	file := DocumentFile{s.owner(r), body.ProjectID, body.DocumentID}
	if slices.ContainsFunc(s.AttachmentPurges, func(purge controlplane.AttachmentPurge) bool { return purge.AttachmentID == fid }) {
		writeJSON(w, http.StatusConflict, map[string]string{"code": controlplane.StatusAttachmentPurgeInProgress})
		return
	}
	if registered, ok := s.DocumentFiles[fid]; ok && registered != file || s.AttachmentIndex[fid] != "" {
		writeJSON(w, http.StatusConflict, map[string]string{"code": "CONFLICT"})
		return
	}
	s.DocumentFiles[fid] = file
	w.WriteHeader(http.StatusNoContent)
}

// namedByDocument is whether a registered file is the one its document's
// row names.
func (s *Store) namedByDocument(fid string, file DocumentFile) bool {
	blob := s.Blobs[Key("project_document", file.ProjectID+"/"+file.DocumentID)]
	return blob != nil && blob.DocumentFile == fid
}

// The pending-write ledger accepts every reservation, except of an id
// whose earlier copy is queued for purging or being purged.
func (s *Store) handleReservePendingAttachment(w http.ResponseWriter, r *http.Request) {
	aid := r.PathValue("aid")
	queued := slices.ContainsFunc(s.AttachmentPurges, func(purge controlplane.AttachmentPurge) bool { return purge.AttachmentID == aid })
	if queued || s.ReserveAttachmentPurges[aid] > 0 {
		if s.ReserveAttachmentPurges[aid] > 0 {
			s.ReserveAttachmentPurges[aid]--
		}
		writeJSON(w, http.StatusConflict, map[string]string{"code": controlplane.StatusAttachmentPurgeInProgress})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleSweepPendingAttachments hands the sweep the pending writes the
// control plane releases, up to the limit, which it then forgets.
func (s *Store) handleSweepPendingAttachments(w http.ResponseWriter, r *http.Request) {
	limit := limitParam(r, defaultSweepLimit, maxSweepLimit)
	rows := s.PendingAttachmentWrites[:min(limit, len(s.PendingAttachmentWrites))]
	s.PendingAttachmentWrites = slices.Clone(s.PendingAttachmentWrites[len(rows):])
	writeJSON(w, http.StatusOK, map[string]any{"rows": slices.Clone(rows)})
}

// handleOrphanAttachments drops the index entries without an owner, up
// to the limit, and names them for the sweep.
func (s *Store) handleOrphanAttachments(w http.ResponseWriter, r *http.Request) {
	limit := limitParam(r, defaultSweepLimit, maxSweepLimit)
	rows := s.OrphanAttachments[:min(limit, len(s.OrphanAttachments))]
	s.OrphanAttachments = slices.Clone(s.OrphanAttachments[len(rows):])
	for _, row := range rows {
		delete(s.AttachmentIndex, row.AttachmentID)
		delete(s.AttachmentOwners, row.AttachmentID)
	}
	writeJSON(w, http.StatusOK, map[string]any{"attachments": slices.Clone(rows)})
}

// limitParam is a request's limit, within the bounds the control plane
// gives the route.
func limitParam(r *http.Request, fallback, most int) int {
	if limit, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && limit > 0 && limit <= most {
		return limit
	}
	return fallback
}

const (
	// A sweep of pending writes or orphans hands over defaultSweepLimit
	// rows without a limit, and at most maxSweepLimit.
	defaultSweepLimit = 500
	maxSweepLimit     = 500
	// A purge queues defaultPurgeBatch attachments without a batch size
	// and at most maxPurgeBatch; a claim leases defaultPurgeClaimBatch
	// and at most maxPurgeClaimBatch, which an ack names at most.
	defaultPurgeBatch      = 100
	maxPurgeBatch          = 500
	defaultPurgeClaimBatch = 25
	maxPurgeClaimBatch     = 100
)

// batchSize is a purge request's batch size, within its bounds.
func batchSize(w http.ResponseWriter, r *http.Request, fallback, most int) (int, bool) {
	var req struct {
		BatchSize int `json:"batch_size"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && err != io.EOF || req.BatchSize < 0 || req.BatchSize > most {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid batch_size"})
		return 0, false
	}
	if req.BatchSize == 0 {
		req.BatchSize = fallback
	}
	return req.BatchSize, true
}

// handlePurgeAttachments moves the index entries no chat names any more
// into the purge queue, up to the batch size: those whose chat is gone,
// and those a chat's last write left out of the attachments it names.
// Then it moves the documents' files no document names, which name no
// chat.
func (s *Store) handlePurgeAttachments(w http.ResponseWriter, r *http.Request) {
	batch, ok := batchSize(w, r, defaultPurgeBatch, maxPurgeBatch)
	if !ok {
		return
	}
	queued := 0
	for _, aid := range slices.Sorted(maps.Keys(s.AttachmentIndex)) {
		if queued == batch {
			break
		}
		chat := s.AttachmentIndex[aid]
		blob := s.Blobs[Key("chat", chat)]
		if blob != nil && (blob.AttachmentRefs == nil || slices.Contains(blob.AttachmentRefs, aid)) {
			continue
		}
		s.AttachmentPurges = append(s.AttachmentPurges, controlplane.AttachmentPurge{AttachmentID: aid, ClerkUserID: s.AttachmentOwners[aid], ChatID: chat})
		delete(s.AttachmentIndex, aid)
		delete(s.AttachmentOwners, aid)
		queued++
	}
	for _, fid := range slices.Sorted(maps.Keys(s.DocumentFiles)) {
		if queued == batch {
			break
		}
		file := s.DocumentFiles[fid]
		if s.namedByDocument(fid, file) {
			continue
		}
		s.AttachmentPurges = append(s.AttachmentPurges, controlplane.AttachmentPurge{AttachmentID: fid, ClerkUserID: file.Owner})
		delete(s.DocumentFiles, fid)
		queued++
	}
	writeJSON(w, http.StatusOK, map[string]int{"queued": queued})
}

// handleClaimAttachmentPurges leases a batch of the queued purges not yet
// claimed under a fresh token.
func (s *Store) handleClaimAttachmentPurges(w http.ResponseWriter, r *http.Request) {
	batch, ok := batchSize(w, r, defaultPurgeClaimBatch, maxPurgeClaimBatch)
	if !ok {
		return
	}
	claim := controlplane.AttachmentPurgeClaim{ClaimToken: uuid.NewString(), Purges: []controlplane.AttachmentPurge{}}
	for _, purge := range s.AttachmentPurges {
		if len(claim.Purges) == batch {
			break
		}
		if _, claimed := s.purgeClaims[purge.AttachmentID]; claimed {
			continue
		}
		s.purgeClaims[purge.AttachmentID] = claim.ClaimToken
		claim.Purges = append(claim.Purges, purge)
	}
	writeJSON(w, http.StatusOK, claim)
}

// LapsePurgeLeases ends the leases on the claimed purges, as the control
// plane does once their lease time has passed, so the next claim leases
// them again.
func (s *Store) LapsePurgeLeases() {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	clear(s.purgeClaims)
}

// handleAckAttachmentPurges drops the purges acknowledged under the token
// that claimed them.
func (s *Store) handleAckAttachmentPurges(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClaimToken    string   `json:"claim_token"`
		AttachmentIDs []string `json:"attachment_ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || uuid.Validate(req.ClaimToken) != nil || len(req.AttachmentIDs) == 0 || len(req.AttachmentIDs) > maxPurgeClaimBatch {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid claim_token or attachment_ids"})
		return
	}
	for _, aid := range req.AttachmentIDs {
		if s.purgeClaims[aid] != req.ClaimToken {
			continue
		}
		delete(s.purgeClaims, aid)
		s.AttachmentPurges = slices.DeleteFunc(s.AttachmentPurges, func(p controlplane.AttachmentPurge) bool { return p.AttachmentID == aid })
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleNotifyImportOutcome records how an import ended, for the user the
// request names, as the control plane does before emailing them.
func (s *Store) handleNotifyImportOutcome(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JobID         string `json:"jobId"`
		Source        string `json:"source"`
		Status        string `json:"status"`
		Imported      int    `json:"importedCount"`
		Failed        int    `json:"failedCount"`
		FailureReason string `json:"failureReason"`
		FailureDetail string `json:"failureDetail"`
	}
	user := r.Header.Get(controlplane.HeaderClerkUserID)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || user == "" || body.JobID == "" || body.Status == "failed" && body.FailureReason == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid import outcome"})
		return
	}
	s.ImportOutcomes = append(s.ImportOutcomes, controlplane.ImportOutcome{ClerkUserID: user, JobID: body.JobID, Source: body.Source, Status: controlplane.ImportOutcomeStatus(body.Status),
		Imported: body.Imported, Failed: body.Failed, FailureReason: body.FailureReason, FailureDetail: body.FailureDetail})
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleNotifyReplyOutcome records each report that a reply ended, for the
// user the request names, then answers it as a test has it fail or as the
// control plane does before notifying them.
func (s *Store) handleNotifyReplyOutcome(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Status controlplane.ReplyOutcomeStatus `json:"status"`
		Tag    string                          `json:"tag"`
		Device string                          `json:"device"`
	}
	user := r.Header.Get(controlplane.HeaderClerkUserID)
	err := json.NewDecoder(r.Body).Decode(&body)
	s.ReplyOutcomes = append(s.ReplyOutcomes, controlplane.ReplyOutcome{ClerkUserID: user, Status: body.Status, Tag: body.Tag, Device: body.Device})
	if pending := s.ReplyOutcomeFailures; len(pending) > 0 {
		s.ReplyOutcomeFailures = pending[1:]
		w.WriteHeader(pending[0])
		return
	}
	if err != nil || user == "" || body.Tag == "" || body.Status != controlplane.ReplyOutcomeCompleted && body.Status != controlplane.ReplyOutcomeFailed {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "BAD_REQUEST", "error": "invalid reply outcome"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
