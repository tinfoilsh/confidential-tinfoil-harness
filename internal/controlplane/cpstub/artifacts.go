package cpstub

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// Artifact is one artifact a chat's writes named: whose it is, the digest
// it was named at, and once written its sealed card and body, the key it
// was sealed under and when it was drawn. One not yet written has no card.
type Artifact struct {
	Owner   string
	Digest  string
	Card    []byte
	Body    []byte
	KeyID   string
	DrawnAt time.Time
}

// As the control plane does, the stub keeps at most maxArtifactRefs
// artifacts of a chat, a card of at most maxCardBytes, lists
// defaultArtifactPage artifacts a page unless asked for up to
// maxArtifactPage, and names at most maxUnindexed chats to index.
const (
	maxArtifactRefs     = 200
	maxCardBytes        = 4096
	defaultArtifactPage = 50
	maxArtifactPage     = 100
	maxUnindexed        = 100
)

var artifactRef = regexp.MustCompile(`^([0-9a-f]{16}):([0-9a-f]{16})$`)

// namedArtifacts are the artifacts a request names, digest by id, and the
// chat's card.
type namedArtifacts struct {
	refs map[string]string
	card []byte
}

// readArtifactRefs reads the artifacts a request names, "id:digest" each,
// with the chat's card, or nil when it names none; refused says why a
// request that names them is refused.
func readArtifactRefs(r *http.Request) (named *namedArtifacts, refused string) {
	sent, ok := r.Header[controlplane.HeaderArtifactRefs]
	if !ok {
		return nil, ""
	}
	card, err := base64.StdEncoding.DecodeString(r.Header.Get(controlplane.HeaderChatCard))
	if err != nil || len(card) == 0 || len(card) > maxCardBytes {
		return nil, "a chat's artifacts need its card"
	}
	named = &namedArtifacts{refs: map[string]string{}, card: card}
	if sent[0] == "" {
		return named, ""
	}
	for ref := range strings.SplitSeq(sent[0], ",") {
		match := artifactRef.FindStringSubmatch(ref)
		if match == nil {
			return nil, "invalid artifact ref"
		}
		if _, dup := named.refs[match[1]]; dup {
			return nil, "duplicate artifact ref"
		}
		named.refs[match[1]] = match[2]
	}
	if len(named.refs) > maxArtifactRefs {
		return nil, "too many artifact refs"
	}
	return named, ""
}

// nameArtifacts keeps the artifacts a chat's write named at the chat's
// revision and its card, drops the chat's others, and is the ids of those
// still to be written, in order. One named at another digest, or for
// another owner, is to be written again.
func (s *Store) nameArtifacts(owner, chatID string, chat *Blob, artifacts *namedArtifacts) []string {
	kept := s.Artifacts[chatID]
	named := map[string]*Artifact{}
	for id, digest := range artifacts.refs {
		if artifact := kept[id]; artifact != nil && artifact.Digest == digest && artifact.Owner == owner {
			named[id] = artifact
			continue
		}
		named[id] = &Artifact{Owner: owner, Digest: digest}
	}
	s.Artifacts[chatID] = named
	chat.Card, chat.ArtifactRefsETag = artifacts.card, chat.ETag
	return pendingArtifacts(named)
}

func pendingArtifacts(artifacts map[string]*Artifact) []string {
	pending := []string{}
	for id, artifact := range artifacts {
		if artifact.Card == nil {
			pending = append(pending, id)
		}
	}
	slices.Sort(pending)
	return pending
}

func artifactError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"code": code, "error": message})
}

// handleSetChatArtifacts names a chat's artifacts, as its write would,
// while the chat is at the revision the request names.
func (s *Store) handleSetChatArtifacts(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	named, refused := readArtifactRefs(r)
	switch {
	case refused != "":
		artifactError(w, http.StatusBadRequest, "BAD_REQUEST", refused)
		return
	case named == nil:
		artifactError(w, http.StatusBadRequest, "BAD_REQUEST", "the chat's artifacts are required")
		return
	}
	ifMatch := r.Header.Get(controlplane.HeaderIfMatch)
	if ifMatch == "" {
		preconditionRequired(w)
		return
	}
	chat := s.Blobs[Key("chat", id)]
	if chat == nil {
		staleBlob(w, "0")
		return
	}
	if ifMatch != FormatETag(chat.ETag) {
		staleBlob(w, FormatETag(chat.ETag))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"pending_artifacts": s.nameArtifacts(s.owner(r), id, chat, named)})
}

// handlePutArtifact writes an artifact its chat named at the digest the
// request names.
func (s *Store) handlePutArtifact(w http.ResponseWriter, r *http.Request) {
	if s.PutArtifactFailures > 0 {
		s.PutArtifactFailures--
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	artifact := s.Artifacts[r.PathValue("id")][r.PathValue("aid")]
	if artifact == nil || artifact.Owner != s.owner(r) || artifact.Digest != r.Header.Get(controlplane.HeaderArtifactDigest) {
		artifactError(w, http.StatusConflict, controlplane.StatusStaleArtifact, "the artifact changed")
		return
	}
	card, err := base64.StdEncoding.DecodeString(r.Header.Get(controlplane.HeaderArtifactCard))
	body, _ := io.ReadAll(r.Body)
	if err != nil || len(card) == 0 || len(card) > maxCardBytes || len(body) == 0 {
		artifactError(w, http.StatusBadRequest, "BAD_REQUEST", "an artifact needs its card and body")
		return
	}
	drawnAt := time.Now().UTC()
	if at, err := time.Parse(time.RFC3339Nano, r.Header.Get(controlplane.HeaderDrawnAt)); err == nil && at.Before(drawnAt) {
		drawnAt = at.UTC()
	}
	artifact.Card, artifact.Body, artifact.KeyID, artifact.DrawnAt = card, body, r.Header.Get(controlplane.HeaderKeyID), drawnAt
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleGetArtifact reads one written artifact, with its chat's project
// and card.
func (s *Store) handleGetArtifact(w http.ResponseWriter, r *http.Request) {
	chatID := r.PathValue("id")
	chat, artifact := s.Blobs[Key("chat", chatID)], s.Artifacts[chatID][r.PathValue("aid")]
	if chat == nil || artifact == nil || artifact.Card == nil || artifact.Owner != s.owner(r) {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set(controlplane.HeaderKeyID, artifact.KeyID)
	w.Header().Set(controlplane.HeaderArtifactDigest, artifact.Digest)
	w.Header().Set(controlplane.HeaderArtifactCard, base64.StdEncoding.EncodeToString(artifact.Card))
	w.Header().Set(controlplane.HeaderDrawnAt, artifact.DrawnAt.Format(time.RFC3339Nano))
	w.Header().Set(controlplane.HeaderProjectIDSet, "1")
	if chat.ProjectID != nil {
		w.Header().Set(controlplane.HeaderProjectID, *chat.ProjectID)
	}
	if chat.Card != nil {
		w.Header().Set(controlplane.HeaderChatCard, base64.StdEncoding.EncodeToString(chat.Card))
	}
	_, _ = w.Write(artifact.Body)
}

// artifactCursor is the last artifact a page listed, and the project the
// listing was narrowed to.
type artifactCursor struct {
	At      time.Time `json:"at"`
	Chat    string    `json:"chat"`
	ID      string    `json:"id"`
	Project string    `json:"project"`
}

// handleListArtifacts lists the caller's written artifacts, the last drawn
// first, then by chat and id, narrowed to a project's chats when asked,
// with the chats they are in and the chats whose artifacts were not named
// at their revision or are not all written.
func (s *Store) handleListArtifacts(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	owner, project := s.owner(r), query.Get("project_id")
	limit, err := strconv.Atoi(query.Get("limit"))
	if err != nil || limit <= 0 {
		limit = defaultArtifactPage
	}
	limit = min(limit, maxArtifactPage)
	var after *artifactCursor
	if raw := query.Get("cursor"); raw != "" {
		after = &artifactCursor{}
		decoded, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(decoded, after) != nil || after.Project != project {
			artifactError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid cursor")
			return
		}
	}
	inProject := func(chat *Blob) bool {
		return project == "" || chat.ProjectID != nil && *chat.ProjectID == project
	}
	before := func(a, b artifactCursor) bool {
		if !a.At.Equal(b.At) {
			return a.At.After(b.At)
		}
		if a.Chat != b.Chat {
			return a.Chat > b.Chat
		}
		return a.ID > b.ID
	}
	var listed []artifactCursor
	for chatID, artifacts := range s.Artifacts {
		chat := s.Blobs[Key("chat", chatID)]
		if chat == nil || !inProject(chat) {
			continue
		}
		for id, artifact := range artifacts {
			at := artifactCursor{artifact.DrawnAt, chatID, id, project}
			if artifact.Card != nil && artifact.Owner == owner && (after == nil || before(*after, at)) {
				listed = append(listed, at)
			}
		}
	}
	slices.SortFunc(listed, func(a, b artifactCursor) int {
		if before(a, b) {
			return -1
		}
		return 1
	})
	page := controlplane.ArtifactPage{Artifacts: []controlplane.ListedArtifact{}, Chats: []controlplane.ListedArtifactChat{}, Unindexed: []string{}}
	if len(listed) > limit {
		listed = listed[:limit]
		raw, _ := json.Marshal(listed[len(listed)-1])
		page.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	for _, at := range listed {
		artifact := s.Artifacts[at.Chat][at.ID]
		page.Artifacts = append(page.Artifacts, controlplane.ListedArtifact{ChatID: at.Chat, ID: at.ID, Digest: artifact.Digest, KeyID: artifact.KeyID, DrawnAt: artifact.DrawnAt, Card: artifact.Card})
		if !slices.ContainsFunc(page.Chats, func(chat controlplane.ListedArtifactChat) bool { return chat.ID == at.Chat }) {
			chat := s.Blobs[Key("chat", at.Chat)]
			page.Chats = append(page.Chats, controlplane.ListedArtifactChat{ID: at.Chat, ProjectID: chat.ProjectID, Card: chat.Card})
		}
	}
	type unindexed struct {
		id string
		at time.Time
	}
	var stale []unindexed
	for key, chat := range s.Blobs {
		scope, id, _ := strings.Cut(key, "/")
		if scope != "chat" || !inProject(chat) || chat.ArtifactRefsETag == chat.ETag && len(pendingArtifacts(s.Artifacts[id])) == 0 {
			continue
		}
		at := chat.UpdatedAt
		if chat.ActivityAt != nil {
			at = *chat.ActivityAt
		}
		stale = append(stale, unindexed{id, at})
	}
	slices.SortFunc(stale, func(a, b unindexed) int {
		if !a.at.Equal(b.at) {
			return b.at.Compare(a.at)
		}
		return strings.Compare(b.id, a.id)
	})
	for _, chat := range stale[:min(len(stale), maxUnindexed)] {
		page.Unindexed = append(page.Unindexed, chat.id)
	}
	writeJSON(w, http.StatusOK, page)
}
