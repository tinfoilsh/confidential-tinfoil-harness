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

// Version is one version of an artifact a chat's writes named: whose it
// is, the artifact it is a version of, the digest it was named at, and once
// written its sealed card and body, the key it was sealed under and when it
// was drawn. One not yet written has no card.
type Version struct {
	Owner      string
	ArtifactID string
	Digest     string
	Card       []byte
	Body       []byte
	KeyID      string
	DrawnAt    time.Time
}

// As the control plane does, the stub keeps at most maxArtifactRefs
// versions of a chat, a card of at most maxCardBytes, lists
// defaultArtifactPage artifacts a page unless asked for up to
// maxArtifactPage, and names at most maxUnindexed chats to index.
const (
	maxArtifactRefs     = 200
	maxCardBytes        = 4096
	defaultArtifactPage = 50
	maxArtifactPage     = 100
	maxUnindexed        = 100
)

var (
	artifactRef = regexp.MustCompile(`^([0-9a-f]{16}):([0-9a-f]{16}):([0-9a-f]{16})$`)
	artifactID  = regexp.MustCompile(`^[0-9a-f]{16}$`)
)

// namedVersion is a version a request names: the artifact it is a version
// of, and its digest.
type namedVersion struct{ artifact, digest string }

// namedArtifacts are the versions a request names, by id, and the chat's
// card.
type namedArtifacts struct {
	refs map[string]namedVersion
	card []byte
}

// readArtifactRefs reads the versions a request names,
// "version:artifact:digest" each, with the chat's card, or nil when it
// names none; refused says why a request that names them is refused.
func readArtifactRefs(r *http.Request) (named *namedArtifacts, refused string) {
	sent, ok := r.Header[controlplane.HeaderArtifactRefs]
	if !ok {
		return nil, ""
	}
	card, err := base64.StdEncoding.DecodeString(r.Header.Get(controlplane.HeaderChatCard))
	if err != nil || len(card) == 0 || len(card) > maxCardBytes {
		return nil, "a chat's artifacts need its card"
	}
	named = &namedArtifacts{refs: map[string]namedVersion{}, card: card}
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
		named.refs[match[1]] = namedVersion{match[2], match[3]}
	}
	if len(named.refs) > maxArtifactRefs {
		return nil, "too many artifact refs"
	}
	return named, ""
}

// nameArtifacts keeps the versions a chat's write named at the chat's
// revision and its card, drops the chat's others, and is the ids of those
// still to be written, in order. One named at another digest or artifact,
// or for another owner, is to be written again.
func (s *Store) nameArtifacts(owner, chatID string, chat *Blob, artifacts *namedArtifacts) []string {
	kept := s.Versions[chatID]
	named := map[string]*Version{}
	for id, ref := range artifacts.refs {
		if version := kept[id]; version != nil && version.Digest == ref.digest && version.ArtifactID == ref.artifact && version.Owner == owner {
			named[id] = version
			continue
		}
		named[id] = &Version{Owner: owner, ArtifactID: ref.artifact, Digest: ref.digest}
	}
	s.Versions[chatID] = named
	chat.Card, chat.ArtifactRefsETag = artifacts.card, chat.ETag
	return pendingVersions(named)
}

func pendingVersions(versions map[string]*Version) []string {
	pending := []string{}
	for id, version := range versions {
		if version.Card == nil {
			pending = append(pending, id)
		}
	}
	slices.Sort(pending)
	return pending
}

func artifactError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"code": code, "error": message})
}

// handleSetChatArtifacts names a chat's versions, as its write would, while
// the chat is at the revision the request names.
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

// handlePutArtifact writes a version its chat named at the digest the
// request names.
func (s *Store) handlePutArtifact(w http.ResponseWriter, r *http.Request) {
	if s.PutArtifactFailures > 0 {
		s.PutArtifactFailures--
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	version := s.Versions[r.PathValue("id")][r.PathValue("vid")]
	if version == nil || version.Owner != s.owner(r) || version.Digest != r.Header.Get(controlplane.HeaderArtifactDigest) {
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
	version.Card, version.Body, version.KeyID, version.DrawnAt = card, body, r.Header.Get(controlplane.HeaderKeyID), drawnAt
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// writtenVersion is a written version and where it is.
type writtenVersion struct {
	chat, id string
	*Version
}

// later is whether a is a later version than b, as an artifact's latest is
// chosen and the list is ordered.
func later(a, b writtenVersion) bool {
	if !a.DrawnAt.Equal(b.DrawnAt) {
		return a.DrawnAt.After(b.DrawnAt)
	}
	if a.chat != b.chat {
		return a.chat > b.chat
	}
	return a.id > b.id
}

// latestVersions is the latest written version of each of owner's
// artifacts, by artifact id, among the chats the store holds.
func (s *Store) latestVersions(owner string) map[string]writtenVersion {
	latest := map[string]writtenVersion{}
	for chatID, versions := range s.Versions {
		if s.Blobs[Key("chat", chatID)] == nil {
			continue
		}
		for id, version := range versions {
			if version.Card == nil || version.Owner != owner {
				continue
			}
			written := writtenVersion{chatID, id, version}
			if held, ok := latest[version.ArtifactID]; !ok || later(written, held) {
				latest[version.ArtifactID] = written
			}
		}
	}
	return latest
}

func (v writtenVersion) listed() controlplane.ArtifactVersion {
	return controlplane.ArtifactVersion{ArtifactID: v.ArtifactID, ChatID: v.chat, ID: v.id, Digest: v.Digest, KeyID: v.KeyID, DrawnAt: v.DrawnAt, Card: v.Card}
}

func (s *Store) artifactChat(id string) controlplane.ArtifactChat {
	chat := s.Blobs[Key("chat", id)]
	return controlplane.ArtifactChat{ID: id, ProjectID: chat.ProjectID, Card: chat.Card}
}

// handleGetArtifact reads an artifact's latest version, with its body and
// its chat.
func (s *Store) handleGetArtifact(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("aid")
	if !artifactID.MatchString(id) {
		artifactError(w, http.StatusBadRequest, "BAD_REQUEST", "invalid artifact id")
		return
	}
	latest, ok := s.latestVersions(s.owner(r))[id]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, controlplane.StoredArtifact{ArtifactVersion: latest.listed(), Body: latest.Body, Chat: s.artifactChat(latest.chat)})
}

// artifactCursor is the last artifact a page listed, and the project the
// listing was narrowed to.
type artifactCursor struct {
	At      time.Time `json:"at"`
	ID      string    `json:"id"`
	Project string    `json:"project"`
}

// handleListArtifacts lists the caller's artifacts as their latest
// versions, the last drawn first, then by artifact id, narrowed to those
// with a version in a project's chats when asked, with the chats of those
// versions and the chats whose versions were not named at their revision
// or are not all written.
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
	inProjectChats := map[string]bool{}
	for chatID, versions := range s.Versions {
		chat := s.Blobs[Key("chat", chatID)]
		if chat == nil || !inProject(chat) {
			continue
		}
		for _, version := range versions {
			if version.Card != nil && version.Owner == owner {
				inProjectChats[version.ArtifactID] = true
			}
		}
	}
	before := func(a, b controlplane.ArtifactVersion) bool {
		if !a.DrawnAt.Equal(b.DrawnAt) {
			return a.DrawnAt.After(b.DrawnAt)
		}
		return a.ArtifactID > b.ArtifactID
	}
	var listed []controlplane.ArtifactVersion
	for id, latest := range s.latestVersions(owner) {
		item := latest.listed()
		if inProjectChats[id] && (after == nil || before(controlplane.ArtifactVersion{ArtifactID: after.ID, DrawnAt: after.At}, item)) {
			listed = append(listed, item)
		}
	}
	slices.SortFunc(listed, func(a, b controlplane.ArtifactVersion) int {
		if before(a, b) {
			return -1
		}
		return 1
	})
	page := controlplane.ArtifactPage{Artifacts: []controlplane.ArtifactVersion{}, Chats: []controlplane.ArtifactChat{}, Unindexed: []string{}}
	if len(listed) > limit {
		listed = listed[:limit]
		last := listed[len(listed)-1]
		raw, _ := json.Marshal(artifactCursor{last.DrawnAt, last.ArtifactID, project})
		page.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	page.Artifacts = append(page.Artifacts, listed...)
	for _, item := range listed {
		if !slices.ContainsFunc(page.Chats, func(chat controlplane.ArtifactChat) bool { return chat.ID == item.ChatID }) {
			page.Chats = append(page.Chats, s.artifactChat(item.ChatID))
		}
	}
	type unindexed struct {
		id string
		at time.Time
	}
	var stale []unindexed
	for key, chat := range s.Blobs {
		scope, id, _ := strings.Cut(key, "/")
		if scope != "chat" || !inProject(chat) || s.indexed(id, chat) {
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

// indexed is whether a chat's versions were named at its revision and are
// all written.
func (s *Store) indexed(id string, chat *Blob) bool {
	return chat.ArtifactRefsETag == chat.ETag && len(pendingVersions(s.Versions[id])) == 0
}

// handleChatArtifacts reads a chat's versions, the latest written version
// of each artifact they are versions of, and those versions' chats.
func (s *Store) handleChatArtifacts(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	chat := s.Blobs[Key("chat", id)]
	if chat == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	owner := s.owner(r)
	out := controlplane.ChatArtifacts{Versions: []controlplane.ChatVersion{}, Latest: []controlplane.ArtifactVersion{}, Chats: []controlplane.ArtifactChat{}, Indexed: s.indexed(id, chat)}
	latest, artifacts := s.latestVersions(owner), map[string]bool{}
	for versionID, version := range s.Versions[id] {
		if version.Owner != owner {
			continue
		}
		out.Versions = append(out.Versions, controlplane.ChatVersion{ID: versionID, ArtifactID: version.ArtifactID, Card: version.Card})
		if held, ok := latest[version.ArtifactID]; ok && !artifacts[version.ArtifactID] {
			artifacts[version.ArtifactID] = true
			out.Latest = append(out.Latest, held.listed())
			if !slices.ContainsFunc(out.Chats, func(chat controlplane.ArtifactChat) bool { return chat.ID == held.chat }) {
				out.Chats = append(out.Chats, s.artifactChat(held.chat))
			}
		}
	}
	slices.SortFunc(out.Versions, func(a, b controlplane.ChatVersion) int { return strings.Compare(a.ID, b.ID) })
	writeJSON(w, http.StatusOK, out)
}
