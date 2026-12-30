package store

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
	"golang.org/x/sync/errgroup"
)

// Artifacts live apart from the chats that drew them. Each reply that drew
// one is a version of it, kept by the control plane beside the reply's
// chat: a version that revises no artifact makes a new one, named after
// the version, and one whose arguments name an artifact, from its chat or
// another, is that artifact's latest version once written. An artifact is
// gone once no chat holds a version of it.
//
// Every write of a chat names its versions to the control plane, each by
// an id, the artifact it is a version of and a digest of its content, MACs
// under a key derived from the content key. The control plane drops the
// chat's versions it no longer names and answers with those it does not
// hold at their digest, which are written next: a card, what a list shows
// of the version, and a body, the arguments it was drawn with, each
// sealed. The chat's sealed card, its title, goes with every write of the
// chat. Listing artifacts, opening one and following one to its latest
// version read no chat.
//
// A chat whose versions the control plane does not hold at the chat's
// revision, written before they were kept or after a write of them
// failed, is opened and indexed when a listing or a look at the chat's
// artifacts finds it.

const (
	// artifactPage is the most artifacts a listing names.
	artifactPage = 50
	// maxArtifactRefs is the most versions the control plane keeps of a
	// chat; one that shows more keeps its newest.
	maxArtifactRefs = 200
	// maxCardTitle bounds a card's title, in runes, which keeps a card
	// within the size the control plane accepts.
	maxCardTitle = 300
	// artifactMACLength is how many hex digits of a MAC name a version, an
	// artifact or a version's content.
	artifactMACLength = 16
	// artifactIndexBudget is how long a listing starts batches of chats to
	// index before it answers; a batch started runs to its end.
	artifactIndexBudget = 2 * time.Second
	// artifactIndexBatch is how many chats a listing opens to index at once.
	artifactIndexBatch = 2 * pullConcurrency
	// artifactWrites bounds the versions of a chat written at once.
	artifactWrites = 4
	// maxArtifactSearchPages bounds the pages of artifacts a search reads,
	// newest first.
	maxArtifactSearchPages = 10
)

// The labels a version's MACs are taken under, so its id and its digest
// never collide.
const (
	artifactVersionLabel = "artifact-version"
	artifactDigestLabel  = "artifact-digest"
)

// chatCard is what a list shows of a chat.
type chatCard struct {
	Title string `json:"title"`
}

// artifactCard is what a list shows of a version.
type artifactCard struct {
	MessageID    string `json:"messageId"`
	ToolCallID   string `json:"toolCallId"`
	Title        string `json:"title"`
	SourceType   string `json:"sourceType"`
	CreatedAt    string `json:"createdAt"`
	AttachmentID string `json:"attachmentId,omitempty"`
}

// artifactBody is what a version is drawn from.
type artifactBody struct {
	MessageID  string `json:"messageId"`
	ToolCallID string `json:"toolCallId"`
	Arguments  string `json:"arguments"`
}

// keptVersion is a version as the control plane keeps it, unsealed.
type keptVersion struct {
	artifact, digest string
	// drawnAt orders an artifact's versions; nil when the reply's time
	// cannot be read.
	drawnAt *time.Time
	card    artifactCard
	body    artifactBody
}

// chatArtifacts are what a write of a chat tells the control plane of its
// versions: its sealed card, each version as "version:artifact:digest",
// and those versions by id.
type chatArtifacts struct {
	card     []byte
	refs     []string
	versions map[string]keptVersion
}

// artifactsOf are the versions a chat's row shows. A chat this harness
// cannot read shows none, and one waiting for its generated title is
// listed untitled, as clients show it.
func artifactsOf(key auth.ContentKey, owner string, row *domain.StoredRow) (*chatArtifacts, error) {
	defer clear(key[:])
	title, drawn := "", []domain.DrawnArtifact(nil)
	if t, err := domain.ReadThread(row.ID, row.Data); err == nil {
		drawn = t.ListedArtifacts()
		if t.TitleState != "placeholder" {
			title = t.Title
		}
	}
	return indexArtifacts(key, owner, row.ID, title, drawn)
}

// indexArtifacts names a chat's versions, newest first. One whose reply or
// call has an id longer than a stored id can be is left out.
func indexArtifacts(key auth.ContentKey, owner, chatID, title string, drawn []domain.DrawnArtifact) (*chatArtifacts, error) {
	defer clear(key[:])
	macKey, err := seal.DeriveArtifactIndexKey(key[:])
	if err != nil {
		return nil, err
	}
	defer seal.Zero(macKey)
	card, err := sealRecordPart(key, owner, seal.ScopeChatCard, chatID, chatCard{clipTitle(title)})
	if err != nil {
		return nil, err
	}
	out := &chatArtifacts{card: card, refs: []string{}, versions: map[string]keptVersion{}}
	for i := len(drawn) - 1; i >= 0 && len(out.refs) < maxArtifactRefs; i-- {
		a := drawn[i]
		if len(a.MessageID) > maxResourceID || len(a.ToolCallID) > maxResourceID {
			continue
		}
		id := artifactMAC(macKey, artifactVersionLabel, chatID, a.MessageID, a.ToolCallID)
		if _, seen := out.versions[id]; seen {
			continue
		}
		digested := []string{a.MessageID, a.ToolCallID, a.CreatedAt, a.Arguments}
		if a.AttachmentID != "" {
			digested = append(digested, a.AttachmentID)
		}
		kept := keptVersion{
			artifact: cmp.Or(a.Revises, id),
			digest:   artifactMAC(macKey, artifactDigestLabel, digested...),
			card:     artifactCard{MessageID: a.MessageID, ToolCallID: a.ToolCallID, Title: clipTitle(a.Title), SourceType: a.SourceType, CreatedAt: a.CreatedAt, AttachmentID: a.AttachmentID},
			body:     artifactBody{MessageID: a.MessageID, ToolCallID: a.ToolCallID, Arguments: a.Arguments},
		}
		if drawnAt, err := time.Parse(time.RFC3339Nano, a.CreatedAt); err == nil {
			kept.drawnAt = &drawnAt
		}
		out.versions[id] = kept
		out.refs = append(out.refs, controlplane.ArtifactRef(id, kept.artifact, kept.digest))
	}
	return out, nil
}

// artifactMAC is the hex MAC of parts under label, cut to the length the
// control plane names versions and artifacts by.
func artifactMAC(key []byte, label string, parts ...string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write(api.Raw(append([]string{label}, parts...)))
	return hex.EncodeToString(mac.Sum(nil))[:artifactMACLength]
}

// DrawnArtifactID is the artifact a reply of a chat drew in a call: the one
// its arguments revise, or the one it made, named after its version.
func DrawnArtifactID(key auth.ContentKey, chatID, messageID, toolCallID, arguments string) (string, error) {
	return drawnArtifactID(key, chatID, messageID, toolCallID, arguments)
}

// drawnArtifactID is the artifact a reply of a chat drew in a call: the one
// its arguments revise, or the one it made, named after its version.
func drawnArtifactID(key auth.ContentKey, chatID, messageID, toolCallID, arguments string) (string, error) {
	defer clear(key[:])
	if revised := domain.RevisedArtifact(arguments); revised != "" {
		return revised, nil
	}
	macKey, err := seal.DeriveArtifactIndexKey(key[:])
	if err != nil {
		return "", err
	}
	defer seal.Zero(macKey)
	return artifactMAC(macKey, artifactVersionLabel, chatID, messageID, toolCallID), nil
}

func clipTitle(title string) string {
	if utf8.RuneCountInString(title) <= maxCardTitle {
		return title
	}
	return string([]rune(title)[:maxCardTitle])
}

// versionAADID is the id a version's card and body are sealed under.
func versionAADID(chatID, versionID string) string { return chatID + "/" + versionID }

func sealRecordPart(key auth.ContentKey, owner string, scope seal.Scope, id string, part any) ([]byte, error) {
	defer clear(key[:])
	plaintext := api.Raw(part)
	defer seal.Zero(plaintext)
	return seal.Encrypt(key[:], plaintext, seal.AAD{KeyIDHex: keyID(key), Scope: scope, ID: id, ClerkUserID: owner})
}

func openRecordPart(key auth.ContentKey, owner string, scope seal.Scope, id string, sealed []byte, part any) error {
	defer clear(key[:])
	opened, err := seal.DecryptV2(sealed, []seal.Key{{Bytes: key[:], KeyIDHex: keyID(key)}}, seal.AAD{Scope: scope, ID: id, ClerkUserID: owner})
	if err != nil {
		return err
	}
	defer seal.Zero(opened.Plaintext)
	return json.Unmarshal(opened.Plaintext, part)
}

// writeArtifacts writes the versions of a chat the control plane named as
// pending, a few at a time. One the chat no longer names as written here
// is let go: a later write of the chat names it.
func writeArtifacts(ctx context.Context, cp *controlplane.Client, p *auth.Principal, key auth.ContentKey, chatID string, artifacts *chatArtifacts, pending []string) error {
	defer clear(key[:])
	owner, kid := p.Account(), keyID(key)
	var group errgroup.Group
	group.SetLimit(artifactWrites)
	for _, id := range pending {
		version, ok := artifacts.versions[id]
		if !ok {
			continue
		}
		group.Go(func() error {
			card, err := sealRecordPart(key, owner, seal.ScopeArtifactCard, versionAADID(chatID, id), version.card)
			if err != nil {
				return err
			}
			body, err := sealRecordPart(key, owner, seal.ScopeArtifact, versionAADID(chatID, id), version.body)
			if err != nil {
				return err
			}
			err = cp.PutArtifact(ctx, controlplane.PutArtifactRequest{Caller: CallerOf(p), ChatID: chatID, VersionID: id, KeyIDHex: kid, Digest: version.digest, Card: card, Body: body, DrawnAt: version.drawnAt})
			if controlplane.IsCode(err, controlplane.StatusStaleArtifact) {
				return nil
			}
			return err
		})
	}
	return group.Wait()
}

// artifactOpener opens the cards the control plane lists under one key:
// each chat's once.
type artifactOpener struct {
	key   auth.ContentKey
	owner string
	chats map[string]listedChat
}

// listedChat is a chat as the artifacts list shows it.
type listedChat struct {
	title   string
	project *string
}

func newArtifactOpener(key auth.ContentKey, owner string, chats []controlplane.ArtifactChat) *artifactOpener {
	o := &artifactOpener{key: key, owner: owner, chats: make(map[string]listedChat, len(chats))}
	for _, chat := range chats {
		o.chats[chat.ID] = o.chat(chat)
	}
	return o
}

// chat is how a list shows a chat; one whose card this key cannot open is
// listed untitled.
func (o *artifactOpener) chat(chat controlplane.ArtifactChat) listedChat {
	var card chatCard
	if len(chat.Card) > 0 {
		_ = openRecordPart(o.key, o.owner, seal.ScopeChatCard, chat.ID, chat.Card, &card)
	}
	return listedChat{card.Title, chat.ProjectID}
}

// version opens a listed version of an artifact, and is whether this key
// opens it.
func (o *artifactOpener) version(listed controlplane.ArtifactVersion) (domain.Artifact, bool) {
	var card artifactCard
	if openRecordPart(o.key, o.owner, seal.ScopeArtifactCard, versionAADID(listed.ChatID, listed.ID), listed.Card, &card) != nil {
		return domain.Artifact{}, false
	}
	chat := o.chats[listed.ChatID]
	return domain.Artifact{ArtifactID: listed.ArtifactID, ThreadID: listed.ChatID, ThreadTitle: chat.title, ProjectID: chat.project, MessageID: card.MessageID, ToolCallID: card.ToolCallID, Title: card.Title, SourceType: card.SourceType, CreatedAt: card.CreatedAt, AttachmentID: card.AttachmentID}, true
}

func (o *artifactOpener) close() { clear(o.key[:]) }

// ArtifactPage is a page of a caller's artifacts, each as its latest
// version, the last changed first.
type ArtifactPage struct {
	Artifacts  []domain.Artifact
	NextCursor string
	// Indexing is whether chats remain to be indexed after a listing
	// indexed some, which a listing again from the start shows. A listing
	// that could index none says no, so a client does not list again for
	// nothing.
	Indexing bool
}

// Artifacts is one page of a user's artifacts, or of those with a version
// in a project's chats. The chats the control plane names as not indexed
// are indexed first, for as long as artifactIndexBudget allows.
func (s *Store) Artifacts(ctx context.Context, p *auth.Principal, key auth.ContentKey, projectID, cursor string) (ArtifactPage, error) {
	defer clear(key[:])
	page, err := s.Controlplane.ListArtifacts(ctx, CallerOf(p), projectID, cursor, artifactPage)
	if err != nil {
		return ArtifactPage{}, FromControlplane(err)
	}
	indexing := false
	if len(page.Unindexed) > 0 {
		indexed, err := s.indexChats(ctx, p, key, page.Unindexed)
		if err != nil {
			return ArtifactPage{}, err
		}
		if indexed > 0 {
			if page, err = s.Controlplane.ListArtifacts(ctx, CallerOf(p), projectID, cursor, artifactPage); err != nil {
				return ArtifactPage{}, FromControlplane(err)
			}
			indexing = len(page.Unindexed) > 0
		}
	}
	opener := newArtifactOpener(key, p.Account(), page.Chats)
	defer opener.close()
	artifacts := make([]domain.Artifact, 0, len(page.Artifacts))
	for _, listed := range page.Artifacts {
		// An artifact whose card this key cannot open is left out, as a chat
		// it cannot open is.
		if artifact, ok := opener.version(listed); ok {
			artifacts = append(artifacts, artifact)
		}
	}
	return ArtifactPage{Artifacts: artifacts, NextCursor: page.NextCursor, Indexing: indexing}, nil
}

// FindArtifacts are the user's artifacts, newest first, whose title or
// chat's title holds every word of query, or all of them for an empty
// query, at most limit, among the newest the control plane lists within
// maxArtifactSearchPages pages. The chats the control plane names as not
// indexed are indexed first, as a listing indexes them.
func (s *Store) FindArtifacts(ctx context.Context, p *auth.Principal, key auth.ContentKey, query string, limit int) ([]domain.Artifact, error) {
	defer clear(key[:])
	words := strings.Fields(strings.ToLower(query))
	found := []domain.Artifact{}
	cursor := ""
	for pages := range maxArtifactSearchPages {
		page, err := s.Controlplane.ListArtifacts(ctx, CallerOf(p), "", cursor, 0)
		if err != nil {
			return nil, FromControlplane(err)
		}
		if pages == 0 && len(page.Unindexed) > 0 {
			indexed, err := s.indexChats(ctx, p, key, page.Unindexed)
			if err != nil {
				return nil, err
			}
			if indexed > 0 {
				if page, err = s.Controlplane.ListArtifacts(ctx, CallerOf(p), "", cursor, 0); err != nil {
					return nil, FromControlplane(err)
				}
			}
		}
		opener := newArtifactOpener(key, p.Account(), page.Chats)
		for _, listed := range page.Artifacts {
			artifact, ok := opener.version(listed)
			// A file is no artifact a reply revises, so a search leaves it out.
			if !ok || artifact.SourceType == domain.FileArtifact {
				continue
			}
			text := strings.ToLower(artifact.Title + "\n" + artifact.ThreadTitle)
			if !matchesAll(text, words) {
				continue
			}
			if found = append(found, artifact); len(found) == limit {
				opener.close()
				return found, nil
			}
		}
		opener.close()
		if page.NextCursor == "" || page.NextCursor == cursor {
			break
		}
		cursor = page.NextCursor
	}
	return found, nil
}

func matchesAll(text string, words []string) bool {
	for _, word := range words {
		if !strings.Contains(text, word) {
			return false
		}
	}
	return true
}

// indexChats indexes the chats a listing named as not indexed, a batch at
// a time while artifactIndexBudget lasts, and is how many it indexed. A
// chat the control plane could not serve in time is left for the next
// listing.
func (s *Store) indexChats(ctx context.Context, p *auth.Principal, key auth.ContentKey, ids []string) (int, error) {
	defer clear(key[:])
	started, indexed := time.Now(), 0
	for start := 0; start < len(ids) && time.Since(started) < artifactIndexBudget; start += artifactIndexBatch {
		rows, failed, err := s.Rows.Pull(ctx, p, key, "chat", ids[start:min(len(ids), start+artifactIndexBatch)])
		if err != nil {
			return indexed, err
		}
		var done atomic.Int64
		var group errgroup.Group
		group.SetLimit(pullConcurrency)
		for i := range rows {
			row := &rows[i]
			group.Go(func() error {
				var artifacts *chatArtifacts
				// A row that makes reading it panic is left unindexed.
				err := api.Recovered("artifact index", func() (err error) {
					artifacts, err = artifactsOf(key, p.Account(), row)
					return err
				})
				seal.Zero(row.Data)
				if err == nil && s.indexChat(ctx, p, key, row.ID, row.ETag, artifacts) == nil {
					done.Add(1)
				}
				return nil
			})
		}
		for id, failure := range failed {
			if errors.Is(failure, ErrRowNotFetched) {
				continue
			}
			group.Go(func() error {
				if s.indexUnreadable(ctx, p, key, id) == nil {
					done.Add(1)
				}
				return nil
			})
		}
		_ = group.Wait()
		indexed += int(done.Load())
	}
	return indexed, nil
}

// indexUnreadable indexes a chat this key cannot open as showing no
// artifacts, at its current revision, so listings stop naming it until a
// write changes it.
func (s *Store) indexUnreadable(ctx context.Context, p *auth.Principal, key auth.ContentKey, id string) error {
	defer clear(key[:])
	meta, err := s.Controlplane.HeadBlob(ctx, "chat", id, CallerOf(p))
	if err != nil {
		return err
	}
	artifacts, err := indexArtifacts(key, p.Account(), id, "", nil)
	if err != nil {
		return err
	}
	return s.indexChat(ctx, p, key, id, meta.ETag, artifacts)
}

// indexChat names a chat's versions at its revision etag, as its write
// would have, and writes those the control plane does not hold. A chat
// written since is left to that write.
func (s *Store) indexChat(ctx context.Context, p *auth.Principal, key auth.ContentKey, id, etag string, artifacts *chatArtifacts) error {
	defer clear(key[:])
	pending, err := s.Controlplane.SetChatArtifacts(ctx, controlplane.ChatArtifactsRequest{Caller: CallerOf(p), ChatID: id, ETag: etag, KeyIDHex: keyID(key), Refs: artifacts.refs, ChatCard: artifacts.card})
	if err != nil {
		return FromControlplane(err)
	}
	return writeArtifacts(ctx, s.Controlplane, p, key, id, artifacts, pending)
}

// Artifact is an artifact's latest version, with the arguments it was
// drawn with. One the user holds no version of is not found.
func (s *Store) Artifact(ctx context.Context, p *auth.Principal, key auth.ContentKey, artifactID string) (domain.Artifact, string, error) {
	defer clear(key[:])
	stored, err := s.Controlplane.GetArtifact(ctx, CallerOf(p), artifactID)
	if err != nil {
		var cpe *controlplane.Error
		if errors.As(err, &cpe) && cpe.StatusCode == http.StatusNotFound {
			return domain.Artifact{}, "", errArtifactNotFound
		}
		return domain.Artifact{}, "", FromControlplane(err)
	}
	opener := newArtifactOpener(key, p.Account(), []controlplane.ArtifactChat{stored.Chat})
	defer opener.close()
	artifact, ok := opener.version(stored.ArtifactVersion)
	var body artifactBody
	if !ok || openRecordPart(key, p.Account(), seal.ScopeArtifact, versionAADID(stored.ChatID, stored.ID), stored.Body, &body) != nil {
		return domain.Artifact{}, "", api.Err(409, "KEY_MISMATCH", "The artifact uses another content key")
	}
	return artifact, body.Arguments, nil
}

var errArtifactNotFound = api.Err(404, "THREAD_NOT_FOUND", "The artifact was not found")

// ArtifactExists is whether the user holds a version of an artifact.
func (s *Store) ArtifactExists(ctx context.Context, p *auth.Principal, artifactID string) (bool, error) {
	_, err := s.Controlplane.GetArtifact(ctx, CallerOf(p), artifactID)
	var cpe *controlplane.Error
	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &cpe) && cpe.StatusCode == http.StatusNotFound:
		return false, nil
	}
	return false, FromControlplane(err)
}

// DrawnArtifact is the version a reply of a stored chat drew in a call,
// read from the chat, with the artifact it is a version of.
func (s *Store) DrawnArtifact(ctx context.Context, p *auth.Principal, key auth.ContentKey, chatID, messageID, toolCallID string) (domain.Artifact, string, error) {
	defer clear(key[:])
	row, err := s.LoadThread(ctx, p, key, chatID)
	if err != nil {
		return domain.Artifact{}, "", err
	}
	artifact, arguments, found := row.Artifact(messageID, toolCallID)
	if !found {
		return domain.Artifact{}, "", errArtifactNotFound
	}
	if artifact.ArtifactID, err = drawnArtifactID(key, chatID, messageID, toolCallID, arguments); err != nil {
		return domain.Artifact{}, "", err
	}
	return artifact, arguments, nil
}

// ChatArtifact is a version a stored chat holds: the reply and call that
// drew it, the artifact it is a version of, and that artifact's latest
// version when another version is.
type ChatArtifact struct {
	MessageID  string           `json:"messageId"`
	ToolCallID string           `json:"toolCallId"`
	ArtifactID string           `json:"artifactId"`
	Latest     *domain.Artifact `json:"latest,omitempty"`
}

// ChatArtifacts are the versions a stored chat holds, in the order the
// control plane names them. A chat it does not hold at its revision is
// indexed first.
func (s *Store) ChatArtifacts(ctx context.Context, p *auth.Principal, key auth.ContentKey, chatID string) ([]ChatArtifact, error) {
	defer clear(key[:])
	held, err := s.chatArtifacts(ctx, p, chatID)
	if err != nil {
		return nil, err
	}
	if !held.Indexed {
		if _, err := s.indexChats(ctx, p, key, []string{chatID}); err != nil {
			return nil, err
		}
		if held, err = s.chatArtifacts(ctx, p, chatID); err != nil {
			return nil, err
		}
	}
	opener := newArtifactOpener(key, p.Account(), held.Chats)
	defer opener.close()
	latest := make(map[string]controlplane.ArtifactVersion, len(held.Latest))
	for _, version := range held.Latest {
		latest[version.ArtifactID] = version
	}
	out := []ChatArtifact{}
	for _, version := range held.Versions {
		var card artifactCard
		if len(version.Card) == 0 || openRecordPart(key, p.Account(), seal.ScopeArtifactCard, versionAADID(chatID, version.ID), version.Card, &card) != nil {
			continue
		}
		drawn := ChatArtifact{MessageID: card.MessageID, ToolCallID: card.ToolCallID, ArtifactID: version.ArtifactID}
		if newer, ok := latest[version.ArtifactID]; ok && (newer.ChatID != chatID || newer.ID != version.ID) {
			if artifact, ok := opener.version(newer); ok {
				drawn.Latest = &artifact
			}
		}
		out = append(out, drawn)
	}
	return out, nil
}

func (s *Store) chatArtifacts(ctx context.Context, p *auth.Principal, chatID string) (*controlplane.ChatArtifacts, error) {
	held, err := s.Controlplane.ChatArtifacts(ctx, CallerOf(p), chatID)
	if err != nil {
		var cpe *controlplane.Error
		if errors.As(err, &cpe) && cpe.StatusCode == http.StatusNotFound {
			return nil, api.Err(404, "THREAD_NOT_FOUND", "The chat was not found")
		}
		return nil, FromControlplane(err)
	}
	return held, nil
}

// RunArtifacts are the artifacts a run of a stored chat draws and reads, as
// its caller holds them.
type RunArtifacts struct {
	store  *Store
	p      *auth.Principal
	key    auth.ContentKey
	chatID string
}

// RunArtifacts binds a run of a stored chat to its caller's artifacts.
func (s *Store) RunArtifacts(p *auth.Principal, key auth.ContentKey, chatID string) *RunArtifacts {
	return &RunArtifacts{store: s, p: p, key: key, chatID: chatID}
}

// Drawn is the artifact a reply of the run's chat draws in a call.
func (a *RunArtifacts) Drawn(messageID, toolCallID, arguments string) (string, error) {
	return drawnArtifactID(a.key, a.chatID, messageID, toolCallID, arguments)
}

// Exists is whether the caller holds a version of an artifact.
func (a *RunArtifacts) Exists(ctx context.Context, artifactID string) (bool, error) {
	return a.store.ArtifactExists(ctx, a.p, artifactID)
}

// Find are the caller's artifacts a search finds, at most limit. A run's
// grant covers its own chat alone, so the search indexes the caller's other
// chats as their artifacts list would, under the caller's own authority: it
// reads them only to write their artifacts' cards, and none of their text
// reaches the run.
func (a *RunArtifacts) Find(ctx context.Context, query string, limit int) ([]domain.Artifact, error) {
	caller := *a.p
	caller.Grant = nil
	return a.store.FindArtifacts(ctx, &caller, a.key, query, limit)
}

// Read is an artifact's latest version and its arguments.
func (a *RunArtifacts) Read(ctx context.Context, artifactID string) (domain.Artifact, string, error) {
	return a.store.Artifact(ctx, a.p, a.key, artifactID)
}

// Changed are the artifacts the run's chat drew whose latest version is in
// another chat, by artifact id, each as that version. A chat the control
// plane holds no versions of yet has none.
func (a *RunArtifacts) Changed(ctx context.Context) (map[string]domain.Artifact, error) {
	held, err := a.store.chatArtifacts(ctx, a.p, a.chatID)
	if err != nil {
		if api.AsError(err).HTTP == http.StatusNotFound {
			return map[string]domain.Artifact{}, nil
		}
		return nil, err
	}
	opener := newArtifactOpener(a.key, a.p.Account(), held.Chats)
	defer opener.close()
	changed := map[string]domain.Artifact{}
	for _, latest := range held.Latest {
		if latest.ChatID == a.chatID {
			continue
		}
		if artifact, ok := opener.version(latest); ok {
			changed[latest.ArtifactID] = artifact
		}
	}
	return changed, nil
}
