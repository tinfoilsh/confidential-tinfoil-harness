package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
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

// The control plane keeps each artifact a chat shows beside the chat, so
// a listing opens no chat and an artifact opens without its chat. Every
// write of a chat names the artifacts it shows, each by an id and a
// digest of its content, both MACs under a key derived from the content
// key; the control plane drops the chat's artifacts it no longer names
// and answers with those it does not hold at their digest, which are
// written next: a card, what the list shows of the artifact, and a body,
// the arguments it was drawn with, each sealed. The chat's sealed card,
// its title, goes with every write of the chat.
//
// A chat whose artifacts the control plane does not hold at the chat's
// revision, written before they were kept or after a write of them
// failed, is opened and indexed when a listing finds it.

const (
	// artifactPage is the most artifacts a listing names.
	artifactPage = 50
	// maxArtifactRefs is the most artifacts the control plane keeps of a
	// chat; one that shows more keeps its newest.
	maxArtifactRefs = 200
	// maxCardTitle bounds a card's title, in runes, which keeps a card
	// within the size the control plane accepts.
	maxCardTitle = 300
	// artifactMACLength is how many hex digits of an artifact's MAC name
	// it and its content.
	artifactMACLength = 16
	// artifactIndexBudget is how long a listing starts batches of chats to
	// index before it answers; a batch started runs to its end.
	artifactIndexBudget = 2 * time.Second
	// artifactIndexBatch is how many chats a listing opens to index at once.
	artifactIndexBatch = 2 * pullConcurrency
	// artifactWrites bounds the artifacts of a chat written at once.
	artifactWrites = 4
)

// The labels an artifact's MACs are taken under, so its id and its digest
// never collide.
const (
	artifactIDLabel     = "artifact-id"
	artifactDigestLabel = "artifact-digest"
)

// chatCard is what a list shows of a chat.
type chatCard struct {
	Title string `json:"title"`
}

// artifactCard is what a list shows of an artifact.
type artifactCard struct {
	MessageID  string `json:"messageId"`
	ToolCallID string `json:"toolCallId"`
	Title      string `json:"title"`
	SourceType string `json:"sourceType"`
	CreatedAt  string `json:"createdAt"`
}

// artifactBody is what an artifact is drawn from.
type artifactBody struct {
	MessageID  string `json:"messageId"`
	ToolCallID string `json:"toolCallId"`
	Arguments  string `json:"arguments"`
}

// keptArtifact is an artifact as the control plane keeps it, unsealed.
type keptArtifact struct {
	digest string
	// drawnAt orders the list; nil when the reply's time cannot be read.
	drawnAt *time.Time
	card    artifactCard
	body    artifactBody
}

// chatArtifacts are what a write of a chat tells the control plane of its
// artifacts: its sealed card, each artifact it shows as "id:digest", and
// those artifacts by id.
type chatArtifacts struct {
	card      []byte
	refs      []string
	artifacts map[string]keptArtifact
}

// artifactsOf are the artifacts a chat's row shows. A chat this harness
// cannot read shows none.
func artifactsOf(key auth.ContentKey, owner string, row *domain.StoredRow) (*chatArtifacts, error) {
	defer clear(key[:])
	title, drawn := "", []domain.DrawnArtifact(nil)
	if t, err := domain.ReadThread(row.ID, row.Data); err == nil {
		title, drawn = t.Title, t.DrawnArtifacts()
	}
	return indexArtifacts(key, owner, row.ID, title, drawn)
}

// indexArtifacts names a chat's artifacts, newest first. One whose reply
// or call has an id longer than a stored id can be is left out.
func indexArtifacts(key auth.ContentKey, owner, chatID, title string, drawn []domain.DrawnArtifact) (*chatArtifacts, error) {
	defer clear(key[:])
	macKey, err := seal.DeriveArtifactIndexKey(key[:])
	if err != nil {
		return nil, err
	}
	defer seal.Zero(macKey)
	card, err := sealArtifactPart(key, owner, seal.ScopeChatCard, chatID, chatCard{clipTitle(title)})
	if err != nil {
		return nil, err
	}
	out := &chatArtifacts{card: card, refs: []string{}, artifacts: map[string]keptArtifact{}}
	for i := len(drawn) - 1; i >= 0 && len(out.refs) < maxArtifactRefs; i-- {
		a := drawn[i]
		if len(a.MessageID) > maxResourceID || len(a.ToolCallID) > maxResourceID {
			continue
		}
		id := artifactMAC(macKey, artifactIDLabel, a.MessageID, a.ToolCallID)
		if _, seen := out.artifacts[id]; seen {
			continue
		}
		kept := keptArtifact{
			digest: artifactMAC(macKey, artifactDigestLabel, a.MessageID, a.ToolCallID, a.CreatedAt, a.Arguments),
			card:   artifactCard{MessageID: a.MessageID, ToolCallID: a.ToolCallID, Title: clipTitle(a.Title), SourceType: a.SourceType, CreatedAt: a.CreatedAt},
			body:   artifactBody{MessageID: a.MessageID, ToolCallID: a.ToolCallID, Arguments: a.Arguments},
		}
		if drawnAt, err := time.Parse(time.RFC3339Nano, a.CreatedAt); err == nil {
			kept.drawnAt = &drawnAt
		}
		out.artifacts[id] = kept
		out.refs = append(out.refs, id+":"+kept.digest)
	}
	return out, nil
}

// artifactMAC is the hex MAC of parts under label, cut to the length the
// control plane names artifacts by.
func artifactMAC(key []byte, label string, parts ...string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write(api.Raw(append([]string{label}, parts...)))
	return hex.EncodeToString(mac.Sum(nil))[:artifactMACLength]
}

// artifactIDOf is the id the control plane names the artifact a reply drew
// in a call by.
func artifactIDOf(key auth.ContentKey, messageID, toolCallID string) (string, error) {
	defer clear(key[:])
	macKey, err := seal.DeriveArtifactIndexKey(key[:])
	if err != nil {
		return "", err
	}
	defer seal.Zero(macKey)
	return artifactMAC(macKey, artifactIDLabel, messageID, toolCallID), nil
}

func clipTitle(title string) string {
	if utf8.RuneCountInString(title) <= maxCardTitle {
		return title
	}
	return string([]rune(title)[:maxCardTitle])
}

// artifactAADID is the id an artifact's card and body are sealed under.
func artifactAADID(chatID, artifactID string) string { return chatID + "/" + artifactID }

func sealArtifactPart(key auth.ContentKey, owner string, scope seal.Scope, id string, part any) ([]byte, error) {
	defer clear(key[:])
	plaintext := api.Raw(part)
	defer seal.Zero(plaintext)
	return seal.Encrypt(key[:], plaintext, seal.AAD{KeyIDHex: keyID(key), Scope: scope, ID: id, ClerkUserID: owner})
}

func openArtifactPart(key auth.ContentKey, owner string, scope seal.Scope, id string, sealed []byte, part any) error {
	defer clear(key[:])
	opened, err := seal.DecryptV2(sealed, []seal.Key{{Bytes: key[:], KeyIDHex: keyID(key)}}, seal.AAD{Scope: scope, ID: id, ClerkUserID: owner})
	if err != nil {
		return err
	}
	defer seal.Zero(opened.Plaintext)
	return json.Unmarshal(opened.Plaintext, part)
}

// writeArtifacts writes the artifacts of a chat the control plane named
// as pending, a few at a time. One the chat no longer names as written
// here is let go: a later write of the chat names it.
func writeArtifacts(ctx context.Context, cp *controlplane.Client, p *auth.Principal, key auth.ContentKey, chatID string, artifacts *chatArtifacts, pending []string) error {
	defer clear(key[:])
	owner, kid := p.Account(), keyID(key)
	var group errgroup.Group
	group.SetLimit(artifactWrites)
	for _, id := range pending {
		artifact, ok := artifacts.artifacts[id]
		if !ok {
			continue
		}
		group.Go(func() error {
			card, err := sealArtifactPart(key, owner, seal.ScopeArtifactCard, artifactAADID(chatID, id), artifact.card)
			if err != nil {
				return err
			}
			body, err := sealArtifactPart(key, owner, seal.ScopeArtifact, artifactAADID(chatID, id), artifact.body)
			if err != nil {
				return err
			}
			err = cp.PutArtifact(ctx, controlplane.PutArtifactRequest{Caller: CallerOf(p), ChatID: chatID, ArtifactID: id, KeyIDHex: kid, Digest: artifact.digest, Card: card, Body: body, DrawnAt: artifact.drawnAt})
			if controlplane.IsCode(err, controlplane.StatusStaleArtifact) {
				return nil
			}
			return err
		})
	}
	return group.Wait()
}

// ArtifactPage is a page of a caller's artifacts, the last drawn first.
type ArtifactPage struct {
	Artifacts  []domain.Artifact
	NextCursor string
	// Indexing is whether chats remain to be indexed after a listing
	// indexed some, which a listing again from the start shows. A listing
	// that could index none says no, so a client does not list again for
	// nothing.
	Indexing bool
}

// Artifacts is one page of the artifacts a user's chats show, or a
// project's. The chats the control plane names as not indexed are indexed
// first, for as long as artifactIndexBudget allows.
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
	return ArtifactPage{Artifacts: openArtifactPage(key, p.Account(), page), NextCursor: page.NextCursor, Indexing: indexing}, nil
}

// openArtifactPage opens the cards of a page's artifacts and chats. An
// artifact whose card this key cannot open is left out, as a chat it
// cannot open is; a chat whose card it cannot open is listed untitled.
func openArtifactPage(key auth.ContentKey, owner string, page *controlplane.ArtifactPage) []domain.Artifact {
	defer clear(key[:])
	type listedChat struct {
		title   string
		project *string
	}
	chats := make(map[string]listedChat, len(page.Chats))
	for _, chat := range page.Chats {
		var card chatCard
		if len(chat.Card) > 0 {
			_ = openArtifactPart(key, owner, seal.ScopeChatCard, chat.ID, chat.Card, &card)
		}
		chats[chat.ID] = listedChat{card.Title, chat.ProjectID}
	}
	artifacts := make([]domain.Artifact, 0, len(page.Artifacts))
	for _, listed := range page.Artifacts {
		var card artifactCard
		if openArtifactPart(key, owner, seal.ScopeArtifactCard, artifactAADID(listed.ChatID, listed.ID), listed.Card, &card) != nil {
			continue
		}
		chat := chats[listed.ChatID]
		artifacts = append(artifacts, domain.Artifact{ThreadID: listed.ChatID, ThreadTitle: chat.title, ProjectID: chat.project, MessageID: card.MessageID, ToolCallID: card.ToolCallID, Title: card.Title, SourceType: card.SourceType, CreatedAt: card.CreatedAt})
	}
	return artifacts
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
				artifacts, err := artifactsOf(key, p.Account(), row)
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

// indexChat names a chat's artifacts at its revision etag, as its write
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

// Artifact is one artifact of a stored chat, named by the reply that drew
// it and its call, with the arguments it was drawn with: read alone once
// the control plane holds it, and from its chat until then.
func (s *Store) Artifact(ctx context.Context, p *auth.Principal, key auth.ContentKey, chatID, messageID, toolCallID string) (domain.Artifact, string, error) {
	defer clear(key[:])
	id, err := artifactIDOf(key, messageID, toolCallID)
	if err != nil {
		return domain.Artifact{}, "", err
	}
	stored, err := s.Controlplane.GetArtifact(ctx, CallerOf(p), chatID, id)
	var cpe *controlplane.Error
	switch {
	case err == nil:
		if artifact, arguments, ok := openStoredArtifact(key, p.Account(), chatID, id, messageID, toolCallID, stored); ok {
			return artifact, arguments, nil
		}
	case !errors.As(err, &cpe) || cpe.StatusCode != http.StatusNotFound:
		return domain.Artifact{}, "", FromControlplane(err)
	}
	row, err := s.LoadThread(ctx, p, key, chatID)
	if err != nil {
		return domain.Artifact{}, "", err
	}
	artifact, arguments, found := row.Artifact(messageID, toolCallID)
	if !found {
		return domain.Artifact{}, "", api.Err(404, "THREAD_NOT_FOUND", "The artifact was not found")
	}
	return artifact, arguments, nil
}

// openStoredArtifact opens an artifact the control plane holds, and is
// whether it is the one asked for.
func openStoredArtifact(key auth.ContentKey, owner, chatID, id, messageID, toolCallID string, stored *controlplane.StoredArtifact) (domain.Artifact, string, bool) {
	defer clear(key[:])
	var card artifactCard
	var body artifactBody
	if openArtifactPart(key, owner, seal.ScopeArtifactCard, artifactAADID(chatID, id), stored.Card, &card) != nil ||
		openArtifactPart(key, owner, seal.ScopeArtifact, artifactAADID(chatID, id), stored.Body, &body) != nil ||
		body.MessageID != messageID || body.ToolCallID != toolCallID {
		return domain.Artifact{}, "", false
	}
	var chat chatCard
	if len(stored.ChatCard) > 0 {
		_ = openArtifactPart(key, owner, seal.ScopeChatCard, chatID, stored.ChatCard, &chat)
	}
	return domain.Artifact{ThreadID: chatID, ThreadTitle: chat.Title, ProjectID: stored.ProjectID, MessageID: messageID, ToolCallID: toolCallID, Title: card.Title, SourceType: card.SourceType, CreatedAt: card.CreatedAt}, body.Arguments, true
}
