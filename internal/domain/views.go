package domain

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
)

// What the API returns of a thread and its parts.

// ThreadSummary is a chat as its list shows it.
type ThreadSummary struct {
	ID               string        `json:"id"`
	Title            string        `json:"title"`
	TitleState       string        `json:"titleState"`
	CreatedAt        *string       `json:"createdAt"`
	UpdatedAt        *string       `json:"updatedAt"`
	ActivityAt       string        `json:"activityAt"`
	ProjectID        *string       `json:"projectId"`
	Model            string        `json:"model"`
	WebSearchEnabled bool          `json:"webSearchEnabled"`
	ReasoningEffort  *string       `json:"reasoningEffort,omitempty"`
	ThinkingEnabled  *bool         `json:"thinkingEnabled,omitempty"`
	Pinned           bool          `json:"pinned"`
	ContextUsage     *ContextUsage `json:"contextUsage"`
	ActiveRun        *ActiveRun    `json:"activeRun"`
	MessageCount     int           `json:"messageCount"`
	Flagged          bool          `json:"flagged,omitempty"`
}

// MaxTitleLength is the most characters a chat's title holds: about thirty
// words, longer than any title a client or the title model writes. A title
// read or summarized is cut to it, so a long one never loses its chat.
const MaxTitleLength = 256

// clippedTitle is a title cut to MaxTitleLength characters, apart from the
// text it was cut from.
func clippedTitle(title string) string {
	count := 0
	for i := range title {
		if count == MaxTitleLength {
			return strings.Clone(title[:i])
		}
		count++
	}
	return title
}

func Summarize(t *Thread) ThreadSummary {
	s := ThreadSummary{ID: t.ID, Title: clippedTitle(t.Title), TitleState: t.TitleState, CreatedAt: Present(t.CreatedAt), UpdatedAt: Present(t.UpdatedAt), ProjectID: t.ProjectID, Model: t.Model,
		WebSearchEnabled: t.WebSearchEnabled, ReasoningEffort: t.ReasoningEffort, ThinkingEnabled: t.ThinkingEnabled, Pinned: t.Pinned, ContextUsage: t.ContextUsage, MessageCount: t.MessageCount(), Flagged: t.Flagged}
	s.ActivityAt = t.activityAt()
	// One naming no instance was stored by a process from before runs
	// named theirs, whose runs ended when it did.
	if run := t.ActiveRun; run != nil && run.Instance != "" {
		s.ActiveRun = &ActiveRun{RunID: run.RunID, ExpiresAt: run.ExpiresAt, Instance: run.Instance}
	}
	return s.Current()
}

// Current is the summary as it reads now: its run hint lapses with the
// run's deadline.
func (s ThreadSummary) Current() ThreadSummary {
	s.Model = ChatModelName(s.Model)
	if run := s.ActiveRun; run != nil {
		if expires, err := time.Parse(time.RFC3339Nano, run.ExpiresAt); err != nil || !api.Now().Before(expires) {
			s.ActiveRun = nil
		}
	}
	return s
}

// MessageCount is how many messages the chat shows. A compaction marker is
// shown, but is not one of its messages.
func (t *Thread) MessageCount() int {
	count := 0
	for _, m := range t.shown() {
		if m.Role != CompactionRole {
			count++
		}
	}
	return count
}

func (t *Thread) activityAt() string {
	latest, _ := time.Parse(time.RFC3339Nano, t.CreatedAt)
	for _, message := range t.Messages {
		if at, err := time.Parse(time.RFC3339Nano, message.CreatedAt); err == nil && at.After(latest) {
			latest = at
		}
	}
	if latest.IsZero() {
		return t.CreatedAt
	}
	return latest.Format(time.RFC3339Nano)
}

// Present is a text field a view shows as null when it is empty.
func Present(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// ThreadWindow is a chat shown from its latest messages back.
type ThreadWindow struct {
	ThreadSummary
	Revision string        `json:"revision"`
	PresetID *string       `json:"presetId"`
	Messages []MessageView `json:"messages"`
	HasOlder bool          `json:"hasOlder"`
}

// A chat is shown in windows of its latest messages.
const (
	MessageWindow    = 50
	MaxMessageWindow = 200
)

// Window shows the messages before the one named, or the latest.
func Window(row *ThreadRow, before string, limit int) ThreadWindow {
	t := &row.Thread
	all := t.shown()
	end := len(all)
	if before != "" {
		for i, m := range all {
			if m.ID == before {
				end = i
				break
			}
		}
	}
	if limit <= 0 || limit > MaxMessageWindow {
		limit = MessageWindow
	}
	start := max(0, end-limit)
	messages := []MessageView{}
	for i := range all[start:end] {
		messages = append(messages, ViewMessage(&all[start+i]))
	}
	return ThreadWindow{ThreadSummary: Summarize(t), Revision: row.ETag, PresetID: t.PresetID, Messages: messages, HasOlder: start > 0}
}

// MessageView is a message as a client shows it: a question's text or a
// reply's timeline, and its attachments without their content.
type MessageView struct {
	ID               string           `json:"id"`
	Role             string           `json:"role"`
	CreatedAt        string           `json:"createdAt"`
	Quote            string           `json:"quote,omitempty"`
	Model            string           `json:"model,omitempty"`
	ModelDisplayName string           `json:"modelDisplayName,omitempty"`
	IsError          *bool            `json:"isError,omitempty"`
	IsInterrupted    *bool            `json:"isInterrupted,omitempty"`
	Usage            json.RawMessage  `json:"usage,omitempty"`
	Annotations      []Annotation     `json:"annotations,omitzero"`
	Timeline         []Block          `json:"timeline,omitzero"`
	Content          *string          `json:"content,omitempty"`
	Attachments      []AttachmentView `json:"attachments,omitempty"`
	Answers          []WidgetAnswers  `json:"answers,omitzero"`
	Compaction       *Compaction      `json:"compaction,omitempty"`
	Research         *Research        `json:"research,omitempty"`
	Spoken           []SpokenPart     `json:"spoken,omitzero"`
}

func ViewMessage(m *Message) MessageView {
	view := MessageView{ID: m.ID, Role: m.Role, CreatedAt: m.CreatedAt, Quote: m.Quote, Model: m.Model, ModelDisplayName: m.ModelDisplayName,
		IsError: m.IsError, IsInterrupted: m.IsInterrupted, Usage: m.Usage, Annotations: m.Annotations, Answers: m.Answers, Compaction: m.Compaction, Research: m.Research, Spoken: m.Spoken}
	if m.Role == "assistant" {
		view.Timeline = CheckedWidgets(m.Timeline)
		if view.Timeline == nil {
			view.Timeline = []Block{}
		}
	} else {
		view.Content = &m.Content
	}
	for i := range m.Attachments {
		view.Attachments = append(view.Attachments, ViewAttachment(&m.Attachments[i]))
	}
	return view
}

// AttachmentView is an attachment as a client lists it: its metadata,
// thumbnail and any text it holds inline, without its blob's key or its
// bytes, and whether its uploaded file is kept, which the client downloads.
type AttachmentView struct {
	Attachment
	HasOriginal      bool   `json:"hasOriginal,omitempty"`
	OriginalFileName string `json:"originalFileName,omitempty"`
	OriginalMimeType string `json:"originalMimeType,omitempty"`
}

// ViewAttachment is an attachment as a client lists it. A text-only model
// reads an image through its description.
func ViewAttachment(a *Attachment) AttachmentView {
	view := AttachmentView{Attachment: Attachment{ID: a.ID, Kind: a.Kind, FileName: a.FileName, MimeType: a.MimeType, Size: a.Size, Thumbnail: a.Thumbnail, TextContent: a.TextContent, Description: a.Description}, HasOriginal: a.Original != nil}
	if a.Original != nil {
		view.OriginalFileName, view.OriginalMimeType = a.Original.FileName, a.Original.MimeType
	}
	return view
}

// DeviceTranscript is a stored chat as its device keeps it, without the
// fields the harness owns.
type DeviceTranscript struct {
	Thread
	ActiveRun    *ActiveRun      `json:"activeRun,omitempty"`
	ProjectID    *string         `json:"projectId,omitempty"`
	ContextUsage *ContextUsage   `json:"contextUsage,omitempty"`
	HiddenCount  int             `json:"harnessHiddenCount,omitempty"`
	ImportedFrom *ImportOrigin   `json:"_restore,omitempty"`
	ForkExports  map[string]bool `json:"_forkExports,omitempty"`
}

// SharePayload is what a share link opens, sealed under its key: each
// attachment's thumbnail or text, and the keys of its blob and its uploaded
// file, which buckets keeps for the share.
type SharePayload struct {
	V         int            `json:"v"`
	Title     string         `json:"title"`
	Messages  []ShareMessage `json:"messages"`
	CreatedAt int64          `json:"createdAt"`
}

type ShareMessage struct {
	Role             string          `json:"role"`
	Content          string          `json:"content"`
	Timestamp        int64           `json:"timestamp"`
	Timeline         []Block         `json:"timeline"`
	ModelDisplayName string          `json:"modelDisplayName,omitempty"`
	IsError          *bool           `json:"isError,omitempty"`
	Quote            string          `json:"quote,omitempty"`
	Annotations      []Annotation    `json:"annotations,omitempty"`
	Attachments      []Attachment    `json:"attachments,omitempty"`
	Answers          []WidgetAnswers `json:"answers,omitempty"`
}

// SharedThread is an opened share, whose attachments name the key that
// reads each blob.
type SharedThread struct {
	Title     string          `json:"title"`
	CreatedAt *string         `json:"createdAt"`
	Messages  []SharedMessage `json:"messages"`
}

type SharedMessage struct {
	MessageView
	Attachments []SharedAttachment `json:"attachments,omitempty"`
}

type SharedAttachment struct {
	AttachmentView
	AttKey *string `json:"attKey"`
	// Original names the uploaded file by the id and key that read it.
	Original *SharedOriginal `json:"original,omitempty"`
}

// SharedOriginal is a shared attachment's uploaded file, which its reader
// downloads with its id and key.
type SharedOriginal struct {
	ID     string `json:"id"`
	AttKey string `json:"attKey"`
}

// StatePatch is one change a run makes to its client's state.
type StatePatch struct {
	Op    string `json:"op"`
	From  string `json:"from,omitempty"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

// The changes to a chat's queue, which name a turn by its queueId. Only the
// one that adds a turn carries the turn's text.
func QueueAdded(item QueueItem) StatePatch {
	return StatePatch{Op: "add", Path: "/queue/-", Value: item}
}
func QueueRemoved(queueID string) StatePatch {
	return StatePatch{Op: "remove", Path: "/queue/" + queueID}
}
func QueuedFirst(queueID string) StatePatch {
	return StatePatch{Op: "move", From: "/queue/" + queueID, Path: "/queue/0"}
}

// RunMetadata is what a run's last event reports.
type RunMetadata struct {
	Messages  []CommittedReply `json:"messages,omitzero"`
	Thread    *Thread          `json:"thread,omitempty"`
	Usage     *api.Usage       `json:"usage,omitempty"`
	RateLimit *api.RateLimit   `json:"rateLimit,omitempty"`
	Cancelled *bool            `json:"cancelled,omitempty"`
	// Truncated is set when the model stopped the reply because it reached
	// its length limit (finish_reason length), so the run committed the reply
	// interrupted rather than finished. A cancelled run never sets it.
	Truncated bool `json:"truncated,omitempty"`
}

// CommittedReply is what a run commits to a reply beyond its streamed
// content, so a client that stores the thread itself stores the same.
type CommittedReply struct {
	ID               string          `json:"id"`
	Model            string          `json:"model,omitempty"`
	ModelDisplayName string          `json:"modelDisplayName,omitempty"`
	Usage            json.RawMessage `json:"usage,omitempty"`
	IsError          *bool           `json:"isError,omitempty"`
	IsInterrupted    *bool           `json:"isInterrupted,omitempty"`
	Annotations      []Annotation    `json:"annotations,omitempty"`
	Research         *Research       `json:"research,omitempty"`
	// Attachments are the files the reply's calls gave the user, as
	// bunker_export calls do.
	Attachments []AttachmentView `json:"attachments,omitempty"`
}

// QueueItem is a turn waiting behind its chat's running reply.
type QueueItem struct {
	QueueID     string             `json:"queueId"`
	Kind        string             `json:"kind"`
	Content     *string            `json:"content"`
	Quote       *string            `json:"quote"`
	Attachments []QueuedAttachment `json:"attachments"`
	CreatedAt   string             `json:"createdAt"`
}

type QueuedAttachment struct {
	ID        string  `json:"id,omitempty"`
	Kind      string  `json:"kind,omitempty"`
	FileName  string  `json:"fileName,omitempty"`
	MimeType  string  `json:"mimeType,omitempty"`
	Size      *int64  `json:"size,omitempty"`
	Thumbnail *string `json:"thumbnail,omitempty"`
}

// StateSnapshot is a run's chat, its queue, and the caller's quota.
type StateSnapshot struct {
	Thread    ThreadSummary `json:"thread"`
	Queue     []QueueItem   `json:"queue"`
	RateLimit api.RateLimit `json:"rateLimit"`
}
