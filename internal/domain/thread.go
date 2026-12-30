package domain

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
)

// RecordVersion is the format of the rows and device records this harness
// writes. A change to what they hold changes it.
const RecordVersion = 3

// ForkRecordVersion adds the exported file IDs used to seed a stored fork.
const ForkRecordVersion = 4

// readVersions are the formats a record is read in as written: version 1,
// version 2, which adds compaction markers to chats and is otherwise the
// same, and version 3, which names the optional members added to version 2
// rows.
var readVersions = []int{1, 2, 3}
var readThreadVersions = append(slices.Clone(readVersions), ForkRecordVersion)

// Thread is a chat in the thread format: what the harness stores in the cloud,
// what a device keeps, and what a device chat's run returns.
type Thread struct {
	ID               string        `json:"id"`
	Title            string        `json:"title"`
	TitleState       string        `json:"titleState"`
	CreatedAt        string        `json:"createdAt,omitempty"`
	UpdatedAt        string        `json:"updatedAt,omitempty"`
	Model            string        `json:"model"`
	ProjectID        *string       `json:"projectId"`
	PresetID         *string       `json:"presetId"`
	Pinned           bool          `json:"pinned"`
	WebSearchEnabled bool          `json:"webSearchEnabled"`
	ReasoningEffort  *string       `json:"reasoningEffort,omitempty"`
	ThinkingEnabled  *bool         `json:"thinkingEnabled,omitempty"`
	Messages         []Message     `json:"messages"`
	LastRequestID    string        `json:"lastRequestId,omitempty"`
	LastRequestKind  string        `json:"lastRequestKind,omitempty"` // what that request's turn did, which a retry repeats
	ActiveRun        *ActiveRun    `json:"activeRun"`
	ContextUsage     *ContextUsage `json:"contextUsage,omitempty"`
	Flagged          bool          `json:"flagged,omitempty"` // the safeguards flagged the chat, which takes no more turns
	// HiddenCount is how many leading messages an ask's thread holds as
	// context without showing them.
	HiddenCount   int `json:"harnessHiddenCount,omitempty"`
	RecordVersion int `json:"recordVersion,omitempty"`
	// ImportedFrom is set on a stored chat an import made, so the same
	// import run again finds it. No client is sent it.
	ImportedFrom *ImportOrigin `json:"_restore,omitempty"`
	// A non-nil set marks a fresh working directory inherited from a fork.
	// Only these exported attachments, never later drafts, seed the directory.
	ForkExports map[string]bool `json:"_forkExports,omitzero"`
}

// Message is one turn of a chat. Its pointer fields are absent unless set.
type Message struct {
	ID               string          `json:"id"`
	Role             string          `json:"role"`
	CreatedAt        string          `json:"createdAt"`
	Content          string          `json:"content"`
	Quote            string          `json:"quote,omitempty"`
	Model            string          `json:"model,omitempty"`
	ModelDisplayName string          `json:"modelDisplayName,omitempty"`
	Timeline         []Block         `json:"timeline,omitzero"`
	Attachments      []Attachment    `json:"attachments,omitzero"`
	Annotations      []Annotation    `json:"annotations,omitzero"`
	Usage            json.RawMessage `json:"usage,omitempty"`
	IsError          *bool           `json:"isError,omitempty"`
	IsInterrupted    *bool           `json:"isInterrupted,omitempty"`
	// Answers are what the user had answered of each questions widget whose
	// answers changed since an earlier message, as this message sent them.
	Answers []WidgetAnswers `json:"answers,omitzero"`
	// Compaction is set on a compaction marker, whose content is its summary.
	Compaction *Compaction `json:"compaction,omitempty"`
	// Research is set on a question that asks for deep research, and on a
	// reply that researched its question, whose content is its report.
	Research *Research `json:"research,omitempty"`
	// Spoken is who said each part of a question heard by a voice session
	// that tells speakers apart. The question's content is SpokenWords of it.
	Spoken []SpokenPart `json:"spoken,omitzero"`
}

// Research is what a question that asks for deep research, or a reply that
// researched its question, records of it. The model reads such a reply back
// as its report alone: what it searched and read stays in the reply's
// timeline for the user, not in later prompts.
type Research struct {
	// Version is the version of the instructions it researched under.
	Version int `json:"version"`
}

// CompactionRole is the role of a compaction marker: a message whose content
// summarizes every message before it, which the model reads in their place.
const CompactionRole = "compaction"

// Compaction is what a compaction marker records of its summary.
type Compaction struct {
	// Messages is how many messages the summary covers, those an earlier
	// marker covered included.
	Messages int `json:"messages"`
	// StartedAt and EndedAt are when the summary was written, in epoch
	// milliseconds.
	StartedAt float64 `json:"startedAt"`
	EndedAt   float64 `json:"endedAt"`
	// Model wrote the summary under version Version of its instructions.
	Model   string `json:"model"`
	Version int    `json:"version"`
}

// LatestCompaction is the index of the last compaction marker among
// messages, or -1 when there is none.
func LatestCompaction(messages []Message) int {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == CompactionRole {
			return i
		}
	}
	return -1
}

// DropCompactionsAfter removes every compaction marker after the message at
// index, each of which summarizes that message as it was.
func (t *Thread) DropCompactionsAfter(index int) {
	messages := slices.Clone(t.Messages[:index+1])
	for _, m := range t.Messages[index+1:] {
		if m.Role != CompactionRole {
			messages = append(messages, m)
		}
	}
	t.Messages = messages
}

// Block is one step of a reply: text, reasoning, or a tool call. What tools
// return is kept as it came.
type Block struct {
	ID         string            `json:"id"`
	Type       string            `json:"type"`
	Content    string            `json:"content,omitempty"`
	ToolCallID string            `json:"toolCallId,omitempty"`
	Name       string            `json:"name,omitempty"`
	Arguments  string            `json:"arguments,omitempty"`
	Complete   bool              `json:"complete,omitempty"`
	Result     json.RawMessage   `json:"result,omitempty"`
	Metadata   json.RawMessage   `json:"metadata,omitempty"`
	Progress   []json.RawMessage `json:"progress,omitzero"`
	Activity   json.RawMessage   `json:"activity,omitempty"`
	Display    *ToolDisplay      `json:"display,omitempty"`
	// StartedAt and EndedAt are when a reasoning or tool step ran, in epoch
	// milliseconds, and Duration is how long a reasoning step thought, in
	// seconds, as the apps have stored them.
	StartedAt float64 `json:"startedAt,omitempty"`
	EndedAt   float64 `json:"endedAt,omitempty"`
	Duration  float64 `json:"duration,omitempty"`
	// Answers are the options the user picked in a questions widget, by
	// question id. A question absent from them is unanswered. They are
	// replaced whole, never changed in place, so copies of a block share them.
	Answers map[string][]string `json:"answers,omitempty"`
	// Written is what the user wrote in answer to a questions widget's
	// questions that take a written answer, by question id. It is replaced
	// whole, as Answers are.
	Written map[string]string `json:"written,omitempty"`
	// InvalidArguments marks a widget call whose arguments the widget's
	// current declaration refuses, so its client offers to regenerate them.
	// It is worked out again for whatever clients are sent, never taken
	// from a row.
	InvalidArguments bool `json:"invalidArguments,omitempty"`
}

const (
	RemoteBashTool            = "remote_bash"
	BunkerExportTool          = "bunker_export"
	BunkerViewImageTool       = "bunker_view_image"
	BunkerPublishArtifactTool = "bunker_publish_artifact"
	WebDownloadTool           = "web_download"
	ResearchSubtopicsTool     = "research_subtopics"
	ResearchSteerTool         = "research_steer"
)

// IsBunkerTool reports whether name is one of the chat Bunker tools.
func IsBunkerTool(name string) bool {
	return name == RemoteBashTool || name == BunkerExportTool || name == BunkerViewImageTool || name == BunkerPublishArtifactTool
}

// PromptInjectionDisplay summarizes prompt-injection screening for a web
// search or page fetch.
type PromptInjectionDisplay struct {
	Status  string `json:"status"`
	Passed  int    `json:"passed,omitempty"`
	Blocked int    `json:"blocked,omitempty"`
}

// FailedDisplayURL names a fetched URL that did not succeed, with its
// prompt-injection check outcome when screening rejected or could not run on it.
type FailedDisplayURL struct {
	URL            string `json:"url"`
	InjectionCheck string `json:"injectionCheck,omitempty"`
}

// ToolDisplay is what a web search or page fetch shows its client, kept
// current while the call runs.
type ToolDisplay struct {
	Query           string                  `json:"query,omitempty"`
	URL             string                  `json:"url,omitempty"`
	Status          string                  `json:"status"`
	Sources         []DisplaySource         `json:"sources"`
	Failed          []FailedDisplayURL      `json:"failed,omitempty"`
	PromptInjection *PromptInjectionDisplay `json:"promptInjection,omitempty"`
	// Connector is the connected server a call reached.
	Connector *ConnectorCall `json:"connector,omitempty"`
}

type DisplaySource struct {
	URL            string `json:"url"`
	Title          string `json:"title"`
	Snippet        string `json:"snippet,omitempty"`
	InjectionCheck string `json:"injectionCheck,omitempty"`
}

// SearchDisplay is what a web search or page fetch shows, read from its
// arguments and the result its client was sent: a call without a result is
// running, and one whose result is an error failed. Other calls show none.
func SearchDisplay(name, args string, result json.RawMessage) *ToolDisplay {
	if name != "web_search" && name != "web_fetch" && name != WebDownloadTool {
		return nil
	}
	var arguments struct {
		Query string   `json:"query"`
		URL   string   `json:"url"`
		URLs  []string `json:"urls"`
	}
	readLenient([]byte(HistoryArgs(args)), &arguments)
	var shown struct {
		Query           string                  `json:"query"`
		URL             string                  `json:"url"`
		Error           json.RawMessage         `json:"error"`
		Results         []DisplaySource         `json:"results"`
		Pages           []DisplaySource         `json:"pages"`
		Failed          []FailedDisplayURL      `json:"failed"`
		PromptInjection *PromptInjectionDisplay `json:"promptInjection"`
	}
	readLenient(result, &shown)
	display := &ToolDisplay{Status: "completed", Sources: []DisplaySource{}}
	switch {
	case len(result) == 0 || string(result) == "null":
		display.Status = "running"
	case shown.Error != nil:
		display.Status = "failed"
	}
	if shown.PromptInjection != nil && shown.PromptInjection.Status != "" {
		display.PromptInjection = shown.PromptInjection
	}
	if name == "web_search" {
		display.Query = cmp.Or(shown.Query, arguments.Query)
		display.Sources = append(display.Sources, shown.Results...)
		return display
	}
	display.URL = cmp.Or(shown.URL, arguments.URL)
	if display.URL == "" && len(arguments.URLs) > 0 {
		display.URL = arguments.URLs[0]
	}
	for _, page := range shown.Pages {
		display.Sources = append(display.Sources, DisplaySource{URL: page.URL, Title: page.Title, InjectionCheck: page.InjectionCheck})
	}
	for _, failed := range shown.Failed {
		if failed.URL != "" {
			display.Failed = append(display.Failed, FailedDisplayURL{URL: failed.URL, InjectionCheck: failed.InjectionCheck})
		}
	}
	return display
}

// Attachment is a file a message carries, in the one form an upload returns
// it, a turn sends it, a chat stores it and a view shows it. A stored chat
// keeps the key of its blob, with its content inline only while no blob
// holds it; a chat on a device keeps its content.
type Attachment struct {
	ID          string         `json:"id"`
	Kind        string         `json:"kind"` // image, document or audio
	FileName    string         `json:"fileName"`
	MimeType    string         `json:"mimeType"`
	Size        *int64         `json:"size,omitempty"`
	Thumbnail   string         `json:"thumbnail,omitempty"`
	TextContent string         `json:"textContent,omitempty"`
	Description string         `json:"description,omitempty"`
	Pages       []DocumentPage `json:"pages,omitempty"`
	// Base64 is an image's copy that models read.
	Base64 string `json:"base64,omitempty"`
	// EncryptionKey opens the attachment's blob, as every client names it.
	EncryptionKey string `json:"encryptionKey,omitempty"`
	// Key is the control plane key of an image stored before buckets existed.
	Key             string `json:"key,omitempty"`
	StorageThreadID string `json:"storageThreadId,omitempty"`
	// Original is the file as it was uploaded, kept beside the copy models
	// read: the PDF a document's text came from, an image at full size, or
	// the recording a transcript came from.
	Original *OriginalFile `json:"original,omitempty"`

	// inferenceMimeType is the type of the copy a model reads, set while a
	// turn's prompt is built.
	InferenceMimeType string `json:"-"`
	// Tiles are the images a model reads of an image, base64, set while a
	// turn's prompt is built: its copy, or the parts of a strip's.
	Tiles []string `json:"-"`
	// These are set only on the prompt of a turn that reaches the caller's
	// Bunker. BunkerName is the file's name in the chat's Bunker
	// directory, which its message's note block lists it under;
	// BunkerTextName is the name of its converted text there, when it was
	// converted; NoteOnly leaves its text out of the prompt.
	BunkerName     string `json:"-"`
	BunkerTextName string `json:"-"`
	NoteOnly       bool   `json:"-"`
}

// OriginalFile is an attachment's uploaded file as buckets keeps it under a
// chat: its id, the key that opens it, base64, and the chat it is stored
// under.
type OriginalFile struct {
	// Present only while importing a file from an archive, before storage
	// assigns its own id and key. Never accepted from a client or persisted.
	ArchiveBytes    []byte `json:"-"`
	ID              string `json:"id"`
	EncryptionKey   string `json:"encryptionKey"`
	StorageThreadID string `json:"storageThreadId"`
	FileName        string `json:"fileName,omitempty"`
	MimeType        string `json:"mimeType,omitempty"`
}

// DocumentPage is a converted document page. Its fields are in the order
// a blob has always held them.
type DocumentPage struct {
	Image     string `json:"image"`
	IsScanned bool   `json:"is_scanned"`
	Page      int    `json:"page"`
	Text      string `json:"text"`
}

// Annotation marks a span of a reply as citing a page.
type Annotation struct {
	Type        string       `json:"type"`
	URLCitation *URLCitation `json:"url_citation,omitempty"`
}

type URLCitation struct {
	URL        string `json:"url"`
	Title      string `json:"title"`
	StartIndex int    `json:"start_index"`
	EndIndex   int    `json:"end_index"`
}

// ActiveRun tells clients a reply may be streaming, until the run's
// deadline. It never locks the chat: a run whose process died leaves it.
type ActiveRun struct {
	RunID     string `json:"runId"`
	ExpiresAt string `json:"expiresAt"`
	Instance  string `json:"instance"` // the process holding the run
}

// ContextUsage is how much of the model's window the chat's last prompt filled.
type ContextUsage struct {
	UsedTokens  int     `json:"usedTokens"`
	LimitTokens int     `json:"limitTokens"`
	Percentage  float64 `json:"percentage"`
}

// MessageUsage is what a reply cost.
type MessageUsage struct {
	PromptTokens     int64 `json:"promptTokens"`
	CompletionTokens int64 `json:"completionTokens"`
}

// ThreadRow is a stored chat and the revision a write must match; a chat
// not yet stored has none.
type ThreadRow struct {
	Thread
	ETag string `json:"-"`
}

// Clone copies a thread deeply enough to change it apart from the original.
// Raw tool output is never changed in place, so copies share it.
func (t *Thread) Clone() Thread {
	copy := *t
	copy.ForkExports = maps.Clone(t.ForkExports)
	copy.Messages = make([]Message, len(t.Messages))
	for i := range t.Messages {
		copy.Messages[i] = t.Messages[i].clone()
	}
	if t.ActiveRun != nil {
		run := *t.ActiveRun
		copy.ActiveRun = &run
	}
	if t.ContextUsage != nil {
		usage := *t.ContextUsage
		copy.ContextUsage = &usage
	}
	if t.ReasoningEffort != nil {
		effort := *t.ReasoningEffort
		copy.ReasoningEffort = &effort
	}
	if t.ThinkingEnabled != nil {
		thinking := *t.ThinkingEnabled
		copy.ThinkingEnabled = &thinking
	}
	return copy
}

func (m *Message) clone() Message {
	copy := *m
	copy.Timeline = clonedSlice(m.Timeline)
	for i := range copy.Timeline {
		copy.Timeline[i].Progress = clonedSlice(copy.Timeline[i].Progress)
	}
	copy.Attachments = clonedSlice(m.Attachments)
	for i := range copy.Attachments {
		copy.Attachments[i].Pages = clonedSlice(copy.Attachments[i].Pages)
	}
	copy.Annotations = clonedSlice(m.Annotations)
	copy.Spoken = clonedSlice(m.Spoken)
	if m.Compaction != nil {
		compaction := *m.Compaction
		copy.Compaction = &compaction
	}
	if m.Research != nil {
		research := *m.Research
		copy.Research = &research
	}
	return copy
}

// clonedSlice copies a slice, keeping nil and empty apart.
func clonedSlice[T any](s []T) []T {
	if s == nil {
		return nil
	}
	return append(make([]T, 0, len(s)), s...)
}

// shown are the messages after the hidden ones. A row's count is held to
// the messages it has, as another client may have written any number.
func (t *Thread) shown() []Message {
	return t.Messages[max(0, min(len(t.Messages), t.HiddenCount)):]
}

func (t *Thread) MessageIndex(id string) int {
	return slices.IndexFunc(t.Messages, func(m Message) bool { return m.ID == id })
}

// FindAttachment finds an attachment of the thread by id.
func (t *Thread) FindAttachment(id string) *Attachment {
	for i := range t.Messages {
		for j := range t.Messages[i].Attachments {
			if t.Messages[i].Attachments[j].ID == id {
				return &t.Messages[i].Attachments[j]
			}
		}
	}
	return nil
}

// EachAttachment visits every attachment of the thread in place.
func (t *Thread) EachAttachment(visit func(*Attachment) error) error {
	for i := range t.Messages {
		for j := range t.Messages[i].Attachments {
			if err := visit(&t.Messages[i].Attachments[j]); err != nil {
				return err
			}
		}
	}
	return nil
}

// CallID is the id a tool call block answers to.
func (b *Block) CallID() string {
	if b.ToolCallID != "" {
		return b.ToolCallID
	}
	return b.ID
}

func (a *Attachment) IsImage() bool { return a.Kind == "image" }

// StorageKey opens the attachment's blob: a buckets key, or a control plane
// key from before buckets.
func (a *Attachment) StorageKey() string {
	if a.EncryptionKey != "" {
		return a.EncryptionKey
	}
	return a.Key
}

func (a *Attachment) HasContent() bool { return a.TextContent != "" || len(a.Pages) > 0 }

// ContentSize is how many bytes of content an attachment holds inline: its
// image's, base64, and its document's text and pages.
func (a *Attachment) ContentSize() int {
	size := len(a.Base64) + len(a.TextContent)
	for _, page := range a.Pages {
		size += len(page.Text) + len(page.Image)
	}
	return size
}

// ValueOr is what p points at, or fallback when p is nil.
func ValueOr[T any](p *T, fallback T) T {
	if p == nil {
		return fallback
	}
	return *p
}

// AttachmentKinds are the kinds of attachment a message carries.
var AttachmentKinds = []string{"image", "document", "audio"}
