package engine

import (
	"cmp"
	"encoding/json"
	"regexp"
	"slices"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// RunRequest names a run, or a turn queued behind one, of a chat.
type RunRequest struct {
	api.KeyRequest
	ThreadID string `json:"threadId"`
	RunID    string `json:"runId"`
	QueueID  string `json:"queueId"`
}

// NotifyRequest names a run, or a turn queued behind one, whose end its
// caller asks to be notified of, the tag the notification carries, and the
// device that asked, which alone is notified when it is named.
type NotifyRequest struct {
	api.KeyRequest
	ThreadID string `json:"threadId"`
	RunID    string `json:"runId"`
	Tag      string `json:"tag"`
	Device   string `json:"device"`
}

// notifyTagPattern is what a notification's tag is held to: the tag leaves
// the enclave, so it is short and holds nothing but what a random value
// needs.
var notifyTagPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)

// notifyDevicePattern and maxNotifyDevice are what the device a notification
// goes to is held to: the push token the control plane registered for it,
// which leaves the enclave, so it is printable and no longer than the
// control plane keeps.
var notifyDevicePattern = regexp.MustCompile(`^[!-~]+$`)

const maxNotifyDevice = 2048

func (in *NotifyRequest) Validate() error {
	if !notifyTagPattern.MatchString(in.Tag) {
		return api.Err(400, "BAD_REQUEST", "tag must be 16 to 64 letters, digits, hyphens or underscores")
	}
	if in.Device != "" && (len(in.Device) > maxNotifyDevice || !notifyDevicePattern.MatchString(in.Device)) {
		return api.Err(400, "BAD_REQUEST", "device must be a push token of at most 2048 printable characters")
	}
	return nil
}

// ThreadImportRequest stores a device chat in the cloud under its id.
type ThreadImportRequest struct {
	api.KeyRequest
	ThreadID string          `json:"threadId"`
	Thread   json.RawMessage `json:"thread"`
}

func (in *ThreadImportRequest) Validate() error {
	if err := api.RequireID("threadId", in.ThreadID); err != nil {
		return err
	}
	if !api.IsObject(in.Thread) {
		return api.Err(400, "BAD_REQUEST", "thread must be an object")
	}
	return domain.ValidateLocalThread(in.Thread)
}

// TurnRequest is one user action on a chat, which its run carries out.
type TurnRequest struct {
	api.KeyRequest
	api.BunkerRequest
	ClientRequestID string               `json:"clientRequestId"`
	ThreadID        string               `json:"threadId"`
	Kind            string               `json:"kind"`
	Ephemeral       bool                 `json:"ephemeral,omitempty"`
	Local           bool                 `json:"local,omitempty"`
	Thread          json.RawMessage      `json:"thread,omitempty"`
	Profile         json.RawMessage      `json:"profile,omitempty"`
	ProjectID       *string              `json:"projectId,omitempty"`
	PresetID        api.Nullable[string] `json:"presetId,omitzero"`
	Content         *string              `json:"content,omitempty"`
	Quote           *string              `json:"quote,omitempty"`
	MessageID       string               `json:"messageId,omitempty"`
	ToolCallID      string               `json:"toolCallId,omitempty"`
	Attachments     []attach.Sent        `json:"attachments,omitzero"`
	Widgets         []string             `json:"widgets,omitzero"`
	Browser         *BrowserAccess       `json:"browser,omitempty"`
	// CompactLatest has a compaction on request summarize the chat's latest
	// exchange too, for a client that shows a marker at the end of a chat.
	CompactLatest bool        `json:"compactLatest,omitempty"`
	Options       turnOptions `json:"options"`
	// spoken marks a turn of a voice session, whose reply is read aloud, and
	// voice is the voice it is read with, when the voice harness told it:
	// the turn's model may then change it. speakers is who said each part
	// of the turn's words, when the voice harness told that. No client sets
	// them: a voice session's turns are made by the harness.
	spoken   bool
	voice    *domain.Voice
	speakers []domain.SpokenPart
	// Only a retry of a stored research that finished without a report can set this.
	reportOnly bool
}

type turnOptions struct {
	Model                string `json:"model,omitempty"`
	AutoIntelligence     string `json:"autoIntelligence,omitempty"`
	ReasoningEffort      string `json:"reasoningEffort,omitempty"`
	Timezone             string `json:"timezone,omitempty"`
	Locale               string `json:"locale,omitempty"`
	Thinking             *bool  `json:"thinking,omitempty"`
	WebSearch            *bool  `json:"webSearch,omitempty"`
	PIICheck             *bool  `json:"piiCheck,omitempty"`
	PromptInjectionCheck *bool  `json:"promptInjectionCheck,omitempty"`
	WebFetchMaxChars     *int   `json:"webFetchMaxChars,omitempty"`
	GenUI                *bool  `json:"genUI,omitempty"`
	// Research has the turn research its question on the web at length
	// before it answers with a report.
	Research bool `json:"research,omitempty"`
	// Connectors has the turn offer the tools of the user's connectors, which
	// only a client that shows their calls and answers their approvals asks.
	Connectors bool `json:"connectors,omitempty"`
	// Timers has the turn offer client-side timer tools so the model can
	// schedule or cancel future wake-up turns on web and extension clients.
	Timers bool `json:"timers,omitempty"`
	// CacheSecret scopes the prompt cache to the client that holds it, as
	// the Tinfoil SDKs scope theirs: 256 random bits, hex encoded.
	CacheSecret string `json:"cacheSecret,omitempty"`
}

var (
	turnKinds = []string{"send", "edit", "regenerate", "continue", "retryToolCall", "ask", "retry", "compact"}
	// researchKinds are the turns that answer a question anew, which a
	// research may answer.
	researchKinds = []string{"send", "edit", "regenerate", "retry"}
	// compactingKinds are the turns that may compact a chat on request: a
	// compaction, and a retry, which compacts again after one failed.
	compactingKinds = []string{"compact", "retry"}
)

// Validate refuses a turn its run could not carry out. Who may send it is
// checked with the caller.
func (in *TurnRequest) Validate() error {
	if _, err := uuid.Parse(in.ClientRequestID); err != nil {
		return api.Err(400, "BAD_REQUEST", "clientRequestId must be a UUID")
	}
	in.Kind = cmp.Or(in.Kind, "send")
	if !slices.Contains(turnKinds, in.Kind) {
		return api.Err(400, "BAD_REQUEST", "Unknown turn kind")
	}
	// An ask is never stored, so it may still say so.
	if in.Ephemeral && in.Kind != "ask" {
		return api.Err(400, "BAD_REQUEST", "Temporary chats are kept on the device")
	}
	if secret := in.Options.CacheSecret; secret != "" && !domain.CacheSecretPattern.MatchString(secret) {
		return api.Err(400, "BAD_REQUEST", "cacheSecret must be 64 hex characters")
	}
	if in.Options.WebFetchMaxChars != nil && *in.Options.WebFetchMaxChars != domain.NoWebFetchCharLimit && *in.Options.WebFetchMaxChars < 1 {
		return api.Err(400, "BAD_REQUEST", "webFetchMaxChars must be positive or -1 for no limit")
	}
	if in.Options.Research && !slices.Contains(researchKinds, in.Kind) {
		return api.Err(400, "BAD_REQUEST", "Only a question can be researched")
	}
	if in.CompactLatest && !slices.Contains(compactingKinds, in.Kind) {
		return api.Err(400, "BAD_REQUEST", "Only a compaction compacts the latest exchange")
	}
	if in.Browser != nil {
		if !in.Local || in.Kind != "send" || in.Options.Research {
			return api.Err(400, "BAD_REQUEST", "Browser actions require a local send turn without research")
		}
		if _, err := uuid.Parse(in.Browser.ExecutorID); err != nil || !domain.CacheSecretPattern.MatchString(in.Browser.Token) {
			return api.Err(400, "BAD_REQUEST", "Browser access requires an executor UUID and a 256-bit token")
		}
	}
	return in.PresetID.Check("presetId")
}

// MaxTurnText bounds a turn's content and its quote each. Clients send a
// paste longer than the composer's pasteAsFileChars as a file, so a
// message's own text stays far below it. A queued turn's text is held in
// the log of its chat's running reply until the turn starts.
const MaxTurnText = 1 << 20

// validateContent refuses a turn whose content cannot make its message.
func (in *TurnRequest) validateContent() error {
	if err := api.RequireID("threadId", in.ThreadID); err != nil {
		return err
	}
	if len(domain.ValueOr(in.Content, "")) > MaxTurnText || len(domain.ValueOr(in.Quote, "")) > MaxTurnText {
		return api.Err(413, "CONTEXT_TOO_LARGE", "The message is too long")
	}
	if in.Local && in.ProjectID != nil {
		return api.Err(400, "BAD_REQUEST", "Projects require cloud storage")
	}
	for _, field := range []struct {
		name  string
		value json.RawMessage
	}{{"thread", in.Thread}, {"profile", in.Profile}} {
		if field.value == nil {
			continue
		}
		if !in.Local {
			return api.Err(400, "BAD_REQUEST", field.name+" is only accepted for local threads")
		}
		if !api.IsObject(field.value) {
			return api.Err(400, "BAD_REQUEST", field.name+" must be an object")
		}
	}
	if in.Thread != nil {
		if err := domain.ValidateLocalThread(in.Thread); err != nil {
			return err
		}
	} else if in.Local && in.Kind == "ask" {
		// An ask about a device chat reads the conversation its client sends.
		return api.Err(400, "BAD_REQUEST", "A local thread requires its transcript")
	}
	for i := range in.Attachments {
		if err := in.Attachments[i].Validate(); err != nil {
			return err
		}
	}
	return nil
}

// digest identifies a turn's content, so a retry of the request is told from
// another request under the same id.
func (in *TurnRequest) digest() string {
	copy := *in
	copy.Key = nil
	return api.HashHex(api.Raw(copy))
}
