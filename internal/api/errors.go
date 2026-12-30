package api

import (
	"encoding/json"
	"errors"
	"fmt"
)

type Error struct {
	HTTP    int           `json:"-"`
	Code    string        `json:"code"`
	Message string        `json:"message"`
	Display *ErrorDisplay `json:"display,omitempty"`
	// Action is what a client does about the error when it has no handling
	// of its own for the code.
	Action     string `json:"action"`
	Kind       string `json:"kind,omitempty"`
	ResetsAt   string `json:"resetsAt,omitempty"`
	RetryAfter int    `json:"retryAfter,omitempty"`
	Status     int    `json:"status,omitempty"`
	KeyID      string `json:"keyId,omitempty"`
	Upstream   string `json:"upstreamCode,omitempty"`
	// RateLimit is the caller's quota as an exhausted one's refusal leaves it.
	RateLimit *RateLimit `json:"rateLimit,omitempty"`

	Missing []string `json:"-"` // attachment ids the control plane did not find under the pushed chat
}

// ErrorDisplay is plain text written by the harness, never an upstream diagnostic.
type ErrorDisplay struct {
	Title      string `json:"title"`
	Suggestion string `json:"suggestion"`
}

// The actions protocol/openapi.yaml describes as ErrorAction.
const (
	ActionReauthenticate = "reauthenticate"
	ActionReload         = "reload"
	ActionRetry          = "retry"
	ActionWait           = "wait"
	ActionUnlock         = "unlock"
	ActionRevise         = "revise"
	ActionStop           = "stop"
)

// Actions is what a client does about each code, unless an error says
// otherwise.
var Actions = map[string]string{
	"ALREADY_APPLIED":          ActionReload,
	"ARCHIVE_TOO_LARGE":        ActionRevise,
	"ATTACHMENT_TOO_LARGE":     ActionRevise,
	"ATTACHMENT_UNSUPPORTED":   ActionRevise,
	"ATTACHMENTS_UNAVAILABLE":  ActionRetry,
	"BAD_REQUEST":              ActionStop,
	"BROWSER_TIMEOUT":          ActionStop,
	"BUNDLE_EXISTS":            ActionStop,
	"BUNDLE_NOT_FOUND":         ActionStop,
	"BUNDLE_PROOF_FAILED":      ActionStop,
	"BUNKER_KEY_MISMATCH":      ActionReload,
	"BUNKER_STARTING":          ActionRetry,
	"BUNKER_UNAVAILABLE":       ActionRetry,
	"CHAT_FLAGGED":             ActionStop,
	"COMPACTION_FAILED":        ActionRetry,
	"CONNECTOR_LIMIT":          ActionStop,
	"CONNECTOR_NOT_FOUND":      ActionReload,
	"CONNECTOR_SIGN_IN_FAILED": ActionRevise,
	"CONNECTOR_SIGNED_OUT":     ActionRevise,
	"CONNECTOR_UNREACHABLE":    ActionRetry,
	"CONNECTOR_UNSUPPORTED":    ActionStop,
	"CONTEXT_TOO_LARGE":        ActionRevise,
	"CREDENTIAL_REQUIRED":      ActionReauthenticate,
	"EMPTY_REPLY":              ActionRetry,
	"IMPORT_INVALID":           ActionRevise,
	"IMPORT_TOO_LARGE":         ActionRevise,
	"KEY_MISMATCH":             ActionUnlock,
	"KEY_REQUIRED":             ActionUnlock,
	"MAX_TURNS":                ActionRetry,
	"MISSING_ATTACHMENT":       ActionStop,
	"MODEL_UNAVAILABLE":        ActionRevise,
	"NOTHING_TO_COMPACT":       ActionStop,
	"NOTHING_TO_READ":          ActionStop,
	"PAYLOAD_TOO_LARGE":        ActionRevise,
	"PROJECTS_REQUIRE_CLOUD":   ActionStop,
	"QUEUE_FULL":               ActionRetry,
	"QUOTA_EXHAUSTED":          ActionWait,
	"RECORD_UNSUPPORTED":       ActionStop,
	"RATE_LIMITED":             ActionRetry,
	"RESEARCH_LIMIT_REACHED":   ActionWait,
	"REQUEST_TIMEOUT":          ActionRetry,
	"REVISION_CONFLICT":        ActionReload,
	"RUN_IN_FLIGHT":            ActionReload,
	"RUN_LOG_FULL":             ActionStop,
	"RUN_NOT_FOUND":            ActionReload,
	"RUN_TIMEOUT":              ActionRetry,
	"SEARCH_INDEX_FAILED":      ActionRetry,
	"SEAT_REQUIRED":            ActionStop,
	"SERVICE_BUSY":             ActionRetry,
	"SUBSCRIPTION_REQUIRED":    ActionStop,
	"SYNC_OUTCOME_UNKNOWN":     ActionRetry,
	"TEMP_SPACE_BUSY":          ActionRetry,
	"THREAD_EXISTS":            ActionStop,
	"THREAD_NOT_FOUND":         ActionStop,
	"THREAD_TOO_LARGE":         ActionRevise,
	"TOOL_UNAVAILABLE":         ActionRetry,
	"UNAUTHENTICATED":          ActionReauthenticate,
	"UPSTREAM_REFUSED":         ActionRetry,
	"VOICE_SESSION_ENDED":      ActionStop,
	"VOICE_UNAVAILABLE":        ActionStop,
}

func (e *Error) Error() string { return e.Message }
func Err(status int, code, message string) *Error {
	return &Error{HTTP: status, Code: code, Message: message, Action: Actions[code]}
}

const (
	FreeChatKind      = "free_chat"
	BunkerTimeoutKind = "bunker"
)

func FreeChatError(status int, code, message string) *Error {
	e := Err(status, code, message)
	e.Kind = FreeChatKind
	return e
}

// withAction has a client take another action about a new error than its
// code's.
func (e *Error) WithAction(action string) *Error {
	e.Action = action
	return e
}
func AsError(err error) *Error {
	var a *Error
	if errors.As(err, &a) {
		return a
	}
	var refusal *Refusal
	if errors.As(err, &refusal) {
		e := DownstreamError(refusal.Status, []byte(refusal.Detail))
		if refusal.RetryAfter > 0 {
			e.RetryAfter = refusal.RetryAfter
		}
		return e
	}
	return Err(502, "UPSTREAM_REFUSED", "A downstream request failed")
}

func DownstreamError(status int, body []byte) *Error {
	var in Object
	json.Unmarshal(body, &in)
	if nested := Obj(in["error"]); len(nested) > 0 {
		in = nested
	}
	e := Err(502, "UPSTREAM_REFUSED", "A downstream service refused the request")
	e.Status = status
	if refused := OpenAIRefusal(status, body); refused != nil {
		if refused.RetryAfter == 0 {
			refused.RetryAfter = Int(in["retryAfter"])
		}
		return refused
	}
	switch status {
	case 401:
		e = Err(401, "UNAUTHENTICATED", "Authentication is required")
	case 404:
		e = Err(404, "THREAD_NOT_FOUND", "The requested data was not found")
	case 429:
		e = Err(429, "QUOTA_EXHAUSTED", "The request quota is exhausted")
		e.Kind = FirstString(in["kind"], in["type"])
		e.ResetsAt = FirstString(in["resetsAt"], in["resets_at"])
		e.RetryAfter = Int(in["retryAfter"])
	}
	RefusedAsSent(e, status)
	return e
}

type Refusal struct {
	Status     int
	Detail     string
	RetryAfter int
}

func (r *Refusal) Error() string { return fmt.Sprintf("model returned %d: %s", r.Status, r.Detail) }
