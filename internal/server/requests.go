package server

import (
	"bytes"
	"cmp"
	"encoding/json"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// Each route decodes its JSON body into one of these. A field of the wrong
// type refuses the request; a field the route does not read is ignored,
// except in a profile patch.

type listRequest struct {
	Cursor    string `json:"cursor"`
	ProjectID string `json:"projectId"`
	Limit     int    `json:"limit"`
}

// threadListRequest asks for a page of chats in the order sort names, or
// by their latest activity when it names none.
type threadListRequest struct {
	listRequest
	Sort controlplane.ListSort `json:"sort"`
}

func (in *threadListRequest) Validate() error {
	if !in.Sort.Valid() {
		return api.Err(400, "BAD_REQUEST", "sort must be activity or created")
	}
	return nil
}

type windowRequest struct {
	ID     string `json:"id"`
	Before string `json:"before"`
	Limit  int    `json:"limit"`
}

func (in *windowRequest) Validate() error { return api.RequireID("id", in.ID) }

type updateThreadRequest struct {
	domain.ThreadSource
	ID               string               `json:"id"`
	Title            *string              `json:"title"`
	Model            *string              `json:"model"`
	WebSearchEnabled *bool                `json:"webSearchEnabled"`
	ReasoningEffort  api.Nullable[string] `json:"reasoningEffort"`
	ThinkingEnabled  api.Nullable[bool]   `json:"thinkingEnabled"`
	Pinned           *bool                `json:"pinned"`
	ProjectID        api.Nullable[string] `json:"projectId"`
	PresetID         api.Nullable[string] `json:"presetId"`
}

func (in *updateThreadRequest) Validate() error {
	if in.Local && (in.Pinned != nil || in.ProjectID.Set) {
		return api.Err(400, "BAD_REQUEST", "Pins and projects require cloud storage")
	}
	if in.Title != nil && utf8.RuneCountInString(*in.Title) > domain.MaxTitleLength {
		return api.Err(400, "BAD_REQUEST", "The title is too long")
	}
	if err := cmp.Or(in.ReasoningEffort.Check("reasoningEffort"), in.ThinkingEnabled.Check("thinkingEnabled")); err != nil {
		return err
	}
	if in.ReasoningEffort.Value != nil && !slices.Contains(domain.ReasoningEfforts, *in.ReasoningEffort.Value) {
		return api.Err(400, "BAD_REQUEST", "Unknown reasoning effort")
	}
	return cmp.Or(in.ProjectID.Check("projectId"), in.PresetID.Check("presetId"), api.RequireID("id", in.ID), in.ThreadSource.Validate())
}

// apply makes the settings change a chat's client asks for. Choosing another
// preset takes the settings it chooses, except those the request sets.
func (in *updateThreadRequest) apply(t *domain.Thread, c *domain.Catalog, profile *domain.Profile) {
	if in.Title != nil {
		t.Title, t.TitleState = *in.Title, "manual"
	}
	if in.PresetID.Set && domain.ValueOr(in.PresetID.Value, "") != domain.ValueOr(t.PresetID, "") {
		c.ApplyPreset(t, profile, in.PresetID.Value)
	}
	t.Model = domain.ValueOr(in.Model, t.Model)
	t.WebSearchEnabled = domain.ValueOr(in.WebSearchEnabled, t.WebSearchEnabled)
	if in.ReasoningEffort.Set {
		t.ReasoningEffort = in.ReasoningEffort.Value
	}
	if in.ThinkingEnabled.Set {
		t.ThinkingEnabled = in.ThinkingEnabled.Value
	}
}

// messageRequest names a message of a chat; an edit sends its text.
type messageRequest struct {
	domain.ThreadSource
	ThreadID  string  `json:"threadId"`
	MessageID string  `json:"messageId"`
	Content   *string `json:"content"`
}

func (in *messageRequest) Validate() error {
	if err := api.RequireID("threadId", in.ThreadID); err != nil {
		return err
	}
	if err := api.RequireID("messageId", in.MessageID); err != nil {
		return err
	}
	return in.ThreadSource.Validate()
}

// answerRequest changes the answers the user gave in a reply's questions
// widget: each question named takes the options picked, or null to leave it
// unanswered, and each named in written what the user wrote, or null to take
// it back.
type answerRequest struct {
	messageRequest
	ToolCallID string               `json:"toolCallId"`
	Answers    map[string]*[]string `json:"answers"`
	Written    map[string]*string   `json:"written"`
}

func (in *answerRequest) Validate() error {
	if err := in.messageRequest.Validate(); err != nil {
		return err
	}
	if in.ToolCallID == "" {
		return api.Err(400, "BAD_REQUEST", "toolCallId is required")
	}
	if len(in.Answers) == 0 && len(in.Written) == 0 {
		return api.Err(400, "BAD_REQUEST", "answers or written must name a question")
	}
	return nil
}

type searchRequest struct {
	Query string `json:"query"`
	Limit int    `json:"limit"`
}

// threadDeleteRequest deletes a chat, and with the account's Bunker keys,
// its directory in the account's Bunker.
type threadDeleteRequest struct {
	api.DeleteRequest
	api.BunkerRequest
}

type deleteAllRequest struct {
	api.BunkerRequest
	ProjectID  *string  `json:"projectId"`
	Local      bool     `json:"local"`
	KeepPinned bool     `json:"keepPinned"`
	Keep       []string `json:"keep"`
}

type profileUpdateRequest struct {
	Patch json.RawMessage `json:"patch"`
	domain.PromptEdits
}

func (in *profileUpdateRequest) Validate() error { return in.PromptEdits.Validate() }

// patch is the profile fields a request sets, and whether it clears the
// default prompt by setting it to null.
func (in *profileUpdateRequest) patch() (domain.Profile, bool, error) {
	if in.Patch == nil {
		return domain.Profile{}, false, nil
	}
	if !api.IsObject(in.Patch) {
		return domain.Profile{}, false, api.Err(400, "BAD_REQUEST", "patch must be an object")
	}
	var patch domain.Profile
	decoder := json.NewDecoder(bytes.NewReader(in.Patch))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&patch); err != nil {
		if field, unknown := strings.CutPrefix(err.Error(), "json: unknown field "); unknown {
			return domain.Profile{}, false, api.Err(400, "BAD_REQUEST", "Unknown profile field: "+strings.Trim(field, `"`))
		}
		return domain.Profile{}, false, api.RequestError(err)
	}
	if err := patch.Validate(); err != nil {
		return domain.Profile{}, false, err
	}
	var preset struct {
		DefaultPromptPresetID api.Nullable[string] `json:"defaultPromptPresetId"`
	}
	json.Unmarshal(in.Patch, &preset)
	return patch, preset.DefaultPromptPresetID.Set && preset.DefaultPromptPresetID.Value == nil, nil
}

// profileUpgradeRequest names the settings a client keeps on its device.
type profileUpgradeRequest struct {
	Profile json.RawMessage `json:"profile"`
}

type profileMergeRequest struct {
	profileUpgradeRequest
	ChangedFields []string `json:"changedFields"`
}

func (in *profileUpgradeRequest) Validate() error {
	if !api.IsObject(in.Profile) {
		return api.Err(400, "BAD_REQUEST", "profile must be an object")
	}
	return nil
}

type projectRequest struct {
	ID                 string               `json:"id"`
	Name               *string              `json:"name"`
	Description        *string              `json:"description"`
	SystemInstructions *string              `json:"systemInstructions"`
	Color              api.Nullable[string] `json:"color"`
}

func (in *projectRequest) Validate() error { return in.Color.Check("color") }

type getProjectRequest struct {
	api.IDRequest
	MetadataOnly bool `json:"metadataOnly"`
}

type projectDocumentRequest struct {
	ProjectID  string `json:"projectId"`
	DocumentID string `json:"documentId"`
}

func (in *projectDocumentRequest) Validate() error {
	if err := api.RequireID("projectId", in.ProjectID); err != nil {
		return err
	}
	return api.RequireID("documentId", in.DocumentID)
}

// artifactRequest names an artifact by its id, or a version of one by the
// chat it is in and the reply and call that drew it.
type artifactRequest struct {
	ArtifactID string `json:"artifactId"`
	ThreadID   string `json:"threadId"`
	MessageID  string `json:"messageId"`
	ToolCallID string `json:"toolCallId"`
}

func (in *artifactRequest) Validate() error {
	if in.ArtifactID != "" {
		if in.ThreadID != "" || in.MessageID != "" || in.ToolCallID != "" || !domain.IsArtifactID(in.ArtifactID) {
			return api.Err(400, "BAD_REQUEST", "artifactId must be an artifact's id, named alone")
		}
		return nil
	}
	if err := api.RequireID("threadId", in.ThreadID); err != nil {
		return err
	}
	if err := api.RequireID("messageId", in.MessageID); err != nil {
		return err
	}
	if in.ToolCallID == "" {
		return api.Err(400, "BAD_REQUEST", "toolCallId is required")
	}
	return nil
}

// chatArtifactsRequest names the stored chat whose artifacts are read.
type chatArtifactsRequest struct {
	ThreadID string `json:"threadId"`
}

func (in *chatArtifactsRequest) Validate() error { return api.RequireID("threadId", in.ThreadID) }

type upgradeRequest struct {
	Threads *[]json.RawMessage `json:"threads"`
}
