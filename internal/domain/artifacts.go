package domain

import (
	"encoding/json"
	"regexp"
)

// Artifact is a version of an artifact a reply in a chat drew: the artifact,
// where the version is, and what its card shows, without its source.
type Artifact struct {
	ArtifactID  string  `json:"artifactId"`
	ThreadID    string  `json:"threadId"`
	ThreadTitle string  `json:"threadTitle"`
	ProjectID   *string `json:"projectId"`
	MessageID   string  `json:"messageId"`
	ToolCallID  string  `json:"toolCallId"`
	Title       string  `json:"title"`
	SourceType  string  `json:"sourceType"`
	CreatedAt   string  `json:"createdAt"`
}

// artifactIDPattern is the shape of an artifact's id.
var artifactIDPattern = regexp.MustCompile(`^[0-9a-f]{16}$`)

// IsArtifactID is whether id has the shape of an artifact's id.
func IsArtifactID(id string) bool { return artifactIDPattern.MatchString(id) }

// RevisedArtifact is the id of the artifact a call's arguments revise, or ""
// when they draw a new one.
func RevisedArtifact(arguments string) string {
	var args struct {
		ArtifactID string `json:"artifactId"`
	}
	if json.Unmarshal([]byte(arguments), &args) != nil || !IsArtifactID(args.ArtifactID) {
		return ""
	}
	return args.ArtifactID
}

// DrawnArtifact is an artifact a reply drew, the arguments it drew it with,
// and the artifact they revise, if any.
type DrawnArtifact struct {
	Artifact
	Arguments string
	Revises   string
}

// DrawnArtifacts are the artifacts the replies a chat shows drew, oldest
// first.
func (t *Thread) DrawnArtifacts() []DrawnArtifact {
	drawn := []DrawnArtifact{}
	t.eachArtifact(func(artifact Artifact, arguments string) bool {
		drawn = append(drawn, DrawnArtifact{artifact, arguments, RevisedArtifact(arguments)})
		return true
	})
	return drawn
}

// Artifact is the artifact the chat's reply messageID drew in the call
// toolCallID, and the arguments it was drawn with. A model may name calls
// in different replies alike, so the reply names it too.
func (t *Thread) Artifact(messageID, toolCallID string) (Artifact, string, bool) {
	var found Artifact
	var arguments string
	t.eachArtifact(func(artifact Artifact, args string) bool {
		if artifact.MessageID != messageID || artifact.ToolCallID != toolCallID {
			return true
		}
		found, arguments = artifact, args
		return false
	})
	return found, arguments, arguments != ""
}

// refused is whether a widget call's result says it was not displayed, as
// one whose arguments name an artifact the user does not hold is.
func refused(result json.RawMessage) bool {
	var answer struct {
		Status string `json:"status"`
	}
	return json.Unmarshal(result, &answer) == nil && answer.Status == "error"
}

// eachArtifact visits each artifact call of the replies a chat shows whose
// arguments the widget draws, as its client would draw it, oldest first,
// until visit returns false.
func (t *Thread) eachArtifact(visit func(artifact Artifact, arguments string) bool) {
	var widget *Widget
	for _, w := range WidgetCatalog() {
		if w.Name == ArtifactWidget {
			widget = &w
		}
	}
	if widget == nil {
		return
	}
	for _, m := range t.Messages[min(len(t.Messages), t.HiddenCount):] {
		if m.Role != "assistant" {
			continue
		}
		for _, b := range m.Timeline {
			if b.Type != "tool_call" || b.Name != ArtifactWidget || b.ToolCallID == "" || WidgetFailure(*widget, b.Arguments) != nil || refused(b.Result) {
				continue
			}
			var args struct {
				Title  string `json:"title"`
				Source struct {
					Type string `json:"type"`
				} `json:"source"`
			}
			json.Unmarshal([]byte(b.Arguments), &args)
			artifact := Artifact{ThreadID: t.ID, ThreadTitle: t.Title, ProjectID: t.ProjectID, MessageID: m.ID, ToolCallID: b.ToolCallID, Title: args.Title, SourceType: args.Source.Type, CreatedAt: m.CreatedAt}
			if !visit(artifact, b.Arguments) {
				return
			}
		}
	}
}
