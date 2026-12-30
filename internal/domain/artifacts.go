package domain

import (
	"encoding/json"
	"path"
	"regexp"
	"strings"
	"unicode"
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
	// AttachmentID is the attachment of the reply a file artifact is.
	AttachmentID string `json:"attachmentId,omitempty"`
}

// FileArtifact is the source type of a file a reply gave the user from its
// chat's Bunker, which is listed among the artifacts replies drew.
const FileArtifact = "file"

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
	t.eachArtifact(false, func(artifact Artifact, arguments string) bool {
		drawn = append(drawn, DrawnArtifact{artifact, arguments, RevisedArtifact(arguments)})
		return true
	})
	return drawn
}

// ListedArtifacts are what a list of artifacts shows of a chat, oldest
// first: the artifacts its replies drew, and the files they gave the user
// from the chat's Bunker, each an artifact of its own.
func (t *Thread) ListedArtifacts() []DrawnArtifact {
	listed := []DrawnArtifact{}
	t.eachArtifact(true, func(artifact Artifact, arguments string) bool {
		revises := ""
		if artifact.SourceType != FileArtifact {
			revises = RevisedArtifact(arguments)
		}
		listed = append(listed, DrawnArtifact{artifact, arguments, revises})
		return true
	})
	return listed
}

// Artifact is the artifact the chat's reply messageID drew in the call
// toolCallID, and the arguments it was drawn with. A model may name calls
// in different replies alike, so the reply names it too.
func (t *Thread) Artifact(messageID, toolCallID string) (Artifact, string, bool) {
	var found Artifact
	var arguments string
	t.eachArtifact(false, func(artifact Artifact, args string) bool {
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

// givenFile is the attachment a bunker_export call's result names, when a
// reply the chat shows still holds it with its file.
func (t *Thread) givenFile(result json.RawMessage) *Attachment {
	var given struct {
		AttachmentID string `json:"attachmentId"`
	}
	if json.Unmarshal(result, &given) != nil || given.AttachmentID == "" {
		return nil
	}
	for _, m := range t.shown() {
		for i := range m.Attachments {
			if a := &m.Attachments[i]; a.ID == given.AttachmentID && a.Original != nil {
				return a
			}
		}
	}
	return nil
}

// eachArtifact visits each artifact call of the replies a chat shows whose
// arguments the widget draws, as its client would draw it, oldest first,
// until visit returns false. With files, it visits in their place too the
// bunker_export calls that gave the user a file.
func (t *Thread) eachArtifact(files bool, visit func(artifact Artifact, arguments string) bool) {
	var widget *Widget
	for _, w := range WidgetCatalog() {
		if w.Name == ArtifactWidget {
			widget = &w
		}
	}
	if widget == nil {
		return
	}
	for _, m := range t.shown() {
		if m.Role != "assistant" {
			continue
		}
		for _, b := range m.Timeline {
			if files && b.Type == "tool_call" && b.Name == BunkerExportTool && b.ToolCallID != "" {
				if file := t.givenFile(b.Result); file != nil {
					artifact := Artifact{ThreadID: t.ID, ThreadTitle: t.Title, ProjectID: t.ProjectID, MessageID: m.ID, ToolCallID: b.ToolCallID, Title: file.FileName, SourceType: FileArtifact, CreatedAt: m.CreatedAt, AttachmentID: file.ID}
					if !visit(artifact, b.Arguments) {
						return
					}
				}
				continue
			}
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

var artifactLanguageToExt = map[string]string{
	"python": ".py", "py": ".py", "javascript": ".js", "js": ".js", "jsx": ".jsx",
	"typescript": ".ts", "ts": ".ts", "tsx": ".tsx", "go": ".go", "golang": ".go",
	"rust": ".rs", "rs": ".rs", "ruby": ".rb", "rb": ".rb", "java": ".java",
	"kotlin": ".kt", "kt": ".kt", "swift": ".swift", "c": ".c", "cpp": ".cpp",
	"c++": ".cpp", "csharp": ".cs", "cs": ".cs", "php": ".php", "sql": ".sql",
	"bash": ".sh", "sh": ".sh", "shell": ".sh", "css": ".css", "scss": ".scss",
	"json": ".json", "yaml": ".yaml", "yml": ".yaml", "toml": ".toml", "xml": ".xml",
	"html": ".html", "markdown": ".md", "md": ".md", "svg": ".svg", "r": ".r",
	"lua": ".lua", "text": ".txt", "plaintext": ".txt",
}

// ExtractArtifactSource pulls the text source and metadata out of a
// render_artifact_preview arguments JSON object. URL artifacts have no file
// content and return ok=false.
func ExtractArtifactSource(arguments string) (kind, title, language, filename, content string, ok bool) {
	var parsed struct {
		Title  string `json:"title"`
		Source struct {
			Type     string `json:"type"`
			HTML     string `json:"html"`
			Markdown string `json:"markdown"`
			SVG      string `json:"svg"`
			Mermaid  string `json:"mermaid"`
			Code     string `json:"code"`
			Language string `json:"language"`
			Filename string `json:"filename"`
		} `json:"source"`
	}
	if json.Unmarshal([]byte(arguments), &parsed) != nil {
		return "", "", "", "", "", false
	}
	switch parsed.Source.Type {
	case "html":
		content = parsed.Source.HTML
	case "markdown":
		content = parsed.Source.Markdown
	case "svg":
		content = parsed.Source.SVG
	case "mermaid":
		content = parsed.Source.Mermaid
	case "code":
		content, language, filename = parsed.Source.Code, parsed.Source.Language, parsed.Source.Filename
	default:
		return "", "", "", "", "", false
	}
	if content == "" {
		return "", "", "", "", "", false
	}
	return parsed.Source.Type, parsed.Title, language, filename, content, true
}

func ArtifactSlug(s string) string {
	var b strings.Builder
	prevDash := false
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			if r <= unicode.MaxASCII {
				b.WriteRune(r)
				prevDash = false
				if b.Len() >= 48 {
					break
				}
			}
		} else if !prevDash && b.Len() > 0 {
			b.WriteByte('-')
			prevDash = true
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "artifact"
	}
	return out
}

func ArtifactExtension(kind, language string) string {
	switch kind {
	case "html":
		return ".html"
	case "markdown":
		return ".md"
	case "svg":
		return ".svg"
	case "mermaid":
		return ".mmd"
	case "code":
		if ext, ok := artifactLanguageToExt[strings.ToLower(strings.TrimSpace(language))]; ok {
			return ext
		}
		return ".txt"
	default:
		return ".txt"
	}
}

// ArtifactFilename picks a file name for saving an artifact's source.
func ArtifactFilename(title, kind, language, filename string) string {
	if kind == "code" {
		if base := strings.TrimSpace(filename); base != "" {
			if i := strings.LastIndexAny(base, `/\`); i >= 0 {
				base = base[i+1:]
			}
			base = strings.TrimLeft(strings.TrimSpace(base), ".")
			if base != "" {
				return base
			}
		}
	}
	ext := ArtifactExtension(kind, language)
	base := strings.TrimSpace(title)
	if base != "" {
		if i := strings.LastIndexAny(base, `/\`); i >= 0 {
			base = base[i+1:]
		}
		base = strings.Map(func(r rune) rune {
			if unicode.IsControl(r) || r == '/' || r == '\\' {
				return '_'
			}
			return r
		}, strings.TrimSpace(base))
		base = strings.TrimLeft(base, ".")
	}
	if base == "" {
		base = "artifact"
	}
	if strings.EqualFold(path.Ext(base), ext) {
		return base
	}
	return base + ext
}
