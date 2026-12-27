package engine

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

const (
	bunkerPublishArtifactTool = domain.BunkerPublishArtifactTool
	// MaxBunkerArtifact bounds a UTF-8 text file published via
	// bunker_publish_artifact so the resulting artifact fits inside
	// maxArtifactRead and keeps follow-up turns within the context window.
	MaxBunkerArtifact = 256 << 10
)

const bunkerArtifactInstructions = "For substantial HTML pages, SVG illustrations, Mermaid diagrams, Markdown documents, or complete code files you build or edit in the Bunker, publish them to the user's inline artifact preview with bunker_publish_artifact (passing artifactId to revise an existing artifact) instead of printing the full source into render_artifact_preview."

var bunkerPublishArtifactDeclaration = api.Raw(api.Object{"type": "function", "function": api.Object{
	"name": bunkerPublishArtifactTool,
	"description": "Publish a UTF-8 text file from this chat's working directory in a Tinfoil Bunker as an inline artifact preview (HTML, Markdown, SVG, Mermaid, or complete code file) that the user can open at full size, save, and revise. " +
		"Prefer this over streaming large source files into render_artifact_preview when you build, test, or edit the file in the Bunker. " +
		"Pass artifactId to publish a new version of an existing artifact (from this chat or another); omit artifactId to create a new artifact. " +
		fmt.Sprintf("A file may be at most %d KB and must be UTF-8 text; use bunker_export for binary or larger downloadable files. ", MaxBunkerArtifact>>10) +
		"The result is JSON with artifactId, title, kind, path, and size in bytes.",
	"parameters": api.Object{"type": "object", "properties": api.Object{
		"path":        api.Object{"type": "string", "description": "The UTF-8 text file's path, relative to the working directory."},
		"title":       api.Object{"type": "string", "description": "Short title shown on the artifact card."},
		"kind":        api.Object{"type": "string", "enum": []string{"html", "markdown", "svg", "mermaid", "code"}, "description": "Artifact preview type matching the file's contents."},
		"summary":     api.Object{"type": "string", "description": "What is being published, in a few plain words for the user, such as \"Publishing the Q4 revenue dashboard\". No code."},
		"language":    api.Object{"type": "string", "description": "Programming language for kind \"code\" (for example \"python\" or \"tsx\"). Inferred from the file extension when omitted."},
		"filename":    api.Object{"type": "string", "description": "Optional display filename for kind \"code\"; defaults to the file's basename."},
		"description": api.Object{"type": "string", "description": "Optional short description shown on the artifact card."},
		"footer":      api.Object{"type": "string", "description": "Optional small footnote text shown on the artifact card."},
		"artifactId":  api.Object{"type": "string", "pattern": "^[0-9a-f]{16}$", "description": "Omit to create a new artifact. Pass an existing artifact's 16-hex-character id to publish a revised version of it."},
	}, "required": []string{"path", "title", "kind", "summary"}},
}})

// publishedArtifact is what the model reads of an artifact published by
// bunker_publish_artifact: BunkerPublishArtifactResult in the protocol.
type publishedArtifact struct {
	ArtifactID string `json:"artifactId"`
	Title      string `json:"title"`
	Kind       string `json:"kind"`
	Path       string `json:"path"`
	Size       int    `json:"size"`
}

const (
	missingArtifactPath    = "bunker_publish_artifact needs a path: call it again with the file's path in the working directory."
	missingArtifactTitle   = "bunker_publish_artifact needs a title: call it again with a short title for the artifact card."
	missingArtifactSummary = "bunker_publish_artifact needs a summary: call it again with a few plain words for the user saying what is being published, with no code."
	invalidArtifactKind    = "kind must be one of html, markdown, svg, mermaid, or code."
	invalidArtifactIDArg   = "artifactId must be a 16-character lowercase hex artifact id, or omitted to create a new artifact."
	missingArtifactLang    = "kind \"code\" needs a language (such as \"python\" or \"tsx\") when it cannot be inferred from the file extension."
	unsafeArtifactPath     = "The path must name a file inside the working directory, relative to it."
	noArtifactFile         = "There is no file at %q in the working directory."
	notRegularArtifactFile = "%q is not a regular file in the working directory, so it could not be published."
	emptyArtifactFile      = "The file at %q is empty, so it could not be published as an artifact."
	artifactTooLarge       = "The file is larger than %d KB, so it could not be published as an inline artifact preview. Make it smaller or share it as a downloadable file with bunker_export."
	binaryArtifactFile     = "The file at %q is not valid UTF-8 text, so it cannot be published as an inline artifact preview. Use bunker_export to share binary files."
	artifactWidgetRefused  = "The artifact preview could not be created: %s"
)

// bunkerArtifactFile is a file-backed artifact staged into the chat's Bunker
// working directory so remote_bash can inspect, test, or edit it in place.
type bunkerArtifactFile struct {
	artifactID   string
	name         string
	content      []byte
	prevContents [][]byte
	force        bool
}

var codeExtToLanguage = map[string]string{
	".py": "python", ".js": "javascript", ".mjs": "javascript", ".cjs": "javascript",
	".jsx": "jsx", ".ts": "typescript", ".tsx": "tsx", ".go": "go", ".rs": "rust",
	".rb": "ruby", ".java": "java", ".kt": "kotlin", ".swift": "swift", ".c": "c",
	".h": "c", ".cc": "cpp", ".cpp": "cpp", ".hpp": "cpp", ".cs": "csharp",
	".php": "php", ".sql": "sql", ".sh": "bash", ".bash": "bash", ".zsh": "bash",
	".css": "css", ".scss": "scss", ".json": "json", ".yaml": "yaml", ".yml": "yaml",
	".toml": "toml", ".xml": "xml", ".html": "html", ".htm": "html", ".md": "markdown",
	".svg": "svg", ".txt": "text", ".dockerfile": "dockerfile", ".r": "r", ".lua": "lua",
}

var languageToExt = map[string]string{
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

func inferCodeLanguage(filePath, filename string) string {
	for _, candidate := range []string{filename, filePath} {
		if ext := strings.ToLower(path.Ext(strings.TrimSpace(candidate))); ext != "" {
			if lang, ok := codeExtToLanguage[ext]; ok {
				return lang
			}
		}
	}
	return ""
}

// extractArtifactSource pulls the text source and metadata out of a
// render_artifact_preview arguments JSON object. URL artifacts have no file
// content and return ok=false.
func extractArtifactSource(arguments string) (kind, title, language, filename, content string, ok bool) {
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

func artifactSlug(s string) string {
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

func artifactExtension(kind, language string) string {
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
		if ext, ok := languageToExt[strings.ToLower(strings.TrimSpace(language))]; ok {
			return ext
		}
		return ".txt"
	default:
		return ".txt"
	}
}

func artifactBunkerName(artifactID, title, kind, language, filename string) string {
	prefix := "artifact-" + artifactID[:min(8, len(artifactID))] + "-"
	if kind == "code" && strings.TrimSpace(filename) != "" {
		return safeName(prefix + safeName(filename))
	}
	return safeName(prefix + artifactSlug(title) + artifactExtension(kind, language))
}

// bunkerArtifactFiles collects the latest version of each file-backed artifact
// drawn in this chat (skipping artifacts revised in another chat) and returns
// the files to stage into the chat's Bunker working directory plus a map from
// each staged artifact's latest drawing to its Bunker filename.
func bunkerArtifactFiles(drawn []domain.DrawnArtifact, ids map[drawing]string, changed map[string]domain.Artifact, taken map[string]bool) ([]bunkerArtifactFile, map[drawing]string, map[string]string) {
	type latestState struct {
		id           string
		latestDraw   drawing
		title        string
		kind         string
		language     string
		filename     string
		content      []byte
		prevContents [][]byte
	}
	var order []string
	byID := map[string]*latestState{}
	for _, a := range drawn {
		d := drawing{a.MessageID, a.ToolCallID}
		id := ids[d]
		if id == "" {
			continue
		}
		if _, modifiedElsewhere := changed[id]; modifiedElsewhere {
			continue
		}
		kind, title, language, filename, content, ok := extractArtifactSource(a.Arguments)
		if !ok {
			continue
		}
		st := byID[id]
		if st == nil {
			order = append(order, id)
			byID[id] = &latestState{
				id:         id,
				latestDraw: d,
				title:      title,
				kind:       kind,
				language:   language,
				filename:   filename,
				content:    []byte(content),
			}
			continue
		}
		st.prevContents = append(st.prevContents, st.content)
		st.latestDraw = d
		st.title, st.kind, st.language, st.filename = title, kind, language, filename
		st.content = []byte(content)
	}
	files := make([]bunkerArtifactFile, 0, len(order))
	latestPaths := make(map[drawing]string, len(order))
	idToName := make(map[string]string, len(order))
	used := make(map[string]bool, len(taken)+len(order))
	for name := range taken {
		used[name] = true
	}
	for _, id := range order {
		st := byID[id]
		base := artifactBunkerName(st.id, st.title, st.kind, st.language, st.filename)
		name := base
		for n := 2; used[name]; n++ {
			ext := path.Ext(base)
			stem := strings.TrimSuffix(base, ext)
			name = safeName(fmt.Sprintf("%s-%d%s", stem, n, ext))
		}
		used[name] = true
		files = append(files, bunkerArtifactFile{
			artifactID:   st.id,
			name:         name,
			content:      st.content,
			prevContents: st.prevContents,
		})
		latestPaths[st.latestDraw] = name
		idToName[st.id] = name
	}
	return files, latestPaths, idToName
}

// stageArtifact queues an artifact read via read_artifact to be written into
// the chat's Bunker working directory before the next Bunker tool runs, without
// waking a stopped Bunker if the run never calls one.
func (b *runBunker) stageArtifact(artifactID, title, kind, language, filename string, content []byte) string {
	b.pendingMu.Lock()
	defer b.pendingMu.Unlock()
	if b.artifactNames == nil {
		b.artifactNames = map[string]string{}
	}
	name := b.artifactNames[artifactID]
	if name == "" {
		used := map[string]bool{}
		for _, f := range b.files {
			used[f.name] = true
			if f.textName != "" {
				used[f.textName] = true
			}
		}
		for _, existing := range b.artifactNames {
			used[existing] = true
		}
		base := artifactBunkerName(artifactID, title, kind, language, filename)
		name = base
		for n := 2; used[name]; n++ {
			ext := path.Ext(base)
			stem := strings.TrimSuffix(base, ext)
			name = safeName(fmt.Sprintf("%s-%d%s", stem, n, ext))
		}
		b.artifactNames[artifactID] = name
	}
	entry := bunkerArtifactFile{
		artifactID: artifactID,
		name:       name,
		content:    slices.Clone(content),
		force:      true,
	}
	for i := range b.pendingArtifacts {
		if b.pendingArtifacts[i].name == name {
			b.pendingArtifacts[i] = entry
			return name
		}
	}
	b.pendingArtifacts = append(b.pendingArtifacts, entry)
	return name
}

func (b *runBunker) copyChatArtifacts(ctx context.Context, session bunker.Session, existing map[string]int64, total *int, missed *[]string) error {
	for i := range b.artifacts {
		a := &b.artifacts[i]
		size, there := existing[a.name]
		if there {
			file, err := session.GetFile(ctx, b.chatID, a.name)
			if err == nil {
				disk, readErr := io.ReadAll(io.LimitReader(file, maxCopiedFile+1))
				file.Close()
				if readErr == nil {
					if bytes.Equal(disk, a.content) {
						clear(disk)
						continue
					}
					isPriorVersion := false
					for _, prev := range a.prevContents {
						if bytes.Equal(disk, prev) {
							isPriorVersion = true
							break
						}
					}
					clear(disk)
					if !isPriorVersion {
						// Preserve custom edits left in the working directory; report so the model knows.
						_ = size
						*missed = append(*missed, a.name)
						continue
					}
				} else {
					clear(disk)
					if ctx.Err() != nil || errors.Is(readErr, bunker.ErrUnavailable) {
						return cmp.Or(ctx.Err(), readErr)
					}
					*missed = append(*missed, a.name)
					continue
				}
			} else {
				if ctx.Err() != nil || errors.Is(err, bunker.ErrUnavailable) {
					return cmp.Or(ctx.Err(), err)
				}
				*missed = append(*missed, a.name)
				continue
			}
		}
		if len(a.content) <= maxCopiedFile && *total+len(a.content) <= maxCopiedRun {
			err := session.PutFile(ctx, b.chatID, a.name, bytes.NewReader(a.content))
			if err == nil {
				*total += len(a.content)
				existing[a.name] = int64(len(a.content))
				continue
			}
			if ctx.Err() != nil || errors.Is(err, bunker.ErrUnavailable) {
				return err
			}
			slog.Warn("an artifact could not be copied into the Bunker", "error", err)
		}
		*missed = append(*missed, a.name)
	}
	return nil
}

func (b *runBunker) copyPendingArtifacts(ctx context.Context, session bunker.Session) error {
	for {
		b.pendingMu.Lock()
		if len(b.pendingArtifacts) == 0 {
			b.pendingMu.Unlock()
			return nil
		}
		next := b.pendingArtifacts[0]
		b.pendingMu.Unlock()

		if len(next.content) <= maxCopiedFile {
			err := session.PutFile(ctx, b.chatID, next.name, bytes.NewReader(next.content))
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, bunker.ErrUnavailable) {
					return err
				}
				slog.Warn("a read artifact could not be staged into the Bunker", "error", err)
				b.notCopied = append(b.notCopied, next.name)
			}
		} else {
			b.notCopied = append(b.notCopied, next.name)
		}

		b.pendingMu.Lock()
		if len(b.pendingArtifacts) > 0 && b.pendingArtifacts[0].name == next.name && bytes.Equal(b.pendingArtifacts[0].content, next.content) {
			b.pendingArtifacts = b.pendingArtifacts[1:]
		}
		b.pendingMu.Unlock()
	}
}

func callBunkerPublishArtifact(ctx context.Context, out *Stream, set *Toolset, call ToolCall) json.RawMessage {
	var args struct {
		Path        string `json:"path"`
		Title       string `json:"title"`
		Kind        string `json:"kind"`
		Summary     string `json:"summary"`
		Language    string `json:"language"`
		Filename    string `json:"filename"`
		Description string `json:"description"`
		Footer      string `json:"footer"`
		ArtifactID  string `json:"artifactId"`
	}
	_ = json.Unmarshal([]byte(domain.HistoryArgs(call.Args)), &args)

	pathArg := strings.TrimSpace(args.Path)
	title := strings.TrimSpace(args.Title)
	kind := strings.TrimSpace(args.Kind)
	summary := strings.TrimSpace(args.Summary)
	artifactID := strings.TrimSpace(args.ArtifactID)
	language := strings.TrimSpace(args.Language)
	filename := strings.TrimSpace(args.Filename)
	description := strings.TrimSpace(args.Description)
	footer := strings.TrimSpace(args.Footer)

	fail := func(errMsg string) json.RawMessage {
		return answerBunkerCall(out, call, encodeCompact(bunkerToolFailure{Error: errMsg}), set.bunker.metadata(nil))
	}

	switch {
	case pathArg == "":
		return fail(missingArtifactPath)
	case title == "":
		return fail(missingArtifactTitle)
	case summary == "":
		return fail(missingArtifactSummary)
	case !slices.Contains([]string{"html", "markdown", "svg", "mermaid", "code"}, kind):
		return fail(invalidArtifactKind)
	case artifactID != "" && !domain.IsArtifactID(artifactID):
		return fail(invalidArtifactIDArg)
	}

	name, ok := exportPath(set.bunker.chatID, pathArg)
	if !ok {
		return fail(unsafeArtifactPath)
	}
	if kind == "code" {
		if filename == "" {
			filename = path.Base(name)
		}
		if language == "" {
			language = inferCodeLanguage(name, filename)
		}
		if language == "" {
			return fail(missingArtifactLang)
		}
	}

	if artifactID != "" && set.artifacts != nil {
		if exists, err := set.artifacts.Exists(ctx, artifactID); err == nil && !exists {
			return fail(fmt.Sprintf(unknownArtifact, artifactID))
		}
	}

	var data []byte
	err := set.bunker.use(ctx, func(session bunker.Session) error {
		file, err := session.GetFile(ctx, set.bunker.chatID, name)
		if err == nil {
			data, err = io.ReadAll(io.LimitReader(file, MaxBunkerArtifact+1))
			file.Close()
		}
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, bunker.ErrNotFile) {
			return errors.Join(errKept, err)
		}
		return err
	})
	defer clear(data)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return fail(fmt.Sprintf(noArtifactFile, name))
	case errors.Is(err, bunker.ErrNotFile):
		return fail(fmt.Sprintf(notRegularArtifactFile, name))
	case err != nil:
		return answerBunkerCall(out, call, encodeCompact(set.bunker.failure(ctx, err, bunkerPublishArtifactTool)), set.bunker.metadata(nil))
	case len(data) == 0:
		return fail(fmt.Sprintf(emptyArtifactFile, name))
	case len(data) > MaxBunkerArtifact:
		return fail(fmt.Sprintf(artifactTooLarge, MaxBunkerArtifact>>10))
	case !utf8.Valid(data) || bytes.ContainsRune(data, 0):
		return fail(fmt.Sprintf(binaryArtifactFile, name))
	}

	content := string(data)
	if set.verifyCitations != nil {
		if err := set.verifyCitations(kind, content); err != nil {
			return fail(err.Error())
		}
	}
	var source api.Object
	switch kind {
	case "html":
		source = api.Object{"type": "html", "html": content}
	case "markdown":
		source = api.Object{"type": "markdown", "markdown": content}
	case "svg":
		source = api.Object{"type": "svg", "svg": content}
	case "mermaid":
		source = api.Object{"type": "mermaid", "mermaid": content}
	case "code":
		source = api.Object{"type": "code", "code": content, "language": language}
		if filename != "" {
			source["filename"] = filename
		}
	}
	payload := api.Object{"title": title, "source": source}
	if description != "" {
		payload["description"] = description
	}
	if footer != "" {
		payload["footer"] = footer
	}
	if artifactID != "" {
		payload["artifactId"] = artifactID
	}
	widgetArgs := string(api.Raw(payload))
	if w, ok := set.Widgets[domain.ArtifactWidget]; ok {
		if failure := domain.WidgetFailure(w, widgetArgs); failure != nil {
			return fail(fmt.Sprintf(artifactWidgetRefused, string(failure)))
		}
	}

	previewCallID := "art_" + api.Token()
	shown, _, refused := drawArtifact(ctx, set.artifacts, out.replyID, ToolCall{ID: previewCallID, Name: domain.ArtifactWidget, Args: widgetArgs})
	if refused != nil {
		var reason struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(refused, &reason)
		return fail(cmp.Or(reason.Error, string(refused)))
	}
	publishedID := api.Str(api.Obj(shown)["artifactId"])
	if publishedID == "" {
		publishedID = artifactID
	}
	result := encodeCompact(publishedArtifact{
		ArtifactID: publishedID,
		Title:      title,
		Kind:       kind,
		Path:       name,
		Size:       len(data),
	})

	// Finish the bunker_publish_artifact step first, then emit the standard
	// render_artifact_preview block so all clients render the inline preview
	// card and store.SaveThread persists and indexes the artifact version.
	set.markPublished(call.ID)
	reply := answerBunkerCall(out, call, result, set.bunker.metadata(nil))
	out.emit(domain.ToolCallStart{ToolCallID: previewCallID, ToolCallName: domain.ArtifactWidget, ParentMessageID: out.replyID})
	out.emit(domain.ToolCallArgs{ToolCallID: previewCallID, Delta: widgetArgs})
	out.emit(domain.ToolCallEnd{ToolCallID: previewCallID})
	out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: previewCallID, Role: "tool", Content: api.Raw(shown)})
	return reply
}
