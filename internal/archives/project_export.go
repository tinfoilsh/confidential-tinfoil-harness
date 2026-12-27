package archives

import (
	"archive/zip"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

const (
	ProjectExportFormat    = "tinfoil-project-export"
	projectExportVersion   = 1
	maxProjectArchiveSlug  = 64
	maxChatSlug            = 60
	maxArtifactSlug        = 60
	defaultProjectSlug     = "tinfoil-project"
	projectReadmePath      = "README.md"
	projectMetadataPath    = "project.json"
	projectArtifactsIndex  = "artifacts/artifacts.json"
	projectDocumentsDir    = "documents"
	projectChatsDir        = "chats"
	projectChatAttachDir   = "chats/attachments"
	projectArtifactsDir    = "artifacts"
	projectArtifactHistDir = "artifacts/history"
)

var artifactCodeExtensions = map[string]string{
	"bash":       ".sh",
	"c":          ".c",
	"c++":        ".cpp",
	"cpp":        ".cpp",
	"csharp":     ".cs",
	"cs":         ".cs",
	"css":        ".css",
	"csv":        ".csv",
	"go":         ".go",
	"golang":     ".go",
	"graphql":    ".graphql",
	"html":       ".html",
	"java":       ".java",
	"javascript": ".js",
	"js":         ".js",
	"json":       ".json",
	"jsx":        ".jsx",
	"kotlin":     ".kt",
	"kt":         ".kt",
	"latex":      ".tex",
	"lua":        ".lua",
	"markdown":   ".md",
	"md":         ".md",
	"php":        ".php",
	"py":         ".py",
	"python":     ".py",
	"r":          ".r",
	"rb":         ".rb",
	"rs":         ".rs",
	"ruby":       ".rb",
	"rust":       ".rs",
	"scss":       ".scss",
	"sh":         ".sh",
	"shell":      ".sh",
	"sql":        ".sql",
	"svg":        ".svg",
	"swift":      ".swift",
	"tex":        ".tex",
	"toml":       ".toml",
	"ts":         ".ts",
	"tsx":        ".tsx",
	"typescript": ".ts",
	"xml":        ".xml",
	"yaml":       ".yaml",
	"yml":        ".yml",
	"zsh":        ".sh",
}

type ProjectExportManifest struct {
	Format      string              `json:"format"`
	Version     int                 `json:"version"`
	ExportID    string              `json:"export_id"`
	ProjectID   string              `json:"project_id"`
	ProjectName string              `json:"project_name"`
	CreatedAt   string              `json:"created_at"`
	Complete    bool                `json:"complete"`
	Counts      ProjectExportCounts `json:"counts"`
	Files       []backupFile        `json:"files"`
	Omissions   []BackupOmission    `json:"omissions"`
}

type ProjectExportCounts struct {
	Documents        int `json:"documents"`
	Chats            int `json:"chats"`
	Attachments      int `json:"attachments"`
	Artifacts        int `json:"artifacts"`
	ArtifactVersions int `json:"artifact_versions"`
	Files            int `json:"files"`
}

type projectExportMetadata struct {
	Format     string                  `json:"format"`
	Version    int                     `json:"version"`
	ExportedAt string                  `json:"exportedAt"`
	Project    projectExportHeader     `json:"project"`
	Documents  []projectExportDocument `json:"documents"`
	Chats      []projectExportChatRef  `json:"chats"`
	Artifacts  []projectExportArtifact `json:"artifacts"`
}

type projectExportHeader struct {
	ID                 string `json:"id"`
	Name               string `json:"name"`
	Description        string `json:"description"`
	SystemInstructions string `json:"systemInstructions"`
	Color              string `json:"color"`
	CreatedAt          string `json:"createdAt"`
	UpdatedAt          string `json:"updatedAt"`
}

type projectExportDocument struct {
	ID          string `json:"id"`
	Filename    string `json:"filename"`
	ContentType string `json:"contentType"`
	SizeBytes   int    `json:"sizeBytes"`
	CreatedAt   string `json:"createdAt"`
	UpdatedAt   string `json:"updatedAt"`
	Path        string `json:"path,omitempty"`
	HasOriginal bool   `json:"hasOriginal"`
}

type projectExportChatRef struct {
	ID               string  `json:"id"`
	Title            string  `json:"title"`
	CreatedAt        string  `json:"createdAt"`
	UpdatedAt        string  `json:"updatedAt"`
	Model            string  `json:"model"`
	WebSearchEnabled bool    `json:"webSearchEnabled"`
	Pinned           bool    `json:"pinned"`
	PresetID         *string `json:"presetId"`
	MessageCount     int     `json:"messageCount"`
	MarkdownPath     string  `json:"markdownPath"`
	JSONPath         string  `json:"jsonPath"`
}

type projectExportChat struct {
	ID               string                 `json:"id"`
	Title            string                 `json:"title"`
	CreatedAt        string                 `json:"createdAt"`
	UpdatedAt        string                 `json:"updatedAt"`
	Model            string                 `json:"model"`
	WebSearchEnabled bool                   `json:"webSearchEnabled"`
	Pinned           bool                   `json:"pinned"`
	PresetID         *string                `json:"presetId"`
	Messages         []projectExportMessage `json:"messages"`
}

type projectExportMessage struct {
	ID               string                        `json:"id"`
	Role             string                        `json:"role"`
	CreatedAt        string                        `json:"createdAt"`
	Quote            string                        `json:"quote,omitempty"`
	Content          string                        `json:"content"`
	Thinking         string                        `json:"thinking,omitempty"`
	Model            string                        `json:"model,omitempty"`
	ModelDisplayName string                        `json:"modelDisplayName,omitempty"`
	Annotations      []domain.Annotation           `json:"annotations,omitempty"`
	Attachments      []projectExportChatAttachment `json:"attachments,omitempty"`
	Artifacts        []projectExportMessageArt     `json:"artifacts,omitempty"`
}

type projectExportChatAttachment struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"`
	Filename    string `json:"filename"`
	MimeType    string `json:"mimeType,omitempty"`
	SizeBytes   int64  `json:"sizeBytes,omitempty"`
	Path        string `json:"path,omitempty"`
	TextContent string `json:"textContent,omitempty"`
}

type projectExportMessageArt struct {
	ArtifactID string `json:"artifactId"`
	Title      string `json:"title"`
	SourceType string `json:"sourceType"`
	ToolCallID string `json:"toolCallId"`
}

type projectExportArtifact struct {
	ArtifactID       string                         `json:"artifactId"`
	Title            string                         `json:"title"`
	Description      string                         `json:"description,omitempty"`
	Footer           string                         `json:"footer,omitempty"`
	SourceType       string                         `json:"sourceType"`
	Language         string                         `json:"language,omitempty"`
	Filename         string                         `json:"filename,omitempty"`
	Path             string                         `json:"path"`
	ThreadID         string                         `json:"threadId"`
	ThreadTitle      string                         `json:"threadTitle"`
	MessageID        string                         `json:"messageId"`
	ToolCallID       string                         `json:"toolCallId"`
	CreatedAt        string                         `json:"createdAt"`
	Version          int                            `json:"version"`
	TotalVersions    int                            `json:"totalVersions"`
	PreviousVersions []projectExportArtifactVersion `json:"previousVersions,omitempty"`
}

type projectExportArtifactVersion struct {
	Version    int    `json:"version"`
	Path       string `json:"path"`
	ThreadID   string `json:"threadId"`
	MessageID  string `json:"messageId"`
	ToolCallID string `json:"toolCallId"`
	CreatedAt  string `json:"createdAt"`
}

type parsedArtifactArgs struct {
	Title       string `json:"title"`
	Description string `json:"description"`
	Footer      string `json:"footer"`
	Source      struct {
		Type     string `json:"type"`
		URL      string `json:"url"`
		HTML     string `json:"html"`
		Markdown string `json:"markdown"`
		SVG      string `json:"svg"`
		Mermaid  string `json:"mermaid"`
		Code     string `json:"code"`
		Language string `json:"language"`
		Filename string `json:"filename"`
	} `json:"source"`
}

type collectedArtifact struct {
	artifactID  string
	threadID    string
	threadTitle string
	messageID   string
	toolCallID  string
	createdAt   string
	args        parsedArtifactArgs
}

type projectArchiveWriter struct {
	zip       *zip.Writer
	out       *archiveResponse
	used      map[string]bool
	files     []backupFile
	omissions []BackupOmission
	counts    ProjectExportCounts
}

func newProjectArchiveWriter(out *archiveResponse) *projectArchiveWriter {
	return &projectArchiveWriter{
		zip:       zip.NewWriter(out),
		out:       out,
		used:      map[string]bool{},
		files:     []backupFile{},
		omissions: []BackupOmission{},
	}
}

func (w *projectArchiveWriter) add(kind, entryPath string, data []byte, compress bool) error {
	if err := writeEntry(w.zip, entryPath, data, compress); err != nil {
		return err
	}
	w.files = append(w.files, backupFile{
		Path:      entryPath,
		Kind:      kind,
		SHA256:    api.HashHex(data),
		SizeBytes: int64(len(data)),
	})
	return nil
}

func (w *projectArchiveWriter) addJSON(kind, entryPath string, value any) error {
	encoded, err := indentedJSON(value, "")
	if err != nil {
		return err
	}
	return w.add(kind, entryPath, append(encoded, '\n'), true)
}

func (w *projectArchiveWriter) omit(omission BackupOmission) {
	w.omissions = append(w.omissions, omission)
}

func (w *projectArchiveWriter) unique(dir, name string) string {
	clean := sanitizeFilename(name, "file")
	base := path.Join(dir, clean)
	if !w.used[base] {
		w.used[base] = true
		return base
	}
	ext := path.Ext(clean)
	stem := strings.TrimSuffix(clean, ext)
	for suffix := 2; ; suffix++ {
		candidate := path.Join(dir, fmt.Sprintf("%s-%d%s", stem, suffix, ext))
		if !w.used[candidate] {
			w.used[candidate] = true
			return candidate
		}
	}
}

func (w *projectArchiveWriter) uniquePair(dir, stem string) (mdPath, jsonPath, baseSlug string) {
	slug := slugify(stem, "chat", maxChatSlug)
	for suffix := 1; ; suffix++ {
		name := slug
		if suffix > 1 {
			name = fmt.Sprintf("%s-%d", slug, suffix)
		}
		md := path.Join(dir, name+".md")
		js := path.Join(dir, name+".json")
		if !w.used[md] && !w.used[js] {
			w.used[md], w.used[js] = true, true
			return md, js, name
		}
	}
}

func (ar *Service) writeProjectExport(ctx context.Context, p *auth.Principal, key auth.ContentKey, project domain.Project, out *archiveResponse, started time.Time) (err error) {
	w := newProjectArchiveWriter(out)
	defer func() {
		logFailedExport(ctx, "project", started, w.counts.Chats, err)
	}()

	if err := ar.renewGrant(ctx, p, &key); err != nil {
		return err
	}
	docs, err := ar.Store.ProjectDocuments(ctx, p, key, project.ID, func(row string, _ error) error {
		w.omit(BackupOmission{
			Kind:           "project_document",
			SourceID:       strings.TrimPrefix(row, project.ID+"/"),
			ParentSourceID: project.ID,
			Category:       "invalid",
			Reason:         "row_unreadable",
		})
		return nil
	})
	if err != nil {
		return err
	}

	meta := projectExportMetadata{
		Format:     ProjectExportFormat,
		Version:    projectExportVersion,
		ExportedAt: archiveTime(api.Now()),
		Project: projectExportHeader{
			ID:                 project.ID,
			Name:               project.Name,
			Description:        project.Description,
			SystemInstructions: project.SystemInstructions,
			Color:              domain.ValueOr(project.Color, ""),
			CreatedAt:          project.CreatedAt,
			UpdatedAt:          project.UpdatedAt,
		},
		Documents: []projectExportDocument{},
		Chats:     []projectExportChatRef{},
		Artifacts: []projectExportArtifact{},
	}

	for _, doc := range docs {
		exportedDoc := projectExportDocument{
			ID:          doc.ID,
			Filename:    doc.Filename,
			ContentType: doc.ContentType,
			SizeBytes:   doc.SizeBytes,
			CreatedAt:   doc.CreatedAt,
			UpdatedAt:   doc.UpdatedAt,
		}
		var docData []byte
		if doc.File != nil {
			data, readErr := readStored(ctx, func() ([]byte, error) { return ar.Store.DocumentFile(ctx, p, &doc) })
			if missing(readErr) {
				w.omit(BackupOmission{
					Kind:           "original_file",
					SourceID:       doc.ID,
					ParentSourceID: project.ID,
					Category:       "unavailable",
					Reason:         "attachment_unreadable",
				})
			} else if readErr != nil {
				return readErr
			} else {
				docData = data
				exportedDoc.HasOriginal = true
			}
		}
		switch {
		case exportedDoc.HasOriginal:
			entryPath := w.unique(projectDocumentsDir, doc.Filename)
			if err := w.add("documents", entryPath, docData, shouldCompress(entryPath)); err != nil {
				return err
			}
			exportedDoc.Path = entryPath
		case strings.TrimSpace(doc.Content) != "":
			entryPath := w.unique(projectDocumentsDir, fallbackTextFilename(doc.Filename))
			if err := w.add("documents", entryPath, []byte(doc.Content), true); err != nil {
				return err
			}
			exportedDoc.Path = entryPath
		}
		meta.Documents = append(meta.Documents, exportedDoc)
		w.counts.Documents++
	}

	var collectedArtifacts []collectedArtifact
	err = ar.eachStoredChatInProject(ctx, p, &key, project.ID, func(id string) {
		w.omit(BackupOmission{
			Kind:           "cloud_chat",
			SourceID:       id,
			ParentSourceID: project.ID,
			Category:       "invalid",
			Reason:         "row_unreadable",
		})
	}, func(t *domain.Thread) bool {
		return domain.ValueOr(t.ProjectID, "") != project.ID
	}, func(t *domain.Thread, image func(*domain.Attachment) ([]byte, error), document func(*domain.Attachment) error) error {
		datePrefix := chatDatePrefix(t.CreatedAt, t.UpdatedAt)
		stem := slugify(t.Title, "untitled-chat", maxChatSlug)
		if datePrefix != "" {
			stem = datePrefix + "-" + stem
		}
		mdPath, jsonPath, chatSlug := w.uniquePair(projectChatsDir, stem)
		attachDir := path.Join(projectChatAttachDir, chatSlug)

		drawnByMessage := map[string][]projectExportMessageArt{}
		for _, drawn := range t.DrawnArtifacts() {
			var parsed parsedArtifactArgs
			if json.Unmarshal([]byte(drawn.Arguments), &parsed) != nil {
				continue
			}
			artID, idErr := store.DrawnArtifactID(key, t.ID, drawn.MessageID, drawn.ToolCallID, drawn.Arguments)
			if idErr != nil {
				return idErr
			}
			title := cmp.Or(strings.TrimSpace(parsed.Title), strings.TrimSpace(drawn.Title), "Untitled artifact")
			sourceType := cmp.Or(parsed.Source.Type, drawn.SourceType)
			collectedArtifacts = append(collectedArtifacts, collectedArtifact{
				artifactID:  artID,
				threadID:    t.ID,
				threadTitle: t.Title,
				messageID:   drawn.MessageID,
				toolCallID:  drawn.ToolCallID,
				createdAt:   drawn.CreatedAt,
				args:        parsed,
			})
			drawnByMessage[drawn.MessageID] = append(drawnByMessage[drawn.MessageID], projectExportMessageArt{
				ArtifactID: artID,
				Title:      title,
				SourceType: sourceType,
				ToolCallID: drawn.ToolCallID,
			})
		}

		exportedChat := projectExportChat{
			ID:               t.ID,
			Title:            t.Title,
			CreatedAt:        t.CreatedAt,
			UpdatedAt:        t.UpdatedAt,
			Model:            t.Model,
			WebSearchEnabled: t.WebSearchEnabled,
			Pinned:           t.Pinned,
			PresetID:         t.PresetID,
			Messages:         []projectExportMessage{},
		}

		for _, m := range t.Messages {
			if m.Role == domain.CompactionRole {
				continue
			}
			msg := projectExportMessage{
				ID:               m.ID,
				Role:             m.Role,
				CreatedAt:        m.CreatedAt,
				Quote:            m.Quote,
				Content:          m.Content,
				Model:            m.Model,
				ModelDisplayName: m.ModelDisplayName,
				Annotations:      m.Annotations,
				Artifacts:        drawnByMessage[m.ID],
			}
			if m.Role == "assistant" {
				msg.Content = cmp.Or(m.Content, TimelineText(m.Timeline, "content"))
				msg.Thinking = TimelineText(m.Timeline, "thinking")
			}

			for j, a := range m.Attachments {
				attachID := cmp.Or(a.ID, fmt.Sprintf("%s-%d", m.ID, j))
				if !a.IsImage() && !a.HasContent() && a.StorageKey() != "" {
					if readErr := document(&a); missing(readErr) {
						w.omit(BackupOmission{
							Kind:           "attachment",
							SourceID:       attachID,
							ParentSourceID: t.ID,
							Category:       "unavailable",
							Reason:         "attachment_unreadable",
						})
					} else if readErr != nil {
						return readErr
					}
				}
				att := projectExportChatAttachment{
					ID:          a.ID,
					Kind:        a.Kind,
					Filename:    a.FileName,
					MimeType:    a.MimeType,
					SizeBytes:   domain.ValueOr(a.Size, 0),
					TextContent: exportDocumentText(a.TextContent, a.Pages),
				}
				var fileBytes []byte
				var fileName string
				switch {
				case a.Original != nil:
					data, readErr := image(originalBlob(a.Original))
					if missing(readErr) {
						w.omit(BackupOmission{
							Kind:           "original_file",
							SourceID:       attachID,
							ParentSourceID: t.ID,
							Category:       "unavailable",
							Reason:         "attachment_unreadable",
						})
					} else if readErr != nil {
						return readErr
					} else {
						fileBytes = data
						fileName = cmp.Or(a.Original.FileName, a.FileName, attachID)
						att.MimeType = cmp.Or(a.Original.MimeType, att.MimeType)
						att.SizeBytes = int64(len(data))
					}
				case a.IsImage():
					data, readErr := image(&a)
					if missing(readErr) {
						w.omit(BackupOmission{
							Kind:           "attachment",
							SourceID:       attachID,
							ParentSourceID: t.ID,
							Category:       "unavailable",
							Reason:         "attachment_unreadable",
						})
					} else if readErr != nil {
						return readErr
					} else {
						fileBytes = data
						fileName = cmp.Or(a.FileName, attachID+".png")
						att.SizeBytes = int64(len(data))
					}
				}
				if len(fileBytes) > 0 {
					entryPath := w.unique(attachDir, fileName)
					if err := w.add("attachments", entryPath, fileBytes, shouldCompress(entryPath)); err != nil {
						return err
					}
					att.Path = entryPath
					w.counts.Attachments++
				}
				msg.Attachments = append(msg.Attachments, att)
			}
			exportedChat.Messages = append(exportedChat.Messages, msg)
		}

		if err := w.addJSON("chats", jsonPath, exportedChat); err != nil {
			return err
		}
		if err := w.add("chats", mdPath, []byte(renderChatMarkdown(exportedChat)), true); err != nil {
			return err
		}
		meta.Chats = append(meta.Chats, projectExportChatRef{
			ID:               t.ID,
			Title:            t.Title,
			CreatedAt:        t.CreatedAt,
			UpdatedAt:        t.UpdatedAt,
			Model:            t.Model,
			WebSearchEnabled: t.WebSearchEnabled,
			Pinned:           t.Pinned,
			PresetID:         t.PresetID,
			MessageCount:     len(exportedChat.Messages),
			MarkdownPath:     mdPath,
			JSONPath:         jsonPath,
		})
		w.counts.Chats++
		if err := w.zip.Flush(); err != nil {
			return err
		}
		return w.out.Flush()
	})
	if err != nil {
		return err
	}

	meta.Artifacts, err = writeExportedArtifacts(w, collectedArtifacts)
	if err != nil {
		return err
	}
	if len(meta.Artifacts) > 0 {
		if err := w.addJSON("artifacts", projectArtifactsIndex, meta.Artifacts); err != nil {
			return err
		}
	}

	if err := w.addJSON("project", projectMetadataPath, meta); err != nil {
		return err
	}
	if err := w.add("project", projectReadmePath, []byte(renderProjectReadme(meta, len(w.omissions))), true); err != nil {
		return err
	}

	w.counts.Files = len(w.files) + 1
	manifest := ProjectExportManifest{
		Format:      ProjectExportFormat,
		Version:     projectExportVersion,
		ExportID:    uuid.NewString(),
		ProjectID:   project.ID,
		ProjectName: project.Name,
		CreatedAt:   archiveTime(api.Now()),
		Complete:    len(w.omissions) == 0,
		Counts:      w.counts,
		Files:       w.files,
		Omissions:   w.omissions,
	}
	encodedManifest, err := indentedJSON(manifest, "")
	if err != nil {
		return err
	}
	if err := writeEntry(w.zip, ManifestPath, append(encodedManifest, '\n'), true); err != nil {
		return err
	}
	return w.zip.Close()
}

func writeExportedArtifacts(w *projectArchiveWriter, items []collectedArtifact) ([]projectExportArtifact, error) {
	if len(items) == 0 {
		return []projectExportArtifact{}, nil
	}
	order := []string{}
	grouped := map[string][]collectedArtifact{}
	for _, item := range items {
		if _, seen := grouped[item.artifactID]; !seen {
			order = append(order, item.artifactID)
		}
		grouped[item.artifactID] = append(grouped[item.artifactID], item)
	}

	exported := make([]projectExportArtifact, 0, len(order))
	for _, artID := range order {
		versions := grouped[artID]
		slices.SortStableFunc(versions, func(a, b collectedArtifact) int {
			return strings.Compare(a.createdAt, b.createdAt)
		})
		latest := versions[len(versions)-1]
		latestName, latestBytes := artifactFile(latest.args)
		latestPath := w.unique(projectArtifactsDir, latestName)
		if err := w.add("artifacts", latestPath, latestBytes, true); err != nil {
			return nil, err
		}
		w.counts.Artifacts++
		w.counts.ArtifactVersions++

		var previous []projectExportArtifactVersion
		if len(versions) > 1 {
			ext := path.Ext(path.Base(latestPath))
			stem := strings.TrimSuffix(path.Base(latestPath), ext)
			for i := 0; i < len(versions)-1; i++ {
				v := versions[i]
				vName, vBytes := artifactFile(v.args)
				vExt := cmp.Or(path.Ext(vName), ext)
				histPath := w.unique(projectArtifactHistDir, fmt.Sprintf("%s-v%d%s", stem, i+1, vExt))
				if err := w.add("artifacts", histPath, vBytes, true); err != nil {
					return nil, err
				}
				w.counts.ArtifactVersions++
				previous = append(previous, projectExportArtifactVersion{
					Version:    i + 1,
					Path:       histPath,
					ThreadID:   v.threadID,
					MessageID:  v.messageID,
					ToolCallID: v.toolCallID,
					CreatedAt:  v.createdAt,
				})
			}
		}

		exported = append(exported, projectExportArtifact{
			ArtifactID:       artID,
			Title:            cmp.Or(strings.TrimSpace(latest.args.Title), "Untitled artifact"),
			Description:      latest.args.Description,
			Footer:           latest.args.Footer,
			SourceType:       latest.args.Source.Type,
			Language:         latest.args.Source.Language,
			Filename:         latest.args.Source.Filename,
			Path:             latestPath,
			ThreadID:         latest.threadID,
			ThreadTitle:      latest.threadTitle,
			MessageID:        latest.messageID,
			ToolCallID:       latest.toolCallID,
			CreatedAt:        latest.createdAt,
			Version:          len(versions),
			TotalVersions:    len(versions),
			PreviousVersions: previous,
		})
	}
	return exported, nil
}

func artifactFile(args parsedArtifactArgs) (filename string, content []byte) {
	stem := slugify(args.Title, "artifact", maxArtifactSlug)
	switch args.Source.Type {
	case "html":
		return stem + ".html", []byte(args.Source.HTML)
	case "markdown":
		return stem + ".md", []byte(args.Source.Markdown)
	case "svg":
		return stem + ".svg", []byte(args.Source.SVG)
	case "mermaid":
		return stem + ".mmd", []byte(args.Source.Mermaid)
	case "url":
		var b strings.Builder
		if title := strings.TrimSpace(args.Title); title != "" {
			b.WriteString(title)
			b.WriteByte('\n')
		}
		b.WriteString(args.Source.URL)
		b.WriteByte('\n')
		return stem + ".url.txt", []byte(b.String())
	case "code":
		if name := cleanFilename(args.Source.Filename); name != "" {
			return name, []byte(args.Source.Code)
		}
		ext := artifactCodeExtensions[strings.ToLower(strings.TrimSpace(args.Source.Language))]
		if ext == "" {
			ext = ".txt"
		}
		return stem + ext, []byte(args.Source.Code)
	default:
		encoded, _ := indentedJSON(args, "")
		return stem + ".json", append(encoded, '\n')
	}
}

func renderProjectReadme(meta projectExportMetadata, omissions int) string {
	var b strings.Builder
	title := cmp.Or(strings.TrimSpace(meta.Project.Name), "Untitled Project")
	fmt.Fprintf(&b, "# %s\n\n", title)
	fmt.Fprintf(&b, "- **Exported:** %s\n", meta.ExportedAt)
	if meta.Project.CreatedAt != "" {
		fmt.Fprintf(&b, "- **Created:** %s\n", meta.Project.CreatedAt)
	}
	if meta.Project.UpdatedAt != "" {
		fmt.Fprintf(&b, "- **Updated:** %s\n", meta.Project.UpdatedAt)
	}
	if desc := strings.TrimSpace(meta.Project.Description); desc != "" {
		fmt.Fprintf(&b, "\n## Description\n\n%s\n", desc)
	}
	if instructions := strings.TrimSpace(meta.Project.SystemInstructions); instructions != "" {
		fmt.Fprintf(&b, "\n## Instructions\n\n%s\n", instructions)
	}
	if len(meta.Documents) > 0 {
		fmt.Fprintf(&b, "\n## Documents (%d)\n\n", len(meta.Documents))
		for _, doc := range meta.Documents {
			name := cmp.Or(doc.Filename, doc.ID)
			if doc.Path != "" {
				fmt.Fprintf(&b, "- [%s](%s)\n", escapeMarkdownLabel(name), escapeMarkdownPath(doc.Path))
			} else {
				fmt.Fprintf(&b, "- %s\n", name)
			}
		}
	}
	if len(meta.Chats) > 0 {
		fmt.Fprintf(&b, "\n## Chats (%d)\n\n", len(meta.Chats))
		for _, chat := range meta.Chats {
			name := cmp.Or(strings.TrimSpace(chat.Title), "Untitled chat")
			fmt.Fprintf(&b, "- [%s](%s) ([JSON](%s))\n", escapeMarkdownLabel(name), escapeMarkdownPath(chat.MarkdownPath), escapeMarkdownPath(chat.JSONPath))
		}
	}
	if len(meta.Artifacts) > 0 {
		fmt.Fprintf(&b, "\n## Artifacts (%d)\n\n", len(meta.Artifacts))
		for _, art := range meta.Artifacts {
			fmt.Fprintf(&b, "- [%s](%s) (`%s`)\n", escapeMarkdownLabel(art.Title), escapeMarkdownPath(art.Path), art.SourceType)
		}
	}
	if omissions > 0 {
		fmt.Fprintf(&b, "\n> Note: %d item(s) could not be read during export. See `manifest.json` for details.\n", omissions)
	}
	return b.String()
}

func renderChatMarkdown(chat projectExportChat) string {
	var b strings.Builder
	title := cmp.Or(strings.TrimSpace(chat.Title), "Untitled chat")
	fmt.Fprintf(&b, "# %s\n\n", title)
	if chat.CreatedAt != "" {
		fmt.Fprintf(&b, "- **Created:** %s\n", chat.CreatedAt)
	}
	if chat.UpdatedAt != "" {
		fmt.Fprintf(&b, "- **Updated:** %s\n", chat.UpdatedAt)
	}
	if chat.Model != "" {
		fmt.Fprintf(&b, "- **Model:** %s\n", chat.Model)
	}
	for _, msg := range chat.Messages {
		b.WriteString("\n---\n\n")
		heading := "Assistant"
		if msg.Role == "user" {
			heading = "User"
		} else if model := cmp.Or(msg.ModelDisplayName, msg.Model); model != "" {
			heading = fmt.Sprintf("Assistant (%s)", model)
		}
		fmt.Fprintf(&b, "## %s\n", heading)
		if msg.CreatedAt != "" {
			fmt.Fprintf(&b, "\n*%s*\n", msg.CreatedAt)
		}
		if quote := strings.TrimSpace(msg.Quote); quote != "" {
			b.WriteByte('\n')
			for _, line := range strings.Split(quote, "\n") {
				fmt.Fprintf(&b, "> %s\n", line)
			}
		}
		if thinking := strings.TrimSpace(msg.Thinking); thinking != "" {
			fmt.Fprintf(&b, "\n<details>\n<summary>Thinking</summary>\n\n%s\n\n</details>\n", thinking)
		}
		if content := strings.TrimSpace(msg.Content); content != "" {
			fmt.Fprintf(&b, "\n%s\n", content)
		}
		if len(msg.Artifacts) > 0 {
			b.WriteString("\n**Artifacts:**\n")
			for _, art := range msg.Artifacts {
				fmt.Fprintf(&b, "- %s (`%s`, ID `%s`)\n", art.Title, art.SourceType, art.ArtifactID)
			}
		}
		if len(msg.Attachments) > 0 {
			b.WriteString("\n**Attachments:**\n")
			for _, att := range msg.Attachments {
				name := cmp.Or(att.Filename, att.ID, "attachment")
				if rel, ok := strings.CutPrefix(att.Path, projectChatsDir+"/"); ok {
					fmt.Fprintf(&b, "- [%s](%s)\n", escapeMarkdownLabel(name), escapeMarkdownPath(rel))
				} else {
					fmt.Fprintf(&b, "- %s\n", name)
				}
			}
		}
	}
	return b.String()
}

func projectArchiveFilename(name string) string {
	return slugify(name, defaultProjectSlug, maxProjectArchiveSlug) + "-export.zip"
}

func fallbackTextFilename(filename string) string {
	clean := sanitizeFilename(filename, "document")
	ext := strings.ToLower(path.Ext(clean))
	if ext == ".md" || ext == ".txt" {
		return clean
	}
	return clean + ".md"
}

func chatDatePrefix(values ...string) string {
	for _, value := range values {
		if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
			return t.UTC().Format("2006-01-02")
		}
	}
	return ""
}

func slugify(text, fallback string, maxLen int) string {
	var b strings.Builder
	lastDash := true
	for _, r := range strings.ToLower(strings.TrimSpace(text)) {
		if b.Len() >= maxLen {
			break
		}
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			lastDash = false
		case unicode.IsSpace(r) || r == '-' || r == '_' || r == '/' || r == '.':
			if !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	slug := strings.Trim(b.String(), "-")
	if slug == "" {
		return fallback
	}
	return slug
}

func shouldCompress(entryPath string) bool {
	switch strings.ToLower(path.Ext(entryPath)) {
	case ".jpg", ".jpeg", ".png", ".gif", ".webp", ".heic", ".zip", ".gz", ".mp3", ".m4a", ".mp4", ".webm", ".pdf", ".docx", ".xlsx", ".pptx":
		return false
	default:
		return true
	}
}

func escapeMarkdownLabel(s string) string {
	replacer := strings.NewReplacer("[", `\[`, "]", `\]`)
	return replacer.Replace(s)
}

func escapeMarkdownPath(p string) string {
	return strings.ReplaceAll(p, " ", "%20")
}
