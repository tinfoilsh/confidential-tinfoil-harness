package engine

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"mime"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	"golang.org/x/sync/errgroup"
)

// A chat's files stay in object storage, and a run that reaches the Bunker
// copies those of the chat's questions into the chat's directory as its
// first Bunker call opens it (copyFiles), under the names the prompt's note
// block gives them (bunkerFiles). A file the user should have back comes
// out with bunker_export, which stores it as an attachment of the reply.

const (
	bunkerExportTool = domain.BunkerExportTool
	// MaxBunkerExport bounds a file bunker_export stores: the most a
	// document upload may be.
	MaxBunkerExport = attach.MaxUploadBytes
	// maxFileName bounds the name a file is copied in under.
	maxFileName = 200
	// MaxCopiedFile bounds a file copied into the chat's directory, as an
	// upload is bounded, and maxCopiedRun all a run copies: a larger file
	// is not copied, and one past the run's bound waits for a later run.
	MaxCopiedFile = attach.MaxUploadBytes
	maxCopiedRun  = 256 << 20
	// projectInlineTotalLimit caps the combined extracted text of project
	// documents included inline in <project_context> on Bunker turns; files
	// past this limit are listed by path for remote_bash to read on demand.
	projectInlineTotalLimit  = 40_000
	inputPromptFiles         = 16
	projectInlineConcurrency = 4
	inputMountLimit          = 64
	inputCatalogName         = ".files.jsonl"
)

var bunkerExportDeclaration = api.Raw(api.Object{"type": "function", "function": api.Object{
	"name": bunkerExportTool,
	"description": "Give the user a file from this chat's working directory in a Tinfoil Bunker, a private computer for this chat, where remote_bash runs: it is attached to your reply, where the user can download it. " +
		"Export a file whenever the user should receive it, such as a chart, a cleaned spreadsheet or a report you made. " +
		"Exported files are attached for download and are not rendered as live previews in chat. " +
		fmt.Sprintf("A file may be at most %d MB. ", MaxBunkerExport>>20) +
		"The result is JSON with the stored attachment's attachmentId, fileName and size in bytes.",
	"parameters": api.Object{"type": "object", "properties": api.Object{
		"path":    api.Object{"type": "string", "description": "The file's path, relative to the working directory."},
		"summary": api.Object{"type": "string", "description": "What is being given to the user, in a few plain words, such as \"Sharing the cleaned spreadsheet\". No code."},
	}, "required": []string{"path", "summary"}},
}})

// exportedFile is what the model reads of a file bunker_export stored, and
// what its client is sent: BunkerExportResult in the protocol.
type exportedFile struct {
	AttachmentID string `json:"attachmentId"`
	FileName     string `json:"fileName"`
	Size         int    `json:"size"`
}

const (
	missingFilePath  = "bunker_export needs a path: call it again with the file's path in the working directory."
	missingFileNote  = "bunker_export needs a summary: call it again with a few plain words for the user saying what it gives them, with no code."
	unsafeExportPath = "The path must name a file inside the working directory, relative to it."
	noExportFile     = "There is no file at %q in the working directory."
	notRegularFile   = "%q is not a regular file in the working directory, so it was not given to the user. Export a file, not a directory or a link to one outside it."
	exportTooLarge   = "The file is larger than %d MB, so it was not given to the user. Make it smaller, for example by compressing or splitting it."
	notStored        = "The file could not be stored, and the user did not receive it. Try again once."
	// exportNote is the text kept for an exported file that is not text,
	// which a client reading the attachment's content rather than its file
	// is sent.
	exportNote = "[%s, a file from the chat's Tinfoil Bunker. Download the original file to open it.]"
)

// callBunkerExport runs a bunker_export call, which answers as remote_bash
// does when it cannot run.
func callBunkerExport(ctx context.Context, out *Stream, b *runBunker, call ToolCall) json.RawMessage {
	var args struct {
		Path    string `json:"path"`
		Summary string `json:"summary"`
	}
	_ = json.Unmarshal([]byte(domain.HistoryArgs(call.Args)), &args)
	var result any
	var metadata api.Object
	switch {
	case strings.TrimSpace(args.Path) == "":
		result = bunkerToolFailure{Error: missingFilePath}
	case strings.TrimSpace(args.Summary) == "":
		result = bunkerToolFailure{Error: missingFileNote}
	default:
		result, metadata = b.exportFile(ctx, out, call.ID, args.Path)
	}
	return answerBunkerCall(out, call, encodeCompact(result), b.metadata(metadata))
}

// bunkerFile is a file of the chat's questions as the chat's directory
// keeps it: under name, and a converted document's text under textName
// too.
type bunkerFile struct {
	attachment     domain.Attachment
	name, textName string
	inherited      bool
}

// bunkerProjectFile is a project document staged in the Bunker's versioned
// project cache and mounted read-only under /workspace/project.
type bunkerProjectFile struct {
	doc      store.DocumentSummary
	name     string
	textName string
}

func projectCacheKey(projectID string) string {
	sum := sha256.Sum256([]byte("project\x00" + projectID))
	return hex.EncodeToString(sum[:16])
}

// bunkerProjectFiles orders project documents stably by creation time and id
// (which document replacement preserves) and assigns deterministic,
// collision-free read-only filenames under /workspace/project.
func bunkerProjectFiles(docs []store.DocumentSummary) []bunkerProjectFile {
	slices.SortStableFunc(docs, func(a, b store.DocumentSummary) int {
		return cmp.Or(cmp.Compare(a.CreatedAt, b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	var files []bunkerProjectFile
	taken, seen := map[string]bool{}, map[string]bool{}
	for _, doc := range docs {
		if doc.ID == "" || seen[doc.ID] || (!doc.HasFile && doc.TextBytes == 0) {
			continue
		}
		seen[doc.ID] = true
		base := safeName(doc.Filename)
		if !doc.HasFile && !uploadedAsText(base) {
			base = safeName(base + ".md")
		}
		converted := doc.HasFile && !uploadedAsText(doc.Filename) && doc.TextBytes != 0
		free := func(name string) bool { return !taken[name] && !(converted && taken[name+".md"]) }
		name := base
		idPrefix := doc.ID[:min(8, len(doc.ID))]
		for _, other := range []string{safeName(idPrefix + "-" + base), safeName(doc.ID + "-" + base)} {
			if free(name) {
				break
			}
			name = other
		}
		for n := 2; !free(name); n++ {
			name = safeName(fmt.Sprintf("%s-%d-%s", idPrefix, n, base))
		}
		f := bunkerProjectFile{doc: doc, name: name}
		taken[name] = true
		if converted {
			f.textName = name + ".md"
			taken[f.textName] = true
		}
		files = append(files, f)
	}
	return files
}

func (b *runBunker) projectVersions() []string {
	versions := make([]string, 0, len(b.projectFiles))
	for _, f := range b.projectFiles {
		versions = append(versions, f.doc.Version)
	}
	if catalog, ok := b.projectInputs[inputCatalogName]; ok {
		versions = append(versions, catalog.version)
	}
	return versions
}

// noteBunkerProjectFiles marks each project document with its read-only Bunker
// path and caps inline project text on Bunker turns by both per-document and
// combined byte limits.
func (b *runBunker) noteBunkerProjectFiles(ctx context.Context) ([]domain.ProjectDocument, error) {
	docs := make([]domain.ProjectDocument, len(b.projectFiles))
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(projectInlineConcurrency)
	inlined := 0
	for i, f := range b.projectFiles {
		d := f.doc
		docs[i] = domain.ProjectDocument{
			Filename: d.Filename, ContentType: d.ContentType, SizeBytes: d.SizeBytes,
			BunkerName: f.name, BunkerTextName: f.textName, BunkerTextOnly: !d.HasFile, NoteOnly: true,
		}
		if d.TextBytes == 0 || d.TextBytes > attach.BunkerInlineLimit || inlined+d.TextBytes > projectInlineTotalLimit {
			continue
		}
		inlined += d.TextBytes
		group.Go(func() error {
			doc, err := b.store.OpenProjectDocument(ctx, b.principal, *b.key, d)
			if err == nil {
				docs[i].Content, docs[i].NoteOnly = doc.Content, false
			}
			return err
		})
	}
	return docs, group.Wait()
}

// BindForkExports follows the fork's copies of the attachments in the
// retained prefix. The original paths may have changed since the fork point.
func BindForkExports(fork, source *domain.Thread) {
	fork.ForkExports = nil
	for i := range fork.Messages {
		m := &fork.Messages[i]
		if m.Role != "assistant" {
			continue
		}
		copies := make(map[string]*domain.Attachment, len(m.Attachments))
		for j := range m.Attachments {
			copies[source.Messages[i].Attachments[j].ID] = &m.Attachments[j]
		}
		for j := range m.Timeline {
			block := &m.Timeline[j]
			if !domain.IsBunkerTool(block.Name) {
				continue
			}
			if fork.ForkExports == nil {
				fork.ForkExports = make(map[string]bool)
			}
			var result exportedFile
			if block.Name != bunkerExportTool || json.Unmarshal(block.Result, &result) != nil || result.AttachmentID == "" {
				continue
			}
			copied := copies[result.AttachmentID]
			if copied == nil {
				continue
			}
			fork.ForkExports[copied.ID] = true
			result.AttachmentID = copied.ID
			block.Result = api.Raw(result)
			metadata := api.Obj(api.Parsed(block.Metadata))
			if metadata == nil {
				metadata = api.Object{}
			}
			metadata["attachment"] = domain.ViewAttachment(copied)
			block.Metadata = api.Raw(metadata)
		}
	}
}

func forkFileNote(files []bunkerFile) string {
	var names []string
	for _, f := range files {
		names = append(names, f.name)
	}
	note := "This chat fork started in a fresh working directory. Uploads through the fork point are available with chatFiles. Scratch files and paths from the original chat may be missing. Check the directory before using them."
	if len(names) != 0 {
		note += " Exported files from the original chat are staged under these names: " + string(api.Raw(names))
	}
	return note
}

// bunkerFiles are the files of t's questions, each once, in the order the
// chat attached them, under the names the chat's directory keeps them by.
// The first file of a name keeps it; a later one whose name, or its text's
// name, is taken is named for the first 8 characters of its attachment id
// too, or failing that the whole id. So the names are the same on every
// turn, and no file's copy replaces another's.
func bunkerFiles(t *domain.Thread) []bunkerFile {
	var files []bunkerFile
	taken, seen := map[string]bool{}, map[string]bool{}
	for i := range t.Messages {
		for _, a := range t.Messages[i].Attachments {
			inherited := t.Messages[i].Role == "assistant" && t.ForkExports[a.ID]
			if a.ID == "" || seen[a.ID] || t.Messages[i].Role != "user" && !inherited {
				continue
			}
			if !inherited && attach.IsDataFile(a.FileName) && a.Original == nil {
				continue
			}
			seen[a.ID] = true
			converted := !inherited && convertedText(&a)
			free := func(name string) bool { return !taken[name] && !(converted && taken[name+".md"]) }
			base := safeName(attachmentName(&a))
			if a.Original == nil && !a.IsImage() && !uploadedAsText(base) && !inherited {
				base = safeName(base + ".md")
			}
			name := base
			prefix := a.ID[:min(8, len(a.ID))]
			for _, other := range []string{safeName(prefix + "-" + base), safeName(a.ID + "-" + base)} {
				if free(name) {
					break
				}
				name = other
			}
			for n := 2; !free(name); n++ {
				name = safeName(fmt.Sprintf("%d-%s-%s", n, prefix, base))
			}
			f := bunkerFile{attachment: a, name: name, inherited: inherited}
			taken[name] = true
			if converted {
				f.textName = name + ".md"
				taken[f.textName] = true
			}
			files = append(files, f)
		}
	}
	return files
}

// Attachment IDs bind the stored bytes. The original and the model's
// converted copy may have different IDs even for one upload.
func (b *runBunker) indexUploads(files []bunkerFile) error {
	b.uploadInputs = make(map[string]bunkerInput, len(files))
	var catalog bytes.Buffer
	encoder := json.NewEncoder(&catalog)
	for i := range files {
		f := &files[i]
		if f.inherited {
			b.forkExports = append(b.forkExports, *f)
			continue
		}
		a := &f.attachment
		original := ""
		if a.Original != nil {
			original = a.Original.ID
		}
		sum := sha256.Sum256([]byte("upload\x00" + a.ID + "\x00" + original))
		input := bunkerInput{version: hex.EncodeToString(sum[:16]), upload: f}
		b.uploadInputs[f.name] = input
		entry := api.Object{"name": f.name, "filename": a.FileName, "hasOriginal": a.Original != nil}
		if a.Size != nil {
			entry["sizeBytes"] = *a.Size
		}
		if f.textName != "" {
			b.uploadInputs[f.textName] = input
			entry["textName"] = f.textName
		}
		if err := encoder.Encode(entry); err != nil {
			return err
		}
	}
	if catalog.Len() != 0 {
		b.uploadInputs[inputCatalogName] = catalogInput(catalog.Bytes())
	}
	return nil
}

// noteBunkerFiles has a prompt built from t, whose documents' content is
// read, list each of its questions' files in a note block under the names
// files give them, and leave out the text of each document whose text is
// over attach.BunkerInlineLimit, which the model reads from the file.
func noteBunkerFiles(t *domain.Thread, files []bunkerFile) {
	named := map[string]*bunkerFile{}
	for i := range files {
		named[files[i].attachment.ID] = &files[i]
	}
	inlined, listed := 0, 0
	for i := len(t.Messages) - 1; i >= 0; i-- {
		if t.Messages[i].Role != "user" {
			continue
		}
		for j := range t.Messages[i].Attachments {
			a := &t.Messages[i].Attachments[j]
			if f := named[a.ID]; f != nil {
				if listed < inputPromptFiles {
					a.BunkerName, a.BunkerTextName = f.name, f.textName
					listed++
				}
				// A document the turn did not read back is read from its
				// file too, rather than shown as a placeholder.
				if a.IsImage() {
					continue
				}
				size := len(attach.DocumentText(attach.Content(a)))
				a.NoteOnly = !a.HasContent() || attach.IsDataFile(a.FileName) || attach.Unread(a) || size > attach.BunkerInlineLimit || inlined+size > projectInlineTotalLimit
				if a.BunkerName == "" && (a.Original != nil || len(a.Pages) == 0) {
					a.NoteOnly = true
				}
				if !a.NoteOnly {
					inlined += size
				}
			}
		}
	}
}

// copyFiles copies into the chat's directory each of the run's files that
// is not there yet, as the run's first Bunker call opens the directory. A
// name that holds a file of the same size holds the file already; one that
// holds anything else, as a file the model wrote under that name, is left
// as it is. A file that cannot be copied is kept for the next remote_bash
// result to name (notCopied), and the call goes on; only a Bunker that
// fails fails it, and the next call copies again.
func (b *runBunker) copyFiles(ctx context.Context, session bunker.Session) error {
	if b.refreshUploads || len(b.uploadInputs) > 0 {
		keep := make(map[string]bool, len(b.uploadInputs))
		for _, input := range b.uploadInputs {
			keep[input.version] = true
		}
		if err := session.PruneProjectVersions(ctx, b.chatID, keep); err != nil {
			return err
		}
	}
	if len(b.forkExports) == 0 && len(b.artifacts) == 0 && b.projectKey == "" {
		return nil
	}
	var missed []string
	total := b.copiedBytes
	defer func() { b.copiedBytes = total }()
	if len(b.forkExports) > 0 || len(b.artifacts) > 0 {
		listed, err := session.Files(ctx, b.chatID)
		if err != nil {
			return err
		}
		written := map[string]bool{}
		copyFile := func(name string, data []byte) error {
			size, there := listed[name]
			switch {
			case written[name]:
			case there && size == int64(len(data)):
				// A working file can have the same length as an unrelated upload.
				existing, err := session.GetFile(ctx, b.chatID, name)
				if err == nil {
					var contents []byte
					contents, err = io.ReadAll(io.LimitReader(existing, size+1))
					existing.Close()
					matches := err == nil && bytes.Equal(contents, data)
					clear(contents)
					if matches {
						return nil
					}
				}
				if ctx.Err() != nil || errors.Is(err, bunker.ErrUnavailable) {
					return cmp.Or(ctx.Err(), err)
				}
			case !there && len(data) <= MaxCopiedFile && total+len(data) <= maxCopiedRun:
				err := session.PutFile(ctx, b.chatID, name, bytes.NewReader(data))
				if err == nil {
					written[name], total = true, total+len(data)
					listed[name] = int64(len(data))
					return nil
				}
				if ctx.Err() != nil || errors.Is(err, bunker.ErrUnavailable) {
					return err
				}
				slog.Warn("a file could not be copied into the Bunker", "error", err)
			}
			missed = append(missed, name)
			return nil
		}
		for i := range b.forkExports {
			f := &b.forkExports[i]
			file, err := b.attachmentFile(ctx, &f.attachment, false)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				slog.Warn("an attachment could not be read to copy it into the Bunker", "error", err)
				missed = append(missed, f.name)
				continue
			}
			err = copyFile(f.name, file)
			clear(file)
			if err != nil {
				return err
			}
		}
		if len(b.artifacts) > 0 {
			if err := b.copyChatArtifacts(ctx, session, listed, &total, &missed); err != nil {
				return err
			}
		}
	}
	if b.projectKey != "" && b.pendingProject == nil {
		unlock, err := b.lockProjectCache(ctx)
		if err != nil {
			return err
		}
		defer unlock()
		if err := b.pruneProjectFiles(ctx, session); err != nil {
			return err
		}
	}
	if len(missed) > 0 {
		slog.Warn("files were not copied into the Bunker", "count", len(missed))
	}
	b.notCopied = append(b.notCopied, missed...)
	return nil
}

func (b *runBunker) pruneProjectFiles(ctx context.Context, session bunker.Session) error {
	keep := map[string]bool{}
	for _, version := range b.projectVersions() {
		keep[version] = true
	}
	if b.pinnedVersions != nil {
		for ver := range b.pinnedVersions() {
			keep[ver] = true
		}
	}
	if err := session.PruneProjectVersions(ctx, b.projectKey, keep); err != nil {
		if ctx.Err() != nil || errors.Is(err, bunker.ErrUnavailable) {
			return err
		}
		slog.Warn("stale project files could not be pruned from the Bunker", "error", err)
	}
	return nil
}

// convertedText reports whether an attachment's copy has its text beside
// it: a document whose uploaded file was converted to text.
func convertedText(a *domain.Attachment) bool {
	return a.Original != nil && !a.IsImage() && !uploadedAsText(a.FileName) && !attach.IsDataFile(a.FileName)
}

// attachmentFiles are what an attachment is copied in as: its uploaded
// file, and the text a document was converted to (convertedText); for an
// attachment that kept no uploaded file, as one of a chat stored before
// uploads kept them, its image, or its text as the file.
func (b *runBunker) attachmentFile(ctx context.Context, a *domain.Attachment, textOnly bool) ([]byte, error) {
	if a.Original != nil && !textOnly {
		return b.store.GetAttachment(ctx, b.principal, a.Original.ID, a.Original.EncryptionKey)
	}
	if a.IsImage() {
		return b.attachments.Bytes(ctx, b.principal, a)
	}
	content := attach.Content(a)
	if !a.HasContent() {
		if a.StorageKey() == "" {
			return nil, fs.ErrNotExist
		}
		stored, err := b.attachments.Bytes(ctx, b.principal, a)
		if err != nil {
			return nil, err
		}
		content, err = attach.DecodeDocument(stored)
		clear(stored)
		if err != nil {
			return nil, err
		}
	}
	return []byte(attach.DocumentText(content)), nil
}

// uploadedAsText reports whether a file is uploaded as the text it holds,
// rather than converted to text.
func uploadedAsText(name string) bool {
	return slices.Contains(attach.TextUploads.Accept, strings.ToLower(path.Ext(name)))
}

// attachmentName is the name of an attachment's file: its uploaded file's
// own, as a photo's original keeps, or the attachment's.
func attachmentName(a *domain.Attachment) string {
	if a.Original != nil && a.Original.FileName != "" {
		return a.Original.FileName
	}
	return a.FileName
}

// safeName is a file name that stays a plain name in the chat's directory:
// its last path element, with control characters, separators and a
// leading dot replaced, at most maxFileName bytes, and "file" when
// nothing is left.
func safeName(name string) string {
	name = strings.ToValidUTF8(name, "_")
	if i := strings.LastIndexAny(name, `/\`); i >= 0 {
		name = name[i+1:]
	}
	name = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '/' || r == '\\' {
			return '_'
		}
		return r
	}, strings.TrimSpace(name))
	if strings.HasPrefix(name, ".") {
		name = "_" + name[1:]
	}
	for len(name) > maxFileName {
		ext := path.Ext(name)
		if len(ext) > maxFileName/2 {
			ext = ""
		}
		stem := strings.TrimSuffix(name, ext)
		cut := maxFileName - len(ext)
		for cut > 0 && !utf8.RuneStart(stem[cut]) {
			cut--
		}
		name = stem[:cut] + ext
	}
	if name == "" {
		return "file"
	}
	return name
}

// exportFile stores a file of the chat's directory as an attachment of the
// reply, as the user's uploads are stored: the file as its original, and
// its text, or a note of it, as its content. The client is sent the
// attachment, as the reply will list it, in the result's metadata, which
// the model does not read.
func (b *runBunker) exportFile(ctx context.Context, out *Stream, callID, requested string) (any, api.Object) {
	name, ok := exportPath(b.chatID, requested)
	if !ok {
		return bunkerToolFailure{Error: unsafeExportPath}, nil
	}
	var data []byte
	err := b.use(ctx, func(session bunker.Session) error {
		file, err := session.GetFile(ctx, b.chatID, name)
		if err == nil {
			data, err = io.ReadAll(io.LimitReader(file, MaxBunkerExport+1))
			file.Close()
		}
		// A path that names nothing, or not a file, leaves the session
		// sound; the model is told which.
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, bunker.ErrNotFile) {
			return errors.Join(errKept, err)
		}
		return err
	})
	defer clear(data)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return bunkerToolFailure{Error: fmt.Sprintf(noExportFile, name)}, nil
	case errors.Is(err, bunker.ErrNotFile):
		return bunkerToolFailure{Error: fmt.Sprintf(notRegularFile, name)}, nil
	case err != nil:
		return b.failure(ctx, err, bunkerExportTool), nil
	case len(data) > MaxBunkerExport:
		return bunkerToolFailure{Error: fmt.Sprintf(exportTooLarge, MaxBunkerExport>>20)}, nil
	}
	fileName := path.Base(name)
	kept, err := b.storeExport(ctx, fileName, data)
	if err != nil {
		return bunkerToolFailure{Error: notStored}, nil
	}
	out.mu.Lock()
	out.exports = append(out.exports, exportedAttachment{callID: callID, attachment: kept})
	out.hasReply.Store(true)
	out.mu.Unlock()
	return exportedFile{AttachmentID: kept.ID, FileName: fileName, Size: len(data)}, api.Object{"attachment": domain.ViewAttachment(&kept)}
}

// exportPath is a requested path within the chat's directory, which may
// also name the directory as a command sees it.
func exportPath(chatID, requested string) (string, bool) {
	requested = strings.TrimSpace(requested)
	if dir, err := bunker.ChatDir(chatID); err == nil {
		if rest, found := strings.CutPrefix(requested, dir+"/"); found {
			requested = rest
		}
	}
	requested = strings.TrimPrefix(requested, "./")
	clean, err := bunker.CleanPath(requested)
	return clean, err == nil
}

// storeExport stores an exported file under the run's chat, as an upload
// is kept: the file itself as its original, and as its content an image's
// copy for display, with its thumbnail, or a file's text, or for a file
// that is not text a note saying so.
func (b *runBunker) storeExport(ctx context.Context, fileName string, data []byte) (domain.Attachment, error) {
	clientID := "att_" + api.Token()
	originalID, originalKey, err := b.store.PutAttachment(ctx, b.principal, *b.key, b.chatID, "original/"+clientID, data)
	if err != nil {
		return domain.Attachment{}, err
	}
	mimeType := cmp.Or(mime.TypeByExtension(path.Ext(fileName)), http.DetectContentType(data))
	size := int64(len(data))
	exported := domain.Attachment{Kind: "document", FileName: fileName, MimeType: mimeType, Size: &size, StorageThreadID: b.chatID,
		Original: &domain.OriginalFile{ID: originalID, EncryptionKey: originalKey, StorageThreadID: b.chatID, FileName: fileName, MimeType: mimeType}}
	var content []byte
	if slices.Contains(attach.ImageUploads.Accept, strings.ToLower(path.Ext(fileName))) {
		// An image the converter cannot read is kept as any other file.
		if copied, thumbnail, err := attach.ResizeImage(ctx, data); err == nil {
			content = copied
			exported.Kind, exported.Thumbnail = "image", base64.StdEncoding.EncodeToString(thumbnail)
		} else if ctx.Err() != nil {
			return domain.Attachment{}, err
		}
	}
	if content == nil {
		text := fmt.Sprintf(exportNote, fileName)
		if len(data) > 0 && utf8.Valid(data) && !bytes.ContainsRune(data, 0) {
			text = string(data)
		}
		content, _ = json.Marshal(attach.DocumentBlob{TextContent: text})
	}
	defer clear(content)
	exported.ID, exported.EncryptionKey, err = b.store.PutAttachment(ctx, b.principal, *b.key, b.chatID, clientID, content)
	if err != nil {
		return domain.Attachment{}, err
	}
	return exported, nil
}

// exportedAttachment is a file a run's call exported, which the reply that
// made the call carries once the run commits it.
type exportedAttachment struct {
	callID     string
	attachment domain.Attachment
}

// attachExports gives each reply the files its calls exported. A file
// whose call no reply holds goes with the last.
func attachExports(messages []domain.Message, exports []exportedAttachment) {
	if len(messages) == 0 {
		return
	}
	for _, e := range exports {
		holder := len(messages) - 1
		for i := range messages {
			if slices.ContainsFunc(messages[i].Timeline, func(block domain.Block) bool { return block.ToolCallID == e.callID }) {
				holder = i
			}
		}
		messages[holder].Attachments = append(messages[holder].Attachments, e.attachment)
	}
}

// bunkerFilesNote ends a question's note block.
const bunkerFilesNote = "Request exact upload names in chatFiles on each remote_bash call. Inputs are read-only under " + bunker.SandboxUploadsDir + ". Make edits and outputs in the working directory (.)."

const uploadCatalogNote = "To find this chat's uploads, including those in older messages, call remote_bash with chatFiles: [\"" + inputCatalogName + "\"] and inspect " + bunker.SandboxUploadsDir + "/" + inputCatalogName + " (JSON Lines with name and optional textName). " + bunkerFilesNote + " A working file with the same name may contain edits."

// fileNote is how a note block lists a file: its name as attached, the
// names it has in the working directory, its type and size, and for a file
// that is not an image whether its text is in the prompt.
func fileNote(a *domain.Attachment) string {
	lines := []string{"File: " + a.FileName, "Read-only upload: " + bunker.SandboxUploadsDir + "/" + a.BunkerName}
	if a.BunkerTextName != "" {
		lines = append(lines, "Text also at: "+bunker.SandboxUploadsDir+"/"+a.BunkerTextName)
	} else if a.Original == nil && !a.IsImage() && !uploadedAsText(a.FileName) {
		lines = append(lines, "Original unavailable; extracted text only.")
	}
	if a.MimeType != "" {
		lines = append(lines, "Type: "+a.MimeType)
	}
	if a.Size != nil {
		lines = append(lines, "Size: "+strconv.FormatInt(*a.Size, 10)+" bytes")
	}
	switch {
	case a.IsImage():
	case a.NoteOnly:
		lines = append(lines, "Text: not included; request the file with chatFiles")
	default:
		lines = append(lines, "Text: included in this message")
	}
	return strings.Join(lines, "\n")
}

// bunkerProjectFilesNote explains where read-only project documents appear in
// the Bunker sandbox.
const bunkerProjectFilesNote = "Only project files requested in remote_bash's projectFiles array are mounted read-only under " + bunker.SandboxProjectDir + " for that command. Request the exact filenames on each call. Prefer the .md copy for searching text. Write modified copies or outputs in the chat's working directory (.) and use " + bunkerExportTool + " to share them."

func projectFileNote(doc *domain.ProjectDocument) string {
	lines := []string{
		"File: " + doc.Filename,
		"Read-only in the Bunker at: " + bunker.SandboxProjectDir + "/" + doc.BunkerName,
	}
	if doc.BunkerTextName != "" {
		lines = append(lines, "Text also at: "+bunker.SandboxProjectDir+"/"+doc.BunkerTextName)
	}
	if doc.BunkerTextOnly {
		lines = append(lines, "Original file: unavailable (extracted text only)")
	}
	if doc.ContentType != "" {
		lines = append(lines, "Type: "+doc.ContentType)
	}
	if doc.SizeBytes > 0 {
		lines = append(lines, "Size: "+strconv.Itoa(doc.SizeBytes)+" bytes")
	}
	if doc.NoteOnly {
		lines = append(lines, "Text: not included; read it from "+bunker.SandboxProjectDir)
	} else if doc.Content != "" {
		lines = append(lines, "Text: included below")
	}
	return strings.Join(lines, "\n")
}
