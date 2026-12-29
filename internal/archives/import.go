package archives

import (
	"archive/zip"
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/importer"
)

// An import reads an uploaded archive in the harness: a native backup of
// any version, or a ChatGPT, Claude or Tinfoil export. What goes to the
// cloud is written to a cloud archive, which a background job stores.
// Chats for the device are streamed back as NDJSON, one thread per line,
// and nothing of them is kept.

const (
	// maxImportBody bounds an upload: the archive and its options.
	maxImportBody = 512<<20 + 1<<20
	// importSpaceFactor is the space an import expects to need: its upload
	// and the cloud archive written from it, which is no larger than the
	// upload it comes from.
	importSpaceFactor = 2
	// An import refuses an archive past these.
	maxImportChats       = 100_000
	maxImportMessages    = 2_000_000
	maxImportAttachments = 100_000
	// An import writes at most maxChatContent of a chat's attachments, as
	// base64 or text, counted again for each place the chat shows one, so
	// it holds no more of them at once; and at most maxImportContent of all
	// its chats', twice what an archive expands to, as forks show what the
	// chats they were forked from show.
	maxChatContent   = 512 << 20
	maxImportContent = 2 * MaxArchiveExpansion
	// cloudImportFormat names the rows an import stores, as the rows
	// earlier imports stored are named.
	cloudImportFormat = "tinfoil-native-cloud-import"
	// cloudImportSource is what the control plane is told an import was
	// of: the archive the harness wrote, whatever its upload was.
	cloudImportSource = "tinfoil_backup"
	projectsTarget    = "projects"
)

// importNamespace names the ids an import derives, so importing the same
// conversation again gives it the same ids.
var importNamespace = uuid.NewSHA1(uuid.NameSpaceURL, []byte("https://chat.tinfoil.sh/import"))

// sniffedImages are the image types an import stores.
var sniffedImages = []string{"image/png", "image/jpeg", "image/gif", "image/webp", "image/bmp"}

var (
	errRecordTooLarge  = api.Err(413, "IMPORT_TOO_LARGE", "A record of the archive holds more than an import reads")
	errContentTooLarge = api.Err(413, "IMPORT_TOO_LARGE", "The archive's chats hold more attachments than an import writes")
)

type importOptions struct {
	api.KeyRequest
	Target string `json:"target"`
}

func (ar *Service) HandleImport(w http.ResponseWriter, r *http.Request) {
	// An import calls no model, but only a subscriber makes one: one at
	// its hourly cap too.
	p, err := ar.Auth.Caller(r, false)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	if err := ar.Store.RequireSubscription(r.Context(), ar.Auth, p); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if !ar.Delegated {
		end, err := ar.imports.start(p, maxImports)
		if err != nil {
			api.Respond(w, nil, err)
			return
		}
		defer end()
	}
	size, err := requestSize(r, maxImportBody)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	lease, err := ar.Scratch.Lease(r.Context(), importSpaceFactor*size)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer lease.Release()
	lift := api.IdleBody(w, r, ar.Scratch.Idle)
	r.Body = http.MaxBytesReader(w, r.Body, maxImportBody)
	upload, options, err := readImportForm(r, lease, func(options importOptions) error {
		if options.Target != "cloud" && options.Target != projectsTarget {
			return nil
		}
		if len(options.Key) == 0 {
			return api.Err(401, "KEY_REQUIRED", "A content key is required")
		}
		if err := ar.Store.AuthorizeArchive(r.Context(), p, options.Key, "import"); err != nil {
			return err
		}
		// The cloud takes new rows only under the registered key, so an
		// archive sealed under another is refused before it is read.
		key, err := auth.DecodeContentKey(options.Key)
		if err != nil {
			return err
		}
		defer clear(key[:])
		return ar.Store.CheckRegisteredKey(r.Context(), p, key)
	})
	defer options.ClearKey()
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	lift()
	run := &importRun{h: ar, p: p, lease: lease, out: &importStream{w: w}, seen: map[string]bool{}}
	switch options.Target {
	case "device":
		options.ClearKey()
	case "cloud", projectsTarget:
		run.projectsOnly = options.Target == projectsTarget
		key, err := auth.DecodeContentKey(options.Key)
		options.ClearKey()
		if err != nil {
			api.Respond(w, nil, err)
			return
		}
		defer clear(key[:])
		run.key = &key
	default:
		api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "target must be cloud, projects or device"))
		return
	}
	err = run.run(r.Context(), upload)
	run.out.finish(run.jobID, run.warnings.list(), err)
}

// requestSize is the space a request body may take: its declared length,
// or the most it may hold.
func requestSize(r *http.Request, limit int64) (int64, error) {
	switch {
	case r.ContentLength > limit:
		return 0, api.Err(413, "PAYLOAD_TOO_LARGE", "The request exceeds the size limit")
	case r.ContentLength < 0:
		return limit, nil
	}
	return r.ContentLength, nil
}

func readImportForm(r *http.Request, lease *Lease, authorize func(importOptions) error) (*scratchFile, importOptions, error) {
	var options importOptions
	reader, err := r.MultipartReader()
	if err != nil {
		return nil, options, api.Err(400, "BAD_REQUEST", "Expected multipart form data")
	}
	var upload *scratchFile
	hasOptions := false
	for count := 0; ; count++ {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil || count >= attach.MaxFormParts {
			return nil, options, formError(err)
		}
		switch part.FormName() {
		case "file":
			if !hasOptions {
				return nil, options, api.Err(400, "BAD_REQUEST", "options must precede the archive")
			}
			if upload != nil {
				return nil, options, api.Err(400, "BAD_REQUEST", "Expected one archive")
			}
			if upload, err = lease.create(); err != nil {
				return nil, options, err
			}
			if _, err := io.Copy(upload, part); err != nil {
				return nil, options, formError(err)
			}
		case "options":
			if hasOptions {
				return nil, options, api.Err(400, "BAD_REQUEST", "Duplicate multipart field")
			}
			hasOptions = true
			if err := decodeFormField(part, &options); err != nil {
				return nil, options, err
			}
			if err := authorize(options); err != nil {
				return nil, options, err
			}
		default:
			return nil, options, api.Err(400, "BAD_REQUEST", "Unknown multipart field: "+part.FormName())
		}
		part.Close()
	}
	if upload == nil || upload.Size() == 0 || !hasOptions {
		return nil, options, api.Err(400, "BAD_REQUEST", "An archive and options are required")
	}
	return upload, options, nil
}

// formError is a multipart body's failure: the harness's own refusal, a
// body over its limit, or a malformed form.
func formError(err error) error {
	var refused *api.Error
	if errors.As(err, &refused) {
		return refused
	}
	if err == nil {
		return api.Err(400, "BAD_REQUEST", "The form has too many parts")
	}
	return api.BodyError(err, "Invalid multipart form")
}

func decodeFormField(part *multipart.Part, v any) error {
	b, err := api.ReadWipeable(io.LimitReader(part, attach.MaxFormField+1))
	defer clear(b)
	if err != nil || len(b) > attach.MaxFormField {
		return api.Err(400, "BAD_REQUEST", "Multipart field is too large")
	}
	if !api.IsObject(b) {
		return api.Err(400, "BAD_REQUEST", part.FormName()+" must be a JSON object")
	}
	return api.DecodeRequest(b, v)
}

// importRun is one import: where its chats go and what it left out.
type importRun struct {
	h     *Service
	p     *auth.Principal
	key   *auth.ContentKey // set when the import goes to the cloud
	lease *Lease
	out   *importStream
	cloud *cloudArchive
	jobID *string
	// source names what the chats came from, which their derived ids keep.
	source string
	// seen holds the conversations already read, which a split export repeats.
	seen                         map[string]bool
	chats, messages, attachments int
	recognized                   bool
	projectsOnly                 bool
	entries                      int
	expanded                     uint64
	warnings                     importWarnings
	// content is how much of their attachments the chats so far wrote.
	content int
}

func (j *importRun) run(ctx context.Context, upload *scratchFile) error {
	zr, err := zip.NewReader(upload, upload.Size())
	if err != nil {
		head := make([]byte, 4)
		upload.ReadAt(head, 0)
		if bytes.Equal(head, []byte("PK\x03\x04")) {
			return api.Err(400, "IMPORT_INVALID", "The archive is damaged")
		}
		if err := importer.Records(upload.section(0, upload.Size()), maxImportBody, func(record json.RawMessage) error { return j.record(ctx, record, nil, nil) }); err != nil {
			return importError(err)
		}
		return j.complete(ctx)
	}
	if len(zr.File) > maxArchiveEntries {
		return api.Err(413, "IMPORT_TOO_LARGE", "The archive holds too many files")
	}
	if j.projectsOnly {
		return j.export(ctx, zr, upload)
	}
	backup, err := openNativeBackup(zr)
	if err != nil {
		return err
	}
	if backup != nil {
		return j.native(ctx, backup)
	}
	return j.export(ctx, zr, upload)
}

// importError is an error reading an export, as the client is told it.
func importError(err error) error {
	if errors.Is(err, importer.ErrRecordTooLarge) {
		return errRecordTooLarge
	}
	if errors.Is(err, importer.ErrInvalid) {
		return api.Err(400, "IMPORT_INVALID", "The export cannot be read: "+strings.TrimPrefix(err.Error(), importer.ErrInvalid.Error()+": "))
	}
	return err
}

// complete stores what goes to the cloud once every record is read.
func (j *importRun) complete(ctx context.Context) error {
	if !j.recognized {
		return api.Err(400, "IMPORT_INVALID", "This file is not a Tinfoil backup or a ChatGPT, Claude or Tinfoil export")
	}
	if j.key == nil && !j.out.started && j.warnings.projectsSkipped > 0 {
		return api.Err(400, "PROJECTS_REQUIRE_CLOUD", "This import accepts chats only. Select the conversations ZIP or JSON files.")
	}
	if j.cloud == nil {
		return nil
	}
	if err := j.cloud.finish(); err != nil {
		return err
	}
	job, err := j.h.startImport(ctx, j.p, *j.key, j.cloud.file, j.source)
	if err != nil {
		return err
	}
	j.jobID = &job
	return nil
}

func (j *importRun) record(ctx context.Context, record json.RawMessage, index *importer.Index, read func(string) ([]byte, error)) error {
	if api.Values(record) > domain.MaxRecordValues {
		return errRecordTooLarge
	}
	format := importer.Classify(record)
	if j.projectsOnly && format != importer.ClaudeProjects {
		return api.Err(400, "IMPORT_INVALID", "Select the Claude projects archive or project JSON files")
	}
	j.recognized = j.recognized || format != ""
	if j.source == "" {
		j.source = string(format)
	}
	switch format {
	case importer.ChatGPT:
		c, err := importer.ReadChatGPT(record, index)
		if err != nil {
			return err
		}
		return j.conversation(ctx, c, read)
	case importer.Claude:
		c, err := importer.ReadClaude(record, index)
		if err != nil {
			return err
		}
		return j.conversation(ctx, c, read)
	case importer.ClaudeProjects:
		project, err := importer.ReadClaudeProject(record)
		if err != nil || project == nil {
			return err
		}
		return j.project(project)
	}
	return api.Err(400, "IMPORT_INVALID", "This file is not a Tinfoil backup or a ChatGPT, Claude or Tinfoil export")
}

// export reads a ZIP export of ChatGPT, Claude or Tinfoil.
func (j *importRun) export(ctx context.Context, zr *zip.Reader, upload *scratchFile) error {
	if err := j.readExport(ctx, zr, upload); err != nil {
		return err
	}
	return j.complete(ctx)
}

func (j *importRun) readExport(ctx context.Context, zr *zip.Reader, outer *scratchFile) error {
	j.entries += len(zr.File)
	if j.entries > maxArchiveEntries {
		return api.Err(413, "IMPORT_TOO_LARGE", "The archive holds too many files")
	}
	files := map[string]*zip.File{}
	var names []string
	for _, f := range zr.File {
		if !safeEntryName(f) {
			continue
		}
		if files[f.Name] != nil {
			return api.Err(400, "IMPORT_INVALID", "The archive repeats a file name")
		}
		if f.UncompressedSize64 > MaxArchiveExpansion-j.expanded {
			return api.Err(413, "IMPORT_TOO_LARGE", "The archive expands past the size limit")
		}
		j.expanded += f.UncompressedSize64
		files[f.Name] = f
		names = append(names, f.Name)
	}
	index := importer.NewIndex(names)
	read := func(entry string) ([]byte, error) {
		f := files[entry]
		if f == nil {
			return nil, errAttachmentMissing
		}
		return readEntry(f, maxArchiveImage)
	}
	var records []string
	if !j.projectsOnly {
		records = conversationFiles(names)
	}
	if outer != nil {
		records = append(records, projectFiles(names)...)
	}
	if len(records) == 0 && outer != nil && !j.projectsOnly {
		var parts []string
		for _, name := range names {
			if chatGPTArchive.MatchString(path.Base(name)) {
				parts = append(parts, name)
			}
		}
		if len(parts) > 0 {
			slices.Sort(parts)
			for i, part := range parts {
				var finished *scratchFile
				if i == len(parts)-1 {
					finished = outer
				}
				if err := j.readChatGPTPart(ctx, files[part], finished); err != nil {
					return err
				}
			}
			return nil
		}
	}
	if len(records) == 0 {
		return api.Err(400, "IMPORT_INVALID", "The archive holds no conversations or projects")
	}
	for _, name := range records {
		r, err := files[name].Open()
		if err != nil {
			return api.Err(400, "IMPORT_INVALID", "An archive entry cannot be read")
		}
		err = importer.Records(r, maxArchiveJSONEntry, func(record json.RawMessage) error { return j.record(ctx, record, index, read) })
		r.Close()
		if err != nil {
			return importError(err)
		}
	}
	return nil
}

// Some Privacy Portal exports wrap the conversation archives in another
// ZIP. Only open named parts one level down, never arbitrary attachments.
var chatGPTArchive = regexp.MustCompile(`(?i)^conversations(?:__[^/]*-chatgpt-\d+|-\d+)?\.zip$`)

func (j *importRun) readChatGPTPart(ctx context.Context, part *zip.File, finished *scratchFile) error {
	if part.UncompressedSize64 > maxImportBody {
		return api.Err(413, "IMPORT_TOO_LARGE", "A conversation archive exceeds the upload limit")
	}
	r, err := part.Open()
	if err != nil {
		return api.Err(400, "IMPORT_INVALID", "A conversation archive cannot be read")
	}
	defer r.Close()
	file, err := j.lease.create()
	if err != nil {
		return err
	}
	defer func() {
		j.lease.detach(file)
		file.release()
	}()
	if n, err := io.Copy(file, r); err != nil || uint64(n) != part.UncompressedSize64 {
		var refused *api.Error
		if errors.As(err, &refused) {
			return refused
		}
		return api.Err(400, "IMPORT_INVALID", "A conversation archive is incomplete")
	}
	// The final part is independent of the wrapper. Free the upload's
	// scratch space before building the cloud archive from that part.
	if finished != nil {
		j.lease.detach(finished)
		finished.release()
	}
	zr, err := zip.NewReader(file, file.Size())
	if err != nil {
		return api.Err(400, "IMPORT_INVALID", "A conversation archive is damaged")
	}
	return j.readExport(ctx, zr, nil)
}

var splitConversations = regexp.MustCompile(`^conversations-([0-9]+)\.json$`)

// conversationFiles are the conversations of an export: conversations.json
// and the parts ChatGPT splits a large history into, in the shallowest
// folder that has them.
func conversationFiles(names []string) []string {
	var found []string
	for _, name := range names {
		if base := path.Base(name); base == "conversations.json" || splitConversations.MatchString(base) {
			found = append(found, name)
		}
	}
	found = shallowest(found)
	order := func(name string) int {
		m := splitConversations.FindStringSubmatch(path.Base(name))
		if m == nil {
			return -1
		}
		n, _ := strconv.Atoi(m[1])
		return n
	}
	sort.SliceStable(found, func(a, b int) bool { return order(found[a]) < order(found[b]) })
	return found
}

// projectFiles are Claude's projects: one projects.json, or one file per
// project in a projects folder at the top of the archive.
func projectFiles(names []string) []string {
	var found, split []string
	for _, name := range names {
		switch {
		case path.Base(name) == "projects.json":
			found = append(found, name)
		case path.Base(path.Dir(name)) == "projects" && path.Ext(name) == ".json":
			split = append(split, name)
		}
	}
	return append(shallowest(found), shallowest(split)...)
}

func shallowest(names []string) []string {
	if len(names) == 0 {
		return nil
	}
	depth := func(name string) int { return strings.Count(name, "/") }
	least := depth(names[0])
	for _, name := range names {
		least = min(least, depth(name))
	}
	var kept []string
	for _, name := range names {
		if depth(name) == least {
			kept = append(kept, name)
		}
	}
	return kept
}

// conversation imports one chat of an export.
func (j *importRun) conversation(ctx context.Context, c *importer.Conversation, read func(string) ([]byte, error)) error {
	if c == nil || j.seen[c.Key] {
		return nil
	}
	j.seen[c.Key] = true
	t, err := j.conversationThread(c, read)
	if err != nil {
		return err
	}
	if j.key != nil {
		return j.toCloud(c.Key, "", &t)
	}
	return j.toDevice(ctx, c.Key, &t)
}

// conversationThread is an export's conversation in the thread format.
// Its message ids derive from the conversation, so the cloud and the
// device get the same thread. An image is read once however many of its
// attachments name it.
func (j *importRun) conversationThread(c *importer.Conversation, read func(string) ([]byte, error)) (domain.Thread, error) {
	held, loaded := map[string]domain.HeldImage{}, 0
	image := func(entry string) (domain.HeldImage, error) {
		if image, ok := held[entry]; ok {
			return image, nil
		}
		var image domain.HeldImage
		if data, err := read(entry); err == nil && slices.Contains(sniffedImages, http.DetectContentType(data)) {
			image = domain.HeldImage{MimeType: http.DetectContentType(data), Size: int64(len(data)), Base64: base64.StdEncoding.EncodeToString(data)}
		}
		if loaded += len(image.Base64); loaded > maxChatContent {
			return image, errContentTooLarge
		}
		held[entry] = image
		return image, nil
	}
	var first time.Time
	if len(c.Messages) > 0 {
		first = c.Messages[0].CreatedAt
	}
	created := firstTime(c.CreatedAt, c.UpdatedAt, first, api.Now())
	t := domain.Thread{Title: cmp.Or(strings.TrimSpace(c.Title), "Imported Chat"), TitleState: "generated", CreatedAt: isoString(created), UpdatedAt: isoString(firstTime(c.UpdatedAt, created)),
		Model: domain.AutoModelName, WebSearchEnabled: true, Messages: []domain.Message{}}
	for i, m := range c.Messages {
		id := uuid.NewSHA1(importNamespace, []byte(c.Key+"\x00"+strconv.Itoa(i))).String()
		message := domain.Message{ID: id, Role: m.Role, CreatedAt: isoString(firstTime(m.CreatedAt, created)), Content: m.Content}
		if m.Role == "assistant" {
			if m.Thoughts != "" {
				message.Timeline = append(message.Timeline, domain.Block{ID: id + "-thinking", Type: "thinking", Content: m.Thoughts})
			}
			if m.Content != "" {
				message.Timeline = append(message.Timeline, domain.Block{ID: id + "-content", Type: "content", Content: m.Content})
			}
		}
		for k, a := range m.Attachments {
			attachment := domain.Attachment{ID: cmp.Or(a.ID, id+"-attachment-"+strconv.Itoa(k)), Kind: "document", FileName: a.FileName, MimeType: a.MimeType, TextContent: a.TextContent}
			if a.Size > 0 {
				attachment.Size = new(a.Size)
			}
			if a.Audio {
				attachment.Kind = "audio"
			}
			// ChatGPT names original uploads by file ID, often with a .dat
			// extension. Only the archive index can supply this entry.
			if !a.Image && a.Entry != "" && read != nil {
				data, err := read(a.Entry)
				if err != nil || len(data) == 0 {
					j.warnings.filesLeftOut++
					continue
				}
				if loaded += len(data); loaded > maxChatContent {
					return domain.Thread{}, errContentTooLarge
				}
				attachment.Size = new(int64(len(data)))
				attachment.Original = &domain.OriginalFile{ArchiveBytes: data, FileName: a.FileName, MimeType: a.MimeType}
			}
			if a.OriginalPath != "" {
				if read == nil || !strings.HasPrefix(a.OriginalPath, originalsDir) || path.Clean(a.OriginalPath) != a.OriginalPath {
					j.warnings.filesLeftOut++
				} else if data, err := read(a.OriginalPath); err != nil || len(data) == 0 {
					j.warnings.filesLeftOut++
				} else {
					if loaded += len(data); loaded > maxChatContent {
						return domain.Thread{}, errContentTooLarge
					}
					attachment.Original = &domain.OriginalFile{ArchiveBytes: data, FileName: a.OriginalFileName, MimeType: a.OriginalMimeType}
				}
			}
			if !a.Image {
				if len(a.Pages) > 0 {
					if err := json.Unmarshal(a.Pages, &attachment.Pages); err != nil {
						return domain.Thread{}, errInvalidBackup("invalid document pages")
					}
				} else if a.PageEntry != "" && read != nil {
					data, err := read(a.PageEntry)
					if err != nil {
						return domain.Thread{}, err
					}
					if loaded += len(data); loaded > maxChatContent {
						return domain.Thread{}, errContentTooLarge
					}
					doc, err := attach.DecodeDocument(data)
					if err != nil {
						return domain.Thread{}, errInvalidBackup("invalid document pages")
					}
					attachment.Pages = doc.Pages
					attachment.TextContent = cmp.Or(doc.TextContent, attachment.TextContent)
				}
			}
			if a.Image {
				attachment.Kind = "image"
				if a.Entry != "" {
					image, err := image(a.Entry)
					if err != nil {
						return domain.Thread{}, err
					}
					if image.Base64 != "" {
						attachment.Base64, attachment.MimeType, attachment.Size = image.Base64, image.MimeType, new(image.Size)
					}
				}
			}
			message.Attachments = append(message.Attachments, attachment)
		}
		t.Messages = append(t.Messages, message)
	}
	return t, nil
}

func firstTime(times ...time.Time) time.Time {
	for _, t := range times {
		if !t.IsZero() {
			return t
		}
	}
	return time.Time{}
}

func isoString(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// project imports a Claude project with its documents. Projects are kept
// in the cloud only.
func (j *importRun) project(project *importer.Project) error {
	if j.key == nil {
		j.warnings.projectsSkipped++
		return nil
	}
	cloud, err := j.cloudArchive()
	if err != nil {
		return err
	}
	if err := cloud.entity("project", project.Key, "", cloudProject{Name: cmp.Or(project.Name, "Imported Project"), Description: project.Description, SystemInstructions: project.Instructions}); err != nil {
		return err
	}
	for i, doc := range project.Documents {
		source := project.Key + "/" + cmp.Or(doc.Key, strconv.Itoa(i))
		if err := cloud.entity("document", source, project.Key, cloudDocument{Filename: doc.FileName, ContentType: "text/markdown", SizeBytes: len(doc.Content), Content: doc.Content}); err != nil {
			return err
		}
	}
	return nil
}

// prepare leaves out of an imported chat what no client may keep: run
// state, server keys, messages of other roles, and attachments without
// their content. It counts what it leaves out.
func (j *importRun) prepare(t *domain.Thread) error {
	t.ActiveRun, t.ContextUsage, t.HiddenCount, t.Flagged, t.ImportedFrom = nil, nil, 0, false, nil
	t.LastRequestID, t.LastRequestKind = "", ""
	if _, err := time.Parse(time.RFC3339Nano, t.CreatedAt); err != nil {
		t.CreatedAt = cmp.Or(domain.ISOTime(t.UpdatedAt), api.Timestamp())
	}
	if _, err := time.Parse(time.RFC3339Nano, t.UpdatedAt); err != nil {
		t.UpdatedAt = t.CreatedAt
	}
	messages, content := t.Messages[:0], 0
	attachmentIDs := map[string]bool{}
	for _, m := range t.Messages {
		if !slices.Contains(domain.MessageRoles, m.Role) {
			continue
		}
		if _, err := time.Parse(time.RFC3339Nano, m.CreatedAt); err != nil {
			m.CreatedAt = t.CreatedAt
		}
		var attachments []domain.Attachment
		for position, a := range m.Attachments {
			// The device indexes original uploads by chat and attachment id.
			// Two occurrences with the same id can carry different files.
			if !api.IsIdentifier(a.ID) || attachmentIDs[a.ID] {
				a.ID = uuid.NewSHA1(importNamespace, fmt.Appendf(nil, "%s:%s:%d:%d", t.ID, a.ID, len(messages), position)).String()
			}
			attachmentIDs[a.ID] = true
			a.EncryptionKey, a.Key, a.StorageThreadID = "", "", ""
			if a.Original != nil && len(a.Original.ArchiveBytes) == 0 {
				a.Original = nil
			}
			if a.Original != nil {
				content += len(a.Original.ArchiveBytes)
			}
			for i, page := range a.Pages {
				if page.Image == "" {
					continue
				}
				_, encoded, ok := strings.Cut(page.Image, ",")
				if !ok || !strings.HasPrefix(page.Image, "data:") {
					encoded = page.Image
				}
				bytes, err := base64.StdEncoding.DecodeString(encoded)
				if err != nil || len(bytes) > maxArchiveImage || !slices.Contains(sniffedImages, http.DetectContentType(bytes)) {
					j.warnings.imagesLeftOut++
					a.Pages[i].Image = ""
				} else {
					a.Pages[i].Image = encoded
				}
			}
			a.FileName = cmp.Or(a.FileName, "attachment")
			switch {
			case a.IsImage() && a.Base64 == "":
				j.warnings.imagesLeftOut++
			case !a.IsImage() && !a.HasContent() && a.Original == nil:
				j.warnings.documentsLeftOut++
			default:
				attachments = append(attachments, a)
				content += a.ContentSize()
			}
		}
		m.Attachments = attachments
		messages = append(messages, m)
		j.attachments += len(attachments)
	}
	t.Messages = messages
	j.chats++
	j.messages += len(messages)
	j.content += content
	if j.chats > maxImportChats || j.messages > maxImportMessages || j.attachments > maxImportAttachments {
		return api.Err(413, "IMPORT_TOO_LARGE", "The archive holds more chats, messages or attachments than an import takes")
	}
	if content > maxChatContent || j.content > maxImportContent {
		return errContentTooLarge
	}
	return nil
}

// toDevice streams a chat back to its client under an id derived from the
// account, the source and the chat, so importing it again names it the same.
func (j *importRun) toDevice(ctx context.Context, sourceID string, t *domain.Thread) error {
	if err := j.prepare(t); err != nil {
		return err
	}
	if t.ProjectID != nil {
		j.warnings.projectLinksDropped++
	}
	created, _ := time.Parse(time.RFC3339Nano, t.CreatedAt)
	t.ID = fmt.Sprintf("%013d_%s", max(0, domain.MaxReverseMillis-created.UnixMilli()), uuid.NewSHA1(importNamespace, []byte(j.p.Scope()+"\x00"+j.source+"\x00"+sourceID)))
	t.ProjectID, t.Pinned = nil, false
	return j.out.thread(withOriginals(ctx, t))
}

// ImportThread is a device chat as its line carries it: each image as the
// copy and thumbnail an upload makes, with the archive's original beside it
// for its client to keep apart from the thread.
type ImportThread struct {
	domain.Thread
	Messages []importMessage `json:"messages"`
}

type importMessage struct {
	domain.Message
	Attachments []importAttachment `json:"attachments,omitzero"`
}

type importAttachment struct {
	domain.Attachment
	OriginalBase64 string `json:"originalBase64,omitempty"`
}

func withOriginals(ctx context.Context, t *domain.Thread) *ImportThread {
	line := &ImportThread{Thread: *t, Messages: make([]importMessage, len(t.Messages))}
	line.RecordVersion = domain.RecordVersion
	for i, m := range t.Messages {
		message := importMessage{Message: m}
		for _, a := range m.Attachments {
			attachment := importAttachment{Attachment: a}
			if a.IsImage() {
				attachment.OriginalBase64 = a.Base64
				attach.ModelImageCopy(ctx, &attachment.Attachment)
			}
			if original := a.Original; original != nil {
				attachment.OriginalBase64 = base64.StdEncoding.EncodeToString(original.ArchiveBytes)
				attachment.FileName = cmp.Or(original.FileName, a.FileName)
				attachment.MimeType = cmp.Or(original.MimeType, a.MimeType)
				attachment.Original = nil
			}
			message.Attachments = append(message.Attachments, attachment)
		}
		line.Messages[i] = message
	}
	return line
}

func (j *importRun) toCloud(sourceID, projectSourceID string, t *domain.Thread) error {
	if err := j.prepare(t); err != nil {
		return err
	}
	cloud, err := j.cloudArchive()
	if err != nil {
		return err
	}
	return cloud.chat(sourceID, projectSourceID, t)
}

func (j *importRun) cloudArchive() (*cloudArchive, error) {
	if j.cloud == nil {
		file, err := j.lease.create()
		if err != nil {
			return nil, err
		}
		j.cloud = newCloudArchive(file, j.source)
	}
	return j.cloud, nil
}

// importWarnings count what an import left out.
type importWarnings struct {
	imagesLeftOut, documentsLeftOut, projectsSkipped, projectLinksDropped, backupOmissions int
	filesLeftOut                                                                           int
}

func (w importWarnings) list() []string {
	out := []string{}
	for _, warning := range []struct {
		count int
		text  string
	}{
		{w.imagesLeftOut, "%d images were left out: the archive does not hold them, or they are not supported images."},
		{w.filesLeftOut, "%d original files were missing or unreadable."},
		{w.documentsLeftOut, "%d documents were left out: the archive holds no text for them."},
		{w.projectsSkipped, "Projects skipped: %d. This import includes chats only."},
		{w.projectLinksDropped, "%d chats were imported without their project."},
		{w.backupOmissions, "The backup left out %d items when it was made."},
	} {
		if warning.count > 0 {
			out = append(out, fmt.Sprintf(warning.text, warning.count))
		}
	}
	return out
}

// importStream answers an import: a line per device chat, then one that
// says it is done. An import that fails before its first line answers with
// an error alone; one that fails after ends with an error line.
type importStream struct {
	w       http.ResponseWriter
	enc     *json.Encoder
	started bool
}

type importLine struct {
	Thread *ImportThread `json:"thread,omitempty"`
	Done   *ImportDone   `json:"done,omitempty"`
	Error  *api.Error    `json:"error,omitempty"`
}

type ImportDone struct {
	JobID    *string  `json:"jobId"`
	Warnings []string `json:"warnings"`
}

func (s *importStream) start() {
	if s.started {
		return
	}
	s.started = true
	s.w.Header().Set("Content-Type", "application/x-ndjson")
	s.w.Header().Set("Cache-Control", "no-store")
	s.w.WriteHeader(http.StatusOK)
	s.enc = json.NewEncoder(s.w)
}

func (s *importStream) thread(t *ImportThread) error {
	s.start()
	if err := s.enc.Encode(importLine{Thread: t}); err != nil {
		return err
	}
	http.NewResponseController(s.w).Flush()
	return nil
}

func (s *importStream) finish(jobID *string, warnings []string, err error) {
	if err != nil && !s.started {
		api.Respond(s.w, nil, err)
		return
	}
	s.start()
	if err != nil {
		s.enc.Encode(importLine{Error: api.AsError(err)})
		return
	}
	s.enc.Encode(importLine{Done: &ImportDone{JobID: jobID, Warnings: warnings}})
}

// errAttachmentMissing is an attachment whose bytes its source does not hold.
var errAttachmentMissing = api.Err(404, "THREAD_NOT_FOUND", "The attachment was not found")

// A cloud archive holds what an import puts in the cloud, for the job
// that stores it: one entry per project, document and chat, each chat
// image's bytes as a blob, and a manifest listing the entities with where
// each came from.
type cloudArchive struct {
	file     *scratchFile
	zip      *zip.Writer
	manifest cloudManifest
	blobs    int
}

type cloudManifest struct {
	Format   string        `json:"format"`
	Version  int           `json:"version"`
	Source   string        `json:"source"`
	Entities []cloudEntity `json:"entities"`
}

// cloudEntity is one project, document or chat: the source's id for it,
// the source's id for its project, and the entry that holds it.
type cloudEntity struct {
	Kind            string `json:"kind"`
	SourceID        string `json:"sourceId"`
	ProjectSourceID string `json:"projectSourceId,omitempty"`
	Path            string `json:"path"`
}

// cloudProject and cloudDocument hold what the cloud keeps of each.
type cloudProject struct {
	Name               string `json:"name"`
	Description        string `json:"description,omitempty"`
	SystemInstructions string `json:"systemInstructions,omitempty"`
	Color              string `json:"color,omitempty"`
}

type cloudDocument struct {
	Filename    string `json:"filename"`
	ContentType string `json:"contentType"`
	SizeBytes   int    `json:"sizeBytes"`
	Content     string `json:"content"`
	FilePath    string `json:"filePath,omitempty"`
}

// cloudChat is a prepared thread with each image's bytes in a blob of the
// archive, named by the attachment, instead of inline.
type cloudChat struct {
	domain.Thread
	Messages []cloudMessage `json:"messages"`
}

type cloudMessage struct {
	domain.Message
	Attachments []cloudAttachment `json:"attachments,omitzero"`
}

type cloudAttachment struct {
	domain.Attachment
	ArchivePath  string `json:"archivePath,omitempty"`
	OriginalPath string `json:"originalPath,omitempty"`
}

func newCloudArchive(file *scratchFile, source string) *cloudArchive {
	return &cloudArchive{file: file, zip: zip.NewWriter(file), manifest: cloudManifest{Format: cloudImportFormat, Version: 1, Source: source, Entities: []cloudEntity{}}}
}

func (c *cloudArchive) entity(kind, sourceID, projectSourceID string, payload any) error {
	name := "entities/" + kind + "/" + strconv.Itoa(len(c.manifest.Entities)) + ".json"
	if err := writeEntry(c.zip, name, api.Raw(payload), true); err != nil {
		return err
	}
	c.manifest.Entities = append(c.manifest.Entities, cloudEntity{Kind: kind, SourceID: sourceID, ProjectSourceID: projectSourceID, Path: name})
	return nil
}

func (c *cloudArchive) blob(data []byte) (string, error) {
	name := "blobs/" + strconv.Itoa(c.blobs) + ".bin"
	if err := writeEntry(c.zip, name, data, false); err != nil {
		return "", err
	}
	c.blobs++
	return name, nil
}

// chat writes a prepared thread, its images as blobs.
func (c *cloudArchive) chat(sourceID, projectSourceID string, t *domain.Thread) error {
	payload := cloudChat{Thread: *t, Messages: make([]cloudMessage, 0, len(t.Messages))}
	payload.ProjectID = nil
	for _, m := range t.Messages {
		message := cloudMessage{Message: m}
		for _, a := range m.Attachments {
			attachment := cloudAttachment{Attachment: a}
			if a.IsImage() {
				data, err := base64.StdEncoding.DecodeString(a.Base64)
				if err != nil {
					return api.Err(400, "IMPORT_INVALID", "An image is not valid base64")
				}
				name, err := c.blob(data)
				if err != nil {
					return err
				}
				attachment.ArchivePath, attachment.Base64 = name, ""
			}
			if original := a.Original; original != nil {
				name, err := c.blob(original.ArchiveBytes)
				if err != nil {
					return err
				}
				attachment.OriginalPath = name
			}
			message.Attachments = append(message.Attachments, attachment)
		}
		payload.Messages = append(payload.Messages, message)
	}
	return c.entity("chat", sourceID, projectSourceID, payload)
}

func (c *cloudArchive) finish() error {
	if err := writeEntry(c.zip, ManifestPath, api.Raw(c.manifest), true); err != nil {
		return err
	}
	return c.zip.Close()
}
