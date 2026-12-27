package archives

import (
	"archive/zip"
	"bytes"
	"cmp"
	"compress/flate"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/jobs"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/seal"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

type Service struct {
	CPClient     *http.Client
	Scratch      *Scratch
	Attachments  *attach.Service
	Auth         *auth.Authenticator
	Controlplane string
	Store        *store.Store
	// Imports runs each caller's cloud import.
	Imports *jobs.Runner[ImportReport]
	// Delegated marks a single-use archive worker whose concurrency slot was
	// already acquired by the front process before spawning the worker.
	Delegated        bool
	ClaimCloudImport func() bool
	CloudImportEnded func()
	// anonymousExports are the signed-out callers with an export running,
	// and imports the accounts with an import running.
	anonymousExports, imports runningArchives
}

// Busy reports whether this archive service holds a running or retained cloud
// import job.
func (ar *Service) Busy() bool {
	return ar != nil && ar.Imports.Busy()
}

// Only the user-facing summary of a Bunker call belongs in the sealed share.
// Rebuild the block so new private fields stay out by default.
func sharedTimeline(timeline []domain.Block) []domain.Block {
	blocks := domain.CheckedWidgets(timeline)
	for i, b := range blocks {
		if !domain.IsBunkerTool(b.Name) {
			continue
		}
		var args struct {
			Summary string `json:"summary"`
		}
		if json.Unmarshal([]byte(domain.HistoryArgs(b.Arguments)), &args) != nil {
			args.Summary = ""
		}
		blocks[i] = domain.Block{ID: b.ID, Type: b.Type, ToolCallID: b.ToolCallID, Name: b.Name, Complete: b.Complete, Arguments: string(api.Raw(args))}
	}
	return blocks
}

func (ar *Service) ShareThread(ctx context.Context, p *auth.Principal, _ auth.ContentKey, in *ShareRequest) (any, error) {
	defer in.ClearKey()
	id := in.ThreadID
	var t domain.Thread
	if in.Local {
		var err error
		if t, err = domain.ReadDeviceThread(id, in.Thread); err != nil {
			return nil, err
		}
	} else {
		key, err := auth.DecodeContentKey(in.Key)
		in.ClearKey()
		if err != nil {
			return nil, err
		}
		defer clear(key[:])
		row, err := ar.Store.LoadThread(ctx, p, key, id)
		clear(key[:])
		if err != nil {
			return nil, err
		}
		t = row.Thread
	}
	payload := domain.SharePayload{V: 1, Title: t.Title, Messages: []domain.ShareMessage{}, CreatedAt: domain.Millis(t.CreatedAt)}
	// A share shows the conversation; the summaries the model read in place
	// of its older messages are not part of it.
	for _, m := range t.Messages {
		if m.Role == domain.CompactionRole {
			continue
		}
		shared := domain.ShareMessage{Role: m.Role, Content: m.Content, Timestamp: domain.Millis(m.CreatedAt), Timeline: sharedTimeline(m.Timeline), ModelDisplayName: m.ModelDisplayName, IsError: m.IsError, Quote: m.Quote, Annotations: m.Annotations, Answers: m.Answers}
		for _, a := range m.Attachments {
			view := domain.ViewAttachment(&a).Attachment
			view.EncryptionKey = a.EncryptionKey
			// A device chat keeps no uploaded files in the cloud.
			if !in.Local {
				view.Original = a.Original
			}
			shared.Attachments = append(shared.Attachments, view)
		}
		payload.Messages = append(payload.Messages, shared)
	}
	ciphertext, shareKey, err := seal.SealShare(api.Raw(payload))
	if errors.Is(err, seal.ErrShareTooLarge) {
		return nil, api.Err(413, "PAYLOAD_TOO_LARGE", "The chat is too large to share")
	}
	if err != nil {
		return nil, err
	}
	// A share is keyed by its chat, like the web client's: the control plane keeps a shared
	// chat's blobs, and the owner can revoke the link by chat.
	if _, err := ar.shareRequest(ctx, p, http.MethodPut, id, ciphertext); err != nil {
		return nil, err
	}
	return struct {
		URL string `json:"url"`
	}{domain.ChatURL + "/share/" + url.PathEscape(id) + "#v2:" + shareKey}, nil
}

// The share endpoints authenticate the owner's Clerk session, in the
// workspace it names.
func (ar *Service) shareRequest(ctx context.Context, p *auth.Principal, method, id string, body []byte) ([]byte, error) {
	ctx = auth.WithCallerKey(ctx, string(p.JWT))
	path := ar.Controlplane + "/api/shares/" + url.PathEscape(id)
	if method == http.MethodGet {
		path += "/status"
	}
	req, err := http.NewRequestWithContext(ctx, method, path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if p.Org != "" {
		req.Header.Set(controlplane.HeaderClerkOrgID, p.Org)
	}
	if method == http.MethodPut {
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("X-Format-Version", "1")
	}
	resp, err := ar.CPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode/100 != 2 {
		var refused struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(b, &refused) == nil && refused.Code == controlplane.StatusChatSeatRequired {
			return nil, store.SeatRequired()
		}
		return nil, api.DownstreamError(resp.StatusCode, b)
	}
	return b, nil
}

func (ar *Service) RevokeShare(ctx context.Context, p *auth.Principal, _ auth.ContentKey, in *api.ThreadRequest) (any, error) {
	if _, err := ar.shareRequest(ctx, p, http.MethodDelete, in.ThreadID, nil); err != nil && api.AsError(err).HTTP != 404 {
		return nil, err
	}
	return struct{}{}, nil
}

func (ar *Service) ShareStatus(ctx context.Context, p *auth.Principal, _ auth.ContentKey, in *api.ThreadRequest) (any, error) {
	b, err := ar.shareRequest(ctx, p, http.MethodGet, in.ThreadID, nil)
	if err != nil {
		return nil, err
	}
	var status struct {
		Shared *bool `json:"shared"`
	}
	if json.Unmarshal(b, &status) != nil || status.Shared == nil {
		return nil, api.Err(502, "UPSTREAM_REFUSED", "Invalid share status")
	}
	return struct {
		Shared bool `json:"shared"`
	}{*status.Shared}, nil
}

// SharedThreadView is an opened share's payload, read like any old chat.
func SharedThreadView(id string, payload []byte) (domain.SharedThread, error) {
	t, err := domain.ReadThread(id, payload)
	if err != nil {
		return domain.SharedThread{}, err
	}
	shared := domain.SharedThread{Title: t.Title, CreatedAt: domain.Present(t.CreatedAt), Messages: []domain.SharedMessage{}}
	for i := range t.Messages {
		m := &t.Messages[i]
		view := domain.SharedMessage{MessageView: domain.ViewMessage(m)}
		for j, a := range view.MessageView.Attachments {
			shared := domain.SharedAttachment{AttachmentView: a, AttKey: domain.Present(m.Attachments[j].EncryptionKey)}
			if o := m.Attachments[j].Original; o != nil {
				shared.Original = &domain.SharedOriginal{ID: o.ID, AttKey: o.EncryptionKey}
			}
			view.Attachments = append(view.Attachments, shared)
		}
		shared.Messages = append(shared.Messages, view)
	}
	return shared, nil
}

func (ar *Service) OpenShare(ctx context.Context, _ *auth.Principal, _ auth.ContentKey, in *openShareRequest) (any, error) {
	id := in.ShareID
	fragment, ok := strings.CutPrefix(in.Fragment, "v2:")
	if !ok {
		return nil, api.Err(400, "BAD_REQUEST", "A v2 share fragment is required")
	}
	req, _ := http.NewRequestWithContext(ctx, "GET", ar.Controlplane+"/api/shares/"+url.PathEscape(id), nil)
	resp, err := ar.CPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	ciphertext, err := io.ReadAll(io.LimitReader(resp.Body, seal.MaxShareBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		return nil, api.DownstreamError(resp.StatusCode, ciphertext)
	}
	plain, err := seal.OpenShare(fragment, ciphertext)
	if err != nil {
		return nil, api.Err(400, "BAD_REQUEST", "Invalid shared thread")
	}
	defer clear(plain)
	var version struct {
		V float64 `json:"v"`
	}
	if trimmed := bytes.TrimSpace(plain); len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, &version) != nil || int(version.V) != 1 {
		return nil, api.Err(400, "BAD_REQUEST", "Invalid shared thread")
	}
	return SharedThreadView(id, plain)
}

// An export is one streamed ZIP archive of the chats a client keeps on its
// device, which it sends, and, with its content key, everything it stores
// in the cloud. Native backups hold every chat whole; a conversations
// export holds them in the Claude-compatible format the web app wrote.

const (
	// maxExportBody bounds an export request: its device chats and the
	// images they show.
	maxExportBody = 512 << 20
	// maxExportParts bounds the chats and images an export request sends.
	maxExportParts = maxArchiveEntries
	// maxProjectsExport bounds the Claude-compatible projects file.
	maxProjectsExport = 64 << 20
)

type exportOptions struct {
	api.KeyRequest
	Format    string `json:"format"`
	ProjectID string `json:"projectId,omitempty"`
}

// exportForm is an export request: its options, and its device chats and
// the originals of their images, spooled to scratch space.
type exportForm struct {
	options   exportOptions
	spool     *scratchFile
	threads   []spooledPart
	originals map[string]spooledPart
}

type spooledPart struct {
	offset, size int64
}

func (ar *Service) HandleExport(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	// An archive calls no model, so any caller may make one, with or
	// without chat access: a signed-out caller of the chats its tab keeps.
	p, err := ar.Auth.Caller(r, true)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	limit := int64(maxExportBody)
	if p.Anonymous {
		limit = maxAnonymousExportBody
		if !ar.Delegated {
			end, err := ar.anonymousExports.start(p, maxAnonymousExports)
			if err != nil {
				api.Respond(w, nil, err)
				return
			}
			defer end()
		}
	}
	size, err := requestSize(r, limit)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	lease, err := ar.Scratch.Lease(r.Context(), size)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer lease.Release()
	lift := api.IdleBody(w, r, ar.Scratch.Idle)
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	form, err := readExportForm(r, lease, func(options exportOptions) error {
		if p.Anonymous && len(options.Key) != 0 {
			return auth.ErrAnonymousCloud
		}
		return ar.Store.AuthorizeArchive(r.Context(), p, options.Key, "export")
	})
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer form.options.ClearKey()
	lift()
	var key *auth.ContentKey
	if len(form.options.Key) != 0 {
		decoded, err := auth.DecodeContentKey(form.options.Key)
		form.options.ClearKey()
		if err != nil {
			api.Respond(w, nil, err)
			return
		}
		defer clear(decoded[:])
		key = &decoded
	}
	ctx := r.Context()
	switch form.options.Format {
	case "native":
		streamArchive(w, "tinfoil-backup.zip", func(out *archiveResponse) error { return ar.writeBackup(ctx, p, key, form, out, started) })
	case "conversations":
		streamArchive(w, "tinfoil-chats.zip", func(out *archiveResponse) error { return ar.writeConversations(ctx, p, key, form, out, started) })
	case "claude-projects":
		if key == nil {
			api.Respond(w, nil, api.Err(401, "KEY_REQUIRED", "A content key is required"))
			return
		}
		projects, err := ar.claudeProjects(ctx, p, *key)
		if err == nil {
			w.Header().Set("Content-Disposition", `attachment; filename="projects.json"`)
		}
		api.Respond(w, projects, err)
	case "project":
		if key == nil {
			api.Respond(w, nil, api.Err(401, "KEY_REQUIRED", "A content key is required"))
			return
		}
		if err := api.RequireID("projectId", form.options.ProjectID); err != nil {
			api.Respond(w, nil, err)
			return
		}
		project, err := ar.Store.LoadProject(ctx, p, *key, form.options.ProjectID)
		if err != nil {
			api.Respond(w, nil, err)
			return
		}
		streamArchive(w, projectArchiveFilename(project.Name), func(out *archiveResponse) error {
			return ar.writeProjectExport(ctx, p, *key, project, out, started)
		})
	default:
		api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "format must be native, conversations, claude-projects or project"))
	}
}

func readExportForm(r *http.Request, lease *Lease, authorize func(exportOptions) error) (_ *exportForm, err error) {
	reader, err := r.MultipartReader()
	if err != nil {
		return nil, api.Err(400, "BAD_REQUEST", "Expected multipart form data")
	}
	spool, err := lease.create()
	if err != nil {
		return nil, err
	}
	form := &exportForm{spool: spool, originals: map[string]spooledPart{}}
	defer func() {
		if err != nil {
			form.options.ClearKey()
		}
	}()
	hasOptions, ids := false, map[string]bool{}
	for count := 0; ; count++ {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil || count >= maxExportParts {
			return nil, formError(err)
		}
		switch part.FormName() {
		case "options":
			if hasOptions {
				return nil, api.Err(400, "BAD_REQUEST", "Duplicate multipart field")
			}
			hasOptions = true
			if err := decodeFormField(part, &form.options); err != nil {
				return nil, err
			}
			if err := authorize(form.options); err != nil {
				return nil, err
			}
		case "thread":
			if !hasOptions {
				return nil, api.Err(400, "BAD_REQUEST", "options must precede the chats")
			}
			data, err := io.ReadAll(io.LimitReader(part, domain.MaxTurnBody+1))
			if err != nil {
				return nil, formError(err)
			}
			if len(data) > domain.MaxTurnBody {
				return nil, api.Err(413, "PAYLOAD_TOO_LARGE", "A chat exceeds the size limit")
			}
			if !api.IsObject(data) {
				return nil, api.Err(400, "BAD_REQUEST", "Each thread must be an object")
			}
			id, err := domain.ThreadIDOf(data)
			if err != nil {
				return nil, err
			}
			if err := domain.ValidateLocalThread(data); err != nil {
				return nil, err
			}
			if ids[id] {
				return nil, api.Err(400, "BAD_REQUEST", "Each thread is sent once")
			}
			ids[id] = true
			spooled, err := form.spoolPart(bytes.NewReader(data))
			if err != nil {
				return nil, err
			}
			form.threads = append(form.threads, spooled)
		case "file":
			if !hasOptions {
				return nil, api.Err(400, "BAD_REQUEST", "options must precede the files")
			}
			id := part.FileName()
			if err := api.RequireID("file name", id); err != nil {
				return nil, err
			}
			if _, ok := form.originals[id]; ok {
				return nil, api.Err(400, "BAD_REQUEST", "Each file is sent once")
			}
			spooled, err := form.spoolPart(io.LimitReader(part, int64(attach.MaxUploadBytes)+1))
			if err != nil {
				return nil, err
			}
			if spooled.size > int64(attach.MaxUploadBytes) {
				return nil, api.Err(413, "ATTACHMENT_TOO_LARGE", "A file exceeds the size limit")
			}
			form.originals[id] = spooled
		default:
			return nil, api.Err(400, "BAD_REQUEST", "Unknown multipart field: "+part.FormName())
		}
		part.Close()
	}
	if !hasOptions {
		return nil, api.Err(400, "BAD_REQUEST", "options are required")
	}
	return form, nil
}

func (f *exportForm) spoolPart(r io.Reader) (spooledPart, error) {
	offset := f.spool.Size()
	n, err := io.Copy(f.spool, r)
	if err != nil {
		return spooledPart{}, formError(err)
	}
	return spooledPart{offset: offset, size: n}, nil
}

func (f *exportForm) read(part spooledPart) ([]byte, error) {
	return io.ReadAll(f.spool.section(part.offset, part.size))
}

// thread reads one of the request's device chats.
func (f *exportForm) thread(i int) (domain.Thread, error) {
	data, err := f.read(f.threads[i])
	if err != nil {
		return domain.Thread{}, err
	}
	id, err := domain.ThreadIDOf(data)
	if err != nil {
		return domain.Thread{}, err
	}
	t, err := domain.ReadDeviceThread(id, data)
	if err != nil {
		return domain.Thread{}, err
	}
	// Device uploads can only refer to files in this multipart request.
	for i, m := range t.Messages {
		for j, a := range m.Attachments {
			t.Messages[i].Attachments[j].Original = nil
			if _, ok := f.originals[a.ID]; ok && (!a.IsImage() || a.Base64 != "") {
				t.Messages[i].Attachments[j].Original = &domain.OriginalFile{ID: a.ID}
			}
		}
	}
	return t, nil
}

// deviceImage is a device chat image's bytes: the original its client
// sent, or the copy the chat holds.
func (f *exportForm) deviceImage(a *domain.Attachment) ([]byte, error) {
	if part, ok := f.originals[a.ID]; ok && a.Original == nil {
		return f.read(part)
	}
	if a.Base64 == "" {
		return nil, errAttachmentMissing
	}
	data, err := base64.StdEncoding.DecodeString(a.Base64)
	if err != nil {
		return nil, errAttachmentMissing
	}
	return data, nil
}

// noDocument is a device chat's document, which holds whatever content it has.
func noDocument(*domain.Attachment) error { return errAttachmentMissing }

// cloudImage is a stored image's bytes; one buckets no longer holds is missing.
func (ar *Service) cloudImage(ctx context.Context, p *auth.Principal) func(*domain.Attachment) ([]byte, error) {
	return func(a *domain.Attachment) ([]byte, error) {
		if a.Base64 == "" && a.StorageKey() == "" {
			return nil, errAttachmentMissing
		}
		return readStored(ctx, func() ([]byte, error) { return ar.Attachments.Bytes(ctx, p, a) })
	}
}

func (ar *Service) cloudDocument(ctx context.Context, p *auth.Principal) func(*domain.Attachment) error {
	return func(a *domain.Attachment) error {
		_, err := readStored(ctx, func() (struct{}, error) { return struct{}{}, ar.Attachments.InflateDocument(ctx, p, a) })
		return err
	}
}

// missing is whether an attachment's content is left out: its source does
// not hold it, or did not serve it.
func missing(err error) bool { return err == errAttachmentMissing || err == errAttachmentUnavailable }

// logFailedExport records an export that failed as it was written: why, how
// long its request ran, and how many chats it held by then.
func logFailedExport(ctx context.Context, format string, started time.Time, chats int, err error) {
	if err == nil {
		return
	}
	e := api.AsError(err)
	slog.Warn("export failed", "format", format, "code", e.Code, "status", e.HTTP, "canceled", ctx.Err() != nil, "elapsed", time.Since(started).Round(time.Millisecond), "chats", chats)
}

// streamArchive answers with an archive as it is written. A failure before
// its first bytes is answered as an error; one after cuts the response,
// so the client never keeps a partial archive.
func streamArchive(w http.ResponseWriter, name string, write func(*archiveResponse) error) {
	out := &archiveResponse{w: w, name: name}
	if err := write(out); err != nil {
		if !out.started {
			api.Respond(w, nil, err)
			return
		}
		panic(http.ErrAbortHandler)
	}
}

type archiveResponse struct {
	w       http.ResponseWriter
	name    string
	started bool
}

func (a *archiveResponse) Write(p []byte) (int, error) {
	if !a.started {
		a.started = true
		a.w.Header().Set("Content-Type", "application/zip")
		a.w.Header().Set("Cache-Control", "no-store")
		a.w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": a.name}))
		a.w.WriteHeader(http.StatusOK)
	}
	return a.w.Write(p)
}

// Flush sends the client what the archive has written so far.
func (a *archiveResponse) Flush() error {
	if !a.started {
		return nil
	}
	return http.NewResponseController(a.w).Flush()
}

// writeBackup writes a native backup: the cloud's projects, documents and
// chats when the key is given, then the device's chats.
func (ar *Service) writeBackup(ctx context.Context, p *auth.Principal, key *auth.ContentKey, form *exportForm, out io.Writer, started time.Time) (err error) {
	b := NewBackupWriter(out)
	defer func() {
		logFailedExport(ctx, "native", started, b.manifest.Counts.CloudChats+b.manifest.Counts.LocalChats, err)
	}()
	rel := backupRelationships{ProjectChats: []projectChatLink{}, ProjectDocuments: []projectDocumentLink{}, ChatImages: []chatImageLink{}}
	cloudChats := map[string]bool{}
	if key != nil {
		if err := ar.renewGrant(ctx, p, key); err != nil {
			return err
		}
		projects := map[string]bool{}
		err := ar.Store.EachRowOrUnreadable(ctx, p, *key, "project", "", func(row *domain.StoredRow) error {
			project, err := domain.ReadProject(row)
			if err != nil {
				b.omit(BackupOmission{Kind: "project", SourceID: row.ID, Category: "invalid", Reason: "row_unreadable"})
				return nil
			}
			if err := b.addJSON("projects", BackupEntityPath("projects", project.ID), project); err != nil {
				return err
			}
			b.manifest.Counts.Projects++
			projects[project.ID] = true
			docs, err := ar.Store.ProjectDocuments(ctx, p, *key, project.ID, func(row string, _ error) error {
				b.omit(BackupOmission{Kind: "project_document", SourceID: strings.TrimPrefix(row, project.ID+"/"), ParentSourceID: project.ID, Category: "invalid", Reason: "row_unreadable"})
				return nil
			})
			if err != nil {
				return err
			}
			for _, doc := range docs {
				entry := BackupDocument{ID: doc.ID, ProjectID: project.ID, Filename: doc.Filename, ContentType: doc.ContentType, SizeBytes: doc.SizeBytes, ExtractedText: doc.Content, CreatedAt: domain.LooseTime(doc.CreatedAt), UpdatedAt: domain.LooseTime(doc.UpdatedAt)}
				if doc.File != nil {
					data, err := readStored(ctx, func() ([]byte, error) { return ar.Store.DocumentFile(ctx, p, &doc) })
					if missing(err) {
						b.omit(BackupOmission{Kind: "original_file", SourceID: doc.ID, ParentSourceID: project.ID, Category: "unavailable", Reason: "attachment_unreadable"})
					} else if err != nil {
						return err
					} else {
						entry.OriginalPath = originalPath(BackupDocumentPath(project.ID, doc.ID))
						if err := b.Add(originalKind, entry.OriginalPath, data); err != nil {
							return err
						}
					}
				}
				if err := b.addJSON("project_documents", BackupDocumentPath(project.ID, doc.ID), entry); err != nil {
					return err
				}
				b.manifest.Counts.ProjectDocuments++
				rel.ProjectDocuments = append(rel.ProjectDocuments, projectDocumentLink{project.ID, doc.ID})
			}
			return nil
		}, func(id string) {
			b.omit(BackupOmission{Kind: "project", SourceID: id, Category: "invalid", Reason: "row_unreadable"})
		})
		if err != nil {
			return err
		}
		err = ar.eachStoredChat(ctx, p, key, func(id string) {
			b.omit(BackupOmission{Kind: "cloud_chat", SourceID: id, Category: "invalid", Reason: "row_unreadable"})
		}, nil, func(t *domain.Thread, image func(*domain.Attachment) ([]byte, error), document func(*domain.Attachment) error) error {
			cloudChats[t.ID] = true
			if project := domain.ValueOr(t.ProjectID, ""); project != "" {
				if projects[project] {
					rel.ProjectChats = append(rel.ProjectChats, projectChatLink{project, t.ID})
				} else {
					t.ProjectID = nil
					b.omit(BackupOmission{Kind: "relationship", SourceID: t.ID, ParentSourceID: project, Category: "unavailable", Reason: "project_reference_unavailable"})
				}
			}
			return backupChat(b, &rel, "cloud_chats", t, image, document)
		})
		if err != nil {
			return err
		}
	}
	for i := range form.threads {
		t, err := form.thread(i)
		if err != nil {
			return err
		}
		// A chat moved to the cloud whose device copy remains is kept once.
		if cloudChats[t.ID] {
			b.omit(BackupOmission{Kind: "local_chat", SourceID: t.ID, Category: "invalid", Reason: "duplicate_chat_id"})
			continue
		}
		if err := backupChat(b, &rel, "local_chats", &t, form.deviceImage, noDocument); err != nil {
			return err
		}
	}
	if err := b.addJSON("relationships", relationshipsPath, rel); err != nil {
		return err
	}
	b.manifest.Counts.Relationships = rel.count()
	return b.close(uuid.NewString(), api.Now())
}

// eachStoredChat hands write the stored chats page by page, with the reads
// of each chat's attachments, leaving out those skip, when given, names. It
// names each chat this harness or the key cannot read.
func (ar *Service) eachStoredChat(ctx context.Context, p *auth.Principal, key *auth.ContentKey, unreadable func(id string), skip func(*domain.Thread) bool, write func(t *domain.Thread, image func(*domain.Attachment) ([]byte, error), document func(*domain.Attachment) error) error) error {
	return ar.eachStoredChatInProject(ctx, p, key, "", unreadable, skip, write)
}

func (ar *Service) eachStoredChatInProject(ctx context.Context, p *auth.Principal, key *auth.ContentKey, projectID string, unreadable func(id string), skip func(*domain.Thread) bool, write func(t *domain.Thread, image func(*domain.Attachment) ([]byte, error), document func(*domain.Attachment) error) error) error {
	if err := ar.renewGrant(ctx, p, key); err != nil {
		return err
	}
	return ar.Store.EachPage(ctx, p, *key, "chat", projectID, func(rows []domain.StoredRow, unopened []string) error {
		for _, id := range unopened {
			unreadable(id)
		}
		chats := make([]*domain.Thread, 0, len(rows))
		for i := range rows {
			read, err := domain.ReadThreadRow(&rows[i])
			if err != nil {
				unreadable(rows[i].ID)
				continue
			}
			if skip == nil || !skip(&read.Thread) {
				chats = append(chats, &read.Thread)
			}
		}
		if err := ar.renewGrant(ctx, p, key); err != nil {
			return err
		}
		reads := ar.readAhead(ctx, p, chats)
		defer reads.close()
		for k, t := range chats {
			image, document := reads.chat(k)
			if err := write(t, image, document); err != nil {
				return err
			}
		}
		return nil
	})
}

// renewGrant has the export's grant last another while from now. An export
// of many chats can outlive the grant it began with; the request it serves,
// which ends with it, bounds it.
func (ar *Service) renewGrant(ctx context.Context, p *auth.Principal, key *auth.ContentKey) error {
	return ar.Store.AuthorizeArchive(ctx, p, key[:], "export")
}

// backupChat writes a chat with each of its images beside it. An image or
// document whose content cannot be read is left out and listed as omitted.
func backupChat(b *BackupWriter, rel *backupRelationships, kind string, t *domain.Thread, image func(*domain.Attachment) ([]byte, error), document func(*domain.Attachment) error) error {
	entry := backupThread{Thread: *t, Messages: make([]backupMessage, 0, len(t.Messages))}
	entry.ActiveRun, entry.LastRequestID, entry.LastRequestKind, entry.Flagged, entry.HiddenCount, entry.RecordVersion, entry.ImportedFrom = nil, "", "", false, 0, 0, nil
	omit := func(id string, err error) {
		reason := "attachment_not_found"
		if err == errAttachmentUnavailable {
			reason = "attachment_unreadable"
		}
		b.omit(BackupOmission{Kind: "attachment", SourceID: id, ParentSourceID: t.ID, Category: "unavailable", Reason: reason})
	}
	addImage := func(meta backupImage, data []byte) error {
		meta.MimeType, meta.SizeBytes = http.DetectContentType(data), new(int64(len(data)))
		if err := b.addJSON("images", BackupImagePath(meta.ID, ".json"), meta); err != nil {
			return err
		}
		if err := b.Add("images", BackupImagePath(meta.ID, ".bin"), data); err != nil {
			return err
		}
		b.manifest.Counts.Images++
		rel.ChatImages = append(rel.ChatImages, chatImageLink{t.ID, meta.ID})
		return nil
	}
	for i, m := range t.Messages {
		message := backupMessage{Message: m}
		for j, a := range m.Attachments {
			id := fmt.Sprintf("%s/%d/%d", t.ID, i, j)
			if !a.IsImage() && !a.HasContent() && a.StorageKey() != "" {
				if err := document(&a); missing(err) {
					omit(id, err)
					if a.Original == nil {
						continue
					}
				} else if err != nil {
					return err
				}
			}
			attachment := backupAttachment{Attachment: a}
			attachment.Base64, attachment.EncryptionKey, attachment.Key, attachment.StorageThreadID, attachment.Attachment.Pages, attachment.Original = "", "", "", "", nil, nil
			if a.IsImage() {
				data, err := image(&a)
				if missing(err) {
					omit(id, err)
					continue
				}
				if err != nil {
					return err
				}
				if err := addImage(backupImage{ID: id, ChatID: t.ID, MessageIndex: i, AttachmentID: a.ID, FileName: cmp.Or(a.FileName, "image"), Description: a.Description}, data); err != nil {
					return err
				}
				attachment.ImageID = id
			}
			for k, page := range a.Pages {
				shown := backupPage{Page: page.Page, Text: page.Text, IsScanned: page.IsScanned}
				if page.Image != "" {
					pageID := fmt.Sprintf("%s/page/%d", id, k)
					_, encoded, found := strings.Cut(page.Image, ",")
					if !found || !strings.HasPrefix(page.Image, "data:") {
						encoded = page.Image
					}
					data, err := base64.StdEncoding.DecodeString(encoded)
					if err != nil {
						omit(pageID, errAttachmentMissing)
					} else if err := addImage(backupImage{ID: pageID, ChatID: t.ID, MessageIndex: i, AttachmentID: a.ID, Page: new(page.Page), FileName: fmt.Sprintf("%s-page-%d.jpg", a.ID, page.Page)}, data); err != nil {
						return err
					} else {
						shown.ImageID = pageID
					}
				}
				attachment.Pages = append(attachment.Pages, shown)
			}
			if o := a.Original; o != nil {
				data, err := image(originalBlob(o))
				if missing(err) {
					omit(id, err)
				} else if err != nil {
					return err
				} else {
					attachment.archiveFile = fileMetadata(&a, chatOriginalPath(kind, t.ID, i, len(message.Attachments)), data)
					if err := b.Add(originalKind, attachment.OriginalPath, data); err != nil {
						return err
					}
				}
			}
			message.Attachments = append(message.Attachments, attachment)
		}
		entry.Messages = append(entry.Messages, message)
	}
	if err := b.addJSON(kind, BackupEntityPath(kind, t.ID), entry); err != nil {
		return err
	}
	if kind == "cloud_chats" {
		b.manifest.Counts.CloudChats++
	} else {
		b.manifest.Counts.LocalChats++
	}
	return nil
}

// The conversations export is Claude's conversation format with Tinfoil's
// attachments, as the web app wrote it: conversations.json, each image's
// bytes under attachments/, and a manifest of them.

type exportConversation struct {
	UUID         string          `json:"uuid"`
	Name         string          `json:"name"`
	CreatedAt    string          `json:"created_at"`
	UpdatedAt    string          `json:"updated_at"`
	ProjectID    string          `json:"projectId,omitempty"`
	ChatMessages []exportMessage `json:"chat_messages"`
}

type exportMessage struct {
	UUID        string             `json:"uuid"`
	Text        string             `json:"text"`
	Sender      string             `json:"sender"`
	CreatedAt   string             `json:"created_at"`
	Content     []exportThinking   `json:"content,omitempty"`
	Attachments []exportAttachment `json:"attachments,omitempty"`
}

type exportThinking struct {
	Type     string `json:"type"`
	Thinking string `json:"thinking"`
}

type exportAttachment struct {
	archiveFile
	Pages       []domain.DocumentPage `json:"pages,omitempty"`
	ID          string                `json:"id"`
	Type        string                `json:"type"`
	FileName    string                `json:"fileName"`
	MimeType    string                `json:"mimeType,omitempty"`
	FileSize    *int64                `json:"fileSize,omitempty"`
	ExportPath  string                `json:"exportPath,omitempty"`
	TextContent string                `json:"textContent,omitempty"`
}

// The export's binary reader addresses a blob by id and key regardless of
// its content type. The kind routes the second read past document parsing.
func originalBlob(o *domain.OriginalFile) *domain.Attachment {
	return &domain.Attachment{ID: o.ID, EncryptionKey: o.EncryptionKey, Kind: "image"}
}

func fileMetadata(a *domain.Attachment, name string, data []byte) archiveFile {
	f := archiveFile{OriginalPath: name, OriginalFileName: cmp.Or(a.Original.FileName, a.FileName), OriginalMimeType: a.Original.MimeType}
	if a.IsImage() && f.OriginalMimeType == "" {
		f.OriginalMimeType = http.DetectContentType(data)
	}
	f.OriginalMimeType = cmp.Or(f.OriginalMimeType, a.MimeType)
	return f
}

type ConversationsManifest struct {
	Version         int            `json:"version"`
	CreatedAt       string         `json:"created_at"`
	ChatCount       int            `json:"chat_count"`
	AttachmentCount int            `json:"attachment_count"`
	Attachments     []exportedFile `json:"attachments"`
	Warnings        []string       `json:"warnings"`
}

type exportedFile struct {
	ExportPath string `json:"exportPath"`
	SHA256     string `json:"sha256"`
	FileSize   int    `json:"fileSize"`
}

// conversationsExport sends conversations.json as it reads the chats, then
// the images they show, then the manifest. Each image is read before its
// chat is written, so a chat names only the images the archive holds, and
// read again once every chat is written: kept meanwhile, an export's images
// could take more scratch space than there is.
type conversationsExport struct {
	zip *zip.Writer
	out *archiveResponse
	// conversations is conversations.json, which deflate compresses.
	conversations io.Writer
	deflate       *flate.Writer
	used          map[string]bool
	suffixes      map[string]int // the number each image path is next tried with
	manifest      ConversationsManifest
	// images are those the chats written so far show, in the order they
	// are written.
	images []exportedImage
	// again is the chat last read again for the images it holds.
	again struct {
		id   string
		chat domain.Thread
	}
}

// exportedImage is an image a chat names, to write once the chats are: the
// path it names, the digest of the bytes it was read as, and what reading
// it again takes. One whose bytes its chat holds is read from the chat,
// read again, rather than kept meanwhile.
type exportedImage struct {
	path, sha256 string
	attachment   domain.Attachment
	held         *heldImage
}

// heldImage is an image in its chat: the chat, how to read it again, and
// the image's place in it.
type heldImage struct {
	chatID      string
	chat        func() (domain.Thread, error)
	message, at int
}

// imagesPerGrant bounds the stored images an export reads again under one
// renewal of its grant, as a page bounds the chats it reads under one.
const imagesPerGrant = 100

func (ar *Service) writeConversations(ctx context.Context, p *auth.Principal, key *auth.ContentKey, form *exportForm, out *archiveResponse, started time.Time) (err error) {
	e := &conversationsExport{zip: zip.NewWriter(out), out: out, used: map[string]bool{}, suffixes: map[string]int{}, manifest: ConversationsManifest{Version: 1, Attachments: []exportedFile{}, Warnings: []string{}}}
	e.zip.RegisterCompressor(zip.Deflate, func(w io.Writer) (io.WriteCloser, error) {
		fw, err := flate.NewWriter(w, flate.DefaultCompression)
		e.deflate = fw
		return fw, err
	})
	defer func() { logFailedExport(ctx, "conversations", started, e.manifest.ChatCount, err) }()
	if e.conversations, err = e.zip.CreateHeader(&zip.FileHeader{Name: "conversations.json", Method: zip.Deflate, Modified: api.Now()}); err != nil {
		return err
	}
	device := map[string]bool{}
	for i := range form.threads {
		t, err := form.thread(i)
		if err != nil {
			return err
		}
		device[t.ID] = true
		if err := e.chat(&t, "", form.deviceImage, noDocument, func() (domain.Thread, error) { return form.thread(i) }); err != nil {
			return err
		}
	}
	deviceImages := e.images
	e.images = nil
	if key != nil {
		// A chat this harness or the key cannot read is left out, and listed.
		err := ar.eachStoredChat(ctx, p, key, func(id string) {
			e.manifest.Warnings = append(e.manifest.Warnings, "Could not read chat "+id)
		}, func(t *domain.Thread) bool { return device[t.ID] }, func(t *domain.Thread, image func(*domain.Attachment) ([]byte, error), document func(*domain.Attachment) error) error {
			id := t.ID
			return e.chat(t, domain.ValueOr(t.ProjectID, ""), image, document, func() (domain.Thread, error) {
				row, err := ar.Store.LoadThread(ctx, p, *key, id)
				if err != nil {
					return domain.Thread{}, err
				}
				return row.Thread, nil
			})
		})
		if err != nil {
			return err
		}
	}
	end := "\n]"
	if e.manifest.ChatCount == 0 {
		end = "[]"
	}
	if _, err := io.WriteString(e.conversations, end); err != nil {
		return err
	}
	for _, image := range deviceImages {
		data, err := e.readAgain(image, form.deviceImage)
		if err := e.writeImage(image, data, err); err != nil {
			return err
		}
	}
	for start := 0; start < len(e.images); start += imagesPerGrant {
		if err := ar.writeStoredImages(ctx, p, key, e, e.images[start:min(start+imagesPerGrant, len(e.images))]); err != nil {
			return err
		}
	}
	e.manifest.CreatedAt = archiveTime(api.Now())
	e.manifest.AttachmentCount = len(e.manifest.Attachments)
	manifest, err := indentedJSON(e.manifest, "")
	if err != nil {
		return err
	}
	if err := writeEntry(e.zip, ManifestPath, manifest, true); err != nil {
		return err
	}
	return e.zip.Close()
}

// writeStoredImages reads stored images again under a renewal of the
// export's grant: those storage keeps a few at a time ahead of the one it
// writes.
func (ar *Service) writeStoredImages(ctx context.Context, p *auth.Principal, key *auth.ContentKey, e *conversationsExport, images []exportedImage) error {
	if err := ar.renewGrant(ctx, p, key); err != nil {
		return err
	}
	var kept []domain.Attachment
	for _, image := range images {
		if image.held == nil {
			kept = append(kept, image.attachment)
		}
	}
	reads := ar.readImagesAhead(ctx, p, kept)
	defer reads.close()
	held, k := ar.cloudImage(ctx, p), 0
	for _, image := range images {
		read := held
		if image.held == nil {
			read, _ = reads.chat(k)
			k++
		}
		data, err := e.readAgain(image, read)
		if err := e.writeImage(image, data, err); err != nil {
			return err
		}
	}
	return nil
}

// readAgain reads an image again as read does: from its chat, read again,
// when the chat holds its bytes.
func (e *conversationsExport) readAgain(image exportedImage, read func(*domain.Attachment) ([]byte, error)) ([]byte, error) {
	in := image.held
	if in == nil {
		return read(&image.attachment)
	}
	if e.again.id != in.chatID {
		t, err := in.chat()
		if err != nil {
			return nil, err
		}
		e.again.id, e.again.chat = in.chatID, t
	}
	messages := e.again.chat.Messages
	if in.message >= len(messages) || in.at >= len(messages[in.message].Attachments) {
		return nil, errAttachmentUnavailable
	}
	return read(&messages[in.message].Attachments[in.at])
}

// writeImage writes an image a chat names, read again. One that cannot be
// read as it first was fails the export, whose chats already name it.
func (e *conversationsExport) writeImage(image exportedImage, data []byte, err error) error {
	if err != nil {
		return err
	}
	if api.HashHex(data) != image.sha256 {
		return errAttachmentUnavailable
	}
	return writeEntry(e.zip, image.path, data, false)
}

// flush sends the client what the archive holds so far.
func (e *conversationsExport) flush() error {
	if err := e.deflate.Flush(); err != nil {
		return err
	}
	if err := e.zip.Flush(); err != nil {
		return err
	}
	return e.out.Flush()
}

// indentedJSON is a value as JSON.stringify(value, null, 2) writes it,
// each line after the first prefixed.
func indentedJSON(v any, prefix string) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent(prefix, "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// chat writes a chat, which reread reads again.
func (e *conversationsExport) chat(t *domain.Thread, projectID string, image func(*domain.Attachment) ([]byte, error), document func(*domain.Attachment) error, reread func() (domain.Thread, error)) error {
	c := exportConversation{UUID: t.ID, Name: t.Title, CreatedAt: exportTime(t.CreatedAt, t.UpdatedAt), UpdatedAt: exportTime(t.UpdatedAt, t.CreatedAt), ProjectID: projectID, ChatMessages: []exportMessage{}}
	// The summaries of compacted messages are not part of the conversation,
	// nor counted in its messages' ids.
	for i, m := range t.Messages {
		if m.Role == domain.CompactionRole {
			continue
		}
		sender := "assistant"
		if m.Role == "user" {
			sender = "human"
		}
		message := exportMessage{UUID: fmt.Sprintf("%s_msg_%d", t.ID, len(c.ChatMessages)), Text: m.Content, Sender: sender, CreatedAt: exportTime(m.CreatedAt, t.CreatedAt)}
		if m.Role == "assistant" {
			message.Text = cmp.Or(m.Content, TimelineText(m.Timeline, "content"))
			if thoughts := TimelineText(m.Timeline, "thinking"); thoughts != "" {
				message.Content = []exportThinking{{Type: "thinking", Thinking: thoughts}}
			}
		}
		for j, a := range m.Attachments {
			exported, err := e.attachment(a, image, document, heldImage{chatID: t.ID, chat: reread, message: i, at: j})
			if err != nil {
				return err
			}
			if o := a.Original; o != nil {
				blob := originalBlob(o)
				data, err := image(blob)
				if missing(err) {
					e.manifest.Warnings = append(e.manifest.Warnings, "Could not fetch original file "+a.ID)
				} else if err != nil {
					return err
				} else {
					name := originalsDir + strconv.Itoa(len(e.manifest.Attachments)) + ".bin"
					exported.archiveFile = fileMetadata(&a, name, data)
					sum := api.HashHex(data)
					e.images = append(e.images, exportedImage{path: name, sha256: sum, attachment: *blob})
					e.manifest.Attachments = append(e.manifest.Attachments, exportedFile{ExportPath: name, SHA256: sum, FileSize: len(data)})
				}
			}
			message.Attachments = append(message.Attachments, exported)
		}
		c.ChatMessages = append(c.ChatMessages, message)
	}
	encoded, err := indentedJSON(c, "  ")
	if err != nil {
		return err
	}
	separator := ",\n  "
	if e.manifest.ChatCount == 0 {
		separator = "[\n  "
	}
	e.manifest.ChatCount++
	if _, err := io.WriteString(e.conversations, separator); err != nil {
		return err
	}
	if _, err := e.conversations.Write(encoded); err != nil {
		return err
	}
	return e.flush()
}

func (e *conversationsExport) attachment(a domain.Attachment, image func(*domain.Attachment) ([]byte, error), document func(*domain.Attachment) error, place heldImage) (exportAttachment, error) {
	if !a.IsImage() {
		if !a.HasContent() {
			if err := document(&a); missing(err) {
				e.manifest.Warnings = append(e.manifest.Warnings, "Could not fetch document "+a.ID)
			} else if err != nil {
				return exportAttachment{}, err
			}
		}
		exported := exportAttachment{ID: a.ID, Type: a.Kind, FileName: a.FileName, MimeType: a.MimeType, FileSize: a.Size, TextContent: exportDocumentText(a.TextContent, a.Pages)}
		if slices.ContainsFunc(a.Pages, func(p domain.DocumentPage) bool { return p.Image != "" }) {
			exported.Pages = a.Pages
		}
		return exported, nil
	}
	safeID := sanitizeFilename(a.ID, "attachment")
	safeName := sanitizeFilename(a.FileName, safeID+".bin")
	exportPath := e.uniquePath(safeID, safeName)
	exported := exportAttachment{ID: a.ID, Type: "image", FileName: safeName, MimeType: a.MimeType, FileSize: a.Size}
	data, err := image(&a)
	if missing(err) {
		e.manifest.Warnings = append(e.manifest.Warnings, "Could not fetch attachment "+a.ID)
		return exported, nil
	}
	if err != nil {
		return exportAttachment{}, err
	}
	sum := api.HashHex(data)
	kept := exportedImage{path: exportPath, sha256: sum, attachment: domain.Attachment{ID: a.ID, Kind: a.Kind, EncryptionKey: a.EncryptionKey, Key: a.Key}}
	if a.Base64 != "" {
		kept.held = &place
	}
	e.images = append(e.images, kept)
	exported.ExportPath, exported.FileSize = exportPath, new(int64(len(data)))
	e.manifest.Attachments = append(e.manifest.Attachments, exportedFile{ExportPath: exportPath, SHA256: sum, FileSize: len(data)})
	return exported, nil
}

// uniquePath is where an image is written, numbered past any image of the
// same id and name before it.
func (e *conversationsExport) uniquePath(safeID, safeName string) string {
	base := "attachments/" + safeID + "/" + safeName
	if !e.used[base] {
		e.used[base] = true
		return base
	}
	root, extension := safeName, ""
	if dot := strings.LastIndex(safeName, "."); dot > 0 {
		root, extension = safeName[:dot], safeName[dot:]
	}
	for suffix := max(2, e.suffixes[base]); ; suffix++ {
		candidate := fmt.Sprintf("attachments/%s/%s-%d%s", safeID, root, suffix, extension)
		if !e.used[candidate] {
			e.used[candidate] = true
			e.suffixes[base] = suffix + 1
			return candidate
		}
	}
}

// sanitizeFilename is a name made safe as one archive path segment, as the
// web app made it: its last segment, with every character outside a small
// set, counted in UTF-16 units, replaced.
func sanitizeFilename(name, fallback string) string {
	return cmp.Or(cleanFilename(name), cleanFilename(fallback), "file")
}

func cleanFilename(name string) string {
	if i := strings.LastIndexAny(name, `/\`); i >= 0 {
		name = name[i+1:]
	}
	var b strings.Builder
	for _, r := range name {
		switch {
		case r < 0x20 || r == 0x7f:
		case r < 0x80 && (r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._ ()+-", r)):
			b.WriteRune(r)
		case r > 0xffff:
			b.WriteString("__")
		default:
			b.WriteByte('_')
		}
	}
	return strings.Trim(strings.TrimLeft(b.String(), "."), " ")
}

// exportDocumentText is a document's text, or its pages' when it has none.
func exportDocumentText(text string, pages []domain.DocumentPage) string {
	if strings.TrimSpace(text) != "" {
		return text
	}
	var parts []string
	for _, page := range pages {
		if strings.TrimSpace(page.Text) != "" {
			parts = append(parts, page.Text)
		}
	}
	joined := strings.Join(parts, "\n\n---\n\n")
	if strings.TrimSpace(joined) == "" {
		return ""
	}
	return joined
}

// TimelineText joins the text of a reply's blocks of one type.
func TimelineText(timeline []domain.Block, kind string) string {
	var b strings.Builder
	for _, block := range timeline {
		if block.Type == kind {
			b.WriteString(block.Content)
		}
	}
	return b.String()
}

// exportTime is the first time given that parses, written as JavaScript
// writes a date, or the epoch when none does.
func exportTime(values ...string) string {
	for _, value := range values {
		if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
			return archiveTime(t)
		}
	}
	return archiveTime(time.UnixMilli(0))
}

// claudeProject is a project in Claude's export format, with its
// documents' text.
type claudeProject struct {
	UUID           string           `json:"uuid"`
	Name           string           `json:"name"`
	Description    string           `json:"description"`
	PromptTemplate string           `json:"prompt_template"`
	CreatedAt      string           `json:"created_at"`
	UpdatedAt      string           `json:"updated_at"`
	Docs           []claudeDocument `json:"docs"`
}

type claudeDocument struct {
	UUID      string `json:"uuid"`
	Filename  string `json:"filename"`
	Content   string `json:"content"`
	CreatedAt string `json:"created_at"`
}

func (ar *Service) claudeProjects(ctx context.Context, p *auth.Principal, key auth.ContentKey) ([]claudeProject, error) {
	projects := []claudeProject{}
	total := 0
	err := ar.Store.EachRow(ctx, p, key, "project", "", func(row *domain.StoredRow) error {
		// A document this harness cannot read is left out, as a chat is.
		docs, err := ar.Store.ProjectDocuments(ctx, p, key, row.ID, func(string, error) error { return nil })
		if err != nil {
			return err
		}
		project, err := domain.ReadProject(row)
		if err != nil {
			return nil
		}
		exported := claudeProject{UUID: project.ID, Name: project.Name, Description: project.Description, PromptTemplate: project.SystemInstructions, CreatedAt: project.CreatedAt, UpdatedAt: project.UpdatedAt, Docs: []claudeDocument{}}
		for _, doc := range docs {
			exported.Docs = append(exported.Docs, claudeDocument{UUID: doc.ID, Filename: doc.Filename, Content: doc.Content, CreatedAt: doc.CreatedAt})
		}
		if total += len(api.Raw(exported)); total > maxProjectsExport {
			return api.Err(413, "ATTACHMENT_TOO_LARGE", "The project export exceeds 64 MiB")
		}
		projects = append(projects, exported)
		return nil
	})
	return projects, err
}
