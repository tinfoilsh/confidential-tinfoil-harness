package attach

import (
	"cmp"
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

const maxPromotedFilename = 200

type promoteProjectDocumentRequest struct {
	api.KeyRequest
	ProjectID    string `json:"projectId"`
	DocumentID   string `json:"documentId"`
	Filename     string `json:"filename"`
	ThreadID     string `json:"threadId"`
	AttachmentID string `json:"attachmentId"`
	ArtifactID   string `json:"artifactId"`
	MessageID    string `json:"messageId"`
	ToolCallID   string `json:"toolCallId"`
}

func (in *promoteProjectDocumentRequest) Validate() error {
	if err := api.RequireID("projectId", in.ProjectID); err != nil {
		return err
	}
	if in.DocumentID != "" {
		if err := api.RequireID("documentId", in.DocumentID); err != nil {
			return err
		}
	}
	if in.Filename != "" {
		if err := validatePromotedFilename(in.Filename); err != nil {
			return err
		}
	}
	switch {
	case in.AttachmentID != "":
		if in.ArtifactID != "" || in.MessageID != "" || in.ToolCallID != "" {
			return api.Err(400, "BAD_REQUEST", "Name either an attachment or an artifact")
		}
		if err := api.RequireID("threadId", in.ThreadID); err != nil {
			return err
		}
		return api.RequireID("attachmentId", in.AttachmentID)
	case in.ArtifactID != "":
		if in.ThreadID != "" || in.MessageID != "" || in.ToolCallID != "" || !domain.IsArtifactID(in.ArtifactID) {
			return api.Err(400, "BAD_REQUEST", "artifactId must be an artifact's id, named alone")
		}
		return nil
	case in.MessageID != "" || in.ToolCallID != "":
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
	default:
		return api.Err(400, "BAD_REQUEST", "Name an attachment or an artifact to promote")
	}
}

func validatePromotedFilename(name string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || trimmed == "." || trimmed == ".." || len(trimmed) > maxPromotedFilename || strings.ContainsAny(trimmed, "/\\\x00") {
		return api.Err(400, "BAD_REQUEST", "Invalid filename")
	}
	for _, r := range trimmed {
		if unicode.IsControl(r) {
			return api.Err(400, "BAD_REQUEST", "Invalid filename")
		}
	}
	return nil
}

func cleanPromotedFilename(name string) string {
	name = strings.ToValidUTF8(strings.TrimSpace(name), "_")
	if i := strings.LastIndexAny(name, `/\`); i >= 0 {
		name = name[i+1:]
	}
	name = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '/' || r == '\\' {
			return '_'
		}
		return r
	}, strings.TrimSpace(name))
	name = strings.TrimLeft(name, ".")
	for len(name) > maxPromotedFilename {
		ext := filepath.Ext(name)
		if len(ext) > maxPromotedFilename/2 {
			ext = ""
		}
		stem := strings.TrimSuffix(name, ext)
		cut := maxPromotedFilename - len(ext)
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

// HandleProjectDocumentPromoteWithSlot promotes a chat attachment or rendered
// artifact into a project's documents without routing the file through the
// client.
func (at *Service) HandleProjectDocumentPromoteWithSlot(w http.ResponseWriter, r *http.Request, acquire func(http.ResponseWriter, *http.Request) (func(), bool)) {
	refuseUnread := func(err error) {
		w.Header().Set("Connection", "close")
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		api.Respond(w, nil, err)
	}
	p, err := at.Auth.Authenticate(r, false)
	if err != nil {
		refuseUnread(err)
		return
	}
	cred, err := at.Auth.Inference(r.Context(), p)
	if err != nil {
		refuseUnread(auth.WithQuota(p, cred.Limit, err))
		return
	}
	if cred.Limit.Exhausted() {
		refuseUnread(api.QuotaExhausted(cred.Limit))
		return
	}
	if acquire != nil {
		release, ok := acquire(w, r)
		if !ok {
			w.Header().Set("Connection", "close")
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
			return
		}
		defer release()
	}
	body, err := api.ReadBody(w, r, api.MaxRequestBody)
	defer clear(body)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	var in promoteProjectDocumentRequest
	defer in.ClearKey()
	if err := api.DecodeBody(body, &in); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if err := in.Validate(); err != nil {
		api.Respond(w, nil, err)
		return
	}
	key, err := auth.DecodeContentKey(in.Key)
	in.ClearKey()
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer clear(key[:])

	writePrincipal := *p
	writePrincipal.Grant, err = at.Store.Rows.AuthorizeStorage(r.Context(), p, key, "project-upload", in.ProjectID, in.DocumentID)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	if _, err := at.Store.LoadProject(r.Context(), &writePrincipal, key, in.ProjectID); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if in.DocumentID != "" {
		if _, err := at.Store.ProjectDocument(r.Context(), &writePrincipal, key, in.ProjectID, in.DocumentID); err != nil {
			api.Respond(w, nil, err)
			return
		}
	}

	data, defaultName, origin, err := at.promotedSource(r.Context(), p, key, &in)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer clear(data)
	doc := domain.ProjectDocument{ID: in.DocumentID, ProjectID: in.ProjectID, PromotedFrom: origin}
	if in.DocumentID == "" {
		var saved bool
		doc, saved, err = at.Store.ProjectPromotion(r.Context(), p, key, in.ProjectID, *origin)
		if err != nil || saved {
			api.Respond(w, doc.View(), err)
			return
		}
	}
	if len(data) == 0 {
		api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "A nonempty file is required"))
		return
	}
	freeFile := cred.FreeKey != ""
	if freeFile && len(data) > freeUploadBytes {
		api.Respond(w, nil, freeFileTooLarge())
		return
	}
	if len(data) > maxTextBytes {
		api.Respond(w, nil, api.Err(413, "ATTACHMENT_TOO_LARGE", "The file exceeds the size limit"))
		return
	}

	filename := cleanPromotedFilename(cmp.Or(strings.TrimSpace(in.Filename), defaultName))
	if DataUploads.accepts(filename) && !at.Bunker {
		api.Respond(w, nil, api.Err(415, "ATTACHMENT_UNSUPPORTED", "This file type requires cloud sync and a Tinfoil Bunker"))
		return
	}
	ctx := auth.WithCallerKey(r.Context(), string(cred.Key))
	descriptor, kept, err := at.Preprocess(ctx, filename, data)
	defer clear(kept)
	if err != nil {
		api.Respond(w, nil, auth.WithQuota(p, cred.Limit, err))
		return
	}
	if freeFile && !fitsFreeUpload(&descriptor) {
		api.Respond(w, nil, freeDocumentTooLong())
		return
	}
	doc.Filename, doc.ContentType = descriptor.FileName, descriptor.MimeType
	view, err := at.saveProjectDocument(ctx, &writePrincipal, cred, key, doc, filename, descriptor, kept, kept, freeFile)
	api.Respond(w, view, err)
}

func (at *Service) promotedSource(ctx context.Context, p *auth.Principal, key auth.ContentKey, in *promoteProjectDocumentRequest) ([]byte, string, *domain.ProjectDocumentSource, error) {
	if in.AttachmentID != "" {
		data, name, err := at.promotedAttachment(ctx, p, key, in.ThreadID, in.AttachmentID)
		return data, name, &domain.ProjectDocumentSource{ThreadID: in.ThreadID, AttachmentID: in.AttachmentID}, err
	}
	var (
		artifact  domain.Artifact
		arguments string
		err       error
	)
	if in.ArtifactID != "" {
		artifact, arguments, err = at.Store.Artifact(ctx, p, key, in.ArtifactID)
	} else {
		artifact, arguments, err = at.Store.DrawnArtifact(ctx, p, key, in.ThreadID, in.MessageID, in.ToolCallID)
	}
	if err != nil {
		return nil, "", nil, err
	}
	kind, title, language, filename, content, ok := domain.ExtractArtifactSource(arguments)
	if !ok {
		return nil, "", nil, api.Err(415, "ATTACHMENT_UNSUPPORTED", "This artifact cannot be added to project files")
	}
	origin := &domain.ProjectDocumentSource{ThreadID: artifact.ThreadID, MessageID: artifact.MessageID, ToolCallID: artifact.ToolCallID}
	return []byte(content), domain.ArtifactFilename(title, kind, language, filename), origin, nil
}

func (at *Service) promotedAttachment(ctx context.Context, p *auth.Principal, key auth.ContentKey, threadID, attachmentID string) ([]byte, string, error) {
	row, err := at.Store.LoadThread(ctx, p, key, threadID)
	if err != nil {
		return nil, "", err
	}
	descriptor := row.FindAttachment(attachmentID)
	if descriptor == nil {
		return nil, "", api.Err(404, "THREAD_NOT_FOUND", "The attachment was not found")
	}
	if descriptor.Original != nil {
		data, err := at.Store.GetAttachment(ctx, p, descriptor.Original.ID, descriptor.Original.EncryptionKey)
		if err != nil {
			return nil, "", err
		}
		return data, cmp.Or(descriptor.Original.FileName, descriptor.FileName), nil
	}
	if descriptor.IsImage() {
		data, err := at.Bytes(ctx, p, descriptor)
		if err != nil {
			return nil, "", err
		}
		return data, descriptor.FileName, nil
	}
	content := Content(descriptor)
	if content.empty() {
		if descriptor.StorageKey() == "" {
			return nil, "", api.Err(404, "THREAD_NOT_FOUND", "The attachment's uploaded file is not kept")
		}
		stored, err := at.Bytes(ctx, p, descriptor)
		if err != nil {
			return nil, "", err
		}
		content, err = DecodeDocument(stored)
		clear(stored)
		if err != nil {
			return nil, "", err
		}
	}
	text := DocumentText(content)
	if text == "" {
		return nil, "", api.Err(404, "THREAD_NOT_FOUND", "The attachment's uploaded file is not kept")
	}
	name := descriptor.FileName
	if attachmentGroup(name) != &TextUploads {
		name += ".md"
	}
	return []byte(text), name, nil
}
