package attach

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	usagereporting "github.com/tinfoilsh/usage-reporting-go"
)

type Service struct {
	Auth   *auth.Authenticator
	Models *inference.Models
	Store  *store.Store
	Pages  Pages
	Images Images
	Bunker bool
}

// Text is read whole into a chat, so a text file may be larger than the
// files the harness converts. No upload is read past maxTextBytes.
const MaxUploadBytes = 50 << 20
const maxTextBytes = MaxUploadBytes

const (
	freeUploadBytes  = 1 << 20
	freeUploadTokens = 4096
)

func freeFileTooLarge() error {
	return api.FreeChatError(http.StatusRequestEntityTooLarge, "ATTACHMENT_TOO_LARGE", "Free plan files can be up to 1 MB. Choose a smaller file or paste a short excerpt.")
}

func freeDocumentTooLong() error {
	return api.FreeChatError(http.StatusRequestEntityTooLarge, "ATTACHMENT_TOO_LARGE", "This file has too much content for the free plan. Try fewer pages or paste a short excerpt.")
}

// A small compressed upload can expand into a long document. Check both
// representations: vision models read pages and text models read Markdown.
func fitsFreeUpload(a *domain.Attachment) bool {
	if len(inference.Prefix(a.TextContent, freeUploadTokens)) != len(a.TextContent) {
		return false
	}
	left := freeUploadTokens
	for _, page := range a.Pages {
		if page.Image != "" {
			left -= inference.ImageTokens
		}
		if left < 0 || len(inference.Prefix(page.Text, left)) != len(page.Text) {
			return false
		}
		left -= inference.Tokens(page.Text)
	}
	return true
}

// Resizing decodes an image whole, so the images a turn sends larger than
// the copy models read hold together no more pixels than one image may.
const MaxTurnResizePixels = convert.MaxImagePixels

// An upload's form holds its file and a few short fields.
const (
	MaxFormParts = 12
	MaxFormField = 8 << 10
)

// UploadIdle bounds how long an upload's body may send nothing. An upload
// holds one of the few upload slots while its body arrives.
var UploadIdle = 30 * time.Second

// UploadGroup is a kind of file uploads accept, named by extension, and the
// largest file of that kind. Clients pick a file's group by its extension.
type UploadGroup struct {
	Accept           []string `json:"accept"`
	MaxBytes         int      `json:"maxBytes"`
	ImageMaxSide     int      `json:"imageMaxSide,omitempty"`
	ImageMaxLongSide int      `json:"imageMaxLongSide,omitempty"`
	Bunker           bool     `json:"bunker,omitempty"`
	kind             string   // the kind of attachment an upload of the group makes
}

var (
	TextUploads     = UploadGroup{Accept: strings.Fields(".txt .md .mdx .markdown .py .js .jsx .ts .tsx .vue .svelte .astro .css .scss .sass .less .json .jsonc .json5 .jsonl .ndjson .ipynb .xml .xsd .xsl .plist .yaml .yml .toml .sh .bash .zsh .fish .rb .java .cpp .c .h .hpp .go .rs .swift .kt .kts .r .sql .lua .pl .php .cs .csx .vb .fs .fsx .scala .dart .ex .exs .erl .hs .ml .mli .clj .cljs .groovy .gradle .m .mm .zig .nim .jl .ps1 .psm1 .bat .cmd .asm .s .proto .graphql .gql .tf .tfvars .hcl .dockerfile .makefile .cmake .bzl .nix .tex .bib .rst .adoc .org .svg .properties .lock .diff .patch .env .ini .cfg .conf .log .srt .vtt .html .htm .xhtml .csv .tsv .geojson .gpx .kml .qfx .qif .ofx .ifs .qbo .qbx .bai .bai2 .mt940 .sta .ics .vcf .eml"), MaxBytes: maxTextBytes, Bunker: true, kind: "document"}
	ImageUploads    = UploadGroup{Accept: strings.Fields(".jpg .jpeg .png .gif .webp .bmp .tiff .tif .heic .heif"), MaxBytes: convert.MaxImageBytes, ImageMaxSide: convert.ModelImageSide, ImageMaxLongSide: convert.ModelStripSide, kind: "image"}
	documentUploads = UploadGroup{Accept: strings.Fields(".pdf .docx .pptx .xlsx .xls .odt .ods .odp .epub .rtf"), MaxBytes: MaxUploadBytes, Bunker: true, kind: "document"}
	DataUploads     = UploadGroup{Accept: strings.Fields(".parquet .zip .sqlite .sqlite3 .db .gz .tgz .arrow .feather"), MaxBytes: MaxUploadBytes, Bunker: true, kind: "document"}
	audioUploads    = UploadGroup{Accept: strings.Fields(".mp3 .wav .ogg .m4a .aac .flac .webm .wma"), MaxBytes: MaxUploadBytes, kind: "audio"}
)

// IsDataFile reports whether filename is a binary data or archive file that
// uploads keep verbatim for the chat's Bunker rather than converting to text.
func IsDataFile(filename string) bool { return DataUploads.accepts(filename) }

// A message attaches files of any group; a project keeps extracted text,
// image descriptions, and audio transcripts.
var (
	AttachmentGroups      = []*UploadGroup{&TextUploads, &ImageUploads, &documentUploads, &audioUploads}
	projectDocumentGroups = []*UploadGroup{&TextUploads, &documentUploads, &ImageUploads, &audioUploads}
)

// A file of no type uploads take is read as text, as the web client read
// it, when its first textSniffBytes hold no NUL byte and at most
// maxInvalidTextPercent of their characters are not UTF-8.
const (
	textSniffBytes        = 8192
	maxInvalidTextPercent = 5
)

func sniffsAsText(data []byte) bool {
	sample := data[:min(len(data), textSniffBytes)]
	if len(sample) == 0 || bytes.IndexByte(sample, 0) >= 0 {
		return false
	}
	chars, invalid := 0, 0
	for len(sample) > 0 {
		r, size := utf8.DecodeRune(sample)
		if r == utf8.RuneError && size == 1 {
			invalid++
		}
		chars++
		sample = sample[size:]
	}
	return invalid*100 <= chars*maxInvalidTextPercent
}

func (g *UploadGroup) accepts(filename string) bool {
	return slices.Contains(g.Accept, strings.ToLower(filepath.Ext(filename)))
}

// attachmentGroup is the group a message's file belongs to, if any.
func attachmentGroup(filename string) *UploadGroup {
	for _, g := range AttachmentGroups {
		if g.accepts(filename) {
			return g
		}
	}
	if DataUploads.accepts(filename) {
		return &DataUploads
	}
	return nil
}

// maxContent is the most an upload of the group holds: a text file's text
// and an image's bytes are the file, and a converted file's content is what
// the converter answers with.
func (g *UploadGroup) maxContent() int {
	if g == &TextUploads || g == &ImageUploads {
		return g.MaxBytes
	}
	return maxTextBytes
}

// What a client's composer does before anything reaches the harness: a
// paste longer than pasteAsFileChars becomes a text file, and dictation is
// sent to be transcribed in recordings of about dictationSegmentSeconds,
// each ended at a pause, since a long recording can keep the speech model
// talking past its deadline. A client that sends dictation as one recording
// stops it after dictationMaxSeconds.
const (
	pasteAsFileChars        = 3000
	dictationMaxSeconds     = 10 * 60
	dictationSegmentSeconds = 60
)

// ComposerView is what a client's composer accepts: the groups of files
// uploads take, for a message and for a project.
type ComposerView struct {
	Attachments             []UploadGroup `json:"attachments"`
	ProjectDocuments        []UploadGroup `json:"projectDocuments"`
	PasteAsFileChars        int           `json:"pasteAsFileChars"`
	DictationMaxSeconds     int           `json:"dictationMaxSeconds"`
	DictationSegmentSeconds int           `json:"dictationSegmentSeconds"`
}

func Composer(freeChat, bunker bool) ComposerView {
	shown := func(groups []*UploadGroup) []UploadGroup {
		out := []UploadGroup{}
		for _, g := range groups {
			group := *g
			if freeChat {
				group.MaxBytes = min(group.MaxBytes, freeUploadBytes)
			}
			out = append(out, group)
		}
		if bunker {
			group := DataUploads
			if freeChat {
				group.MaxBytes = min(group.MaxBytes, freeUploadBytes)
			}
			out = append(out, group)
		}
		return out
	}
	return ComposerView{
		Attachments:             shown(AttachmentGroups),
		ProjectDocuments:        shown(projectDocumentGroups),
		PasteAsFileChars:        pasteAsFileChars,
		DictationMaxSeconds:     dictationMaxSeconds,
		DictationSegmentSeconds: dictationSegmentSeconds,
	}
}

func (at *Service) HandleUpload(w http.ResponseWriter, r *http.Request) {
	at.HandleUploadWithSlot(w, r, nil)
}

func (at *Service) HandleUploadWithSlot(w http.ResponseWriter, r *http.Request, acquire func(http.ResponseWriter, *http.Request) (func(), bool)) {
	refuseUnread := func(err error) {
		w.Header().Set("Connection", "close")
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		api.Respond(w, nil, err)
	}
	p, err := at.Auth.Authenticate(r, r.URL.Path == "/v1/transcriptions" || r.URL.Path == "/v1/attachments/upload")
	if err != nil {
		refuseUnread(err)
		return
	}
	cred, err := at.Auth.Inference(r.Context(), p)
	if err != nil {
		refuseUnread(auth.WithQuota(p, cred.Limit, err))
		return
	}
	// A spent free key's own key reaches no enclave, which would refuse it as
	// unknown rather than as spent.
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
	freeFile := cred.FreeKey != "" && r.URL.Path != "/v1/transcriptions"
	fileLimit, originalLimit := maxTextBytes, ImageUploads.MaxBytes
	if freeFile {
		fileLimit, originalLimit = freeUploadBytes, freeUploadBytes
	}
	lift := api.IdleBody(w, r, UploadIdle)
	r.Body = http.MaxBytesReader(w, r.Body, int64(max(maxTextBytes, 2*ImageUploads.MaxBytes))+(1<<20))
	reader, err := r.MultipartReader()
	if err != nil {
		api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "Expected multipart form data"))
		return
	}
	fields := map[string]string{}
	var key auth.ContentKey
	defer clear(key[:])
	var keyField []byte
	defer func() { clear(keyField) }()
	var file, original []byte
	defer func() { clear(file); clear(original) }()
	var originalName, originalType string
	filename := ""
	for count := 0; ; count++ {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil || count >= MaxFormParts {
			api.Respond(w, nil, partError(err, api.Err(400, "BAD_REQUEST", "Invalid multipart upload")))
			return
		}
		if part.FormName() == "file" {
			if filename != "" || part.FileName() == "" {
				api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "Expected one named file"))
				return
			}
			if r.URL.Path == "/v1/projects/documents/upload" {
				key, err = auth.DecodeBase64Key(keyField)
				clear(keyField)
				keyField = nil
				if err != nil {
					api.Respond(w, nil, err)
					return
				}
				p.Grant, err = at.Store.Rows.AuthorizeStorage(r.Context(), p, key, "project-upload", fields["projectId"], fields["documentId"])
				if err != nil {
					api.Respond(w, nil, err)
					return
				}
			}
			filename = filepath.Base(part.FileName())
			file, err = io.ReadAll(io.LimitReader(part, int64(fileLimit)+1))
			if freeFile && len(file) > fileLimit {
				api.Respond(w, nil, freeFileTooLarge())
				return
			}
			if err != nil || len(file) > maxTextBytes {
				api.Respond(w, nil, partError(err, api.Err(413, "ATTACHMENT_TOO_LARGE", "The upload exceeds the size limit")))
				return
			}
		} else if part.FormName() == "original" {
			// Clients that transcode a photo send its input after the model copy.
			if originalName != "" || part.FileName() == "" || !ImageUploads.accepts(filename) || p.Anonymous ||
				!(r.URL.Path == "/v1/projects/documents/upload" || r.URL.Path == "/v1/attachments/upload" && len(keyField) > 0) {
				api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "An original must follow a signed-in image upload"))
				return
			}
			originalName = filepath.Base(part.FileName())
			if kind, _, err := mime.ParseMediaType(part.Header.Get("Content-Type")); err == nil && strings.HasPrefix(kind, "image/") {
				originalType = kind
			}
			original, err = io.ReadAll(io.LimitReader(part, int64(originalLimit)+1))
			if freeFile && len(original) > originalLimit {
				api.Respond(w, nil, freeFileTooLarge())
				return
			}
			if err != nil || len(original) > ImageUploads.MaxBytes {
				api.Respond(w, nil, partError(err, api.Err(413, "ATTACHMENT_TOO_LARGE", "The original image exceeds the size limit")))
				return
			}
			if len(original) == 0 {
				api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "A nonempty original is required"))
				return
			}
		} else {
			value, err := api.ReadWipeable(io.LimitReader(part, MaxFormField+1))
			if err != nil || len(value) > MaxFormField {
				clear(value)
				api.Respond(w, nil, partError(err, api.Err(400, "BAD_REQUEST", "Multipart field is too large")))
				return
			}
			if _, exists := fields[part.FormName()]; exists {
				clear(value)
				api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "Duplicate multipart field"))
				return
			}
			if part.FormName() == "key" {
				keyField = value
				fields["key"] = ""
			} else {
				fields[part.FormName()] = string(value)
				clear(value)
			}
		}
		part.Close()
	}
	lift()
	if filename == "" || len(file) == 0 {
		api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "A nonempty file is required"))
		return
	}
	ctx := auth.WithCallerKey(r.Context(), string(cred.Key))
	if r.URL.Path == "/v1/transcriptions" {
		text, err := at.transcribe(ctx, filename, file)
		api.Respond(w, api.Object{"text": text}, auth.WithQuota(p, cred.Limit, err))
		return
	}
	// An upload keeps a HEIC photo as the JPEG it converts to, and keeps no
	// HEIC original.
	if isHEIC(original) {
		clear(original)
		original = nil
	}
	if DataUploads.accepts(filename) && (!at.Bunker || p.Anonymous || (r.URL.Path == "/v1/attachments/upload" && len(keyField) == 0)) {
		api.Respond(w, nil, api.Err(415, "ATTACHMENT_UNSUPPORTED", "This file type requires cloud sync and a Tinfoil Bunker"))
		return
	}
	descriptor, kept, err := at.Preprocess(ctx, filename, file)
	defer clear(kept)
	if err != nil {
		api.Respond(w, nil, auth.WithQuota(p, cred.Limit, err))
		return
	}
	if freeFile && !fitsFreeUpload(&descriptor) {
		api.Respond(w, nil, freeDocumentTooLong())
		return
	}
	source, sourceName, sourceType := kept, descriptor.FileName, descriptor.MimeType
	if original != nil {
		source, sourceName = original, originalName
		sourceType = http.DetectContentType(source)
		if sourceType == OpaqueContentType {
			sourceType = cmp.Or(originalType, mime.TypeByExtension(filepath.Ext(sourceName)), OpaqueContentType)
		}
	}
	// An upload is converted, and its client sends the descriptor back with
	// the turn that attaches it, which stores it with the chat. With the
	// content key, as for a cloud chat, the upload keeps the file as it was
	// uploaded until that turn, which the descriptor names.
	if r.URL.Path == "/v1/attachments/upload" {
		descriptor.ID = "att_" + api.Token()
		if len(keyField) > 0 {
			if descriptor.Original, err = at.keepOriginal(r.Context(), p, keyField, descriptor.ID, source); err != nil {
				api.Respond(w, nil, err)
				return
			}
			if original != nil {
				descriptor.Original.FileName, descriptor.Original.MimeType = sourceName, sourceType
			}
		}
		api.Respond(w, struct {
			Attachment domain.Attachment `json:"attachment"`
		}{descriptor}, nil)
		return
	}
	if r.URL.Path == "/v1/projects/documents/upload" {
		projectID := fields["projectId"]
		if err := api.RequireID("projectId", projectID); err != nil {
			api.Respond(w, nil, err)
			return
		}
		// A document named is replaced by the upload, as a new version. Its
		// id is granted with the file, so it comes before the file.
		documentID := fields["documentId"]
		if documentID != p.Grant.DocumentID {
			api.Respond(w, nil, api.Err(400, "BAD_REQUEST", "documentId must come before the file"))
			return
		}
		doc := domain.ProjectDocument{ID: documentID, ProjectID: projectID, Filename: sourceName, ContentType: sourceType}
		view, err := at.saveProjectDocument(ctx, p, cred, key, doc, filename, descriptor, kept, source, freeFile)
		api.Respond(w, view, err)
		return
	}
}

func (at *Service) saveProjectDocument(ctx context.Context, p *auth.Principal, cred auth.Credential, key auth.ContentKey, doc domain.ProjectDocument, filename string, descriptor domain.Attachment, kept, source []byte, freeFile bool) (domain.DocumentView, error) {
	if _, err := at.Store.LoadProject(ctx, p, key, doc.ProjectID); err != nil {
		return domain.DocumentView{}, err
	}
	replace := p.Grant.DocumentID != ""
	if replace {
		if _, err := at.Store.ProjectDocument(ctx, p, key, doc.ProjectID, doc.ID); err != nil {
			return domain.DocumentView{}, err
		}
	} else if doc.ID == "" {
		doc.ID = domain.RowID()
	}
	if descriptor.IsImage() {
		var tiles []string
		var err error
		if tiles, err = imageTiles(ctx, kept); err == nil {
			descriptor.TextContent, err = at.describeImage(ctx, tiles, freeFile)
		}
		if err != nil {
			return domain.DocumentView{}, auth.WithQuota(p, cred.Limit, err)
		}
	}
	if DataUploads.accepts(filename) {
		descriptor.TextContent = ""
	} else if descriptor.TextContent == "" {
		return domain.DocumentView{}, api.Err(415, "ATTACHMENT_UNSUPPORTED", "Project documents require extracted text")
	}
	stored, err := at.Store.PutDocumentFile(ctx, p, doc.ProjectID, doc.ID, source)
	if err != nil {
		return domain.DocumentView{}, err
	}
	doc.SizeBytes, doc.Content, doc.File = len(source), descriptor.TextContent, stored
	doc, err = at.Store.SaveProjectDocument(ctx, p, key, doc, replace)
	if err != nil {
		return domain.DocumentView{}, err
	}
	return doc.View(), nil
}

// keepOriginal stores an upload's file as it was uploaded, filed under an
// id no chat has. The turn that attaches it copies it under its chat, and
// the control plane drops what is filed under no chat within the hour, so
// neither a file never sent nor the copy a turn was made from stays.
func (at *Service) keepOriginal(ctx context.Context, p *auth.Principal, keyField []byte, uploadID string, file []byte) (*domain.OriginalFile, error) {
	if p.Anonymous {
		return nil, auth.ErrAnonymousCloud
	}
	key, err := auth.DecodeBase64Key(keyField)
	if err != nil {
		return nil, err
	}
	defer clear(key[:])
	staged := domain.RowID()
	id, fileKey, err := at.Store.PutAttachment(ctx, p, key, staged, "original/"+uploadID, file)
	if err != nil {
		return nil, err
	}
	return &domain.OriginalFile{ID: id, EncryptionKey: fileKey, StorageThreadID: staged}, nil
}

var errUnsupportedType = api.Err(415, "ATTACHMENT_UNSUPPORTED", "Unsupported file type")

// partError answers a form whose part could not be read: as a timeout when
// its body stopped arriving, and as otherwise when not.
func partError(err error, otherwise *api.Error) *api.Error {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return api.BodyError(err, otherwise.Message)
	}
	return otherwise
}

// fitsUpload refuses a descriptor no upload makes: one of a file uploads do
// not take, an image without its bytes, or holding more than an upload of
// its file's group. A turn names an image its chat holds by id alone.
func (d *Sent) fitsUpload() error {
	group := attachmentGroup(d.FileName)
	// A file of no type uploads take was read as text.
	if group == nil && d.Kind == TextUploads.kind && d.Base64 == "" && len(d.Pages) == 0 {
		group = &TextUploads
	}
	if group == nil || group.kind != d.Kind {
		return errUnsupportedType
	}
	if group == &ImageUploads && d.Base64 == "" {
		return api.Err(400, "BAD_REQUEST", "An image attachment requires its bytes")
	}
	content := len(d.TextContent) + base64.StdEncoding.DecodedLen(len(d.Base64))
	for _, page := range d.Pages {
		content += len(page.Text) + len(page.Image)
	}
	if content > group.maxContent() {
		return api.Err(413, "ATTACHMENT_TOO_LARGE", "The attachment exceeds the size limit for its type")
	}
	return nil
}

// stored is the form of an attachment a turn sends whole that its chat
// stores: an upload's descriptor, and an image's bytes no larger than the
// copy an upload makes for models.
func (d *Sent) stored(ctx context.Context, resize bool) (domain.Attachment, error) {
	a := domain.Attachment{ID: d.ID, Kind: d.Kind, FileName: d.FileName, MimeType: d.MimeType, Size: d.Size, Thumbnail: domain.ValueOr(d.Thumbnail, ""), TextContent: d.TextContent, Description: d.Description, Pages: d.Pages, Base64: d.Base64, Original: d.Original}
	// An image within the bounds, as the copy an upload makes is, is kept.
	if !a.IsImage() || !resize {
		return a, nil
	}
	data, err := base64.StdEncoding.DecodeString(a.Base64)
	if err != nil {
		return domain.Attachment{}, errUndecodable
	}
	defer clear(data)
	resized, thumb, err := ResizeImage(ctx, data)
	if err != nil {
		return domain.Attachment{}, err
	}
	a.Base64, a.Thumbnail = base64.StdEncoding.EncodeToString(resized), base64.StdEncoding.EncodeToString(thumb)
	return a, nil
}

// pixels is how many pixels storing the attachment decodes to resize it: an
// image's, when it is larger than the copy models read.
func (d *Sent) pixels(ctx context.Context) (int64, error) {
	if d.Kind != "image" || d.Base64 == "" {
		return 0, nil
	}
	data, err := base64.StdEncoding.DecodeString(d.Base64)
	if err != nil {
		return 0, errUndecodable
	}
	defer clear(data)
	width, height, err := convert.Size(ctx, data)
	if err != nil {
		return 0, refusedImage(err, errUndecodable)
	}
	if copyWidth, copyHeight := convert.ModelCopySize(width, height); copyWidth == width && copyHeight == height {
		return 0, nil
	}
	// A header may declare sides whose product overflows the count, which
	// is past the budget whatever it would wrap to.
	if int64(width) > MaxTurnResizePixels/int64(height) {
		return MaxTurnResizePixels + 1, nil
	}
	return int64(width) * int64(height), nil
}

// A document is converted only when it starts with its type's signature.
// Excel's older workbooks are compound files, and the types not named here
// are ZIP archives.
var documentSignatures = map[string]string{".pdf": "%PDF-", ".rtf": `{\rtf`, ".xls": "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"}

const zipSignature = "PK\x03\x04"

const binaryFileNote = "[%s, a binary file for the chat's Tinfoil Bunker. Download the original file to open it.]"

func matchesDataSignature(ext string, data []byte) bool {
	switch ext {
	case ".parquet":
		return len(data) >= 8 && bytes.HasPrefix(data, []byte("PAR1")) && bytes.HasSuffix(data, []byte("PAR1"))
	case ".zip":
		return bytes.HasPrefix(data, []byte(zipSignature)) || bytes.HasPrefix(data, []byte("PK\x05\x06")) || bytes.HasPrefix(data, []byte("PK\x07\x08"))
	case ".sqlite", ".sqlite3", ".db":
		return bytes.HasPrefix(data, []byte("SQLite format 3\x00"))
	case ".gz", ".tgz":
		return bytes.HasPrefix(data, []byte("\x1f\x8b"))
	case ".arrow", ".feather":
		return bytes.HasPrefix(data, []byte("ARROW1")) || bytes.HasPrefix(data, []byte("FEA1"))
	default:
		return false
	}
}

var errUndecodable = api.Err(415, "ATTACHMENT_UNSUPPORTED", "The image could not be decoded")

// Preprocess converts an upload to the attachment a turn sends, and is the
// file the upload keeps: the file itself, or the JPEG a HEIC photo converts
// to, which the attachment then names.
func (at *Service) Preprocess(ctx context.Context, filename string, data []byte) (domain.Attachment, []byte, error) {
	ext := strings.ToLower(filepath.Ext(filename))
	group := attachmentGroup(filename)
	if group == nil && sniffsAsText(data) {
		group = &TextUploads
	}
	if group == nil {
		return domain.Attachment{}, nil, errUnsupportedType
	}
	descriptor := domain.Attachment{Kind: group.kind, FileName: filename, MimeType: http.DetectContentType(data), Size: new(int64(len(data)))}
	if len(data) > group.MaxBytes {
		return domain.Attachment{}, nil, api.Err(413, "ATTACHMENT_TOO_LARGE", "The file exceeds the size limit for its type")
	}
	switch group {
	case &TextUploads:
		if bytes.ContainsRune(data, 0) {
			return domain.Attachment{}, nil, api.Err(415, "ATTACHMENT_UNSUPPORTED", "Text uploads must contain UTF-8 text")
		}
		// As the web client read text, what is not UTF-8 reads as U+FFFD,
		// which can make the text longer than the file.
		descriptor.TextContent = strings.ToValidUTF8(string(data), string(utf8.RuneError))
		if len(descriptor.TextContent) > group.maxContent() {
			return domain.Attachment{}, nil, api.Err(413, "ATTACHMENT_TOO_LARGE", "The file exceeds the size limit for its type")
		}
		if m := mime.TypeByExtension(ext); m != "" {
			descriptor.MimeType = m
		}
	case &ImageUploads:
		copies, err := convert.MakeCopies(ctx, data)
		if err != nil {
			return domain.Attachment{}, nil, refusedImage(err, errUnconvertible)
		}
		descriptor.Base64, descriptor.Thumbnail = base64.StdEncoding.EncodeToString(copies.Model), base64.StdEncoding.EncodeToString(copies.Thumbnail)
		if copies.Converted != nil {
			descriptor.FileName = strings.TrimSuffix(filename, filepath.Ext(filename)) + convertedExt
			descriptor.MimeType, descriptor.Size = http.DetectContentType(copies.Converted), new(int64(len(copies.Converted)))
			return descriptor, copies.Converted, nil
		}
	case &documentUploads:
		if !bytes.HasPrefix(data, []byte(cmp.Or(documentSignatures[ext], zipSignature))) {
			return domain.Attachment{}, nil, api.Err(415, "ATTACHMENT_UNSUPPORTED", "The file contents do not match the document type")
		}
		result, err := at.Convert(ctx, filename, data)
		if err != nil {
			return domain.Attachment{}, nil, err
		}
		// The converter answers with the document, or with it nested.
		type conversion struct {
			Markdown string                `json:"md_content"`
			Pages    []domain.DocumentPage `json:"pages"`
		}
		var converted struct {
			conversion
			Document *conversion `json:"document"`
		}
		var mistyped *json.UnmarshalTypeError
		if err := json.Unmarshal(result, &converted); err != nil && !errors.As(err, &mistyped) {
			return domain.Attachment{}, nil, api.Err(502, "UPSTREAM_REFUSED", "Invalid document response")
		}
		document := converted.conversion
		if converted.Document != nil {
			document = *converted.Document
		}
		descriptor.TextContent = document.Markdown
		if len(document.Pages) > 0 {
			descriptor.Pages = document.Pages
		}
	case &DataUploads:
		if !matchesDataSignature(ext, data) {
			return domain.Attachment{}, nil, api.Err(415, "ATTACHMENT_UNSUPPORTED", "The file contents do not match the file type")
		}
		descriptor.TextContent = fmt.Sprintf(binaryFileNote, filename)
		if m := mime.TypeByExtension(ext); m != "" {
			descriptor.MimeType = m
		}
	case &audioUploads:
		text, err := at.transcribe(ctx, filename, data)
		if err != nil {
			return domain.Attachment{}, nil, err
		}
		descriptor.TextContent = text
	}
	return descriptor, data, nil
}

// ResizeImage is an image's copy for models and its thumbnail, which the
// converter makes.
func ResizeImage(ctx context.Context, data []byte) ([]byte, []byte, error) {
	copies, err := convert.MakeCopies(ctx, data)
	if err != nil {
		return nil, nil, refusedImage(err, errUnconvertible)
	}
	clear(copies.Converted)
	return copies.Model, copies.Thumbnail, nil
}

var errUnconvertible = api.Err(415, "ATTACHMENT_UNSUPPORTED", "The image cannot be decoded within the pixel limit")

// refusedImage answers a conversion that failed: as refusal when the converter
// could not convert the image, and as its caller's context ended when the
// caller left.
func refusedImage(err, refusal error) error {
	if errors.Is(err, convert.ErrUnconvertible) {
		return refusal
	}
	return err
}

// A HEIC photo's JPEG is named as the photo, with convertedExt.
const convertedExt = ".jpg"

// The document service queues conversions itself and answers a full queue
// with a delay, which a conversion waits out while it fits the deadline.
var ConversionDeadline = 10 * time.Minute

const documentConversionPath = "/v1/convert/file?mode=text&page_labels=true"

func (at *Service) Convert(ctx context.Context, filename string, data []byte) ([]byte, error) {
	router := at.Models.Services["router"]
	if router == nil {
		return nil, api.Err(503, "TOOL_UNAVAILABLE", "Document conversion is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, ConversionDeadline)
	defer cancel()
	deadline, _ := ctx.Deadline()
	for {
		result, err := multipartCall(ctx, router, documentConversionPath, "files", filename, data, nil)
		delay := capacityDelay(err)
		if delay == 0 || !time.Now().Add(delay).Before(deadline) {
			return result, err
		}
		wait := time.NewTimer(delay)
		select {
		case <-wait.C:
		case <-ctx.Done():
			wait.Stop()
			return nil, err
		}
	}
}

// capacityDelay is how long a capacity rejection asks to wait, or zero when the
// refusal is final. An exhausted quota needs the user rather than a retry.
func capacityDelay(err error) time.Duration {
	var e *api.Error
	if !errors.As(err, &e) || e.Code == "QUOTA_EXHAUSTED" || e.Status != http.StatusTooManyRequests && e.Status != http.StatusServiceUnavailable {
		return 0
	}
	return time.Duration(e.RetryAfter) * time.Second
}

func multipartCall(ctx context.Context, service *inference.Service, path, fileField, name string, data []byte, fields map[string]string) ([]byte, error) {
	var buffer bytes.Buffer
	writer := multipart.NewWriter(&buffer)
	for key, value := range fields {
		if err := writer.WriteField(key, value); err != nil {
			return nil, err
		}
	}
	part, err := writer.CreateFormFile(fileField, name)
	if err != nil {
		return nil, err
	}
	if _, err := part.Write(data); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", service.URL+path, &buffer)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	if key := auth.CallerKey(ctx); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := service.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxTextBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxTextBytes {
		return nil, api.Err(413, "ATTACHMENT_TOO_LARGE", "The converted document exceeds the text limit")
	}
	if resp.StatusCode/100 != 2 {
		return nil, api.WithRetryAfter(api.DownstreamError(resp.StatusCode, b), resp.Header)
	}
	return b, nil
}

// A recording not transcribed by TranscriptionDeadline fails, so a speech
// model that keeps talking does not hold its caller. A dictation segment
// transcribes in seconds.
var TranscriptionDeadline = 2 * time.Minute

func (at *Service) transcribe(ctx context.Context, filename string, data []byte) (string, error) {
	if len(data) > audioUploads.MaxBytes {
		return "", api.Err(413, "ATTACHMENT_TOO_LARGE", "The recording exceeds the size limit")
	}
	if !audioUploads.accepts(filename) {
		return "", api.Err(415, "ATTACHMENT_UNSUPPORTED", "Unsupported recording type")
	}
	// The router reads the model from the form, as the web client's SDK sends it.
	router := at.Models.Services["router"]
	if router == nil {
		return "", api.Err(503, "TOOL_UNAVAILABLE", "Transcription is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, TranscriptionDeadline)
	defer cancel()
	// A recording counts as one request, as a reading does: both of its
	// transcripts report usage under it, and only the one that is kept is
	// billed.
	recording := "dictation_" + api.Token()
	usage := usagereporting.Context{ContextID: recording, RootRequestID: recording, ParentService: speechParentService, Depth: 1}
	unbilled := auth.WithUsage(ctx, usage)
	usage.BillCustomerRequest = true
	billed := auth.WithUsage(ctx, usage)
	// The sampled transcript is made beside the one that is kept. One that
	// could not be made checks nothing: the recording's transcript is then
	// returned as the model wrote it.
	type second struct {
		text string
		made bool
	}
	sampled := make(chan second, 1)
	go func() {
		text, err := transcript(unbilled, router, filename, data, map[string]string{"temperature": sampledTemperature})
		sampled <- second{text, err == nil}
	}()
	text, err := transcript(billed, router, filename, data, nil)
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "", api.Err(http.StatusGatewayTimeout, "UPSTREAM_REFUSED", "The recording took too long to transcribe")
	}
	if err != nil {
		return "", err
	}
	if again := <-sampled; again.made && !heard(text, again.text) {
		return "", nil
	}
	return text, nil
}

// transcript asks the speech model for a recording's words, with the form
// fields a caller adds to the request.
func transcript(ctx context.Context, router *inference.Service, filename string, data []byte, with map[string]string) (string, error) {
	fields := map[string]string{"model": "voxtral-small-24b", "response_format": "text"}
	for name, value := range with {
		fields[name] = value
	}
	b, err := multipartCall(ctx, router, "/v1/audio/transcriptions", "file", filename, data, fields)
	if err != nil {
		return "", err
	}
	var response struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(b, &response) == nil {
		return response.Text, nil
	}
	return string(b), nil
}

// attachment finds an attachment of the named thread for its client to
// download: its content, or with original, the file as it was uploaded.
func (at *Service) attachment(ctx context.Context, p *auth.Principal, key auth.ContentKey, id, threadID string, original bool) (*domain.Attachment, []byte, error) {
	if p.Anonymous {
		return nil, nil, api.Err(404, "THREAD_NOT_FOUND", "The attachment was not found")
	}
	if key == (auth.ContentKey{}) {
		return nil, nil, api.Err(401, "KEY_REQUIRED", "A content key is required")
	}
	var descriptor *domain.Attachment
	if threadID != "" {
		row, err := at.Store.LoadThread(ctx, p, key, threadID)
		if err != nil {
			return nil, nil, err
		}
		descriptor = row.FindAttachment(id)
	}
	if descriptor == nil {
		return nil, nil, api.Err(404, "THREAD_NOT_FOUND", "The attachment was not found")
	}
	if original {
		if descriptor.Original == nil {
			return nil, nil, api.Err(404, "THREAD_NOT_FOUND", "The attachment's uploaded file is not kept")
		}
		b, err := at.Store.GetAttachment(ctx, p, descriptor.Original.ID, descriptor.Original.EncryptionKey)
		return descriptor, b, err
	}
	b, err := at.Bytes(ctx, p, descriptor)
	return descriptor, b, err
}

// Bytes is an attachment's content: the copy it carries, or its blob.
func (at *Service) Bytes(ctx context.Context, p *auth.Principal, a *domain.Attachment) ([]byte, error) {
	if a.Base64 != "" {
		return base64.StdEncoding.DecodeString(a.Base64)
	}
	return at.Store.GetAttachment(ctx, p, a.ID, a.StorageKey())
}

// OpaqueContentType is the type every downloaded attachment is sent as.
const OpaqueContentType = "application/octet-stream"

func (at *Service) HandleAttachmentGet(w http.ResponseWriter, r *http.Request) {
	p, err := at.Auth.Caller(r, true)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	body, err := api.ReadBody(w, r, api.MaxRequestBody)
	defer clear(body)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	public := r.URL.Path == "/v1/attachments/get-public"
	var in attachmentRequest
	defer in.ClearKey()
	if err := api.DecodeBody(body, &in); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if err := in.Validate(); err != nil {
		api.Respond(w, nil, err)
		return
	}
	var descriptor *domain.Attachment
	var data []byte
	if public {
		encodedKey := []byte(in.AttKey)
		key, keyErr := auth.DecodeBase64Key(encodedKey)
		clear(encodedKey)
		clear(key[:])
		if keyErr != nil {
			api.Respond(w, nil, keyErr)
			return
		}
		// A share's client names the attachment and the key its link carries.
		descriptor = &domain.Attachment{ID: in.ID, EncryptionKey: in.AttKey, Kind: cmp.Or(in.Kind, in.Type), FileName: in.FileName, MimeType: in.MimeType, TextContent: in.TextContent, Pages: in.Pages}
		data, err = at.Bytes(r.Context(), &auth.Principal{Anonymous: true}, descriptor)
	} else {
		key, keyErr := auth.RequestKey(in.Key)
		in.ClearKey()
		if keyErr != nil {
			api.Respond(w, nil, keyErr)
			return
		}
		defer clear(key[:])
		descriptor, data, err = at.attachment(r.Context(), p, key, in.ID, in.ThreadID, in.Original)
		clear(key[:])
	}
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer clear(data)
	// An uploaded file is sent as it was uploaded.
	if !in.Original && documentRequest(descriptor, data) {
		// A stored document keeps its extracted content, not the uploaded file.
		content := Content(descriptor)
		if content.empty() {
			if content, err = DecodeDocument(data); err != nil {
				api.Respond(w, nil, err)
				return
			}
		}
		clear(data)
		data = []byte(DocumentText(content))
	}
	// EHBP seals the body but not the headers, so the response names neither
	// the file nor its type; the client reads both from the chat it holds.
	w.Header().Set("Content-Type", OpaqueContentType)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Write(data)
}

// HandleDocumentDownload sends the file a project's document was read from,
// as it was uploaded.
func (at *Service) HandleDocumentDownload(w http.ResponseWriter, r *http.Request) {
	p, err := at.Auth.Caller(r, false)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	body, err := api.ReadBody(w, r, api.MaxRequestBody)
	defer clear(body)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	var in documentFileRequest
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
	doc, err := at.Store.ProjectDocument(r.Context(), p, key, in.ProjectID, in.DocumentID)
	clear(key[:])
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	data, err := at.Store.DocumentFile(r.Context(), p, &doc)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer clear(data)
	// As with an attachment, the client reads the file's name and type
	// from the document it holds.
	w.Header().Set("Content-Type", OpaqueContentType)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Write(data)
}

// A shared chat's client may not say what an attachment is. A document blob is
// JSON, and no supported image format starts with a brace.
func documentRequest(a *domain.Attachment, data []byte) bool {
	switch a.Kind {
	case "image":
		return false
	case "":
		trimmed := bytes.TrimSpace(data)
		return len(trimmed) > 0 && trimmed[0] == '{'
	}
	return true
}

// OfTurn resolves the attachments a turn names: an upload sent
// whole, or by id one the thread already holds, as an edit sends it.
// The images it sends larger than the copy models read are counted before
// any is resized.
func OfTurn(ctx context.Context, attachments []Sent, t *domain.Thread) ([]domain.Attachment, error) {
	resize, total := make([]bool, len(attachments)), int64(0)
	for i := range attachments {
		pixels, err := attachments[i].pixels(ctx)
		if err != nil {
			return nil, err
		}
		resize[i], total = pixels > 0, total+pixels
	}
	if total > MaxTurnResizePixels {
		return nil, api.Err(413, "ATTACHMENT_TOO_LARGE", "The turn's images hold more pixels than one turn can resize")
	}
	result := []domain.Attachment{}
	for i := range attachments {
		sent := &attachments[i]
		if sent.whole() {
			stored, err := sent.stored(ctx, resize[i])
			if err != nil {
				return nil, err
			}
			result = append(result, stored)
			continue
		}
		held := t.FindAttachment(sent.ID)
		if held == nil {
			return nil, api.Err(404, "THREAD_NOT_FOUND", "The attachment was not found")
		}
		result = append(result, *held)
	}
	return result, nil
}

// A local transcript may omit older images' bytes to stay small. The model
// then reads such an image through its description, or not at all. Only
// the questions' images are read: a prompt shows no reply's attachments.
func (at *Service) HydrateContext(ctx context.Context, p *auth.Principal, t *domain.Thread, keyless, freeChat bool) error {
	vision := at.Models.Catalog.Get().Vision(t.Model)
	return eachQuestionAttachment(t, func(a *domain.Attachment) error {
		if !a.IsImage() || !vision && a.Description != "" {
			return nil
		}
		// Without its bytes, only its thumbnail was kept.
		if a.Base64 == "" && (keyless || a.StorageKey() == "") {
			return nil
		}
		data, err := at.Bytes(ctx, p, a)
		if Unreachable(err) {
			return nil
		}
		if err != nil {
			return err
		}
		tiles, err := imageTiles(ctx, data)
		clear(data)
		if err != nil {
			return err
		}
		if vision {
			a.Tiles, a.InferenceMimeType = tiles, "image/jpeg"
			return nil
		}
		response, err := at.describeImage(ctx, tiles, freeChat)
		if err != nil {
			return err
		}
		a.Description = response
		return nil
	})
}

// eachQuestionAttachment visits the attachments of the user's messages,
// which are all a prompt shows.
func eachQuestionAttachment(t *domain.Thread, visit func(*domain.Attachment) error) error {
	for i := range t.Messages {
		if t.Messages[i].Role != "user" {
			continue
		}
		for j := range t.Messages[i].Attachments {
			if err := visit(&t.Messages[i].Attachments[j]); err != nil {
				return err
			}
		}
	}
	return nil
}

// imageTiles are the images models read of an image, base64, which the
// converter makes: its copy, or the parts of a strip's.
func imageTiles(ctx context.Context, data []byte) ([]string, error) {
	tiles, err := convert.Tiles(ctx, data)
	if err != nil {
		return nil, refusedImage(err, errUnconvertible)
	}
	encoded := make([]string, len(tiles))
	for i, tile := range tiles {
		encoded[i] = base64.StdEncoding.EncodeToString(tile)
		clear(tile)
	}
	return encoded, nil
}

// A description may take imageDescriptionTokens for each image models read of
// an image, so a long screenshot's text fits in it.
const imageDescriptionTokens = 2048

// describeImage is a vision model's description of an image, from the images
// models read of it.
func (at *Service) describeImage(ctx context.Context, tiles []string, freeChat bool) (string, error) {
	prompt := "Describe this image faithfully for a text-only assistant. Include visible text and details relevant to understanding it."
	if len(tiles) > 1 {
		prompt += fmt.Sprintf(" The image is sent in %d parts, in order, each overlapping the next.", len(tiles))
	}
	content := []api.Object{{"type": "text", "text": prompt}}
	for _, tile := range tiles {
		content = append(content, api.Object{"type": "image_url", "image_url": api.Object{"url": "data:image/jpeg;base64," + tile}})
	}
	for _, m := range at.Models.Offer.Get() {
		if m.Vision && !(freeChat && at.Models.Catalog.Get().FreeChatRestricted(m.Name)) {
			return at.Models.Completion(ctx, m, api.Object{"model": m.Name, "messages": []api.Object{{"role": "user", "content": content}}, "max_tokens": imageDescriptionTokens * len(tiles)})
		}
	}
	return "", api.Err(404, "MODEL_UNAVAILABLE", "No vision model can describe the image")
}
