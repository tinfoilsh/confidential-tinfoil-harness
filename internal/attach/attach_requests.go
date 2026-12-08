package attach

import (
	"slices"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// PageRequest names a page whose details the metadata service reads.
type PageRequest struct {
	URL string `json:"url"`
}

func (in *PageRequest) Validate() error {
	if strings.TrimSpace(in.URL) == "" {
		return api.Err(400, "BAD_REQUEST", "A page URL is required")
	}
	return nil
}

// speechRequest names a message to read aloud: one of a stored chat, named
// with the content key, or of a device chat its client sends. Text a client
// selected, or a shared chat's message, is sent as it is. A device chat may
// leave its id out, as clients released before it was asked for do, and is
// then named by the id it holds.
type speechRequest struct {
	domain.ThreadSource
	api.KeyRequest
	ThreadID  string   `json:"threadId"`
	MessageID string   `json:"messageId"`
	Text      *string  `json:"text"`
	Speed     *float64 `json:"speed"`
}

func (in *speechRequest) Validate() error {
	if speed := domain.ValueOr(in.Speed, domain.VoiceSpeed); speed < domain.MinSpeechSpeed || speed > domain.MaxSpeechSpeed {
		return api.Err(400, "BAD_REQUEST", "speed must be between 0.5 and 2")
	}
	if in.MessageID == "" {
		if strings.TrimSpace(domain.ValueOr(in.Text, "")) == "" {
			return api.Err(400, "BAD_REQUEST", "A message or text is required")
		}
		return nil
	}
	if in.Local && in.ThreadID == "" {
		id, err := domain.ThreadIDOf(in.Thread)
		if err != nil {
			return err
		}
		in.ThreadID = id
	}
	if err := api.RequireID("threadId", in.ThreadID); err != nil {
		return err
	}
	if err := api.RequireID("messageId", in.MessageID); err != nil {
		return err
	}
	return in.ThreadSource.Validate()
}

// attachmentRequest downloads an attachment of a stored chat, or one a share
// names by the key its link carries.
type attachmentRequest struct {
	api.KeyRequest
	ID          string                `json:"id"`
	ThreadID    string                `json:"threadId"`
	AttKey      string                `json:"attKey"`
	Type        string                `json:"type"`
	Kind        string                `json:"kind"`
	FileName    string                `json:"fileName"`
	MimeType    string                `json:"mimeType"`
	TextContent string                `json:"textContent"`
	Pages       []domain.DocumentPage `json:"pages"`
	// Original asks for the file as it was uploaded: of the attachment a
	// stored chat names, or the one a share names by its id and key.
	Original bool `json:"original"`
}

func (in *attachmentRequest) Validate() error {
	if err := api.RequireID("id", in.ID); err != nil {
		return err
	}
	if in.ThreadID != "" {
		return api.RequireID("threadId", in.ThreadID)
	}
	return nil
}

// documentFileRequest downloads the file a project's document keeps.
type documentFileRequest struct {
	api.KeyRequest
	ProjectID  string `json:"projectId"`
	DocumentID string `json:"documentId"`
}

func (in *documentFileRequest) Validate() error {
	if err := api.RequireID("projectId", in.ProjectID); err != nil {
		return err
	}
	return api.RequireID("documentId", in.DocumentID)
}

// Sent is an upload's descriptor as a turn sends it back, or the
// id alone of an attachment the thread already holds.
type Sent struct {
	ID          string                `json:"id"`
	Kind        string                `json:"kind,omitempty"`
	FileName    string                `json:"fileName,omitempty"`
	MimeType    string                `json:"mimeType,omitempty"`
	Size        *int64                `json:"size,omitempty"`
	Thumbnail   *string               `json:"thumbnail,omitempty"`
	TextContent string                `json:"textContent,omitempty"`
	Description string                `json:"description,omitempty"`
	Pages       []domain.DocumentPage `json:"pages,omitempty"`
	Base64      string                `json:"base64,omitempty"`
	// Original is where the upload kept the file as it was uploaded.
	Original *domain.OriginalFile `json:"original,omitempty"`
}

func (a *Sent) Validate() error {
	if err := api.RequireID("id", a.ID); err != nil {
		return err
	}
	if a.Kind != "" && !slices.Contains(domain.AttachmentKinds, a.Kind) {
		return api.Err(400, "BAD_REQUEST", "An attachment kind must be image, document, or audio")
	}
	if o := a.Original; o != nil && (!domain.EnclaveAttachmentID.MatchString(o.ID) || o.EncryptionKey == "" || api.RequireID("original.storageThreadId", o.StorageThreadID) != nil) {
		return api.Err(400, "BAD_REQUEST", "An original must name the file an upload kept")
	}
	if a.whole() {
		return a.fitsUpload()
	}
	return nil
}

// whole reports whether the turn sends the attachment's descriptor rather
// than naming one its thread holds.
func (a *Sent) whole() bool { return a.Kind != "" }
