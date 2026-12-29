package domain

import "time"

// Project groups chats under shared instructions and documents.
type Project struct {
	ID                 string  `json:"id"`
	Name               string  `json:"name"`
	Description        string  `json:"description"`
	SystemInstructions string  `json:"systemInstructions"`
	Color              *string `json:"color"`
	CreatedAt          string  `json:"createdAt,omitempty"`
	UpdatedAt          string  `json:"updatedAt,omitempty"`
}

// ListedProject is a project as its list shows it, with when it or one of
// its chats was last active, which orders the list.
type ListedProject struct {
	Project
	ActivityAt string `json:"activityAt"`
}

// Listed is the project as its list shows it, last active at activityAt,
// or when it was last updated when activityAt is nil.
func (p Project) Listed(activityAt *time.Time) ListedProject {
	listed := ListedProject{Project: p, ActivityAt: p.UpdatedAt}
	if activityAt != nil {
		listed.ActivityAt = activityAt.UTC().Format(time.RFC3339Nano)
	}
	return listed
}

// A drawing identifies one version even when later replies edit the same artifact.
type ProjectDocumentSource struct {
	ThreadID     string `json:"threadId"`
	AttachmentID string `json:"attachmentId,omitempty"`
	MessageID    string `json:"messageId,omitempty"`
	ToolCallID   string `json:"toolCallId,omitempty"`
}

// ProjectDocument is a document's extracted text, which every chat of its
// project reads.
type ProjectDocument struct {
	ID              string                 `json:"id"`
	ProjectID       string                 `json:"projectId"`
	Filename        string                 `json:"filename"`
	ContentType     string                 `json:"contentType"`
	SizeBytes       int                    `json:"sizeBytes"`
	Content         string                 `json:"content,omitempty"`
	ThumbnailBase64 string                 `json:"thumbnailBase64,omitempty"`
	CreatedAt       string                 `json:"createdAt,omitempty"`
	UpdatedAt       string                 `json:"updatedAt,omitempty"`
	PromotedFrom    *ProjectDocumentSource `json:"promotedFrom,omitempty"`
	// File is where the uploaded file the text was read from is kept. A
	// document stored before files were kept, or by an import, has none.
	// Its key never leaves the enclave.
	File *DocumentFile `json:"-"`
	// Ephemeral prompt-only fields populated on Bunker turns: BunkerName is
	// the file's name under /workspace/project, BunkerTextName is the
	// extracted Markdown beside a converted document, and NoteOnly leaves
	// its text out of the system prompt when the model reads it from disk.
	BunkerName     string `json:"-"`
	BunkerTextName string `json:"-"`
	BunkerTextOnly bool   `json:"-"`
	NoteOnly       bool   `json:"-"`
}

// DocumentFile is a document's uploaded file as buckets holds it: the
// object's id, and the key it is sealed under, base64.
type DocumentFile struct {
	ID  string `json:"id"`
	Key string `json:"key"`
}

// DocumentView is a document as its client reads it, which says whether its
// file can be downloaded.
type DocumentView struct {
	ProjectDocument
	HasFile bool `json:"hasFile"`
	HasText bool `json:"hasText,omitempty"`
}

func (d ProjectDocument) View() DocumentView {
	return DocumentView{ProjectDocument: d, HasFile: d.File != nil}
}

// StoredProject and StoredDocument are the rows this harness writes. A row
// an import made says where it came from, which no client is sent.
type StoredProject struct {
	Project
	RecordVersion int           `json:"recordVersion"`
	ImportedFrom  *ImportOrigin `json:"_restore,omitempty"`
}

type StoredDocument struct {
	ProjectDocument
	File          *DocumentFile `json:"file,omitempty"`
	RecordVersion int           `json:"recordVersion"`
	ImportedFrom  *ImportOrigin `json:"_restore,omitempty"`
}
