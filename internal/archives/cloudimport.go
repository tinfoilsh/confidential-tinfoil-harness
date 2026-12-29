package archives

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/importer"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/jobs"
)

// A cloud import stores what an archive put in the cloud: its projects,
// then their documents, then its chats with their images, in the
// background while the client polls. Every row it stores records where it
// came from, under an id derived from the source, so the same import run
// again skips what it stored and takes the next id for an entity when
// another row holds the one it maps to. An entity the account holds already
// under the id the archive gives it, in a row the key reads, as an archive
// this service wrote from the same account does, is skipped too.

const (
	// ImportBudget bounds one import. Each entity costs a few round trips
	// to the control plane, so an archive at the import's limits takes
	// well over an hour; one that takes longer fails as timed out and keeps
	// what it stored, which the import run again skips.
	ImportBudget = 2 * time.Hour
	// ImportRetention is how long an ended import still answers for the
	// caller, so a client polling for its end sees it.
	ImportRetention = 5 * time.Minute
	// maxImportGenerations bounds the ids tried for one entity whose
	// mapped rows other rows hold.
	maxImportGenerations = 100
	// maxImportNotes bounds the warnings, and the errors, a report keeps.
	maxImportNotes = 100
	// importNotifyTimeout bounds telling the control plane how an import
	// ended, which outlives the job.
	importNotifyTimeout = 30 * time.Second
	// The derivations of an imported row's id and of its images'
	// identities are a stored format: the rows an earlier import stored,
	// and the attachments under them, are named by them. A write's nonce
	// is not stored, and is its job's own.
	importIDInfo    = "tinfoil-restore-id-v1"
	importWriteInfo = "tinfoil-restore-write-v1"
	importImageInfo = "import-att"
	// An imported row's id is a UUID-shaped slice of a digest.
	importIDHexLen = 32
	// importNonceBytes is the length of a write's nonce before hex.
	importNonceBytes = 16
	// Why an import ended before it was done, as the control plane's
	// email and the client name it.
	importFailureTimeout       = "timeout"
	importFailureAuthorization = "authorization_failed"
	importFailureWorker        = "worker_failed"
	importFailureInternal      = "internal"
)

var (
	errImportNotFound = api.Err(404, "THREAD_NOT_FOUND", "The import job was not found")
	errImportRunning  = api.Err(409, "RUN_IN_FLIGHT", "Another import is still running for this account")
)

// importStates are a job's states as a client reads them.
var importStates = map[jobs.State]string{jobs.Running: "running", jobs.Complete: "completed", jobs.Failed: "failed"}

// importFailureMessages say in the report why an import ended early; the
// control plane's email carries the longer explanation.
var importFailureMessages = map[string]string{
	importFailureTimeout:       "import timed out",
	importFailureAuthorization: "Tinfoil could not authorize access to cloud storage for the import; please retry from a signed-in device",
	importFailureWorker:        "the import worker stopped unexpectedly; please retry the import",
	importFailureInternal:      "import failed",
}

// ImportKindCounts is what an import did with one kind of entity: stored,
// found stored by an earlier run, failed, or blocked by its project's
// failure.
type ImportKindCounts struct {
	Imported int `json:"imported"`
	Skipped  int `json:"skipped"`
	Failed   int `json:"failed"`
	Blocked  int `json:"blocked"`
}

// ImportReport is where a cloud import stands, as the client polls it.
type ImportReport struct {
	Phase         string                      `json:"phase,omitempty"`
	Imported      int                         `json:"imported"`
	Failed        int                         `json:"failed"`
	Total         int                         `json:"total"`
	Counts        map[string]ImportKindCounts `json:"counts,omitempty"`
	Warnings      []string                    `json:"warnings,omitempty"`
	Errors        []string                    `json:"errors,omitempty"`
	FailureReason string                      `json:"failureReason,omitempty"`
}

// importStatusView is an import job as its client polls it.
type importStatusView struct {
	JobID  string `json:"jobId"`
	Status string `json:"status"`
	ImportReport
}

func (ar *Service) ImportStatus(_ context.Context, p *auth.Principal, _ auth.ContentKey, in *importStatusRequest) (any, error) {
	job := ar.Imports.Get(p.Account())
	if job == nil || job.ID() != in.JobID {
		return nil, errImportNotFound
	}
	status := job.Status()
	return importStatusView{JobID: job.ID(), Status: importStates[status.State], ImportReport: status.Report}, nil
}

// startImport runs the job that stores a finished cloud archive, which the
// job owns from here, and is the job's id. A caller has one import at a
// time; one that ended gives way to the next.
func (ar *Service) startImport(ctx context.Context, p *auth.Principal, key auth.ContentKey, archive *scratchFile, source string) (string, error) {
	defer clear(key[:])
	if ar.ClaimCloudImport != nil && !ar.ClaimCloudImport() {
		return "", errImportRunning
	}
	// The job outlives the request, so it takes copies of the key and of
	// who the caller is, and the archive leaves the request's lease.
	imp := &cloudImport{ar: ar, p: &auth.Principal{ID: p.ID, Org: p.Org, JWT: p.JWT}, key: key, file: archive, source: source, named: make(chan string, 1), held: map[string]map[string]bool{}}
	archive.lease.detach(archive)
	job, started := ar.Imports.Restart(ctx, p.Account(), imp.run)
	if !started {
		archive.release()
		clear(imp.key[:])
		return "", errImportRunning
	}
	imp.named <- job.ID()
	return job.ID(), nil
}

// cloudImport is one import's job: who it is for, under which key, the
// archive it reads, and the report it keeps up to date.
type cloudImport struct {
	ar     *Service
	p      *auth.Principal
	key    auth.ContentKey
	file   *scratchFile
	source string
	// named carries the job's id, known once it has started, which the
	// control plane is told at the end.
	named chan string
	id    string

	entries map[string]*zip.File
	report  ImportReport
	publish func(ImportReport)
	// held is the ids of each scope's rows the account held as the import
	// began storing that scope.
	held map[string]map[string]bool
}

func (j *cloudImport) run(ctx context.Context, report func(ImportReport)) (out ImportReport, err error) {
	defer func() {
		if j.ar.CloudImportEnded != nil {
			j.ar.CloudImportEnded()
		}
	}()
	defer j.file.release()
	defer clear(j.key[:])
	j.id, j.publish = <-j.named, report
	defer func() {
		if recovered := recover(); recovered != nil {
			err = api.Rescued("a cloud import", recovered)
			j.report.FailureReason = importFailureWorker
		}
		if err != nil {
			j.note(&j.report.Errors, importFailureMessages[j.report.FailureReason])
		}
		out = j.snapshot()
		j.tell(ctx, err)
	}()
	zr, err := zip.NewReader(j.file, j.file.Size())
	if err != nil {
		return out, j.fail(importFailureInternal, err)
	}
	j.entries = make(map[string]*zip.File, len(zr.File))
	for _, f := range zr.File {
		j.entries[f.Name] = f
	}
	var manifest cloudManifest
	if err := j.entity(ManifestPath, &manifest); err != nil {
		return out, j.fail(importFailureInternal, err)
	}
	return out, j.store(ctx, manifest.Entities)
}

// store stores every entity, projects first so that documents and chats
// can name theirs. An entity's failure counts against it alone, except
// one that every later entity would meet too: the job's time running
// out, or the caller's credential refused.
func (j *cloudImport) store(ctx context.Context, entities []cloudEntity) error {
	j.report.Total = len(entities)
	j.report.Counts = map[string]ImportKindCounts{"project": {}, "document": {}, "chat": {}}
	projects, failedProjects := map[string]string{}, map[string]bool{}
	j.phase("projects")
	if err := j.hold(ctx, entities, "project"); err != nil {
		return err
	}
	for _, entity := range entities {
		if entity.Kind != "project" {
			continue
		}
		id, outcome, err := j.restore(ctx, entity, "", func(id string, origin *domain.ImportOrigin) (*domain.StoredRow, []string, error) {
			var project cloudProject
			if err := j.entity(entity.Path, &project); err != nil {
				return nil, nil, err
			}
			now := api.Timestamp()
			stored := domain.StoredProject{Project: domain.Project{ID: id, Name: project.Name, Description: project.Description, SystemInstructions: project.SystemInstructions, Color: domain.Present(project.Color), CreatedAt: now, UpdatedAt: now},
				RecordVersion: domain.RecordVersion, ImportedFrom: origin}
			return &domain.StoredRow{Data: api.Raw(stored)}, nil, nil
		})
		if err != nil {
			failedProjects[entity.SourceID] = true
		} else {
			projects[entity.SourceID] = id
		}
		if stop := j.count(ctx, entity.Kind, outcome, err); stop != nil {
			return stop
		}
	}
	j.phase("documents")
	if err := j.hold(ctx, entities, "document"); err != nil {
		return err
	}
	for _, entity := range entities {
		if entity.Kind != "document" {
			continue
		}
		projectID, ok := projects[entity.ProjectSourceID]
		if !ok || failedProjects[entity.ProjectSourceID] {
			j.block(entity.Kind)
			continue
		}
		_, outcome, err := j.restore(ctx, entity, projectID, func(id string, origin *domain.ImportOrigin) (*domain.StoredRow, []string, error) {
			var doc cloudDocument
			if err := j.entity(entity.Path, &doc); err != nil {
				return nil, nil, err
			}
			now := api.Timestamp()
			stored := domain.StoredDocument{ProjectDocument: domain.ProjectDocument{ID: id, ProjectID: projectID, Filename: doc.Filename, ContentType: doc.ContentType, SizeBytes: doc.SizeBytes, Content: doc.Content, CreatedAt: now, UpdatedAt: now},
				RecordVersion: domain.RecordVersion, ImportedFrom: origin}
			if doc.FilePath != "" {
				data, err := j.blob(doc.FilePath)
				if err == nil {
					stored.File, err = j.ar.Store.PutDocumentFile(ctx, j.p, projectID, id, data)
				}
				if err != nil {
					if ctx.Err() != nil || accessRefused(err) {
						return nil, nil, err
					}
					j.warn("project document original could not be restored")
				}
			}
			return &domain.StoredRow{Data: api.Raw(stored), Project: &projectID, ProjectSet: true}, nil, nil
		})
		if stop := j.count(ctx, entity.Kind, outcome, err); stop != nil {
			return stop
		}
	}
	j.phase("chats")
	if err := j.hold(ctx, entities, "chat"); err != nil {
		return err
	}
	for _, entity := range entities {
		if entity.Kind != "chat" {
			continue
		}
		projectID := ""
		if entity.ProjectSourceID != "" {
			var ok bool
			if projectID, ok = projects[entity.ProjectSourceID]; !ok || failedProjects[entity.ProjectSourceID] {
				j.block(entity.Kind)
				continue
			}
		}
		_, outcome, err := j.restore(ctx, entity, "", func(id string, origin *domain.ImportOrigin) (*domain.StoredRow, []string, error) {
			var chat cloudChat
			if err := j.entity(entity.Path, &chat); err != nil {
				return nil, nil, err
			}
			thread, images, err := j.chat(ctx, id, projectID, origin, &chat)
			if err != nil {
				j.ar.Store.RetireAttachments(ctx, j.p, images)
				return nil, nil, err
			}
			row := &domain.StoredRow{Data: api.Raw(thread), ProjectSet: true}
			if projectID != "" {
				row.Project = &projectID
			}
			return row, images, nil
		})
		if stop := j.count(ctx, entity.Kind, outcome, err); stop != nil {
			return stop
		}
	}
	j.phase("complete")
	return nil
}

// restored is what became of one entity: stored now, or found stored by
// an earlier run of the same import or held already by the account.
type restored int

const (
	storedNow restored = iota
	storedBefore
)

// occupant is what holds the row an entity maps to: nothing, the entity
// itself as an earlier run of the import stored it, another row the key
// reads, or a row sealed under another key.
type occupant int

const (
	vacant occupant = iota
	sameImport
	anotherRow
	otherKey
)

// restore stores one entity under the first of its ids whose row is
// vacant, and is that id without the project a document's row is filed
// under. A row the account holds under the entity's own id and the key
// reads, or the same import stored before, is found rather than stored
// again; one another row holds is passed over. build makes the row for an
// id, and names the attachments it stored for it, which are retired when
// the row is not stored after all. A write whose answer was lost is
// settled by reading the row back.
func (j *cloudImport) restore(ctx context.Context, entity cloudEntity, projectID string, build func(id string, origin *domain.ImportOrigin) (*domain.StoredRow, []string, error)) (string, restored, error) {
	scope := rowScope(entity.Kind)
	// A document's id in an archive names its project's, so the account
	// holds it only where its project kept that id. A row sealed under
	// another key holds nothing the import can stand on, and the archive
	// may hold the only copy the key reads.
	if j.held[scope][entity.SourceID] && (entity.Kind != "document" || projectID == entity.ProjectSourceID) {
		switch holder, err := j.inspect(ctx, scope, entity.SourceID, nil); {
		case err != nil:
			return "", 0, err
		case holder == anotherRow && entity.Kind == "document":
			return strings.TrimPrefix(entity.SourceID, projectID+"/"), storedBefore, nil
		case holder == anotherRow:
			return entity.SourceID, storedBefore, nil
		}
	}
	identity := func(source string, generation int) (string, string, *domain.ImportOrigin) {
		id := importedID(j.p.Account(), source, entity.Kind, entity.SourceID, generation)
		rowID := id
		if entity.Kind == "document" {
			rowID = projectID + "/" + id
		}
		return id, rowID, &domain.ImportOrigin{Format: cloudImportFormat, Source: source, Kind: entity.Kind, SourceID: entity.SourceID, Generation: generation}
	}
	// A combined Claude export and a separate projects part have distinct
	// sources. Check the other source's stored origin before creating a copy.
	source := j.source
	if (entity.Kind == "project" || entity.Kind == "document") &&
		(source == string(importer.Claude) || source == string(importer.ClaudeProjects)) {
		// Both layouts must compete for the same row even when two workers
		// start with the same empty snapshot.
		source = string(importer.ClaudeProjects)
		for _, storedSource := range []string{source, string(importer.Claude)} {
			for generation := 0; len(j.held[scope]) > 0 && generation < maxImportGenerations; generation++ {
				id, rowID, origin := identity(storedSource, generation)
				if !j.held[scope][rowID] {
					continue
				}
				if holder, err := j.inspect(ctx, scope, rowID, origin); err != nil {
					return "", 0, err
				} else if holder == sameImport {
					return id, storedBefore, nil
				}
			}
		}
	}
	for generation := 0; generation < maxImportGenerations; generation++ {
		id, rowID, origin := identity(source, generation)
		switch holder, err := j.inspect(ctx, scope, rowID, origin); {
		case err != nil:
			return "", 0, err
		case holder == sameImport:
			return id, storedBefore, nil
		case holder != vacant:
			continue
		}
		row, attachments, err := build(id, origin)
		if err != nil {
			return "", 0, err
		}
		row.ID = rowID
		_, err = j.ar.Store.Rows.Push(ctx, j.p, j.key, scope, row, importedNonce(j.id, entity.Kind, entity.SourceID, generation))
		if err == nil {
			return id, storedNow, nil
		}
		holder, inspectErr := j.inspect(ctx, scope, rowID, origin)
		if inspectErr != nil {
			return "", 0, err
		}
		if holder == sameImport {
			if conflicted(err) {
				return id, storedBefore, nil
			}
			return id, storedNow, nil
		}
		j.ar.Store.RetireAttachments(ctx, j.p, attachments)
		if conflicted(err) {
			continue
		}
		return "", 0, err
	}
	return "", 0, errors.New("every id for the entity is taken")
}

// inspect is what holds a row, which is the entity of origin, when given,
// as an earlier run stored it. One that cannot be read in time is not
// known either way.
func (j *cloudImport) inspect(ctx context.Context, scope, id string, origin *domain.ImportOrigin) (occupant, error) {
	row, err := j.ar.Store.Rows.Load(ctx, j.p, j.key, scope, id)
	if err != nil {
		switch e := api.AsError(err); {
		case e.HTTP == http.StatusNotFound:
			return vacant, nil
		case e.Code == "KEY_MISMATCH":
			return otherKey, nil
		}
		return 0, err
	}
	if found := domain.ReadImportOrigin(row); found != nil && origin != nil && *found == *origin {
		return sameImport, nil
	}
	return anotherRow, nil
}

// hold lists the ids of the rows the account holds where an archive's
// entities of a kind are stored, when it has any. An import that cannot
// learn them ends, rather than store rows that might copy them.
func (j *cloudImport) hold(ctx context.Context, entities []cloudEntity, kind string) error {
	if !slices.ContainsFunc(entities, func(entity cloudEntity) bool { return entity.Kind == kind }) {
		return nil
	}
	scope := rowScope(kind)
	listed, err := j.ar.Store.Rows.IDs(ctx, j.p, scope, "")
	switch {
	case err == nil:
	case ctx.Err() != nil:
		return j.fail(importFailureTimeout, ctx.Err())
	case accessRefused(err):
		return j.fail(importFailureAuthorization, err)
	default:
		return j.fail(importFailureInternal, err)
	}
	ids := make(map[string]bool, len(listed))
	for _, id := range listed {
		ids[id] = true
	}
	j.held[scope] = ids
	return nil
}

// rowScope is the scope an entity of a kind is stored in.
func rowScope(kind string) string {
	if kind == "document" {
		return "project_document"
	}
	return kind
}

// accessRefused is whether the account refused the import's caller: their
// session, or their seat in the workspace the import is for, which every
// later call would be refused for too.
func accessRefused(err error) bool {
	refused := api.AsError(err)
	return refused.HTTP == http.StatusUnauthorized || refused.Code == "SEAT_REQUIRED"
}

// conflicted is whether a create met a row already at its id.
func conflicted(err error) bool { return api.AsError(err).Code == "REVISION_CONFLICT" }

// importedID is the id an entity is stored under: a UUID-shaped digest of
// the account it is imported into, the import's source, the entity and which
// copy this is.
func importedID(account, source, kind, sourceID string, generation int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%s\x00%s\x00%s\x00%d", importIDInfo, account, source, kind, sourceID, generation))
	h := hex.EncodeToString(sum[:])[:importIDHexLen]
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[:8], h[8:12], h[12:16], h[16:20], h[20:])
}

// importedNonce is the nonce an entity's write carries, which is its
// job's own. The control plane answers a nonce it has seen with the
// outcome it first gave, so a retry of the write within the job is
// settled, and a later job's write of a row deleted since is made rather
// than answered with the deleted row's outcome.
func importedNonce(jobID, kind, sourceID string, generation int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%s\x00%s\x00%d", importWriteInfo, jobID, kind, sourceID, generation))
	return hex.EncodeToString(sum[:importNonceBytes])
}

// importedImage names an image upload for the attachment store, which
// derives the attachment's id and key from it: the chat, the blob and
// which upload of the chat's this is.
func importedImage(chatID, blobPath string, index int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s:%s:%s:%d", importImageInfo, chatID, blobPath, index))
	return hex.EncodeToString(sum[:importNonceBytes])
}

// chat is a prepared thread as the import stores it: its images stored
// as attachments of the chat, under keys the chat embeds, each with the
// thumbnail an upload makes unless it came with one, and documents
// without any content left out. It names the attachments stored.
func (j *cloudImport) chat(ctx context.Context, id, projectID string, origin *domain.ImportOrigin, chat *cloudChat) (*domain.Thread, []string, error) {
	t := chat.Thread
	t.ID, t.ImportedFrom, t.RecordVersion, t.ProjectID = id, origin, domain.RecordVersion, nil
	if projectID != "" {
		t.ProjectID = &projectID
	}
	t.Messages = make([]domain.Message, 0, len(chat.Messages))
	var stored []string
	uploads := 0
	for _, message := range chat.Messages {
		m := message.Message
		m.Attachments = nil
		for _, attachment := range message.Attachments {
			a := attachment.Attachment
			if a.IsImage() {
				data, err := j.blob(attachment.ArchivePath)
				if err != nil {
					j.warn("image attachment blob missing")
					continue
				}
				kind := http.DetectContentType(data)
				if !slices.Contains(sniffedImages, kind) {
					j.warn("image attachment type rejected")
					continue
				}
				attID, attKey, err := j.ar.Store.PutAttachment(ctx, j.p, j.key, id, importedImage(id, attachment.ArchivePath, uploads), data)
				uploads++
				if err != nil {
					j.warn("image attachment upload failed")
					continue
				}
				stored = append(stored, attID)
				a.ID, a.EncryptionKey, a.MimeType, a.Base64 = attID, attKey, kind, ""
				if a.Thumbnail == "" {
					if _, thumb, err := attach.ResizeImage(ctx, data); err == nil {
						a.Thumbnail = base64.StdEncoding.EncodeToString(thumb)
					} else {
						j.warn("image attachment stored without a thumbnail")
					}
				}
			} else if !documentHasContent(&a) && attachment.OriginalPath == "" {
				j.warn("document attachment without content skipped")
				continue
			} else if len(a.Pages) > 0 {
				// Keep scans out of the size-limited encrypted chat row.
				attID, attKey, err := j.ar.Store.PutAttachment(ctx, j.p, j.key, id, importedImage(id, "pages", uploads), api.Raw(attach.Content(&a)))
				if err != nil {
					return nil, stored, err
				}
				uploads++
				stored = append(stored, attID)
				a.ID, a.EncryptionKey, a.StorageThreadID = attID, attKey, id
				a.Pages, a.TextContent = nil, ""
			}
			a.Original = nil
			if attachment.OriginalPath != "" {
				original, err := j.storeOriginal(ctx, id, attachment, uploads)
				uploads++
				if err != nil {
					if ctx.Err() != nil || accessRefused(err) {
						return nil, stored, err
					}
					j.warn("attachment original could not be restored")
					if !a.IsImage() && a.StorageKey() == "" && !documentHasContent(&a) {
						continue
					}
				} else {
					a.Original = original
					stored = append(stored, original.ID)
				}
			}
			m.Attachments = append(m.Attachments, a)
		}
		t.Messages = append(t.Messages, m)
	}
	return &t, stored, nil
}

func (j *cloudImport) storeOriginal(ctx context.Context, chatID string, a cloudAttachment, index int) (*domain.OriginalFile, error) {
	data, err := j.blob(a.OriginalPath)
	if err != nil {
		return nil, err
	}
	id, key, err := j.ar.Store.PutAttachment(ctx, j.p, j.key, chatID, importedImage(chatID, a.OriginalPath, index), data)
	if err != nil {
		return nil, err
	}
	o := &domain.OriginalFile{ID: id, EncryptionKey: key, StorageThreadID: chatID}
	if a.Original != nil {
		o.FileName, o.MimeType = a.Original.FileName, a.Original.MimeType
	}
	return o, nil
}

// documentHasContent is whether a document attachment holds any text, or
// a page with text or an image.
func documentHasContent(a *domain.Attachment) bool {
	if strings.TrimSpace(a.TextContent) != "" {
		return true
	}
	for _, page := range a.Pages {
		if strings.TrimSpace(page.Text) != "" || strings.TrimSpace(page.Image) != "" {
			return true
		}
	}
	return false
}

// entity reads one of the archive's JSON entries.
func (j *cloudImport) entity(name string, v any) error {
	f := j.entries[name]
	if f == nil {
		return fmt.Errorf("the archive holds no %s", name)
	}
	data, err := readEntry(f, maxArchiveJSONEntry)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

// blob reads one of the archive's image entries.
func (j *cloudImport) blob(name string) ([]byte, error) {
	f := j.entries[name]
	if f == nil {
		return nil, fmt.Errorf("the archive holds no %s", name)
	}
	return readEntry(f, maxArchiveImage)
}

// count records what became of an entity and publishes the report. It is
// the failure that ends the import when the entity's is one every later
// entity would meet too.
func (j *cloudImport) count(ctx context.Context, kind string, outcome restored, err error) error {
	counts := j.report.Counts[kind]
	switch {
	case err != nil:
		counts.Failed++
		j.note(&j.report.Errors, kind+" failed")
	case outcome == storedBefore:
		counts.Skipped++
	default:
		counts.Imported++
	}
	j.report.Counts[kind] = counts
	j.progress()
	if err == nil {
		return nil
	}
	switch {
	case ctx.Err() != nil:
		return j.fail(importFailureTimeout, ctx.Err())
	case accessRefused(err):
		return j.fail(importFailureAuthorization, err)
	}
	return nil
}

// block records an entity whose project was not stored.
func (j *cloudImport) block(kind string) {
	counts := j.report.Counts[kind]
	counts.Blocked++
	j.report.Counts[kind] = counts
	j.progress()
}

func (j *cloudImport) phase(phase string) {
	j.report.Phase = phase
	j.progress()
}

func (j *cloudImport) warn(text string) {
	j.note(&j.report.Warnings, text)
	j.progress()
}

// note keeps text in a report's list, up to the list's bound.
func (j *cloudImport) note(list *[]string, text string) {
	if len(*list) < maxImportNotes {
		*list = append(*list, text)
	}
}

// fail records why the import ends before it is done, and is the error
// that ends it.
func (j *cloudImport) fail(reason string, err error) error {
	j.report.FailureReason = reason
	return err
}

// progress publishes the report as it stands, with the totals brought up
// to date.
func (j *cloudImport) progress() {
	j.report.Imported, j.report.Failed = 0, 0
	for _, counts := range j.report.Counts {
		j.report.Imported += counts.Imported
		j.report.Failed += counts.Failed
	}
	j.publish(j.snapshot())
}

// snapshot is a copy of the report that later changes leave as it is.
func (j *cloudImport) snapshot() ImportReport {
	out := j.report
	out.Counts, out.Warnings, out.Errors = maps.Clone(j.report.Counts), slices.Clone(j.report.Warnings), slices.Clone(j.report.Errors)
	return out
}

// tell has the control plane tell the user how the import ended. The
// report already says, so a notification that fails is let go.
func (j *cloudImport) tell(ctx context.Context, err error) {
	notifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), importNotifyTimeout)
	defer cancel()
	outcome := controlplane.ImportOutcome{ClerkUserID: j.p.ID, JobID: j.id, Source: cloudImportSource, Status: controlplane.ImportOutcomeCompleted, Imported: j.report.Imported, Failed: j.report.Failed}
	for _, counts := range j.report.Counts {
		outcome.Failed += counts.Blocked
	}
	if err != nil {
		outcome.Status, outcome.FailureReason = controlplane.ImportOutcomeFailed, j.report.FailureReason
	}
	_ = j.ar.Store.Controlplane.NotifyImportOutcome(notifyCtx, outcome)
}
