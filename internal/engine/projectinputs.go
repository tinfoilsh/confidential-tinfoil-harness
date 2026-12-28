package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

const projectCatalogNote = "This project has a file catalog. To find files, call remote_bash with projectFiles: [\"" + inputCatalogName + "\"] and search " + bunker.SandboxProjectDir + "/" + inputCatalogName + " (one JSON object per document, with name and optional textName). " + bunkerProjectFilesNote

var (
	errProjectSelection = errors.New("The command did not run. Request exact project filenames from the file list in projectFiles, without directories or wildcards.")
	errInputSize        = errors.New("The command did not run because the requested files exceed the file or turn size limit. Try the Markdown copy or request fewer files.")
	errInputLimit       = fmt.Errorf("Request at most %d chat and project files combined per command.", inputMountLimit)
	errUploadSelection  = errors.New("The command did not run. Request exact filenames from this chat's uploads in chatFiles, without directories or wildcards.")
	errUploadRead       = errors.New("The command did not run because a requested chat upload could not be read. Try the other representation or ask the user to attach the file again.")
	errInputArguments   = errors.New("Check the script and summary strings. Supply chatFiles and projectFiles as arrays of filenames.")
	errProjectRead      = errors.New("The command did not run because a requested project file could not be read. Check the file list or try again.")
)

type bunkerInput struct {
	version string
	file    *bunkerProjectFile
	upload  *bunkerFile
	catalog []byte
}

type bashArguments struct {
	Script       string   `json:"script"`
	Summary      string   `json:"summary"`
	ProjectFiles []string `json:"projectFiles"`
	ChatFiles    []string `json:"chatFiles"`
}

func (b *runBunker) prepareProject(ctx context.Context, id string) ([]domain.ProjectDocument, error) {
	snapshot, err := b.store.ProjectSnapshot(ctx, b.principal, id)
	if err != nil {
		return nil, err
	}
	b.projectKey = projectCacheKey(id)
	if snapshot.Len() > inputPromptFiles {
		b.pendingProject = snapshot
		return nil, nil
	}
	if err := b.indexProject(ctx, snapshot); err != nil {
		return nil, err
	}
	return b.noteBunkerProjectFiles(), nil
}

func (b *runBunker) indexProject(ctx context.Context, snapshot *store.ProjectSnapshot) error {
	docs, err := b.store.ProjectDocumentSummaries(ctx, b.principal, *b.key, snapshot)
	if err != nil {
		return err
	}
	b.projectFiles = bunkerProjectFiles(docs)
	if len(b.projectFiles) == 0 {
		return nil
	}
	b.projectInputs = make(map[string]bunkerInput, len(b.projectFiles))
	var catalog bytes.Buffer
	encoder := json.NewEncoder(&catalog)
	for i := range b.projectFiles {
		f := &b.projectFiles[i]
		input := bunkerInput{version: f.doc.Version, file: f}
		b.projectInputs[f.name] = input
		if f.textName != "" {
			b.projectInputs[f.textName] = input
		}
		entry := api.Object{"name": f.name, "filename": f.doc.Filename, "sizeBytes": f.doc.SizeBytes, "hasOriginal": f.doc.HasFile}
		if f.textName != "" {
			entry["textName"] = f.textName
		}
		if err := encoder.Encode(entry); err != nil {
			return err
		}
	}
	// safeName never assigns a leading dot to a user file.
	b.projectInputs[inputCatalogName] = catalogInput(catalog.Bytes())
	return nil
}

func catalogInput(data []byte) bunkerInput {
	sum := sha256.Sum256(data)
	return bunkerInput{version: hex.EncodeToString(sum[:16]), catalog: data}
}

// A command selects representations, not whole documents. Resolve the
// entire selection against this run's snapshot before touching storage.
func (b *runBunker) inputMounts(ctx context.Context, session bunker.Session, args bashArguments) ([]bunker.ReadOnlyMount, error) {
	if len(args.ProjectFiles)+len(args.ChatFiles) == 0 {
		return nil, nil
	}
	if len(args.ProjectFiles)+len(args.ChatFiles) > inputMountLimit {
		return nil, errors.Join(errKept, errInputLimit)
	}
	b.inputMu.Lock()
	defer b.inputMu.Unlock()
	uploads, err := selectInputs(args.ChatFiles, b.chatID, bunker.SandboxUploadsDir, b.uploadInputs, errUploadSelection)
	if err != nil {
		return nil, err
	}
	project, err := b.projectMounts(ctx, session, args.ProjectFiles)
	if err != nil {
		return nil, err
	}
	if err := b.stageInputs(ctx, session, uploads, b.uploadInputs); err != nil {
		return nil, err
	}
	return append(project, uploads...), nil
}

func (b *runBunker) projectMounts(ctx context.Context, session bunker.Session, names []string) ([]bunker.ReadOnlyMount, error) {
	if len(names) == 0 {
		return nil, nil
	}
	if b.projectKey == "" {
		return nil, errors.Join(errKept, errProjectSelection)
	}
	unlock, err := b.lockProjectCache(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	// Parallel research commands share this snapshot and the transfer
	// budget. Only their preparation runs under the project lock.
	if err := b.ensureProjectIndex(ctx, session); err != nil {
		return nil, err
	}
	mounts, err := selectInputs(names, b.projectKey, bunker.SandboxProjectDir, b.projectInputs, errProjectSelection)
	if err != nil {
		return nil, err
	}
	return mounts, b.stageInputs(ctx, session, mounts, b.projectInputs)
}

func (b *runBunker) ensureProjectIndex(ctx context.Context, session bunker.Session) error {
	if b.pendingProject == nil {
		return nil
	}
	if err := b.indexProject(ctx, b.pendingProject); err != nil {
		if errors.Is(err, store.ErrDocumentChanged) {
			return errors.Join(errKept, err)
		}
		return errors.Join(errKept, errProjectRead)
	}
	b.releasePins = b.pinVersions(b.projectVersions())
	b.pendingProject = nil
	return b.pruneProjectFiles(ctx, session)
}

func selectInputs(names []string, cacheKey, dir string, inputs map[string]bunkerInput, invalid error) ([]bunker.ReadOnlyMount, error) {
	seen := map[string]bool{}
	var mounts []bunker.ReadOnlyMount
	for _, name := range names {
		name = strings.TrimPrefix(name, dir+"/")
		in, ok := inputs[name]
		if !ok {
			return nil, errors.Join(errKept, invalid)
		}
		if !seen[name] {
			seen[name] = true
			mounts = append(mounts, bunker.ReadOnlyMount{CacheKey: cacheKey, VersionKey: in.version, SourceName: name, MountName: name})
		}
	}
	return mounts, nil
}

func (b *runBunker) stageInputs(ctx context.Context, session bunker.Session, mounts []bunker.ReadOnlyMount, inputs map[string]bunkerInput) error {
	if len(mounts) == 0 {
		return nil
	}
	versions := map[string]bool{}
	var wanted []string
	for _, m := range mounts {
		if !versions[m.VersionKey] {
			versions[m.VersionKey] = true
			wanted = append(wanted, m.VersionKey)
		}
	}
	existing, err := session.ProjectFiles(ctx, mounts[0].CacheKey, wanted...)
	if err != nil {
		return err
	}
	for _, m := range mounts {
		if _, ok := existing[m.VersionKey][m.SourceName]; ok {
			continue
		}
		if err := b.stageInput(ctx, session, m, inputs[m.SourceName]); err != nil {
			return err
		}
	}
	return nil
}

func (b *runBunker) stageInput(ctx context.Context, session bunker.Session, m bunker.ReadOnlyMount, input bunkerInput) error {
	data := input.catalog
	limit := min(MaxCopiedFile, maxCopiedRun-b.copiedBytes)
	if f := input.upload; f != nil {
		if size := f.attachment.Size; m.SourceName == f.name && f.attachment.Original != nil && size != nil && *size > int64(limit) {
			return errors.Join(errKept, errInputSize)
		}
		var err error
		data, err = b.attachmentFile(ctx, &f.attachment, m.SourceName == f.textName)
		if err != nil {
			return errors.Join(errKept, errUploadRead)
		}
		defer clear(data)
	}
	if f := input.file; f != nil {
		original := m.SourceName == f.name && f.doc.HasFile
		size := f.doc.TextBytes
		if original {
			size = f.doc.SizeBytes
		}
		if size > limit {
			return errors.Join(errKept, errInputSize)
		}
		var err error
		if original {
			data, err = b.store.OpenProjectOriginal(ctx, b.principal, *b.key, f.doc)
		} else {
			var doc domain.ProjectDocument
			doc, err = b.store.OpenProjectDocument(ctx, b.principal, *b.key, f.doc)
			if err == nil {
				data = []byte(doc.Content)
			}
		}
		if errors.Is(err, store.ErrDocumentChanged) {
			return errors.Join(errKept, err)
		}
		if err != nil {
			return errors.Join(errKept, errProjectRead)
		}
		defer clear(data)
	}
	if len(data) > limit {
		return errors.Join(errKept, errInputSize)
	}
	if err := session.PutProjectFile(ctx, m.CacheKey, m.VersionKey, m.SourceName, bytes.NewReader(data)); err != nil {
		return err
	}
	b.copiedBytes += len(data)
	return nil
}

func inputFilesArgument(scope, dir string) api.Object {
	return api.Object{
		"type": "array", "items": api.Object{"type": "string"}, "maxItems": inputMountLimit,
		"description": fmt.Sprintf("Only these %s files are mounted for this command, read-only under %s. Request up to %d exact names across both lists, including the .md suffix for extracted text. To discover names, request %s and read it as JSON Lines. Omit when unused.", scope, dir, inputMountLimit, inputCatalogName),
	}
}

var (
	projectFilesArgument = inputFilesArgument("project", bunker.SandboxProjectDir)
	chatFilesArgument    = inputFilesArgument("chat", bunker.SandboxUploadsDir)
)
