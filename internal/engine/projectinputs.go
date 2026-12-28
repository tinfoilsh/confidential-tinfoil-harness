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

const projectCatalogNote = "This project has a file catalog. To find files, call remote_bash with projectFiles: [\"" + projectCatalogName + "\"] and search " + bunker.SandboxProjectDir + "/" + projectCatalogName + " (one JSON object per document, with name and optional textName). " + bunkerProjectFilesNote

var (
	errProjectSelection = errors.New("The command did not run. Request exact project filenames from the file list in projectFiles, without directories or wildcards.")
	errProjectSize      = errors.New("The command did not run because the requested project files exceed the file or turn size limit. Try the Markdown copy or request fewer files.")
	errProjectRead      = errors.New("The command did not run because a requested project file could not be read. Check the file list or try again.")
)

type projectInput struct {
	version string
	file    *bunkerProjectFile
	catalog []byte
}

type bashArguments struct {
	Script       string   `json:"script"`
	Summary      string   `json:"summary"`
	ProjectFiles []string `json:"projectFiles"`
}

func (b *runBunker) prepareProject(ctx context.Context, id string) ([]domain.ProjectDocument, error) {
	snapshot, err := b.store.ProjectSnapshot(ctx, b.principal, id)
	if err != nil {
		return nil, err
	}
	b.projectKey = projectCacheKey(id)
	if snapshot.Len() > projectPromptFiles {
		b.pendingProject = snapshot
		return nil, nil
	}
	if err := b.indexProject(ctx, snapshot); err != nil {
		return nil, err
	}
	return b.noteBunkerProjectFiles(ctx)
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
	b.projectInputs = make(map[string]projectInput, len(b.projectFiles))
	var catalog bytes.Buffer
	encoder := json.NewEncoder(&catalog)
	for i := range b.projectFiles {
		f := &b.projectFiles[i]
		input := projectInput{version: f.doc.Version, file: f}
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
	sum := sha256.Sum256(catalog.Bytes())
	b.projectInputs[projectCatalogName] = projectInput{version: hex.EncodeToString(sum[:16]), catalog: catalog.Bytes()}
	return nil
}

// A command selects representations, not whole documents. Resolve the
// entire selection against this run's snapshot before touching storage.
func (b *runBunker) projectMounts(ctx context.Context, session bunker.Session, names []string) ([]bunker.ReadOnlyMount, error) {
	if len(names) == 0 {
		return nil, nil
	}
	if len(names) > projectMountLimit || b.projectKey == "" {
		return nil, errors.Join(errKept, errProjectSelection)
	}
	unlock, err := b.lockProjectCache(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	// Parallel research commands share this snapshot and the transfer
	// budget. Only their preparation runs under the project lock.
	if b.pendingProject != nil {
		if err := b.indexProject(ctx, b.pendingProject); err != nil {
			if errors.Is(err, store.ErrDocumentChanged) {
				return nil, errors.Join(errKept, err)
			}
			return nil, errors.Join(errKept, errProjectRead)
		}
		b.releasePins = b.pinVersions(b.projectVersions())
		b.pendingProject = nil
		if err := b.pruneProjectFiles(ctx, session); err != nil {
			return nil, err
		}
	}
	seen, versions := map[string]bool{}, map[string]bool{}
	var mounts []bunker.ReadOnlyMount
	var wanted []string
	for _, name := range names {
		name = strings.TrimPrefix(name, bunker.SandboxProjectDir+"/")
		in, ok := b.projectInputs[name]
		if !ok {
			return nil, errors.Join(errKept, errProjectSelection)
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		if !versions[in.version] {
			versions[in.version] = true
			wanted = append(wanted, in.version)
		}
		mounts = append(mounts, bunker.ReadOnlyMount{ProjectKey: b.projectKey, VersionKey: in.version, SourceName: name, MountName: name})
	}
	existing, err := session.ProjectFiles(ctx, b.projectKey, wanted...)
	if err != nil {
		return nil, err
	}
	for _, m := range mounts {
		if _, ok := existing[m.VersionKey][m.SourceName]; ok {
			continue
		}
		if err := b.stageProjectInput(ctx, session, m); err != nil {
			return nil, err
		}
	}
	return mounts, nil
}

func (b *runBunker) stageProjectInput(ctx context.Context, session bunker.Session, m bunker.ReadOnlyMount) error {
	input := b.projectInputs[m.SourceName]
	data := input.catalog
	limit := min(MaxCopiedFile, maxCopiedRun-b.copiedBytes)
	if f := input.file; f != nil {
		original := m.SourceName == f.name && f.doc.HasFile
		size := f.doc.TextBytes
		if original {
			size = f.doc.SizeBytes
		}
		if size > limit {
			return errors.Join(errKept, errProjectSize)
		}
		doc, err := b.store.OpenProjectDocument(ctx, b.principal, *b.key, f.doc)
		if errors.Is(err, store.ErrDocumentChanged) {
			return errors.Join(errKept, err)
		}
		if err == nil {
			if original {
				data, err = b.store.DocumentFile(ctx, b.principal, &doc)
			} else {
				data = []byte(doc.Content)
			}
		}
		if err != nil {
			return errors.Join(errKept, errProjectRead)
		}
		defer clear(data)
	}
	if len(data) > limit {
		return errors.Join(errKept, errProjectSize)
	}
	if err := session.PutProjectFile(ctx, m.ProjectKey, m.VersionKey, m.SourceName, bytes.NewReader(data)); err != nil {
		return err
	}
	b.copiedBytes += len(data)
	return nil
}

var projectFilesArgument = api.Object{
	"type": "array", "items": api.Object{"type": "string"}, "maxItems": projectMountLimit,
	"description": fmt.Sprintf("Only these project filenames are mounted for this command, read-only under %s. Request up to %d exact names, including the .md suffix for extracted text. To discover names, request %s and read it as JSON Lines. Omit for work unrelated to project files.", bunker.SandboxProjectDir, projectMountLimit, projectCatalogName),
}
