package archives

import (
	"archive/zip"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"path"
	"slices"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// nativeBackup is a native backup whose every entry was found listed in
// its manifest and matching its hash.
type nativeBackup struct {
	manifest BackupManifest
	entries  map[string]*zip.File
	// images are the backup's images by id, and their ids by chat.
	images     map[string]backupImage
	chatImages map[string][]string
}

var errInvalidBackup = func(why string) error { return api.Err(400, "IMPORT_INVALID", "The backup is invalid: "+why) }

// openNativeBackup checks an archive that names itself a native backup,
// or returns nil for any other archive.
func openNativeBackup(zr *zip.Reader) (*nativeBackup, error) {
	var manifestFile *zip.File
	for _, f := range zr.File {
		if f.Name == ManifestPath {
			manifestFile = f
		}
	}
	if manifestFile == nil {
		return nil, nil
	}
	var head struct {
		Format string `json:"format"`
	}
	if b, err := readEntry(manifestFile, maxBackupManifestBytes); err != nil || json.Unmarshal(b, &head) != nil || head.Format != NativeBackupFormat {
		return nil, nil
	}
	b := &nativeBackup{entries: map[string]*zip.File{}, images: map[string]backupImage{}, chatImages: map[string][]string{}}
	expanded := uint64(0)
	for _, f := range zr.File {
		if !safeEntryName(f) || f.Flags&0x1 != 0 || !backupPaths.MatchString(f.Name) || b.entries[f.Name] != nil {
			return nil, errInvalidBackup("it holds an unknown, unsafe or repeated entry")
		}
		if expanded += f.UncompressedSize64; f.UncompressedSize64 > backupEntryLimit(f.Name) || expanded > MaxArchiveExpansion {
			return nil, api.Err(413, "IMPORT_TOO_LARGE", "The backup exceeds the size limits")
		}
		b.entries[f.Name] = f
	}
	if err := decodeEntry(manifestFile, &b.manifest); err != nil {
		return nil, err
	}
	m := &b.manifest
	if m.Version < 1 || m.Version > nativeBackupVersion {
		return nil, errInvalidBackup("its version is not supported")
	}
	counts := BackupCounts{Files: len(m.Files)}
	listed := map[string]bool{}
	for _, file := range m.Files {
		f := b.entries[file.Path]
		if f == nil || listed[file.Path] || file.Path == ManifestPath || BackupKind(file.Path) != file.Kind || int64(f.UncompressedSize64) != file.SizeBytes {
			return nil, errInvalidBackup("its manifest does not match its entries")
		}
		listed[file.Path] = true
		if err := checkEntryHash(f, file.SHA256); err != nil {
			return nil, err
		}
		switch file.Kind {
		case "projects":
			counts.Projects++
		case "project_documents":
			counts.ProjectDocuments++
		case "cloud_chats":
			counts.CloudChats++
		case "local_chats":
			counts.LocalChats++
		case "images":
			if path.Ext(file.Path) == ".json" {
				counts.Images++
				if err := b.readImage(f); err != nil {
					return nil, err
				}
			}
		case "relationships":
			var relationships backupRelationships
			if err := decodeEntry(f, &relationships); err != nil {
				return nil, err
			}
			counts.Relationships = relationships.count()
		}
	}
	if len(listed)+1 != len(b.entries) {
		return nil, errInvalidBackup("it holds entries its manifest does not list")
	}
	if counts != m.Counts {
		return nil, errInvalidBackup("its counts do not match its entries")
	}
	return b, nil
}

func checkEntryHash(f *zip.File, want string) error {
	r, err := f.Open()
	if err != nil {
		return errInvalidBackup("an entry cannot be read")
	}
	defer r.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, r); err != nil || hex.EncodeToString(hash.Sum(nil)) != want {
		return errInvalidBackup("an entry does not match its hash")
	}
	return nil
}

// readImage reads an image's description, which must sit beside its bytes.
func (b *nativeBackup) readImage(f *zip.File) error {
	var image backupImage
	if err := decodeEntry(f, &image); err != nil {
		return err
	}
	if image.ID == "" || BackupImagePath(image.ID, ".json") != f.Name || b.entries[BackupImagePath(image.ID, ".bin")] == nil {
		return errInvalidBackup("an image is described apart from its bytes")
	}
	b.images[image.ID] = image
	b.chatImages[image.ChatID] = append(b.chatImages[image.ChatID], image.ID)
	return nil
}

// listed are the backup's entries of one kind, in manifest order.
func (b *nativeBackup) listed(kind string) []*zip.File {
	var files []*zip.File
	for _, file := range b.manifest.Files {
		if file.Kind == kind {
			files = append(files, b.entries[file.Path])
		}
	}
	return files
}

// chatData reads one of the backup's chats, which must be filed under its
// id and hold no more than a chat is read with. Its images were checked
// when the backup was opened.
func chatData(f *zip.File) (string, []byte, error) {
	data, err := readEntry(f, maxArchiveJSONEntry)
	if err != nil {
		return "", nil, err
	}
	if api.Values(data) > domain.MaxRecordValues {
		return "", nil, errRecordTooLarge
	}
	id, err := domain.ThreadIDOf(data)
	if err != nil || BackupEntityPath(BackupKind(f.Name), id) != f.Name {
		return "", nil, errInvalidBackup("a chat is filed under another id")
	}
	return id, data, nil
}

// chat reads one of the backup's chats with its images, leaving out each
// that is not a supported image. It counts those a page or an old message
// shows, which leave nothing behind; an attachment left without its image
// is counted when the chat is prepared.
func (b *nativeBackup) chat(f *zip.File, warnings *importWarnings) (string, domain.Thread, error) {
	chatID, data, err := chatData(f)
	if err != nil {
		return "", domain.Thread{}, err
	}
	images, loaded := domain.BackupImages{}, 0
	for _, id := range b.chatImages[chatID] {
		bytes, err := readEntry(b.entries[BackupImagePath(id, ".bin")], maxArchiveImage)
		if err != nil {
			return "", domain.Thread{}, err
		}
		meta := b.images[id]
		if kind := http.DetectContentType(bytes); slices.Contains(sniffedImages, kind) {
			images[id] = domain.HeldImage{FileName: meta.FileName, MimeType: kind, Description: meta.Description, Size: int64(len(bytes)), Base64: base64.StdEncoding.EncodeToString(bytes)}
			if loaded += len(images[id].Base64); loaded > maxChatContent {
				return "", domain.Thread{}, errContentTooLarge
			}
		} else if meta.Page != nil || meta.LegacyIndex != nil {
			warnings.imagesLeftOut++
		}
	}
	thread := domain.ReadBackupThread(chatID, data, images)
	if b.manifest.Version > backupWithoutOriginals {
		var links struct {
			Messages []struct {
				Attachments []archiveFile `json:"attachments"`
			} `json:"messages"`
		}
		if json.Unmarshal(data, &links) != nil || len(links.Messages) != len(thread.Messages) {
			return "", domain.Thread{}, errInvalidBackup("invalid original file references")
		}
		for i, m := range links.Messages {
			for k, link := range m.Attachments {
				if link.OriginalPath == "" {
					continue
				}
				original := b.entries[link.OriginalPath]
				if original == nil || link.OriginalPath != chatOriginalPath(BackupKind(f.Name), chatID, i, k) || k >= len(thread.Messages[i].Attachments) {
					return "", domain.Thread{}, errInvalidBackup("missing attachment original")
				}
				if loaded += int(original.UncompressedSize64); loaded > maxChatContent {
					return "", domain.Thread{}, errContentTooLarge
				}
				file, err := readEntry(original, maxArchiveImage)
				if err != nil {
					return "", domain.Thread{}, err
				}
				thread.Messages[i].Attachments[k].Original = &domain.OriginalFile{ArchiveBytes: file, FileName: link.OriginalFileName, MimeType: link.OriginalMimeType}
			}
		}
	}
	return chatID, thread, nil
}

// native restores a backup. With cloud storage its projects, documents and
// cloud chats go to the cloud, and its local chats to the device; on the
// device alone every chat goes to the device and projects are left out.
func (j *importRun) native(ctx context.Context, b *nativeBackup) error {
	j.recognized, j.source = true, b.manifest.BackupID
	for _, o := range b.manifest.Omissions {
		if o.Kind != "relationship" && o.Kind != "local_inventory" {
			j.warnings.backupOmissions++
		}
	}
	device := append(b.listed("cloud_chats"), b.listed("local_chats")...)
	if j.key != nil {
		device = b.listed("local_chats")
		// A device chat that cannot be read fails the restore before the
		// cloud's part is stored.
		for _, f := range device {
			if b.manifest.Version > backupWithoutOriginals {
				// Discard preflight warnings. The streaming pass counts them once.
				if _, _, err := b.chat(f, &importWarnings{}); err != nil {
					return err
				}
			} else if _, _, err := chatData(f); err != nil {
				return err
			}
		}
		if err := j.nativeCloud(b); err != nil {
			return err
		}
		if err := j.complete(ctx); err != nil {
			return err
		}
	} else {
		j.warnings.projectsSkipped += b.manifest.Counts.Projects
	}
	for _, f := range device {
		id, t, err := b.chat(f, &j.warnings)
		if err != nil {
			return err
		}
		if err := j.toDevice(ctx, id, &t); err != nil {
			return err
		}
	}
	if j.key == nil {
		// A backup holding only projects has nothing for the device.
		return j.complete(ctx)
	}
	return nil
}

func (j *importRun) nativeCloud(b *nativeBackup) error {
	projects := map[string]bool{}
	for _, f := range b.listed("projects") {
		var project backupProject
		if err := decodeEntry(f, &project); err != nil {
			return err
		}
		if project.ID == "" || BackupEntityPath("projects", project.ID) != f.Name {
			return errInvalidBackup("a project is filed under another id")
		}
		cloud, err := j.cloudArchive()
		if err != nil {
			return err
		}
		projects[project.ID] = true
		if err := cloud.entity("project", project.ID, "", cloudProject{Name: cmp.Or(strings.TrimSpace(project.Name), "Imported Project"), Description: project.Description, SystemInstructions: project.SystemInstructions, Color: domain.ValueOr(project.Color, "")}); err != nil {
			return err
		}
	}
	for _, f := range b.listed("project_documents") {
		var doc BackupDocument
		if err := decodeEntry(f, &doc); err != nil {
			return err
		}
		if !projects[doc.ProjectID] || BackupDocumentPath(doc.ProjectID, doc.ID) != f.Name {
			return errInvalidBackup("a document is filed apart from its project")
		}
		stored := cloudDocument{Filename: cmp.Or(doc.Filename, "document"), ContentType: cmp.Or(doc.ContentType, "text/plain"), SizeBytes: max(doc.SizeBytes, 0), Content: doc.ExtractedText}
		if doc.OriginalPath != "" {
			if doc.OriginalPath != originalPath(f.Name) || b.entries[doc.OriginalPath] == nil {
				return errInvalidBackup("a project document is missing its file")
			}
			data, err := readEntry(b.entries[doc.OriginalPath], maxArchiveImage)
			if err != nil {
				return err
			}
			stored.FilePath, err = j.cloud.blob(data)
			if err != nil {
				return err
			}
		}
		if err := j.cloud.entity("document", doc.ProjectID+"/"+doc.ID, doc.ProjectID, stored); err != nil {
			return err
		}
	}
	for _, f := range b.listed("cloud_chats") {
		id, t, err := b.chat(f, &j.warnings)
		if err != nil {
			return err
		}
		project := domain.ValueOr(t.ProjectID, "")
		if project != "" && !projects[project] {
			j.warnings.projectLinksDropped++
			project = ""
		}
		if err := j.toCloud(id, project, &t); err != nil {
			return err
		}
	}
	return nil
}
