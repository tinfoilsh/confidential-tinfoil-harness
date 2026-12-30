package bunker

import (
	"path"
	"regexp"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// ChatsDir holds each chat's directory in a Bunker, named by the chat's id.
const ChatsDir = "/workspace/chats"

// ProjectInputsDir caches versioned project documents outside any chat
// directory, so chats mount only their own authorized files read-only.
const ProjectInputsDir = "/workspace/project-inputs"

// SandboxProjectDir is where a chat's sandbox mounts its project's read-only
// documents, separate from the chat's writable working directory.
const SandboxProjectDir = "/workspace/project"

const (
	ChatInputsDir     = "/workspace/chat-inputs"
	SandboxUploadsDir = "/workspace/uploads"
)

// ResearchSourcesDir holds each chat's harness-archived research sources
// outside any writable chat directory.
const ResearchSourcesDir = "/workspace/research-sources"

// SandboxSourcesDir is where a chat's sandbox mounts its harness-archived
// research sources read-only when present.
const SandboxSourcesDir = "/workspace/sources"

// maxPath bounds a file's path within its chat's directory.
const maxPath = 1024

var (
	cacheKeyPattern  = regexp.MustCompile(`^[0-9a-f]{32}$`)
	subtaskIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)

	errChatID    = api.Err(400, "BAD_REQUEST", "The chat id is malformed")
	errPath      = api.Err(400, "BAD_REQUEST", "A Bunker file's path must stay within its chat's directory")
	errCacheKey  = api.Err(400, "BAD_REQUEST", "The Bunker project cache key is malformed")
	errSubtaskID = api.Err(400, "BAD_REQUEST", "The Bunker subtask id is malformed")
)

// CheckChatID refuses an id that is not one a client gives a chat it
// creates, before it names a directory or reaches a command line.
func CheckChatID(chatID string) error {
	if !domain.RowIDPattern.MatchString(chatID) {
		return errChatID
	}
	return nil
}

// CheckCacheKey refuses a project or document version key that is not 32
// lowercase hex characters, before it names a cache directory or command arg.
func CheckCacheKey(key string) error {
	if !cacheKeyPattern.MatchString(key) {
		return errCacheKey
	}
	return nil
}

// ChatDir is the directory of a chat's files in its Bunker.
func ChatDir(chatID string) (string, error) {
	if err := CheckChatID(chatID); err != nil {
		return "", err
	}
	return ChatsDir + "/" + chatID, nil
}

// CleanPath is a file's path within its chat's directory, cleaned: it
// refuses an absolute path, one that leaves the directory, one that names
// the directory itself, and one holding a NUL or a backslash, which a
// shell or another client may read otherwise.
func CleanPath(name string) (string, error) {
	if name == "" || len(name) > maxPath || strings.HasPrefix(name, "/") || strings.ContainsAny(name, "\x00\\") {
		return "", errPath
	}
	clean := path.Clean(name)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", errPath
	}
	return clean, nil
}

// cleanPlainName requires a single filename with no directory separator.
func cleanPlainName(name string) (string, error) {
	clean, err := CleanPath(name)
	if err != nil || path.Dir(clean) != "." {
		return "", errPath
	}
	return clean, nil
}

// FilePath is the absolute path of a file within a chat's directory.
func FilePath(chatID, name string) (string, error) {
	dir, err := ChatDir(chatID)
	if err != nil {
		return "", err
	}
	clean, err := CleanPath(name)
	if err != nil {
		return "", err
	}
	return dir + "/" + clean, nil
}

// ProjectInputDir is the cache directory for one project's staged documents.
func ProjectInputDir(projectKey string) (string, error) {
	if err := CheckCacheKey(projectKey); err != nil {
		return "", err
	}
	return ProjectInputsDir + "/" + projectKey, nil
}

// Chat IDs and hashed project keys have disjoint formats. Neither cache
// is nested under the writable tree mounted for a chat.
func InputDir(key string) (string, error) {
	if CheckChatID(key) == nil {
		return ChatInputsDir + "/" + key, nil
	}
	return ProjectInputDir(key)
}

// ProjectVersionDir is the cache directory for one immutable document version.
func ProjectVersionDir(projectKey, versionKey string) (string, error) {
	dir, err := InputDir(projectKey)
	if err != nil {
		return "", err
	}
	if err := CheckCacheKey(versionKey); err != nil {
		return "", err
	}
	return dir + "/" + versionKey, nil
}

// ProjectInputPath is the absolute path of one staged file inside a project
// document version directory.
func ProjectInputPath(projectKey, versionKey, name string) (string, error) {
	dir, err := ProjectVersionDir(projectKey, versionKey)
	if err != nil {
		return "", err
	}
	clean, err := cleanPlainName(name)
	if err != nil {
		return "", err
	}
	return dir + "/" + clean, nil
}

// SandboxProjectPath is the read-only mount path inside a chat's sandbox.
func SandboxProjectPath(name string) (string, error) {
	clean, err := cleanPlainName(name)
	if err != nil {
		return "", err
	}
	return SandboxProjectDir + "/" + clean, nil
}

func (m ReadOnlyMount) Destination(chatID string) (string, error) {
	if CheckCacheKey(m.CacheKey) == nil {
		return SandboxProjectPath(m.MountName)
	}
	if m.CacheKey != chatID || CheckChatID(chatID) != nil {
		return "", errChatID
	}
	name, err := cleanPlainName(m.MountName)
	if err != nil {
		return "", err
	}
	return SandboxUploadsDir + "/" + name, nil
}

// ResearchSourceDir is the host directory of a chat's archived research sources.
func ResearchSourceDir(chatID string) (string, error) {
	if err := CheckChatID(chatID); err != nil {
		return "", err
	}
	return ResearchSourcesDir + "/" + chatID, nil
}

// ResearchSourcePath is the absolute host path of one archived research source.
func ResearchSourcePath(chatID, name string) (string, error) {
	dir, err := ResearchSourceDir(chatID)
	if err != nil {
		return "", err
	}
	clean, err := cleanPlainName(name)
	if err != nil {
		return "", err
	}
	return dir + "/" + clean, nil
}

// SandboxSourcePath is the read-only path inside a chat's sandbox for one
// archived research source.
func SandboxSourcePath(name string) (string, error) {
	clean, err := cleanPlainName(name)
	if err != nil {
		return "", err
	}
	return SandboxSourcesDir + "/" + clean, nil
}

// CheckSubtaskID refuses a subtask identifier that is not a bounded lowercase
// slug before it names a directory or command argument.
func CheckSubtaskID(subtaskID string) error {
	if !subtaskIDPattern.MatchString(subtaskID) {
		return errSubtaskID
	}
	return nil
}

// SubtaskDir is the isolated writable working directory of one parallel
// research subtask inside chatID's directory.
func SubtaskDir(chatID, subtaskID string) (string, error) {
	dir, err := ChatDir(chatID)
	if err != nil {
		return "", err
	}
	if err := CheckSubtaskID(subtaskID); err != nil {
		return "", err
	}
	return dir + "/subtasks/" + subtaskID, nil
}

// SubtaskFilePath is the absolute path of one plain file inside subtaskID's
// directory.
func SubtaskFilePath(chatID, subtaskID, name string) (string, error) {
	dir, err := SubtaskDir(chatID, subtaskID)
	if err != nil {
		return "", err
	}
	clean, err := cleanPlainName(name)
	if err != nil {
		return "", err
	}
	return dir + "/" + clean, nil
}
