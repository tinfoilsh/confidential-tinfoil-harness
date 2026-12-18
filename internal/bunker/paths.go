package bunker

import (
	"path"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// ChatsDir holds each chat's directory in a Bunker, named by the chat's id.
const ChatsDir = "/workspace/chats"

// maxPath bounds a file's path within its chat's directory.
const maxPath = 1024

var (
	errChatID = api.Err(400, "BAD_REQUEST", "The chat id is malformed")
	errPath   = api.Err(400, "BAD_REQUEST", "A Bunker file's path must stay within its chat's directory")
)

// CheckChatID refuses an id that is not one a client gives a chat it
// creates, before it names a directory or reaches a command line.
func CheckChatID(chatID string) error {
	if !domain.RowIDPattern.MatchString(chatID) {
		return errChatID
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
