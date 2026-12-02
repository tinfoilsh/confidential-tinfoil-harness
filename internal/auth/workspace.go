package auth

import (
	"crypto/sha256"
	"encoding/base32"
	"net/http"
	"regexp"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
)

// WorkspaceHeader names the organization whose Tinfoil Chat workspace a
// signed-in caller acts in. Without it the caller acts in their personal
// workspace.
const WorkspaceHeader = "X-Tinfoil-Workspace"

// workspacePattern is a Clerk organization id as a workspace names it.
var workspacePattern = regexp.MustCompile(`^org_[A-Za-z0-9]{1,60}$`)

var (
	errWorkspaceInvalid   = api.Err(400, "BAD_REQUEST", WorkspaceHeader+" must name one organization")
	errWorkspaceSignedOut = api.Err(400, "BAD_REQUEST", "An organization workspace requires a Clerk session")
)

// requestedWorkspace is the organization a request's workspace header
// names, or "" for the personal workspace.
func requestedWorkspace(header http.Header) (string, error) {
	values := header.Values(WorkspaceHeader)
	switch {
	case len(values) == 0:
		return "", nil
	case len(values) == 1 && workspacePattern.MatchString(values[0]):
		return values[0], nil
	}
	return "", errWorkspaceInvalid
}

// A workspace's chat account id is derived as the control plane derives it,
// in pkg/contract's ChatWorkspaceAccountID: chatWorkspaceAccountPrefix and
// the first chatWorkspaceAccountChars of the lowercase unpadded base32
// SHA-256 of chatWorkspaceAccountContext, the user id and the organization
// id, each after a zero byte.
const (
	chatWorkspaceAccountContext = "tinfoil-chat-workspace-v1"
	chatWorkspaceAccountPrefix  = "ws_"
	chatWorkspaceAccountChars   = 26
)

// ChatWorkspaceAccountID is the chat account that owns the data of userID's
// workspace in orgID, or userID itself for the personal workspace. A Clerk
// user id never begins with chatWorkspaceAccountPrefix, so the two never
// meet.
func ChatWorkspaceAccountID(userID, orgID string) string {
	if orgID == "" {
		return userID
	}
	digest := sha256.Sum256([]byte(chatWorkspaceAccountContext + "\x00" + userID + "\x00" + orgID))
	encoded := strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:]))
	return chatWorkspaceAccountPrefix + encoded[:chatWorkspaceAccountChars]
}
