package controlplane

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// The control plane keeps artifacts apart from the chats that drew them.
// Each version of an artifact lives in the chat whose reply drew it: an id,
// the artifact it is a version of, a digest the control plane compares, its
// sealed card and body, and when it was drawn. A chat's write names its
// versions; those it no longer names go, and those it names at a digest the
// control plane does not hold wait to be written. An artifact is its latest
// written version, and is gone once none is left. The chat's sealed card,
// what a list shows of it, is kept on the chat. Listing or opening artifacts
// reads none of the chats.

// ArtifactsPath lists the artifacts of a caller's chats; an artifact's id
// below it names one.
const ArtifactsPath = "/api/sync/artifacts"

// ArtifactPath is where an artifact's latest version is read.
func ArtifactPath(artifactID string) string {
	return ArtifactsPath + "/" + url.PathEscape(artifactID)
}

// ChatArtifactsPath is where a chat's versions are named without writing
// the chat, and read with their artifacts' latest versions.
func ChatArtifactsPath(chatID string) string {
	return "/api/sync/blob/chat/" + url.PathEscape(chatID) + "/artifacts"
}

// ArtifactVersionPath is where one version of a chat is written.
func ArtifactVersionPath(chatID, versionID string) string {
	return ChatArtifactsPath(chatID) + "/" + url.PathEscape(versionID)
}

// ArtifactRef is a version a chat shows, as its write names it.
func ArtifactRef(versionID, artifactID, digest string) string {
	return versionID + ":" + artifactID + ":" + digest
}

func setArtifactRefs(req *http.Request, refs []string, chatCard []byte) {
	req.Header.Set(HeaderArtifactRefs, strings.Join(refs, ","))
	req.Header.Set(HeaderChatCard, base64.StdEncoding.EncodeToString(chatCard))
}

// ChatArtifactsRequest names the versions a chat shows at its revision ETag,
// and the chat's sealed card.
type ChatArtifactsRequest struct {
	Caller   Caller
	ChatID   string
	ETag     string
	KeyIDHex string
	Refs     []string
	ChatCard []byte
}

// SetChatArtifacts names the versions a chat shows, as its write would,
// while the chat is at the revision the request names, and is the ids of
// those still to be written. A chat changed since is a STALE_BLOB error.
func (c *Client) SetChatArtifacts(ctx context.Context, req ChatArtifactsRequest) ([]string, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+ChatArtifactsPath(req.ChatID), nil)
	if err != nil {
		return nil, err
	}
	c.addAuth(httpReq, req.Caller)
	httpReq.Header.Set(HeaderKeyID, req.KeyIDHex)
	httpReq.Header.Set(HeaderIfMatch, req.ETag)
	setArtifactRefs(httpReq, req.Refs, req.ChatCard)
	var out struct {
		PendingArtifacts []string `json:"pending_artifacts"`
	}
	if err := c.doJSON(httpReq, &out); err != nil {
		return nil, err
	}
	return out.PendingArtifacts, nil
}

// PutArtifactRequest writes one version of a chat at the digest the chat's
// write named it with.
type PutArtifactRequest struct {
	Caller    Caller
	ChatID    string
	VersionID string
	KeyIDHex  string
	Digest    string
	Card      []byte
	Body      []byte
	// DrawnAt is when the version was drawn, which orders an artifact's
	// versions and the list; nil leaves the control plane the time of the
	// write.
	DrawnAt *time.Time
}

// PutArtifact writes a version the control plane named as pending. One its
// chat no longer names at that digest is a STALE_ARTIFACT error.
func (c *Client) PutArtifact(ctx context.Context, req PutArtifactRequest) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+ArtifactVersionPath(req.ChatID, req.VersionID), bytes.NewReader(req.Body))
	if err != nil {
		return err
	}
	c.addAuth(httpReq, req.Caller)
	httpReq.Header.Set(HeaderContentType, "application/octet-stream")
	httpReq.Header.Set(HeaderKeyID, req.KeyIDHex)
	httpReq.Header.Set(HeaderArtifactDigest, req.Digest)
	httpReq.Header.Set(HeaderArtifactCard, base64.StdEncoding.EncodeToString(req.Card))
	if req.DrawnAt != nil {
		httpReq.Header.Set(HeaderDrawnAt, req.DrawnAt.UTC().Format(time.RFC3339Nano))
	}
	return c.doJSON(httpReq, nil)
}

// ArtifactVersion is a written version as the control plane lists it: the
// artifact, the chat and id of the version, and its sealed card.
type ArtifactVersion struct {
	ArtifactID string    `json:"artifact_id"`
	ChatID     string    `json:"chat_id"`
	ID         string    `json:"id"`
	Digest     string    `json:"digest"`
	KeyID      string    `json:"key_id"`
	DrawnAt    time.Time `json:"drawn_at"`
	Card       []byte    `json:"card"`
}

// ArtifactChat is the chat of a version: its project and its sealed card,
// which a chat not yet indexed has none of.
type ArtifactChat struct {
	ID        string  `json:"id"`
	ProjectID *string `json:"project_id,omitempty"`
	Card      []byte  `json:"card,omitempty"`
}

// StoredArtifact is an artifact's latest version with its sealed body, and
// the chat it is in.
type StoredArtifact struct {
	ArtifactVersion
	Body []byte       `json:"body"`
	Chat ArtifactChat `json:"chat"`
}

// GetArtifact reads an artifact's latest version. One the caller has no
// written version of is not found.
func (c *Client) GetArtifact(ctx context.Context, caller Caller, artifactID string) (*StoredArtifact, error) {
	var out StoredArtifact
	if err := c.getSyncJSON(ctx, ArtifactPath(artifactID), nil, caller, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ArtifactPage is one page of a caller's artifacts, the last changed first,
// each as its latest version, with those versions' chats, and the chats
// whose versions the control plane does not hold at the chat's revision.
type ArtifactPage struct {
	Artifacts  []ArtifactVersion `json:"artifacts"`
	Chats      []ArtifactChat    `json:"chats"`
	NextCursor string            `json:"next_cursor,omitempty"`
	Unindexed  []string          `json:"unindexed"`
}

// ListArtifacts is one page of a caller's artifacts, or of those with a
// version in a project's chats.
func (c *Client) ListArtifacts(ctx context.Context, caller Caller, projectID, cursor string, limit int) (*ArtifactPage, error) {
	query := url.Values{}
	if projectID != "" {
		query.Set("project_id", projectID)
	}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	var out ArtifactPage
	if err := c.getSyncJSON(ctx, ArtifactsPath, query, caller, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ChatVersion is a version a chat holds and the artifact it is a version
// of, with its sealed card once written.
type ChatVersion struct {
	ID         string `json:"id"`
	ArtifactID string `json:"artifact_id"`
	Card       []byte `json:"card,omitempty"`
}

// ChatArtifacts are a chat's versions, the latest written version of each
// artifact they are versions of, wherever it is, and those versions' chats.
// Indexed is whether the control plane holds the chat's versions at its
// revision.
type ChatArtifacts struct {
	Versions []ChatVersion     `json:"versions"`
	Latest   []ArtifactVersion `json:"latest"`
	Chats    []ArtifactChat    `json:"chats"`
	Indexed  bool              `json:"indexed"`
}

// ChatArtifacts reads a caller's chat's versions and their artifacts.
func (c *Client) ChatArtifacts(ctx context.Context, caller Caller, chatID string) (*ChatArtifacts, error) {
	var out ChatArtifacts
	if err := c.getSyncJSON(ctx, ChatArtifactsPath(chatID), nil, caller, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// doJSON sends a request and decodes its JSON answer into out, or drops
// it when out is nil.
func (c *Client) doJSON(req *http.Request, out any) error {
	resp, err := c.doRequest(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return parseError(resp.StatusCode, body)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("controlplane: decode %s: %w", req.URL.Path, err)
	}
	return nil
}
