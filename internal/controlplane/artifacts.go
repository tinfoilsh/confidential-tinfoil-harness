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

// The control plane keeps each artifact a chat shows beside the chat: an
// id and a digest it can compare, the artifact's sealed card and body,
// and when it was drawn. A chat's write names its artifacts; the
// artifacts it no longer names go, and those it names at a digest the
// control plane does not hold wait to be written. The chat's sealed card,
// what a list shows of it, is kept on the chat. Listing artifacts reads
// none of the chats.

// ArtifactsPath lists the artifacts of a caller's chats.
const ArtifactsPath = "/api/sync/artifacts"

// ChatArtifactsPath is where a chat's artifacts are named without writing
// the chat.
func ChatArtifactsPath(chatID string) string {
	return "/api/sync/blob/chat/" + url.PathEscape(chatID) + "/artifacts"
}

// ArtifactPath is where one artifact of a chat is written and read.
func ArtifactPath(chatID, artifactID string) string {
	return ChatArtifactsPath(chatID) + "/" + url.PathEscape(artifactID)
}

func setArtifactRefs(req *http.Request, refs []string, chatCard []byte) {
	req.Header.Set(HeaderArtifactRefs, strings.Join(refs, ","))
	req.Header.Set(HeaderChatCard, base64.StdEncoding.EncodeToString(chatCard))
}

// ChatArtifactsRequest names the artifacts a chat shows at its revision
// ETag, and the chat's sealed card.
type ChatArtifactsRequest struct {
	Caller   Caller
	ChatID   string
	ETag     string
	KeyIDHex string
	Refs     []string
	ChatCard []byte
}

// SetChatArtifacts names the artifacts a chat shows, as its write would,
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

// PutArtifactRequest writes one artifact of a chat at the digest the
// chat's write named it with.
type PutArtifactRequest struct {
	Caller     Caller
	ChatID     string
	ArtifactID string
	KeyIDHex   string
	Digest     string
	Card       []byte
	Body       []byte
	// DrawnAt is when the artifact was drawn, which orders the list; nil
	// leaves the control plane to use the time of the write.
	DrawnAt *time.Time
}

// PutArtifact writes an artifact the control plane named as pending. One
// its chat no longer names at that digest is a STALE_ARTIFACT error.
func (c *Client) PutArtifact(ctx context.Context, req PutArtifactRequest) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+ArtifactPath(req.ChatID, req.ArtifactID), bytes.NewReader(req.Body))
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

// StoredArtifact is one artifact as the control plane holds it, with its
// chat's project and sealed card.
type StoredArtifact struct {
	Body      []byte
	Card      []byte
	ChatCard  []byte
	KeyID     string
	Digest    string
	DrawnAt   time.Time
	ProjectID *string
}

// GetArtifact reads one written artifact of a caller's chat.
func (c *Client) GetArtifact(ctx context.Context, caller Caller, chatID, artifactID string) (*StoredArtifact, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+ArtifactPath(chatID, artifactID), nil)
	if err != nil {
		return nil, err
	}
	c.addAuth(httpReq, caller)
	resp, err := c.doRequest(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, parseError(resp.StatusCode, body)
	}
	out := &StoredArtifact{Body: body, KeyID: resp.Header.Get(HeaderKeyID), Digest: resp.Header.Get(HeaderArtifactDigest)}
	if out.Card, err = base64.StdEncoding.DecodeString(resp.Header.Get(HeaderArtifactCard)); err != nil {
		return nil, fmt.Errorf("controlplane: decode artifact card: %w", err)
	}
	if out.ChatCard, err = base64.StdEncoding.DecodeString(resp.Header.Get(HeaderChatCard)); err != nil {
		return nil, fmt.Errorf("controlplane: decode chat card: %w", err)
	}
	if out.DrawnAt, err = time.Parse(time.RFC3339Nano, resp.Header.Get(HeaderDrawnAt)); err != nil {
		return nil, fmt.Errorf("controlplane: decode drawn time: %w", err)
	}
	if resp.Header.Get(HeaderProjectIDSet) == "1" {
		if projectID := resp.Header.Get(HeaderProjectID); projectID != "" {
			out.ProjectID = &projectID
		}
	}
	return out, nil
}

// ListedArtifact is one written artifact as a listing names it.
type ListedArtifact struct {
	ChatID  string    `json:"chat_id"`
	ID      string    `json:"id"`
	Digest  string    `json:"digest"`
	KeyID   string    `json:"key_id"`
	DrawnAt time.Time `json:"drawn_at"`
	Card    []byte    `json:"card"`
}

// ListedArtifactChat is a chat of a listing's artifacts: its project and
// its sealed card, which a chat not yet indexed has none of.
type ListedArtifactChat struct {
	ID        string  `json:"id"`
	ProjectID *string `json:"project_id,omitempty"`
	Card      []byte  `json:"card,omitempty"`
}

// ArtifactPage is one page of a caller's artifacts, the last drawn first,
// with their chats, and the chats whose artifacts the control plane does
// not hold at the chat's revision.
type ArtifactPage struct {
	Artifacts  []ListedArtifact     `json:"artifacts"`
	Chats      []ListedArtifactChat `json:"chats"`
	NextCursor string               `json:"next_cursor,omitempty"`
	Unindexed  []string             `json:"unindexed"`
}

// ListArtifacts is one page of a caller's artifacts, or a project's.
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
