package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

const (
	ChatReplyPath         = "/api/sync/chat-reply"
	ChatReplyStart        = "start"
	ChatReplyRenew        = "renew"
	ChatReplyRelease      = "release"
	StatusChatRepliesBusy = "CHAT_REPLIES_BUSY"
	StatusChatTokenRate   = "CHAT_TOKEN_RATE"
)

// ChatReply uses the run's external usage ID. Its private stream ID and
// the client's thread ID stay inside the harness.
func (c *Client) ChatReply(ctx context.Context, caller Caller, token, usageID, action string) error {
	if caller.UserID == "" || token == "" || usageID == "" {
		return errors.New("controlplane: missing chat reply identity")
	}
	body, err := json.Marshal(struct {
		ReplyID string `json:"reply_id"`
		Action  string `json:"action"`
	}{usageID, action})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+ChatReplyPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set(HeaderContentType, "application/json")
	req.Header.Set(HeaderChatToken, token)
	c.addAuth(req, caller.withoutSession())
	resp, err := c.doRequest(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if resp.StatusCode < http.StatusBadRequest {
		return errors.New("controlplane: chat reply lease was not confirmed")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxChatTokenResponseBytes))
	if err != nil {
		return err
	}
	return parseError(resp.StatusCode, raw)
}
