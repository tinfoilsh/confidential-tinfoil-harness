package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
)

const (
	DocumentCardsPath    = "/api/sync/project-document-cards"
	MaxDocumentCards     = 100
	MaxDocumentCardBytes = 4096
)

type DocumentCard struct {
	ID   string `json:"id"`
	ETag string `json:"etag"`
	Card []byte `json:"card"`
}

type DocumentCardsRequest struct {
	ProjectID string         `json:"project_id"`
	Cards     []DocumentCard `json:"cards"`
}

func (c *Client) PutDocumentCards(ctx context.Context, caller Caller, kid string, batch DocumentCardsRequest) error {
	body, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+DocumentCardsPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	c.addAuth(req, caller)
	req.Header.Set(HeaderKeyID, kid)
	req.Header.Set(HeaderContentType, "application/json")
	return c.doJSON(req, nil)
}
