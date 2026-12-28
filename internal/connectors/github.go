package connectors

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"slices"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/github"
)

const githubIssuer = "https://github.com/login/oauth"

// GitHub Apps grant permissions at installation. OAuth authorizes the
// individual user, with offline_access requesting a renewable token.
func (c *Client) ConfigureGitHub(id, secret string) {
	endpoint := github.Endpoint
	endpoint.AuthStyle = oauth2.AuthStyleInParams
	c.github = oauth2.Config{
		ClientID: id, ClientSecret: secret, Endpoint: endpoint,
		RedirectURL: c.redirectURL, Scopes: []string{offlineAccess},
	}
}

func (c *Client) GitHubReady() bool {
	return c.github.ClientID != "" && c.github.ClientSecret != ""
}

// Only the fixed GitHub endpoints use the app secret. It never enters
// the pending or saved connector, including when GitHub rotates user tokens.
func (c *Client) githubRegistration(a *domain.ConnectorAuth) bool {
	return a != nil && c.GitHubReady() && a.ClientID == c.github.ClientID &&
		a.Resource == domain.GitHubServer && a.Issuer == githubIssuer &&
		a.AuthorizationEndpoint == c.github.Endpoint.AuthURL && a.TokenEndpoint == c.github.Endpoint.TokenURL
}

func (c *Client) validRegistration(server string, a *domain.ConnectorAuth) bool {
	if server == domain.GitHubServer {
		return c.githubRegistration(a)
	}
	return a == nil || a.Resource != domain.GitHubServer && a.Issuer != githubIssuer
}

// Restrict GitHub to the tools covered by the app's grants. Contents and
// Actions are read-only, while issues and pull requests allow collaboration.
var githubReads = []string{
	"get_me", "search_repositories", "search_code", "get_file_contents", "get_repository_tree",
	"list_branches", "get_commit", "list_commits", "search_commits", "list_tags", "get_tag",
	"list_releases", "get_latest_release", "get_release_by_tag", "list_issues", "search_issues",
	"issue_read", "get_label", "list_pull_requests", "search_pull_requests", "pull_request_read",
	"actions_list", "actions_get", "get_job_logs",
}

var githubWrites = []string{
	"issue_write", "add_issue_comment", "update_issue_comment", "create_pull_request", "update_pull_request",
	"pull_request_review_write", "add_comment_to_pending_review", "add_reply_to_pull_request_comment",
}

// GitHub rejects an entire X-MCP-Tools request if a single tool is
// unavailable. Request toolsets and select supported tools from the reply.
const githubToolsets = "context,repos,git,issues,pull_requests,actions"

type githubTransport struct{ inner http.RoundTripper }

func (g githubTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("X-MCP-Toolsets", githubToolsets)
	return g.inner.RoundTrip(r)
}

func githubTool(tool *mcp.Tool) bool {
	if slices.Contains(githubWrites, tool.Name) {
		if tool.Annotations != nil {
			tool.Annotations.ReadOnlyHint = false
		}
		return true
	}
	return slices.Contains(githubReads, tool.Name)
}

// GitHub revokes one user token through its Apps API instead of RFC 7009.
func (c *Client) revokeGitHub(ctx context.Context, token string) {
	if token == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, revokeTimeout)
	defer cancel()
	body, _ := json.Marshal(map[string]string{"access_token": token})
	endpoint := "https://api.github.com/applications/" + c.github.ClientID + "/token"
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.SetBasicAuth(c.github.ClientID, c.github.ClientSecret)
	req.Header.Set("Content-Type", "application/json")
	if resp, err := c.http.direct.Do(req); err == nil {
		resp.Body.Close()
	}
}
