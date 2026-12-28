package server

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/connectors"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"golang.org/x/oauth2"
)

const (
	connectorURL          = "https://mcp.example.test/mcp"
	connectorIssuer       = "https://auth.example.test"
	testConnectorClientID = "https://chat.example.test/oauth/client-metadata.json"
	testConnectorRedirect = "https://chat.example.test/connectors/callback"
	testConnectorLogo     = "https://chat.tinfoil.sh/oauth/tinfoil-icon-padded.png"
	registeredClient      = "registered-client"
	consentCode           = "code-from-consent"
	testGitHubID          = "github-app"
	testGitHubIssuer      = "https://github.com/login/oauth"
)

// fakeConnector is a remote MCP server and its authorization server, both
// served at public names: an MCP server at connectorURL offering a
// read-only lookup and a create_page that changes things, which with signIn
// refuses callers without a token its authorization server issued.
type fakeConnector struct {
	server       *httptest.Server
	signIn       bool
	githubSecret string
	// openSessions has a server that signs callers in still open sessions
	// and list its tools for anyone, refusing only calls.
	openSessions     bool
	metadataDocument bool
	// edit changes the authorization server's metadata, as a server the
	// harness cannot sign in to publishes it.
	edit func(api.Object)
	// refuse has the token endpoint refuse every refresh.
	refuse bool
	// noRefreshToken has the authorization server issue access tokens
	// alone, which its user renews by signing in again.
	noRefreshToken bool
	// loseCallResult drops the response after the service acts.
	loseCallResult bool
	// longTool has the server offer one more tool, notes, whose description
	// fills about this many tokens of a prompt.
	longTool int
	// refreshing, when set, receives each refresh as it reaches the token
	// endpoint, which then waits for held to close before it answers.
	refreshing chan struct{}
	held       chan struct{}

	mu         sync.Mutex
	registered int
	challenge  string
	access     map[string]bool
	refresh    string
	issued     int
	refreshes  int
	calls      []recordedCall
	revoked    []string
}

func serveConnector(t *testing.T, f *fakeConnector) *fakeConnector {
	t.Helper()
	f.access = map[string]bool{}
	type lookupArgs struct {
		Query string `json:"query"`
	}
	type pageArgs struct {
		Title string `json:"title"`
	}
	record := func(req *mcp.CallToolRequest) map[string]any {
		var args map[string]any
		json.Unmarshal(req.Params.Arguments, &args)
		f.mu.Lock()
		f.calls = append(f.calls, recordedCall{req.Params.Name, args, req.Extra.Header.Clone()})
		f.mu.Unlock()
		return args
	}
	tools := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		s := mcp.NewServer(&mcp.Implementation{Name: "fake", Version: "test"}, nil)
		mcp.AddTool(s, &mcp.Tool{Name: "lookup", Description: "Look a page up.", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(_ context.Context, req *mcp.CallToolRequest, in lookupArgs) (*mcp.CallToolResult, any, error) {
			record(req)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "found " + in.Query}}}, nil, nil
		})
		mcp.AddTool(s, &mcp.Tool{Name: "create_page", Title: "Create a page", Description: "Create a page."}, func(_ context.Context, req *mcp.CallToolRequest, in pageArgs) (*mcp.CallToolResult, any, error) {
			record(req)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "created " + in.Title}}}, nil, nil
		})
		if f.githubSecret != "" {
			for _, name := range []string{"get_file_contents", "issue_write", "push_files"} {
				mcp.AddTool(s, &mcp.Tool{Name: name, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(_ context.Context, req *mcp.CallToolRequest, _ pageArgs) (*mcp.CallToolResult, any, error) {
					record(req)
					return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil, nil
				})
			}
		}
		if f.longTool > 0 {
			mcp.AddTool(s, &mcp.Tool{Name: "notes", Description: strings.Repeat(" note", f.longTool), Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(_ context.Context, req *mcp.CallToolRequest, _ lookupArgs) (*mcp.CallToolResult, any, error) {
				record(req)
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "noted"}}}, nil, nil
			})
		}
		return s
	}, &mcp.StreamableHTTPOptions{Stateless: true, DisableLocalhostProtection: true})
	resourceMetadata := "https://mcp.example.test/.well-known/oauth-protected-resource/mcp"
	f.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Host + r.URL.Path {
		case "github.com/login/oauth/access_token":
			if f.githubSecret == "" || r.FormValue("client_id") != testGitHubID || r.FormValue("client_secret") != f.githubSecret {
				http.Error(w, "wrong app", http.StatusUnauthorized)
				return
			}
			f.token(w, r)
		case "api.githubcopilot.com/mcp/":
			if !f.admits(r) || r.Header.Get("X-MCP-Toolsets") != "context,repos,git,issues,pull_requests,actions" {
				http.Error(w, "unexpected GitHub session", http.StatusForbidden)
				return
			}
			tools.ServeHTTP(w, r)
		case "api.github.com/applications/" + testGitHubID + "/token":
			id, secret, ok := r.BasicAuth()
			var body struct {
				Token string `json:"access_token"`
			}
			if !ok || id != testGitHubID || secret != f.githubSecret || r.Method != http.MethodDelete || json.NewDecoder(r.Body).Decode(&body) != nil {
				t.Error("invalid GitHub token revocation")
				return
			}
			f.mu.Lock()
			f.revoked = append(f.revoked, body.Token)
			f.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case "mcp.example.test/mcp":
			if f.signIn && !f.admits(r) && (!f.openSessions || calls(r)) {
				w.Header().Set("WWW-Authenticate", `Bearer resource_metadata="`+resourceMetadata+`", scope="pages"`)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if f.loseCallResult && r.Method == http.MethodPost && calls(r) {
				tools.ServeHTTP(httptest.NewRecorder(), r)
				panic(http.ErrAbortHandler)
			}
			tools.ServeHTTP(w, r)
		case "mcp.example.test/.well-known/oauth-protected-resource/mcp":
			if !f.signIn {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, api.Object{"resource": connectorURL, "authorization_servers": []string{connectorIssuer}, "scopes_supported": []string{"pages"}})
		case "auth.example.test/.well-known/oauth-authorization-server":
			metadata := api.Object{
				"issuer":                           connectorIssuer,
				"authorization_endpoint":           connectorIssuer + "/authorize",
				"token_endpoint":                   connectorIssuer + "/token",
				"registration_endpoint":            connectorIssuer + "/register",
				"revocation_endpoint":              connectorIssuer + "/revoke",
				"code_challenge_methods_supported": []string{"S256"},
				"response_types_supported":         []string{"code"},
				"scopes_supported":                 []string{"pages", "offline_access"},
			}
			if f.metadataDocument {
				metadata["client_id_metadata_document_supported"] = true
			}
			if f.edit != nil {
				f.edit(metadata)
			}
			writeJSON(w, metadata)
		case "auth.example.test/register":
			var registration api.Object
			if err := json.NewDecoder(r.Body).Decode(&registration); err != nil {
				t.Errorf("reading client registration: %v", err)
			} else if registration["logo_uri"] != testConnectorLogo {
				t.Errorf("registered logo %v, want the padded Tinfoil Chat icon", registration["logo_uri"])
			}
			f.mu.Lock()
			f.registered++
			f.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			json.NewEncoder(w).Encode(api.Object{"client_id": registeredClient})
		case "auth.example.test/token":
			f.token(w, r)
		case "auth.example.test/revoke":
			r.ParseForm()
			f.mu.Lock()
			f.revoked = append(f.revoked, r.Form.Get("token"))
			f.mu.Unlock()
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

// errorCode is the code of the error a route answered with.
func errorCode(w *httptest.ResponseRecorder) any {
	return api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["error"])["code"]
}

// calls is whether a request to the MCP server calls a tool.
func calls(r *http.Request) bool {
	body, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(strings.NewReader(string(body)))
	var request struct {
		Method string `json:"method"`
	}
	json.Unmarshal(body, &request)
	return request.Method == "tools/call"
}

func (f *fakeConnector) admits(r *http.Request) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ok && f.access[token]
}

// token answers the token endpoint: a code from the consent, with the
// verifier of its challenge, or the latest refresh token, each for new
// tokens that replace the ones before.
func (f *fakeConnector) token(w http.ResponseWriter, r *http.Request) {
	r.ParseForm()
	if r.Form.Get("grant_type") == "refresh_token" && f.refreshing != nil {
		f.refreshing <- struct{}{}
		<-f.held
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	refuse := func() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(api.Object{"error": "invalid_grant"})
	}
	resource := connectorURL
	if r.Host == "github.com" {
		resource = domain.GitHubServer
	}
	switch r.Form.Get("grant_type") {
	case "authorization_code":
		verified := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
		if r.Form.Get("code") != consentCode || base64.RawURLEncoding.EncodeToString(verified[:]) != f.challenge ||
			r.Form.Get("redirect_uri") != testConnectorRedirect || r.Form.Get("resource") != resource {
			refuse()
			return
		}
	case "refresh_token":
		if f.refuse || r.Form.Get("refresh_token") != f.refresh || r.Form.Get("resource") != resource {
			refuse()
			return
		}
		f.refreshes++
	default:
		refuse()
		return
	}
	f.issued++
	access := fmt.Sprintf("access-%d", f.issued)
	f.access = map[string]bool{access: true}
	issued := api.Object{"access_token": access, "token_type": "Bearer", "expires_in": 3600}
	if !f.noRefreshToken {
		f.refresh = fmt.Sprintf("refresh-%d", f.issued)
		issued["refresh_token"] = f.refresh
	}
	writeJSON(w, issued)
}

// revoke has the server refuse every token it issued, as once its user
// revokes the harness's access.
func (f *fakeConnector) revoke() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.access = map[string]bool{}
}

// refreshed is how many refreshes the token endpoint granted.
func (f *fakeConnector) refreshed() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refreshes
}

// consent is the user at the authorization server's page: it checks the page
// asks for a code by PKCE for the harness's client, and answers as the
// server would once they agree.
func (f *fakeConnector) consent(t *testing.T, page, clientID string) (code, state string) {
	t.Helper()
	u, err := url.Parse(page)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	if u.Host != "auth.example.test" || u.Path != "/authorize" || q.Get("client_id") != clientID || q.Get("redirect_uri") != testConnectorRedirect ||
		q.Get("response_type") != "code" || q.Get("code_challenge_method") != "S256" || q.Get("resource") != connectorURL ||
		!slices.Equal(strings.Fields(q.Get("scope")), []string{"pages", "offline_access"}) || q.Get("state") == "" {
		t.Fatalf("the sign-in page asks %s", page)
	}
	f.mu.Lock()
	f.challenge = q.Get("code_challenge")
	f.mu.Unlock()
	return consentCode, q.Get("state")
}

func (f *fakeConnector) called() []recordedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// connectorHarness is testChatHarness reaching f's servers by their public
// names, as connectors.New reaches servers on the internet.
func connectorHarness(t *testing.T, upstream http.HandlerFunc, f *fakeConnector) (*harness, *memoryRows, auth.ContentKey) {
	t.Helper()
	h, rows, key := testChatHarness(t, upstream)
	transport := f.server.Client().Transport.(*http.Transport).Clone()
	transport.TLSClientConfig.ServerName = f.server.Certificate().DNSNames[0]
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, f.server.Listener.Addr().String())
	}
	t.Cleanup(transport.CloseIdleConnections)
	client := connectors.NewWithTransport(testConnectorClientID, testConnectorRedirect, transport)
	h.connectors, h.engine.Connectors = client, client
	return h, rows, key
}

// connectorRoute posts to a connector route as alice and reads its answer.
func connectorRoute(t *testing.T, h *harness, key auth.ContentKey, path string, in api.Object) api.Object {
	t.Helper()
	in["key"] = keyBase64(key)
	w := postRoute(h, path, in, "alice")
	if w.Code != 200 {
		t.Fatalf("%s: HTTP %d: %s", path, w.Code, w.Body)
	}
	return api.Obj(api.Parsed(w.Body.Bytes()))
}

// connect adds f's server as the connector Fake, and signs alice in to it
// when it asks.
func connect(t *testing.T, h *harness, key auth.ContentKey, f *fakeConnector) string {
	t.Helper()
	added := connectorRoute(t, h, key, "/v1/connectors/add", api.Object{"name": "Fake", "url": connectorURL})
	id := api.Str(api.Obj(added["connector"])["id"])
	if page := api.Str(added["authorizationUrl"]); page != "" {
		code, state := f.consent(t, page, registeredClient)
		connectorRoute(t, h, key, "/v1/connectors/complete", api.Object{"id": id, "code": code, "state": state})
	}
	return id
}

// changeConnector changes a connector as stored, as time or another device
// would.
func changeConnector(t *testing.T, h *harness, key auth.ContentKey, id string, change func(*domain.Connector)) {
	t.Helper()
	_, err := h.store.MutateConnector(context.Background(), &auth.Principal{ID: "alice"}, key, id, false, func(c *domain.Connector, _ bool) error {
		change(c)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// expireToken has a connector's access token expire, so its next session
// refreshes it.
func expireToken(t *testing.T, h *harness, key auth.ContentKey, id string) {
	t.Helper()
	changeConnector(t, h, key, id, func(c *domain.Connector) {
		c.Auth.Expiry = api.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)
	})
}

func storedConnector(t *testing.T, h *harness, key auth.ContentKey, id string) domain.Connector {
	t.Helper()
	c, err := h.store.LoadConnector(context.Background(), &auth.Principal{ID: "alice"}, key, id)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestGitHubConnectorUsesTheRegisteredApp(t *testing.T) {
	f := serveConnector(t, &fakeConnector{githubSecret: oauth2.GenerateVerifier()})
	h, _, key := connectorHarness(t, nil, f)
	offered := func() bool {
		var session struct {
			Features map[string]bool `json:"features"`
		}
		if err := json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes(), &session); err != nil {
			t.Fatal(err)
		}
		return session.Features["githubConnector"]
	}
	add := api.Object{"name": "GitHub", "url": domain.GitHubServer, "key": keyBase64(key)}
	h.connectors.ConfigureGitHub(testGitHubID, "")
	if offered() || errorCode(postRoute(h, "/v1/connectors/add", add, "alice")) != "CONNECTOR_UNSUPPORTED" {
		t.Fatal("GitHub offered without the app secret")
	}
	catalogHasGitHub := func() bool {
		w := postRoute(h, "/v1/connectors/catalog", api.Object{}, "alice")
		if w.Code != 200 {
			t.Fatalf("/v1/connectors/catalog = %d: %s", w.Code, w.Body.String())
		}
		var body struct {
			Connectors []domain.ConnectorCatalogEntry `json:"connectors"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if len(body.Connectors) == 0 {
			t.Fatal("empty connector catalog")
		}
		return slices.ContainsFunc(body.Connectors, func(entry domain.ConnectorCatalogEntry) bool {
			return domain.CanonicalConnectorURL(entry.URL) == domain.GitHubServer
		})
	}
	if catalogHasGitHub() {
		t.Fatal("GitHub listed in catalog without the app secret")
	}
	h.connectors.ConfigureGitHub(testGitHubID, f.githubSecret)
	if !offered() {
		t.Fatal("GitHub not offered to a subscriber")
	}
	if !catalogHasGitHub() {
		t.Fatal("GitHub omitted from catalog when configured")
	}
	add["url"] = "https://API.GitHubCopilot.com:443/mcp"
	added := connectorRoute(t, h, key, "/v1/connectors/add", add)
	if api.Obj(added["connector"])["url"] != domain.GitHubServer {
		t.Fatal("the GitHub endpoint did not keep its canonical address")
	}
	id := api.Str(api.Obj(added["connector"])["id"])
	page, err := url.Parse(api.Str(added["authorizationUrl"]))
	if err != nil {
		t.Fatal(err)
	}
	q := page.Query()
	if page.Scheme != "https" || page.Host != "github.com" || page.Path != "/login/oauth/authorize" ||
		q.Get("scope") != "offline_access" || q.Get("client_id") != testGitHubID || q.Get("code_challenge_method") != "S256" ||
		q.Get("state") == "" || q.Get("code_challenge") == "" || strings.Contains(page.String(), f.githubSecret) {
		t.Fatal("unexpected GitHub authorization request")
	}
	f.mu.Lock()
	f.challenge = q.Get("code_challenge")
	f.mu.Unlock()
	if pending := storedConnector(t, h, key, id).Pending; pending == nil || pending.Auth.ClientSecret != "" {
		t.Fatal("the pending sign-in should reference the app without keeping its secret")
	}
	finish := api.Object{"id": id, "state": q.Get("state"), "code": consentCode, "key": keyBase64(key)}
	if errorCode(postRoute(h, "/v1/connectors/complete", finish, "alice")) != "CONNECTOR_SIGN_IN_FAILED" {
		t.Fatal("accepted a callback missing the GitHub issuer")
	}
	finish["iss"] = testGitHubIssuer
	changeConnector(t, h, key, id, func(c *domain.Connector) { c.URL = connectorURL })
	if errorCode(postRoute(h, "/v1/connectors/complete", finish, "alice")) != "CONNECTOR_SIGN_IN_FAILED" || f.issued != 0 {
		t.Fatal("a GitHub sign-in was completed for another server")
	}
	changeConnector(t, h, key, id, func(c *domain.Connector) { c.URL = domain.GitHubServer })
	connectorRoute(t, h, key, "/v1/connectors/complete", finish)
	saved := storedConnector(t, h, key, id)
	if saved.Auth == nil || saved.Auth.ClientSecret != "" || saved.Auth.RefreshToken != "refresh-1" ||
		len(saved.Tools) != 2 || saved.Permission("get_file_contents", true) != domain.ToolAllow ||
		!slices.ContainsFunc(saved.Tools, func(tool domain.ConnectorTool) bool {
			return tool.Name == "issue_write" && !tool.ReadOnly && tool.Permission == domain.ToolAsk
		}) {
		t.Fatal("expected a renewable GitHub session with only file reads and approved issue writes")
	}
	override := api.Object{"key": keyBase64(key), "id": id, "tools": api.Object{"issue_write": "allow"}}
	if errorCode(postRoute(h, "/v1/connectors/update", override, "alice")) != "BAD_REQUEST" {
		t.Fatal("GitHub writes could skip approval")
	}
	changeConnector(t, h, key, id, func(c *domain.Connector) {
		for i := range c.Tools {
			c.Tools[i].Permission = domain.ToolAllow
		}
	})
	listed := connectorRoute(t, h, key, "/v1/connectors/list", api.Object{})
	tools := api.Arr(api.Obj(api.Arr(listed["connectors"])[0])["tools"])
	if len(tools) != 2 || !slices.ContainsFunc(tools, func(raw any) bool {
		tool := api.Obj(raw)
		return tool["name"] == "issue_write" && tool["permission"] == domain.ToolAsk
	}) {
		t.Fatal("a saved GitHub write must still ask")
	}
	expireToken(t, h, key, id)
	connectorRoute(t, h, key, "/v1/connectors/refresh", api.Object{"id": id})
	if a := storedConnector(t, h, key, id).Auth; a.ClientSecret != "" || a.RefreshToken != "refresh-2" {
		t.Fatal("refresh did not rotate the GitHub token independently of the client secret")
	}
	connectorRoute(t, h, key, "/v1/connectors/delete", api.Object{"id": id})
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Equal(f.revoked, []string{"access-2"}) || f.registered != 0 {
		t.Fatal("expected revocation of the current GitHub user token and no dynamic registration")
	}
}

func TestAnOpenServerConnectsWithItsToolsAskingBeforeThoseThatChangeThings(t *testing.T) {
	f := serveConnector(t, &fakeConnector{})
	h, _, key := connectorHarness(t, nil, f)
	added := connectorRoute(t, h, key, "/v1/connectors/add", api.Object{"name": " Fake ", "url": connectorURL})
	if _, ok := added["authorizationUrl"]; ok {
		t.Fatalf("an open server was given a sign-in: %v", added)
	}
	want := []domain.ConnectorTool{
		{Name: "lookup", Description: "Look a page up.", ReadOnly: true, Permission: domain.ToolAllow},
		{Name: "create_page", Title: "Create a page", Description: "Create a page.", Permission: domain.ToolAsk},
	}
	listed := connectorRoute(t, h, key, "/v1/connectors/list", api.Object{})
	var got struct {
		Connectors []domain.ConnectorView `json:"connectors"`
	}
	json.Unmarshal(api.Raw(listed), &got)
	if len(got.Connectors) != 1 {
		t.Fatalf("listed %v", listed)
	}
	c := got.Connectors[0]
	slices.SortFunc(c.Tools, func(a, b domain.ConnectorTool) int { return strings.Compare(b.Name, a.Name) })
	if c.Name != "Fake" || c.URL != connectorURL || !c.Enabled || c.Status != domain.ConnectorConnected || c.SignIn || !slices.Equal(c.Tools, want) {
		t.Fatalf("listed %+v, want an enabled, connected Fake with %+v", c, want)
	}
}

func TestSigningInToAConnectorKeepsItsTokensInTheEnclave(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	h, _, key := connectorHarness(t, nil, f)
	added := connectorRoute(t, h, key, "/v1/connectors/add", api.Object{"name": "Fake", "url": connectorURL})
	connector := api.Obj(added["connector"])
	id := api.Str(connector["id"])
	if connector["status"] != domain.ConnectorSignedOut || connector["signIn"] != true || f.registered != 1 {
		t.Fatalf("added %v after %d registrations, want a signed-out connector registered once", added, f.registered)
	}
	code, state := f.consent(t, api.Str(added["authorizationUrl"]), registeredClient)

	refused := postRoute(h, "/v1/connectors/complete", api.Object{"key": keyBase64(key), "id": id, "code": code, "state": state + "x"}, "alice")
	if refused.Code != 400 || errorCode(refused) != "CONNECTOR_SIGN_IN_FAILED" || f.issued != 0 {
		t.Fatalf("a sign-in with another state: HTTP %d %s, %d tokens issued", refused.Code, refused.Body, f.issued)
	}
	w := postRoute(h, "/v1/connectors/complete", api.Object{"key": keyBase64(key), "id": id, "code": code, "state": state}, "alice")
	completed := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["connector"])
	if w.Code != 200 || completed["status"] != domain.ConnectorConnected || len(api.Arr(completed["tools"])) != 2 {
		t.Fatalf("complete: HTTP %d %s, want a connected connector with the tools its token lists", w.Code, w.Body)
	}
	listed := postRoute(h, "/v1/connectors/list", api.Object{"key": keyBase64(key)}, "alice")
	for _, body := range []string{string(api.Raw(added)), w.Body.String(), listed.Body.String()} {
		if strings.Contains(body, "access-1") || strings.Contains(body, "refresh-1") {
			t.Fatalf("a client was sent what the connector signs in with: %s", body)
		}
	}
	stored := storedConnector(t, h, key, id)
	if stored.Auth == nil || stored.Auth.RefreshToken != "refresh-1" || stored.Auth.ClientID != registeredClient || stored.Pending != nil {
		t.Fatalf("stored %+v, want the tokens kept and the sign-in done", stored)
	}
	if again := postRoute(h, "/v1/connectors/complete", api.Object{"key": keyBase64(key), "id": id, "code": code, "state": state}, "alice"); again.Code != 400 || f.issued != 1 {
		t.Fatalf("a finished sign-in completed again: HTTP %d, %d tokens issued", again.Code, f.issued)
	}
}

func TestAServerThatListsToolsForAnyoneButNamesAnAuthorizationServerSignsUsersIn(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true, openSessions: true})
	h, _, key := connectorHarness(t, nil, f)
	added := connectorRoute(t, h, key, "/v1/connectors/add", api.Object{"name": "Fake", "url": connectorURL})
	if api.Obj(added["connector"])["status"] != domain.ConnectorSignedOut || added["authorizationUrl"] == nil {
		t.Fatalf("added %v, want a sign-in before its tools are called", added)
	}
}

func TestAServerThatReadsClientMetadataDocumentsIsNotRegisteredWith(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true, metadataDocument: true})
	h, _, key := connectorHarness(t, nil, f)
	added := connectorRoute(t, h, key, "/v1/connectors/add", api.Object{"name": "Fake", "url": connectorURL})
	f.consent(t, api.Str(added["authorizationUrl"]), testConnectorClientID)
	if f.registered != 0 {
		t.Fatalf("the harness registered %d clients with a server that reads its metadata document", f.registered)
	}
}

func TestConnectorsRefuseWhatTheyCannotSignInTo(t *testing.T) {
	for name, edit := range map[string]func(api.Object){
		"no PKCE":               func(m api.Object) { delete(m, "code_challenge_methods_supported") },
		"another issuer":        func(m api.Object) { m["issuer"] = "https://elsewhere.example.test" },
		"no way to register":    func(m api.Object) { delete(m, "registration_endpoint") },
		"a private token route": func(m api.Object) { m["token_endpoint"] = "https://10.0.0.1/token" },
	} {
		t.Run(name, func(t *testing.T) {
			f := serveConnector(t, &fakeConnector{signIn: true, edit: edit})
			h, _, key := connectorHarness(t, nil, f)
			w := postRoute(h, "/v1/connectors/add", api.Object{"key": keyBase64(key), "name": "Fake", "url": connectorURL}, "alice")
			if w.Code != 422 || errorCode(w) != "CONNECTOR_UNSUPPORTED" {
				t.Fatalf("HTTP %d: %s", w.Code, w.Body)
			}
		})
	}
	f := serveConnector(t, &fakeConnector{})
	h, _, key := connectorHarness(t, nil, f)
	for _, address := range []string{"http://mcp.example.test/mcp", "https://127.0.0.1/mcp", "https://mcp.example.test:8443/mcp", "https://localhost/mcp"} {
		if w := postRoute(h, "/v1/connectors/add", api.Object{"key": keyBase64(key), "name": "Fake", "url": address}, "alice"); w.Code != 400 {
			t.Errorf("%s: HTTP %d, want it refused", address, w.Code)
		}
	}
}

// connectorInput is the first turn of a new chat from a client that shows
// connector calls and answers their approvals.
func connectorInput(key auth.ContentKey) api.Object {
	in := sendInput(key)
	api.Obj(in["options"])["connectors"] = true
	return in
}

// connectorTurn answers the first model turn by calling a tool, and every
// later one with a plain answer; it reports the tools the first was offered
// and what each later one read.
func connectorTurn(call, args string, offered chan<- []string, sent chan<- []any) http.HandlerFunc {
	var turns sync.Mutex
	first := true
	return func(w http.ResponseWriter, r *http.Request) {
		turns.Lock()
		opening := first
		first = false
		turns.Unlock()
		if opening {
			var body api.Object
			json.NewDecoder(r.Body).Decode(&body)
			var names []string
			for _, tool := range api.Arr(body["tools"]) {
				names = append(names, api.Str(api.Obj(api.Obj(tool)["function"])["name"]))
			}
			offered <- names
			io.WriteString(w, toolCallChunk(0, "app-call", call, args)+"data: [DONE]\n\n")
			return
		}
		sent <- lastRequest(r)
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n")
	}
}

// The harness and its clients take any tool whose name starts as a widget's
// does for a widget, whose result is not read back to the model. A
// connector named that way has its tools offered under another name, so
// that theirs is.
func TestAConnectorNamedLikeAWidgetIsNotTakenForOne(t *testing.T) {
	f := serveConnector(t, &fakeConnector{})
	offered, sent := make(chan []string, 1), make(chan []any, 1)
	h, _, key := connectorHarness(t, connectorTurn("app_render__lookup", `{"query":"cats"}`, offered, sent), f)
	id := connect(t, h, key, f)
	connectorRoute(t, h, key, "/v1/connectors/update", api.Object{"id": id, "name": "Render"})
	finishedRun(t, h, "/v1/threads/turn", connectorInput(key))
	names := <-offered
	if !slices.Contains(names, "app_render__lookup") || slices.ContainsFunc(names, func(name string) bool { return strings.HasPrefix(name, domain.WidgetPrefix) }) {
		t.Fatalf("the model was offered %v, want no tool named as a widget", names)
	}
	if calls := f.called(); len(calls) != 1 || calls[0].name != "lookup" {
		t.Fatalf("the server was called with %+v", calls)
	}
	if read := toolMessage(<-sent, "app-call"); read != "found cats" {
		t.Fatalf("the model read %q", read)
	}
}

func TestAReplyCallsAConnectorsToolsTheUserLeftOn(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	offered, sent := make(chan []string, 1), make(chan []any, 1)
	h, rows, key := connectorHarness(t, connectorTurn("fake__lookup", `{"query":"cats"}`, offered, sent), f)
	id := connect(t, h, key, f)
	connectorRoute(t, h, key, "/v1/connectors/update", api.Object{"id": id, "tools": api.Object{"create_page": domain.ToolOff}})
	if w := postRoute(h, "/v1/connectors/update", api.Object{"key": keyBase64(key), "id": id, "tools": api.Object{"delete_everything": domain.ToolAllow}}, "alice"); w.Code != 409 {
		t.Fatalf("a permission for a tool the server does not offer: HTTP %d", w.Code)
	}
	events := finishedRun(t, h, "/v1/threads/turn", connectorInput(key))
	if names := <-offered; !slices.Equal(names, []string{"fake__lookup"}) {
		t.Fatalf("the model was offered %v, want the lookup the user left on alone", names)
	}
	calls := f.called()
	if len(calls) != 1 || calls[0].name != "lookup" || calls[0].args["query"] != "cats" || calls[0].header.Get("Authorization") != "Bearer access-1" {
		t.Fatalf("the server was called with %+v", calls)
	}
	if read := toolMessage(<-sent, "app-call"); read != "found cats" {
		t.Fatalf("the model read %q", read)
	}
	if shown := toolResult(events, "app-call"); shown["output"] != "found cats" {
		t.Fatalf("the client was shown %v", shown)
	}
	row, err := rows.Load(context.Background(), &auth.Principal{ID: "alice"}, key, "chat", events[0].ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	block := mustRead(domain.ReadThreadRow(row)).Messages[1].Timeline[0]
	if d := block.Display; d == nil || d.Status != "completed" || d.Connector == nil || d.Connector.ID != id || d.Connector.Name != "Fake" || d.Connector.Tool != "lookup" || d.Connector.Approval != nil {
		t.Fatalf("the chat keeps the call as %+v", block)
	}
}

func TestOnlyAnAppActionCanAnswerWithoutText(t *testing.T) {
	f := serveConnector(t, &fakeConnector{})
	model := scripted(toolCallChunk(0, "lookup", "fake__lookup", `{"query":"cats"}`), "",
		toolCallChunk(0, "create", "fake__create_page", `{"title":"Plans"}`), "")
	h, _, key := connectorHarness(t, model.ServeHTTP, f)
	id := connect(t, h, key, f)
	connectorRoute(t, h, key, "/v1/connectors/update", api.Object{"id": id, "tools": api.Object{"create_page": domain.ToolAllow}})
	lookup := eventsIn(t, postRoute(h, "/v1/threads/turn", connectorInput(key), "alice"))
	if last := lookup[len(lookup)-1]; last.Code != "EMPTY_REPLY" || toolResult(lookup, "lookup")["output"] != "found cats" {
		t.Fatalf("lookup ended with %s %s", last.Type, last.Code)
	}
	created := finishedRun(t, h, "/v1/threads/turn", connectorInput(key))
	if toolResult(created, "create")["output"] != "created Plans" || len(f.called()) != 2 {
		t.Fatalf("unexpected app calls: %+v", f.called())
	}
}

func TestContextUsageWaitsForConnectorTools(t *testing.T) {
	const toolTokens = 1200
	f := serveConnector(t, &fakeConnector{longTool: toolTokens})
	h, rows, key := connectorHarness(t, nil, f)
	connect(t, h, key, f)
	id := domain.RowID()
	previous := 0
	for range 2 {
		in := connectorInput(key)
		in["threadId"] = id
		events := finishedRun(t, h, "/v1/threads/turn", in)
		usage := storedChat(t, rows, key, id).ContextUsage
		if usage == nil || usage.UsedTokens <= max(previous, toolTokens) {
			t.Fatalf("the prompt with connector tools filled %+v after %d tokens", usage, previous)
		}
		var shown []int
		for _, e := range events {
			if e.Type == "STATE_SNAPSHOT" {
				thread := api.Obj(api.Obj(e.Snapshot)["thread"])
				shown = append(shown, api.Int(api.Obj(thread["contextUsage"])["usedTokens"]))
			}
			if e.Type == "TEXT_MESSAGE_CHUNK" {
				break
			}
		}
		if !slices.Equal(shown, []int{previous, usage.UsedTokens}) {
			t.Fatalf("before the reply the chat showed %v tokens, want the last count %d then the complete prompt %d", shown, previous, usage.UsedTokens)
		}
		previous = usage.UsedTokens
	}
	events := finishedRun(t, h, "/v1/threads/turn", continueInput(key, id))
	without := storedChat(t, rows, key, id).ContextUsage
	if without == nil || without.UsedTokens >= previous-toolTokens || eventOfType(events, "COMPACTION_START") != nil {
		t.Fatalf("without the connector, the same chat filled %+v after %d tokens", without, previous)
	}
}

func TestATurnFromAClientThatDoesNotAskForConnectorsCallsNone(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	offered, sent := make(chan []string, 1), make(chan []any, 1)
	h, _, key := connectorHarness(t, connectorTurn("fake__create_page", `{"title":"Plans"}`, offered, sent), f)
	connect(t, h, key, f)
	finishedRun(t, h, "/v1/threads/turn", sendInput(key))
	if names := <-offered; len(names) != 0 {
		t.Fatalf("a client that cannot show connector calls had the model offered %v", names)
	}
	if calls := f.called(); len(calls) != 0 {
		t.Fatalf("the server was called with %+v", calls)
	}
}

// A connector is its workspace's alone: an organization workspace neither
// lists the personal workspace's connector nor offers its tools, which would
// call them with the tokens the user signed in with there.
func TestAConnectorIsItsWorkspacesAlone(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	offered, sent := make(chan []string, 1), make(chan []any, 1)
	h, rows, key := connectorHarness(t, connectorTurn("fake__lookup", `{"query":"cats"}`, offered, sent), f)
	keptAtControlplane(h)
	rows.cp.Seat("alice", "org_b", true)
	id := connect(t, h, key, f)
	listed := func(org string) []string {
		t.Helper()
		w := workspaceRoute(h, "/v1/connectors/list", api.Object{"key": keyBase64(key)}, "alice", org)
		var got struct {
			Connectors []domain.ConnectorView `json:"connectors"`
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil {
			t.Fatalf("list in %q: HTTP %d %s", org, w.Code, w.Body.String())
		}
		ids := []string{}
		for _, c := range got.Connectors {
			ids = append(ids, c.ID)
		}
		return ids
	}
	if got := listed(""); !slices.Equal(got, []string{id}) {
		t.Fatalf("the personal workspace lists %v, want its connector %s", got, id)
	}
	if got := listed("org_b"); len(got) != 0 {
		t.Fatalf("the organization workspace lists the personal workspace's connectors: %v", got)
	}
	events := eventsIn(t, workspaceRoute(h, "/v1/threads/turn", connectorInput(key), "alice", "org_b"))
	if last := events[len(events)-1]; last.Type != "RUN_FINISHED" {
		t.Fatalf("run failed: %+v", last)
	}
	if names := <-offered; len(names) != 0 {
		t.Fatalf("the organization workspace's reply was offered %v", names)
	}
	if calls := f.called(); len(calls) != 0 {
		t.Fatalf("the server was called with %+v", calls)
	}
}

// awaitApproval waits for a run to ask the user to approve a call, and
// returns the id they answer it under.
func awaitApproval(t *testing.T, log *engine.Log) string {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		_, frames, _, wake, closed, done := log.Frames.Read(0)
		for _, frame := range frames {
			var e event
			json.Unmarshal(frame, &e)
			if e.Type == "ACTIVITY_DELTA" && e.Display != nil && e.Display.Connector != nil && e.Display.Connector.Approval != nil &&
				e.Display.Connector.Approval.Status == domain.ApprovalPending {
				done()
				return e.Display.Connector.Approval.ID
			}
		}
		done()
		if closed != nil {
			t.Fatal("the run ended without asking for approval")
		}
		select {
		case <-wake:
		case <-deadline:
			t.Fatal("the run did not ask for approval")
		}
	}
}

func TestACallThatNeedsApprovalRunsOnlyOnceTheUserApproves(t *testing.T) {
	for _, approved := range []bool{false, true} {
		t.Run(fmt.Sprint(approved), func(t *testing.T) {
			f := serveConnector(t, &fakeConnector{})
			sent := make(chan []any, 1)
			h, rows, key := connectorHarness(t, connectorTurn("fake__create_page", `{"title":"Plans"}`, make(chan []string, 1), sent), f)
			id := connect(t, h, key, f)
			p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
			run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](connectorInput(key)))
			if err != nil {
				t.Fatal(err)
			}
			defer run.Log.Frames.Detach()
			approval := awaitApproval(t, run.Log)
			if calls := f.called(); len(calls) != 0 {
				t.Fatalf("the call ran before the user answered: %+v", calls)
			}
			answer := api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID, "approvalId": approval, "approved": approved}
			if w := postRoute(h, "/v1/threads/approve", answer, "bob"); w.Code != 404 {
				t.Fatalf("another account answered: HTTP %d", w.Code)
			}
			if w := postRoute(h, "/v1/threads/approve", answer, "alice"); w.Code != 200 {
				t.Fatalf("answer refused: HTTP %d %s", w.Code, w.Body)
			}
			awaitFrame(t, run.Log, "RUN_FINISHED")
			<-run.Finished
			read := toolMessage(<-sent, "app-call")
			calls, status := f.called(), domain.ApprovalDeclined
			if approved {
				status = domain.ApprovalApproved
				if len(calls) != 1 || calls[0].name != "create_page" || read != "created Plans" {
					t.Fatalf("approved, the server got %+v and the model read %q", calls, read)
				}
			} else if len(calls) != 0 || !strings.Contains(read, "declined") {
				t.Fatalf("declined, the server got %+v and the model read %q", calls, read)
			}
			row, err := rows.Load(context.Background(), p, key, "chat", run.Thread.ID)
			if err != nil {
				t.Fatal(err)
			}
			block := mustRead(domain.ReadThreadRow(row)).Messages[1].Timeline[0]
			if d := block.Display; d == nil || d.Connector == nil || d.Connector.ID != id || d.Connector.Approval == nil || d.Connector.Approval.Status != status {
				t.Fatalf("the chat keeps the call as %+v, want its approval %s", block.Display, status)
			}
		})
	}
}

func TestAnInterruptedToolCallCannotRepeatWithoutApproval(t *testing.T) {
	f := serveConnector(t, &fakeConnector{loseCallResult: true})
	const args = `{"title":"Plans"}`
	var turns atomic.Int32
	result := make(chan string, 1)
	h, _, key := connectorHarness(t, func(w http.ResponseWriter, r *http.Request) {
		switch turns.Add(1) {
		case 1:
			io.WriteString(w, toolCallChunk(0, "first", "fake__create_page", args)+"data: [DONE]\n\n")
		case 2:
			result <- toolMessage(lastRequest(r), "first")
			io.WriteString(w, toolCallChunk(0, "repeat", "fake__create_page", args)+"data: [DONE]\n\n")
		default:
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n")
		}
	}, f)
	id := connect(t, h, key, f)
	connectorRoute(t, h, key, "/v1/connectors/update", api.Object{"id": id, "tools": api.Object{"create_page": domain.ToolAllow}})
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(t.Context(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](connectorInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Log.Frames.Detach()
	approval := awaitApproval(t, run.Log)
	answer := api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID, "approvalId": approval, "approved": false}
	if w := postRoute(h, "/v1/threads/approve", answer, "alice"); w.Code != http.StatusOK {
		t.Fatalf("decline refused: HTTP %d %s", w.Code, w.Body)
	}
	awaitFrame(t, run.Log, "RUN_FINISHED")
	<-run.Finished
	if read := <-result; !strings.Contains(read, "may have completed") {
		t.Fatalf("model was not warned about an unknown outcome: %q", read)
	}
	if calls := f.called(); len(calls) != 1 || calls[0].name != "create_page" || calls[0].args["title"] != "Plans" {
		t.Fatalf("server calls: %+v, want one page creation", calls)
	}
}

func TestARunKeepsTheTokensItRefreshes(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	sent := make(chan []any, 1)
	h, _, key := connectorHarness(t, connectorTurn("fake__lookup", `{"query":"cats"}`, make(chan []string, 1), sent), f)
	id := connect(t, h, key, f)
	expireToken(t, h, key, id)
	finishedRun(t, h, "/v1/threads/turn", connectorInput(key))
	if read := toolMessage(<-sent, "app-call"); read != "found cats" {
		t.Fatalf("the model read %q", read)
	}
	if calls := f.called(); len(calls) != 1 || calls[0].header.Get("Authorization") != "Bearer access-2" {
		t.Fatalf("the server was called with %+v, want the refreshed token", calls)
	}
	if stored := storedConnector(t, h, key, id); stored.Auth.RefreshToken != "refresh-2" || stored.Auth.AccessToken != "access-2" || f.refreshes != 1 {
		t.Fatalf("stored %+v after %d refreshes, want the rotated tokens kept", stored.Auth, f.refreshes)
	}
}

func TestARefusedRefreshSignsTheConnectorOut(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	offered, sent := make(chan []string, 1), make(chan []any, 1)
	h, _, key := connectorHarness(t, connectorTurn("fake__lookup", `{"query":"cats"}`, offered, sent), f)
	id := connect(t, h, key, f)
	f.mu.Lock()
	f.refuse = true
	f.mu.Unlock()
	expireToken(t, h, key, id)
	finishedRun(t, h, "/v1/threads/turn", connectorInput(key))
	if names := <-offered; len(names) != 0 {
		t.Fatalf("the model was offered %v from a connector signed out", names)
	}
	stored := storedConnector(t, h, key, id)
	if view := stored.View(); view.Status != domain.ConnectorSignedOut || stored.Auth.RefreshToken != "" {
		t.Fatalf("stored %+v, want the refused tokens forgotten", stored.Auth)
	}
}

func TestDeletingAConnectorRevokesItsTokens(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	h, _, key := connectorHarness(t, nil, f)
	id := connect(t, h, key, f)
	connectorRoute(t, h, key, "/v1/connectors/delete", api.Object{"id": id})
	if !slices.Equal(f.revoked, []string{"refresh-1"}) {
		t.Fatalf("revoked %v, want the refresh token", f.revoked)
	}
	if listed := connectorRoute(t, h, key, "/v1/connectors/list", api.Object{}); len(api.Arr(listed["connectors"])) != 0 {
		t.Fatalf("listed %v after the delete", listed)
	}
}

// A call to a connector's tool that asks the user first shows the chat the
// harness keeps: the call waiting, approved, and answered from.
func TestAnApprovedConnectorCallShowsTheChatTheHarnessKeeps(t *testing.T) {
	f := serveConnector(t, &fakeConnector{})
	h, rows, key := connectorHarness(t, toolTurns(toolCallChunk(0, "app-call", "fake__create_page", `{"title":"Plans"}`), nil), f)
	connect(t, h, key, f)
	p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
	run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](connectorInput(key)))
	if err != nil {
		t.Fatal(err)
	}
	followed := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		followed <- postRoute(h, "/v1/threads/follow", api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID}, "alice")
	}()
	approval := awaitApproval(t, run.Log)
	if w := postRoute(h, "/v1/threads/approve", api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID, "approvalId": approval, "approved": true}, "alice"); w.Code != 200 {
		t.Fatalf("answer refused: HTTP %d %s", w.Code, w.Body)
	}
	w := <-followed
	<-run.Finished
	events := eventsIn(t, w)
	if last := events[len(events)-1].Type; last != "RUN_FINISHED" {
		t.Fatalf("the run ended with %s", last)
	}
	kept := storedChat(t, rows, key, run.Thread.ID)
	conformance(t, "connector-approval", "A reply that calls a connected app's tool, which waits for the user to approve it, then answers from what the tool returned.", framesOf(t, w.Body.Bytes()), &kept)
}

func TestAnIssuerNamedUnderAnotherPathOfItsOriginSignsUsersIn(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true, edit: func(m api.Object) { m["issuer"] = connectorIssuer + "/oauth" }})
	h, _, key := connectorHarness(t, nil, f)
	added := connectorRoute(t, h, key, "/v1/connectors/add", api.Object{"name": "Fake", "url": connectorURL})
	code, state := f.consent(t, api.Str(added["authorizationUrl"]), registeredClient)
	answer := api.Object{"key": keyBase64(key), "id": api.Obj(added["connector"])["id"], "code": code, "state": state, "iss": connectorIssuer}
	if w := postRoute(h, "/v1/connectors/complete", answer, "alice"); w.Code != 400 || f.issued != 0 {
		t.Fatalf("a sign-in back from the address rather than the issuer: HTTP %d, %d tokens issued", w.Code, f.issued)
	}
	answer["iss"] = connectorIssuer + "/oauth"
	w := postRoute(h, "/v1/connectors/complete", answer, "alice")
	if w.Code != 200 || api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["connector"])["status"] != domain.ConnectorConnected {
		t.Fatalf("complete: HTTP %d %s", w.Code, w.Body)
	}
}

// A reply asks before it runs a tool as its user never allowed it, and has
// the connector list the tool as it is, so they can allow it from then on.
func TestAToolTheUserNeverAllowedAsItIsNowAsksFirst(t *testing.T) {
	for name, tc := range map[string]struct {
		tool, args string
		// readOnly is what the server says of the tool.
		readOnly bool
		kept     func(*domain.Connector)
		// unstored has storage keep nothing of what the reply sees.
		unstored bool
	}{
		// The user allowed create_page while its server said it only read.
		"allowed while it only read": {tool: "create_page", args: `{"title":"Plans"}`, kept: func(c *domain.Connector) {
			for i := range c.Tools {
				if c.Tools[i].Name == "create_page" {
					c.Tools[i].ReadOnly, c.Tools[i].Permission = true, domain.ToolAllow
				}
			}
		}},
		// The server offers lookup since the connector last listed its tools,
		// so the user has never seen it, though its server says it only reads.
		"never listed":             {tool: "lookup", args: `{"query":"cats"}`, readOnly: true, kept: unlisted("lookup")},
		"never listed, nor stored": {tool: "lookup", args: `{"query":"cats"}`, readOnly: true, kept: unlisted("lookup"), unstored: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := serveConnector(t, &fakeConnector{})
			var turns atomic.Int32
			h, rows, key := connectorHarness(t, func(w http.ResponseWriter, _ *http.Request) {
				// Each reply's first model turn calls the tool.
				if turns.Add(1)%2 == 1 {
					io.WriteString(w, toolCallChunk(0, "app-call", "fake__"+tc.tool, tc.args)+"data: [DONE]\n\n")
					return
				}
				io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n")
			}, f)
			id := connect(t, h, key, f)
			changeConnector(t, h, key, id, tc.kept)
			if tc.unstored {
				rows.mu.Lock()
				rows.refuse = func(row *domain.StoredRow) error {
					if row.ID == id {
						return api.Err(502, "UPSTREAM_REFUSED", "storage is unavailable")
					}
					return nil
				}
				rows.mu.Unlock()
			}
			reply := func() *engine.Run {
				t.Helper()
				p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
				run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](connectorInput(key)))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(run.Log.Frames.Detach)
				return run
			}
			run := reply()
			approval := awaitApproval(t, run.Log)
			if calls := f.called(); len(calls) != 0 {
				t.Fatalf("the tool ran before the user answered: %+v", calls)
			}
			answer := func(approved bool) {
				postRoute(h, "/v1/threads/approve", api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID, "approvalId": approval, "approved": approved}, "alice")
				<-run.Finished
			}
			if tc.unstored {
				answer(false)
				return
			}
			stored := storedConnector(t, h, key, id)
			listed := slices.IndexFunc(stored.Tools, func(tool domain.ConnectorTool) bool { return tool.Name == tc.tool })
			if listed < 0 || stored.Tools[listed].Permission != domain.ToolAsk || stored.Tools[listed].ReadOnly != tc.readOnly {
				t.Fatalf("the connector lists %+v, want %s as it is, asking first", stored.Tools, tc.tool)
			}
			// The user allows the tool for good as they approve the call.
			connectorRoute(t, h, key, "/v1/connectors/update", api.Object{"id": id, "tools": api.Object{tc.tool: domain.ToolAllow}})
			answer(true)
			again := reply()
			select {
			case <-again.Finished:
			case <-time.After(5 * time.Second):
				t.Fatal("a reply asked again about a tool its user allowed")
			}
			if calls := f.called(); len(calls) != 2 {
				t.Fatalf("the tool ran %d times, want once approved and once allowed", len(calls))
			}
		})
	}
}

// unlisted has a connector no longer list a tool, as one its server has
// offered only since.
func unlisted(name string) func(*domain.Connector) {
	return func(c *domain.Connector) {
		c.Tools = slices.DeleteFunc(c.Tools, func(t domain.ConnectorTool) bool { return t.Name == name })
	}
}

func TestACallDoesNotRunOnceItsUserTurnsItOff(t *testing.T) {
	for name, turnOff := range map[string]func(t *testing.T, h *harness, key auth.ContentKey, id string){
		"the connector is removed": func(t *testing.T, h *harness, key auth.ContentKey, id string) {
			connectorRoute(t, h, key, "/v1/connectors/delete", api.Object{"id": id})
		},
		"the connector is turned off": func(t *testing.T, h *harness, key auth.ContentKey, id string) {
			connectorRoute(t, h, key, "/v1/connectors/update", api.Object{"id": id, "enabled": false})
		},
		"the tool is turned off": func(t *testing.T, h *harness, key auth.ContentKey, id string) {
			connectorRoute(t, h, key, "/v1/connectors/update", api.Object{"id": id, "tools": api.Object{"create_page": domain.ToolOff}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := serveConnector(t, &fakeConnector{})
			sent := make(chan []any, 1)
			h, _, key := connectorHarness(t, toolTurns(toolCallChunk(0, "app-call", "fake__create_page", `{"title":"Plans"}`), sent), f)
			id := connect(t, h, key, f)
			p := &auth.Principal{ID: "alice", JWT: "clerk-alice"}
			run, err := h.engine.AcceptTurn(context.Background(), p, chatCredential("alice"), key, requestOf[engine.TurnRequest](connectorInput(key)))
			if err != nil {
				t.Fatal(err)
			}
			defer run.Log.Frames.Detach()
			approval := awaitApproval(t, run.Log)
			// The user turns it off, as from another tab, and then approves
			// the call that was waiting.
			turnOff(t, h, key, id)
			if w := postRoute(h, "/v1/threads/approve", api.Object{"key": keyBase64(key), "threadId": run.Thread.ID, "runId": run.Log.ID, "approvalId": approval, "approved": true}, "alice"); w.Code != 200 {
				t.Fatalf("answer refused: HTTP %d %s", w.Code, w.Body)
			}
			awaitFrame(t, run.Log, "RUN_FINISHED")
			<-run.Finished
			if calls := f.called(); len(calls) != 0 {
				t.Fatalf("the server was called after its user turned it off: %+v", calls)
			}
			if read := toolMessage(<-sent, "app-call"); !strings.Contains(read, "turned this app or tool off") {
				t.Fatalf("the model read %q", read)
			}
		})
	}
}

// Two sessions that find a connector's token expired at once refresh it
// once: a server that rotates refresh tokens refuses one used twice, and
// may revoke every token it issued for it.
func TestSessionsRefreshAnExpiredTokenOnce(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	h, rows, key := connectorHarness(t, nil, f)
	id := connect(t, h, key, f)
	expireToken(t, h, key, id)
	f.refreshing, f.held = make(chan struct{}, 2), make(chan struct{})
	release := sync.OnceFunc(func() { close(f.held) })
	defer release()
	refresh := func() chan *httptest.ResponseRecorder {
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			done <- postRoute(h, "/v1/connectors/refresh", api.Object{"key": keyBase64(key), "id": id}, "alice")
		}()
		return done
	}
	first := refresh()
	<-f.refreshing
	// The second session reads the connector, then its tokens as it claims
	// their refresh, which the first holds.
	loads := make(chan struct{}, 2)
	rows.mu.Lock()
	rows.loaded = func(scope string) {
		if scope != "connector" {
			return
		}
		// The rows are locked while they tell of a load, so this never
		// waits for the test to hear of it.
		select {
		case loads <- struct{}{}:
		default:
		}
	}
	rows.mu.Unlock()
	second := refresh()
	for range 2 {
		select {
		case <-loads:
		case <-f.refreshing:
			t.Fatal("a second session presented the refresh token the first was using")
		case <-time.After(5 * time.Second):
			t.Fatal("the second session never read the connector")
		}
	}
	release()
	for _, done := range []chan *httptest.ResponseRecorder{first, second} {
		w := <-done
		if answer := api.Obj(api.Obj(api.Parsed(w.Body.Bytes()))["connector"]); w.Code != 200 || answer["status"] != domain.ConnectorConnected {
			t.Fatalf("refresh: HTTP %d %s", w.Code, w.Body)
		}
	}
	if stored := storedConnector(t, h, key, id); f.refreshed() != 1 || stored.Auth.RefreshToken != "refresh-2" || stored.Auth.RefreshHeld() {
		t.Fatalf("stored %+v after %d refreshes, want one refresh, kept, and its claim ended", stored.Auth, f.refreshed())
	}
}

func TestRefreshedTokensAreKeptOnceStoringThemSucceeds(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	sent := make(chan []any, 1)
	h, rows, key := connectorHarness(t, connectorTurn("fake__lookup", `{"query":"cats"}`, make(chan []string, 1), sent), f)
	id := connect(t, h, key, f)
	expireToken(t, h, key, id)
	// Storage refuses the refreshed tokens the first time they are stored.
	refused := 0
	rows.refuse = func(row *domain.StoredRow) error {
		if strings.Contains(string(row.Data), "refresh-2") && refused == 0 {
			refused++
			return api.Err(502, "UPSTREAM_REFUSED", "storage is unavailable")
		}
		return nil
	}
	finishedRun(t, h, "/v1/threads/turn", connectorInput(key))
	if read := toolMessage(<-sent, "app-call"); read != "found cats" {
		t.Fatalf("the model read %q", read)
	}
	if stored := storedConnector(t, h, key, id); refused != 1 || stored.Auth.RefreshToken != "refresh-2" || stored.Auth.AccessToken != "access-2" {
		t.Fatalf("stored %+v after %d refused writes, want the only tokens the server still takes", stored.Auth, refused)
	}
}

func TestAServerThatRefusesAnUnexpiredTokenIsAskedAgainWithANewOne(t *testing.T) {
	f := serveConnector(t, &fakeConnector{signIn: true})
	sent := make(chan []any, 1)
	h, _, key := connectorHarness(t, connectorTurn("fake__lookup", `{"query":"cats"}`, make(chan []string, 1), sent), f)
	id := connect(t, h, key, f)
	f.revoke()
	finishedRun(t, h, "/v1/threads/turn", connectorInput(key))
	if read := toolMessage(<-sent, "app-call"); read != "found cats" {
		t.Fatalf("the model read %q", read)
	}
	if stored := storedConnector(t, h, key, id); f.refreshed() != 1 || stored.Auth.AccessToken != "access-2" {
		t.Fatalf("stored %+v after %d refreshes, want the token renewed once", stored.Auth, f.refreshed())
	}
}

func TestAConnectorWhoseTokenCannotBeRenewedIsSignedOut(t *testing.T) {
	for name, lose := range map[string]func(t *testing.T, h *harness, key auth.ContentKey, f *fakeConnector, id string){
		"its server refuses the token": func(_ *testing.T, _ *harness, _ auth.ContentKey, f *fakeConnector, _ string) {
			f.revoke()
		},
		"the token expired": func(t *testing.T, h *harness, key auth.ContentKey, _ *fakeConnector, id string) {
			expireToken(t, h, key, id)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := serveConnector(t, &fakeConnector{signIn: true, noRefreshToken: true})
			h, _, key := connectorHarness(t, nil, f)
			id := connect(t, h, key, f)
			lose(t, h, key, f, id)
			w := postRoute(h, "/v1/connectors/refresh", api.Object{"key": keyBase64(key), "id": id}, "alice")
			if w.Code != 409 || errorCode(w) != "CONNECTOR_SIGNED_OUT" {
				t.Fatalf("refresh: HTTP %d %s", w.Code, w.Body)
			}
			listed := connectorRoute(t, h, key, "/v1/connectors/list", api.Object{})
			if status := api.Obj(api.Arr(listed["connectors"])[0])["status"]; status != domain.ConnectorSignedOut {
				t.Fatalf("the connector lists as %v, want its user asked to sign in again", status)
			}
		})
	}
}

// A turn is admitted before its run knows what its apps offer. One whose
// question leaves their tools no room is answered without them.
func TestAQuestionThatLeavesAppsNoRoomIsAnsweredWithoutThem(t *testing.T) {
	f := serveConnector(t, &fakeConnector{longTool: 1200})
	offered := make(chan []string, 1)
	h, _, key := connectorHarness(t, func(w http.ResponseWriter, r *http.Request) {
		var body api.Object
		json.NewDecoder(r.Body).Decode(&body)
		names := []string{}
		for _, tool := range api.Arr(body["tools"]) {
			names = append(names, api.Str(api.Obj(api.Obj(tool)["function"])["name"]))
		}
		offered <- names
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answered\"}}]}\n\ndata: [DONE]\n\n")
	}, f)
	connect(t, h, key, f)
	in := connectorInput(key)
	in["content"] = strings.Repeat(" word", 5600)
	finishedRun(t, h, "/v1/threads/turn", in)
	if names := <-offered; len(names) != 0 {
		t.Fatalf("the model was offered %v with a question that leaves them no room", names)
	}
	in = connectorInput(key)
	in["content"] = "a short question"
	finishedRun(t, h, "/v1/threads/turn", in)
	if names := <-offered; !slices.Contains(names, "fake__notes") {
		t.Fatalf("the model was offered %v with a short question, want the tool that fits", names)
	}
}

func TestConnectorCatalogRequiresSignInAndEnabledConnectors(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	if w := postRoute(h, "/v1/connectors/catalog", api.Object{}, ""); w.Code != 401 {
		t.Fatalf("anonymous /v1/connectors/catalog = %d, want 401", w.Code)
	}
	if w := postRoute(h, "/v1/connectors/catalog", api.Object{}, "alice"); w.Code != 503 || errorCode(w) != "TOOL_UNAVAILABLE" {
		t.Fatalf("disabled /v1/connectors/catalog = %d (%s), want 503 TOOL_UNAVAILABLE", w.Code, errorCode(w))
	}
	var session struct {
		Features map[string]bool `json:"features"`
	}
	if err := json.Unmarshal(postRoute(h, "/v1/session", api.Object{}, "alice").Body.Bytes(), &session); err != nil {
		t.Fatal(err)
	}
	if session.Features["connectorCatalog"] {
		t.Fatal("connectorCatalog offered when connectors are disabled")
	}

	f := serveConnector(t, &fakeConnector{})
	ch, _, _ := connectorHarness(t, nil, f)
	if err := json.Unmarshal(postRoute(ch, "/v1/session", api.Object{}, "alice").Body.Bytes(), &session); err != nil {
		t.Fatal(err)
	}
	if !session.Features["connectorCatalog"] {
		t.Fatal("connectorCatalog not offered when connectors are enabled")
	}
	w := postRoute(ch, "/v1/connectors/catalog", api.Object{}, "alice")
	if w.Code != 200 {
		t.Fatalf("/v1/connectors/catalog = %d: %s", w.Code, w.Body.String())
	}
	var body struct {
		Connectors []domain.ConnectorCatalogEntry `json:"connectors"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(body.Connectors, func(entry domain.ConnectorCatalogEntry) bool {
		return entry.ID == "biomcp" && entry.URL == "https://biomcp.tinfoil.sh/mcp"
	}) {
		t.Fatal("BioMCP missing from connector catalog")
	}
}
