package inference

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
)

// signedToken is a compact JWS typed as an access token with the claims
// given. Nothing here verifies its signature.
func signedToken(claims string) string {
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	return enc(`{"alg":"EdDSA","typ":"at+jwt"}`) + "." + enc(claims) + "." + enc("sig")
}

// A chat keeps its replica when its access token is renewed: the gateway
// client routes a request on the token's subject and the scope the request
// names, not on the token. The scope itself reaches the gateway in no form
// it could read. The gateway here gives no replica, so nothing is sealed:
// what the client asks it for a replica with is all that leaves.
func TestAChatKeepsItsCacheRouteWhenItsTokenIsRenewed(t *testing.T) {
	const scope, another = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	var mu sync.Mutex
	var prefix string
	var leaked []string
	gatewayServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		prefix = r.Header.Get("X-Tinfoil-Cache-Prefix")
		if sent := r.URL.String() + fmt.Sprint(r.Header) + string(body); strings.Contains(sent, scope) || strings.Contains(sent, another) {
			leaked = append(leaked, r.URL.Path)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer gatewayServer.Close()
	// The gateway client asks for a replica through the default client.
	saved := http.DefaultClient.Transport
	http.DefaultClient.Transport = gatewayServer.Client().Transport
	defer func() { http.DefaultClient.Transport = saved }()
	t.Setenv(gatewayURLEnv, gatewayServer.URL)
	gateway, err := NewGateway()
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &auth.CallerTransport{Inner: gateway.Transport, UsageSecret: "test-usage-secret"}}
	routeOf := func(credential, scope string) string {
		t.Helper()
		mu.Lock()
		prefix = ""
		mu.Unlock()
		body := `{"model":"m","user_cache_secret":"` + scope + `","messages":[{"role":"system","content":"` + strings.Repeat("s", 3000) + `"},{"role":"user","content":"` + strings.Repeat("u", 3000) + `"}]}`
		req, _ := http.NewRequestWithContext(auth.WithCallerKey(context.Background(), credential), http.MethodPost, strings.TrimRight(gateway.BaseURL(), "/")+chatCompletionsPath, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if resp, err := client.Do(req); err == nil {
			resp.Body.Close()
			t.Fatalf("a request was answered %d by a gateway that gives no replica", resp.StatusCode)
		}
		mu.Lock()
		defer mu.Unlock()
		if prefix == "" {
			t.Fatal("the gateway was asked for a replica without a cache prefix")
		}
		return prefix
	}
	first := routeOf(signedToken(`{"sub":"user_42","exp":1}`), scope)
	if renewed := routeOf(signedToken(`{"sub":"user_42","exp":2}`), scope); renewed != first {
		t.Fatalf("a renewed token routes on %q, the one before it on %q", renewed, first)
	}
	if routeOf(signedToken(`{"sub":"user_43","exp":1}`), scope) == first || routeOf(signedToken(`{"sub":"user_42","exp":1}`), another) == first {
		t.Fatal("another subject or another scope routes as the chat does")
	}
	if len(leaked) > 0 {
		t.Fatalf("the scope reached the gateway in requests to %v", leaked)
	}
}
