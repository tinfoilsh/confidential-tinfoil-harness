package inference

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
)

// The gateway's refusal to pick a replica for a request is that request's
// answer: a completion on a model the gateway does not serve, or has no
// replica for, fails with the gateway's status and delay, as a model's own
// refusal does, and not as a failure to reach the model.
func TestAGatewayRefusalIsTheRequestsAnswer(t *testing.T) {
	const unserved, overloaded = "unserved", "overloaded"
	gatewayServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("X-Tinfoil-Model") == unserved {
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"error":{"message":"unknown model","type":"invalid_request_error"}}`)
			return
		}
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, `{"error":{"message":"no replica has room","type":"server_error","code":"server_is_overloaded"}}`)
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
	refusal := func(model string) *api.Error {
		t.Helper()
		m := &Model{Name: model, Client: client, Endpoint: strings.TrimRight(gateway.BaseURL(), "/") + chatCompletionsPath}
		_, err := (&Models{}).Completion(auth.WithCallerKey(context.Background(), "tk_test"), m, api.Object{"model": model, "messages": []api.Object{{"role": "user", "content": "hello"}}})
		var refused *api.Error
		if !errors.As(err, &refused) {
			t.Fatalf("a completion on %s failed with %v, want the gateway's answer", model, err)
		}
		return refused
	}
	if refused := refusal(unserved); refused.Status != http.StatusNotFound || refused.Message != "unknown model" {
		t.Fatalf("a model the gateway does not serve was refused as %+v", refused)
	}
	if refused := refusal(overloaded); refused.Status != http.StatusServiceUnavailable || refused.RetryAfter != 7 {
		t.Fatalf("a model without room was refused as %+v", refused)
	}
}
