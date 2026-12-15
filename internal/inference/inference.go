package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	tinfoil "github.com/tinfoilsh/tinfoil-go"
)

type Models struct {
	Auto         *Model
	Catalog      CatalogCache
	Offer        Offer
	Services     map[string]*Service
	Controlplane string
	// Replicated are the services the harness dials at the hosts the router
	// config lists for them.
	Replicated []*Replicas

	auto autoChoices
}

// A model the harness serves through the gateway, each request sealed to a
// replica the harness verifies. Auto is the one whose requests the harness
// first chooses a model for.
type Model struct {
	Endpoint string
	Name     string
	Vision   bool

	Client *http.Client // sealing to a verified replica
}

// chatCompletionsPath is where the gateway takes model turns.
const chatCompletionsPath = "/v1/chat/completions"

// attestedTLS pins the TLS connection to the key an enclave's attestation
// names, so headers, status codes and bodiless requests, which EHBP leaves
// open, reach no one else. Every enclave the harness dials uses it.
var attestedTLS = tinfoil.TLS{}

// Attest verifies an enclave the harness dials directly, under the release
// of repo that it runs.
func Attest(ctx context.Context, enclave, repo, usageSecret string) (*http.Client, error) {
	return startupAttestation.run(ctx, func(ctx context.Context) (*http.Client, error) {
		verified, err := tinfoil.NewEnclaveHTTPClient(ctx, enclave, tinfoil.RepoPin{Repo: repo}, &tinfoil.EnclaveOptions{Transport: attestedTLS})
		if err != nil {
			return nil, err
		}
		client := verified.Client
		client.Transport = &auth.CallerTransport{Inner: client.Transport, UsageSecret: usageSecret}
		return client, nil
	})
}

// gatewayURLEnv names the gateway the harness sends through every request
// that names its model.
const gatewayURLEnv = "TINFOIL_GATEWAY_URL"

// The document service converts uploads to text, as the router config names
// it, and documentRepo is the repository each of its hosts must attest to.
const (
	documentService = "doc-upload"
	documentRepo    = "tinfoilsh/confidential-doc-upload"
)

// NewGateway returns the client of the gateway that gatewayURLEnv names. It
// seals each request to a replica of the request's model, which the gateway
// picks and the client verifies on the model's first request, so the gateway
// reads the headers of a request and never its body. It leaves the scope of
// the prompt cache to the harness, which Boot puts in front of it.
func NewGateway() (*tinfoil.GatewayHTTPClient, error) {
	base := strings.TrimRight(os.Getenv(gatewayURLEnv), "/")
	if base == "" {
		return nil, errors.New(gatewayURLEnv + " is required")
	}
	gateway, err := tinfoil.NewGatewayHTTPClient(&tinfoil.GatewayOptions{URL: base, CallerScopesCache: true})
	if err != nil {
		return nil, fmt.Errorf("inference: configure the gateway %s: %w", base, err)
	}
	return gateway, nil
}

// Offer holds the models the harness serves now.
type Offer struct {
	mu     sync.RWMutex
	models []*Model
}

func (c *Offer) Get() []*Model { c.mu.RLock(); defer c.mu.RUnlock(); return c.models }
func (c *Offer) Set(models []*Model) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.models = models
}

func Served(models []*Model) string {
	names := make([]string, len(models))
	for i, m := range models {
		names[i] = m.Name
	}
	return strings.Join(names, ", ")
}

type Service struct {
	URL    string
	Client *http.Client
}

// Boot scopes the prompt cache of the requests through gateway and signs
// those of callers with their key and usage, and reads the hosts of the
// document service, the catalog of models the harness serves and what Auto
// chooses between, which it keeps refreshing.
func (inf *Models) Boot(ctx context.Context, gateway *tinfoil.GatewayHTTPClient, usageSecret string) error {
	base := strings.TrimRight(gateway.BaseURL(), "/")
	scoped := newCacheScope(gateway.Transport, mountOf(base))
	served := &Service{URL: base, Client: &http.Client{Transport: &auth.CallerTransport{Inner: scoped, UsageSecret: usageSecret}}}
	documents := NewReplicas(documentService, documentRepo, usageSecret)
	inf.Replicated = []*Replicas{documents}
	inf.Services = map[string]*Service{
		"gateway": served,
		// The harness's own account names its key in each request.
		"account":   {URL: base, Client: &http.Client{Transport: scoped}},
		"documents": documents.Service(),
	}
	// The route answers only Tinfoil's hosts. A harness it refuses converts
	// no document, which it says here and not at its first upload.
	if err := inf.RefreshReplicas(ctx); err != nil {
		return fmt.Errorf("read the hosts of the document service from the router config: %w", err)
	}
	inf.ChooseAuto(served)
	// Auto refuses its requests until the gateway has listed a model to
	// choose, which a failed reading at boot leaves to the next.
	if err := inf.RefreshAuto(ctx); err != nil {
		slog.Warn("auto models refresh refused", "error", err)
	}
	if err := inf.RefreshAutoHealth(ctx); err != nil {
		slog.Warn("auto health refresh refused", "error", err)
	}
	go inf.keepAutoCurrent(ctx)
	if err := inf.RefreshCatalog(ctx); err != nil {
		return err
	}
	go func() {
		defer func() { api.Rescued("catalog maintenance", recover()) }()
		tick := time.NewTicker(time.Minute)
		defer tick.Stop()
		refresh := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				refresh++
				// Every minute until the controlplane first lists a model, then every five.
				if refresh%5 == 0 || len(inf.Offer.Get()) == 0 {
					if err := inf.RefreshCatalog(ctx); err != nil {
						slog.Warn("catalog refresh refused", "error", err)
					}
				}
				if err := inf.RefreshReplicas(ctx); err != nil {
					slog.Warn("router config refresh refused", "error", err)
				}
			}
		}
	}()
	return nil
}

func (inf *Models) ServiceReady(role string) bool {
	service := inf.Services[role]
	return service != nil && service.Client != nil
}

type usageSinkKey struct{}

// WithUsageSink has the completions made under ctx tell sink of their usage.
func WithUsageSink(ctx context.Context, sink UsageSink) context.Context {
	return context.WithValue(ctx, usageSinkKey{}, sink)
}

// UsageSink is told of a completion the model accepted and the usage it
// reports.
type UsageSink interface {
	Accepted()
	Meter(usage json.RawMessage)
}

func (inf *Models) Completion(ctx context.Context, m *Model, payload api.Object) (string, error) {
	payload["stream"] = false
	// Without a scope of its own, a request would share one cache with
	// every other request of its caller.
	if _, scoped := payload[userCacheSecretField]; !scoped {
		payload["user_cache_secret"] = api.Token()
	}
	req, err := http.NewRequestWithContext(ctx, "POST", m.Endpoint, bytes.NewReader(api.Raw(payload)))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.Client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", api.WithRetryAfter(api.DownstreamError(resp.StatusCode, b), resp.Header)
	}
	if sink, ok := ctx.Value(usageSinkKey{}).(UsageSink); ok {
		if usage, ok := auth.Usage(ctx); ok && usage.BillCustomerRequest {
			sink.Accepted()
		}
	}
	var result struct {
		Usage   json.RawMessage `json:"usage"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, domain.MaxShownOutput)).Decode(&result); err != nil {
		return "", err
	}
	if len(result.Choices) == 0 {
		return "", api.Err(502, "UPSTREAM_REFUSED", "The completion is empty")
	}
	if sink, ok := ctx.Value(usageSinkKey{}).(UsageSink); ok && len(result.Usage) > 0 {
		sink.Meter(result.Usage)
	}
	return result.Choices[0].Message.Content, nil
}
