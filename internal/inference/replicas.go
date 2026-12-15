package inference

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	routerconfig "github.com/tinfoilsh/confidential-model-router/config"
)

const (
	// routerConfigPath is where the control plane serves the model router's
	// live config, which lists the hosts of every service the routers reach.
	// It answers only the addresses of Tinfoil's hosts.
	routerConfigPath = "/api/shim/router-config"
	// routerConfigTimeout bounds one reading of the config, and
	// maxRouterConfigBytes its size.
	routerConfigTimeout  = 15 * time.Second
	maxRouterConfigBytes = 1 << 20
	// replicaAttempts is how many of a service's hosts one request tries.
	replicaAttempts = 3
)

// Replicas is a service the harness dials itself, at the hosts the router
// config lists for it. The list is not trusted: a host serves only once it
// attests to the service's repository, which the harness pins. A request
// goes to the host that last answered one, and to the next listed host when
// that one does not attest or cannot be reached, replicaAttempts hosts at
// most. A host that answers, whatever its answer, is not left for another.
type Replicas struct {
	// name is the service's name in the router config.
	name string
	// attest verifies a host and returns the client pinned to it.
	attest func(ctx context.Context, host string) (*http.Client, error)

	mu       sync.Mutex
	hosts    []string
	attested map[string]*http.Client
	// serving is the host that last answered a request.
	serving string
	// attesting is held by the one attestation that runs.
	attesting sync.Mutex
}

// NewReplicas is the service the router config names name, whose hosts must
// attest to repo. Its requests are signed with the caller's key and usage.
func NewReplicas(name, repo, usageSecret string) *Replicas {
	return &Replicas{name: name, attest: func(ctx context.Context, host string) (*http.Client, error) {
		return Attest(ctx, host, repo, usageSecret)
	}}
}

// Service addresses the replicas as one service: a request to it goes to one
// of their hosts.
func (r *Replicas) Service() *Service {
	return &Service{URL: "https://" + r.name, Client: &http.Client{Transport: r}}
}

// list replaces the service's hosts with those a reading of the router
// config lists, and forgets the hosts that left it.
func (r *Replicas) list(hosts []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.hosts, hosts) {
		slog.Info("service hosts changed", "service", r.name, "hosts", hosts)
	}
	r.hosts = slices.Clone(hosts)
	for host, client := range r.attested {
		if !slices.Contains(hosts, host) {
			client.CloseIdleConnections()
			delete(r.attested, host)
		}
	}
}

// pinned is the client of a host that has attested, or nil.
func (r *Replicas) pinned(host string) *http.Client {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attested[host]
}

// order is the hosts a request tries, the one that last answered first.
func (r *Replicas) order() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	hosts := slices.Clone(r.hosts)
	if i := slices.Index(hosts, r.serving); i > 0 {
		hosts = slices.Insert(slices.Delete(hosts, i, i+1), 0, r.serving)
	}
	return hosts[:min(len(hosts), replicaAttempts)]
}

// client returns the client pinned to host, which it attests first unless
// it has. A request for a host that has attested waits for no attestation.
func (r *Replicas) client(ctx context.Context, host string) (*http.Client, error) {
	if client := r.pinned(host); client != nil {
		return client, nil
	}
	r.attesting.Lock()
	defer r.attesting.Unlock()
	// The attestation this one waited for may have been of the same host.
	if client := r.pinned(host); client != nil {
		return client, nil
	}
	client, err := r.attest(ctx, host)
	if err != nil {
		slog.Warn("service host did not verify", "service", r.name, "host", host, "error", err)
		return nil, fmt.Errorf("verify %s host %s: %w", r.name, host, err)
	}
	slog.Info("service host verified", "service", r.name, "host", host)
	r.mu.Lock()
	defer r.mu.Unlock()
	// A host that left the list while it attested is not kept.
	if !slices.Contains(r.hosts, host) {
		client.CloseIdleConnections()
		return nil, fmt.Errorf("%s host %s left the router config", r.name, host)
	}
	if r.attested == nil {
		r.attested = map[string]*http.Client{}
	}
	r.attested[host] = client
	return client, nil
}

func (r *Replicas) RoundTrip(req *http.Request) (*http.Response, error) {
	hosts := r.order()
	if len(hosts) == 0 {
		closeBody(req)
		return nil, fmt.Errorf("the router config lists no host for %s", r.name)
	}
	hasBody := req.Body != nil && req.Body != http.NoBody
	sent := false
	var failure error
	for _, host := range hosts {
		client, err := r.client(req.Context(), host)
		if err == nil {
			out := req.Clone(req.Context())
			out.URL.Host, out.Host = host, host
			if sent && hasBody {
				if out.Body, err = req.GetBody(); err != nil {
					return nil, err
				}
			}
			sent = true
			var resp *http.Response
			if resp, err = client.Transport.RoundTrip(out); err == nil {
				r.mu.Lock()
				r.serving = host
				r.mu.Unlock()
				return resp, nil
			}
			slog.Warn("service host did not answer", "service", r.name, "host", host, "error", err)
		}
		failure = err
		// A body that cannot be sent again ends the attempts once it was sent.
		if req.Context().Err() != nil || sent && hasBody && req.GetBody == nil {
			break
		}
	}
	if !sent {
		closeBody(req)
	}
	return nil, failure
}

func closeBody(req *http.Request) {
	if req.Body != nil {
		req.Body.Close()
	}
}

// RefreshReplicas reads the router config and gives each service the hosts it
// lists for it. A reading that fails, or that the router's own parser
// refuses, keeps the hosts of the last.
func (inf *Models) RefreshReplicas(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, routerConfigTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, inf.Controlplane+routerConfigPath, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the router config answered %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxRouterConfigBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxRouterConfigBytes {
		return errors.New("the router config exceeds its size limit")
	}
	config, err := routerconfig.FromBytes(raw)
	if err != nil {
		return err
	}
	for _, service := range inf.Replicated {
		hosts := config.Models[service.name].Hostnames
		if len(hosts) == 0 {
			slog.Warn("the router config lists no host for a service", "service", service.name)
		}
		service.list(hosts)
	}
	return nil
}
