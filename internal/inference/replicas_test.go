package inference

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
)

// replicaHosts are hosts of a service, each a server that answers with its
// own name, and what the test lets attest.
type replicaHosts struct {
	t        *testing.T
	mu       sync.Mutex
	servers  map[string]*httptest.Server // by name
	attests  map[string]bool             // by host
	drops    map[string]bool             // by name: the host takes a request and hangs up
	attested []string                    // every attestation asked for, by name
	asked    []string                    // every request taken, by name
}

func newReplicaHosts(t *testing.T, names ...string) *replicaHosts {
	hosts := &replicaHosts{t: t, servers: map[string]*httptest.Server{}, attests: map[string]bool{}, drops: map[string]bool{}}
	for _, name := range names {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			hosts.mu.Lock()
			hosts.asked = append(hosts.asked, name)
			drops := hosts.drops[name]
			hosts.mu.Unlock()
			if drops {
				conn, _, _ := w.(http.Hijacker).Hijack()
				conn.Close()
				return
			}
			io.WriteString(w, name+" took "+string(body))
		}))
		t.Cleanup(server.Close)
		hosts.servers[name] = server
		hosts.attests[hosts.host(name)] = true
	}
	return hosts
}

func (h *replicaHosts) host(name string) string { return h.servers[name].Listener.Addr().String() }

func (h *replicaHosts) name(host string) string {
	for name := range h.servers {
		if h.host(name) == host {
			return name
		}
	}
	return host
}

// service is the replicas of a config that lists the named hosts in order.
func (h *replicaHosts) service(listed ...string) (*Models, *Service) {
	replicas := &Replicas{name: "doc-upload", attest: func(_ context.Context, host string) (*http.Client, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.attested = append(h.attested, h.name(host))
		if !h.attests[host] {
			return nil, errors.New("the host runs another repository")
		}
		return h.servers[h.name(host)].Client(), nil
	}}
	inf := &Models{Replicated: []*Replicas{replicas}}
	h.listed(inf, listed...)
	return inf, replicas.Service()
}

// listed has the control plane serve a router config that lists the named
// hosts for the document service, among other services, and inf read it.
func (h *replicaHosts) listed(inf *Models, names ...string) {
	h.t.Helper()
	config := "models:\n  websearch:\n    repo: tinfoilsh/confidential-websearch\n    enclaves:\n      - websearch.example\n  doc-upload:\n    repo: tinfoilsh/other\n    enclaves:\n"
	for _, name := range names {
		config += "      - " + h.host(name) + "\n"
	}
	controlplane := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != routerConfigPath {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, config)
	}))
	defer controlplane.Close()
	inf.Controlplane = controlplane.URL
	if err := inf.RefreshRouterConfig(context.Background()); err != nil {
		h.t.Fatal(err)
	}
}

func (h *replicaHosts) post(service *Service) (string, error) {
	resp, err := service.Client.Post(service.URL+"/v1/convert/file", "text/plain", strings.NewReader("a file"))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}

// A request goes to the first listed host of the service that attests, and
// to no host of another service.
func TestAServiceIsDialedAtItsFirstHostThatAttests(t *testing.T) {
	hosts := newReplicaHosts(t, "first", "second")
	_, service := hosts.service("first", "second")
	if got, err := hosts.post(service); err != nil || got != "first took a file" {
		t.Fatalf("answer %q, %v", got, err)
	}
	if got, err := hosts.post(service); err != nil || got != "first took a file" {
		t.Fatalf("answer %q, %v", got, err)
	}
	if !slices.Equal(hosts.attested, []string{"first"}) {
		t.Fatalf("attested %v, want the serving host once", hosts.attested)
	}

	hosts = newReplicaHosts(t, "first", "second")
	hosts.attests[hosts.host("first")] = false
	_, service = hosts.service("first", "second")
	if got, err := hosts.post(service); err != nil || got != "second took a file" {
		t.Fatalf("answer %q, %v", got, err)
	}
	if !slices.Equal(hosts.asked, []string{"second"}) {
		t.Fatalf("hosts asked: %v, want none that did not attest", hosts.asked)
	}
}

// A host that cannot be reached leaves the request, body and all, to the
// next, which then serves first. A host that answers keeps the request,
// whatever it answers.
func TestAServiceFailsOverToItsNextHost(t *testing.T) {
	hosts := newReplicaHosts(t, "first", "second")
	_, service := hosts.service("first", "second")
	if _, err := hosts.post(service); err != nil {
		t.Fatal(err)
	}
	hosts.mu.Lock()
	hosts.drops["first"] = true
	hosts.mu.Unlock()
	for range 2 {
		if got, err := hosts.post(service); err != nil || got != "second took a file" {
			t.Fatalf("answer %q, %v", got, err)
		}
	}
	if !slices.Equal(hosts.asked, []string{"first", "first", "second", "second"}) {
		t.Fatalf("hosts asked: %v, want the host that answered last asked first", hosts.asked)
	}

	refusing := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer refusing.Close()
	hosts = newReplicaHosts(t, "second")
	hosts.servers["refusing"] = refusing
	hosts.attests[hosts.host("refusing")] = true
	_, service = hosts.service("refusing", "second")
	resp, err := service.Client.Post(service.URL+"/v1/convert/file", "text/plain", strings.NewReader("a file"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || len(hosts.asked) != 0 {
		t.Fatalf("HTTP %d after asking %v, want the first host's own refusal", resp.StatusCode, hosts.asked)
	}
}

// One request tries replicaAttempts hosts at most.
func TestAServiceTriesABoundedNumberOfHosts(t *testing.T) {
	names := []string{"a", "b", "c", "d"}
	hosts := newReplicaHosts(t, names...)
	for _, name := range names[:replicaAttempts] {
		hosts.attests[hosts.host(name)] = false
	}
	_, service := hosts.service(names...)
	if got, err := hosts.post(service); err == nil {
		t.Fatalf("answer %q from a host past the bound", got)
	}
	if !slices.Equal(hosts.attested, names[:replicaAttempts]) {
		t.Fatalf("attested %v, want the first %d hosts", hosts.attested, replicaAttempts)
	}
}

// A reading of the config that fails keeps the hosts of the last, and a
// host that left the config is asked no more.
func TestAServiceFollowsTheRouterConfig(t *testing.T) {
	hosts := newReplicaHosts(t, "first", "second")
	inf, service := hosts.service("first")
	if _, err := hosts.post(service); err != nil {
		t.Fatal(err)
	}

	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer refusing.Close()
	inf.Controlplane = refusing.URL
	if err := inf.RefreshRouterConfig(context.Background()); err == nil {
		t.Fatal("a refused reading of the router config was taken")
	}
	if got, err := hosts.post(service); err != nil || got != "first took a file" {
		t.Fatalf("after a refused reading: answer %q, %v", got, err)
	}

	hosts.listed(inf, "second")
	if got, err := hosts.post(service); err != nil || got != "second took a file" {
		t.Fatalf("after the host changed: answer %q, %v", got, err)
	}

	hosts.listed(inf)
	if got, err := hosts.post(service); err == nil {
		t.Fatalf("answer %q from a service the config lists no host for", got)
	}
}
