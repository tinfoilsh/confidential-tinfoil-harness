package connectors

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"code.dny.dev/ssrf"
	tinfoilconfig "github.com/tinfoilsh/tinfoil-config"
	"github.com/tinfoilsh/tinfoil-config/yamlconfig"
)

func TestMeasuredConnectorProxyIsPrivateToTheHarness(t *testing.T) {
	const (
		configPath   = "../../tinfoil-config.yml"
		harness      = "harness"
		proxyURL     = "CONNECTOR_PROXY_URL"
		secretPrefix = "WIREGUARD_"
		closed       = "closed"
		open         = "open"
	)
	data, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := yamlconfig.Decode(data, tinfoilconfig.Options{})
	if err != nil {
		t.Fatal(err)
	}
	containers := make(map[string]tinfoilconfig.Container)
	for _, container := range cfg.Containers {
		containers[container.Name] = container
	}
	var address string
	for _, setting := range containers[harness].Env {
		if pair, ok := setting.(map[string]any); ok && pair[proxyURL] != nil {
			address, _ = pair[proxyURL].(string)
		}
	}
	client, err := NewThroughProxy("", "", address)
	if err != nil {
		t.Fatal(err)
	}
	transport := client.http.direct.Transport.(bounded).inner.(*http.Transport)
	proxy, err := transport.Proxy(httptest.NewRequest(http.MethodGet, "https://connector.test/mcp", nil))
	if err != nil || proxy == nil {
		t.Fatalf("missing proxy: %v", err)
	}
	sidecar, ok := containers[proxy.Hostname()]
	if !ok || len(sidecar.Ports) != 0 {
		t.Fatal("the configured proxy must be an unpublished sidecar")
	}
	var shared, outbound bool
	for _, network := range sidecar.Networks {
		if slices.Contains(containers[harness].Networks, network) {
			if cfg.Networks[network].Egress != closed {
				t.Fatal("the harness and proxy share an outbound network")
			}
			shared = true
		} else if cfg.Networks[network].Egress == open {
			outbound = true
		}
	}
	if !shared || !outbound {
		t.Fatal("the proxy needs a private connection to the harness and its own relay network")
	}
	for name, container := range containers {
		if name == sidecar.Name {
			continue
		}
		for _, secret := range container.Secrets {
			if strings.HasPrefix(secret, secretPrefix) {
				t.Fatalf("%s receives a relay secret", name)
			}
		}
		for _, network := range container.Networks {
			if name != harness && slices.Contains(sidecar.Networks, network) {
				t.Fatalf("%s can reach the connector proxy", name)
			}
		}
	}
}

func TestEveryRequestDialsPublicAddressesAlone(t *testing.T) {
	c := New("https://chat.example.test/oauth/client-metadata.json", "https://chat.example.test/connectors/callback")
	for name, client := range map[string]*http.Client{"fetch": c.http.fetch, "direct": c.http.direct} {
		dialer := client.Transport.(bounded).inner.(*http.Transport)
		for _, address := range []string{"127.0.0.1:443", "10.0.0.1:443", "169.254.169.254:443", "100.64.0.1:443", "[::1]:443", "[fc00::1]:443"} {
			connection, err := dialer.DialContext(t.Context(), "tcp", address)
			if connection != nil {
				connection.Close()
			}
			if !errors.Is(err, ssrf.ErrProhibitedIP) {
				t.Errorf("%s reached %s: %v", name, address, err)
			}
		}
	}
}

// tunnelling is an HTTP proxy that opens every tunnel it is asked for to the
// one server at address, whatever the request names, and tells which hosts
// it was asked for.
func tunnelling(t *testing.T, address string) (proxy *httptest.Server, asked func() []string) {
	t.Helper()
	var mu sync.Mutex
	var hosts []string
	var relaying sync.WaitGroup
	proxy = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "this proxy only opens tunnels", http.StatusMethodNotAllowed)
			return
		}
		mu.Lock()
		hosts = append(hosts, r.URL.Host)
		mu.Unlock()
		upstream, err := net.Dial("tcp", address)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer upstream.Close()
		client, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer client.Close()
		if _, err := io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return
		}
		relaying.Go(func() {
			io.Copy(upstream, client)
			upstream.Close()
		})
		io.Copy(client, upstream)
		client.Close()
		relaying.Wait()
	}))
	t.Cleanup(proxy.Close)
	return proxy, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(hosts)
	}
}

func TestProxiedRequestsLeaveThroughTheProxyAlone(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"reached":true}`)
	}))
	t.Cleanup(server.Close)
	proxy, asked := tunnelling(t, server.Listener.Addr().String())

	c, err := NewThroughProxy("https://chat.example.test/oauth/client-metadata.json", "https://chat.example.test/connectors/callback", proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	// The server is known by a name no resolver has, so a request reaches
	// it only if the proxy is handed the name and finds the server itself.
	// The test server's certificate is for another name.
	const name = "connector.test"
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	rt := c.http.fetch.Transport.(bounded).inner.(*http.Transport)
	rt.TLSClientConfig = &tls.Config{RootCAs: roots, ServerName: "example.com"}
	t.Cleanup(rt.CloseIdleConnections)

	var document struct {
		Reached bool `json:"reached"`
	}
	if found, err := c.fetchJSON(t.Context(), "https://"+name+"/document.json", &document); err != nil || !found || !document.Reached {
		t.Fatalf("a request through the proxy: found %v, reached %v, %v", found, document.Reached, err)
	}
	if got, want := asked(), []string{net.JoinHostPort(name, "443")}; !slices.Equal(got, want) {
		t.Fatalf("the proxy was asked for %v, want %v", got, want)
	}

	for _, address := range []string{"93.184.216.34:443", "127.0.0.1:443", server.Listener.Addr().String()} {
		connection, err := rt.DialContext(t.Context(), "tcp", address)
		if connection != nil {
			connection.Close()
		}
		if !errors.Is(err, errNotProxy) {
			t.Errorf("a client that goes through a proxy reached %s itself: %v", address, err)
		}
	}

	proxy.Close()
	rt.CloseIdleConnections()
	if found, err := c.fetchJSON(t.Context(), "https://"+name+"/document.json", &document); err == nil {
		t.Fatalf("with its proxy gone a request still went out: found %v", found)
	}
}

func TestAProxyIsAnHTTPHostAndPort(t *testing.T) {
	for _, address := range []string{
		"", "egress:3128", "https://egress:3128", "http://egress", "http://:3128", "socks5://egress:1080", "http://egress:port",
		"http://egress:0", "http://egress:65536", "http://egress:3128/path", "http://user@egress:3128", "http://egress:3128?query",
	} {
		if _, err := NewThroughProxy("https://chat.example.test/oauth/client-metadata.json", "https://chat.example.test/connectors/callback", address); err == nil {
			t.Errorf("%q was taken for a proxy", address)
		}
	}
}
