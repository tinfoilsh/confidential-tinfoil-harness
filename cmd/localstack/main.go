// Command localstack runs the harness on this machine with stand-ins for what surrounds it in production.
package main

import (
	"cmp"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets/bucketstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/server"
	"go.yaml.in/yaml/v3"
)

const (
	// The stand-ins mint a session for whoever asks, so they listen on loopback alone.
	listenAddr     = "127.0.0.1:8090"
	webOrigin      = "http://localhost:3000"
	publicAPI      = "https://api.tinfoil.sh"
	measuredConfig = "tinfoil-config.yml"
	localUser      = "user_local"
	sessionKeyID   = "local"
	chatKeyID      = "local-chat"
	sessionTTL     = time.Hour
	freeKeyTTL     = 24 * time.Hour
	freeTurnsLeft  = 1000
)

func main() {
	if err := run(); err != nil {
		slog.Error("localstack", "error", err)
		os.Exit(1)
	}
}

func run() error {
	apiKey := os.Getenv("TINFOIL_API_KEY")
	if apiKey == "" {
		return errors.New("TINFOIL_API_KEY is required: the model router serves this machine on your key")
	}
	env, err := measuredEnv()
	if err != nil {
		return err
	}
	for _, off := range []string{"SAFEGUARDS_URL", "VOICE_URL", "CONNECTOR_CLIENT_ID", "CONNECTOR_REDIRECT_URL", "CONNECTOR_PROXY_URL"} {
		env[off] = ""
	}
	self := "http://" + listenAddr
	maps.Copy(env, map[string]string{
		"TINFOIL_CONTROLPLANE_URL": self,
		"CLERK_ISSUER":             self,
		"BUCKETS_URL":              self,
		"SEARCH_BUCKETS_URL":       self,
		"USAGE_CONTEXT_SECRET":     "unsigned",
		"SYNC_ENCLAVE_SECRET":      api.Token(),
		"CONTEXT_DEV_API_KEY":      cmp.Or(os.Getenv("CONTEXT_DEV_API_KEY"), "unset"),
	})
	dir, err := os.MkdirTemp("", "localstack-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	storage := cpstub.New()
	if _, err := exec.LookPath("podman"); err != nil {
		slog.Warn("Bunkers are off: podman is not installed")
		env["BUNKER_ENABLED"] = ""
	} else if err := runBunkers(storage.ChatBunkers, dir); err != nil {
		return err
	}
	defer exec.Command("podman", "rm", "--force", "--ignore", bunkerContainer).Run()
	handler, err := standIns(env, storage, self, apiKey)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return err
	}
	go func() { slog.Error("serve stand-ins", "error", http.Serve(listener, handler)) }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// The harness finds its image converter beside its own executable.
	build := exec.CommandContext(ctx, "go", "build", "-tags", "localdev", "-o", dir, ".", "./cmd/image-convert")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		return fmt.Errorf("build the harness: %w", err)
	}
	harness := exec.CommandContext(ctx, filepath.Join(dir, "confidential-tinfoil-harness"))
	harness.Cancel = func() error { return harness.Process.Signal(syscall.SIGTERM) }
	harness.Env = os.Environ()
	for name, value := range env {
		harness.Env = append(harness.Env, name+"="+value)
	}
	harness.Stdout, harness.Stderr = os.Stdout, os.Stderr
	if err := harness.Run(); ctx.Err() == nil {
		return err
	}
	return nil
}

func measuredEnv() (map[string]string, error) {
	raw, err := os.ReadFile(measuredConfig)
	if err != nil {
		return nil, fmt.Errorf("run from the repository root: %w", err)
	}
	var config struct {
		Containers []struct {
			Name string
			Env  []any
		}
	}
	if err := yaml.Unmarshal(raw, &config); err != nil {
		return nil, err
	}
	env := map[string]string{}
	for _, container := range config.Containers {
		if container.Name != "harness" {
			continue
		}
		for _, entry := range container.Env {
			pairs, _ := entry.(map[string]any)
			for name, value := range pairs {
				env[name] = fmt.Sprint(value)
			}
		}
	}
	return env, nil
}

func standIns(env map[string]string, storage *cpstub.Store, issuer, apiKey string) (http.Handler, error) {
	sessionKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	jwk, err := jwkset.NewJWKFromKey(sessionKey.Public(), jwkset.JWKOptions{Metadata: jwkset.JWKMetadataOptions{KID: sessionKeyID}})
	if err != nil {
		return nil, err
	}
	chatPublic, chatKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	chatJWK, err := jwkset.NewJWKFromKey(crypto.PublicKey(chatPublic), jwkset.JWKOptions{Metadata: jwkset.JWKMetadataOptions{KID: chatKeyID}})
	if err != nil {
		return nil, err
	}
	chatToken := func(audience, id string) (string, time.Time, error) {
		now := time.Now()
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
			"iss": issuer, "sub": localUser, "aud": audience, "jti": id, "iat": now.Unix(), "exp": now.Add(sessionTTL).Unix(),
			"client_id": auth.ChatTokenClient, "scope": auth.ChatTokenScope, "product": auth.ChatTokenProduct,
		})
		token.Header["kid"], token.Header["typ"] = chatKeyID, auth.ChatTokenType
		signed, err := token.SignedString(chatKey)
		return signed, now.Add(sessionTTL), err
	}
	public, err := url.Parse(publicAPI)
	if err != nil {
		return nil, err
	}
	freeKey := "free_" + api.Token()
	storage.Secret = env["SYNC_ENCLAVE_SECRET"]
	storage.TradeFreeKey = func(key string) (string, *controlplane.Error) {
		if key != freeKey {
			return "", &controlplane.Error{StatusCode: http.StatusNotFound}
		}
		return apiKey, nil
	}
	storage.RenewChatToken = func(string, string) (string, *controlplane.Error) {
		token, _, err := chatToken(auth.ChatTokenAudience, apiKey)
		if err != nil {
			return "", &controlplane.Error{StatusCode: http.StatusInternalServerError}
		}
		return token, nil
	}
	storage.FreeChatTurn = func(string, string, string, bool) (int, *controlplane.Error) { return freeTurnsLeft, nil }

	mux := http.NewServeMux()

	// The shim: the web app takes a refusal without a response nonce for one from outside the enclave.
	shim := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: server.LocalDevAddr})
	shim.ModifyResponse = func(r *http.Response) error {
		r.Header.Set("Ehbp-Response-Nonce", "local")
		return nil
	}
	mux.Handle("/v1/", shim)

	// Clerk, whose keys also stand for the control plane's.
	mux.HandleFunc("GET /.well-known/jwks.json", func(w http.ResponseWriter, r *http.Request) {
		reply(w, map[string]any{"keys": []any{jwk.Marshal(), chatJWK.Marshal()}})
	})
	mux.HandleFunc("GET /api/local/session-token", func(w http.ResponseWriter, r *http.Request) {
		token := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.RegisteredClaims{Issuer: issuer, Subject: localUser, ExpiresAt: jwt.NewNumericDate(time.Now().Add(sessionTTL))})
		token.Header["kid"] = sessionKeyID
		signed, err := token.SignedString(sessionKey)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		io.WriteString(w, signed)
	})

	// The control plane, for a subscriber.
	mux.HandleFunc("GET /api/chat/token", func(w http.ResponseWriter, r *http.Request) {
		token, expires, err := chatToken(auth.ChatServiceAudience, api.Token())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		reply(w, map[string]any{"key": token, "expires_at": expires.Format(time.RFC3339)})
	})
	mux.HandleFunc("GET /api/keys/chat", func(w http.ResponseWriter, r *http.Request) {
		reply(w, map[string]any{"key": freeKey, "is_free_tier": true, "expires_at": time.Now().Add(freeKeyTTL).Format(time.RFC3339)})
	})
	mux.HandleFunc("GET /api/chat/workspaces", func(w http.ResponseWriter, r *http.Request) { reply(w, map[string]any{"workspaces": []any{}}) })
	mux.HandleFunc("GET "+controlplane.SafeguardFlagsPath, func(w http.ResponseWriter, r *http.Request) { reply(w, map[string]any{"flags": []any{}}) })
	// The storage API trades the free key for the developer's, so it answers the harness alone.
	service := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(controlplane.HeaderServiceSecret) != storage.Secret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		storage.ServeHTTP(w, r)
	})
	mux.Handle("/api/sync/", service)
	mux.Handle("/api/storage/", service)
	mux.Handle("/api/config/", &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(public)
		r.Out.Header.Del("Authorization")
	}, ModifyResponse: func(r *http.Response) error {
		r.Header.Del("Access-Control-Allow-Origin")
		return nil
	}})

	for _, bucket := range []string{env["CHAT_ATTACHMENTS_BUCKET"], env["SEARCH_INDEXES_BUCKET"]} {
		mux.HandleFunc("/"+bucket+"/{key}", bucketstub.NewStore().Handle)
	}
	// A web page that rebinds its own name to loopback still sends that name.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != listenAddr {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Access-Control-Allow-Origin", webOrigin)
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, *")
		w.Header().Set("Access-Control-Allow-Methods", "*")
		w.Header().Set("Access-Control-Expose-Headers", "*")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		mux.ServeHTTP(w, r)
	}), nil
}

func reply(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(body)
}
