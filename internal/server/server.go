// Package server wires the harness and serves its HTTP API.
package server

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/confine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/connectors"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/jobs"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/pages"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/remoteimage"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/search"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
)

type harness struct {
	controlplane string
	auth         *auth.Authenticator
	store        *store.Store
	search       *search.Service
	models       *inference.Models
	pages        *pages.Reader
	attachments  *attach.Service
	archives     *archives.Service
	engine       *engine.Engine
	summaries    *summarize.Service
	metrics      *observability.Metrics
	// connectors signs in to and reaches the servers users connect, or is
	// nil when the harness is not configured to.
	connectors *connectors.Client
	// bunker reaches the chat accounts' Bunkers, or is nil when the harness
	// offers none (BUNKER_ENABLED unset or false).
	bunker bunker.Client
	// Cleanup must work even when new executions are disabled.
	bunkerCleanup bunker.Client
}

// listenAddr is the shim's upstream port in tinfoil-config.yml, which also
// sets every host this harness reaches.
const listenAddr = ":8081"

// Run starts the chat server and waits for shutdown.
func Run() {
	if err := confine.Undumpable(); err != nil {
		slog.Error("make the process undumpable", "error", err)
		os.Exit(1)
	}
	usageSecret := os.Getenv("USAGE_CONTEXT_SECRET")
	if usageSecret == "" {
		slog.Error("USAGE_CONTEXT_SECRET is required: without it every turn of a run bills as its own request")
		os.Exit(1)
	}
	controlplane := strings.TrimRight(os.Getenv("TINFOIL_CONTROLPLANE_URL"), "/")
	if controlplane == "" {
		slog.Error("TINFOIL_CONTROLPLANE_URL is required")
		os.Exit(1)
	}

	ctx, shutdown := context.WithCancel(context.Background())
	defer shutdown()
	engine.AttestWebSearch(ctx, usageSecret)
	scratch, err := archives.MeasuredScratch()
	if err != nil {
		slog.Error("prepare the temporary directory", "error", err)
		os.Exit(1)
	}
	h := &harness{models: &inference.Models{Controlplane: controlplane},
		controlplane: controlplane,
		store:        &store.Store{Reseals: jobs.New[store.ResealReport](store.ResealBudget, store.ResealRetention)}}

	if err := h.bootChat(ctx, usageSecret); err != nil {
		slog.Error("initialize chat service", "error", err)
		os.Exit(1)
	}
	go h.search.RunDeletionWorker(ctx)
	go h.store.RunAttachmentMaintenance(ctx)
	h.attachments = &attach.Service{Auth: h.auth, Models: h.models, Store: h.store, Pages: h.pages, Images: remoteimage.New()}
	h.store.Repair = h.attachments
	// Users sign in to their connectors through the client the harness
	// names by its metadata document, and come back to the web app.
	if clientID, redirect := os.Getenv("CONNECTOR_CLIENT_ID"), os.Getenv("CONNECTOR_REDIRECT_URL"); clientID != "" && redirect != "" {
		// With a proxy beside the harness, connectors are reached through
		// it alone, so a proxy that cannot be used stops the harness
		// rather than leave their requests to go out directly.
		if h.connectors, err = connectors.NewThroughProxy(clientID, redirect, os.Getenv("CONNECTOR_PROXY_URL")); err != nil {
			slog.Error("reach connectors through their proxy", "error", err)
			os.Exit(1)
		}
		h.connectors.ConfigureGitHub(os.Getenv("GITHUB_CONNECTOR_CLIENT_ID"), os.Getenv("GITHUB_CONNECTOR_CLIENT_SECRET"))
	} else {
		slog.Warn("connectors are off: CONNECTOR_CLIENT_ID and CONNECTOR_REDIRECT_URL are not both set")
	}
	h.engine = &engine.Engine{Safeguards: engine.NewSubmitter(os.Getenv("SAFEGUARDS_URL")), Store: h.store, Models: h.models, Attachments: h.attachments, Auth: h.auth, Summaries: h.summaries, Memory: engine.SystemMemory, Connectors: h.connectors}
	if err := h.bootBunker(os.Getenv); err != nil {
		slog.Error("initialize Bunkers", "error", err)
		os.Exit(1)
	}
	// Spoken conversations are carried by the voice harness beside this
	// one, when the enclave runs it.
	if h.engine.Voice, err = engine.NewVoice(os.Getenv("VOICE_URL"), usageSecret); err != nil {
		slog.Error("reach the voice harness", "error", err)
		os.Exit(1)
	}
	h.metrics = observability.New(h.engine.Live.Stats, h.engine.VoiceSessions)
	h.engine.Metrics = h.metrics
	h.store.LegacyProbes = h.metrics
	if available, total, err := engine.SystemMemory(); err != nil {
		slog.Error("read the enclave's memory; turns are admitted without a memory reserve", "error", err)
		h.engine.Memory = nil
	} else {
		slog.Info("enclave memory", "available", available, "total", total)
	}
	if _, err := os.Stat(convert.Path); err != nil {
		slog.Error("the image converter is missing; every image will be refused", "path", convert.Path, "error", err)
	}
	h.archives = &archives.Service{Scratch: scratch, CPClient: &http.Client{Transport: &auth.CallerTransport{Inner: http.DefaultTransport}}, Store: h.store, Attachments: h.attachments, Auth: h.auth, Controlplane: h.controlplane,
		Imports: jobs.New[archives.ImportReport](archives.ImportBudget, archives.ImportRetention)}

	srv := &http.Server{Addr: listenAddr, Handler: h.routes(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	stopped := make(chan struct{})
	go func() {
		<-stop
		defer close(stopped)
		h.engine.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
		h.engine.Wait(ctx)
		h.search.Flush(ctx)
	}()

	slog.Info("listening", "addr", listenAddr, "models", inference.Served(h.models.Offer.Get()), "safeguards", h.engine.Safeguards != nil)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		slog.Error("serve", "error", err)
		os.Exit(1)
	}
	<-stopped
}
