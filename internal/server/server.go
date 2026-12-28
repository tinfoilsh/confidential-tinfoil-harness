// Package server wires the harness and serves its HTTP API.
package server

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/confine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/connectors"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/pages"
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

const LocalDevAddr = "127.0.0.1:8091"

// Run starts the chat server and waits for shutdown.
func Run() {
	if handled, code := DispatchSubcommand(os.Args); handled {
		os.Exit(code)
	}
	asksSpawner := len(os.Args) == 2 && os.Args[1] == frontSubcommand
	if ids := os.Getenv(workerIDsVariable); !asksSpawner && ids != "" {
		if ids != uniqueWorkerIDs {
			slog.Error("unknown setting", "variable", workerIDsVariable, "value", ids, "want", uniqueWorkerIDs)
			os.Exit(1)
		}
		self, err := os.Executable()
		if err != nil {
			slog.Error("find executable", "error", err)
			os.Exit(1)
		}
		os.Exit(superviseFront(self))
	}

	if err := confine.Undumpable(); err != nil {
		slog.Error("make the process undumpable", "error", err)
		os.Exit(1)
	}

	ctx, shutdown := context.WithCancel(context.Background())
	defer shutdown()

	front, base, err := bootFrontCoordinator(ctx, asksSpawner)
	if err != nil {
		slog.Error("boot front coordinator", "error", err)
		os.Exit(1)
	}
	go base.search.RunDeletionWorker(ctx)
	go base.store.RunAttachmentMaintenance(ctx)
	front.Run(ctx)

	var voiceSrv *http.Server
	if front.voiceEnabled {
		voiceAddr := cmp.Or(os.Getenv("VOICE_INTERNAL_ADDR"), defaultVoiceInternalAddr)
		voiceSrv = &http.Server{Addr: voiceAddr, Handler: front.InternalVoiceHandler(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute}
		go func() {
			if serveErr := voiceSrv.ListenAndServe(); serveErr != http.ErrServerClosed {
				slog.Error("serve internal voice routes", "addr", voiceAddr, "error", serveErr)
				os.Exit(1)
			}
		}()
	}

	addr := listenAddr
	if auth.LocalDev {
		addr = LocalDevAddr
	}
	srv := &http.Server{Addr: addr, Handler: front.ExternalHandler(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	stopped := make(chan struct{})
	go func() {
		<-stop
		defer close(stopped)
		shutdown()
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var drain sync.WaitGroup
		drain.Go(func() { front.Shutdown(stopCtx) })
		_ = srv.Shutdown(stopCtx)
		if voiceSrv != nil {
			_ = voiceSrv.Shutdown(stopCtx)
		}
		drain.Wait()
	}()

	slog.Info("listening", "addr", addr, "models", inference.Served(base.models.Offer.Get()), "safeguards", os.Getenv("SAFEGUARDS_URL") != "", "worker_ids", asksSpawner)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		slog.Error("serve", "error", err)
		os.Exit(1)
	}
	<-stopped
}
