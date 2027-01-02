package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/confine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/connectors"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/jobs"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/observability"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/pages"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/remoteimage"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/search"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/spawn"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/summarize"
	tinfoil "github.com/tinfoilsh/tinfoil-go"
	"golang.org/x/sync/errgroup"
)

var (
	testAuthBuilder  func(*bootConfig, string, *controlplane.Client, *store.Store) (*auth.Authenticator, error)
	testModelBuilder func(*bootConfig, *harness, string, *controlplane.Client, *buckets.Client, *store.Rows)
)

const (
	workerSubcommand  = "worker"
	archiveSubcommand = "archive"
	cleanupSubcommand = "clean-scratch"
	frontSubcommand   = "front"

	softWorkerMemoryBytes  = 1536 << 20
	softArchiveMemoryBytes = 1536 << 20
	workerHeldBytes        = 256 << 20

	workerShutdownTimeout = 25 * time.Second
	webSearchBootTimeout  = 10 * time.Second
)

func runTenantWorker() int {
	confine.CloseExtraFiles(linkDescriptor, helperDescriptor)
	debug.SetMemoryLimit(softWorkerMemoryBytes)
	_ = time.Local.String()

	link, helper, cfg, err := openWorkerChannels()
	if err != nil {
		slog.Error("open tenant worker channels", "error", err)
		return 1
	}
	defer link.Close()
	defer helper.Close()

	urls := []string{
		cfg.getenv("TINFOIL_CONTROLPLANE_URL"),
		cfg.getenv("CLERK_ISSUER"),
		cfg.getenv("BUCKETS_URL"),
		cfg.getenv("SEARCH_BUCKETS_URL"),
		cfg.getenv("SAFEGUARDS_URL"),
		cfg.getenv("CONNECTOR_PROXY_URL"),
		cfg.getenv("VOICE_URL"),
	}
	if testAuthBuilder != nil {
		urls = append(urls, cfg.TestRouterURL, cfg.TestControlURL, cfg.TestIssuerURL)
	}
	ports := allowedTCPPorts(urls...)
	if err := confine.Worker(ports...); err != nil {
		slog.Error("confine tenant worker", "error", err)
		return 1
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h, err := buildTenantHarness(ctx, cancel, cfg, helper)
	if err != nil {
		slog.Error("boot tenant worker", "error", err)
		return 1
	}
	if err := link.Send(linkReady, nil); err != nil {
		return 1
	}
	boundScope, err := awaitBinding(link)
	if err != nil {
		return 1
	}

	return serveWorkerLoop(ctx, link, helper, h, boundScope, false)
}

func runArchiveWorker(scratchDir string) int {
	confine.CloseExtraFiles(linkDescriptor, helperDescriptor)
	debug.SetMemoryLimit(softArchiveMemoryBytes)
	_ = time.Local.String()

	if err := os.Mkdir(scratchDir, 0o700); err != nil {
		slog.Error("create archive scratch directory", "error", err)
		return 1
	}

	link, helper, cfg, err := openWorkerChannels()
	if err != nil {
		slog.Error("open archive worker channels", "error", err)
		return 1
	}
	defer link.Close()
	defer helper.Close()

	urls := []string{
		cfg.getenv("TINFOIL_CONTROLPLANE_URL"),
		cfg.getenv("CLERK_ISSUER"),
		cfg.getenv("BUCKETS_URL"),
	}
	if testAuthBuilder != nil {
		urls = append(urls, cfg.TestControlURL, cfg.TestIssuerURL)
	}
	ports := allowedTCPPorts(urls...)
	if err := confine.Archive(scratchDir, ports...); err != nil {
		slog.Error("confine archive worker", "error", err)
		return 1
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h, err := buildArchiveHarness(ctx, cfg, helper, scratchDir)
	if err != nil {
		slog.Error("boot archive worker", "error", err)
		return 1
	}
	if err := link.Send(linkReady, nil); err != nil {
		return 1
	}
	boundScope, err := awaitBinding(link)
	if err != nil {
		return 1
	}

	return serveWorkerLoop(ctx, link, helper, h, boundScope, true)
}

func openWorkerChannels() (*spawn.PacketConn, *helperClient, *bootConfig, error) {
	link, err := spawn.OpenPacketConn(os.NewFile(linkDescriptor, "link"))
	if err != nil {
		return nil, nil, nil, err
	}
	helper, err := newHelperClient(os.NewFile(helperDescriptor, "helper"))
	if err != nil {
		link.Close()
		return nil, nil, nil, err
	}
	kind, rawCfg, files, err := link.Receive()
	for _, f := range files {
		f.Close()
	}
	defer clear(rawCfg)
	if err != nil || kind != linkBoot {
		link.Close()
		helper.Close()
		return nil, nil, nil, fmt.Errorf("expected boot packet, got kind %d: %w", kind, err)
	}
	var cfg bootConfig
	if err := json.Unmarshal(rawCfg, &cfg); err != nil {
		link.Close()
		helper.Close()
		return nil, nil, nil, err
	}
	engine.SetInstanceID(cfg.InstanceID)
	if cfg.ConverterBinary != "" {
		convert.Path = cfg.ConverterBinary
	}
	convert.Runner = helper.Convert
	return link, helper, &cfg, nil
}

func awaitBinding(link *spawn.PacketConn) (string, error) {
	kind, payload, files, err := link.Receive()
	for _, f := range files {
		f.Close()
	}
	if err != nil || kind != linkBind || len(payload) == 0 {
		return "", errors.New("worker did not receive caller scope binding")
	}
	scope := string(payload)
	if err := link.Send(linkBound, nil); err != nil {
		return "", err
	}
	return scope, nil
}

func (h *harness) busy() bool {
	return h.engine.Busy() || h.store.Busy() || h.search.Busy() || h.archives.Busy()
}

func serveWorkerLoop(ctx context.Context, link *spawn.PacketConn, helper *helperClient, h *harness, boundScope string, archiveOnly bool) int {
	observability.ServeLogs(os.Stderr)
	var inFlight atomic.Int32
	var base http.Handler
	if archiveOnly {
		mux := http.NewServeMux()
		mux.HandleFunc("POST /v1/import", rescuedHandler("POST /v1/import", h.archives.HandleImport))
		mux.HandleFunc("POST /v1/export", rescuedHandler("POST /v1/export", h.archives.HandleExport))
		mux.HandleFunc("POST /v1/import/status", rescuedHandler("POST /v1/import/status", h.jsonRoute(routeSpec{
			path:    "/v1/import/status",
			public:  false,
			key:     false,
			handler: decoded(h.archives.ImportStatus),
		})))
		base = mux
	} else {
		base = h.routes()
	}

	var gaugeMu sync.Mutex
	gaugePoke := make(chan struct{}, 1)
	pokeGauges := func() {
		select {
		case gaugePoke <- struct{}{}:
		default:
		}
	}
	reportGauges := func() {
		if archiveOnly || h.engine == nil {
			return
		}
		gaugeMu.Lock()
		defer gaugeMu.Unlock()
		active, queued, held := h.engine.Live.Stats()
		helper.ReportMetrics(metricsReport{
			Gauges: true,
			Active: active,
			Queued: queued,
			Held:   held,
			Voice:  h.engine.VoiceSessions(),
		})
	}
	if !archiveOnly && h.engine != nil {
		h.engine.Live.OnChange = pokeGauges
		if h.metrics != nil {
			h.metrics.Forward = func(ev observability.Event) {
				helper.ReportMetrics(metricsReport{Event: &ev})
				pokeGauges()
			}
		}
		go func() {
			defer func() { api.Rescued("worker metrics gauges", recover()) }()
			for {
				select {
				case <-ctx.Done():
					return
				case <-gaugePoke:
					reportGauges()
				}
			}
		}()
	}

	scoped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var ack net.Conn
		if pc, ok := r.Context().Value(proxiedConnContextKey{}).(*proxiedConn); ok && pc != nil {
			ack = pc.takeAck()
		}
		var onDelivered func()
		if ack != nil {
			r = r.WithContext(engine.WithDeliveryConfirm(r.Context(), func(cb func()) {
				onDelivered = cb
			}))
		}
		inFlight.Add(1)
		handedOff := false
		defer func() {
			if !handedOff {
				if ack != nil {
					_ = ack.Close()
				}
				inFlight.Add(-1)
				reportGauges()
			}
		}()
		if r.URL.Path != voiceCredentialPath && r.URL.Path != voiceReplyPath && r.URL.Path != engine.VoiceRealtimePath {
			if p, err := h.auth.Authenticate(r, true); err == nil && p.Scope() != boundScope {
				w.Header().Set("Connection", "close")
				_ = http.NewResponseController(w).SetReadDeadline(time.Now())
				api.Respond(w, nil, api.Err(403, "UNAUTHENTICATED", "Request caller does not match isolated worker scope"))
				return
			}
		}
		base.ServeHTTP(w, r)
		if ack != nil && onDelivered != nil {
			handedOff = true
			cb := onDelivered
			go func() {
				defer func() { api.Rescued("worker delivery confirm", recover()) }()
				defer func() {
					_ = ack.Close()
					inFlight.Add(-1)
					reportGauges()
				}()
				_ = ack.SetReadDeadline(time.Now().Add(deliveryAckTimeout))
				var buf [1]byte
				if n, _ := ack.Read(buf[:]); n == 1 && buf[0] == deliveryConfirmedByte {
					cb()
				}
			}()
		}
	})

	listener := newChanListener()
	srv := &http.Server{
		Handler:           scoped,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       time.Minute,
		ConnContext: func(baseCtx context.Context, c net.Conn) context.Context {
			if pc, ok := c.(*proxiedConn); ok {
				return context.WithValue(baseCtx, proxiedConnContextKey{}, pc)
			}
			return baseCtx
		},
	}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(listener)
	}()

	shutdown := func() {
		listener.Close()
		if h.engine != nil {
			h.engine.Stop()
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), workerShutdownTimeout)
		defer cancel()
		_ = srv.Shutdown(stopCtx)
		if h.engine != nil {
			h.engine.Wait(stopCtx)
		}
		if h.search != nil {
			h.search.Flush(stopCtx)
		}
		reportGauges()
		<-serveDone
	}

	for {
		kind, _, files, err := link.Receive()
		if err != nil {
			for _, f := range files {
				f.Close()
			}
			shutdown()
			if errors.Is(err, io.EOF) {
				return 0
			}
			return 1
		}
		switch kind {
		case linkRequest:
			if len(files) < 1 || len(files) > 2 {
				for _, f := range files {
					f.Close()
				}
				_ = link.Send(linkStillBusy, nil)
				continue
			}
			conn, connErr := net.FileConn(files[0])
			files[0].Close()
			var ackConn net.Conn
			if len(files) == 2 {
				var ackErr error
				ackConn, ackErr = net.FileConn(files[1])
				files[1].Close()
				if ackErr != nil && connErr == nil {
					conn.Close()
					_ = link.Send(linkStillBusy, nil)
					continue
				}
			}
			if connErr != nil {
				if ackConn != nil {
					ackConn.Close()
				}
				_ = link.Send(linkStillBusy, nil)
				continue
			}
			if !listener.Offer(&proxiedConn{Conn: conn, ack: ackConn}) {
				_ = link.Send(linkStillBusy, nil)
				continue
			}
			_ = link.Send(linkAccepted, nil)
		case linkIdleCheck:
			for _, f := range files {
				f.Close()
			}
			if inFlight.Load() == 0 && !h.busy() {
				flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				if h.search != nil {
					h.search.Flush(flushCtx)
				}
				cancel()
				_ = link.Send(linkExiting, nil)
				shutdown()
				return 0
			}
			reportGauges()
			_ = link.Send(linkStillBusy, nil)
		case linkShutdown:
			for _, f := range files {
				f.Close()
			}
			shutdown()
			_ = link.Send(linkExited, nil)
			return 0
		default:
			for _, f := range files {
				f.Close()
			}
		}
	}
}

func buildAuthenticator(ctx context.Context, cfg *bootConfig, controlplaneURL string, cp *controlplane.Client, s *store.Store) (*auth.Authenticator, error) {
	if testAuthBuilder != nil && cfg.TestRouterURL != "" {
		return testAuthBuilder(cfg, controlplaneURL, cp, s)
	}
	return auth.New(ctx, cfg.getenv("CLERK_ISSUER"), controlplaneURL, cp.SafeguardFlags, cp.TradeFreeKey, s.InferenceToken)
}

func buildTenantHarness(ctx context.Context, cancelWorker context.CancelFunc, cfg *bootConfig, helper *helperClient) (*harness, error) {
	usageSecret := cfg.getenv("USAGE_CONTEXT_SECRET")
	controlplaneURL := strings.TrimRight(cfg.getenv("TINFOIL_CONTROLPLANE_URL"), "/")
	if usageSecret == "" || controlplaneURL == "" {
		return nil, errors.New("missing required worker configuration")
	}

	h := &harness{
		controlplane: controlplaneURL,
		models:       &inference.Models{Controlplane: controlplaneURL},
		store:        &store.Store{Reseals: jobs.New[store.ResealReport](store.ResealBudget, store.ResealRetention)},
	}

	secret := cfg.getenv("SYNC_ENCLAVE_SECRET")
	bucketsURL, bucket := cfg.getenv("BUCKETS_URL"), cfg.getenv("CHAT_ATTACHMENTS_BUCKET")
	searchURL, searchBucket := cfg.getenv("SEARCH_BUCKETS_URL"), cfg.getenv("SEARCH_INDEXES_BUCKET")
	apiKey, embedModel := cfg.getenv("TINFOIL_API_KEY"), cfg.getenv("EMBEDDING_MODEL")
	summaryModel, longSummaryModel := cfg.getenv("SUMMARY_MODEL"), cfg.getenv("LONG_SUMMARY_MODEL")
	contextDevKey := cfg.getenv("CONTEXT_DEV_API_KEY")

	bk := buckets.NewClient(bucketsURL, bucket, &http.Client{Timeout: bucketsTimeout})
	if !bk.Configured() {
		return nil, fmt.Errorf("CHAT_ATTACHMENTS_BUCKET %q is not a valid bucket name", bucket)
	}
	sbk := buckets.NewClient(searchURL, searchBucket, &http.Client{Timeout: bucketsTimeout})
	if !sbk.Configured() {
		return nil, fmt.Errorf("SEARCH_INDEXES_BUCKET %q is not a valid bucket name", searchBucket)
	}

	cp := controlplane.NewClient(controlplaneURL, &http.Client{Timeout: controlplaneTimeout}, controlplane.WithServiceSecret(secret))
	rows := &store.Rows{Controlplane: cp, Buckets: bk}
	if testModelBuilder != nil && cfg.TestRouterURL != "" {
		authenticator, err := buildAuthenticator(ctx, cfg, controlplaneURL, cp, h.store)
		if err != nil {
			return nil, err
		}
		h.auth = authenticator
		testModelBuilder(cfg, h, usageSecret, cp, sbk, rows)
	} else {
		for _, required := range []struct{ name, value string }{
			{"SYNC_ENCLAVE_SECRET", secret},
			{"TINFOIL_API_KEY", apiKey},
			{"EMBEDDING_MODEL", embedModel},
			{"SUMMARY_MODEL", summaryModel},
			{"LONG_SUMMARY_MODEL", longSummaryModel},
			{"CONTEXT_DEV_API_KEY", contextDevKey},
		} {
			if required.value == "" {
				return nil, fmt.Errorf("%s is required", required.name)
			}
		}
		var (
			authenticator *auth.Authenticator
			attested      *tinfoil.RouterHTTPClient
			g             errgroup.Group
		)
		// Signing keys and the catalog keep refreshing under ctx until the worker
		// exits, while any startup failure cancels ctx immediately across siblings.
		bootStep := func(fn func() error) {
			g.Go(func() error {
				if stepErr := fn(); stepErr != nil {
					if cancelWorker != nil {
						cancelWorker()
					}
					return stepErr
				}
				return nil
			})
		}
		bootStep(func() error {
			var authErr error
			authenticator, authErr = buildAuthenticator(ctx, cfg, controlplaneURL, cp, h.store)
			return authErr
		})
		bootStep(func() error {
			return h.models.BootAt(ctx, cfg.getenv("TINFOIL_ROUTER_ENCLAVE"), usageSecret)
		})
		bootStep(func() error {
			var routerErr error
			attested, routerErr = inference.NewRouter(ctx)
			return routerErr
		})
		g.Go(func() error {
			wsCtx, cancel := context.WithTimeout(ctx, webSearchBootTimeout)
			defer cancel()
			engine.AttestWebSearchAt(wsCtx, cfg.getenv("TINFOIL_TOOLS_ENCLAVE"), usageSecret)
			return nil
		})
		if err := g.Wait(); err != nil {
			return nil, err
		}
		h.auth = authenticator
		embedder, err := inference.NewEmbedder(attested, apiKey, embedModel)
		if err != nil {
			return nil, err
		}
		account, err := inference.NewAccount(attested, apiKey, h.models.Services["router"])
		if err != nil {
			return nil, err
		}
		h.summaries = summarize.New(account, &h.models.Catalog, summaryModel, longSummaryModel)
		h.pages = pages.New(contextDevKey)
		h.search = search.New(cp, sbk, embedder, rows)
	}

	rows.Index = h.search
	h.store.Controlplane, h.store.Buckets, h.store.Rows, h.store.Search = cp, bk, rows, h.search
	h.attachments = &attach.Service{Auth: h.auth, Models: h.models, Store: h.store, Pages: h.pages, Images: remoteimage.New()}
	h.store.Repair = h.attachments

	var err error
	// Users sign in to their connectors through the client the harness
	// names by its metadata document, and come back to the web app.
	if clientID, redirect := cfg.getenv("CONNECTOR_CLIENT_ID"), cfg.getenv("CONNECTOR_REDIRECT_URL"); clientID != "" && redirect != "" {
		// With a proxy beside the harness, connectors are reached through
		// it alone, so a proxy that cannot be used stops the harness
		// rather than leave their requests to go out directly.
		if h.connectors, err = connectors.NewThroughProxy(clientID, redirect, cfg.getenv("CONNECTOR_PROXY_URL")); err != nil {
			return nil, err
		}
		h.connectors.ConfigureGitHub(cfg.getenv("GITHUB_CONNECTOR_CLIENT_ID"), cfg.getenv("GITHUB_CONNECTOR_CLIENT_SECRET"))
	}

	h.engine = &engine.Engine{
		Safeguards:  engine.NewSubmitter(cfg.getenv("SAFEGUARDS_URL")),
		Store:       h.store,
		Models:      h.models,
		Attachments: h.attachments,
		Auth:        h.auth,
		Summaries:   h.summaries,
		Memory:      engine.SystemMemory,
		Connectors:  h.connectors,
	}
	if _, _, memErr := engine.SystemMemory(); memErr != nil {
		h.engine.Memory = nil
	}
	h.engine.Live.SetHeldLimits(workerHeldBytes, workerHeldBytes)
	if testAuthBuilder != nil && cfg.TestHeldTTL > 0 {
		h.engine.Live.SetHeldTTL(cfg.TestHeldTTL)
	}
	if err := h.bootBunkerWithDial(cfg.getenv, helper.DialBunker); err != nil {
		return nil, err
	}
	// Spoken conversations are carried by the voice harness beside this
	// one, when the enclave runs it.
	if h.engine.Voice, err = engine.NewVoice(cfg.getenv("VOICE_URL"), usageSecret); err != nil {
		return nil, err
	}
	if h.engine.Voice != nil {
		h.engine.Voice.AdmitGlobal = helper.AdmitVoice
		h.engine.Voice.ReleaseGlobal = helper.ReleaseVoice
	}
	h.metrics = observability.New(h.engine.Live.Stats, h.engine.VoiceSessions)
	h.engine.Metrics = h.metrics
	h.store.LegacyProbes = h.metrics
	h.store.DocumentMetrics, rows.DocumentMetrics = h.metrics, h.metrics

	// Share routes (/v1/threads/share*, /v1/shares/open) use h.archives without scratch files.
	h.archives = &archives.Service{
		CPClient:     &http.Client{Transport: &auth.CallerTransport{Inner: http.DefaultTransport}},
		Store:        h.store,
		Attachments:  h.attachments,
		Auth:         h.auth,
		Controlplane: h.controlplane,
		Imports:      jobs.New[archives.ImportReport](archives.ImportBudget, archives.ImportRetention),
	}
	return h, nil
}

func buildArchiveHarness(ctx context.Context, cfg *bootConfig, helper *helperClient, scratchDir string) (*harness, error) {
	controlplaneURL := strings.TrimRight(cfg.getenv("TINFOIL_CONTROLPLANE_URL"), "/")
	secret := cfg.getenv("SYNC_ENCLAVE_SECRET")
	bucketsURL, bucket := cfg.getenv("BUCKETS_URL"), cfg.getenv("CHAT_ATTACHMENTS_BUCKET")
	if controlplaneURL == "" || secret == "" {
		return nil, errors.New("missing required archive worker configuration")
	}

	h := &harness{
		controlplane: controlplaneURL,
		models:       &inference.Models{Controlplane: controlplaneURL},
		store:        &store.Store{},
	}
	cp := controlplane.NewClient(controlplaneURL, &http.Client{Timeout: controlplaneTimeout}, controlplane.WithServiceSecret(secret))
	authenticator, err := buildAuthenticator(ctx, cfg, controlplaneURL, cp, h.store)
	if err != nil {
		return nil, err
	}
	h.auth = authenticator
	bk := buckets.NewClient(bucketsURL, bucket, &http.Client{Timeout: bucketsTimeout})
	if !bk.Configured() {
		return nil, fmt.Errorf("CHAT_ATTACHMENTS_BUCKET %q is not a valid bucket name", bucket)
	}
	rows := &store.Rows{Controlplane: cp, Buckets: bk}
	h.store.Controlplane, h.store.Buckets, h.store.Rows = cp, bk, rows
	h.attachments = &attach.Service{Auth: h.auth, Models: h.models, Store: h.store}
	h.store.Repair = h.attachments
	h.archives = &archives.Service{
		Scratch:          archives.NewRemoteScratch(scratchDir, cfg.ScratchSize, helper),
		CPClient:         &http.Client{Transport: &auth.CallerTransport{Inner: http.DefaultTransport}},
		Store:            h.store,
		Attachments:      h.attachments,
		Auth:             h.auth,
		Controlplane:     controlplaneURL,
		Imports:          jobs.New[archives.ImportReport](archives.ImportBudget, cmp.Or(cfg.ImportRetention, archives.ImportRetention)),
		Delegated:        true,
		ClaimCloudImport: helper.ClaimCloudImport,
		CloudImportEnded: helper.CloudImportEnded,
	}
	return h, nil
}
