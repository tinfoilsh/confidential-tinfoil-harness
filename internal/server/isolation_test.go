package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"io"
	"maps"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/attach"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets/bucketstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane/cpstub"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/engine"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/search"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/spawn"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

func init() {
	testAuthBuilder = func(cfg *bootConfig, controlplaneURL string, cp *controlplane.Client, s *store.Store) (*auth.Authenticator, error) {
		pub := ed25519.PublicKey(cfg.TestChatPubKey)
		return auth.Configured(auth.Config{
			Verify: func(_ context.Context, token string) (string, error) {
				if !strings.HasPrefix(token, "clerk-") {
					return "", errors.New("invalid session")
				}
				sub := strings.TrimPrefix(token, "clerk-")
				if sub == "" {
					return "", errors.New("missing subject")
				}
				return sub, nil
			},
			ChatKeys:     func(*jwt.Token) (any, error) { return pub, nil },
			ChatIssuer:   cfg.TestIssuerURL,
			Client:       &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
			Controlplane: controlplaneURL,
			Flags:        cp.SafeguardFlags,
			FreeKeys:     cp.TradeFreeKey,
			ForInference: s.InferenceToken,
		}), nil
	}
	testModelBuilder = func(cfg *bootConfig, h *harness, usageSecret string, cp *controlplane.Client, sbk *buckets.Client, rows *store.Rows) {
		routerClient := &http.Client{Transport: &auth.CallerTransport{Inner: http.DefaultTransport, UsageSecret: usageSecret}}
		routerSvc := &inference.Service{URL: strings.TrimRight(cfg.TestRouterURL, "/"), Client: routerClient}
		h.models.Services = map[string]*inference.Service{"router": routerSvc}
		m := &inference.Model{Name: "kimi-k3", Endpoint: routerSvc.URL + "/v1/chat/completions", Client: routerClient}
		h.models.Offer.Set([]*inference.Model{m})
		h.models.Auto = m
		h.models.Catalog.Set(&domain.Catalog{
			Models:  []api.Object{{"modelName": "kimi-k3", "name": "Kimi K3", "budgetWindow": 8192, "multimodal": true, "chatConfig": api.Object{}}},
			Prompt:  "You are {MODEL_NAME}. {USER_PREFERENCES}",
			Presets: domain.BuiltInPresets(),
		})
		if cfg.TestImageRead > 0 {
			attach.ImageRequestRead = cfg.TestImageRead
		}
		h.search = search.New(cp, sbk, nil, rows)
	}
}

type isolatedEnv struct {
	front        *Front
	external     *httptest.Server
	internal     *httptest.Server
	scratchDir   string
	storage      *cpstub.Store
	key          auth.ContentKey
	voiceSidecar *httptest.Server
}

func newIsolatedFront(t *testing.T, upstream http.HandlerFunc, opts func(*frontOptions)) *isolatedEnv {
	t.Helper()
	watchContract(t)
	if upstream == nil {
		upstream = func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"isolated reply\"}}]}\n\ndata: [DONE]\n\n")
		}
	}
	modelServer := httptest.NewServer(upstream)
	t.Cleanup(modelServer.Close)

	storage := cpstub.New()
	storage.Secret = testStorageSecret
	storage.TradeFreeKey = func(key string) (string, *controlplane.Error) {
		if key != "free_anonymous-key" {
			return "", &controlplane.Error{StatusCode: http.StatusNotFound}
		}
		return key, nil
	}
	storage.RenewChatToken = renewChatToken
	storage.FreeChatTurn = func(string, string, string, bool) (int, *controlplane.Error) {
		return 10, nil
	}

	cp := httptest.NewServer(unflagged(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/sync/") || strings.HasPrefix(r.URL.Path, "/api/storage/") {
			storage.ServeHTTP(w, r)
			return
		}
		if r.URL.Path != "/api/shim/validate-key" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var in api.Object
		_ = json.NewDecoder(r.Body).Decode(&in)
		if api.Str(in["api_key"]) == testAPIKey {
			_, _ = io.WriteString(w, `{"ok":true}`)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(cp.Close)

	bk := bucketstub.NewStore()
	attMux := http.NewServeMux()
	attMux.HandleFunc("/"+testBucket+"/{key}", bk.Handle)
	bkServer := httptest.NewServer(attMux)
	t.Cleanup(bkServer.Close)

	sbk := bucketstub.NewStore()
	searchMux := http.NewServeMux()
	searchMux.HandleFunc("/"+testSearchBucket+"/{key}", sbk.Handle)
	searchServer := httptest.NewServer(searchMux)
	t.Cleanup(searchServer.Close)

	voiceSidecar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == engine.VoiceRealtimePath && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			w.Header().Set("Upgrade", "websocket")
			w.Header().Set("Connection", "Upgrade")
			w.Header().Set("Sec-WebSocket-Protocol", engine.VoiceProtocol)
			w.WriteHeader(http.StatusSwitchingProtocols)
			conn, rw, err := http.NewResponseController(w).Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			buf := make([]byte, 64)
			n, err := rw.Read(buf)
			if err == nil && n > 0 {
				_, _ = conn.Write([]byte("echo:" + string(buf[:n])))
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(voiceSidecar.Close)

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	scratchDir := t.TempDir()
	spawnerEnd, frontEnd, err := spawn.RawPair()
	if err != nil {
		t.Fatal(err)
	}
	spawnerDone := make(chan error, 1)
	go func() {
		spawnerDone <- spawn.Serve(spawnerEnd, spawn.Commands{
			Self:        self,
			WorkerArg:   workerSubcommand,
			ArchiveArg:  archiveSubcommand,
			CleanupArg:  cleanupSubcommand,
			Converter:   convert.Path,
			ScratchRoot: scratchDir,
		}, false)
	}()
	starter, err := spawn.NewClient(frontEnd)
	if err != nil {
		t.Fatal(err)
	}

	cpClient := controlplane.NewClient(cp.URL, cp.Client(), controlplane.WithServiceSecret(testStorageSecret))
	frontStore := &store.Store{
		Controlplane: cpClient,
		Buckets:      buckets.NewClient(bkServer.URL, testBucket, nil),
		Rows:         &store.Rows{Controlplane: cpClient, Buckets: buckets.NewClient(bkServer.URL, testBucket, nil)},
	}
	authenticator := testAuth(cp)
	scratch := archives.NewScratch(scratchDir, 64<<20)

	pubKey := []byte(testChatKeys().Public().(ed25519.PublicKey))
	fOpts := frontOptions{
		boot: bootConfig{
			InstanceID:      engine.InstanceID(),
			ScratchSize:     scratch.Size(),
			TestRouterURL:   modelServer.URL,
			TestControlURL:  cp.URL,
			TestIssuerURL:   testChatIssuer,
			TestChatPubKey:  pubKey,
			AllowLocalDial:  true,
			ConverterBinary: convert.Path,
			Env: map[string]string{
				"USAGE_CONTEXT_SECRET":     "test-usage-secret",
				"TINFOIL_CONTROLPLANE_URL": cp.URL,
				"SYNC_ENCLAVE_SECRET":      testStorageSecret,
				"BUCKETS_URL":              bkServer.URL,
				"CHAT_ATTACHMENTS_BUCKET":  testBucket,
				"SEARCH_BUCKETS_URL":       searchServer.URL,
				"SEARCH_INDEXES_BUCKET":    testSearchBucket,
				"TINFOIL_API_KEY":          "tk_service",
				"EMBEDDING_MODEL":          "test-embed",
				"SUMMARY_MODEL":            "kimi-k3",
				"LONG_SUMMARY_MODEL":       "kimi-k3",
				"CONTEXT_DEV_API_KEY":      "ctx-key",
				"VOICE_URL":                voiceSidecar.URL,
			},
		},
		starter:      starter,
		auth:         authenticator,
		store:        frontStore,
		scratch:      scratch,
		maxWorkers:   16,
		spareWorkers: 1,
		workerIdle:   time.Minute,
		anonIdle:     time.Minute,
	}
	if opts != nil {
		opts(&fOpts)
	}

	front := newFront(fOpts)
	ctx, cancel := context.WithCancel(context.Background())
	front.Run(ctx)

	external := httptest.NewServer(front.ExternalHandler())
	internal := httptest.NewServer(front.InternalVoiceHandler())

	t.Cleanup(func() {
		internal.Close()
		external.Close()
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		front.Shutdown(stopCtx)
		_ = starter.Close()
		select {
		case <-spawnerDone:
		case <-time.After(5 * time.Second):
			t.Error("spawner did not exit")
		}
	})

	key := randomKey()
	return &isolatedEnv{
		front:        front,
		external:     external,
		internal:     internal,
		scratchDir:   scratchDir,
		storage:      storage,
		key:          key,
		voiceSidecar: voiceSidecar,
	}
}

func (e *isolatedEnv) post(t *testing.T, server *httptest.Server, path string, body any, user string) *http.Response {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(http.MethodPost, server.URL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	signIn(req, user)
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func (e *isolatedEnv) workerPID(scope string) int {
	e.front.mu.Lock()
	defer e.front.mu.Unlock()
	w := e.front.tenants[scope]
	if w == nil || w.dead {
		return 0
	}
	return w.proc.PID
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// Front must register the exact same external route set as a worker harness so
// no endpoint added to the protocol is ever missing from the front coordinator.
func TestFrontRegistersEveryHarnessRoute(t *testing.T) {
	h, _, _ := testChatHarness(t, nil)
	enableMetrics(h)
	f := newFront(frontOptions{})
	want := slices.Sorted(maps.Keys(h.handlers()))
	got := slices.Sorted(maps.Keys(f.routesMap(true)))
	if !slices.Equal(got, want) {
		t.Fatalf("front routes differ from harness routes:\nfront:   %v\nharness: %v", got, want)
	}
}

// Each user is served by a distinct worker OS process, and killing one user's
// worker mid-turn does not interrupt another user's concurrent streaming turn.
func TestEachCallerGetsOwnWorkerProcessAndCrashIsolatesFault(t *testing.T) {
	aliceRelease := make(chan struct{})
	bobStarted := make(chan struct{})
	bobRelease := make(chan struct{})

	env := newIsolatedFront(t, func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		if strings.Contains(string(raw), "alice-question") {
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"alice-part\"}}]}\n\n")
			flusher.Flush()
			<-aliceRelease
			return
		}
		if strings.Contains(string(raw), "bob-question") {
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"bob-first \"}}]}\n\n")
			flusher.Flush()
			close(bobStarted)
			<-bobRelease
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"bob-second\"}}]}\n\ndata: [DONE]\n\n")
			flusher.Flush()
			return
		}
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"recovered\"}}]}\n\ndata: [DONE]\n\n")
	}, nil)

	// Open sessions for Alice and Bob to bind each to an isolated worker process.
	for _, user := range []string{"alice", "bob"} {
		resp := env.post(t, env.external, "/v1/session", api.Object{}, user)
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("open %s session: HTTP %d", user, resp.StatusCode)
		}
	}

	alicePID := env.workerPID("user:alice")
	bobPID := env.workerPID("user:bob")
	if alicePID == 0 || bobPID == 0 || alicePID == bobPID || alicePID == os.Getpid() || bobPID == os.Getpid() {
		t.Fatalf("expected distinct child worker PIDs (self=%d, alice=%d, bob=%d)", os.Getpid(), alicePID, bobPID)
	}

	// Start concurrent turns for Alice and Bob.
	aliceTurn := localInput("", nil)
	aliceTurn["content"] = "alice-question"
	aliceDone := make(chan error, 1)
	go func() {
		resp := env.post(t, env.external, "/v1/threads/turn", aliceTurn, "alice")
		defer resp.Body.Close()
		_, err := io.ReadAll(resp.Body)
		aliceDone <- err
	}()

	type bobResult struct {
		status int
		body   string
	}
	bobTurn := localInput("", nil)
	bobTurn["content"] = "bob-question"
	bobDone := make(chan bobResult, 1)
	go func() {
		resp := env.post(t, env.external, "/v1/threads/turn", bobTurn, "bob")
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		bobDone <- bobResult{status: resp.StatusCode, body: string(data)}
	}()

	<-bobStarted
	// Kill Alice's worker OS process while Bob's turn is actively streaming.
	if err := syscall.Kill(alicePID, syscall.SIGKILL); err != nil {
		t.Fatalf("kill Alice's worker %d: %v", alicePID, err)
	}
	close(aliceRelease)
	<-aliceDone

	// Bob's turn in Bob's worker process must finish intact.
	close(bobRelease)
	bob := <-bobDone
	if bob.status != http.StatusOK || !strings.Contains(bob.body, "bob-first ") || !strings.Contains(bob.body, "bob-second") || !strings.Contains(bob.body, "RUN_FINISHED") {
		t.Fatalf("Bob's turn was disturbed by Alice's worker crash (HTTP %d): %s", bob.status, bob.body)
	}
	if env.workerPID("user:bob") != bobPID {
		t.Fatalf("Bob's worker PID changed from %d to %d", bobPID, env.workerPID("user:bob"))
	}

	// Alice's next request transparently gets a brand-new isolated worker process.
	recoveryTurn := localInput("", nil)
	recoveryTurn["content"] = "follow-up"
	resp := env.post(t, env.external, "/v1/threads/turn", recoveryTurn, "alice")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	newAlicePID := env.workerPID("user:alice")
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "recovered") || newAlicePID == 0 || newAlicePID == alicePID || newAlicePID == bobPID {
		t.Fatalf("Alice recovery failed (HTTP %d, oldPID=%d, newPID=%d): %s", resp.StatusCode, alicePID, newAlicePID, body)
	}
}

// A worker bound to Alice refuses a request carrying Bob's credentials even if
// injected directly over Alice's worker link.
func TestBoundWorkerRefusesAnotherCallersRequest(t *testing.T) {
	// Disable contractCheck for the synthetic 403 injection on /v1/session if needed,
	// since /v1/session declares 401/503 refusals; use /v1/projects/list which declares 403.
	env := newIsolatedFront(t, nil, nil)
	resp := env.post(t, env.external, "/v1/session", api.Object{}, "alice")
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()

	env.front.mu.Lock()
	aliceWorker := env.front.tenants["user:alice"]
	env.front.mu.Unlock()
	if aliceWorker == nil {
		t.Fatal("Alice worker not running")
	}

	// Directly proxy a request signed as Bob onto Alice's worker handle.
	req := httptest.NewRequest(http.MethodPost, "http://harness/v1/projects/list", strings.NewReader(`{"key":"`+keyBase64(randomKey())+`"}`))
	req.Header.Set("Content-Type", "application/json")
	signIn(req, "bob")
	rec := httptest.NewRecorder()
	env.front.proxyTo(rec, req, aliceWorker)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("Alice's worker answered Bob's injected request with HTTP %d: %s", rec.Code, rec.Body.String())
	}
}

// Image uploads inside a confined worker delegate image-convert execution
// through the front's converter broker and return valid model copies.
func TestConfinedWorkerConvertsUploadedImagesThroughBroker(t *testing.T) {
	env := newIsolatedFront(t, nil, nil)

	img := image.NewRGBA(image.Rect(0, 0, 64, 48))
	for y := range 48 {
		for x := range 64 {
			img.Set(x, y, color.RGBA{R: 40, G: 120, B: 200, A: 255})
		}
	}
	var pngBuf bytes.Buffer
	if err := png.Encode(&pngBuf, img); err != nil {
		t.Fatal(err)
	}

	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	part, err := writer.CreateFormFile("file", "sample.png")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = part.Write(pngBuf.Bytes())
	_ = writer.Close()

	req, err := http.NewRequest(http.MethodPost, env.external.URL+"/v1/attachments/upload", &form)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	signIn(req, "alice")
	resp, err := env.external.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var uploaded struct {
		Attachment struct {
			Kind      string `json:"kind"`
			Thumbnail string `json:"thumbnail"`
		} `json:"attachment"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &uploaded) != nil || uploaded.Attachment.Kind != "image" || uploaded.Attachment.Thumbnail == "" {
		t.Fatalf("image upload in isolated worker failed (HTTP %d): %s", resp.StatusCode, raw)
	}
}

// Archive imports and exports run in dedicated single-use worker processes whose
// isolated scratch directories and byte quotas are reclaimed when finished.
func TestArchivesRunInSingleUseProcessesAndCleanScratch(t *testing.T) {
	env := newIsolatedFront(t, nil, func(opts *frontOptions) {
		opts.importRetention = 200 * time.Millisecond
	})

	exportBytes, err := os.ReadFile(filepath.Join("testdata", "chatgpt-export.zip"))
	if err != nil {
		t.Fatal(err)
	}
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	_ = writer.WriteField("options", `{"target":"device"}`)
	filePart, err := writer.CreateFormFile("file", "chatgpt-export.zip")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = filePart.Write(exportBytes)
	_ = writer.Close()

	req, err := http.NewRequest(http.MethodPost, env.external.URL+"/v1/import", &form)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	signIn(req, "alice")
	resp, err := env.external.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	imported, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(imported), `"thread":{`) || !strings.Contains(string(imported), `"done":{`) {
		t.Fatalf("device import in isolated archive worker failed (HTTP %d): %s", resp.StatusCode, imported)
	}
	if !env.front.scratch.Empty() {
		t.Fatal("front scratch quota was not released after archive worker completed")
	}
	entries, err := os.ReadDir(env.scratchDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("archive worker left files in scratch root: %v", entries)
	}

	// Register a content key and run a cloud import in a separate archive worker,
	// then poll /v1/import/status through the front coordinator.
	regResp := env.post(t, env.external, "/v1/keys/register", api.Object{
		"key":             keyBase64(env.key),
		"if_match":        "*",
		"created_via":     "passkey",
		"idempotency_key": "cloud-import-key",
		"initial_bundle":  testBundle("AQID"),
	}, "alice")
	regBody, _ := io.ReadAll(regResp.Body)
	regResp.Body.Close()
	if regResp.StatusCode != http.StatusOK {
		t.Fatalf("register content key: HTTP %d %s", regResp.StatusCode, regBody)
	}

	var cloudForm bytes.Buffer
	cloudWriter := multipart.NewWriter(&cloudForm)
	_ = cloudWriter.WriteField("options", `{"target":"cloud","key":"`+keyBase64(env.key)+`"}`)
	cloudPart, err := cloudWriter.CreateFormFile("file", "chatgpt-export.zip")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = cloudPart.Write(exportBytes)
	_ = cloudWriter.Close()

	cloudReq, err := http.NewRequest(http.MethodPost, env.external.URL+"/v1/import", &cloudForm)
	if err != nil {
		t.Fatal(err)
	}
	cloudReq.Header.Set("Content-Type", cloudWriter.FormDataContentType())
	signIn(cloudReq, "alice")
	cloudResp, err := env.external.Client().Do(cloudReq)
	if err != nil {
		t.Fatal(err)
	}
	cloudOut, _ := io.ReadAll(cloudResp.Body)
	cloudResp.Body.Close()
	var doneLine struct {
		Done struct {
			JobID string `json:"jobId"`
		} `json:"done"`
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(cloudOut)), "\n") {
		_ = json.Unmarshal([]byte(line), &doneLine)
	}
	if cloudResp.StatusCode != http.StatusOK || doneLine.Done.JobID == "" {
		t.Fatalf("cloud import start failed (HTTP %d): %s", cloudResp.StatusCode, cloudOut)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		stResp := env.post(t, env.external, "/v1/import/status", api.Object{"jobId": doneLine.Done.JobID}, "alice")
		stRaw, _ := io.ReadAll(stResp.Body)
		stResp.Body.Close()
		var st struct {
			Status   string `json:"status"`
			Imported int    `json:"imported"`
		}
		if stResp.StatusCode != http.StatusOK || json.Unmarshal(stRaw, &st) != nil {
			t.Fatalf("poll cloud import status: HTTP %d %s", stResp.StatusCode, stRaw)
		}
		if st.Status == "completed" && st.Imported > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cloud import did not complete: %s", stRaw)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Export the imported cloud threads in another single-use archive worker and
	// verify its scratch directory and quota are cleaned up afterward.
	var expForm bytes.Buffer
	expWriter := multipart.NewWriter(&expForm)
	_ = expWriter.WriteField("options", `{"format":"native","key":"`+keyBase64(env.key)+`"}`)
	_ = expWriter.Close()
	expReq, err := http.NewRequest(http.MethodPost, env.external.URL+"/v1/export", &expForm)
	if err != nil {
		t.Fatal(err)
	}
	expReq.Header.Set("Content-Type", expWriter.FormDataContentType())
	signIn(expReq, "alice")
	expResp, err := env.external.Client().Do(expReq)
	if err != nil {
		t.Fatal(err)
	}
	expRaw, _ := io.ReadAll(expResp.Body)
	expResp.Body.Close()
	if expResp.StatusCode != http.StatusOK || !bytes.HasPrefix(expRaw, []byte("PK\x03\x04")) {
		t.Fatalf("export in isolated archive worker failed (HTTP %d, %d bytes)", expResp.StatusCode, len(expRaw))
	}
	if !env.front.scratch.Empty() {
		t.Fatal("front scratch quota was not released after export archive worker completed")
	}
	// Once the cloud import report retention expires, the cloud import worker exits
	// and its scratch directory is removed too.
	cleanDeadline := time.Now().Add(3 * time.Second)
	for {
		entries, err = os.ReadDir(env.scratchDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) == 0 {
			break
		}
		if time.Now().After(cleanDeadline) {
			t.Fatalf("archive workers left files in scratch root after retention: %v", entries)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// Voice sessions route ticket trades, replies and WebSocket upgrades to the
// owning caller's worker, while the internal voice listener exposes neither
// /metrics nor /v1/* routes.
func TestVoiceInternalPortExposesOnlyVoiceRoutesAndRoutesToOwnerWorker(t *testing.T) {
	env := newIsolatedFront(t, nil, nil)

	// Internal voice listener (:8082) must refuse /metrics and /v1/*, and
	// external listener (:8081) must refuse /internal/voice/*.
	for _, blocked := range []struct {
		server       *httptest.Server
		method, path string
	}{
		{env.internal, http.MethodGet, "/metrics"},
		{env.internal, http.MethodPost, "/v1/session"},
		{env.external, http.MethodPost, voiceCredentialPath},
		{env.external, http.MethodPost, voiceReplyPath},
	} {
		req, err := http.NewRequest(blocked.method, blocked.server.URL+blocked.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := blocked.server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("listener answered %s %s with HTTP %d", blocked.method, blocked.path, resp.StatusCode)
		}
	}

	// Open a voice session as Alice.
	resp := env.post(t, env.external, "/v1/voice/session", api.Object{
		"options": api.Object{},
	}, "alice")
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var opened struct {
		Ticket    string `json:"ticket"`
		SessionID string `json:"sessionId"`
		Instance  string `json:"instance"`
	}
	if resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &opened) != nil || opened.Ticket == "" || opened.SessionID == "" || opened.Instance != engine.InstanceID() {
		t.Fatalf("open voice session: HTTP %d %s", resp.StatusCode, raw)
	}

	// Trade ticket on the internal voice server.
	tradeReq, _ := http.NewRequest(http.MethodPost, env.internal.URL+voiceCredentialPath, strings.NewReader("{}"))
	tradeReq.Header.Set("Content-Type", "application/json")
	tradeReq.Header.Set("Authorization", "Bearer "+opened.Ticket)
	tradeResp, err := env.internal.Client().Do(tradeReq)
	if err != nil {
		t.Fatal(err)
	}
	tradeBody, _ := io.ReadAll(tradeResp.Body)
	tradeResp.Body.Close()
	if tradeResp.StatusCode != http.StatusOK || !strings.Contains(string(tradeBody), `"authorization":"Bearer `) {
		t.Fatalf("voice credential trade on internal port: HTTP %d %s", tradeResp.StatusCode, tradeBody)
	}

	// Relay WebSocket upgrade through front -> Alice's worker -> voice sidecar.
	conn, err := net.Dial("tcp", env.external.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	upgradeReq := "GET " + engine.VoiceRealtimePath + "?session=" + opened.SessionID + " HTTP/1.1\r\n" +
		"Host: harness\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: websocket\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Protocol: " + engine.VoiceProtocol + "\r\n\r\n"
	if _, err := conn.Write([]byte(upgradeReq)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	upgradeResp, err := http.ReadResponse(reader, nil)
	if err != nil || upgradeResp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("voice WebSocket upgrade failed: %v (%v)", upgradeResp, err)
	}
	if _, err := conn.Write([]byte("noise-frame")); err != nil {
		t.Fatal(err)
	}
	wantEcho := "echo:noise-frame"
	buf := make([]byte, len(wantEcho))
	n, err := io.ReadFull(reader, buf)
	if err != nil || string(buf[:n]) != wantEcho {
		t.Fatalf("voice WebSocket relay read %q (%v)", buf[:n], err)
	}
}

func TestVoiceReplyMetricsDistinguishCallerCancellationFromWorkerFailure(t *testing.T) {
	for _, tc := range []struct {
		name         string
		callerLeaves bool
	}{
		{"caller leaves", true},
		{"worker exits", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Interrupt the proxy after the worker starts the turn but before it sends headers.
			interrupt := make(chan func(), 1)
			env := newIsolatedFront(t, func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				select {
				case stop := <-interrupt:
					stop()
				case <-r.Context().Done():
					return
				}
				<-r.Context().Done()
			}, func(o *frontOptions) { o.spareWorkers = 0 })
			resp := env.post(t, env.external, "/v1/voice/session", api.Object{"options": api.Object{"webSearch": false}}, "alice")
			defer resp.Body.Close()
			var session voiceSession
			if err := json.NewDecoder(resp.Body).Decode(&session); err != nil || session.Ticket == "" {
				t.Fatalf("open voice session: HTTP %d (%v)", resp.StatusCode, err)
			}

			ctx, cancel := context.WithTimeout(t.Context(), voiceWait)
			defer cancel()
			if tc.callerLeaves {
				interrupt <- cancel
			} else {
				worker := env.front.existingTenant("user:alice")
				if worker == nil {
					t.Fatal("voice session has no worker")
				}
				defer env.front.releaseTenant(worker)
				interrupt <- worker.proc.Stop
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.internal.URL+voiceReplyPath, bytes.NewReader(api.Raw(heard("A question"))))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+session.Ticket)
			req.Header.Set("Content-Type", "application/json")
			reply, err := env.internal.Client().Do(req)
			if reply != nil {
				defer reply.Body.Close()
			}
			if tc.callerLeaves {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected the caller to cancel: %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(reply.Body)
				if err != nil || reply.StatusCode != http.StatusBadGateway || !bytes.Contains(body, []byte("UPSTREAM_REFUSED")) {
					t.Fatalf("worker exit: HTTP %d %s (%v)", reply.StatusCode, body, err)
				}
			}

			// The client can return before the proxy has recorded its outcome.
			env.internal.Close()
			metrics := httptest.NewRecorder()
			env.front.metrics.ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			text := metrics.Body.String()
			expectMetric(t, text, `harness_http_requests_in_flight{route="POST /internal/voice/chat/completions"} 0`)
			if tc.callerLeaves {
				for line := range strings.SplitSeq(text, "\n") {
					if strings.HasPrefix(line, "harness_http_requests_total{") && strings.Contains(line, voiceReplyPath) {
						t.Fatalf("canceled reply counted as an HTTP response: %s", line)
					}
				}
			} else {
				expectMetric(t, text, `harness_http_requests_total{code="502",method="post",route="POST /internal/voice/chat/completions"} 1`)
			}
		})
	}
}

// Idle tenant workers exit once their idle window passes, freeing their OS
// process, while aggregate metrics on front reflect work done across workers.
func TestIdleWorkersExitAndMetricsAggregate(t *testing.T) {
	env := newIsolatedFront(t, nil, func(o *frontOptions) {
		o.spareWorkers = 0
		o.workerIdle = 150 * time.Millisecond
		o.anonIdle = 150 * time.Millisecond
		o.boot.Env["BUNKER_ENABLED"] = "true"
	})
	// Engine-less front boot validation with BUNKER_ENABLED=true must not panic.
	frontProbe := &harness{store: env.front.store}
	if err := frontProbe.bootBunker(func(k string) string {
		if k == "BUNKER_ENABLED" {
			return "true"
		}
		return ""
	}); err != nil {
		t.Fatalf("engine-less front bootBunker failed: %v", err)
	}

	resp := env.post(t, env.external, "/v1/threads/turn", localInput("", nil), "alice")
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("turn failed: HTTP %d", resp.StatusCode)
	}
	pid := env.workerPID("user:alice")
	if pid == 0 {
		t.Fatal("Alice worker PID missing")
	}

	// Device chat run is retained until deleted or collected; delete local chats so worker becomes idle.
	delResp := env.post(t, env.external, "/v1/threads/delete-all", api.Object{"local": true}, "alice")
	_, _ = io.ReadAll(delResp.Body)
	delResp.Body.Close()

	// Front /metrics must show the admitted & completed run from Alice's worker.
	metricsReq, _ := http.NewRequest(http.MethodGet, env.external.URL+"/metrics", nil)
	metricsResp, err := env.external.Client().Do(metricsReq)
	if err != nil {
		t.Fatal(err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	metricsResp.Body.Close()
	if !strings.Contains(string(metricsBody), "harness_runs_admitted_total 1") {
		t.Fatalf("expected harness_runs_admitted_total 1 in front /metrics:\n%s", metricsBody)
	}

	// Wait for the idle reaper to retire and terminate Alice's worker OS process.
	deadline := time.Now().Add(5 * time.Second)
	for env.workerPID("user:alice") != 0 || processAlive(pid) {
		if time.Now().After(deadline) {
			t.Fatalf("idle worker process %d was not reaped", pid)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

type disconnectingResponseWriter struct {
	*httptest.ResponseRecorder
	attempted bool
}

func (w *disconnectingResponseWriter) Write([]byte) (int, error) {
	w.attempted = true
	return 0, errors.New("client connection lost")
}

// A retained device-chat reply is released only once the front coordinator
// finishes delivering the replay stream to the client; a dropped client write
// keeps the reply recoverable for a subsequent retry.
func TestFollowReplayKeepsHeldReplyUntilClientReceivesIt(t *testing.T) {
	env := newIsolatedFront(t, nil, nil)
	handler := env.front.ExternalHandler()
	makeReq := func(path string, body any) *http.Request {
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(api.Raw(body)))
		r.Header.Set("Content-Type", "application/json")
		signIn(r, "alice")
		return r
	}

	turn := localInput("", nil)
	first := httptest.NewRecorder()
	handler.ServeHTTP(first, makeReq("/v1/threads/turn", turn))
	started := eventOfType(eventsIn(t, first), "RUN_STARTED")
	if started.RunID == "" || !strings.Contains(first.Body.String(), "RUN_FINISHED") {
		t.Fatalf("device turn did not complete: HTTP %d %s", first.Code, first.Body.String())
	}

	followBody := api.Object{"runId": started.RunID, "threadId": turn["threadId"]}
	lost := &disconnectingResponseWriter{ResponseRecorder: httptest.NewRecorder()}
	func() {
		defer func() {
			if v := recover(); v != nil && v != http.ErrAbortHandler {
				panic(v)
			}
		}()
		handler.ServeHTTP(lost, makeReq("/v1/threads/follow", followBody))
	}()
	if !lost.attempted {
		t.Fatal("proxied follow never wrote to the client writer")
	}

	retry := httptest.NewRecorder()
	handler.ServeHTTP(retry, makeReq("/v1/threads/follow", followBody))
	if retry.Code != http.StatusOK || !strings.Contains(retry.Body.String(), "RUN_FINISHED") {
		t.Fatalf("retry after interrupted replay lost the retained reply (HTTP %d): %s", retry.Code, retry.Body.String())
	}

	afterDelivered := httptest.NewRecorder()
	handler.ServeHTTP(afterDelivered, makeReq("/v1/threads/follow", followBody))
	if afterDelivered.Code != http.StatusNotFound {
		t.Fatalf("retained reply remained after successful replay delivery (HTTP %d)", afterDelivered.Code)
	}
}

// Asynchronous expiry of a retained device-chat reply refreshes worker gauges
// and frees the worker slot for another caller without stranding capacity.
func TestExpiredHeldReplyLetsFrontRetireAndReuseWorkerSlot(t *testing.T) {
	env := newIsolatedFront(t, nil, func(o *frontOptions) {
		o.spareWorkers = 0
		o.maxWorkers = 1
		o.workerIdle = 100 * time.Millisecond
		o.boot.TestHeldTTL = 120 * time.Millisecond
	})

	resp := env.post(t, env.external, "/v1/threads/turn", localInput("", nil), "alice")
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || !bytes.Contains(data, []byte("RUN_FINISHED")) {
		t.Fatalf("device turn failed (HTTP %d): %s (%v)", resp.StatusCode, data, err)
	}

	env.front.mu.Lock()
	aliceWorker := env.front.tenants["user:alice"]
	env.front.mu.Unlock()
	if aliceWorker == nil {
		t.Fatal("Alice worker not bound")
	}

	select {
	case <-aliceWorker.proc.Gone:
	case <-time.After(4 * time.Second):
		t.Fatalf("worker did not retire after retained reply expired")
	}

	other := env.post(t, env.external, "/v1/session", api.Object{}, "bob")
	_, _ = io.ReadAll(other.Body)
	other.Body.Close()
	if other.StatusCode != http.StatusOK {
		t.Fatalf("after retained reply expired, next caller got HTTP %d", other.StatusCode)
	}
}

type trackingArchiveStarter struct {
	spawn.Starter
	mu    sync.Mutex
	child *spawn.Process
}

func (s *trackingArchiveStarter) StartArchive(name string, link, helper *os.File) (*spawn.Process, error) {
	p, err := s.Starter.StartArchive(name, link, helper)
	s.mu.Lock()
	s.child = p
	s.mu.Unlock()
	return p, err
}

// An interrupted device-import stream that panics with http.ErrAbortHandler
// still terminates the single-use archive worker and deletes its scratch dir.
func TestAbortedDeviceImportKillsArchiveWorkerAndCleansScratch(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"spawner", "direct"} {
		t.Run(mode, func(t *testing.T) {
			var tracker trackingArchiveStarter
			env := newIsolatedFront(t, nil, func(o *frontOptions) {
				o.spareWorkers = 0
				if mode == "direct" {
					o.starter = spawn.Direct{Commands: spawn.Commands{
						Self:        self,
						WorkerArg:   workerSubcommand,
						ArchiveArg:  archiveSubcommand,
						CleanupArg:  cleanupSubcommand,
						Converter:   convert.Path,
						ScratchRoot: o.scratch.Dir,
					}}
				}
				tracker.Starter = o.starter
				o.starter = &tracker
			})

			body, contentType := archiveForm(
				optionsPart(api.Object{"target": "device"}),
				formPart{name: "file", filename: "chatgpt-export.zip", data: fixture(t, "chatgpt-export.zip")},
			)
			r := httptest.NewRequest(http.MethodPost, "/v1/import", bytes.NewReader(body))
			r = r.WithContext(context.WithValue(r.Context(), http.ServerContextKey, env.external.Config))
			r.Header.Set("Content-Type", contentType)
			signIn(r, "alice")

			lost := &disconnectingResponseWriter{ResponseRecorder: httptest.NewRecorder()}
			aborted := false
			func() {
				defer func() {
					if v := recover(); v == http.ErrAbortHandler {
						aborted = true
					} else if v != nil {
						panic(v)
					}
				}()
				env.front.ExternalHandler().ServeHTTP(lost, r)
			}()
			tracker.mu.Lock()
			child := tracker.child
			tracker.mu.Unlock()
			if !lost.attempted || !aborted || child == nil {
				t.Fatalf("expected aborted streaming import (attempted=%t aborted=%t child=%v)", lost.attempted, aborted, child)
			}
			defer func() {
				child.Stop()
				<-child.Gone
			}()

			select {
			case <-child.Gone:
			case <-time.After(3 * time.Second):
				t.Fatalf("aborted device import leaked archive worker process")
			}

			entries, err := os.ReadDir(env.scratchDir)
			if err != nil || len(entries) != 0 {
				t.Fatalf("scratch root after aborted import has %d entries (err=%v)", len(entries), err)
			}
			if !env.front.scratch.Empty() {
				t.Fatal("scratch byte quota remained reserved after aborted import")
			}
		})
	}
}

// A stalled request body on a route with a read deadline returns 408 through
// the front coordinator without hanging on unread client body bytes.
func TestStalledRequestBodyTimesOutThroughFront(t *testing.T) {
	env := newIsolatedFront(t, nil, func(o *frontOptions) {
		o.boot.TestImageRead = 250 * time.Millisecond
	})
	conn := postRaw(t, env.external, "/v1/metadata/image", "application/json", 64)
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("expected 408 response from front before client timeout: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestTimeout || !strings.Contains(string(raw), "REQUEST_TIMEOUT") {
		t.Fatalf("stalled body returned HTTP %d: %s", resp.StatusCode, raw)
	}
}

func TestVoiceReconnectDuringReplacementKeepsItsRoute(t *testing.T) {
	h, _, _, _ := voiceHarness(t, nil)
	front := newFront(frontOptions{maxVoice: 1})
	worker := &workerHandle{scope: "user:alice"}
	left := make(chan struct{}, 1)
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.engine.HandleVoiceRealtime(w, r)
		left <- struct{}{}
	}))
	defer relay.Close()
	connect := func(id string) net.Conn {
		t.Helper()
		conn, _, answer := voiceConnection(t, relay.Listener.Addr().String(), id, engine.VoiceProtocol)
		if answer.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("voice connection: HTTP %d", answer.StatusCode)
		}
		return conn
	}
	disconnect := func(conn net.Conn) {
		t.Helper()
		conn.Close()
		select {
		case <-left:
		case <-time.After(voiceWait):
			t.Fatal("voice relay did not finish")
		}
	}
	var back net.Conn
	h.engine.Voice.AdmitGlobal = func(id string, hash [sha256.Size]byte, oldID string, oldHash [sha256.Size]byte) bool {
		// A reconnect already routed to the worker wins the race with the swap.
		if oldID != "" && back == nil {
			back = connect(oldID)
		}
		return front.admitVoice(worker, voiceAdmitReq{SessionID: id, TicketHash: hash, ReplacedID: oldID, ReplacedHash: oldHash})
	}
	h.engine.Voice.ReleaseGlobal = func(id string, hash [sha256.Size]byte) {
		front.releaseVoice(worker, voiceReleaseReq{SessionID: id, TicketHash: hash})
	}
	checkOwner := func(s voiceSession) {
		t.Helper()
		front.mu.Lock()
		defer front.mu.Unlock()
		if len(front.voiceSessions) != 1 || len(front.voiceTickets) != 1 || front.voiceSessions[s.SessionID] != worker || front.voiceTickets[sha256.Sum256([]byte(s.Ticket))] != worker {
			t.Fatal("the front lost the surviving session or its ticket")
		}
	}
	first := openVoice(t, h, api.Object{}, "alice")
	disconnect(connect(first.SessionID))
	retry := postRoute(h, "/v1/voice/session", api.Object{}, "alice")
	if back == nil || retry.Code != http.StatusServiceUnavailable || h.engine.VoiceSessions() != 1 {
		t.Fatalf("replacement during reconnect: HTTP %d, %d sessions", retry.Code, h.engine.VoiceSessions())
	}
	checkOwner(first)
	if got := asVoiceHarness(h, voiceCredentialPath, first.Ticket, api.Object{}); got.Code != http.StatusOK {
		t.Fatalf("reconnected session could not trade its ticket: HTTP %d", got.Code)
	}
	disconnect(back)
	checkOwner(openVoice(t, h, api.Object{}, "alice"))
	if got := asVoiceHarness(h, voiceCredentialPath, first.Ticket, api.Object{}); got.Code != http.StatusUnauthorized {
		t.Fatalf("replaced ticket: HTTP %d", got.Code)
	}
}

// When global voice session replacement is refused with 503, the caller's
// existing disconnected session and ticket remain valid.
func TestFailedVoiceReplacementPreservesDisconnectedSession(t *testing.T) {
	t.Run("engine", func(t *testing.T) {
		h, _, _, _ := voiceHarness(t, nil)
		ended := make(chan struct{})
		relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(ended)
			h.engine.HandleVoiceRealtime(w, r)
		}))
		defer relay.Close()

		attempts := 0
		h.engine.Voice.AdmitGlobal = func(string, [sha256.Size]byte, string, [sha256.Size]byte) bool {
			attempts++
			return attempts == 1
		}
		session := openVoice(t, h, api.Object{}, "alice")
		conn, _, answer := voiceConnection(t, relay.Listener.Addr().String(), session.SessionID, engine.VoiceProtocol)
		if answer.StatusCode != http.StatusSwitchingProtocols {
			t.Fatal(answer.StatusCode)
		}
		conn.Close()
		select {
		case <-ended:
		case <-time.After(voiceWait):
			t.Fatal("voice relay did not finish")
		}
		if got := asVoiceHarness(h, voiceCredentialPath, session.Ticket, api.Object{}).Code; got != http.StatusOK {
			t.Fatalf("ticket unusable before replacement attempt: HTTP %d", got)
		}
		refusal := postRoute(h, "/v1/voice/session", api.Object{}, "alice")
		if refusal.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 on refused replacement, got %d", refusal.Code)
		}
		if got := asVoiceHarness(h, voiceCredentialPath, session.Ticket, api.Object{}).Code; got != http.StatusOK {
			t.Fatalf("existing ticket invalidated after 503 replacement failure: HTTP %d", got)
		}
	})

	t.Run("front", func(t *testing.T) {
		env := newIsolatedFront(t, nil, func(o *frontOptions) {
			o.maxVoice = 1
		})
		resp := env.post(t, env.external, "/v1/voice/session", api.Object{"options": api.Object{}}, "alice")
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var opened struct {
			Ticket    string `json:"ticket"`
			SessionID string `json:"sessionId"`
		}
		if resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &opened) != nil {
			t.Fatalf("open voice session: HTTP %d %s", resp.StatusCode, raw)
		}

		// Connect and disconnect WebSocket so Alice's session enters reconnect grace.
		conn, err := net.Dial("tcp", env.external.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		upgradeReq := "GET " + engine.VoiceRealtimePath + "?session=" + opened.SessionID + " HTTP/1.1\r\n" +
			"Host: harness\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n" +
			"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: " + engine.VoiceProtocol + "\r\n\r\n"
		if _, err := conn.Write([]byte(upgradeReq)); err != nil {
			conn.Close()
			t.Fatal(err)
		}
		upgradeResp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil || upgradeResp.StatusCode != http.StatusSwitchingProtocols {
			conn.Close()
			t.Fatalf("upgrade failed: %v (%v)", upgradeResp, err)
		}
		conn.Close()
		waitDeadline := time.Now().Add(3 * time.Second)
		for {
			env.front.mu.Lock()
			w := env.front.tenants["user:alice"]
			busy := w == nil || w.inFlight > 0
			env.front.mu.Unlock()
			if !busy {
				break
			}
			if time.Now().After(waitDeadline) {
				t.Fatal("voice WebSocket relay did not finish after disconnect")
			}
			time.Sleep(5 * time.Millisecond)
		}

		// Lower global voice capacity so replacement is refused by Front.admitVoice.
		env.front.mu.Lock()
		env.front.maxVoice = 0
		env.front.mu.Unlock()

		refused := env.post(t, env.external, "/v1/voice/session", api.Object{"options": api.Object{}}, "alice")
		_, _ = io.ReadAll(refused.Body)
		refused.Body.Close()
		if refused.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 when global voice capacity is 0, got %d", refused.StatusCode)
		}

		tradeReq, _ := http.NewRequest(http.MethodPost, env.internal.URL+voiceCredentialPath, strings.NewReader("{}"))
		tradeReq.Header.Set("Content-Type", "application/json")
		tradeReq.Header.Set("Authorization", "Bearer "+opened.Ticket)
		tradeResp, err := env.internal.Client().Do(tradeReq)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(tradeResp.Body)
		tradeResp.Body.Close()
		if tradeResp.StatusCode != http.StatusOK {
			t.Fatalf("original ticket returned HTTP %d after refused replacement", tradeResp.StatusCode)
		}
	})
}

type exportTrackingStarter struct {
	spawn.Starter
	started chan struct{}
}

func (s *exportTrackingStarter) StartArchive(name string, link, helper *os.File) (*spawn.Process, error) {
	p, err := s.Starter.StartArchive(name, link, helper)
	if err == nil {
		select {
		case s.started <- struct{}{}:
		default:
		}
	}
	return p, err
}

// Helper RPCs enforce worker roles, archive workers receive no inference or
// connector secrets, signed-in exports obey global slot admission, and graceful
// shutdown stops active streams promptly instead of stalling HTTP drain.
func TestHelperRolesExportLimitsAndConcurrentShutdown(t *testing.T) {
	chunkSent := make(chan struct{})
	archiveStarted := make(chan struct{}, 1)
	var tracker exportTrackingStarter
	env := newIsolatedFront(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"streaming\"}}]}\n\n")
		flusher.Flush()
		select {
		case <-chunkSent:
		default:
			close(chunkSent)
		}
		<-r.Context().Done()
	}, func(o *frontOptions) {
		o.maxExports = 1
		o.exportsPerCaller = 1
		o.exportWait = 40 * time.Millisecond
		o.retireTimeout = 120 * time.Millisecond
		o.boot.Env["GITHUB_CONNECTOR_CLIENT_SECRET"] = "gh-secret"
		tracker = exportTrackingStarter{Starter: o.starter, started: archiveStarted}
		o.starter = &tracker
	})

	// 1. Archive boot config strips inference, usage, context.dev and connector secrets.
	archiveCfg := env.front.archiveBootConfig()
	for _, forbidden := range []string{"TINFOIL_API_KEY", "USAGE_CONTEXT_SECRET", "CONTEXT_DEV_API_KEY", "GITHUB_CONNECTOR_CLIENT_SECRET"} {
		if archiveCfg.getenv(forbidden) != "" {
			t.Fatalf("archive bootConfig leaked %s", forbidden)
		}
	}
	if archiveCfg.getenv("SYNC_ENCLAVE_SECRET") == "" || archiveCfg.getenv("TINFOIL_CONTROLPLANE_URL") == "" {
		t.Fatal("archive bootConfig omitted required storage settings")
	}

	// 2. Role gating on serveHelper: archive handle cannot dial Bunkers or admit voice;
	// tenant handle cannot reserve scratch or claim cloud imports.
	archiveNear, archiveFar, err := spawn.SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	go env.front.serveHelper(&workerHandle{archive: true, account: "alice"}, archiveNear)
	archiveClient, err := newHelperClient(archiveFar)
	if err != nil {
		t.Fatal(err)
	}
	defer archiveClient.Close()
	if conn, dialErr := archiveClient.DialBunker(context.Background(), "127.0.0.1:22"); dialErr == nil {
		conn.Close()
		t.Fatal("archive worker was allowed to call DialBunker")
	}
	if archiveClient.AdmitVoice("vs_1", [sha256.Size]byte{1}, "", [sha256.Size]byte{}) {
		t.Fatal("archive worker was allowed to admit a voice session")
	}
	if takeErr := archiveClient.Take(context.Background(), 0, -16); takeErr == nil {
		t.Fatal("archive worker reserved negative scratch bytes")
	}

	tenantNear, tenantFar, err := spawn.SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	go env.front.serveHelper(&workerHandle{archive: false, account: "alice"}, tenantNear)
	tenantClient, err := newHelperClient(tenantFar)
	if err != nil {
		t.Fatal(err)
	}
	defer tenantClient.Close()
	if takeErr := tenantClient.Take(context.Background(), 0, 1024); takeErr == nil {
		t.Fatal("tenant worker was allowed to reserve archive scratch bytes")
	}
	if tenantClient.ClaimCloudImport() {
		t.Fatal("tenant worker was allowed to claim a cloud import")
	}

	// 3. Wedged worker link times out in tryRetireWorker within retireTimeout.
	wedgedNear, wedgedFar, err := spawn.SocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer wedgedFar.Close()
	gone := make(chan struct{})
	close(gone)
	wedged := &workerHandle{
		link: wedgedNear,
		proc: &spawn.Process{Gone: gone, Stop: func() {}},
	}
	retireStart := time.Now()
	if !env.front.tryRetireWorker(wedged) || time.Since(retireStart) > 2*time.Second {
		t.Fatalf("wedged worker did not retire within deadline (%s)", time.Since(retireStart))
	}

	// 4. Signed-in export admission enforces maxExports before spawning unbounded workers.
	body, contentType := archiveForm(
		optionsPart(api.Object{"format": "conversations"}),
		threadPart(api.Object{"id": "t1", "title": "Chat", "messages": []any{api.Object{"id": "m1", "role": "user", "content": "hi"}}}),
	)
	stalledExport := postRaw(t, env.external, "/v1/export", contentType, len(body))
	defer stalledExport.Close()
	select {
	case <-archiveStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("first signed-in export did not start")
	}

	secondReq, _ := http.NewRequest(http.MethodPost, env.external.URL+"/v1/export", bytes.NewReader(body))
	secondReq.Header.Set("Content-Type", contentType)
	signIn(secondReq, "bob")
	secondResp, err := env.external.Client().Do(secondReq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(secondResp.Body)
	secondResp.Body.Close()
	if secondResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when signed-in export slots are full, got %d", secondResp.StatusCode)
	}
	stalledExport.Close()

	// 5. Concurrent Front.Shutdown + http.Server.Shutdown stops an active SSE stream promptly.
	streamDone := make(chan string, 1)
	go func() {
		resp := env.post(t, env.external, "/v1/threads/turn", localInput("", nil), "alice")
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		streamDone <- resp.Status + ": " + string(raw)
	}()
	select {
	case <-chunkSent:
	case got := <-streamDone:
		t.Fatalf("streaming turn ended before model chunk (alicePID=%d): %s", env.workerPID("user:alice"), got)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for streaming turn to reach model")
	}

	shutdownStart := time.Now()
	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var drain sync.WaitGroup
	drain.Go(func() { env.front.Shutdown(stopCtx) })
	if err := env.external.Config.Shutdown(stopCtx); err != nil {
		t.Fatalf("external server shutdown failed: %v", err)
	}
	drain.Wait()
	<-streamDone
	if elapsed := time.Since(shutdownStart); elapsed > 4*time.Second {
		t.Fatalf("concurrent shutdown stalled on open SSE stream (%s)", elapsed)
	}
}
