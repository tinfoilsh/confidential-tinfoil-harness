package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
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
	"syscall"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/archives"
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
