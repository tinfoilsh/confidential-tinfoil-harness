package inference

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/tinfoilsh/encrypted-http-body-protocol/protocol"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
)

// The tests of resolving a request for Auto, ported from the model router
// (main_test.go, manager/model_metadata_test.go).

func autoTestReasoning() *autoReasoning {
	return &autoReasoning{
		EffortMap: map[string]string{"low": "low", "medium": "high", "high": "max"},
		Params: map[string]endpointParams{
			"/v1/chat/completions": {
				Enable: map[string]any{"chat_template_kwargs": map[string]any{"reasoning_effort": "$EFFORT"}},
			},
			"/v1/responses": {
				Enable: map[string]any{"chat_template_kwargs": map[string]any{"reasoning_effort": "$EFFORT"}},
			},
		},
	}
}

// autoTestCatalog mirrors the shape of the production catalog: a strong
// text-only model, a strong always-on multimodal model, a mid multimodal model
// with efforts, and a tiny text-only model with no reasoning.
func autoTestCatalog() []autoModel {
	return []autoModel{
		{Name: "smart-text", Scores: map[string]int{"low": 39, "medium": 42, "high": 45}, Reasoning: autoTestReasoning()},
		{Name: "smart-vision", Multimodal: true, Scores: map[string]int{"on": 44}},
		{Name: "fast-vision", Multimodal: true, Scores: map[string]int{"low": 36, "medium": 39, "high": 42}, Reasoning: autoTestReasoning()},
		{Name: "tiny-text", Scores: map[string]int{"off": 8}},
	}
}

func levelHeader(level string) http.Header {
	header := http.Header{}
	header.Set(intelligenceHeader, level)
	return header
}

// bestFit is the model and effort a request for Auto is first sent under.
func bestFit(t *testing.T, header http.Header, body map[string]any) autoCandidate {
	t.Helper()
	candidates, refused := autoCandidates(autoTestCatalog(), header, body)
	if refused != nil {
		t.Fatalf("refused: %+v", refused)
	}
	return candidates[0]
}

func TestAutoCandidatesHeaderPicksModelAndEffort(t *testing.T) {
	if best := bestFit(t, levelHeader("100"), map[string]any{"model": "auto"}); best.Model.Name != "smart-text" || best.Effort != "high" {
		t.Fatalf("best fit = %s/%s, want smart-text/high for level 100", best.Model.Name, best.Effort)
	}
}

func TestAutoCandidatesBodyOptionsWinOverHeader(t *testing.T) {
	body := map[string]any{
		"model":              "auto",
		"auto_model_options": map[string]any{"intelligence": float64(0)},
	}
	if best := bestFit(t, levelHeader("100"), body); best.Model.Name != "tiny-text" {
		t.Fatalf("best fit = %q, want tiny-text for level 0", best.Model.Name)
	}
	if _, ok := body["auto_model_options"]; ok {
		t.Fatal("auto_model_options must be stripped from the body")
	}
}

func TestAutoCandidatesDefaultLevel(t *testing.T) {
	// The highest score is 45, so fast-vision/low normalizes to 80 and
	// tiny-text/off to 18; the default target of 50 is nearer the former.
	if best := bestFit(t, http.Header{}, map[string]any{"model": "auto"}); best.Model.Name != "fast-vision" || best.Effort != "low" {
		t.Fatalf("best fit = %s/%s, want fast-vision/low for the default level", best.Model.Name, best.Effort)
	}
}

func TestAutoCandidatesVisualInputRequiresMultimodal(t *testing.T) {
	body := map[string]any{
		"model": "auto",
		"messages": []any{map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "text", "text": "what is this?"},
			map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64,AA=="}},
		}}},
	}
	if best := bestFit(t, levelHeader("100"), body); best.Model.Name != "smart-vision" {
		t.Fatalf("best fit = %q, want smart-vision (text-only smart-text must be excluded)", best.Model.Name)
	}
}

func TestAutoCandidatesVisualInputWithoutMultimodalModels(t *testing.T) {
	models := []autoModel{{Name: "text-only", Scores: map[string]int{"off": 20}}}
	body := map[string]any{
		"model": "auto",
		"input": []any{map[string]any{"role": "user", "content": []any{map[string]any{"type": "input_image", "image_url": "https://x/y.png"}}}},
	}
	_, refused := autoCandidates(models, http.Header{}, body)
	if refused == nil || refused.status != http.StatusBadRequest || refused.param != "model" || refused.message != errMsgAutoNoMultimodal {
		t.Fatalf("an image request with no multimodal candidates was answered %+v", refused)
	}
}

func TestAutoCandidatesInvalidLevel(t *testing.T) {
	if _, refused := autoCandidates(autoTestCatalog(), levelHeader("101"), map[string]any{"model": "auto"}); refused == nil {
		t.Fatal("expected a refusal for an out-of-range intelligence header")
	}
	body := map[string]any{"model": "auto", "auto_model_options": map[string]any{"intelligence": "high"}}
	_, refused := autoCandidates(autoTestCatalog(), http.Header{}, body)
	if refused == nil {
		t.Fatal("expected a refusal for non-numeric body intelligence")
	}
	if _, ok := body["auto_model_options"]; ok {
		t.Fatal("auto_model_options must be stripped even on error")
	}
	if refused.status != http.StatusBadRequest || refused.kind != errTypeInvalidRequest || refused.param != "auto_model_options.intelligence" {
		t.Fatalf("status/type/param = %d/%s/%q", refused.status, refused.kind, refused.param)
	}
}

func TestAutoCandidatesLegacyArrayIgnored(t *testing.T) {
	body := map[string]any{
		"model": "auto",
		"auto_model_options": []any{
			map[string]any{"model": "tiny-text", "params": map[string]any{"reasoning_effort": "high"}},
		},
	}
	if best := bestFit(t, levelHeader("100"), body); best.Model.Name != "smart-text" {
		t.Fatalf("best fit = %q, want smart-text; legacy candidate list must not steer the choice", best.Model.Name)
	}
	if _, ok := body["auto_model_options"]; ok {
		t.Fatal("auto_model_options must be stripped from the body")
	}
}

func TestAutoCandidatesEmptyCatalog(t *testing.T) {
	_, refused := autoCandidates(nil, http.Header{}, map[string]any{"model": "auto"})
	if refused == nil || refused.message != errMsgAutoNoScores {
		t.Fatalf("no model with intelligence scores was answered %+v", refused)
	}
}

// autoGateway is a gateway that lists models and takes model requests.
// refusals is what it answers a model request with instead of taking it, by
// model, and holders the one credential it has a replica of a model for.
type autoGateway struct {
	t        *testing.T
	inf      *Models
	mu       sync.Mutex
	refusals map[string]func(http.ResponseWriter)
	holders  map[string]string
	taken    []string // the bodies of the model requests taken or refused
}

const noHealthyReplicas = `{"error":{"message":"no healthy replicas","type":"server_error"}}`

// withoutReplicas answers as the gateway does while it has no replica of a
// request's model for the caller.
func withoutReplicas(w http.ResponseWriter) {
	w.WriteHeader(http.StatusServiceUnavailable)
	io.WriteString(w, noHealthyReplicas)
}

func newAutoGateway(t *testing.T, models string) *autoGateway {
	t.Helper()
	g := &autoGateway{t: t, refusals: map[string]func(http.ResponseWriter){}, holders: map[string]string{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		defer g.mu.Unlock()
		switch r.URL.Path {
		case "/mounted/v1/models":
			io.WriteString(w, models)
		case "/mounted/v1/chat/completions":
			body, _ := io.ReadAll(r.Body)
			g.taken = append(g.taken, string(body))
			var named struct{ Model string }
			json.Unmarshal(body, &named)
			if holder, reserved := g.holders[named.Model]; reserved && r.Header.Get("Authorization") != "Bearer "+holder {
				withoutReplicas(w)
				return
			}
			if refuse := g.refusals[named.Model]; refuse != nil {
				refuse(w)
				return
			}
			io.WriteString(w, `{"choices":[{"message":{"content":"answer from `+named.Model+`"}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	gateway := &Service{URL: server.URL + "/mounted", Client: &http.Client{Transport: &auth.CallerTransport{Inner: server.Client().Transport, UsageSecret: "test-usage-secret"}}}
	g.inf = &Models{Services: map[string]*Service{"gateway": gateway}}
	g.inf.ChooseAuto(gateway)
	if err := g.inf.RefreshAuto(context.Background()); err != nil {
		t.Fatal(err)
	}
	return g
}

// ask sends a request for Auto at the strongest level with credential and
// returns the answer's status, delay and body.
func (g *autoGateway) ask(credential string) (int, string, string) {
	g.t.Helper()
	req, _ := http.NewRequestWithContext(auth.WithCallerKey(context.Background(), credential), http.MethodPost, g.inf.Auto.Endpoint,
		strings.NewReader(`{"model":"auto","auto_model_options":{"intelligence":100},"seed":12345678901234567890,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.inf.Auto.Client.Do(req)
	if err != nil {
		g.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header.Get("Retry-After"), string(body)
}

// lacks leaves the gateway without a replica of model for anyone, reserves
// with one for the holder of credential alone, and refuses has it answer a
// model request for model with refuse instead of taking it.
func (g *autoGateway) lacks(model string) { g.refuses(model, withoutReplicas) }

func (g *autoGateway) reserves(model, credential string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.holders[model] = credential
}

func (g *autoGateway) refuses(model string, refuse func(http.ResponseWriter)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.refusals[model] = refuse
}

// requests are the bodies of the model requests the gateway took or
// refused.
func (g *autoGateway) requests() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.taken)
}

// models are the models of the model requests the gateway took or refused.
func (g *autoGateway) models() []string {
	var models []string
	for _, body := range g.requests() {
		var named struct{ Model string }
		json.Unmarshal([]byte(body), &named)
		models = append(models, named.Model)
	}
	return models
}

const autoListedModels = `{"object":"list","data":[
	{"id":"smart-text","type":"chat","intelligence":{"low":39,"medium":42,"high":45},"reasoning_params":{"effort_map":{"high":"max"},"params":{"/v1/chat/completions":{"enable":{"chat_template_kwargs":{"reasoning_effort":"$EFFORT"}}}}}},
	{"id":"smart-vision","type":"chat","multimodal":true,"intelligence":{"on":44}},
	{"id":"fast-vision","type":"chat","multimodal":true,"intelligence":{"low":36,"medium":39,"high":42}},
	{"id":"tiny-text","type":"chat","intelligence":{"off":8}},
	{"id":"speech","type":"tts","multimodal":true,"intelligence":{"on":45}},
	{"id":"unscored","type":"chat"},
	{"id":"misscored","type":"chat","intelligence":{"on":101}},
	{"type":"chat","intelligence":{"on":45}}
]}`

// A request for Auto leaves the harness under the model chosen for it, with
// that model's reasoning parameters for the path below the gateway's mount,
// among the chat models the gateway lists with valid scores.
func TestAutoRequestsLeaveUnderTheChosenModel(t *testing.T) {
	g := newAutoGateway(t, autoListedModels)
	if status, _, body := g.ask(""); status != http.StatusOK || !strings.Contains(body, "answer from smart-text") {
		t.Fatalf("HTTP %d %s", status, body)
	}
	raw := g.requests()[0]
	var sent map[string]any
	if err := json.Unmarshal([]byte(raw), &sent); err != nil {
		t.Fatal(err)
	}
	if kwargs, _ := sent["chat_template_kwargs"].(map[string]any); sent["model"] != "smart-text" || kwargs["reasoning_effort"] != "max" {
		t.Fatalf("the gateway took %s, want smart-text at its strongest effort", raw)
	}
	if _, kept := sent["auto_model_options"]; kept || !strings.Contains(raw, `"seed":12345678901234567890`) {
		t.Fatalf("the gateway took %s, want no options of Auto and the request's numbers as sent", raw)
	}
}

// A model the gateway has no replica of is passed over for the next best
// one, once for all its efforts.
func TestAutoFallsThroughAModelWithoutAReplica(t *testing.T) {
	g := newAutoGateway(t, autoListedModels)
	g.lacks("smart-text")
	if status, _, body := g.ask(""); status != http.StatusOK || !strings.Contains(body, "answer from smart-vision") {
		t.Fatalf("HTTP %d %s", status, body)
	}
	if !slices.Equal(g.models(), []string{"smart-text", "smart-vision"}) {
		t.Fatalf("model requests for %v, want smart-text once, then smart-vision", g.models())
	}

	// The model's other efforts, which fit next best, are not tried.
	g = newAutoGateway(t, `{"data":[{"id":"deep","type":"chat","intelligence":{"low":44,"high":45}},{"id":"shallow","type":"chat","intelligence":{"off":30}}]}`)
	g.lacks("deep")
	if status, _, body := g.ask(""); status != http.StatusOK || !slices.Equal(g.models(), []string{"deep", "shallow"}) {
		t.Fatalf("HTTP %d %s after model requests for %v", status, body, g.models())
	}
}

// Which replicas serve a caller is the gateway's to say: the caller it has a
// reserved replica of a model for is served by that model, and any other by
// the next best one.
func TestAutoLeavesACallersReplicasToTheGateway(t *testing.T) {
	g := newAutoGateway(t, autoListedModels)
	g.reserves("smart-text", "holder")
	for credential, want := range map[string]string{"holder": "smart-text", "another": "smart-vision", "": "smart-vision"} {
		if status, _, body := g.ask(credential); status != http.StatusOK || !strings.Contains(body, "answer from "+want) {
			t.Errorf("credential %q: HTTP %d %s, want an answer from %s", credential, status, body, want)
		}
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Only the gateway's missing replica moves a request on: a rate limit, an
// overloaded model, which names a delay, and what a model's enclave itself
// answers, sealed, stay the request's answer, and a request that fails
// stays failed.
func TestAutoKeepsAnAnswerThatIsNotAMissingReplica(t *testing.T) {
	for name, tc := range map[string]struct {
		refuse func(http.ResponseWriter)
		status int
	}{
		"rate limit": {func(w http.ResponseWriter) { w.WriteHeader(http.StatusTooManyRequests) }, http.StatusTooManyRequests},
		"overloaded": {func(w http.ResponseWriter) {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusServiceUnavailable)
		}, http.StatusServiceUnavailable},
		"the model's own 503": {func(w http.ResponseWriter) {
			w.Header().Set(protocol.ResponseNonceHeader, strings.Repeat("ab", 32))
			w.WriteHeader(http.StatusServiceUnavailable)
		}, http.StatusServiceUnavailable},
		"the model's own error": {func(w http.ResponseWriter) { w.WriteHeader(http.StatusBadRequest) }, http.StatusBadRequest},
	} {
		g := newAutoGateway(t, autoListedModels)
		g.refuses("smart-text", tc.refuse)
		if status, _, _ := g.ask(""); status != tc.status {
			t.Errorf("%s: HTTP %d, want %d", name, status, tc.status)
		}
		if !slices.Equal(g.models(), []string{"smart-text"}) {
			t.Errorf("%s: model requests for %v", name, g.models())
		}
	}

	g := newAutoGateway(t, autoListedModels)
	auto := g.inf.Auto.Client.Transport.(*autoTransport)
	unreachable := errors.New("network error")
	auto.next = roundTrip(func(*http.Request) (*http.Response, error) { return nil, unreachable })
	req, _ := http.NewRequest(http.MethodPost, g.inf.Auto.Endpoint, strings.NewReader(`{"model":"auto","messages":[{"role":"user","content":"hi"}]}`))
	if resp, err := g.inf.Auto.Client.Do(req); !errors.Is(err, unreachable) {
		t.Fatalf("a request that failed was answered %v, %v", resp, err)
	}
}

// When no model it tries has a replica, a request is answered for its best
// fit, as serving that one answers, after autoAttempts models at most.
func TestAutoAnswersForItsBestFitWhenNoModelHasAReplica(t *testing.T) {
	g := newAutoGateway(t, autoListedModels)
	for _, model := range []string{"smart-text", "smart-vision", "fast-vision", "tiny-text"} {
		g.lacks(model)
	}
	status, delay, body := g.ask("")
	var refusal struct {
		Error struct{ Message, Type, Code string }
	}
	json.Unmarshal([]byte(body), &refusal)
	if status != http.StatusServiceUnavailable || delay != "30" || refusal.Error.Code != "model_unavailable" || refusal.Error.Type != "service_unavailable_error" || !strings.Contains(refusal.Error.Message, "'smart-text'") {
		t.Fatalf("HTTP %d after %q: %s", status, delay, body)
	}
	if want := []string{"smart-text", "smart-vision", "fast-vision"}; !slices.Equal(g.models(), want) || len(want) != autoAttempts {
		t.Fatalf("model requests for %v, want %v", g.models(), want)
	}
}

// The gateway client hands on the gateway's refusal to pick a replica as the
// request's answer, which Auto reads as a missing replica: through the
// client the harness serves with, a request for Auto asks the gateway for a
// replica of each model it tries and is answered for its best fit.
func TestAutoFallsThroughWhatTheGatewayClientIsRefused(t *testing.T) {
	var mu sync.Mutex
	var picked []string
	gatewayServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		picked = append(picked, r.Header.Get("X-Tinfoil-Model"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		withoutReplicas(w)
	}))
	defer gatewayServer.Close()
	// The gateway client asks for a replica through the default client.
	saved := http.DefaultClient.Transport
	http.DefaultClient.Transport = gatewayServer.Client().Transport
	defer func() { http.DefaultClient.Transport = saved }()
	t.Setenv(gatewayURLEnv, gatewayServer.URL)
	gateway, err := NewGateway()
	if err != nil {
		t.Fatal(err)
	}
	served := &Service{URL: strings.TrimRight(gateway.BaseURL(), "/"), Client: &http.Client{Transport: &auth.CallerTransport{Inner: gateway.Transport, UsageSecret: "test-usage-secret"}}}
	inf := &Models{Services: map[string]*Service{"gateway": served}}
	inf.ChooseAuto(served)
	inf.auto.models = autoTestCatalog()
	req, _ := http.NewRequestWithContext(auth.WithCallerKey(context.Background(), "tk_test"), http.MethodPost, inf.Auto.Endpoint,
		strings.NewReader(`{"model":"auto","auto_model_options":{"intelligence":100},"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := inf.Auto.Client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "30" || !strings.Contains(string(body), "'smart-text'") {
		t.Fatalf("HTTP %d after %q: %s", resp.StatusCode, resp.Header.Get("Retry-After"), body)
	}
	mu.Lock()
	defer mu.Unlock()
	// The client may ask more than once for a replica of one model.
	if want := []string{"smart-text", "smart-vision", "fast-vision"}; !slices.Equal(slices.Compact(picked), want) {
		t.Fatalf("the gateway was asked for replicas of %v, want %v", picked, want)
	}
}

// A request for Auto that no model can be chosen for is answered without
// asking the gateway, as the model router answers it.
func TestAutoRefusesARequestItCannotChooseFor(t *testing.T) {
	g := newAutoGateway(t, `{"data":[]}`)
	status, _, body := g.ask("")
	var refusal struct {
		Error struct {
			Message, Type string
			Param         *string
			Code          *string
		}
	}
	if err := json.Unmarshal([]byte(body), &refusal); err != nil {
		t.Fatal(err)
	}
	if status != http.StatusBadRequest || refusal.Error.Message != errMsgAutoNoScores || refusal.Error.Type != "invalid_request_error" || refusal.Error.Param == nil || *refusal.Error.Param != "model" || refusal.Error.Code != nil {
		t.Fatalf("HTTP %d %+v", status, refusal.Error)
	}
	if taken := g.requests(); len(taken) != 0 {
		t.Fatalf("the gateway was asked %d times", len(taken))
	}
}
