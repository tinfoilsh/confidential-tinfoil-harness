package inference

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	routerconfig "github.com/tinfoilsh/confidential-model-router/config"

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
	candidates, refused := autoCandidates(autoTestCatalog(), nil, autoCaller{}, header, body)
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
	_, refused := autoCandidates(models, nil, autoCaller{}, http.Header{}, body)
	if refused == nil || refused.status != http.StatusBadRequest || refused.param != "model" || refused.message != errMsgAutoNoMultimodal {
		t.Fatalf("an image request with no multimodal candidates was answered %+v", refused)
	}
}

func TestAutoCandidatesInvalidLevel(t *testing.T) {
	if _, refused := autoCandidates(autoTestCatalog(), nil, autoCaller{}, levelHeader("101"), map[string]any{"model": "auto"}); refused == nil {
		t.Fatal("expected a refusal for an out-of-range intelligence header")
	}
	body := map[string]any{"model": "auto", "auto_model_options": map[string]any{"intelligence": "high"}}
	_, refused := autoCandidates(autoTestCatalog(), nil, autoCaller{}, http.Header{}, body)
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
	_, refused := autoCandidates(nil, nil, autoCaller{}, http.Header{}, map[string]any{"model": "auto"})
	if refused == nil || refused.message != errMsgAutoNoScores {
		t.Fatalf("no model with intelligence scores was answered %+v", refused)
	}
}

// reservedConfig is a router config in which each model has the hosts and
// reservations given.
func reservedConfig(models map[string]routerconfig.Model) *routerconfig.Config {
	return &routerconfig.Config{Models: models}
}

func TestAutoEligibleReservedPools(t *testing.T) {
	const model = "reserved-model"
	config := reservedConfig(map[string]routerconfig.Model{model: {
		Hostnames: []string{"a", "b"},
		Reservations: []routerconfig.ReservationConfig{
			{OrgIDs: []string{"org-a"}, UserIDs: []string{"user-a"}, Enclaves: []string{"a"}},
			{OrgIDs: []string{"org-b"}, UserIDs: []string{"user-b"}, Enclaves: []string{"b"}},
		},
	}})
	for _, tc := range []struct {
		caller   autoCaller
		eligible bool
	}{
		{autoCaller{org: "org-a"}, true},
		{autoCaller{org: "org-b"}, true},
		{autoCaller{org: "org-other"}, false},
		{autoCaller{}, false},
		{autoCaller{user: "user-a", org: "org-b"}, true},
		{autoCaller{user: "user-b", org: "org-other"}, true},
	} {
		if eligible := autoEligible(config, model, tc.caller); eligible != tc.eligible {
			t.Errorf("caller %+v eligible = %v, want %v", tc.caller, eligible, tc.eligible)
		}
	}
	if autoEligible(config, "unknown-model", autoCaller{org: "org-a"}) {
		t.Error("a model the config does not name is eligible")
	}

	// A replica reserved for nobody serves everyone.
	config = reservedConfig(map[string]routerconfig.Model{model: {
		Hostnames:    []string{"a", "b"},
		Reservations: []routerconfig.ReservationConfig{{OrgIDs: []string{"org-a"}, Enclaves: []string{"a"}}},
	}})
	for _, org := range []string{"org-a", "org-other", ""} {
		if !autoEligible(config, model, autoCaller{org: org}) {
			t.Errorf("org %q with a shared replica is not eligible", org)
		}
	}

	// A reservation of a host the model does not list reserves nothing.
	config = reservedConfig(map[string]routerconfig.Model{model: {
		Hostnames:    []string{"a"},
		Reservations: []routerconfig.ReservationConfig{{OrgIDs: []string{"org-a"}, Enclaves: []string{"gone"}}},
	}})
	if !autoEligible(config, model, autoCaller{}) {
		t.Error("a reservation of an unlisted host took the model from other callers")
	}
}

func TestAutoCandidatesRespectReservations(t *testing.T) {
	hosts := func(name string) routerconfig.Model { return routerconfig.Model{Hostnames: []string{name + "-0"}} }
	owned := hosts("smart-text")
	owned.Reservations = []routerconfig.ReservationConfig{{OrgIDs: []string{"org-owner"}, Enclaves: []string{"smart-text-0"}}}
	config := reservedConfig(map[string]routerconfig.Model{"smart-text": owned, "smart-vision": hosts("smart-vision"), "fast-vision": hosts("fast-vision"), "tiny-text": hosts("tiny-text")})
	for _, tc := range []struct{ org, want string }{
		{"org-owner", "smart-text"},
		{"org-other", "smart-vision"},
		{"", "smart-vision"},
	} {
		candidates, refused := autoCandidates(autoTestCatalog(), config, autoCaller{org: tc.org}, levelHeader("100"), map[string]any{"model": "auto"})
		if refused != nil || candidates[0].Model.Name != tc.want {
			t.Errorf("org %q: best fit %v, refusal %+v, want %q", tc.org, candidates, refused, tc.want)
		}
	}

	// Every model reserved for another caller leaves none to choose.
	all := map[string]routerconfig.Model{}
	for _, model := range autoTestCatalog() {
		reserved := hosts(model.Name)
		reserved.Reservations = []routerconfig.ReservationConfig{{OrgIDs: []string{"org-owner"}, Enclaves: reserved.Hostnames}}
		all[model.Name] = reserved
	}
	_, refused := autoCandidates(autoTestCatalog(), reservedConfig(all), autoCaller{org: "org-other"}, http.Header{}, map[string]any{"model": "auto"})
	if refused == nil || refused.status != http.StatusServiceUnavailable || refused.code != errCodeModelUnavailable || !strings.Contains(refused.message, "'auto'") || refused.retryAfter != 0 {
		t.Fatalf("a caller no model may serve was answered %+v", refused)
	}
}

// accessToken is a compact JWS typed as an access token with the claims
// given. Its signature is not read here.
func accessToken(claims string) string {
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	return enc(`{"alg":"EdDSA","typ":"at+jwt"}`) + "." + enc(claims) + "." + enc("sig")
}

// autoGateway is a gateway that lists models, takes model requests and
// answers requests for a replica. refusals is what it answers a model
// request with instead of taking it, by model, and without the models it
// has no healthy replica of.
type autoGateway struct {
	t         *testing.T
	inf       *Models
	mu        sync.Mutex
	refusals  map[string]func(http.ResponseWriter)
	without   map[string]bool
	taken     []string // the bodies of the model requests taken or refused
	asked     []string // the models a replica was asked for
	askedWith []string // the credentials those requests carried
}

const noHealthyReplicas = `{"error":{"message":"no healthy replicas","type":"server_error"}}`

func newAutoGateway(t *testing.T, models string) *autoGateway {
	t.Helper()
	g := &autoGateway{t: t, refusals: map[string]func(http.ResponseWriter){}, without: map[string]bool{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		defer g.mu.Unlock()
		switch r.URL.Path {
		case "/mounted/v1/models":
			io.WriteString(w, models)
		case "/mounted/replica-attestation/timestamped":
			model := r.Header.Get("X-Tinfoil-Model")
			g.asked, g.askedWith = append(g.asked, model), append(g.askedWith, r.Header.Get("Authorization"))
			if g.without[model] {
				w.WriteHeader(http.StatusServiceUnavailable)
				io.WriteString(w, noHealthyReplicas)
			}
		case "/mounted/v1/chat/completions":
			body, _ := io.ReadAll(r.Body)
			g.taken = append(g.taken, string(body))
			var named struct{ Model string }
			json.Unmarshal(body, &named)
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
	gateway := &Service{URL: server.URL + "/mounted", Client: server.Client()}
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

// lacks leaves the gateway without a healthy replica of model, and refuses
// has it answer a model request for model with refuse instead of taking it.
func (g *autoGateway) lacks(model string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.without[model] = true
}

func (g *autoGateway) refuses(model string, refuse func(http.ResponseWriter)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.refusals[model] = refuse
}

// requests are the bodies of the model requests the gateway took or
// refused, the models a replica was asked for and the credentials those
// questions carried.
func (g *autoGateway) requests() (taken, asked, askedWith []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.taken), slices.Clone(g.asked), slices.Clone(g.askedWith)
}

// models are the models of the model requests the gateway took or refused.
func (g *autoGateway) models() []string {
	taken, _, _ := g.requests()
	var models []string
	for _, body := range taken {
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
	taken, asked, _ := g.requests()
	raw := taken[0]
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
	if len(asked) != 0 {
		t.Fatalf("a request that was answered asked for a replica of %v", asked)
	}
}

// A model the gateway has no healthy replica of is passed over for the next
// best one, once for all its efforts, whether the gateway refuses the
// request for it or the client fails before sending one.
func TestAutoFallsThroughAModelWithoutAReplica(t *testing.T) {
	g := newAutoGateway(t, autoListedModels)
	g.lacks("smart-text")
	g.refuses("smart-text", func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, noHealthyReplicas)
	})
	credential := accessToken(`{"sub":"user_1"}`)
	if status, _, body := g.ask(credential); status != http.StatusOK || !strings.Contains(body, "answer from smart-vision") {
		t.Fatalf("HTTP %d %s", status, body)
	}
	if !slices.Equal(g.models(), []string{"smart-text", "smart-vision"}) {
		t.Fatalf("model requests for %v, want smart-text once, then smart-vision", g.models())
	}
	if _, asked, askedWith := g.requests(); !slices.Equal(asked, []string{"smart-text"}) || askedWith[0] != "Bearer "+credential {
		t.Fatalf("replicas asked for %v with %q, want smart-text for the caller", asked, askedWith)
	}

	// The model's other efforts, which fit next best, are not tried.
	g = newAutoGateway(t, `{"data":[{"id":"deep","type":"chat","intelligence":{"low":44,"high":45}},{"id":"shallow","type":"chat","intelligence":{"off":30}}]}`)
	g.lacks("deep")
	g.refuses("deep", func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) })
	if status, _, body := g.ask(""); status != http.StatusOK || !slices.Equal(g.models(), []string{"deep", "shallow"}) {
		t.Fatalf("HTTP %d %s after model requests for %v", status, body, g.models())
	}

	// The gateway client fails a request before it seals one when the
	// gateway gives it no replica.
	g = newAutoGateway(t, autoListedModels)
	g.lacks("smart-text")
	auto := g.inf.Auto.Client.Transport.(*autoTransport)
	sealing := auto.next
	auto.next = roundTrip(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"model":"smart-text"`) {
			return nil, errors.New("network error: no replica")
		}
		again, _ := r.GetBody()
		r.Body = again
		return sealing.RoundTrip(r)
	})
	if status, _, body := g.ask(""); status != http.StatusOK || !strings.Contains(body, "answer from smart-vision") {
		t.Fatalf("HTTP %d %s", status, body)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Only a missing replica moves a request on: a rate limit, an overloaded
// model, which names a delay, and what a model itself answers stay the
// request's answer, and so does a failure while the gateway has a replica.
func TestAutoKeepsAnAnswerThatIsNotAMissingReplica(t *testing.T) {
	for name, tc := range map[string]struct {
		refuse  func(http.ResponseWriter)
		without bool
		status  int
		asks    int
	}{
		"rate limit": {func(w http.ResponseWriter) { w.WriteHeader(http.StatusTooManyRequests) }, true, http.StatusTooManyRequests, 0},
		"overloaded": {func(w http.ResponseWriter) {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusServiceUnavailable)
		}, true, http.StatusServiceUnavailable, 0},
		"the model's own 503":   {func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) }, false, http.StatusServiceUnavailable, 1},
		"the model's own error": {func(w http.ResponseWriter) { w.WriteHeader(http.StatusBadRequest) }, true, http.StatusBadRequest, 0},
	} {
		g := newAutoGateway(t, autoListedModels)
		g.refuses("smart-text", tc.refuse)
		if tc.without {
			g.lacks("smart-text")
		}
		if status, _, _ := g.ask(""); status != tc.status {
			t.Errorf("%s: HTTP %d, want %d", name, status, tc.status)
		}
		if _, asked, _ := g.requests(); !slices.Equal(g.models(), []string{"smart-text"}) || len(asked) != tc.asks {
			t.Errorf("%s: model requests for %v after asking for %d replicas", name, g.models(), len(asked))
		}
	}
}

// When no model it tries has a replica, a request is answered for its best
// fit, as serving that one answers, after autoAttempts models at most.
func TestAutoAnswersForItsBestFitWhenNoModelHasAReplica(t *testing.T) {
	g := newAutoGateway(t, autoListedModels)
	for _, model := range []string{"smart-text", "smart-vision", "fast-vision", "tiny-text"} {
		g.lacks(model)
		g.refuses(model, func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) })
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

// A caller is sent only to the models the router config lets it be served:
// the user and organization of an access token hold its reservations, and
// any other credential holds none.
func TestAutoServesACallerTheModelsItMayUse(t *testing.T) {
	g := newAutoGateway(t, autoListedModels)
	shared := func(name string) routerconfig.Model { return routerconfig.Model{Hostnames: []string{name + "-0"}} }
	owned := shared("smart-text")
	owned.Reservations = []routerconfig.ReservationConfig{{OrgIDs: []string{"org_owner"}, UserIDs: []string{"user_owner"}, Enclaves: owned.Hostnames}}
	g.inf.routerConfig.Store(&routerconfig.Config{Models: map[string]routerconfig.Model{"smart-text": owned, "smart-vision": shared("smart-vision")}})
	for credential, want := range map[string]string{
		accessToken(`{"sub":"user_1","org":"org_owner"}`): "smart-text",
		accessToken(`{"sub":"user_owner"}`):               "smart-text",
		accessToken(`{"sub":"user_1","org":"org_other"}`): "smart-vision",
		"tk_a-key-of-org_owner":                           "smart-vision",
		"":                                                "smart-vision",
	} {
		if status, _, body := g.ask(credential); status != http.StatusOK || !strings.Contains(body, "answer from "+want) {
			t.Errorf("HTTP %d %s, want an answer from %s", status, body, want)
		}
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
	if taken, _, _ := g.requests(); len(taken) != 0 {
		t.Fatalf("the gateway was asked %d times", len(taken))
	}
}
