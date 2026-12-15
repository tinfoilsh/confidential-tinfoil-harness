package inference

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The tests of resolving a request for Auto, ported from the model router
// (main_test.go) without its reservations, which the harness cannot see.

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

func allHealthy(models []autoModel) map[string]bool {
	healthy := make(map[string]bool, len(models))
	for _, m := range models {
		healthy[m.Name] = true
	}
	return healthy
}

func levelHeader(level string) http.Header {
	header := http.Header{}
	header.Set(intelligenceHeader, level)
	return header
}

func TestResolveAutoHeaderPicksModelAndEffort(t *testing.T) {
	body := map[string]any{
		"model":    "auto",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		"stream":   true,
	}
	if refused := resolveAuto(autoTestCatalog(), allHealthy(autoTestCatalog()), levelHeader("100"), "/v1/chat/completions", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	if body["model"] != "smart-text" {
		t.Fatalf("body[model] = %v, want smart-text", body["model"])
	}
	kwargs, _ := body["chat_template_kwargs"].(map[string]any)
	if kwargs["reasoning_effort"] != "max" {
		t.Fatalf("expected native effort max for level 100, got %v", kwargs)
	}
	if msgs, ok := body["messages"].([]any); !ok || len(msgs) != 1 || body["stream"] != true {
		t.Fatalf("unrelated body fields were clobbered: %v", body)
	}
}

func TestResolveAutoBodyOptionsWinOverHeader(t *testing.T) {
	body := map[string]any{
		"model":              "auto",
		"auto_model_options": map[string]any{"intelligence": float64(0)},
	}
	if refused := resolveAuto(autoTestCatalog(), allHealthy(autoTestCatalog()), levelHeader("100"), "/v1/chat/completions", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	if body["model"] != "tiny-text" {
		t.Fatalf("resolved = %v, want tiny-text for level 0", body["model"])
	}
	if _, ok := body["auto_model_options"]; ok {
		t.Fatal("auto_model_options must be stripped from the body")
	}
}

func TestResolveAutoDefaultLevel(t *testing.T) {
	body := map[string]any{"model": "auto"}
	if refused := resolveAuto(autoTestCatalog(), allHealthy(autoTestCatalog()), http.Header{}, "/v1/chat/completions", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	// The highest score is 45, so fast-vision/low normalizes to 80 and
	// tiny-text/off to 18; the default target of 50 is nearer the former.
	if body["model"] != "fast-vision" {
		t.Fatalf("resolved = %v, want fast-vision for the default level", body["model"])
	}
	kwargs, _ := body["chat_template_kwargs"].(map[string]any)
	if kwargs["reasoning_effort"] != "low" {
		t.Fatalf("expected effort low, got %v", kwargs)
	}
}

func TestResolveAutoFallsBackWhenBestFitUnhealthy(t *testing.T) {
	healthy := allHealthy(autoTestCatalog())
	healthy["smart-text"] = false
	body := map[string]any{"model": "auto"}
	if refused := resolveAuto(autoTestCatalog(), healthy, levelHeader("100"), "/v1/chat/completions", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	if body["model"] != "smart-vision" {
		t.Fatalf("resolved = %v, want smart-vision as next best when smart-text is down", body["model"])
	}
	if _, ok := body["chat_template_kwargs"]; ok {
		t.Fatal("model without reasoning params must not receive kwargs")
	}
}

func TestResolveAutoNothingHealthyStillResolvesBestFit(t *testing.T) {
	body := map[string]any{"model": "auto"}
	if refused := resolveAuto(autoTestCatalog(), map[string]bool{}, levelHeader("100"), "/v1/chat/completions", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	if body["model"] != "smart-text" {
		t.Fatalf("resolved = %v, want best-fit smart-text so serving surfaces the outage", body["model"])
	}
}

// Before the gateway's replicas are first read, no model is known to be
// down: a model missing from a reading is, and one missing from none is not.
func TestResolveAutoTakesEveryModelAsHealthyBeforeTheFirstReading(t *testing.T) {
	body := map[string]any{"model": "auto"}
	if refused := resolveAuto(autoTestCatalog(), nil, levelHeader("0"), "/v1/chat/completions", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	if body["model"] != "tiny-text" {
		t.Fatalf("resolved = %v, want the best fit, tiny-text", body["model"])
	}
	body = map[string]any{"model": "auto"}
	resolveAuto(autoTestCatalog(), map[string]bool{"smart-text": true}, levelHeader("0"), "/v1/chat/completions", body)
	if body["model"] != "smart-text" {
		t.Fatalf("resolved = %v, want the only model a reading found healthy", body["model"])
	}
}

func TestResolveAutoVisualInputRequiresMultimodal(t *testing.T) {
	body := map[string]any{
		"model": "auto",
		"messages": []any{map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "text", "text": "what is this?"},
			map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64,AA=="}},
		}}},
	}
	if refused := resolveAuto(autoTestCatalog(), allHealthy(autoTestCatalog()), levelHeader("100"), "/v1/chat/completions", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	if body["model"] != "smart-vision" {
		t.Fatalf("resolved = %v, want smart-vision (text-only smart-text must be excluded)", body["model"])
	}
}

func TestResolveAutoVisualInputWithoutMultimodalModels(t *testing.T) {
	models := []autoModel{{Name: "text-only", Scores: map[string]int{"off": 20}}}
	body := map[string]any{
		"model": "auto",
		"input": []any{map[string]any{"role": "user", "content": []any{map[string]any{"type": "input_image", "image_url": "https://x/y.png"}}}},
	}
	refused := resolveAuto(models, allHealthy(models), http.Header{}, "/v1/responses", body)
	if refused == nil || refused.param != "model" || refused.message != errMsgAutoNoMultimodal {
		t.Fatalf("an image request with no multimodal candidates was answered %+v", refused)
	}
}

func TestResolveAutoChosenEffortOverridesClient(t *testing.T) {
	body := map[string]any{
		"model":                "auto",
		"chat_template_kwargs": map[string]any{"reasoning_effort": "low", "keep": "me"},
	}
	if refused := resolveAuto(autoTestCatalog(), allHealthy(autoTestCatalog()), levelHeader("100"), "/v1/responses", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	kwargs, _ := body["chat_template_kwargs"].(map[string]any)
	if kwargs["reasoning_effort"] != "max" || kwargs["keep"] != "me" {
		t.Fatalf("the chosen effort must win and siblings survive, got %v", kwargs)
	}
}

func TestResolveAutoInvalidLevel(t *testing.T) {
	if refused := resolveAuto(autoTestCatalog(), allHealthy(autoTestCatalog()), levelHeader("101"), "/v1/chat/completions", map[string]any{"model": "auto"}); refused == nil {
		t.Fatal("expected a refusal for an out-of-range intelligence header")
	}
	body := map[string]any{"model": "auto", "auto_model_options": map[string]any{"intelligence": "high"}}
	refused := resolveAuto(autoTestCatalog(), allHealthy(autoTestCatalog()), http.Header{}, "/v1/chat/completions", body)
	if refused == nil {
		t.Fatal("expected a refusal for non-numeric body intelligence")
	}
	if _, ok := body["auto_model_options"]; ok {
		t.Fatal("auto_model_options must be stripped even on error")
	}
	if refused.param != "auto_model_options.intelligence" || body["model"] != "auto" {
		t.Fatalf("param = %q, body model = %v", refused.param, body["model"])
	}
}

func TestResolveAutoLegacyArrayIgnored(t *testing.T) {
	body := map[string]any{
		"model": "auto",
		"auto_model_options": []any{
			map[string]any{"model": "tiny-text", "params": map[string]any{"reasoning_effort": "high"}},
		},
	}
	if refused := resolveAuto(autoTestCatalog(), allHealthy(autoTestCatalog()), levelHeader("100"), "/v1/chat/completions", body); refused != nil {
		t.Fatalf("resolveAuto: %+v", refused)
	}
	if body["model"] != "smart-text" {
		t.Fatalf("resolved = %v, want smart-text; legacy candidate list must not steer the choice", body["model"])
	}
	if _, ok := body["reasoning_effort"]; ok {
		t.Fatal("legacy per-candidate params must not be merged into the body")
	}
	if _, ok := body["auto_model_options"]; ok {
		t.Fatal("auto_model_options must be stripped from the body")
	}
}

func TestResolveAutoEmptyCatalog(t *testing.T) {
	refused := resolveAuto(nil, nil, http.Header{}, "/v1/chat/completions", map[string]any{"model": "auto"})
	if refused == nil || refused.message != errMsgAutoNoScores {
		t.Fatalf("no model with intelligence scores was answered %+v", refused)
	}
}

// autoGateway is a gateway that lists models and replicas and records the
// bodies of the model requests it takes.
func autoGateway(t *testing.T, models, replicas string) (*Models, *[]string) {
	t.Helper()
	var taken []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/mounted/v1/models":
			io.WriteString(w, models)
		case "/mounted/catalog":
			io.WriteString(w, replicas)
		case "/mounted/v1/chat/completions":
			body, _ := io.ReadAll(r.Body)
			taken = append(taken, string(body))
			io.WriteString(w, `{"choices":[{"message":{"content":"answer"}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	gateway := &Service{URL: server.URL + "/mounted", Client: server.Client()}
	inf := &Models{Services: map[string]*Service{"gateway": gateway}}
	inf.ChooseAuto(gateway)
	return inf, &taken
}

const autoListedModels = `{"object":"list","data":[
	{"id":"smart-text","type":"chat","intelligence":{"low":39,"medium":42,"high":45},"reasoning_params":{"effort_map":{"high":"max"},"params":{"/v1/chat/completions":{"enable":{"chat_template_kwargs":{"reasoning_effort":"$EFFORT"}}}}}},
	{"id":"smart-vision","type":"chat","multimodal":true,"intelligence":{"on":44}},
	{"id":"speech","type":"tts","multimodal":true,"intelligence":{"on":45}},
	{"id":"unscored","type":"chat"},
	{"id":"misscored","type":"chat","intelligence":{"on":101}},
	{"type":"chat","intelligence":{"on":45}}
]}`

// A request for Auto leaves the harness under the model chosen for it, with
// that model's reasoning parameters for the path below the gateway's mount,
// among the chat models the gateway lists with valid scores and a healthy
// replica.
func TestAutoRequestsLeaveUnderTheChosenModel(t *testing.T) {
	inf, taken := autoGateway(t, autoListedModels, `{"smart-text":{"hosts":["a.example"]},"smart-vision":{"hosts":["b.example"]},"speech":{"hosts":["c.example"]},"unscored":{"hosts":["d.example"]},"misscored":{"hosts":["e.example"]},"":{"hosts":["f.example"]}}`)
	ctx := context.Background()
	if err := inf.RefreshAuto(ctx); err != nil {
		t.Fatal(err)
	}
	if err := inf.RefreshAutoHealth(ctx); err != nil {
		t.Fatal(err)
	}
	ask := func() (map[string]any, string) {
		t.Helper()
		resp, err := inf.Auto.Client.Post(inf.Auto.Endpoint, "application/json", strings.NewReader(`{"model":"auto","auto_model_options":{"intelligence":100},"seed":12345678901234567890,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("HTTP %d: %s", resp.StatusCode, b)
		}
		raw := (*taken)[len(*taken)-1]
		var sent map[string]any
		if err := json.Unmarshal([]byte(raw), &sent); err != nil {
			t.Fatal(err)
		}
		return sent, raw
	}
	sent, raw := ask()
	if kwargs, _ := sent["chat_template_kwargs"].(map[string]any); sent["model"] != "smart-text" || kwargs["reasoning_effort"] != "max" {
		t.Fatalf("the gateway took %s, want smart-text at its strongest effort", raw)
	}
	if _, kept := sent["auto_model_options"]; kept || !strings.Contains(raw, `"seed":12345678901234567890`) {
		t.Fatalf("the gateway took %s, want no options of Auto and the request's numbers as sent", raw)
	}

	// The best fit's last replica leaves the gateway's list.
	inf, taken = autoGateway(t, autoListedModels, `{"smart-text":{"hosts":[]},"smart-vision":{"hosts":["b.example"]}}`)
	inf.RefreshAuto(ctx)
	inf.RefreshAutoHealth(ctx)
	if sent, _ := ask(); sent["model"] != "smart-vision" {
		t.Fatalf("the gateway took %v, want the next best model with a healthy replica", sent["model"])
	}
}

// A request for Auto that no model can be chosen for is answered without
// asking the gateway, as the model router answers it.
func TestAutoRefusesARequestItCannotChooseFor(t *testing.T) {
	inf, taken := autoGateway(t, `{"data":[]}`, `{}`)
	if err := inf.RefreshAuto(context.Background()); err != nil {
		t.Fatal(err)
	}
	resp, err := inf.Auto.Client.Post(inf.Auto.Endpoint, "application/json", strings.NewReader(`{"model":"auto"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var refusal struct {
		Error struct {
			Message, Type string
			Param         *string
			Code          *string
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&refusal); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusBadRequest || refusal.Error.Message != errMsgAutoNoScores || refusal.Error.Type != "invalid_request_error" || refusal.Error.Param == nil || *refusal.Error.Param != "model" || refusal.Error.Code != nil {
		t.Fatalf("HTTP %d %+v", resp.StatusCode, refusal.Error)
	}
	if len(*taken) != 0 {
		t.Fatalf("the gateway was asked %d times", len(*taken))
	}
}
