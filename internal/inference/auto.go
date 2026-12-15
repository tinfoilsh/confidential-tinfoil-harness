package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

const (
	// autoModelsPath is where the gateway lists the models it routes, with
	// the intelligence scores and reasoning parameters the control plane
	// publishes for each, and autoReplicasPath where it lists the replicas
	// of each model that pass its health checks.
	autoModelsPath   = "/v1/models"
	autoReplicasPath = "/catalog"

	// autoHealthRefresh is how often Auto reads which models have a healthy
	// replica, and autoModelsEvery how many of those readings pass between
	// two readings of the models.
	autoHealthRefresh = 10 * time.Second
	autoModelsEvery   = 6

	// autoFetchTimeout bounds one reading of either list.
	autoFetchTimeout = 15 * time.Second

	// maxIntelligenceScore is the upper bound of the Artificial Analysis
	// Intelligence Index, which the control plane publishes per model and
	// reasoning setting.
	maxIntelligenceScore = 100

	chatModelType = "chat"
)

// What a request for Auto that no model can be chosen for is answered with,
// as the model router words and types it.
const (
	errMsgAutoNoMultimodal = "Model 'auto' has no multimodal model available for image or file input."
	errMsgAutoNoScores     = "Model 'auto' is not available: no models publish intelligence scores."
	errTypeInvalidRequest  = "invalid_request_error"
)

// autoChoices is what Auto chooses between: the chat models the gateway
// lists with intelligence scores, and those among them with a replica the
// gateway finds healthy.
type autoChoices struct {
	mu     sync.RWMutex
	models []autoModel
	// healthy is nil until the gateway's replicas are first read: every
	// model then counts as healthy.
	healthy map[string]bool
}

func (c *autoChoices) get() ([]autoModel, map[string]bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.models, c.healthy
}

// ChooseAuto has the harness choose the model of every request for Auto, as
// the model router does, and send the request through gateway under the
// chosen model's name.
func (inf *Models) ChooseAuto(gateway *Service) {
	inf.Auto = &Model{
		Name:     domain.AutoModelName,
		Endpoint: gateway.URL + chatCompletionsPath,
		Client:   &http.Client{Transport: &autoTransport{next: gateway.Client.Transport, choices: &inf.auto, mount: mountOf(gateway.URL)}},
	}
}

// mountOf is the path the gateway at base is served under.
func mountOf(base string) string {
	if parsed, err := url.Parse(base); err == nil {
		return parsed.Path
	}
	return ""
}

// RefreshAuto reads the models Auto chooses between from the gateway's model
// list: every chat model with valid intelligence scores, sorted by name. A
// failed reading keeps the last.
func (inf *Models) RefreshAuto(ctx context.Context) error {
	var listed struct {
		Data []struct {
			ID              string         `json:"id"`
			Multimodal      bool           `json:"multimodal"`
			Type            string         `json:"type"`
			Intelligence    map[string]int `json:"intelligence"`
			ReasoningParams *autoReasoning `json:"reasoning_params"`
		} `json:"data"`
	}
	if err := fetchConfig(ctx, &http.Client{Timeout: autoFetchTimeout}, inf.Services["gateway"].URL, autoModelsPath, &listed); err != nil {
		return err
	}
	var models []autoModel
	for _, entry := range listed.Data {
		// Only chat-shaped models: other services may carry scores too.
		if entry.ID == "" || entry.Type != "" && entry.Type != chatModelType || !validIntelligence(entry.Intelligence) {
			continue
		}
		models = append(models, autoModel{Name: entry.ID, Multimodal: entry.Multimodal, Scores: entry.Intelligence, Reasoning: entry.ReasoningParams})
	}
	sort.Slice(models, func(i, j int) bool { return models[i].Name < models[j].Name })
	inf.auto.mu.Lock()
	inf.auto.models = models
	inf.auto.mu.Unlock()
	return nil
}

// RefreshAutoHealth reads which models have a replica that passes the
// gateway's health checks. A failed reading keeps the last.
func (inf *Models) RefreshAutoHealth(ctx context.Context) error {
	var replicas map[string]struct {
		Hosts []string `json:"hosts"`
	}
	if err := fetchConfig(ctx, &http.Client{Timeout: autoFetchTimeout}, inf.Services["gateway"].URL, autoReplicasPath, &replicas); err != nil {
		return err
	}
	healthy := make(map[string]bool, len(replicas))
	for model, entry := range replicas {
		healthy[model] = len(entry.Hosts) > 0
	}
	inf.auto.mu.Lock()
	inf.auto.healthy = healthy
	inf.auto.mu.Unlock()
	return nil
}

// keepAutoCurrent reads what Auto chooses between until ctx ends.
func (inf *Models) keepAutoCurrent(ctx context.Context) {
	defer func() { api.Rescued("auto maintenance", recover()) }()
	tick := time.NewTicker(autoHealthRefresh)
	defer tick.Stop()
	for readings := 1; ; readings++ {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if err := inf.RefreshAutoHealth(ctx); err != nil {
			slog.Debug("auto health refresh refused", "error", err)
		}
		// Every reading until the gateway first lists a model to choose.
		if models, _ := inf.auto.get(); readings%autoModelsEvery == 0 || len(models) == 0 {
			if err := inf.RefreshAuto(ctx); err != nil {
				slog.Debug("auto models refresh refused", "error", err)
			}
		}
	}
}

// validIntelligence reports whether every published score is inside the
// Artificial Analysis Intelligence Index range.
func validIntelligence(scores map[string]int) bool {
	if len(scores) == 0 {
		return false
	}
	for _, score := range scores {
		if score < 0 || score > maxIntelligenceScore {
			return false
		}
	}
	return true
}

// autoTransport chooses the model and reasoning effort of each request that
// names Auto and sends it through next under the chosen model's name. mount
// is the path the gateway is served under, which a model's reasoning
// parameters, keyed by API path, do not carry.
type autoTransport struct {
	next    http.RoundTripper
	choices *autoChoices
	mount   string
}

func (t *autoTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return t.next.RoundTrip(req)
	}
	raw, err := io.ReadAll(req.Body)
	req.Body.Close()
	if err != nil {
		return nil, err
	}
	body, err := decodeObject(raw)
	if name, _ := body["model"].(string); err == nil && name == domain.AutoModelName {
		models, healthy := t.choices.get()
		refused := resolveAuto(models, healthy, req.Header, strings.TrimPrefix(req.URL.Path, t.mount), body)
		if refused != nil {
			return refused.response(req), nil
		}
		if raw, err = json.Marshal(body); err != nil {
			return nil, err
		}
	}
	out := req.Clone(req.Context())
	out.Body, out.ContentLength = io.NopCloser(bytes.NewReader(raw)), int64(len(raw))
	out.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(raw)), nil }
	return t.next.RoundTrip(out)
}

// decodeObject reads one JSON object and nothing after it, keeping numbers
// as the body writes them.
func decodeObject(raw []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var body map[string]any
	if err := decoder.Decode(&body); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF || body == nil {
		return nil, errors.New("the body is not one JSON object")
	}
	return body, nil
}

// resolveAuto replaces model "auto" in body with a model and reasoning
// effort, as the model router does. The requested intelligence level (the
// body's auto_model_options, then the X-Tinfoil-Intelligence header, then the
// default) is matched against the per-effort scores of models; candidates are
// walked in order of fit until one is healthy, so an outage of the best
// match degrades to the next best rather than failing. A request that carries
// images or files only considers multimodal models. The chosen effort is
// written into body with the model's own reasoning parameters, over any
// effort the request carried. When nothing is healthy the best fit is still
// chosen, so that serving it reports the outage.
func resolveAuto(models []autoModel, healthy map[string]bool, header http.Header, path string, body map[string]any) *autoRefusal {
	target, err := parseIntelligence(header, body)
	if err != nil {
		var invalid *intelligenceError
		errors.As(err, &invalid)
		return &autoRefusal{param: invalid.Param, message: invalid.Message}
	}
	visual := hasVisualInput(body)
	ranked := rankAuto(models, target, visual)
	if len(ranked) == 0 {
		if visual {
			return &autoRefusal{param: "model", message: errMsgAutoNoMultimodal}
		}
		return &autoRefusal{param: "model", message: errMsgAutoNoScores}
	}
	chosen := ranked[0]
	for _, candidate := range ranked {
		if healthy == nil || healthy[candidate.Model.Name] {
			chosen = candidate
			break
		}
	}
	applyEffort(body, path, chosen)
	body["model"] = chosen.Model.Name
	slog.Debug("resolved auto model", "target", target, "visual", visual, "model", chosen.Model.Name, "effort", chosen.Effort, "level", chosen.Level)
	return nil
}

// autoRefusal is a request for Auto that no model can be chosen for, which
// is answered as the model router answers it: a 400 in OpenAI's error shape.
type autoRefusal struct {
	param, message string
}

func (r *autoRefusal) response(req *http.Request) *http.Response {
	var param any
	if r.param != "" {
		param = r.param
	}
	body := api.Raw(api.Object{"error": api.Object{"message": r.message, "type": errTypeInvalidRequest, "param": param, "code": nil}})
	return &http.Response{
		Status:        strconv.Itoa(http.StatusBadRequest) + " " + http.StatusText(http.StatusBadRequest),
		StatusCode:    http.StatusBadRequest,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": {"application/json"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}
