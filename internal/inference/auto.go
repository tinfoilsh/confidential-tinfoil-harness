package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tinfoilsh/encrypted-http-body-protocol/protocol"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

const (
	// autoModelsPath is where the gateway lists the models it routes, with
	// the intelligence scores and reasoning parameters the control plane
	// publishes for each.
	autoModelsPath = "/v1/models"
	// autoFetchTimeout bounds one reading of that list.
	autoFetchTimeout = 15 * time.Second

	// autoAttempts is how many models one request for Auto is sent to at
	// most, each after the gateway had no replica of the one before it for
	// the caller.
	autoAttempts = 3

	// maxIntelligenceScore is the upper bound of the Artificial Analysis
	// Intelligence Index, which the control plane publishes per model and
	// reasoning setting.
	maxIntelligenceScore = 100

	chatModelType = "chat"
)

// What a request for Auto that no model serves is answered with, as the
// model router words and types it. A model without a replica is answered
// for with a delay before another try.
const (
	errMsgAutoNoMultimodal       = "Model 'auto' has no multimodal model available for image or file input."
	errMsgAutoNoScores           = "Model 'auto' is not available: no models publish intelligence scores."
	errMsgModelUnavailable       = "The model '%s' is temporarily unavailable. Please try again later."
	errTypeInvalidRequest        = "invalid_request_error"
	errTypeServiceUnavailable    = "service_unavailable_error"
	errCodeModelUnavailable      = "model_unavailable"
	modelUnavailableRetrySeconds = 30
)

// autoChoices is what Auto chooses between: the chat models the gateway
// lists with intelligence scores.
type autoChoices struct {
	mu     sync.RWMutex
	models []autoModel
}

func (c *autoChoices) get() []autoModel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.models
}

// ChooseAuto has the harness choose the model of every request for Auto, as
// the model router does, and send the request through gateway under the
// chosen model's name.
func (inf *Models) ChooseAuto(gateway *Service) {
	mount := ""
	if base, err := url.Parse(gateway.URL); err == nil {
		mount = base.Path
	}
	inf.Auto = &Model{
		Name:     domain.AutoModelName,
		Endpoint: gateway.URL + chatCompletionsPath,
		Client:   &http.Client{Transport: &autoTransport{next: gateway.Client.Transport, inf: inf, mount: mount}},
	}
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
// names Auto and sends it through next under the chosen model's name: the
// best fit, and the next one when the gateway has no replica of a model for
// the caller, autoAttempts models at most. The gateway alone knows which
// replicas serve a caller, the ones reserved for it among them. mount is the
// path the gateway is served under, which a model's reasoning parameters,
// keyed by API path, do not carry.
type autoTransport struct {
	next  http.RoundTripper
	inf   *Models
	mount string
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
	send := func(raw []byte) (*http.Response, error) {
		out := req.Clone(req.Context())
		out.Body, out.ContentLength = io.NopCloser(bytes.NewReader(raw)), int64(len(raw))
		out.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(raw)), nil }
		return t.next.RoundTrip(out)
	}
	body, err := decodeObject(raw)
	if name, _ := body["model"].(string); err != nil || name != domain.AutoModelName {
		return send(raw)
	}
	candidates, refused := autoCandidates(t.inf.auto.get(), req.Header, body)
	if refused != nil {
		return refused.response(req), nil
	}
	path := strings.TrimPrefix(req.URL.Path, t.mount)
	without := map[string]bool{}
	for _, candidate := range candidates {
		if without[candidate.Model.Name] {
			continue
		}
		// Each model's reasoning parameters are merged into the request as
		// it was sent.
		chosen, _ := decodeObject(raw)
		delete(chosen, autoOptionsField)
		applyEffort(chosen, path, candidate)
		chosen["model"] = candidate.Model.Name
		sent, err := json.Marshal(chosen)
		if err != nil {
			return nil, err
		}
		slog.Debug("resolved auto model", "model", candidate.Model.Name, "effort", candidate.Effort, "level", candidate.Level)
		resp, err := send(sent)
		if err != nil || !withoutReplica(resp) {
			return resp, err
		}
		resp.Body.Close()
		slog.Info("auto passes over a model without a replica for the caller", "model", candidate.Model.Name)
		without[candidate.Model.Name] = true
		if len(without) == autoAttempts {
			break
		}
	}
	// No replica: the answer is the best fit's, as serving it gives.
	return modelUnavailable(candidates[0].Model.Name).response(req), nil
}

// withoutReplica reports whether resp is the gateway's refusal of a request
// whose model it has no replica of for the caller: a 503 that names no delay
// and that no model's enclave sealed. A rate limit, an overloaded model,
// which names a delay, and every answer of a model stay the request's
// answer.
func withoutReplica(resp *http.Response) bool {
	return resp.StatusCode == http.StatusServiceUnavailable && resp.Header.Get("Retry-After") == "" && resp.Header.Get(protocol.ResponseNonceHeader) == ""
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

// autoCandidates ranks the models and reasoning efforts a request for Auto
// may be sent under, best fit first, as the model router does. The requested
// intelligence level (the body's auto_model_options, then the
// X-Tinfoil-Intelligence header, then the default) is matched against the
// per-effort scores of models, and a request that carries images or files
// only considers multimodal models.
func autoCandidates(models []autoModel, header http.Header, body map[string]any) ([]autoCandidate, *autoRefusal) {
	target, err := parseIntelligence(header, body)
	if err != nil {
		var invalid *intelligenceError
		errors.As(err, &invalid)
		return nil, &autoRefusal{status: http.StatusBadRequest, kind: errTypeInvalidRequest, param: invalid.Param, message: invalid.Message}
	}
	visual := hasVisualInput(body)
	ranked := rankAuto(models, target, visual)
	if len(ranked) == 0 {
		message := errMsgAutoNoScores
		if visual {
			message = errMsgAutoNoMultimodal
		}
		return nil, &autoRefusal{status: http.StatusBadRequest, kind: errTypeInvalidRequest, param: "model", message: message}
	}
	return ranked, nil
}

// autoRefusal is the answer to a request for Auto that no model serves, in
// OpenAI's error shape, as the model router answers it.
type autoRefusal struct {
	status                     int
	kind, code, param, message string
	// retryAfter is the delay in seconds the answer names, if any.
	retryAfter int
}

// modelUnavailable is the answer for a model without a replica, which names
// a delay.
func modelUnavailable(model string) *autoRefusal {
	return &autoRefusal{status: http.StatusServiceUnavailable, kind: errTypeServiceUnavailable, code: errCodeModelUnavailable, message: fmt.Sprintf(errMsgModelUnavailable, model), retryAfter: modelUnavailableRetrySeconds}
}

func (r *autoRefusal) response(req *http.Request) *http.Response {
	nullable := func(s string) any {
		if s == "" {
			return nil
		}
		return s
	}
	body := api.Raw(api.Object{"error": api.Object{"message": r.message, "type": r.kind, "param": nullable(r.param), "code": nullable(r.code)}})
	header := http.Header{"Content-Type": {"application/json"}}
	if r.retryAfter > 0 {
		header.Set("Retry-After", strconv.Itoa(r.retryAfter))
	}
	return &http.Response{
		Status:        strconv.Itoa(r.status) + " " + http.StatusText(r.status),
		StatusCode:    r.status,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}
