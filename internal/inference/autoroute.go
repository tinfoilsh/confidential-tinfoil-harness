package inference

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
)

// The choice of a model and reasoning effort for a request that names Auto,
// ported from the model router (autoroute/autoroute.go). The caller states
// how capable a model it wants as an intelligence level, which is matched
// against the per-effort intelligence scores the control plane publishes for
// each chat model.

const (
	// intelligenceHeader carries the requested intelligence level when the
	// body does not.
	intelligenceHeader = "X-Tinfoil-Intelligence"

	// autoOptionsField is the body field that may carry the requested
	// intelligence level as {"intelligence": N}. It is always removed from
	// the body before the request is sent on.
	autoOptionsField = "auto_model_options"

	// intelligenceKey is the key inside autoOptionsField that holds the level.
	intelligenceKey = "intelligence"

	// minIntelligence and maxIntelligence bound the requested level, which is
	// normalized so that maxIntelligence corresponds to the highest-scoring
	// model and effort among the candidates.
	minIntelligence = 0
	maxIntelligence = 100

	// defaultIntelligence is used when the caller states no level.
	defaultIntelligence = 50

	// effortPlaceholder is replaced inside a reasoning enable fragment with
	// the model's native effort value.
	effortPlaceholder = "$EFFORT"

	// effortOff selects a model with reasoning disabled; effortOn selects a
	// model whose reasoning is always enabled and has no effort knob.
	effortOff = "off"
	effortOn  = "on"

	// effortHigh is the strongest client-facing effort key.
	effortHigh = "high"

	// clientEffortField is the OpenAI chat completions effort parameter and
	// clientReasoningField/clientEffortKey its Responses API equivalent
	// (reasoning.effort). Both are removed so that the chosen effort governs
	// every reading of the request.
	clientEffortField    = "reasoning_effort"
	clientReasoningField = "reasoning"
	clientEffortKey      = "effort"
)

// visualPartTypes are the content part types that carry images or files a
// text-only model cannot read.
var visualPartTypes = map[string]bool{
	"image_url":   true,
	"input_image": true,
	"file":        true,
	"input_file":  true,
}

// endpointParams holds the request fragments that switch a model's reasoning
// on or off for one API endpoint. Enable may contain the literal "$EFFORT"
// placeholder, which applyEffort replaces with the model's native effort.
type endpointParams struct {
	Enable  map[string]any `json:"enable"`
	Disable map[string]any `json:"disable"`
}

// autoReasoning describes how to apply a reasoning setting to a request for
// one model, as published by the control plane. Params is keyed by endpoint
// path; EffortMap translates the client-facing effort key (low, medium, high)
// to the model's native value.
type autoReasoning struct {
	Params    map[string]endpointParams `json:"params"`
	EffortMap map[string]string         `json:"effort_map"`
}

// autoModel is one model Auto may choose.
type autoModel struct {
	Name       string
	Multimodal bool
	Scores     map[string]int
	Reasoning  *autoReasoning
}

// autoCandidate is one (model, effort) pair Auto may choose.
type autoCandidate struct {
	Model  autoModel
	Effort string
	// Score is the published intelligence score for this pair.
	Score int
	// Level is Score normalized to the minIntelligence..maxIntelligence range
	// against the highest score among the candidates.
	Level int
}

// parseIntelligence extracts the requested intelligence level. The body's
// autoOptionsField object takes precedence over intelligenceHeader, and an
// absent level falls back to defaultIntelligence. The autoOptionsField is
// removed from the body whatever its shape.
func parseIntelligence(header http.Header, body map[string]any) (int, error) {
	raw, present := body[autoOptionsField]
	delete(body, autoOptionsField)
	if present {
		if options, ok := raw.(map[string]any); ok {
			if value, ok := options[intelligenceKey]; ok {
				return intelligenceFromJSON(value)
			}
		}
	}
	if value := strings.TrimSpace(header.Get(intelligenceHeader)); value != "" {
		level, err := strconv.Atoi(value)
		if err != nil {
			return 0, &intelligenceError{
				Message: fmt.Sprintf(errMsgInvalidHeader, intelligenceHeader, minIntelligence, maxIntelligence),
			}
		}
		return validateIntelligence(level, "")
	}
	return defaultIntelligence, nil
}

const (
	errMsgInvalidHeader = "Invalid %s header: must be an integer between %d and %d."
	errMsgInvalidParam  = "Invalid parameter: '%s' must be an integer between %d and %d."
	errMsgOutOfRange    = "Invalid intelligence level %d: must be between %d and %d."
)

// intelligenceParam is the JSON path reported when the body's intelligence
// value is rejected.
var intelligenceParam = autoOptionsField + "." + intelligenceKey

// intelligenceError reports a rejected intelligence level. Param names the
// body field at fault, or is empty when the value came from the header.
type intelligenceError struct {
	Param   string
	Message string
}

func (e *intelligenceError) Error() string {
	return e.Message
}

func intelligenceFromJSON(value any) (int, error) {
	switch number := value.(type) {
	case json.Number:
		if parsed, err := number.Float64(); err == nil {
			return intelligenceFromJSON(parsed)
		}
	case float64:
		if number == math.Trunc(number) && number >= math.MinInt && number < -float64(math.MinInt) {
			return validateIntelligence(int(number), intelligenceParam)
		}
	}
	return 0, &intelligenceError{
		Param:   intelligenceParam,
		Message: fmt.Sprintf(errMsgInvalidParam, intelligenceParam, minIntelligence, maxIntelligence),
	}
}

func validateIntelligence(level int, param string) (int, error) {
	if level < minIntelligence || level > maxIntelligence {
		return 0, &intelligenceError{
			Param:   param,
			Message: fmt.Sprintf(errMsgOutOfRange, level, minIntelligence, maxIntelligence),
		}
	}
	return level, nil
}

// hasVisualInput reports whether any message in the request carries an image
// or file content part, for both chat completions and Responses payloads.
func hasVisualInput(body map[string]any) bool {
	for _, field := range []string{"messages", "input"} {
		items, ok := body[field].([]any)
		if !ok {
			continue
		}
		for _, item := range items {
			msg, ok := item.(map[string]any)
			if !ok {
				continue
			}
			parts, ok := msg["content"].([]any)
			if !ok {
				continue
			}
			for _, rawPart := range parts {
				part, ok := rawPart.(map[string]any)
				if !ok {
					continue
				}
				if partType, _ := part["type"].(string); visualPartTypes[partType] {
					return true
				}
			}
		}
	}
	return false
}

// rankAuto expands the models into (model, effort) candidates and orders them
// by how closely their normalized level matches target. Ties prefer
// multimodal models, then the higher score, then the model name for
// determinism. When requireMultimodal is set, text-only models are excluded
// entirely.
func rankAuto(models []autoModel, target int, requireMultimodal bool) []autoCandidate {
	maxScore := 0
	for _, model := range models {
		for _, score := range model.Scores {
			if score > maxScore {
				maxScore = score
			}
		}
	}
	if maxScore == 0 {
		return nil
	}

	var candidates []autoCandidate
	for _, model := range models {
		if requireMultimodal && !model.Multimodal {
			continue
		}
		for effort, score := range model.Scores {
			candidates = append(candidates, autoCandidate{
				Model:  model,
				Effort: effort,
				Score:  score,
				Level:  normalize(score, maxScore),
			})
		}
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		da, db := abs(a.Level-target), abs(b.Level-target)
		if da != db {
			return da < db
		}
		if a.Model.Multimodal != b.Model.Multimodal {
			return a.Model.Multimodal
		}
		if a.Score != b.Score {
			return a.Score > b.Score
		}
		if a.Model.Name != b.Model.Name {
			return a.Model.Name < b.Model.Name
		}
		return a.Effort < b.Effort
	})
	return candidates
}

// applyEffort rewrites body so the chosen candidate's reasoning setting is in
// effect for the given endpoint path. The chosen setting wins over any
// reasoning fields the request carried, so a request for Auto cannot pin an
// expensive effort: the generic effort fields are always removed, and the
// model's own fragment is merged in when it describes the endpoint.
func applyEffort(body map[string]any, path string, candidate autoCandidate) {
	delete(body, clientEffortField)
	if clientReasoning, ok := body[clientReasoningField].(map[string]any); ok {
		delete(clientReasoning, clientEffortKey)
		if len(clientReasoning) == 0 {
			delete(body, clientReasoningField)
		}
	}

	reasoning := candidate.Model.Reasoning
	if reasoning == nil {
		return
	}
	endpoint, ok := reasoning.Params[path]
	if !ok {
		return
	}

	var fragment map[string]any
	switch candidate.Effort {
	case effortOff:
		fragment = endpoint.Disable
	case effortOn:
		// Always-on models have no effort knob, but their enable fragment
		// may still carry a placeholder; fill it with the strongest effort.
		fragment = substituteEffort(endpoint.Enable, nativeEffort(reasoning, effortHigh)).(map[string]any)
	default:
		fragment = substituteEffort(endpoint.Enable, nativeEffort(reasoning, candidate.Effort)).(map[string]any)
	}
	if fragment == nil {
		return
	}
	mergeInto(body, fragment)
}

// nativeEffort translates a client-facing effort key to the model's native
// value, or returns the key unchanged when the model has no mapping for it.
func nativeEffort(reasoning *autoReasoning, effort string) string {
	if mapped, ok := reasoning.EffortMap[effort]; ok {
		return mapped
	}
	return effort
}

// substituteEffort returns a deep copy of value with every effortPlaceholder
// string replaced by native.
func substituteEffort(value any, native string) any {
	switch v := value.(type) {
	case string:
		if v == effortPlaceholder {
			return native
		}
		return v
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, inner := range v {
			out[key] = substituteEffort(inner, native)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, inner := range v {
			out[i] = substituteEffort(inner, native)
		}
		return out
	default:
		return v
	}
}

// mergeInto deep-merges src into dst, recursing into nested objects present
// on both sides and overwriting everything else.
func mergeInto(dst, src map[string]any) {
	for key, value := range src {
		srcMap, srcIsMap := value.(map[string]any)
		dstMap, dstIsMap := dst[key].(map[string]any)
		if srcIsMap && dstIsMap {
			mergeInto(dstMap, srcMap)
			continue
		}
		if srcIsMap {
			copied := make(map[string]any, len(srcMap))
			mergeInto(copied, srcMap)
			dst[key] = copied
			continue
		}
		dst[key] = value
	}
}

func normalize(score, maxScore int) int {
	return int(math.Round(float64(score) * maxIntelligence / float64(maxScore)))
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
