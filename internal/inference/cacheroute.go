package inference

import (
	"slices"
	"strconv"
)

// The derivation of the key that keeps a conversation's requests on one
// replica, ported from the model router (cacheroute/cacheroute.go). The key
// covers the request's cache_salt and the start of its prompt, so requests
// that can share an engine's prompt cache carry the same key.

// routeKeyDomainTag namespaces routing-key derivation. Tags are hashed
// unframed, so none is a prefix of another.
const routeKeyDomainTag = "tinfoil/route-key/v1"

// prefixWindowCap bounds how much prompt prefix feeds the routing key
// (~256 tokens). A routing hint only: the engine's byte-exact prefix cache
// remains the correctness boundary.
const prefixWindowCap = 1024

// minRoutePromptBytes is the eligibility floor: shorter prompts aren't worth
// pinning to a replica.
const minRoutePromptBytes = 4096

// routeKey classifies a parsed OpenAI-compatible body and, when it is
// eligible, derives its routing key under secret. salt is the request's
// cache_salt ("" when it has none), without which a request has no key, as
// it has none without prompt fields, or below the floor unless it names a
// prompt_cache_key.
func routeKey(body map[string]any, path, salt, secret string) ([32]byte, bool) {
	promptCacheKey, _ := body["prompt_cache_key"].(string)
	tools, system, user := promptFields(body, path)
	switch {
	case salt == "":
	case tools == nil && system == nil && user == nil && promptCacheKey == "":
	case promptLen(body, path, tools) < minRoutePromptBytes && promptCacheKey == "":
	default:
		return deriveKey(secret, salt, promptCacheKey, tools, system, user), true
	}
	return [32]byte{}, false
}

// deriveKey computes
//
//	Sum(tag, secret, salt, prompt_cache_key, tools, system, first user message)
//
// with the three prompt fields flattened and capped to prefixWindowCap
// across their total. Sum length-prefixes every field, so boundaries can't
// shift. The construction is pinned by test vectors.
func deriveKey(secret, salt, promptCacheKey string, tools, system, user any) [32]byte {
	budget := prefixWindowCap
	toolsB := flattenValue(tools, budget)
	budget -= len(toolsB)
	systemB := flattenValue(system, budget)
	budget -= len(systemB)
	userB := flattenValue(user, budget)
	return saltSum(routeKeyDomainTag, secret, salt, promptCacheKey, string(toolsB), string(systemB), string(userB))
}

// promptFields pulls the routing-relevant fields out of the parsed body in
// prompt-render order (tools → system → first user message), per endpoint
// shape. Keying on parsed fields rather than raw body bytes keeps volatile
// non-prompt content (sampling params, marshaler field order) out of the
// key. A missing field is nil.
func promptFields(body map[string]any, path string) (tools, system, user any) {
	tools = body["tools"]

	switch path {
	case "/v1/responses":
		system = body["instructions"]
		switch input := body["input"].(type) {
		case string:
			user = input
		case []any:
			user = firstMessageContent(input, "user")
		}
	case "/v1/completions":
		user = body["prompt"]
	default: // /v1/chat/completions and anything chat-shaped
		if messages, ok := body["messages"].([]any); ok {
			// Clients use either role for the system prompt.
			system = firstMessageContent(messages, "system", "developer")
			user = firstMessageContent(messages, "user")
		}
	}
	return tools, system, user
}

// firstMessageContent returns the content of the first message whose role is
// one of roles, or nil.
func firstMessageContent(messages []any, roles ...string) any {
	for _, m := range messages {
		msg, ok := m.(map[string]any)
		if !ok {
			continue
		}
		role, _ := msg["role"].(string)
		for _, want := range roles {
			if role == want {
				return msg["content"]
			}
		}
	}
	return nil
}

// promptLen approximates whole-prompt size — tools plus all message
// contents — by summing reachable string bytes. A size proxy for the floor
// threshold, not a token count.
func promptLen(body map[string]any, path string, tools any) int {
	n := valueLen(tools)
	switch path {
	case "/v1/responses":
		n += valueLen(body["instructions"])
		n += messageContentLen(body["input"])
	case "/v1/completions":
		n += valueLen(body["prompt"])
	default:
		n += messageContentLen(body["messages"])
	}
	return n
}

// messageContentLen sums valueLen over each message's content field;
// non-list shapes are measured directly.
func messageContentLen(v any) int {
	list, ok := v.([]any)
	if !ok {
		return valueLen(v)
	}
	n := 0
	for _, m := range list {
		if msg, ok := m.(map[string]any); ok {
			n += valueLen(msg["content"])
		}
	}
	return n
}

// valueLen sums the string bytes reachable from v without building
// anything.
func valueLen(v any) int {
	switch x := v.(type) {
	case string:
		return len(x)
	case []any:
		n := 0
		for _, e := range x {
			n += valueLen(e)
		}
		return n
	case map[string]any:
		n := 0
		for _, e := range x {
			n += valueLen(e)
		}
		return n
	default:
		return 0
	}
}

// flattenValue renders a parsed JSON value into deterministic bytes for the
// prefix window, spending at most budget. It replaces json.Marshal for one
// reason: boundedness — a multimodal message can carry megabytes of inline
// image data, and the walk must stop at the budget rather than marshal the
// whole value first.
func flattenValue(v any, budget int) []byte {
	if budget <= 0 {
		return nil
	}
	buf := make([]byte, 0, min(budget, 256))
	buf = appendFlattened(buf, v, budget)
	return buf
}

// appendFlattened appends v's flattening to buf, never growing past budget.
// Determinism is load-bearing: map keys visit in sorted order, every
// element is length-prefixed so boundaries can't shift, and scalars render
// via strconv.
func appendFlattened(buf []byte, v any, budget int) []byte {
	if len(buf) >= budget {
		return buf
	}
	switch x := v.(type) {
	case nil:
		// A missing field contributes nothing.
	case string:
		buf = appendFramed(buf, x, budget)
	case bool:
		buf = appendFramed(buf, strconv.FormatBool(x), budget)
	case float64:
		buf = appendFramed(buf, strconv.FormatFloat(x, 'g', -1, 64), budget)
	case []any:
		for _, e := range x {
			if len(buf) >= budget {
				break
			}
			buf = appendFlattened(buf, e, budget)
		}
	case map[string]any:
		for _, k := range sortedKeys(x) {
			if len(buf) >= budget {
				break
			}
			buf = appendFramed(buf, k, budget)
			buf = appendFlattened(buf, x[k], budget)
		}
	default:
		// json.Number renders via String(); anything else contributes
		// nothing.
		if s, ok := v.(interface{ String() string }); ok {
			buf = appendFramed(buf, s.String(), budget)
		}
	}
	return buf
}

// appendFramed appends lp(s) = uint32_be(len(s)) ‖ s, truncating s so the
// frame fits the budget. Truncating before framing is load-bearing twice:
// the header encodes the window-visible length, so bytes beyond the window
// can never influence the key (a growing prompt with a stable prefix must
// keep its key), and a multi-megabyte leaf costs at most the window, never a
// full copy.
func appendFramed(buf []byte, s string, budget int) []byte {
	room := budget - len(buf) - 4
	if room <= 0 {
		return buf
	}
	if len(s) > room {
		s = s[:room]
	}
	n := uint32(len(s))
	buf = append(buf, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	return append(buf, s...)
}

// sortedKeys returns m's keys sorted, for deterministic traversal.
func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
