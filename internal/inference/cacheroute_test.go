package inference

import (
	"encoding/hex"
	"strings"
	"testing"
)

// The tests of the routing key, ported from the model router
// (cacheroute/cacheroute_test.go).

const testSalt = "0000000000000000000000000000000000000000000" // 43 chars, like a real salt

// chatBody builds a chat-completions body.
func chatBody(system, user string) map[string]any {
	return map[string]any{
		"model": "test",
		"messages": []any{
			map[string]any{"role": "system", "content": system},
			map[string]any{"role": "user", "content": user},
		},
	}
}

// bigChatBody is a chat-completions body whose prompt clears the floor.
func bigChatBody() map[string]any {
	return chatBody(strings.Repeat("s", 3000), strings.Repeat("u", 3000))
}

func withCacheKey(body map[string]any, key string) map[string]any {
	out := make(map[string]any, len(body)+1)
	for k, v := range body {
		out[k] = v
	}
	out["prompt_cache_key"] = key
	return out
}

func TestRouteKeyFunnel(t *testing.T) {
	small := chatBody("sys", "hi")

	tests := []struct {
		name  string
		body  map[string]any
		salt  string
		keyed bool
	}{
		{"no salt", bigChatBody(), "", false},
		{"no prompt fields", map[string]any{"model": "test"}, testSalt, false},
		{"below floor", small, testSalt, false},
		{"prompt_cache_key overrides floor", withCacheKey(small, "grp"), testSalt, true},
		{"eligible", bigChatBody(), testSalt, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, keyed := routeKey(tt.body, "/v1/chat/completions", tt.salt, ""); keyed != tt.keyed {
				t.Fatalf("keyed = %v, want %v", keyed, tt.keyed)
			}
		})
	}
}

func TestRouteKeyEndpointShapes(t *testing.T) {
	long := strings.Repeat("x", 5000)
	keyOf := func(body map[string]any, path string) [32]byte {
		t.Helper()
		key, keyed := routeKey(body, path, testSalt, "")
		if !keyed {
			t.Fatalf("%s: not keyed", path)
		}
		return key
	}
	other := strings.Repeat("y", 5000)
	// Each endpoint's own prompt fields must feed its key.
	for name, shape := range map[string]struct {
		path       string
		one, other map[string]any
	}{
		"responses instructions": {"/v1/responses", map[string]any{"instructions": "one", "input": long}, map[string]any{"instructions": "two", "input": long}},
		"responses string input": {"/v1/responses", map[string]any{"instructions": "sys", "input": long}, map[string]any{"instructions": "sys", "input": other}},
		"responses list input": {"/v1/responses",
			map[string]any{"instructions": "sys", "input": []any{map[string]any{"role": "user", "content": long}}},
			map[string]any{"instructions": "sys", "input": []any{map[string]any{"role": "user", "content": other}}}},
		"completions prompt": {"/v1/completions", map[string]any{"prompt": long}, map[string]any{"prompt": other}},
	} {
		if keyOf(shape.one, shape.path) == keyOf(shape.other, shape.path) {
			t.Errorf("%s does not change the key on %s", name, shape.path)
		}
	}
}

// The window is 1 KB: a difference past it must not move the key, and one
// inside it must.
func TestRouteKeyWindowCap(t *testing.T) {
	keyOf := func(user string) [32]byte {
		t.Helper()
		key, keyed := routeKey(chatBody(strings.Repeat("s", 3000), user), "/v1/chat/completions", testSalt, "")
		if !keyed {
			t.Fatal("not keyed")
		}
		return key
	}
	if keyOf(strings.Repeat("u", 3000)) != keyOf(strings.Repeat("v", 3000)) {
		t.Error("a difference past the window moved the key")
	}
	short := func(system string) [32]byte {
		key, _ := routeKey(chatBody(system, strings.Repeat("u", 5000)), "/v1/chat/completions", testSalt, "")
		return key
	}
	if short("one") == short("two") {
		t.Error("a difference inside the window did not move the key")
	}
}

// The construction is pinned twice: by a hand-framed reference and by
// goldens from an independent implementation. Changing it moves every
// conversation to another replica.
func TestDeriveKeyPinned(t *testing.T) {
	body := withCacheKey(chatBody("sys prompt", "user prompt"), "group-1")
	delete(body, "model")
	lp := func(s string) string {
		n := len(s)
		return string([]byte{byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}) + s
	}
	for _, tc := range []struct{ secret, golden string }{
		{"", "f3f6287264aaf4d7fe1a8ded41fdf7e78b7ebac31ebe0e15fc029599ccd6b4e4"},
		{"test-routing-secret-0123456789abcdef", "6e6be0988ec76eb2e5d4c4b23ae0a4cecadcf4fbd27911570e164b894b6bf0a3"},
	} {
		got, keyed := routeKey(body, "/v1/chat/completions", testSalt, tc.secret)
		if !keyed {
			t.Fatalf("secret %q: not keyed", tc.secret)
		}
		// String contents flatten to lp(content); the window fields are
		// summed as separate lp() fields after the routing secret, the salt
		// and the prompt_cache_key, under the routing-key domain tag.
		if want := saltSum(routeKeyDomainTag, tc.secret, testSalt, "group-1", "", lp("sys prompt"), lp("user prompt")); got != want {
			t.Fatalf("secret %q: key = %x, want hand-framed %x", tc.secret, got, want)
		}
		if h := hex.EncodeToString(got[:]); h != tc.golden {
			t.Fatalf("secret %q: key = %s, want golden %s", tc.secret, h, tc.golden)
		}
	}
}
