package inference

import (
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// scopedRequest sends a request through scope and returns the body and the
// cache prefix that left it.
func scopedRequest(t *testing.T, scope *cacheScope, url, contentType, credential, body string) (string, string) {
	t.Helper()
	var sent, prefix string
	scope.next = roundTrip(func(r *http.Request) (*http.Response, error) {
		raw, _ := io.ReadAll(r.Body)
		if again, _ := r.GetBody(); again != nil {
			if replay, _ := io.ReadAll(again); string(replay) != string(raw) {
				t.Errorf("a replay sends %q, not %q", replay, raw)
			}
		}
		sent, prefix = string(raw), r.Header.Get(cachePrefixHeader)
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
	})
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set(cachePrefixHeader, "chosen-by-the-sender")
	if credential != "" {
		req.Header.Set("Authorization", "Bearer "+credential)
	}
	resp, err := scope.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if req.Header.Get(cachePrefixHeader) != "chosen-by-the-sender" {
		t.Error("the sender's request was changed")
	}
	return sent, prefix
}

func scopedChat(t *testing.T, scope *cacheScope, credential, body string) (map[string]any, string) {
	t.Helper()
	sent, prefix := scopedRequest(t, scope, "https://gateway.example/v1/chat/completions", "application/json", credential, body)
	var fields map[string]any
	if err := json.Unmarshal([]byte(sent), &fields); err != nil {
		t.Fatalf("%v: %s", err, sent)
	}
	return fields, prefix
}

// bigPrompt is a chat body whose prompt clears the floor of the routing key.
func bigPrompt(members string) string {
	return `{"model":"m",` + members + `"messages":[{"role":"system","content":"` + strings.Repeat("s", 3000) + `"},{"role":"user","content":"` + strings.Repeat("u", 3000) + `"}]}`
}

// A chat keeps its cache and its replica when its access token is renewed:
// the salt and the prefix follow the token's subject, as the model router's
// do, and the secret the chat names. Any other credential is its own
// identity.
func TestACacheScopeOutlastsTheTokenItStartedWith(t *testing.T) {
	scope := newCacheScope(nil, "")
	body := bigPrompt(`"user_cache_secret":"chat-1",`)
	first, firstPrefix := scopedChat(t, scope, accessToken(`{"sub":"user_42","exp":1}`), body)
	renewed, renewedPrefix := scopedChat(t, scope, accessToken(`{"sub":"user_42","exp":2}`), body)
	if first[cacheSaltField] != deriveSalt("user_42", "chat-1") || renewed[cacheSaltField] != first[cacheSaltField] {
		t.Fatalf("salts %v and %v, want the subject's for the chat, %q", first[cacheSaltField], renewed[cacheSaltField], deriveSalt("user_42", "chat-1"))
	}
	if firstPrefix == "" || renewedPrefix != firstPrefix {
		t.Fatalf("prefixes %q and %q, want one for both tokens", firstPrefix, renewedPrefix)
	}
	for name, other := range map[string]struct{ credential, body string }{
		"another subject": {accessToken(`{"sub":"user_43","exp":1}`), body},
		"another chat":    {accessToken(`{"sub":"user_42","exp":1}`), bigPrompt(`"user_cache_secret":"chat-2",`)},
		"no chat":         {accessToken(`{"sub":"user_42","exp":1}`), bigPrompt("")},
	} {
		if sent, prefix := scopedChat(t, scope, other.credential, other.body); sent[cacheSaltField] == first[cacheSaltField] || prefix == firstPrefix {
			t.Errorf("%s shares the chat's salt %v or prefix %q", name, sent[cacheSaltField], prefix)
		}
	}
	if sent, _ := scopedChat(t, scope, "tk_abc123", body); sent[cacheSaltField] != deriveSalt("tk_abc123", "chat-1") {
		t.Fatalf("a key's salt is %v, want the key's own, %q", sent[cacheSaltField], deriveSalt("tk_abc123", "chat-1"))
	}
}

// The secret a sender names its scope with stays in the harness, and no
// sender chooses the salt or the prefix: not on an endpoint whose engine
// takes a salt, and not on one that takes none, where nothing is set.
func TestNoSenderChoosesTheCacheScope(t *testing.T) {
	scope := newCacheScope(nil, "/mounted")
	chosen := `{"model":"m","cache_salt":"chosen","user_cache_secret":"chat-1","seed":12345678901234567890,"input":"text"}`
	sent, prefix := scopedRequest(t, scope, "https://gateway.example/mounted/v1/embeddings", "application/json", "tk_abc123", chosen)
	if sent != `{"input":"text","model":"m","seed":12345678901234567890}` || prefix != "" {
		t.Fatalf("an embedding left as %s with prefix %q", sent, prefix)
	}
	fields, _ := scopedChat(t, newCacheScope(nil, ""), "tk_abc123", strings.Replace(bigPrompt(`"user_cache_secret":"chat-1",`), `{`, `{"cache_salt":"chosen",`, 1))
	if _, secret := fields[userCacheSecretField]; secret || fields[cacheSaltField] != deriveSalt("tk_abc123", "chat-1") {
		t.Fatalf("a chat left with secret %v and salt %v", fields[userCacheSecretField], fields[cacheSaltField])
	}
	// A request without a credential has no identity to anchor a salt to.
	if fields, prefix := scopedChat(t, newCacheScope(nil, ""), "", bigPrompt(`"cache_salt":"chosen",`)); len(fields) != 2 || prefix != "" {
		t.Fatalf("a request without a credential left as %v with prefix %q", fields, prefix)
	}
	// A body that is not JSON is sent as it is, without the sender's prefix.
	if sent, prefix := scopedRequest(t, scope, "https://gateway.example/mounted/v1/audio/transcriptions", "multipart/form-data; boundary=b", "tk_abc123", "--b--"); sent != "--b--" || prefix != "" {
		t.Fatalf("an upload left as %q with prefix %q", sent, prefix)
	}
}

// The prefix is the routing key of the salt and the start of the prompt
// under a secret each harness draws for itself, below the gateway's mount, so
// that nothing outside the harness can compute it. A prompt below the floor
// has none.
func TestTheCachePrefixIsKeyedInTheHarness(t *testing.T) {
	scope := newCacheScope(nil, "/mounted")
	body := bigPrompt(`"user_cache_secret":"chat-1",`)
	sent, prefix := scopedRequest(t, scope, "https://gateway.example/mounted/v1/chat/completions", "application/json", "tk_abc123", body)
	var fields map[string]any
	json.Unmarshal([]byte(sent), &fields)
	key, keyed := routeKey(fields, "/v1/chat/completions", deriveSalt("tk_abc123", "chat-1"), scope.secret)
	if !keyed || prefix != hex.EncodeToString(key[:]) {
		t.Fatalf("prefix %q, want the routing key %x", prefix, key)
	}
	if _, other := scopedRequest(t, newCacheScope(nil, "/mounted"), "https://gateway.example/mounted/v1/chat/completions", "application/json", "tk_abc123", body); other == prefix {
		t.Fatal("two harnesses key the prefix alike")
	}
	if _, small := scopedChat(t, newCacheScope(nil, ""), "tk_abc123", `{"model":"m","user_cache_secret":"chat-1","messages":[{"role":"user","content":"hi"}]}`); small != "" {
		t.Fatalf("a prompt below the floor left with prefix %q", small)
	}
}
