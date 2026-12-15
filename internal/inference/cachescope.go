package inference

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"
)

const (
	// cachePrefixHeader carries a request's routing key to the gateway, which
	// keeps requests with the same key on one replica.
	cachePrefixHeader = "X-Tinfoil-Cache-Prefix"
	// The members of a request that scope the engine's prompt cache: the
	// secret a sender names its scope with, which never leaves the harness,
	// and the salt the engine reads.
	userCacheSecretField = "user_cache_secret"
	cacheSaltField       = "cache_salt"
	bearerScheme         = "bearer "
	routeSecretBytes     = 32
)

// cacheScope scopes the prompt cache of the requests it sends on, as the
// model router does. It takes user_cache_secret and any cache_salt out of a
// request's body, since the salt decides who shares an engine's cache and no
// sender may choose it. On the endpoints whose engines take one, it sets the
// cache_salt derived from the caller's identity and the secret, and the
// routing key of the salt and the start of the prompt as the cache prefix.
// The identity lasts across an access token's renewals, so a chat keeps its
// cache and its replica when its token changes.
type cacheScope struct {
	next http.RoundTripper
	// secret keys the cache prefix. The gateway reads the prefix, so the
	// secret is drawn when the harness starts and never leaves it: without
	// it, whoever knows a request's salt could test guesses of the prompt
	// against the prefix.
	secret string
	// mount is the path the gateway is served under, which the engines'
	// endpoint paths do not carry.
	mount string
}

// newCacheScope scopes the cache of the requests sent through next to the
// gateway served under mount, with a routing secret of its own.
func newCacheScope(next http.RoundTripper, mount string) *cacheScope {
	secret := make([]byte, routeSecretBytes)
	rand.Read(secret)
	return &cacheScope{next: next, secret: hex.EncodeToString(secret), mount: mount}
}

func (t *cacheScope) RoundTrip(req *http.Request) (*http.Response, error) {
	out := req.Clone(req.Context())
	out.Header.Del(cachePrefixHeader)
	if media, _, _ := mime.ParseMediaType(req.Header.Get("Content-Type")); req.Method != http.MethodPost || req.Body == nil || req.Body == http.NoBody || media != "application/json" {
		return t.next.RoundTrip(out)
	}
	raw, err := io.ReadAll(req.Body)
	req.Body.Close()
	if err != nil {
		return nil, err
	}
	if body, err := decodeObject(raw); err == nil {
		secret, _ := body[userCacheSecretField].(string)
		delete(body, userCacheSecretField)
		delete(body, cacheSaltField)
		path := strings.TrimPrefix(req.URL.Path, t.mount)
		if salt := deriveSalt(cacheSaltIdentity(bearerToken(req.Header.Get("Authorization"))), secret); salt != "" && cacheSaltPaths[path] {
			body[cacheSaltField] = salt
			if key, keyed := routeKey(body, path, salt, t.secret); keyed {
				out.Header.Set(cachePrefixHeader, hex.EncodeToString(key[:]))
			}
		}
		if raw, err = json.Marshal(body); err != nil {
			return nil, err
		}
	}
	out.Body, out.ContentLength = io.NopCloser(bytes.NewReader(raw)), int64(len(raw))
	out.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(raw)), nil }
	return t.next.RoundTrip(out)
}

// bearerToken extracts the token from an Authorization header value,
// accepting the scheme case-insensitively and trimming surrounding
// whitespace, as the enclaves' shims parse the header. It is "" when the
// header carries no bearer token.
func bearerToken(header string) string {
	if len(header) < len(bearerScheme) || !strings.EqualFold(header[:len(bearerScheme)], bearerScheme) {
		return ""
	}
	return strings.TrimSpace(header[len(bearerScheme):])
}
