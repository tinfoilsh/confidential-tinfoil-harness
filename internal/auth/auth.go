package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"golang.org/x/sync/singleflight"
)

type Secret string

func (Secret) LogValue() slog.Value { return slog.StringValue("REDACTED") }

func bearer(header string) string {
	const scheme = "bearer "
	if len(header) < len(scheme) || !strings.EqualFold(header[:len(scheme)], scheme) {
		return ""
	}
	return strings.TrimSpace(header[len(scheme):])
}

type Principal struct {
	ID  string
	JWT Secret
	// Org is the organization whose workspace a signed-in caller acts in,
	// or "" for their personal workspace.
	Org string
	// Grant is the caller's right to the stored rows for a while: a run's
	// to its chat, or an operation's. Nil before one is granted.
	Grant        *StorageGrant
	Anonymous    bool
	AnonymousID  string
	InferenceKey Secret
	// The validation already performed while recognizing this request.
	validated *Credential
}

func (p *Principal) Scope() string {
	if !p.Anonymous {
		return "user:" + p.Account()
	}
	return "anonymous:" + p.AnonymousID
}

// Account is the chat account a signed-in caller's request acts for: their
// own, or their workspace's in Org.
func (p *Principal) Account() string { return ChatWorkspaceAccountID(p.ID, p.Org) }

type Credential struct {
	Key     Secret
	Expires time.Time
	Limit   api.RateLimit
	// firstParty marks a Tinfoil Chat access token, which only a subscriber
	// holds and whose conversations are screened.
	FirstParty bool
	// APIKey marks an API key, whose holder pays for web search as an API
	// request's caller does, and whose conversations are screened.
	APIKey bool
	// Credits marks a Tinfoil Chat access token paid with API credits, whose
	// holder pays for web search as an API key's does.
	Credits bool
}

// apiKeyPrefix begins an API key, which a caller signs in with as a
// signed-out caller signs in with a free key.
const apiKeyPrefix = "tk_"

// isKey reports whether token is a key of the kind prefix begins.
func isKey(token, prefix string) bool {
	return strings.HasPrefix(token, prefix) && len(token) > len(prefix) && len(token) <= 256
}

// InferenceKeyHeader carries the credential a signed-in client minted for
// inference: its chat access token, or its free key without a subscription.
// It is read before the body, like the Clerk session beside it, which can
// mint one.
const InferenceKeyHeader = "X-Tinfoil-Inference-Key"

// Chat access tokens are minted by the control plane for the Tinfoil Chat
// client and verified here as the enclave shims verify them.
const (
	ChatTokenType     = "at+jwt"
	ChatTokenAudience = "https://inference.tinfoil.sh"
	// ChatServiceAudience addresses a chat token to this service alone, which
	// no enclave shim accepts. The control plane mints a client's so, and the
	// harness trades it for one addressed to inference that no client holds,
	// so a client reaches models only through the harness.
	ChatServiceAudience = "https://chat-api.tinfoil.sh"
	ChatTokenScope      = "inference:api"
	ChatTokenClient     = "tinfoil-chat"
	ChatTokenProduct    = "chat"
	// ChatTokenBillingCredits is the billing claim of a chat token whose usage
	// the workspace's API credits pay for, which the control plane issues
	// past the hourly cap. A token without the claim is the subscription's.
	ChatTokenBillingCredits = "credits"
)

// A chat token is signed with chatTokenAlgorithm, and its times are read
// with chatTokenLeeway either way of the harness's clock.
const (
	chatTokenAlgorithm = "EdDSA"
	chatTokenLeeway    = 30 * time.Second
)

type chatTokenClaims struct {
	ClientID string `json:"client_id"`
	Scope    string `json:"scope"`
	Product  string `json:"product"`
	// Org is the organization whose workspace the token was minted for,
	// absent for the personal workspace's.
	Org     string `json:"org"`
	Billing string `json:"billing"`
	jwt.RegisteredClaims
}

// Up to maxCachedCallers callers are remembered, the least recently used
// leaving first. A free key or API key validated within issuedKeyTTL admits
// its caller without asking the control plane again.
const (
	maxCachedCallers = 10000
	issuedKeyTTL     = time.Minute
	// A chat token traded for a client's is reused until renewAhead before it
	// expires, and forgotten after tradedTokenTTL, longer than the control
	// plane issues one for.
	tradedTokenTTL = time.Hour
)

var errCredentialRequired = api.Err(401, "CREDENTIAL_REQUIRED", "Chat access is missing or expired")

// Config is what an Authenticator checks callers against.
type Config struct {
	// Verify reads the subject of a valid Clerk session token.
	Verify func(context.Context, string) (string, error)
	// ChatKeys and ChatIssuer are the control plane's chat token signing
	// keys and issuer.
	ChatKeys   jwt.Keyfunc
	ChatIssuer string
	// Client reaches the control plane at Controlplane.
	Client       *http.Client
	Controlplane string
	// Flags lists the chats the safeguards flagged for a user.
	Flags func(ctx context.Context, userID string) ([]string, error)
	// FreeKeys trades the free key a chat app holds for the key the enclaves
	// accept in its place, answering as key validation answers.
	FreeKeys func(ctx context.Context, key string) (*http.Response, error)
	// ForInference trades a chat token addressed to this service, which
	// userID's client holds, for one addressed to inference.
	ForInference func(ctx context.Context, userID, token string) (string, error)
}

// Configured is an Authenticator checking callers as c says.
func Configured(c Config) *Authenticator {
	return &Authenticator{verify: c.Verify, chatKeys: c.ChatKeys, chatIssuer: c.ChatIssuer, client: c.Client, controlplane: c.Controlplane, readFlags: c.Flags, tradeFreeKey: c.FreeKeys, forInference: c.ForInference}
}

type Authenticator struct {
	verify       func(context.Context, string) (string, error)
	chatKeys     jwt.Keyfunc // the control plane's chat token signing keys
	chatIssuer   string
	client       *http.Client
	controlplane string
	validOnce    sync.Once
	valid        *expirable.LRU[string, struct{}]
	flagsOnce    sync.Once
	flags        *expirable.LRU[string, ChatFlags]
	readFlags    func(ctx context.Context, userID string) ([]string, error)
	tradeFreeKey func(ctx context.Context, key string) (*http.Response, error)
	forInference func(ctx context.Context, userID, token string) (string, error)
	tradedOnce   sync.Once
	traded       *expirable.LRU[string, Credential]
	trading      singleflight.Group
}

func (a *Authenticator) validKeys() *expirable.LRU[string, struct{}] {
	a.validOnce.Do(func() { a.valid = expirable.NewLRU[string, struct{}](maxCachedCallers, nil, issuedKeyTTL) })
	return a.valid
}

func (a *Authenticator) tradedTokens() *expirable.LRU[string, Credential] {
	a.tradedOnce.Do(func() { a.traded = expirable.NewLRU[string, Credential](maxCachedCallers, nil, tradedTokenTTL) })
	return a.traded
}

func New(ctx context.Context, issuer, cp string, flags func(ctx context.Context, userID string) ([]string, error), freeKeys func(ctx context.Context, key string) (*http.Response, error), forInference func(ctx context.Context, userID, token string) (string, error)) (*Authenticator, error) {
	if !strings.HasPrefix(issuer, "https://") {
		return nil, errors.New("CLERK_ISSUER must be an HTTPS issuer URL")
	}
	issuer = strings.TrimRight(issuer, "/")
	kf, err := keyfunc.NewDefaultCtx(ctx, []string{issuer + "/.well-known/jwks.json"})
	if err != nil {
		return nil, err
	}
	chatKeys, err := keyfunc.NewDefaultCtx(ctx, []string{cp + "/.well-known/jwks.json"})
	if err != nil {
		return nil, err
	}
	c := Config{Client: &http.Client{
		Timeout:       15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, Controlplane: cp, ChatKeys: chatKeys.Keyfunc, ChatIssuer: cp, Flags: flags, FreeKeys: freeKeys, ForInference: forInference}
	c.Verify = SessionVerifier(issuer, kf.KeyfuncCtx)
	return Configured(c), nil
}

const (
	// sessionLeeway is how long a Clerk session token is accepted after it
	// expires. Clerk issues one for a minute, and a request that carries a
	// chat over a slow connection can take minutes to arrive.
	sessionLeeway = 10 * time.Minute
	// sessionClockSkew is how far ahead of the harness's clock Clerk's may
	// run, which is how early a session token is accepted.
	sessionClockSkew = 30 * time.Second
)

// SessionVerifier reads the subject of a Clerk session token that issuer
// signed with one of keys, until sessionLeeway after the token expires.
func SessionVerifier(issuer string, keys func(context.Context) jwt.Keyfunc) func(context.Context, string) (string, error) {
	options := []jwt.ParserOption{jwt.WithValidMethods([]string{"RS256", "RS384", "RS512", "ES256", "ES384", "ES512"}), jwt.WithIssuer(issuer), jwt.WithExpirationRequired(), jwt.WithLeeway(sessionLeeway)}
	return func(ctx context.Context, token string) (string, error) {
		parsed, err := jwt.NewParser(options...).Parse(token, keys(ctx))
		if err != nil || !parsed.Valid {
			return "", errors.New("invalid session")
		}
		// The parser's leeway is for a token that arrives late, and would
		// take one used that long before it is valid too.
		if early, err := parsed.Claims.GetNotBefore(); err != nil || early != nil && early.After(time.Now().Add(sessionClockSkew)) {
			return "", errors.New("invalid session")
		}
		sub, err := parsed.Claims.GetSubject()
		if err != nil || sub == "" {
			return "", errors.New("missing subject")
		}
		return sub, nil
	}
}

// authenticate reads who a request is from: a signed-in caller's Clerk
// session, or, where anonymous is allowed, a signed-out caller's free key or
// an API key, whose holder is served as a signed-out caller is.
func (a *Authenticator) Authenticate(r *http.Request, anonymous bool) (*Principal, error) {
	if a == nil {
		return nil, api.Err(503, "UNAUTHENTICATED", "Authentication is not configured").WithAction(api.ActionStop)
	}
	token := bearer(r.Header.Get("Authorization"))
	if token == "" {
		return nil, api.Err(401, "UNAUTHENTICATED", "A Clerk session is required")
	}
	org, err := requestedWorkspace(r.Header)
	if err != nil {
		return nil, err
	}
	keyed := isKey(token, "free_") || isKey(token, apiKeyPrefix)
	if keyed && org != "" {
		return nil, errWorkspaceSignedOut
	}
	if anonymous && keyed {
		// Possession scopes ephemeral state. The prefix is not validation:
		// recognize checks the key with the control plane before any work.
		return &Principal{Anonymous: true, AnonymousID: api.HashHex([]byte(token)), InferenceKey: Secret(token)}, nil
	}
	id, err := a.verify(r.Context(), token)
	if err != nil {
		return nil, api.Err(401, "UNAUTHENTICATED", "The Clerk session is invalid or expired")
	}
	inference := Secret(strings.TrimSpace(r.Header.Get(InferenceKeyHeader)))
	// A personal request may carry no chat token, a free key or the personal
	// token, but never a workspace's token.
	minted, isChatToken := a.mintedWorkspace(id, inference)
	if org != "" && (!isChatToken || minted != org) || org == "" && isChatToken && minted != "" {
		return nil, errCredentialRequired
	}
	return &Principal{ID: id, Org: org, JWT: Secret(token), InferenceKey: inference}, nil
}

// mintedWorkspace is the organization whose workspace token is a chat token
// the control plane signed for userID in, expired or not ("" for the
// personal workspace), and whether it is such a token at all. The control
// plane mints a workspace's token only while the user holds a seat there,
// and checks the seat again on every call that reaches stored data, so a
// client its hourly cap keeps from minting another still reads the
// workspace with its last one.
func (a *Authenticator) mintedWorkspace(userID string, token Secret) (string, bool) {
	var claims chatTokenClaims
	parsed, err := jwt.NewParser(jwt.WithValidMethods([]string{chatTokenAlgorithm}), jwt.WithoutClaimsValidation()).ParseWithClaims(string(token), &claims, a.chatKeys)
	if err != nil || !parsed.Valid || claims.ExpiresAt == nil {
		return "", false
	}
	// Every claim is held to what it was when the token expired, which lets
	// go of its expiry alone.
	asExpired := jwt.NewValidator(append(a.chatTokenClaimChecks(ChatServiceAudience), jwt.WithTimeFunc(func() time.Time { return claims.ExpiresAt.Time }))...)
	if asExpired.Validate(claims) != nil || !mintedFor(parsed, &claims, userID, claims.Org) {
		return "", false
	}
	return claims.Org, true
}

// HoldsChatToken reports whether a signed-in caller's request carries a chat
// token the control plane minted for them, in the workspace they act in,
// expired or not: one a subscriber's client holds, at their hourly cap too.
func (a *Authenticator) HoldsChatToken(p *Principal) bool {
	org, ok := a.mintedWorkspace(p.ID, p.InferenceKey)
	return ok && !p.Anonymous && org == p.Org
}

// chatTokenClaimChecks hold a chat token's registered claims to the control
// plane's issuing it to one of audiences, with an expiry, and not after now.
func (a *Authenticator) chatTokenClaimChecks(audiences ...string) []jwt.ParserOption {
	return []jwt.ParserOption{jwt.WithIssuer(a.chatIssuer), jwt.WithAudience(audiences...), jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithLeeway(chatTokenLeeway)}
}

// AccessTokenOwner is the user an access token names as its subject and the
// organization whose workspace it was minted for, "" for the personal one.
// Any other credential names neither. The token is not verified here: it is
// read to tell whose a credential the harness already holds is.
func AccessTokenOwner(credential string) (user, org string) {
	var claims chatTokenClaims
	parsed, _, err := jwt.NewParser().ParseUnverified(credential, &claims)
	if err != nil {
		return "", ""
	}
	if kind, _ := parsed.Header["typ"].(string); !strings.EqualFold(kind, ChatTokenType) {
		return "", ""
	}
	return claims.Subject, claims.Org
}

// mintedFor is whether a chat token's header and claims make it one the
// control plane minted for the Tinfoil Chat client, for userID in the
// workspace org names ("" for the personal one).
func mintedFor(token *jwt.Token, claims *chatTokenClaims, userID, org string) bool {
	kind, _ := token.Header["typ"].(string)
	return strings.EqualFold(kind, ChatTokenType) && userID != "" && claims.Subject == userID && claims.Org == org && claims.ID != "" && claims.ClientID == ChatTokenClient && claims.Product == ChatTokenProduct && slices.Contains(strings.Fields(claims.Scope), ChatTokenScope)
}

// recognize refuses a caller before its body is read: a signed-out caller
// is served only with a free key or API key the control plane accepted,
// recently or now.
func (a *Authenticator) Recognize(ctx context.Context, p *Principal) error {
	if !p.Anonymous {
		return nil
	}
	if _, ok := a.validKeys().Get(api.HashHex([]byte(p.InferenceKey))); ok {
		return nil
	}
	credential, err := a.issuedKey(ctx, p)
	if err == nil {
		p.validated = &credential
	}
	return err
}

// keyValidation asks the control plane whether an API key is valid.
type keyValidation struct {
	APIKey Secret `json:"api_key"`
}

// validatedKey is a valid key's validation, with a free chat key's quota.
type validatedKey struct {
	OK        bool       `json:"ok"`
	RateLimit *api.Quota `json:"rate_limit"`
	// Key is, for a traded free key, the key the enclaves accept in its place.
	Key Secret `json:"key"`
}

// issuedKey validates a key the control plane issued: a free key, a
// signed-out caller's or a signed-in caller's without a subscription, whose
// quota it reads, or an API key. Recognize then admits a caller whose key it
// validated recently without asking again.
func (a *Authenticator) issuedKey(ctx context.Context, p *Principal) (Credential, error) {
	if p.validated != nil {
		credential := *p.validated
		p.validated = nil
		return credential, nil
	}
	credential, err := a.validateIssuedKey(ctx, p)
	if err == nil {
		a.validKeys().Add(api.HashHex([]byte(p.InferenceKey)), struct{}{})
		credential.APIKey = isKey(string(p.InferenceKey), apiKeyPrefix)
	}
	return credential, err
}

// errFreeKeyUnknown refuses a free key no live row holds: one expired at
// the end of its day, which its client replaces by fetching another.
var errFreeKeyUnknown = api.Err(401, "UNAUTHENTICATED", "The chat key is unknown or expired")

// validateIssuedKey validates a key the control plane issued. A free key a
// chat app holds is traded for the key the enclaves accept in its place,
// which the caller's model calls carry instead; the app's own reaches no
// enclave.
func (a *Authenticator) validateIssuedKey(ctx context.Context, p *Principal) (Credential, error) {
	if isKey(string(p.InferenceKey), "free_") {
		if a.tradeFreeKey == nil {
			return Credential{}, errFreeKeyUnknown
		}
		resp, err := a.tradeFreeKey(ctx, string(p.InferenceKey))
		if err != nil {
			return Credential{}, err
		}
		if resp.StatusCode == http.StatusNotFound {
			resp.Body.Close()
			return Credential{}, errFreeKeyUnknown
		}
		return readKeyValidation(resp, p, true)
	}
	// Reuse the validation endpoint already used by shims on Tinfoil hosts.
	// No key issuance, client IP, or expiry metadata comes from this call.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.controlplane+"/api/shim/validate-key", bytes.NewReader(api.Raw(keyValidation{APIKey: p.InferenceKey})))
	if err != nil {
		return Credential{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return Credential{}, err
	}
	return readKeyValidation(resp, p, false)
}

// readKeyValidation reads the control plane's answer about p's key: its
// validation, or, when traded, the trade of a free key, whose answer names
// the key the enclaves accept in its place.
func readKeyValidation(resp *http.Response, p *Principal, traded bool) (Credential, error) {
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<10))
	if err != nil {
		return Credential{}, err
	}
	var validated validatedKey
	if resp.StatusCode == http.StatusOK && json.Unmarshal(body, &validated) == nil && validated.OK && (!traded || validated.Key != "") {
		credential := Credential{Key: p.InferenceKey}
		if traded {
			credential.Key = validated.Key
		}
		if validated.RateLimit != nil {
			credential.Limit = validated.RateLimit.Limit("free_daily")
		}
		return credential, nil
	}
	var detail api.Object
	json.Unmarshal(body, &detail)
	if resp.StatusCode == http.StatusTooManyRequests && api.Str(api.Obj(detail["error"])["code"]) == "insufficient_quota" && !isKey(string(p.InferenceKey), apiKeyPrefix) {
		// An exhausted free key may still open the session and show the quota
		// banner. acceptTurn refuses to start work with this zero balance.
		return Credential{Key: p.InferenceKey, Limit: api.ExhaustedLimit("free_daily")}, nil
	}
	switch {
	case resp.StatusCode/100 == 2:
		return Credential{}, errors.New("invalid key validation response")
	case resp.StatusCode == http.StatusPaymentRequired:
		return Credential{}, api.Err(403, "UPSTREAM_REFUSED", "This chat key is disabled").WithAction(api.ActionStop)
	case resp.StatusCode == http.StatusUnauthorized && api.Str(detail["error"]) != "":
		// A refused caller address, not a refused key: the controlplane
		// answers only Tinfoil hosts registered for key validation.
		slog.Error("controlplane refused key validation from this host", "status", resp.StatusCode)
		return Credential{}, api.Err(503, "UPSTREAM_REFUSED", "Anonymous chat is unavailable on this deployment").WithAction(api.ActionStop)
	case resp.StatusCode == http.StatusServiceUnavailable:
		e := api.Err(503, "UPSTREAM_REFUSED", "Key validation is temporarily unavailable")
		e.RetryAfter = api.RetryAfter(resp.Header)
		return Credential{}, e
	}
	return Credential{}, api.WithRetryAfter(api.DownstreamError(resp.StatusCode, body), resp.Header)
}

// inference is the credential a caller's model calls carry: a signed-out
// caller's free key or API key, the free key a signed-in client minted, or
// the one addressed to inference that its chat token, addressed to this
// service, is traded for.
func (a *Authenticator) Inference(ctx context.Context, p *Principal) (Credential, error) {
	switch {
	case p.InferenceKey == "" && p.Anonymous:
		return Credential{}, api.Err(401, "UNAUTHENTICATED", "An anonymous chat key is required")
	case p.InferenceKey == "":
		return Credential{}, errCredentialRequired
	case p.Anonymous || strings.HasPrefix(string(p.InferenceKey), "free_"):
		return a.issuedKey(ctx, p)
	}
	if _, err := a.chatClaims(p.ID, p.Org, p.InferenceKey, ChatServiceAudience); err != nil {
		return Credential{}, err
	}
	return a.tradedCredential(ctx, p)
}

// ChatCredential verifies a chat access token as a signed-in user's: the
// control plane signed it for the Tinfoil Chat client, for this user and
// the workspace org names ("" for the personal one), addressed to
// inference, and it has not expired.
func (a *Authenticator) ChatCredential(userID, org string, token Secret) (Credential, error) {
	claims, err := a.chatClaims(userID, org, token, ChatTokenAudience)
	if err != nil {
		return Credential{}, err
	}
	return chatCredential(token, claims), nil
}

// chatClaims are the claims of a chat token the control plane signed for the
// Tinfoil Chat client, for userID in org's workspace, addressed to one of
// audiences, that has not expired.
func (a *Authenticator) chatClaims(userID, org string, token Secret, audiences ...string) (*chatTokenClaims, error) {
	var claims chatTokenClaims
	parsed, err := jwt.NewParser(append(a.chatTokenClaimChecks(audiences...), jwt.WithValidMethods([]string{chatTokenAlgorithm}))...).
		ParseWithClaims(string(token), &claims, a.chatKeys)
	if err != nil || !parsed.Valid || !mintedFor(parsed, &claims, userID, org) {
		return nil, errCredentialRequired
	}
	return &claims, nil
}

func chatCredential(token Secret, claims *chatTokenClaims) Credential {
	return Credential{Key: token, Expires: claims.ExpiresAt.Time, FirstParty: true, Credits: claims.Billing == ChatTokenBillingCredits}
}

// tradedCredential is the credential a signed-in caller's chat token
// addressed to this service is traded for at the control plane. A trade is
// reused while it lasts beyond renewAhead, and requests that arrive together
// share one.
func (a *Authenticator) tradedCredential(ctx context.Context, p *Principal) (Credential, error) {
	if a.forInference == nil {
		return Credential{}, errCredentialRequired
	}
	held := api.HashHex([]byte(p.InferenceKey))
	if credential, ok := a.tradedTokens().Get(held); ok && credential.Expires.Sub(api.Now()) > renewAhead {
		return credential, nil
	}
	userID, org, token := p.ID, p.Org, string(p.InferenceKey)
	trade := a.trading.DoChan(held, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), renewTimeout)
		defer cancel()
		traded, err := a.forInference(ctx, userID, token)
		if err != nil {
			return Credential{}, err
		}
		credential, err := a.ChatCredential(userID, org, Secret(traded))
		if err != nil {
			return Credential{}, err
		}
		a.tradedTokens().Add(held, credential)
		return credential, nil
	})
	select {
	case result := <-trade:
		return result.Val.(Credential), result.Err
	case <-ctx.Done():
		return Credential{}, ctx.Err()
	}
}

// Exhausted is the quota a refusal for a spent one leaves: no request left,
// and a free key's quota is its daily one.
func Exhausted(p *Principal, held api.RateLimit) api.RateLimit {
	if strings.HasPrefix(string(p.InferenceKey), "free_") {
		held.Kind = "free_daily"
	}
	return held.None()
}
