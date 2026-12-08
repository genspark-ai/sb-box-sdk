package sbbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// Keyless access: a workload's OIDC token is exchanged for a short-lived API
// key.
//
// A CI job or a Kubernetes workload proves who it is with the OIDC token its
// own platform signs for it, and gets an API key that expires — nothing has
// to be stored in the pipeline. The account's owner first declares which
// identities are trusted (a trust rule, made in the API keys settings); the
// rule's audience is what the workload asks its platform to put in the token.
//
//	client, err := sbbox.NewFromOIDC(sbbox.GitHubActionsTokenSource(audience))

const (
	exchangePath = "/api/oidc/exchange"
	// A key is renewed this long before it expires (or a tenth of its
	// lifetime, when that is less), so a request never starts with a key that
	// runs out while it is on the wire.
	renewMargin     = 60 * time.Second
	exchangeTimeout = 30 * time.Second
	// The lifetime assumed for a key the exchange did not give one for.
	defaultKeyLifetime = time.Hour
)

// TokenSource returns the workload's OIDC token. It is called each time the
// client needs a key (on first use, shortly before the key expires, and once
// more when a key is refused), so it should return a fresh token every time:
// a token lives a few minutes.
type TokenSource func(ctx context.Context) (string, error)

// staticMark is how the client learns that a TokenSource is StaticToken: the
// source sets it on the mark the client put in the context.
type (
	staticMarkKey struct{}
	staticMark    struct{ static bool }
)

// StaticToken is a TokenSource that always returns token. It is enough for
// one short job: the key the token buys cannot be renewed, so once it has
// expired every call fails with *OIDCError. Supply a function that returns a
// fresh token for anything that may outlive one key.
func StaticToken(token string) TokenSource {
	return func(ctx context.Context) (string, error) {
		if m, ok := ctx.Value(staticMarkKey{}).(*staticMark); ok {
			m.static = true
		}
		return token, nil
	}
}

// OIDCError — the OIDC token could not be obtained, or no key can be had for
// it (a static token whose key has expired, an exchange answer without a key,
// a GitHub Actions job that may not request a token). A token the exchange
// refuses is an *AuthenticationError.
type OIDCError struct {
	Message string
	// Status is the HTTP status of the platform's answer when there was one
	// (GitHub refusing the token request), else 0.
	Status int
	// Err is the error of the caller's TokenSource, when that is the cause.
	Err error
}

func (e *OIDCError) Error() string { return "sbbox: oidc: " + Redact(e.Message) }
func (e *OIDCError) Unwrap() error { return e.Err }

// IsOIDC reports whether err is an *OIDCError.
func IsOIDC(err error) bool { var e *OIDCError; return errors.As(err, &e) }

// ExchangedKey is the key an OIDC token bought. Printing it (String, %v, %+v,
// %#v) or encoding it as JSON never shows the key.
type ExchangedKey struct {
	// APIKey is the secret. Read it only to hand it to something that needs it.
	APIKey string `json:"-"`
	KeyID  string `json:"key_id,omitempty"`
	// ExpiresIn is the key's lifetime, counted from the exchange.
	ExpiresIn time.Duration `json:"expires_in"`
	// Scopes is what the key may do; Rule the trust rule that granted it.
	Scopes []string `json:"scopes"`
	Rule   string   `json:"rule,omitempty"`
	// Raw is the answer's "data" object without the key.
	Raw json.RawMessage `json:"raw,omitempty"`
}

// String describes the key without its secret.
func (k ExchangedKey) String() string {
	return fmt.Sprintf("ExchangedKey{KeyID:%q, ExpiresIn:%s, Scopes:%q, Rule:%q}", k.KeyID, k.ExpiresIn, k.Scopes, k.Rule)
}

// GoString is String for %#v.
func (k ExchangedKey) GoString() string { return "sbbox." + k.String() }

// Format keeps the secret out of every fmt verb (%+v and %#v print the fields
// of a struct that only has String).
func (k ExchangedKey) Format(f fmt.State, verb rune) {
	if verb == 'v' && f.Flag('#') {
		_, _ = io.WriteString(f, k.GoString())
		return
	}
	_, _ = io.WriteString(f, k.String())
}

// exchangeURL is where tokens are exchanged for the API at baseURL: the same
// origin, /api/oidc/exchange.
func exchangeURL(baseURL string) (string, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("sbbox: base URL is not an absolute URL: %q", baseURL)
	}
	return u.Scheme + "://" + u.Host + exchangePath, nil
}

// NewFromOIDC builds a Client that needs no stored key: it exchanges the
// workload's OIDC token for a short-lived one.
//
// token returns the OIDC token of the workload (a CI job, a Kubernetes
// service account) — for example GitHubActionsTokenSource(audience). The
// token's audience must be the audience of a trust rule of the account. The
// key is obtained on the first request (not here), renewed shortly before it
// expires, and exchanged once more when a request is answered 401.
//
// Every option of New applies except WithAPIKey; SBBOX_API_KEY and
// GSK_API_KEY are not read. The exchange is sent with the client for short
// calls (WithHTTPClient).
func NewFromOIDC(token TokenSource, opts ...Option) (*Client, error) {
	if token == nil {
		return nil, errors.New("sbbox: NewFromOIDC needs a token source (sbbox.GitHubActionsTokenSource, sbbox.StaticToken or your own function)")
	}
	c, err := newClient(true, opts)
	if err != nil {
		return nil, err
	}
	u, err := exchangeURL(c.baseURL)
	if err != nil {
		return nil, err
	}
	c.oidc = &oidcAuth{c: c, url: u, source: token, now: time.Now, sem: make(chan struct{}, 1)}
	return c, nil
}

// ExchangeOIDCToken exchanges token once and returns the key. Most callers
// want NewFromOIDC instead, which also renews the key. Of the options, the
// base URL, the HTTP client and the User-Agent suffix matter here.
func ExchangeOIDCToken(ctx context.Context, token string, opts ...Option) (*ExchangedKey, error) {
	if strings.TrimSpace(token) == "" {
		return nil, &OIDCError{Message: "no OIDC token to exchange"}
	}
	c, err := newClient(true, opts)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	u, err := exchangeURL(c.baseURL)
	if err != nil {
		return nil, err
	}
	return c.exchange(ctx, u, token)
}

// exchange sends one exchange request. It is not retried: a 429 / 503 is
// returned with its Retry-After.
func (c *Client) exchange(ctx context.Context, exchangeURL, token string) (*ExchangedKey, error) {
	ectx, cancel := context.WithTimeout(ctx, exchangeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ectx, http.MethodPost, exchangeURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", c.userAgent())
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, &TransportError{Err: err}
	}
	body, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return nil, exchangeError(resp, body, token)
	}
	if rerr != nil {
		return nil, &TransportError{Err: rerr}
	}
	return parseExchangedKey(body)
}

// exchangeError is the typed error of a refused exchange, with what to check
// added to the two answers that say nothing themselves.
func exchangeError(resp *http.Response, body []byte, token string) error {
	// The exchange does not echo the token; make sure of it all the same, in
	// everything the error carries.
	err := parseError(resp, body, tokenSecret(token))
	e := unwrap(err)
	if e == nil {
		return err
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		e.Message += " (the OIDC token was refused: check the trust rule's issuer and subjects against the token, and that the token's audience is the rule's)"
	case http.StatusNotFound:
		e.Message += " (keyless access is not available for this token: check its audience)"
	}
	return err
}

func parseExchangedKey(body []byte) (*ExchangedKey, error) {
	var env struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	_ = json.Unmarshal(body, &env)
	k := &ExchangedKey{}
	_ = json.Unmarshal(env.Data["api_key"], &k.APIKey)
	if k.APIKey == "" {
		return nil, &OIDCError{Message: "the exchange answered without a key"}
	}
	_ = json.Unmarshal(env.Data["key_id"], &k.KeyID)
	_ = json.Unmarshal(env.Data["rule"], &k.Rule)
	_ = json.Unmarshal(env.Data["scopes"], &k.Scopes)
	var secs float64
	_ = json.Unmarshal(env.Data["expires_in"], &secs)
	k.ExpiresIn = time.Duration(secs * float64(time.Second))
	if k.ExpiresIn <= 0 {
		k.ExpiresIn = defaultKeyLifetime
	}
	delete(env.Data, "api_key")
	if raw, err := json.Marshal(env.Data); err == nil {
		k.Raw = raw
	}
	return k, nil
}

// oidcAuth holds the key of a keyless client and renews it.
type oidcAuth struct {
	c      *Client
	url    string
	source TokenSource
	// now is the clock (tests move it instead of sleeping).
	now func() time.Time

	// sem serialises exchanges: the callers that find no usable key wait here
	// (each for as long as its own context allows) and all but the first find
	// the key the first one obtained.
	sem chan struct{}

	mu       sync.Mutex
	key      *ExchangedKey
	obtained time.Time
	// static is known once the source has been asked for a token.
	static bool
}

// usable returns the key when there is one that is not about to expire.
// The caller holds mu.
func (a *oidcAuth) usable() string {
	if a.key == nil {
		return ""
	}
	margin := renewMargin
	if tenth := a.key.ExpiresIn / 10; tenth < margin {
		margin = tenth
	}
	if !a.now().Before(a.obtained.Add(a.key.ExpiresIn - margin)) {
		return ""
	}
	return a.key.APIKey
}

// renewable reports whether a refused key can be replaced. A nil receiver (a
// client with a stored key) cannot.
func (a *oidcAuth) renewable() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return !a.static
}

func (a *oidcAuth) wait(ctx context.Context) error {
	select {
	case a.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return &TransportError{Err: ctx.Err()}
	}
}

// apiKey returns the key to put on a request, exchanging first when there is
// none or it is about to expire.
func (a *oidcAuth) apiKey(ctx context.Context) (string, error) {
	a.mu.Lock()
	key := a.usable()
	a.mu.Unlock()
	if key != "" {
		return key, nil
	}
	if err := a.wait(ctx); err != nil {
		return "", err
	}
	defer func() { <-a.sem }()
	a.mu.Lock()
	key = a.usable()
	spent := a.static && a.key != nil
	a.mu.Unlock()
	if key != "" {
		return key, nil
	}
	if spent {
		return "", &OIDCError{Message: "the key obtained for the OIDC token has expired and cannot be renewed: " +
			"pass NewFromOIDC a function that returns a fresh token instead of StaticToken"}
	}
	return a.renew(ctx)
}

// replace exchanges again because the API refused the key `refused`, unless
// another caller has replaced it meanwhile.
func (a *oidcAuth) replace(ctx context.Context, refused string) (string, error) {
	if err := a.wait(ctx); err != nil {
		return "", err
	}
	defer func() { <-a.sem }()
	a.mu.Lock()
	key := a.usable()
	a.mu.Unlock()
	if key != "" && key != refused {
		return key, nil
	}
	return a.renew(ctx)
}

// renew asks the source for a token and exchanges it. The caller holds sem.
func (a *oidcAuth) renew(ctx context.Context) (string, error) {
	mark := &staticMark{}
	token, err := a.source(context.WithValue(ctx, staticMarkKey{}, mark))
	a.mu.Lock()
	a.static = mark.static
	a.mu.Unlock()
	if err != nil {
		if IsOIDC(err) || IsTransport(err) || unwrap(err) != nil {
			return "", err
		}
		return "", &OIDCError{Message: "the token source failed: " + Redact(err.Error()), Err: err}
	}
	if strings.TrimSpace(token) == "" {
		return "", &OIDCError{Message: "the token source returned no token"}
	}
	k, err := a.c.exchange(ctx, a.url, token)
	if err != nil {
		return "", err
	}
	a.mu.Lock()
	a.key, a.obtained = k, a.now()
	a.mu.Unlock()
	return k.APIKey, nil
}

// authKey is the API key for the next request: the stored one, or the one
// the OIDC exchange gave.
func (c *Client) authKey(ctx context.Context) (string, error) {
	if c.oidc == nil {
		return c.apiKey, nil
	}
	return c.oidc.apiKey(ctx)
}

var githubTokenClient = &http.Client{Timeout: 30 * time.Second}

// GitHubActionsToken returns the OIDC token of the running GitHub Actions
// job, for audience (the trust rule's audience). The job needs
// `permissions: id-token: write`. Call it each time a token is needed — a
// token lives a few minutes.
func GitHubActionsToken(ctx context.Context, audience string) (string, error) {
	reqURL := os.Getenv("ACTIONS_ID_TOKEN_REQUEST_URL")
	reqToken := os.Getenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
	if reqURL == "" || reqToken == "" {
		return "", &OIDCError{Message: "not in a GitHub Actions job that may request an OIDC token: " +
			"add `permissions: id-token: write` to the job"}
	}
	sep := "?"
	if strings.Contains(reqURL, "?") {
		sep = "&"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL+sep+"audience="+url.QueryEscape(audience), nil)
	if err != nil {
		return "", &OIDCError{Message: "ACTIONS_ID_TOKEN_REQUEST_URL is not a URL"}
	}
	req.Header.Set("Authorization", "Bearer "+reqToken)
	req.Header.Set("Accept", "application/json")
	resp, err := githubTokenClient.Do(req)
	if err != nil {
		// Without the request URL: only what went wrong.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return "", &TransportError{Err: fmt.Errorf("GitHub OIDC token request: %w", err)}
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", &OIDCError{Message: fmt.Sprintf("GitHub refused the OIDC token request (HTTP %d)", resp.StatusCode), Status: resp.StatusCode}
	}
	var out struct {
		Value string `json:"value"`
	}
	if json.Unmarshal(body, &out) != nil || out.Value == "" {
		return "", &OIDCError{Message: "GitHub answered the OIDC token request without a token"}
	}
	return out.Value, nil
}

// GitHubActionsTokenSource is the TokenSource of a GitHub Actions job: a
// fresh token for audience on every call (see GitHubActionsToken).
func GitHubActionsTokenSource(audience string) TokenSource {
	return func(ctx context.Context) (string, error) { return GitHubActionsToken(ctx, audience) }
}
