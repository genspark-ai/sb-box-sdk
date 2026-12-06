package sbbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// exchangeMock is the API and its exchange endpoint: the tokens it accepts,
// the keys it issued, and the key each API request arrived with.
type exchangeMock struct {
	srv *httptest.Server

	mu        sync.Mutex
	accepted  map[string]bool
	issued    []string
	revoked   map[string]bool
	expiresIn int
	status    int
	exchanges []*http.Request
	calls     []string
	bodies    []string
	// hold, when set, blocks every exchange until it is closed.
	hold chan struct{}
}

func newExchangeMock(t *testing.T) *exchangeMock {
	ex := &exchangeMock{
		accepted:  map[string]bool{"tok-1": true, "tok-2": true, "tok-3": true},
		revoked:   map[string]bool{},
		expiresIn: 3600,
		status:    201,
	}
	ex.srv = httptest.NewServer(http.HandlerFunc(ex.handle))
	t.Cleanup(ex.srv.Close)
	return ex
}

func (ex *exchangeMock) handle(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	if r.URL.Path == "/api/oidc/exchange" {
		ex.mu.Lock()
		hold := ex.hold
		ex.mu.Unlock()
		if hold != nil {
			<-hold
		}
		ex.mu.Lock()
		defer ex.mu.Unlock()
		ex.exchanges = append(ex.exchanges, r)
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if ex.status != 201 {
			w.Header().Set("Retry-After", "5")
			writeJSON(w, ex.status, map[string]any{"detail": "come back"})
			return
		}
		if r.Method != http.MethodPost || !ex.accepted[token] {
			writeJSON(w, 401, map[string]any{"detail": "token refused"})
			return
		}
		key := fmt.Sprintf("gsk-key-%d", len(ex.issued)+1)
		ex.issued = append(ex.issued, key)
		writeJSON(w, 201, map[string]any{"status": "ok", "data": map[string]any{
			"api_key":    key,
			"key_id":     fmt.Sprintf("k%d", len(ex.issued)),
			"expires_in": ex.expiresIn,
			"scopes":     []string{"gsk:sb-box"},
			"rule":       "ci",
		}})
		return
	}
	ex.mu.Lock()
	defer ex.mu.Unlock()
	key := r.Header.Get("X-Api-Key")
	ex.calls = append(ex.calls, key)
	ex.bodies = append(ex.bodies, string(body))
	valid := false
	for _, k := range ex.issued {
		valid = valid || k == key
	}
	if !valid || ex.revoked[key] {
		writeJSON(w, 401, map[string]any{"detail": "invalid api key"})
		return
	}
	writeJSON(w, 200, sandboxJSON("sbx-abc123", "running"))
}

// base is the API's base URL: a path under the origin, as in production.
func (ex *exchangeMock) base() string { return ex.srv.URL + "/api/sb-box/v1" }

func (ex *exchangeMock) client(t *testing.T, token TokenSource, opts ...Option) *Client {
	t.Helper()
	// A stored key in the environment must play no part.
	t.Setenv("SBBOX_API_KEY", "gsk-from-env")
	c, err := NewFromOIDC(token, append([]Option{WithBaseURL(ex.base())}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func (ex *exchangeMock) seen() (tokens, calls []string) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	for _, r := range ex.exchanges {
		tokens = append(tokens, r.Header.Get("Authorization"))
	}
	return tokens, append([]string(nil), ex.calls...)
}

// tokens is a source that hands out the given tokens in order.
func tokens(list ...string) TokenSource {
	var mu sync.Mutex
	return func(context.Context) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(list) == 0 {
			return "", errors.New("no more tokens")
		}
		t := list[0]
		list = list[1:]
		return t, nil
	}
}

// at moves the client's clock d past now.
func at(c *Client, d time.Duration) {
	now := time.Now()
	c.oidc.now = func() time.Time { return now.Add(d) }
}

func TestOIDCTokenIsExchangedOnFirstUseAndTheKeyReused(t *testing.T) {
	ex := newExchangeMock(t)
	c := ex.client(t, StaticToken("tok-1"))
	if toks, _ := ex.seen(); len(toks) != 0 {
		t.Fatalf("nothing may be exchanged before the first request: %v", toks)
	}
	sb, err := c.Sandboxes.Get(ctx, "sbx-abc123")
	if err != nil || sb.ID != "sbx-abc123" {
		t.Fatalf("get: %v %+v", err, sb)
	}
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	toks, calls := ex.seen()
	if !reflect.DeepEqual(toks, []string{"Bearer tok-1"}) || !reflect.DeepEqual(calls, []string{"gsk-key-1", "gsk-key-1"}) {
		t.Fatalf("exchanges %v, calls %v", toks, calls)
	}
	r := ex.exchanges[0]
	if r.Method != "POST" || r.URL.Path != "/api/oidc/exchange" || r.ContentLength != 0 || r.Header.Get("X-Api-Key") != "" ||
		!strings.HasPrefix(r.Header.Get("User-Agent"), "sbbox-go-sdk/"+Version) {
		t.Fatalf("exchange request: %s %s len=%d %v", r.Method, r.URL, r.ContentLength, r.Header)
	}
}

func TestOIDCFreshTokenForEachExchangeAndTheKeyIsRenewed(t *testing.T) {
	ex := newExchangeMock(t)
	c := ex.client(t, tokens("tok-1", "tok-2"))
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	// well before the end: the same key
	at(c, 3600*time.Second-90*time.Second)
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	// the key nears its end: the next request exchanges again first
	at(c, 3600*time.Second-30*time.Second)
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	toks, calls := ex.seen()
	if !reflect.DeepEqual(toks, []string{"Bearer tok-1", "Bearer tok-2"}) || !reflect.DeepEqual(calls, []string{"gsk-key-1", "gsk-key-1", "gsk-key-2"}) {
		t.Fatalf("exchanges %v, calls %v", toks, calls)
	}
}

func TestOIDCRenewMarginIsATenthOfAShortLifetime(t *testing.T) {
	ex := newExchangeMock(t)
	ex.expiresIn = 100 // margin 10 s, not 60
	c := ex.client(t, tokens("tok-1", "tok-2"))
	for _, d := range []time.Duration{0, 85 * time.Second, 91 * time.Second} {
		at(c, d)
		if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
			t.Fatal(err)
		}
	}
	if _, calls := ex.seen(); !reflect.DeepEqual(calls, []string{"gsk-key-1", "gsk-key-1", "gsk-key-2"}) {
		t.Fatalf("calls %v", calls)
	}
}

func TestOIDCKeyRefusedEarlyIsReplacedOnce(t *testing.T) {
	ex := newExchangeMock(t)
	c := ex.client(t, tokens("tok-1", "tok-2", "tok-3"))
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	ex.mu.Lock()
	ex.revoked["gsk-key-1"] = true
	ex.mu.Unlock()
	sb, err := c.Sandboxes.Get(ctx, "sbx-abc123")
	if err != nil || sb.ID != "sbx-abc123" {
		t.Fatalf("get after revoke: %v", err)
	}
	if _, calls := ex.seen(); !reflect.DeepEqual(calls, []string{"gsk-key-1", "gsk-key-1", "gsk-key-2"}) {
		t.Fatalf("calls %v", calls)
	}
	// Once only: a replacement that is refused as well is the caller's 401.
	ex.mu.Lock()
	ex.revoked["gsk-key-2"], ex.revoked["gsk-key-3"] = true, true
	ex.mu.Unlock()
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); !IsAuthentication(err) {
		t.Fatalf("want 401, got %v", err)
	}
	if toks, calls := ex.seen(); len(toks) != 3 || len(calls) != 5 {
		t.Fatalf("exchanges %v, calls %v", toks, calls)
	}
}

func TestOIDCRefusedKeyResendsTheBody(t *testing.T) {
	ex := newExchangeMock(t)
	c := ex.client(t, tokens("tok-1", "tok-2", "tok-3"))
	send := func(spec *requestSpec) {
		t.Helper()
		ex.mu.Lock()
		for _, k := range ex.issued {
			ex.revoked[k] = true
		}
		ex.bodies = nil
		ex.mu.Unlock()
		if err := c.doJSON(ctx, spec, nil); err != nil {
			t.Fatal(err)
		}
		ex.mu.Lock()
		defer ex.mu.Unlock()
		if len(ex.bodies) != 2 || ex.bodies[0] != ex.bodies[1] || !strings.Contains(ex.bodies[1], "payload") {
			t.Fatalf("bodies: %q", ex.bodies)
		}
	}
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	send(&requestSpec{method: http.MethodPost, path: "/x", json: map[string]string{"a": "payload"}})
	// a body that is not buffered is rewound
	send(&requestSpec{method: http.MethodPost, path: "/x", raw: bytes.NewReader([]byte("payload"))})
}

func TestOIDCStaticTokenCannotRenewAndSaysSo(t *testing.T) {
	ex := newExchangeMock(t)
	c := ex.client(t, StaticToken("tok-1"))
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	at(c, 3600*time.Second)
	_, err := c.Sandboxes.Get(ctx, "sbx-abc123")
	var oe *OIDCError
	if !errors.As(err, &oe) || !IsOIDC(err) || !strings.Contains(err.Error(), "function that returns a fresh token") {
		t.Fatalf("want *OIDCError naming the remedy, got %v", err)
	}
	if strings.Contains(err.Error(), "tok-1") || strings.Contains(err.Error(), "gsk-key-1") {
		t.Fatalf("secret in error: %v", err)
	}
	if toks, _ := ex.seen(); len(toks) != 1 {
		t.Fatalf("exchanges: %v", toks)
	}
}

func TestOIDCStaticTokenKeyRefusedEarlyIsNotReplaced(t *testing.T) {
	ex := newExchangeMock(t)
	c := ex.client(t, StaticToken("tok-1"))
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	ex.mu.Lock()
	ex.revoked["gsk-key-1"] = true
	ex.mu.Unlock()
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); !IsAuthentication(err) {
		t.Fatalf("want 401, got %v", err)
	}
	if toks, calls := ex.seen(); len(toks) != 1 || len(calls) != 2 {
		t.Fatalf("exchanges %v, calls %v", toks, calls)
	}
}

func TestOIDCRefusedTokenIsAnAuthenticationErrorThatSaysWhatToCheck(t *testing.T) {
	ex := newExchangeMock(t)
	c := ex.client(t, StaticToken("not-trusted"))
	_, err := c.Sandboxes.Get(ctx, "sbx-abc123")
	var ae *AuthenticationError
	if !errors.As(err, &ae) || Status(err) != 401 {
		t.Fatalf("want *AuthenticationError, got %v", err)
	}
	for _, want := range []string{"trust rule", "issuer", "subjects", "audience"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error does not mention %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "not-trusted") || strings.Contains(fmt.Sprintf("%+v %#v", err, ae.APIError), "not-trusted") {
		t.Fatalf("token in error: %v", err)
	}
	if _, calls := ex.seen(); len(calls) != 0 {
		t.Fatalf("no API request may be sent without a key: %v", calls)
	}
}

func TestOIDCExchangeThatCannotDecideCarriesRetryAfter(t *testing.T) {
	for _, status := range []int{503, 429} {
		ex := newExchangeMock(t)
		ex.status = status
		_, err := ex.client(t, StaticToken("tok-1")).Sandboxes.Get(ctx, "sbx-abc123")
		e := unwrap(err)
		if e == nil || e.Status != status || e.RetryAfter != 5*time.Second || (status == 503 && !IsServerError(err)) {
			t.Fatalf("%d: %v", status, err)
		}
		if toks, calls := ex.seen(); len(toks) != 1 || len(calls) != 0 {
			t.Fatalf("%d: the exchange is not retried: %v %v", status, toks, calls)
		}
	}
}

func TestOIDCExchangeTransportFailure(t *testing.T) {
	ex := newExchangeMock(t)
	c := ex.client(t, StaticToken("tok-secret-1"))
	ex.srv.Close()
	_, err := c.Sandboxes.Get(ctx, "sbx-abc123")
	var te *TransportError
	if !errors.As(err, &te) || !IsTransport(err) || strings.Contains(err.Error(), "tok-secret-1") {
		t.Fatalf("want *TransportError without the token, got %v", err)
	}
}

func TestOIDCKeyNeverShows(t *testing.T) {
	ex := newExchangeMock(t)
	key, err := ExchangeOIDCToken(ctx, "tok-1", WithBaseURL(ex.base()))
	if err != nil {
		t.Fatal(err)
	}
	if key.APIKey != "gsk-key-1" || key.KeyID != "k1" || key.ExpiresIn != time.Hour || key.Rule != "ci" ||
		!reflect.DeepEqual(key.Scopes, []string{"gsk:sb-box"}) {
		t.Fatalf("key: %#v", key)
	}
	wrapped := struct{ K ExchangedKey }{*key}
	enc, err := json.Marshal(key)
	if err != nil {
		t.Fatal(err)
	}
	shown := fmt.Sprintf("%v / %+v / %#v / %s / %v / %+v / %#v / %v / %+v / %s / %s",
		key, key, key, key, *key, *key, *key, wrapped, wrapped, key.String(), key.GoString()) + string(enc)
	if strings.Contains(shown, "gsk-key-1") || strings.Contains(string(key.Raw), "api_key") {
		t.Fatalf("the key shows: %s raw=%s", shown, key.Raw)
	}
	if !strings.Contains(shown, `KeyID:"k1"`) || !strings.Contains(string(key.Raw), `"rule":"ci"`) {
		t.Fatalf("what may be shown is missing: %s raw=%s", shown, key.Raw)
	}

	if _, err := ExchangeOIDCToken(ctx, "not-trusted", WithBaseURL(ex.base())); !IsAuthentication(err) || strings.Contains(err.Error(), "not-trusted") {
		t.Fatalf("refused: %v", err)
	}
	if _, err := ExchangeOIDCToken(ctx, "", WithBaseURL(ex.base())); !IsOIDC(err) {
		t.Fatalf("empty token: %v", err)
	}
}

func TestOIDCExchangeAnswerWithoutAKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"status": "ok", "data": map[string]any{"key_id": "k1"}})
	}))
	defer srv.Close()
	if _, err := ExchangeOIDCToken(ctx, "tok-1", WithBaseURL(srv.URL)); !IsOIDC(err) {
		t.Fatalf("want *OIDCError, got %v", err)
	}
}

func TestOIDCExchangeLivesOnTheAPIsOrigin(t *testing.T) {
	for base, want := range map[string]string{
		"https://www.example.com/api/sb-box/v1": "https://www.example.com/api/oidc/exchange",
		"http://127.0.0.1:8080/api/sb-box/v1/":  "http://127.0.0.1:8080/api/oidc/exchange",
		"https://api.example.com":               "https://api.example.com/api/oidc/exchange",
	} {
		if got, err := exchangeURL(base); err != nil || got != want {
			t.Fatalf("%s: %q %v", base, got, err)
		}
	}
	if _, err := exchangeURL("api.test/v1"); err == nil {
		t.Fatal("a base URL without a scheme must be refused")
	}
	if _, err := NewFromOIDC(StaticToken("tok-1"), WithBaseURL("api.test/v1")); err == nil {
		t.Fatal("NewFromOIDC must refuse a base URL without an origin")
	}
	if _, err := ExchangeOIDCToken(ctx, "tok-1", WithBaseURL("api.test/v1")); err == nil {
		t.Fatal("ExchangeOIDCToken must refuse a base URL without an origin")
	}
}

func TestNewFromOIDCOptions(t *testing.T) {
	if _, err := NewFromOIDC(nil); err == nil {
		t.Fatal("a nil token source must be refused")
	}
	if _, err := NewFromOIDC(StaticToken("tok-1"), WithAPIKey("gsk-x")); err == nil || !strings.Contains(err.Error(), "WithAPIKey") {
		t.Fatalf("WithAPIKey must be refused: %v", err)
	}
	// The other options keep working: headers and the hook see the exchanged key.
	ex := newExchangeMock(t)
	var hooked, viaClient []string
	hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		viaClient = append(viaClient, r.URL.Path)
		return http.DefaultTransport.RoundTrip(r)
	})}
	c := ex.client(t, StaticToken("tok-1"), WithHTTPClient(hc), WithDefaultHeaders(map[string]string{"X-Trace": "t1"}),
		WithRequestHook(func(r *http.Request) error {
			hooked = append(hooked, r.Header.Get("X-Api-Key")+" "+r.Header.Get("X-Trace"))
			return nil
		}))
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(hooked, []string{"gsk-key-1 t1"}) {
		t.Fatalf("hook saw %v", hooked)
	}
	if !reflect.DeepEqual(viaClient, []string{"/api/oidc/exchange", "/api/sb-box/v1/sandboxes/sbx-abc123"}) {
		t.Fatalf("the caller's client must carry the exchange too: %v", viaClient)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOIDCTokenSourceErrors(t *testing.T) {
	ex := newExchangeMock(t)
	boom := errors.New("boom")
	c := ex.client(t, func(context.Context) (string, error) { return "", boom })
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); !IsOIDC(err) || !errors.Is(err, boom) {
		t.Fatalf("want *OIDCError wrapping the cause, got %v", err)
	}
	c = ex.client(t, func(context.Context) (string, error) { return "", nil })
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); !IsOIDC(err) {
		t.Fatalf("empty token: %v", err)
	}
	// A source that failed is asked again by the next request.
	n := 0
	c = ex.client(t, func(context.Context) (string, error) {
		if n++; n == 1 {
			return "", boom
		}
		return "tok-1", nil
	})
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err == nil {
		t.Fatal("want the source's error")
	}
	if _, err := c.Sandboxes.Get(ctx, "sbx-abc123"); err != nil {
		t.Fatal(err)
	}
}

func TestGitHubActionsToken(t *testing.T) {
	var mu sync.Mutex
	var seen []*http.Request
	status := 200
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, r)
		if status != 200 {
			writeJSON(w, status, map[string]any{"message": "no"})
			return
		}
		writeJSON(w, 200, map[string]any{"value": "gh-oidc-token"})
	}))
	defer srv.Close()

	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_URL", "")
	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "")
	if _, err := GitHubActionsToken(ctx, "gsk/tr-abc"); !IsOIDC(err) || !strings.Contains(err.Error(), "permissions: id-token: write") {
		t.Fatalf("outside a job: %v", err)
	}
	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_URL", srv.URL+"/token?api-version=2")
	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "runner-token")
	tok, err := GitHubActionsToken(ctx, "gsk/tr-abc")
	if err != nil || tok != "gh-oidc-token" {
		t.Fatalf("token: %q %v", tok, err)
	}
	if r := seen[0]; r.Method != "GET" || r.URL.RequestURI() != "/token?api-version=2&audience=gsk%2Ftr-abc" || r.Header.Get("Authorization") != "Bearer runner-token" {
		t.Fatalf("request: %s %s %v", r.Method, r.URL.RequestURI(), r.Header)
	}
	// a request URL without a query, through the ready-made source
	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_URL", srv.URL+"/token")
	if tok, err := GitHubActionsTokenSource("gsk/tr-a b")(ctx); err != nil || tok != "gh-oidc-token" {
		t.Fatalf("source: %q %v", tok, err)
	}
	if got := seen[1].URL.RequestURI(); got != "/token?audience=gsk%2Ftr-a+b" {
		t.Fatalf("request: %s", got)
	}
	status = 403
	_, err = GitHubActionsToken(ctx, "gsk/tr-abc")
	var oe *OIDCError
	if !errors.As(err, &oe) || oe.Status != 403 || strings.Contains(err.Error(), "runner-token") {
		t.Fatalf("refused: %v", err)
	}
	srv.Close()
	if _, err := GitHubActionsToken(ctx, "gsk/tr-abc"); !IsTransport(err) || strings.Contains(err.Error(), "runner-token") {
		t.Fatalf("unreachable: %v", err)
	}
}

func TestOIDCConcurrentFirstRequestsExchangeOnce(t *testing.T) {
	ex := newExchangeMock(t)
	ex.hold = make(chan struct{})
	var asked sync.WaitGroup
	asked.Add(1)
	var once sync.Once
	n := 0
	c := ex.client(t, func(context.Context) (string, error) {
		n++ // one exchange at a time: -race would say otherwise
		once.Do(asked.Done)
		return "tok-1", nil
	})
	const callers = 20
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func() {
			_, err := c.Sandboxes.Get(ctx, "sbx-abc123")
			errs <- err
		}()
	}
	// While the exchange is in flight, a caller whose context ends stops waiting.
	asked.Wait()
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	_, err := c.Sandboxes.Get(short, "sbx-abc123")
	cancel()
	if !IsTransport(err) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want the caller's own deadline, got %v", err)
	}
	close(ex.hold)
	for i := 0; i < callers; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	toks, calls := ex.seen()
	if len(toks) != 1 || len(calls) != callers || n != 1 {
		t.Fatalf("%d exchanges, %d token requests, %d calls", len(toks), n, len(calls))
	}
	for _, k := range calls {
		if k != "gsk-key-1" {
			t.Fatalf("calls: %v", calls)
		}
	}
}

func TestOIDCWebSocketTerminalUsesTheExchangedKey(t *testing.T) {
	m := newMock(t)
	t.Setenv("SBBOX_API_KEY", "")
	c, err := NewFromOIDC(StaticToken("tok-1"), WithBaseURL(m.srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// The terminal is the client's first request: it is what triggers the exchange.
	sb := c.Sandboxes.handle(&SandboxInfo{ID: "sbx-1"})
	ws, err := sb.Pty.ConnectWS(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	if n := m.count("POST", "/api/oidc/exchange"); n != 1 {
		t.Fatalf("exchanges: %d", n)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.reqs[len(m.reqs)-1]; !strings.HasSuffix(r.Path, "/ws/pty") || r.Header.Get("X-Api-Key") != testKey {
		t.Fatalf("handshake: %s %v", r.Path, r.Header)
	}
}
