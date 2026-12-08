// Package sbbox is the official Go SDK for SB-Box sandboxes.
//
//	client, err := sbbox.New()                // SBBOX_API_KEY or GSK_API_KEY
//	sb, err := client.Sandboxes.Create(ctx, sbbox.CreateOptions{Template: "base"})
//	res, err := sb.Exec(ctx, []string{"echo", "hello"}, nil)
//	defer sb.Kill(ctx)
//
// A CI job or a Kubernetes workload needs no stored key: NewFromOIDC
// exchanges its OIDC token for a short-lived one.
//
// One Client is safe for concurrent use and is meant to be shared. Short calls
// and long-running calls (exec, streams, run code, file transfer) use two
// separate connection pools; see WithPoolLimits, WithLongPoolLimits and
// WithPoolTimeout.
package sbbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Client talks to the SB-Box API.
type Client struct {
	apiKey   string
	baseURL  string
	http     *http.Client // short calls
	long     *http.Client // long-running calls
	timeout  time.Duration
	retries  int
	uaSuffix string

	headers     map[string]string
	hook        func(*http.Request) error
	limits      PoolLimits
	longLimits  PoolLimits
	poolTimeout time.Duration
	// connectTimeout bounds connecting on the transports the SDK builds
	// (0 = no bound of its own). onDial, when set by a test, sees the dialer
	// of every connection the SDK opens.
	connectTimeout time.Duration
	onDial         func(*net.Dialer)
	gate           *poolGate
	longGate       *poolGate
	owned          []*http.Client
	// oidc is set on a keyless client (NewFromOIDC): the key comes from it.
	oidc *oidcAuth

	Templates *TemplatesService
	Sandboxes *SandboxesService
}

// Option configures a Client.
type Option func(*Client)

// WithAPIKey sets the API key (else SBBOX_API_KEY, else GSK_API_KEY).
func WithAPIKey(key string) Option { return func(c *Client) { c.apiKey = key } }

// WithBaseURL sets the API base URL (else SBBOX_BASE_URL, else production).
func WithBaseURL(u string) Option { return func(c *Client) { c.baseURL = u } }

// WithHTTPClient replaces the underlying *http.Client. Without
// WithLongHTTPClient it carries the long-running calls too, and pooling is
// the caller's: the SDK then bounds concurrency only where WithPoolLimits /
// WithLongPoolLimits set MaxConns. The client is used as it is: its dial
// timeout and its redirect policy are the caller's (WithConnectTimeout does
// not apply; set CheckRedirect to return http.ErrUseLastResponse to keep the
// API key from following a redirect — the SDK's own clients do).
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// WithLongHTTPClient replaces the *http.Client used for long-running calls
// (exec, exec stream, run code, file transfer, commands wait / connect, PTY
// connect).
func WithLongHTTPClient(h *http.Client) Option { return func(c *Client) { c.long = h } }

// PoolLimits sizes one connection pool. Zero values keep the defaults.
type PoolLimits struct {
	// MaxConns is the number of calls that may be in flight at once
	// (default 100 for short calls, 200 for long-running ones).
	MaxConns int
	// MaxIdleConns is the number of idle keep-alive connections kept
	// (default 20).
	MaxIdleConns int
}

const (
	defaultMaxConns     = 100
	defaultLongMaxConns = 200
	defaultMaxIdleConns = 20
	defaultPoolTimeout  = 15 * time.Second
	// DefaultConnectTimeout is the bound on connecting when WithConnectTimeout
	// is not given.
	DefaultConnectTimeout = 10 * time.Second
)

// WithPoolLimits sizes the pool for short calls.
func WithPoolLimits(l PoolLimits) Option { return func(c *Client) { c.limits = l } }

// WithLongPoolLimits sizes the pool for long-running calls. A long-running
// call holds one connection for as long as the command, stream or transfer
// lasts, so MaxConns is the number of those that can run at once.
func WithLongPoolLimits(l PoolLimits) Option { return func(c *Client) { c.longLimits = l } }

// WithPoolTimeout bounds the wait for a free connection (default 15 s); when
// it passes the call fails with *PoolTimeoutError and nothing is sent.
// d <= 0 removes the bound: only the context then limits the wait.
func WithPoolTimeout(d time.Duration) Option { return func(c *Client) { c.poolTimeout = d } }

// WithDefaultHeaders adds headers to every request. X-Api-Key and User-Agent
// belong to the SDK: naming either makes New fail.
func WithDefaultHeaders(h map[string]string) Option {
	return func(c *Client) {
		if c.headers == nil {
			c.headers = map[string]string{}
		}
		for k, v := range h {
			c.headers[k] = v
		}
	}
}

// WithRequestHook runs hook on every request just before it is sent (each
// retry attempt included), e.g. to add a short-lived credential or a trace
// header. An error from the hook fails the call; nothing is sent.
func WithRequestHook(hook func(*http.Request) error) Option {
	return func(c *Client) { c.hook = hook }
}

// WithTimeout sets the default per-request timeout (default 60 s).
func WithTimeout(d time.Duration) Option { return func(c *Client) { c.timeout = d } }

// WithRetries sets the retry count for idempotent calls (default 3). 0 means
// no automatic repetition of any kind: every call sends exactly one request —
// no retry on connection errors or 502/503/504, and no wait on 503 +
// Retry-After in Clone / Reset / Migrate (as if each said
// WithWaitOnBusy(false)). The polling a caller asks for (Freeze with wait,
// Templates.WaitReady) and the re-exchange of a keyless client after a 401
// are not retries and stay.
func WithRetries(n int) Option { return func(c *Client) { c.retries = n } }

// WithConnectTimeout bounds connecting — the TCP dial, and the TLS handshake
// after it — on every call (default 10 s), including the ones without a
// deadline (Wait, the Connect streams, the WebSocket terminal). No budget
// raises it: not WithTimeout, not a per-call WithRequestTimeout, not a command
// timeout; a budget (or a context deadline) shorter than it still bounds the
// whole call. d <= 0 removes the bound: only the call's budget then limits
// connecting. It applies to the transports the SDK builds; a client passed
// with WithHTTPClient / WithLongHTTPClient keeps its own dialer.
func WithConnectTimeout(d time.Duration) Option {
	return func(c *Client) {
		if d < 0 {
			d = 0
		}
		c.connectTimeout = d
	}
}

// WithUserAgentSuffix appends a product token to the User-Agent.
func WithUserAgentSuffix(s string) Option { return func(c *Client) { c.uaSuffix = s } }

// New builds a Client. It fails when no API key can be found.
func New(opts ...Option) (*Client, error) { return newClient(false, opts) }

// newClient builds the client; a keyless one (NewFromOIDC) has no stored key.
func newClient(keyless bool, opts []Option) (*Client, error) {
	c := &Client{timeout: 60 * time.Second, retries: 3, poolTimeout: defaultPoolTimeout, connectTimeout: DefaultConnectTimeout}
	for _, o := range opts {
		o(c)
	}
	if c.retries < 0 {
		c.retries = 0
	}
	for k := range c.headers {
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "x-api-key", "user-agent":
			return nil, fmt.Errorf("sbbox: WithDefaultHeaders may not set %q; use WithAPIKey / WithUserAgentSuffix", k)
		}
	}
	if keyless {
		if c.apiKey != "" {
			return nil, errors.New("sbbox: WithAPIKey does not go with an OIDC token: the key comes from the exchange")
		}
	} else {
		if c.apiKey == "" {
			c.apiKey = firstEnv("SBBOX_API_KEY", "GSK_API_KEY")
		}
		if c.apiKey == "" {
			return nil, errors.New("sbbox: no API key: pass sbbox.WithAPIKey or set SBBOX_API_KEY (or GSK_API_KEY)")
		}
	}
	if c.baseURL == "" {
		c.baseURL = firstEnv("SBBOX_BASE_URL")
	}
	if c.baseURL == "" {
		c.baseURL = defaultBaseURL
	}
	c.baseURL = strings.TrimRight(c.baseURL, "/")
	if _, err := url.Parse(c.baseURL); err != nil {
		return nil, err
	}
	// Short calls and long-running calls ride separate pools, so a burst of
	// long commands cannot keep the short calls waiting for a connection.
	shortOwned, longOwned := c.http == nil, c.long == nil && c.http == nil
	if c.http == nil {
		c.http = &http.Client{Transport: c.newTransport(c.limits), CheckRedirect: noRedirect}
		c.owned = append(c.owned, c.http)
	}
	if c.long == nil {
		if shortOwned {
			c.long = &http.Client{Transport: c.newTransport(c.longLimits), CheckRedirect: noRedirect}
			c.owned = append(c.owned, c.long)
		} else {
			c.long = c.http
		}
	}
	c.gate = gateFor("short", c.limits.MaxConns, shortOwned, defaultMaxConns)
	c.longGate = gateFor("long", c.longLimits.MaxConns, longOwned, defaultLongMaxConns)
	c.Templates = &TemplatesService{c: c}
	c.Sandboxes = &SandboxesService{c: c}
	return c, nil
}

// noRedirect is the redirect policy of the SDK's own clients: a 3xx is not
// followed (the API key never travels to another origin); it comes back as
// the response and is returned as an *APIError.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// dialContext opens the connections of the SDK's own transports, bounded by
// the client's connect timeout whatever the budget of the call is.
func (c *Client) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	d := &net.Dialer{Timeout: c.connectTimeout, KeepAlive: 30 * time.Second}
	if c.onDial != nil {
		c.onDial(d)
	}
	return d.DialContext(ctx, network, addr)
}

// newTransport is the SDK's own connection pool: the process defaults (proxy
// from the environment, HTTP/2) with the client's connect timeout and the
// idle limit of the pool. The in-flight bound is the poolGate, not
// MaxConnsPerHost.
func (c *Client) newTransport(l PoolLimits) *http.Transport {
	var t *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		t = dt.Clone()
	} else {
		t = &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			ForceAttemptHTTP2:     true,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
		}
	}
	idle := l.MaxIdleConns
	if idle <= 0 {
		idle = defaultMaxIdleConns
	}
	t.MaxIdleConns = idle
	t.MaxIdleConnsPerHost = idle
	t.DialContext = c.dialContext
	t.TLSHandshakeTimeout = c.connectTimeout
	return t
}

// gateFor returns the in-flight bound of a pool: the explicit limit, else the
// default for a pool the SDK built, else none (the caller owns pooling).
func gateFor(name string, explicit int, owned bool, def int) *poolGate {
	switch {
	case explicit > 0:
		return newPoolGate(name, explicit)
	case owned:
		return newPoolGate(name, def)
	}
	return nil
}

// Close releases the idle connections of the pools the SDK created. The
// client stays usable; clients passed with WithHTTPClient / WithLongHTTPClient
// are left alone.
func (c *Client) Close() {
	for _, h := range c.owned {
		h.CloseIdleConnections()
	}
}

func firstEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

// BaseURL returns the configured base URL.
func (c *Client) BaseURL() string { return c.baseURL }

// Regions lists the available regions.
func (c *Client) Regions(ctx context.Context) (*Regions, error) {
	var out Regions
	err := c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: "/regions", retry: true}, &out)
	return &out, err
}

// Limits returns the account's plan limits and current usage counters.
func (c *Client) Limits(ctx context.Context) (*Limits, error) {
	var out Limits
	err := c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: "/limits", retry: true}, &out)
	return &out, err
}

// Usage returns usage for the last days (1–366; 0 = server default of 30).
func (c *Client) Usage(ctx context.Context, days int) (*Usage, error) {
	q := url.Values{}
	if days > 0 {
		q.Set("days", strconv.Itoa(days))
	}
	var raw json.RawMessage
	if err := c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: "/usage", query: q, retry: true}, &raw); err != nil {
		return nil, err
	}
	var out Usage
	if err := decode(raw, &out); err != nil {
		return nil, err
	}
	out.Raw = append([]byte(nil), raw...)
	return &out, nil
}
