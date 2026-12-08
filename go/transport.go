package sbbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Version is the SDK version sent in the User-Agent.
const Version = "0.3.1"

const defaultBaseURL = "https://www.genspark.ai/api/sb-box/v1"

type requestSpec struct {
	method  string
	path    string
	query   url.Values
	json    any
	raw     io.Reader
	rawType string
	timeout time.Duration
	// retry enables the idempotent retry policy (connection errors, 502/503/504).
	retry bool
	// honourRetryAfter re-tries 503 with Retry-After until the context / deadline ends.
	honourRetryAfter bool
	accept           string
	// long routes the call to the pool for long-running calls (exec, streams,
	// run-code, file transfer, wait / connect).
	long bool
	// sent marks a call with side effects that is never retried (exec,
	// sse/exec, run-code): a failure after the request went out is reported as
	// *ResultUnknownError instead of a plain *TransportError.
	sent bool
	// rawStream sends raw as it is read: never buffered, never replayed.
	// rawLen is its length (sent as Content-Length), or -1 when unknown
	// (chunked transfer encoding).
	rawStream bool
	rawLen    int64
	// idle is the silence bound of a long-lived stream: the longest the call
	// may wait for the response headers, and then for the next bytes of the
	// body (0 = none). It is not a deadline on the stream as a whole.
	idle time.Duration
}

// readerOnly hides the concrete type of a streamed body, so net/http neither
// closes the caller's reader nor guesses a length the SDK already decided.
type readerOnly struct{ io.Reader }

// checkPath refuses a request whose path has an empty segment: an id that was
// never given (Sandboxes.Ref(""), Commands.Attach("", 0), Get(ctx, "") …).
// Nothing is sent.
func checkPath(p string) error {
	for i, seg := range strings.Split(p, "/") {
		if i == 0 {
			continue
		}
		if s, err := url.PathUnescape(seg); err == nil && strings.TrimSpace(s) == "" {
			return fmt.Errorf("sbbox: empty id in the request path %q: a sandbox, template, command, terminal or user id is required", p)
		}
	}
	return nil
}

// mergeBody is the JSON body of a call with the caller's extra fields merged
// in: a shallow merge of top-level keys in which the caller's value wins. A
// call without a body stays without one unless extra has keys.
func mergeBody(body any, extra map[string]any) (any, error) {
	if len(extra) == 0 {
		return body, nil
	}
	out := map[string]json.RawMessage{}
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(b, &out); err != nil {
			return nil, fmt.Errorf("sbbox: WithExtraBody: the body of this call is not a JSON object: %w", err)
		}
	}
	for k, v := range extra {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("sbbox: WithExtraBody: %q: %w", k, err)
		}
		out[k] = b
	}
	return out, nil
}

// mergeQuery is the query of a call with the caller's extra parameters merged
// in: the caller's key wins, a nil value leaves the parameter out.
func mergeQuery(q url.Values, extra map[string]any) url.Values {
	if len(extra) == 0 {
		return q
	}
	out := url.Values{}
	for k, v := range q {
		out[k] = append([]string(nil), v...)
	}
	for k, v := range extra {
		if s, ok := queryText(v); ok {
			out.Set(k, s)
		} else {
			out.Del(k)
		}
	}
	return out
}

// queryText renders a scalar as the text of a query parameter; false for nil.
func queryText(v any) (string, bool) {
	if v == nil {
		return "", false
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return "", false
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.String:
		return rv.String(), true
	case reflect.Bool:
		return strconv.FormatBool(rv.Bool()), true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(rv.Uint(), 10), true
	case reflect.Float32:
		return strconv.FormatFloat(rv.Float(), 'f', -1, 32), true
	case reflect.Float64:
		return strconv.FormatFloat(rv.Float(), 'f', -1, 64), true
	}
	return fmt.Sprint(rv.Interface()), true
}

func (c *Client) userAgent() string {
	ua := "sbbox-go-sdk/" + Version + " (+https://www.genspark.ai/sb-box/docs)"
	if c.uaSuffix != "" {
		ua += " " + c.uaSuffix
	}
	return ua
}

func (c *Client) newRequest(ctx context.Context, spec *requestSpec, apiKey string) (*http.Request, error) {
	u := c.baseURL + spec.path
	if len(spec.query) > 0 {
		u += "?" + spec.query.Encode()
	}
	var body io.Reader
	ctype := ""
	if spec.json != nil {
		b, err := json.Marshal(spec.json)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(b)
		ctype = "application/json"
	} else if spec.raw != nil {
		body = spec.raw
		if spec.rawStream {
			body = readerOnly{spec.raw}
		}
		ctype = spec.rawType
		if ctype == "" {
			ctype = "application/octet-stream"
		}
	}
	req, err := http.NewRequestWithContext(ctx, spec.method, u, body)
	if err != nil {
		return nil, err
	}
	if spec.rawStream {
		req.GetBody = nil
		switch {
		case spec.rawLen > 0:
			req.ContentLength = spec.rawLen
		case spec.rawLen == 0:
			// net/http reads "length 0 with a body" as "unknown length".
			req.Body = http.NoBody
			req.ContentLength = 0
		}
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("X-Api-Key", apiKey)
	req.Header.Set("User-Agent", c.userAgent())
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	if spec.accept != "" {
		req.Header.Set("Accept", spec.accept)
	} else {
		req.Header.Set("Accept", "application/json")
	}
	if c.hook != nil {
		if err := c.hook(req); err != nil {
			return nil, fmt.Errorf("sbbox: request hook: %w", err)
		}
	}
	return req, nil
}

// poolGate bounds how many calls of one pool are in flight. net/http's own
// MaxConnsPerHost blocks without a timeout, so the bound lives here: a slot is
// taken before the request is built and given back when the response body is
// closed (or the stream ends).
type poolGate struct {
	name string
	sem  chan struct{}
}

func newPoolGate(name string, size int) *poolGate {
	return &poolGate{name: name, sem: make(chan struct{}, size)}
}

// acquire takes a slot, waiting at most wait (<= 0: only ctx bounds the wait).
// A nil gate never blocks. The returned release is safe to call more than once.
func (g *poolGate) acquire(ctx context.Context, wait time.Duration) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	select {
	case g.sem <- struct{}{}:
		return g.releaser(), nil
	default:
	}
	var expired <-chan time.Time
	if wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()
		expired = t.C
	}
	select {
	case g.sem <- struct{}{}:
		return g.releaser(), nil
	case <-expired:
		return nil, &PoolTimeoutError{TransportError: &TransportError{Err: ErrPoolTimeout}, Pool: g.name, Size: cap(g.sem), Wait: wait}
	case <-ctx.Done():
		return nil, &TransportError{Err: ctx.Err()}
	}
}

func (g *poolGate) releaser() func() {
	var once sync.Once
	return func() { once.Do(func() { <-g.sem }) }
}

// sendState records how far a request got, for calls that must tell "never
// sent" from "sent, answer lost".
//
// httptrace is used rather than inspecting the returned error: error shapes
// differ between a refused dial, a failed TLS handshake, a proxy CONNECT
// failure and a cancelled wait, while the trace is unambiguous. WroteHeaders
// fires once the request head has been handed to the connection; before that
// nothing can have reached the server. net/http's own transport always
// reports, so with it a silent trace means "never sent" (e.g. the context was
// already over). Only for a caller-supplied RoundTripper whose trace stays
// silent does the SDK fall back to the error: a dial failure means "not
// sent", anything else is treated as possibly sent.
type sendState struct {
	traced atomic.Bool
	wrote  atomic.Bool
}

// tracesItself reports whether hc sends through net/http's own transport.
func tracesItself(hc *http.Client) bool {
	rt := hc.Transport
	if rt == nil {
		rt = http.DefaultTransport
	}
	_, ok := rt.(*http.Transport)
	return ok
}

func (s *sendState) attach(ctx context.Context) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn:      func(string) { s.traced.Store(true) },
		WroteHeaders: func() { s.wrote.Store(true) },
	})
}

func (s *sendState) maybeSent(hc *http.Client, err error) bool {
	if s.traced.Load() || tracesItself(hc) {
		return s.wrote.Load()
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return false
	}
	return true
}

func transportError(err error, unknown bool) error {
	te := &TransportError{Err: err}
	if unknown {
		return &ResultUnknownError{TransportError: te}
	}
	return te
}

// bufferedBody makes a request body replayable for retries.
func bufferedBody(spec *requestSpec) ([]byte, error) {
	if spec.raw == nil {
		return nil, nil
	}
	b, err := io.ReadAll(spec.raw)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func retryable(status int) bool { return status == 502 || status == 503 || status == 504 }

var backoffs = []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}

func jitter(d time.Duration) time.Duration {
	return d/2 + time.Duration(rand.Int63n(int64(d/2)+1))
}

// do performs the request and returns the response for a 2xx; non-2xx bodies
// are turned into typed errors. The caller must close the body.
func (c *Client) do(ctx context.Context, spec *requestSpec) (*http.Response, error) {
	if err := checkPath(spec.path); err != nil {
		return nil, err
	}
	// A client built with WithRetries(0) repeats nothing: not the idempotent
	// calls, and not a 503 + Retry-After either.
	waitOnBusy := spec.honourRetryAfter && c.retries > 0
	timeout := spec.timeout
	if timeout == 0 {
		timeout = c.timeout
	}
	var raw []byte
	if spec.raw != nil && (spec.retry || waitOnBusy) {
		var err error
		if raw, err = bufferedBody(spec); err != nil {
			return nil, err
		}
	}
	maxAttempts := 1
	if spec.retry {
		maxAttempts = 1 + c.retries
	}
	deadline, hasDeadline := ctx.Deadline()
	hc, gate := c.http, c.gate
	if spec.long {
		hc, gate = c.long, c.longGate
	}
	// A keyless client replaces a key the API refuses and sends the request
	// once more. A body that was not buffered must be rewound for that; one
	// that cannot be is not sent again.
	var rewind func() error
	replayable := spec.raw == nil || raw != nil
	if c.oidc != nil && !replayable {
		if s, ok := spec.raw.(io.Seeker); ok {
			if off, err := s.Seek(0, io.SeekCurrent); err == nil {
				rewind = func() error { _, err := s.Seek(off, io.SeekStart); return err }
				replayable = true
			}
		}
	}
	rekeyed := false
	var lastErr error
	for attempt := 0; ; attempt++ {
		if raw != nil {
			spec.raw = bytes.NewReader(raw)
		}
		// Before a pool slot is taken: an exchange in progress holds none.
		key, err := c.authKey(ctx)
		if err != nil {
			return nil, err
		}
		// Waiting for a free connection has its own budget and is never
		// retried: nothing has been sent, and the pool is simply full.
		release, err := gate.acquire(ctx, c.poolTimeout)
		if err != nil {
			return nil, err
		}
		rctx, cancel := ctx, func() {}
		if timeout > 0 {
			rctx, cancel = context.WithTimeout(ctx, timeout)
		}
		var idle *idleTimer
		if spec.idle > 0 {
			// Armed from here on: the wait for the response headers counts.
			rctx, cancel = context.WithCancel(rctx)
			idle = newIdleTimer(spec.idle, cancel)
		}
		var st sendState
		if spec.sent {
			rctx = st.attach(rctx)
		}
		req, err := c.newRequest(rctx, spec, key)
		if err != nil {
			cancel()
			release()
			return nil, err
		}
		resp, err := hc.Do(req)
		idle.disarm()
		if err != nil {
			cancel()
			release()
			if idle.expired() {
				return nil, idle.err()
			}
			lastErr = transportError(err, spec.sent && st.maybeSent(hc, err))
			if ctx.Err() != nil || attempt+1 >= maxAttempts {
				return nil, lastErr
			}
			time.Sleep(jitter(backoffs[min(attempt, len(backoffs)-1)]))
			continue
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			// Streaming bodies keep the per-request context alive via the response closer.
			// The pool slot is held until the body is closed or read to its end.
			body := &cancelOnClose{ReadCloser: resp.Body, cancel: func() { cancel(); release() }, idle: idle}
			// A context that ends — the caller's, or the budget of the call —
			// ends the stream even when nobody is reading it: net/http drops
			// the connection, and the pool slot is given back here.
			body.stop = context.AfterFunc(rctx, body.release)
			resp.Body = body
			return resp, nil
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		cancel()
		release()
		lastErr = parseError(resp, body, apiKeySecret(key))
		if resp.StatusCode == http.StatusUnauthorized && !rekeyed && replayable && c.oidc.renewable() {
			// The key was revoked or expired early: one fresh exchange, one
			// more try, which does not count as a retry.
			rekeyed = true
			if rewind != nil && rewind() != nil {
				return nil, lastErr
			}
			if _, err := c.oidc.replace(ctx, key); err != nil {
				return nil, err
			}
			attempt--
			continue
		}
		if waitOnBusy && resp.StatusCode == 503 {
			wait := 2 * time.Second
			if e := unwrap(lastErr); e != nil && e.RetryAfter > 0 {
				wait = e.RetryAfter
			}
			if hasDeadline && time.Until(deadline) < wait {
				return nil, lastErr
			}
			if !hasDeadline && attempt >= c.retries*10 {
				return nil, lastErr
			}
			select {
			case <-ctx.Done():
				return nil, lastErr
			case <-time.After(wait):
			}
			continue
		}
		if spec.retry && retryable(resp.StatusCode) && attempt+1 < maxAttempts {
			time.Sleep(jitter(backoffs[min(attempt, len(backoffs)-1)]))
			continue
		}
		return nil, lastErr
	}
}

// cancelOnClose is the body of every 2xx answer. It gives the request context
// and the pool slot back when the body ends, breaks, is closed, or its context
// is done — whichever comes first, and once. Close is idempotent and safe to
// call while a Read is blocked; after it, Read yields nothing (0, io.EOF).
type cancelOnClose struct {
	io.ReadCloser
	cancel func()
	once   sync.Once
	// stop unregisters the context watcher (context.AfterFunc).
	stop   func() bool
	closed atomic.Bool
	// idle, when set, bounds each wait for bytes.
	idle *idleTimer
}

// release gives back what the response holds, once. It is what the context
// watcher runs.
func (c *cancelOnClose) release() {
	c.once.Do(func() {
		c.idle.disarm()
		c.cancel()
	})
}

// finish is release for the reader's side (end of body, Close): the context
// watcher is unregistered first.
func (c *cancelOnClose) finish() {
	if c.stop != nil {
		c.stop()
	}
	c.release()
}

func (c *cancelOnClose) Read(p []byte) (int, error) {
	if c.closed.Load() {
		return 0, io.EOF
	}
	c.idle.arm()
	n, err := c.ReadCloser.Read(p)
	c.idle.disarm()
	if err != nil {
		// End of the body (or a broken one): nothing more will be read.
		c.finish()
		switch {
		case c.closed.Load():
			// Closed by the consumer while this read was waiting.
			err = io.EOF
		case err != io.EOF && c.idle.expired():
			err = c.idle.err()
		}
	}
	return n, err
}

func (c *cancelOnClose) Close() error {
	c.closed.Store(true)
	err := c.ReadCloser.Close()
	c.finish()
	return err
}

// idleTimer is the silence bound of a stream: armed while the call waits for
// the response headers or for the next bytes of the body, it cancels the
// request when a wait lasts longer than d. Time the consumer spends between
// two reads does not count. A nil timer does nothing.
type idleTimer struct {
	d     time.Duration
	t     *time.Timer
	fired atomic.Bool
}

func newIdleTimer(d time.Duration, cancel func()) *idleTimer {
	it := &idleTimer{d: d}
	it.t = time.AfterFunc(d, func() {
		it.fired.Store(true)
		cancel()
	})
	return it
}

func (it *idleTimer) arm() {
	if it != nil {
		it.t.Reset(it.d)
	}
}

func (it *idleTimer) disarm() {
	if it != nil {
		it.t.Stop()
	}
}

func (it *idleTimer) expired() bool { return it != nil && it.fired.Load() }

// err is the error of a stream that stayed silent for longer than its bound:
// a *TransportError that wraps context.DeadlineExceeded, like every other
// timeout of the SDK.
func (it *idleTimer) err() error {
	return &TransportError{Err: fmt.Errorf("the stream was silent for more than %s (WithRequestTimeout): %w", it.d, context.DeadlineExceeded)}
}

// call is doJSON with the options of one call applied to the request.
func (c *Client) call(ctx context.Context, spec *requestSpec, cfg *callConfig, out any) error {
	if err := cfg.apply(spec); err != nil {
		return err
	}
	return c.doJSON(ctx, spec, out)
}

// doJSON performs the request and decodes a JSON answer into out (may be nil).
func (c *Client) doJSON(ctx context.Context, spec *requestSpec, out any) error {
	resp, err := c.do(ctx, spec)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		// The request was answered, so it was sent: a lost body is "unknown".
		return transportError(err, spec.sent)
	}
	if rawOut, ok := out.(*json.RawMessage); ok {
		*rawOut = append((*rawOut)[:0], b...)
		return nil
	}
	if len(bytes.TrimSpace(b)) == 0 {
		return nil
	}
	if err := json.Unmarshal(b, out); err != nil {
		return fmt.Errorf("sbbox: decode %s %s: %w", spec.method, spec.path, err)
	}
	return nil
}

// TransportError wraps a connection / IO failure.
type TransportError struct{ Err error }

func (e *TransportError) Error() string { return "sbbox: transport: " + Redact(e.Err.Error()) }
func (e *TransportError) Unwrap() error { return e.Err }

// IsTransport reports whether err is a connection / IO failure. It is also
// true for *PoolTimeoutError and *ResultUnknownError.
func IsTransport(err error) bool { var e *TransportError; return errors.As(err, &e) }

// ErrPoolTimeout is the cause of every *PoolTimeoutError (errors.Is).
var ErrPoolTimeout = errors.New("no free connection in the pool")

// PoolTimeoutError — no connection of the pool became free within the pool
// timeout (WithPoolTimeout). Nothing was sent and the call is not retried.
// The client is doing more at once than its pool allows: raise
// WithPoolLimits / WithLongPoolLimits, or lower the concurrency.
type PoolTimeoutError struct {
	*TransportError
	// Pool is "short" or "long"; Size its connection limit; Wait how long the
	// call waited.
	Pool string
	Size int
	Wait time.Duration
}

func (e *PoolTimeoutError) Error() string {
	return fmt.Sprintf("sbbox: transport: no free connection in the %s pool (%d in use) after %s", e.Pool, e.Size, e.Wait)
}

// Unwrap exposes the embedded *TransportError (and through it ErrPoolTimeout).
func (e *PoolTimeoutError) Unwrap() error { return e.TransportError }

// IsPoolTimeout reports whether err is a *PoolTimeoutError.
func IsPoolTimeout(err error) bool { var e *PoolTimeoutError; return errors.As(err, &e) }

// ResultUnknownError — the connection failed after the request was sent, so
// the outcome is not known. Returned by the calls that are never retried
// because they have side effects (Exec, ExecStream, RunCode): the command may
// or may not have run. Look at the sandbox before repeating it.
type ResultUnknownError struct{ *TransportError }

func (e *ResultUnknownError) Error() string {
	return "sbbox: result unknown: " + Redact(e.Err.Error())
}

// Unwrap exposes the embedded *TransportError.
func (e *ResultUnknownError) Unwrap() error { return e.TransportError }

// IsResultUnknown reports whether err is a *ResultUnknownError.
func IsResultUnknown(err error) bool { var e *ResultUnknownError; return errors.As(err, &e) }

// IncompleteWriteError — a file write stored a different number of bytes than
// were sent.
type IncompleteWriteError struct {
	Path     string
	Expected int64
	Written  int64
}

func (e *IncompleteWriteError) Error() string {
	return fmt.Sprintf("sbbox: write to %s: sent %d bytes, the sandbox stored %d", e.Path, e.Expected, e.Written)
}

func validateMetadata(m map[string]string) error {
	for k := range m {
		if strings.TrimSpace(k) == "" {
			return errors.New("sbbox: metadata keys must be non-empty strings")
		}
	}
	return nil
}
