package sbbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"
)

// ---------- helpers ----------

const (
	execStreamKey = "POST /sandboxes/sbx-1/sse/exec"
	connectKey    = "GET /sandboxes/sbx-1/commands/bg1/connect"
	ptyConnectKey = "GET /sandboxes/sbx-1/pty/pty1/connect"
	fileStreamKey = "GET /sandboxes/sbx-1/files/stream"
	wsKey         = "GET /sandboxes/sbx-1/ws/pty"
)

// held answers with first and then keeps the response open until the client
// goes away: the handler returns — and the mock records it — only then.
func held(contentType, first string) func(http.ResponseWriter, *http.Request, []byte) {
	return func(w http.ResponseWriter, r *http.Request, _ []byte) {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(200)
		_, _ = io.WriteString(w, first)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		<-r.Context().Done()
	}
}

// paced answers an event stream: the events one by one, each after its gap,
// then (unless it ends the stream itself) holds the response open.
func paced(gap time.Duration, events ...string) func(http.ResponseWriter, *http.Request, []byte) {
	return func(w http.ResponseWriter, r *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		fl, _ := w.(http.Flusher)
		fl.Flush()
		for _, e := range events {
			select {
			case <-time.After(gap):
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, e)
			fl.Flush()
		}
		if len(events) > 0 && strings.Contains(events[len(events)-1], "event: done") {
			return
		}
		<-r.Context().Done()
	}
}

const (
	evOut  = "id: 1\nevent: stdout\ndata: {\"data\":\"a\"}\n\n"
	evDone = "event: done\ndata: {\"status\":\"disconnected\"}\n\n"
	evPty  = "event: data\ndata: {\"data\":\"$ \"}\n\n"
)

func (m *mockServer) holdAll() {
	m.on(execStreamKey, held("text/event-stream", evOut))
	m.on(connectKey, held("text/event-stream", evOut))
	m.on(ptyConnectKey, held("text/event-stream", evPty))
	m.on(fileStreamKey, held("application/octet-stream", "partial"))
}

// oneLong is a client whose pool for long-running calls has one connection:
// a stream that is not released makes the next long call fail fast with a
// *PoolTimeoutError.
func (m *mockServer) oneLong(t *testing.T, opts ...Option) *Client {
	t.Helper()
	all := append([]Option{WithLongPoolLimits(PoolLimits{MaxConns: 1}), WithPoolTimeout(300 * time.Millisecond), WithRetries(0)}, opts...)
	c := m.client(t, all...)
	t.Cleanup(c.Close)
	return c
}

// stream is what the tests need of every streamed answer the SDK hands out.
type stream struct {
	key   string
	next  func() bool // reads one event / some bytes; false = nothing came
	close func() error
	err   func() error
}

type opener struct {
	name string
	key  string
	open func(ctx context.Context, sb *Sandbox) (*stream, error)
}

func openers() []opener {
	fromExec := func(key string, st *ExecStream, err error) (*stream, error) {
		if err != nil {
			return nil, err
		}
		return &stream{key, func() bool { _, ok := st.Next(); return ok }, st.Close, st.Err}, nil
	}
	return []opener{
		{"ExecStream", execStreamKey, func(ctx context.Context, sb *Sandbox) (*stream, error) {
			st, err := sb.ExecStream(ctx, []string{"x"}, nil)
			return fromExec(execStreamKey, st, err)
		}},
		{"Commands Connect", connectKey, func(ctx context.Context, sb *Sandbox) (*stream, error) {
			st, err := sb.Commands.Attach("bg1", 0).Connect(ctx)
			return fromExec(connectKey, st, err)
		}},
		{"Commands ConnectFrom", connectKey, func(ctx context.Context, sb *Sandbox) (*stream, error) {
			st, err := sb.Commands.Attach("bg1", 0).ConnectFrom(ctx, 0)
			return fromExec(connectKey, st, err)
		}},
		{"Pty Connect", ptyConnectKey, func(ctx context.Context, sb *Sandbox) (*stream, error) {
			st, err := sb.Pty.Attach("pty1", 0).Connect(ctx)
			if err != nil {
				return nil, err
			}
			return &stream{ptyConnectKey, func() bool { _, ok := st.Next(); return ok }, st.Close, st.Err}, nil
		}},
		{"Files ReadStream", fileStreamKey, func(ctx context.Context, sb *Sandbox) (*stream, error) {
			rc, err := sb.Files.ReadStream(ctx, "/f", nil)
			if err != nil {
				return nil, err
			}
			var last error
			next := func() bool {
				n, err := rc.Read(make([]byte, 64))
				if err != nil && err != io.EOF {
					last = err
				}
				return n > 0
			}
			return &stream{fileStreamKey, next, rc.Close, func() error { return last }}, nil
		}},
		{"Pty ConnectWS", wsKey, func(ctx context.Context, sb *Sandbox) (*stream, error) {
			ws, err := sb.Pty.ConnectWS(ctx, &PtyOptions{Rows: 40})
			if err != nil {
				return nil, err
			}
			return &stream{wsKey, func() bool { _, ok := ws.Next(); return ok }, ws.Close, func() error { return nil }}, nil
		}},
	}
}

// released waits until the mock has seen the client leave n streams of key,
// and checks that the pool slot is free again: another long call goes through.
func released(t *testing.T, m *mockServer, c *Client, what, key string, n int) {
	t.Helper()
	waitFor(t, what+": the server sees the client close the response", func() bool { return m.ended(key) >= n })
	if _, err := c.Sandboxes.Ref("sbx-1").Exec(ctx, []string{"x"}, nil); err != nil {
		t.Fatalf("%s: the connection did not go back to the pool: %v", what, err)
	}
}

// settle waits for the goroutine count to come back to base.
func settle(t *testing.T, base int, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		n := runtime.NumGoroutine()
		if n <= base {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			buf = buf[:runtime.Stack(buf, true)]
			t.Fatalf("%s: %d goroutines, %d before — something was left behind:\n%s", what, n, base, buf)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// warm makes the client and the mock reach their steady state and returns
// the goroutine count to compare with afterwards.
func warm(t *testing.T, m *mockServer, c *Client) int {
	t.Helper()
	if _, err := c.Limits(ctx); err != nil {
		t.Fatal(err)
	}
	c.Close()
	m.srv.CloseClientConnections()
	time.Sleep(50 * time.Millisecond)
	return runtime.NumGoroutine()
}

func quiesce(m *mockServer, c *Client) {
	c.Close()
	m.srv.CloseClientConnections()
}

// ---------- 1. a stream ends when its consumer does ----------

func TestVersionIs031(t *testing.T) {
	m := newMock(t)
	if Version != "0.3.2" {
		t.Fatalf("Version = %q", Version)
	}
	if _, err := m.client(t).Limits(ctx); err != nil {
		t.Fatal(err)
	}
	if ua := m.last().Header.Get("User-Agent"); !strings.HasPrefix(ua, "sbbox-go-sdk/0.3.2 ") {
		t.Fatalf("user agent %q", ua)
	}
}

func TestCloseAfterTheFirstEventReleasesTheResponse(t *testing.T) {
	m := newMock(t)
	m.holdAll()
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	base := warm(t, m, c)
	for _, o := range openers() {
		st, err := o.open(ctx, sb)
		if err != nil {
			t.Fatalf("%s: %v", o.name, err)
		}
		if !st.next() {
			t.Fatalf("%s: no first event (%v)", o.name, st.err())
		}
		before := m.ended(o.key)
		if err := st.close(); err != nil {
			t.Fatalf("%s: Close: %v", o.name, err)
		}
		released(t, m, c, o.name, o.key, before+1)
		// Closing twice is harmless; after a close the stream yields nothing.
		if err := st.close(); err != nil {
			t.Fatalf("%s: a second Close must do nothing: %v", o.name, err)
		}
		if st.next() || st.next() {
			t.Fatalf("%s: a closed stream must yield nothing", o.name)
		}
		if err := st.err(); err != nil {
			t.Fatalf("%s: a stream its consumer closed has no error: %v", o.name, err)
		}
		if err := st.close(); err != nil {
			t.Fatalf("%s: a third Close: %v", o.name, err)
		}
	}
	quiesce(m, c)
	settle(t, base, "after closing every stream early")
}

func TestCloseWhileAReadIsWaiting(t *testing.T) {
	m := newMock(t)
	m.holdAll()
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	base := warm(t, m, c)
	for _, o := range openers() {
		st, err := o.open(ctx, sb)
		if err != nil {
			t.Fatalf("%s: %v", o.name, err)
		}
		if !st.next() {
			t.Fatalf("%s: no first event", o.name)
		}
		if o.key == wsKey { // the mock's terminal says two more things first
			st.next()
		}
		before := m.ended(o.key)
		got := make(chan bool, 1)
		go func() { got <- st.next() }() // waits: the server is holding the stream
		time.Sleep(50 * time.Millisecond)
		if err := st.close(); err != nil {
			t.Fatalf("%s: Close: %v", o.name, err)
		}
		select {
		case more := <-got:
			if more {
				t.Fatalf("%s: the waiting read must end with nothing", o.name)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: Close did not end the waiting read", o.name)
		}
		if err := st.err(); err != nil {
			t.Fatalf("%s: closed by its consumer, no error: %v", o.name, err)
		}
		released(t, m, c, o.name, o.key, before+1)
	}
	quiesce(m, c)
	settle(t, base, "after closing under a waiting read")
}

func TestCancellingTheContextReleasesTheResponseWithoutClose(t *testing.T) {
	m := newMock(t)
	m.holdAll()
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	base := warm(t, m, c)
	for _, o := range openers() {
		cctx, cancel := context.WithCancel(ctx)
		st, err := o.open(cctx, sb)
		if err != nil {
			cancel()
			t.Fatalf("%s: %v", o.name, err)
		}
		if !st.next() {
			cancel()
			t.Fatalf("%s: no first event", o.name)
		}
		before := m.ended(o.key)
		// The consumer walks away: no Close, no further read.
		cancel()
		released(t, m, c, o.name, o.key, before+1)
		if st.next() {
			// Bytes that had already arrived may still be read; the stream
			// must then end.
			for i := 0; i < 8 && st.next(); i++ {
			}
			if st.next() {
				t.Fatalf("%s: a cancelled stream must end", o.name)
			}
		}
		if err := st.close(); err != nil && o.key != wsKey {
			t.Fatalf("%s: Close after the context ended: %v", o.name, err)
		}
	}
	quiesce(m, c)
	settle(t, base, "after cancelling every stream")
}

func TestABudgetThatRunsOutReleasesAnAbandonedExecStream(t *testing.T) {
	m := newMock(t)
	m.holdAll()
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	st, err := sb.ExecStream(ctx, []string{"x"}, nil, WithRequestTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := st.Next(); !ok {
		t.Fatal("no first event")
	}
	// Abandoned: never read again, never closed. The stream's own budget ends it.
	released(t, m, c, "abandoned exec stream", execStreamKey, 1)
}

func panics(f func()) (v any) {
	defer func() { v = recover() }()
	f()
	return nil
}

func TestSDKDrivenLoopsCloseTheStreamHoweverTheyEnd(t *testing.T) {
	m := newMock(t)
	m.holdAll()
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	base := warm(t, m, c)

	// Exec with callbacks: a callback that panics.
	if v := panics(func() {
		_, _ = sb.Exec(ctx, []string{"x"}, &ExecOptions{OnStdout: func(string) { panic("consumer failed") }})
	}); v != "consumer failed" {
		t.Fatalf("the callback's panic must reach the caller: %v", v)
	}
	released(t, m, c, "Exec with a panicking callback", execStreamKey, 1)

	// Exec with callbacks: the context ends while it is streaming.
	cctx, cancel := context.WithCancel(ctx)
	seen := make(chan struct{}, 1)
	errc := make(chan error, 1)
	go func() {
		_, err := sb.Exec(cctx, []string{"x"}, &ExecOptions{OnStdout: func(string) { seen <- struct{}{} }})
		errc <- err
	}()
	<-seen
	cancel()
	if err := recvErr(t, errc); !IsResultUnknown(err) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Exec under a cancelled context: %v", err)
	}
	released(t, m, c, "Exec with callbacks, cancelled", execStreamKey, 2)

	// Result: a callback that panics.
	cmd := sb.Commands.Attach("bg1", 0)
	if v := panics(func() {
		_, _ = cmd.Result(ctx, &ResultOptions{OnStdout: func(string) { panic("consumer failed") }})
	}); v != "consumer failed" {
		t.Fatalf("the callback's panic must reach the caller: %v", v)
	}
	released(t, m, c, "Result with a panicking callback", connectKey, 1)

	// Result: the context ends while it follows the stream.
	cctx, cancel = context.WithCancel(ctx)
	go func() {
		_, err := cmd.Result(cctx, &ResultOptions{OnStdout: func(string) { seen <- struct{}{} }})
		errc <- err
	}()
	<-seen
	cancel()
	if err := recvErr(t, errc); !IsTransport(err) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Result under a cancelled context: %v", err)
	}
	released(t, m, c, "Result, cancelled", connectKey, 2)
	if n := m.count("POST", "/sandboxes/sbx-1/commands/bg1/wait"); n != 0 {
		t.Fatalf("a broken stream is not followed by a wait: %d", n)
	}

	// Download: the destination fails.
	if _, err := sb.Files.Download(ctx, "/f", failingWriter{}, nil); err == nil || IsTransport(err) {
		t.Fatalf("Download into a failing writer: %v", err)
	}
	released(t, m, c, "Download into a failing writer", fileStreamKey, 1)

	quiesce(m, c)
	settle(t, base, "after the SDK-driven loops")
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestAStreamReadToItsEndNeedsNoClose(t *testing.T) {
	m := newMock(t) // the built-in routes end their streams
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	m.files["/f"] = []byte("abc")
	base := warm(t, m, c)
	for _, o := range openers() {
		if o.key == wsKey {
			continue // the mock's terminal only ends when it is told to
		}
		for i := 0; i < 3; i++ { // more streams than the pool has connections
			st, err := o.open(ctx, sb)
			if err != nil {
				t.Fatalf("%s #%d: %v", o.name, i, err)
			}
			for st.next() {
			}
			if err := st.err(); err != nil {
				t.Fatalf("%s: %v", o.name, err)
			}
		}
	}
	quiesce(m, c)
	settle(t, base, "after reading every stream to its end")
}

// ---------- 2. a silence bound on command and PTY streams ----------

func isSilence(err error) bool {
	return IsTransport(err) && errors.Is(err, context.DeadlineExceeded) && !IsResultUnknown(err) &&
		strings.Contains(err.Error(), "silent")
}

func TestSilenceBoundFiresAfterTheGap(t *testing.T) {
	m := newMock(t)
	m.holdAll() // one event, then silence
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	base := warm(t, m, c)
	const bound = 300 * time.Millisecond

	cmd := sb.Commands.Attach("bg1", 0)
	for name, open := range map[string]func() (*ExecStream, error){
		"Connect":     func() (*ExecStream, error) { return cmd.Connect(ctx, WithRequestTimeout(bound)) },
		"ConnectFrom": func() (*ExecStream, error) { return cmd.ConnectFrom(ctx, 3, WithRequestTimeout(bound)) },
	} {
		before := m.ended(connectKey)
		st, err := open()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if ev, ok := st.Next(); !ok || ev.Data != "a" {
			t.Fatalf("%s: first event: %+v %v", name, ev, ok)
		}
		start := time.Now()
		if _, ok := st.Next(); ok {
			t.Fatalf("%s: nothing more was sent", name)
		}
		if took := time.Since(start); took < bound-50*time.Millisecond || took > 5*time.Second {
			t.Fatalf("%s: gave up after %s, bound %s", name, took, bound)
		}
		if err := st.Err(); !isSilence(err) {
			t.Fatalf("%s: want a *TransportError wrapping context.DeadlineExceeded, got %v", name, err)
		}
		// No Close: the expiry closed the response.
		released(t, m, c, name, connectKey, before+1)
		if m.last().Query != "" && name == "Connect" {
			t.Fatalf("the bound is never sent: %q", m.last().Query)
		}
	}

	// PTY connect.
	ps, err := sb.Pty.Attach("pty1", 0).Connect(ctx, WithRequestTimeout(bound))
	if err != nil {
		t.Fatal(err)
	}
	if ev, ok := ps.Next(); !ok || ev.Data != "$ " {
		t.Fatalf("pty first event: %+v", ev)
	}
	if _, ok := ps.Next(); ok || !isSilence(ps.Err()) {
		t.Fatalf("pty: %v", ps.Err())
	}
	released(t, m, c, "Pty Connect", ptyConnectKey, 1)

	// Result: the same error, and no wait for an exit status after it.
	before := m.ended(connectKey)
	start := time.Now()
	_, err = cmd.Result(ctx, nil, WithRequestTimeout(bound))
	if !isSilence(err) || time.Since(start) > 5*time.Second {
		t.Fatalf("Result: %v after %s", err, time.Since(start))
	}
	if strings.Count(err.Error(), "transport:") != 1 {
		t.Fatalf("the error is not wrapped twice: %v", err)
	}
	released(t, m, c, "Result", connectKey, before+1)
	if n := m.count("POST", "/sandboxes/sbx-1/commands/bg1/wait"); n != 0 {
		t.Fatalf("Result must not go on to wait: %d", n)
	}
	for _, r := range m.wire() {
		if strings.Contains(strings.ToLower(r), "timeout") {
			t.Fatalf("the bound must not reach the server: %s", r)
		}
	}
	quiesce(m, c)
	settle(t, base, "after the silence bound fired")
}

func TestSilenceBoundCoversTheWaitForTheHeaders(t *testing.T) {
	m := newMock(t)
	mute := func(_ http.ResponseWriter, r *http.Request, _ []byte) { <-r.Context().Done() }
	m.on(connectKey, mute)
	m.on(ptyConnectKey, mute)
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	const bound = 300 * time.Millisecond
	start := time.Now()
	st, err := sb.Commands.Attach("bg1", 0).Connect(ctx, WithRequestTimeout(bound))
	if st != nil || !isSilence(err) {
		t.Fatalf("Connect: want the silence error, got %v", err)
	}
	if took := time.Since(start); took < bound-50*time.Millisecond || took > 5*time.Second {
		t.Fatalf("gave up after %s, bound %s", took, bound)
	}
	released(t, m, c, "Connect, no headers", connectKey, 1)
	if _, err := sb.Pty.Attach("pty1", 0).Connect(ctx, WithRequestTimeout(bound)); !isSilence(err) {
		t.Fatalf("Pty Connect: %v", err)
	}
	released(t, m, c, "Pty Connect, no headers", ptyConnectKey, 1)
	if _, err := sb.Commands.Attach("bg1", 0).Result(ctx, nil, WithRequestTimeout(bound)); !isSilence(err) {
		t.Fatalf("Result: %v", err)
	}
	if n := m.count("GET", "/sandboxes/sbx-1/commands/bg1/connect"); n != 2 {
		t.Fatalf("a silent connect is not retried: %d requests", n)
	}
}

func TestSilenceBoundResetsOnEveryByte(t *testing.T) {
	m := newMock(t)
	const bound = 400 * time.Millisecond
	const gap = 120 * time.Millisecond
	out := func(i int) string { return fmt.Sprintf("id: %d\nevent: stdout\ndata: {\"data\":\"%d\"}\n\n", i, i) }
	// Six gaps, each shorter than the bound, together much longer than it.
	alive := paced(gap, out(1), out(2), out(3), out(4), out(5), evDone)
	m.on(connectKey, alive)
	m.on(ptyConnectKey, paced(gap, evPty, evPty, evPty, evPty, evPty, "event: exit\ndata: {\"exitCode\":0}\n\n"))
	c := m.oneLong(t)
	sb := c.Sandboxes.Ref("sbx-1")
	cmd := sb.Commands.Attach("bg1", 0)

	start := time.Now()
	st, err := cmd.Connect(ctx, WithRequestTimeout(bound))
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for ev, ok := st.Next(); ok; ev, ok = st.Next() {
		kinds = append(kinds, ev.Kind)
	}
	if st.Err() != nil || fmt.Sprint(kinds) != "[stdout stdout stdout stdout stdout done]" {
		t.Fatalf("a stream that keeps delivering must not time out: %v %v", kinds, st.Err())
	}
	if took := time.Since(start); took < bound+100*time.Millisecond {
		t.Fatalf("the stream lasted %s: not longer than the bound, the test proves nothing", took)
	}

	res, err := cmd.Result(ctx, nil, WithRequestTimeout(bound))
	if err != nil || res.ExitCode != 7 || !strings.HasSuffix(res.Stdout, "12345") {
		t.Fatalf("Result over a slow stream: %v %+v", err, res)
	}

	ps, err := sb.Pty.Attach("pty1", 0).Connect(ctx, WithRequestTimeout(bound))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ok := ps.Next(); ok; _, ok = ps.Next() {
		n++
	}
	if ps.Err() != nil || n != 6 {
		t.Fatalf("pty: %d events, %v", n, ps.Err())
	}
}

func TestSilenceBoundDoesNotCountTheConsumersOwnTime(t *testing.T) {
	m := newMock(t)
	out := func(i int) string { return fmt.Sprintf("id: %d\nevent: stdout\ndata: {\"data\":\"%d\"}\n\n", i, i) }
	m.on(connectKey, paced(time.Millisecond, out(1), out(2), out(3), evDone))
	sb := m.oneLong(t).Sandboxes.Ref("sbx-1")
	const bound = 150 * time.Millisecond
	st, err := sb.Commands.Attach("bg1", 0).Connect(ctx, WithRequestTimeout(bound))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	n := 0
	for _, ok := st.Next(); ok; _, ok = st.Next() {
		n++
		time.Sleep(2 * bound) // a slow consumer; the bytes are there
	}
	if st.Err() != nil || n != 4 {
		t.Fatalf("a slow consumer is not a silent stream: %d events, %v", n, st.Err())
	}
}

func TestWithoutABoundAStreamWaitsAsBefore(t *testing.T) {
	m := newMock(t)
	const gap = 700 * time.Millisecond
	m.on(connectKey, paced(gap, evOut, evDone))
	m.on(ptyConnectKey, paced(gap, evPty, "event: exit\ndata: {\"exitCode\":0}\n\n"))
	b := &budgets{}
	sb := m.oneLong(t, WithRequestHook(b.hook), WithTimeout(100*time.Millisecond)).Sandboxes.Ref("sbx-1")
	cmd := sb.Commands.Attach("bg1", 0)
	st, err := cmd.Connect(ctx)
	if err != nil || b.last() != 0 {
		t.Fatalf("Connect has no deadline of its own: %v, %s", err, b.last())
	}
	if err := drain(st, nil); err != nil {
		t.Fatalf("no bound, no timeout: %v", err)
	}
	// A bound is not a deadline on the request either.
	st, err = cmd.Connect(ctx, WithRequestTimeout(5*time.Second))
	if err != nil || b.last() != 0 {
		t.Fatalf("the silence bound must not be a context deadline: %v, %s", err, b.last())
	}
	if err := drain(st, nil); err != nil {
		t.Fatal(err)
	}
	if res, err := cmd.Result(ctx, nil); err != nil || res.ExitCode != 7 {
		t.Fatalf("Result: %v", err)
	}
	ps, err := sb.Pty.Attach("pty1", 0).Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, ok := ps.Next(); ok; _, ok = ps.Next() {
	}
	if ps.Err() != nil {
		t.Fatalf("pty: %v", ps.Err())
	}
	// The other options mean nothing on a stream and change nothing.
	st, err = cmd.Connect(ctx, WithExtraQuery(map[string]any{"x": 1}), WithExtraBody(map[string]any{"y": 1}), WithLifetime(3))
	if err != nil || m.last().Query != "" || len(m.last().Body) != 0 {
		t.Fatalf("connect with other options: %v ?%s %q", err, m.last().Query, m.last().Body)
	}
	st.Close()
}

func TestExecStreamKeepsItsWholeStreamBudget(t *testing.T) {
	m := newMock(t)
	out := func(i int) string { return fmt.Sprintf("event: stdout\ndata: {\"data\":\"%d\"}\n\n", i) }
	m.on(execStreamKey, paced(60*time.Millisecond, out(1), out(2), out(3), out(4), out(5), out(6), out(7), out(8), out(9), out(10), out(11), out(12)))
	sb := m.oneLong(t).Sandboxes.Ref("sbx-1")
	// On sse/exec WithRequestTimeout is the budget of the whole stream, as in
	// 0.3.0: it ends a stream that is still delivering.
	st, err := sb.ExecStream(ctx, []string{"x"}, nil, WithRequestTimeout(300*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ok := st.Next(); ok; _, ok = st.Next() {
		n++
	}
	if n == 0 || n >= 12 || !IsResultUnknown(st.Err()) || !errors.Is(st.Err(), context.DeadlineExceeded) {
		t.Fatalf("exec stream: %d events, %v", n, st.Err())
	}
}

// ---------- 3. iterating a command stream does not keep its output ----------

func TestIteratingAConnectStreamKeepsNothingOnTheHandle(t *testing.T) {
	m := newMock(t)
	sb := m.client(t).Sandboxes.Ref("sbx-1")
	cmd := sb.Commands.Attach("bg1", 0)
	for name, open := range map[string]func() (*ExecStream, error){
		"Connect":     func() (*ExecStream, error) { return cmd.Connect(ctx) },
		"ConnectFrom": func() (*ExecStream, error) { return cmd.ConnectFrom(ctx, 0) },
	} {
		st, err := open()
		if err != nil {
			t.Fatal(err)
		}
		var got string
		for ev, ok := st.Next(); ok; ev, ok = st.Next() {
			if ev.Kind == "stdout" || ev.Kind == "stderr" {
				got += ev.Data
			}
		}
		if got != "bg outwarn" {
			t.Fatalf("%s: the consumer gets every chunk: %q", name, got)
		}
		if cmd.Stdout() != "" || cmd.Stderr() != "" {
			t.Fatalf("%s must keep nothing on the handle: %q %q", name, cmd.Stdout(), cmd.Stderr())
		}
	}
	// Result is the call that collects: in its answer, and on the handle.
	var seen string
	res, err := cmd.Result(ctx, &ResultOptions{OnStdout: func(s string) { seen += s }})
	if err != nil || res.Stdout != "bg out" || res.Stderr != "warn" || res.ExitCode != 7 || seen != "bg out" {
		t.Fatalf("Result: %v %+v, callback saw %q", err, res, seen)
	}
	if cmd.Stdout() != "bg out" || cmd.Stderr() != "warn" {
		t.Fatalf("the handle holds what Result collected: %q %q", cmd.Stdout(), cmd.Stderr())
	}
	// Each Result returns what it read itself: nothing piles up over calls.
	if res, err = cmd.Result(ctx, nil); err != nil || res.Stdout != "bg out" || cmd.Stdout() != "bg out" {
		t.Fatalf("a second Result: %v %+v, handle %q", err, res, cmd.Stdout())
	}
	// A later Connect does not touch what Result left.
	if err := drain(cmd.Connect(ctx)); err != nil || cmd.Stdout() != "bg out" {
		t.Fatalf("Connect after Result: %v %q", err, cmd.Stdout())
	}
	// No stream to follow (404), an exit status all the same: nothing collected.
	m.on(connectKey, func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		writeJSON(w, 404, map[string]any{"detail": "command not found"})
	})
	if res, err = cmd.Result(ctx, nil); err != nil || res.Stdout != "" || res.ExitCode != 7 || cmd.Stdout() != "" {
		t.Fatalf("Result without a stream: %v %+v, handle %q", err, res, cmd.Stdout())
	}
}

func TestALongStreamDoesNotGrowTheHandleOrTheStream(t *testing.T) {
	m := newMock(t)
	const events, size = 400, 32 << 10 // about 13 MB of output
	chunk := strings.Repeat("x", size)
	m.on(connectKey, func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		for i := 1; i <= events; i++ {
			fmt.Fprintf(w, "id: %d\nevent: stdout\ndata: {\"data\":\"%s\"}\n\n", i, chunk)
		}
		_, _ = io.WriteString(w, evDone)
	})
	cmd := m.client(t).Sandboxes.Ref("sbx-1").Commands.Attach("bg1", 0)
	st, err := cmd.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	total := 0
	for ev, ok := st.Next(); ok; ev, ok = st.Next() {
		if ev.Kind == "stdout" {
			total += len(ev.Data)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if st.Err() != nil || total != events*size {
		t.Fatalf("read %d bytes of %d: %v", total, events*size, st.Err())
	}
	if cmd.Stdout() != "" || cmd.Stderr() != "" {
		t.Fatalf("the handle grew by %d bytes", len(cmd.Stdout())+len(cmd.Stderr()))
	}
	// The stream object and the handle are both still reachable here: had
	// either kept the output, the live heap would be about 13 MB larger.
	if grew := int64(after.HeapAlloc) - int64(before.HeapAlloc); grew > 4<<20 {
		t.Fatalf("the live heap grew by %d bytes while reading %d: something keeps the output", grew, total)
	}
	runtime.KeepAlive(st)
	runtime.KeepAlive(cmd)
}

func TestResultBoundsItsWaitWithTheSameDuration(t *testing.T) {
	m := newMock(t)
	b := &budgets{}
	c := m.oneLong(t, WithRequestHook(b.hook))
	cmd := c.Sandboxes.Ref("sbx-1").Commands.Attach("bg1", 0)
	// Without the option the wait has no deadline, as before.
	if res, err := cmd.Result(ctx, nil); err != nil || res.ExitCode != 7 || b.last() != 0 {
		t.Fatalf("Result: %v, the wait's budget %s", err, b.last())
	}
	if _, err := cmd.Wait(ctx); err != nil || b.last() != 0 {
		t.Fatalf("Wait itself has no deadline: %v %s", err, b.last())
	}
	// With it, the wait request gets that budget.
	if res, err := cmd.Result(ctx, nil, WithRequestTimeout(40*time.Second)); err != nil || res.ExitCode != 7 {
		t.Fatalf("Result: %v", err)
	}
	if m.last().Path != "/sandboxes/sbx-1/commands/bg1/wait" || !near(b.last(), 40*time.Second) {
		t.Fatalf("the wait of Result must have the same bound: %s on %s", b.last(), m.last().Path)
	}
	// A wait that does not answer in time: the plain transport timeout.
	m.on("POST /sandboxes/sbx-1/commands/bg1/wait", func(_ http.ResponseWriter, r *http.Request, _ []byte) { <-r.Context().Done() })
	start := time.Now()
	_, err := cmd.Result(ctx, nil, WithRequestTimeout(300*time.Millisecond))
	if !IsTransport(err) || IsResultUnknown(err) || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 5*time.Second {
		t.Fatalf("a wait that hangs: %v after %s", err, time.Since(start))
	}
	// The output the stream gave is still what the handle holds.
	if cmd.Stdout() != "bg out" || cmd.Stderr() != "warn" {
		t.Fatalf("handle after a failed wait: %q %q", cmd.Stdout(), cmd.Stderr())
	}
	released(t, m, c, "Result whose wait timed out", "POST /sandboxes/sbx-1/commands/bg1/wait", 1)
}

func TestAResultThatFailsPartWayLeavesWhatItCollected(t *testing.T) {
	m := newMock(t)
	cmd := m.oneLong(t).Sandboxes.Ref("sbx-1").Commands.Attach("bg1", 0)
	if res, err := cmd.Result(ctx, nil); err != nil || res.Stdout != "bg out" {
		t.Fatalf("Result: %v", err)
	}
	m.on(connectKey, held("text/event-stream", evOut)) // one chunk ("a"), then silence
	_, err := cmd.Result(ctx, nil, WithRequestTimeout(250*time.Millisecond))
	if !isSilence(err) {
		t.Fatalf("want the silence error, got %v", err)
	}
	if cmd.Stdout() != "a" || cmd.Stderr() != "" {
		t.Fatalf("a Result that fails part-way replaces the handle's output with what it collected: %q %q", cmd.Stdout(), cmd.Stderr())
	}
}
