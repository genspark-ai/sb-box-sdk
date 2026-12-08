package sbbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// ---------- helpers ----------

// budgets records, through the request hook, how long each request may take:
// the time left on its context (0 = no deadline).
type budgets struct {
	mu   sync.Mutex
	left []time.Duration
}

func (b *budgets) hook(req *http.Request) error {
	left := time.Duration(0)
	if dl, ok := req.Context().Deadline(); ok {
		left = time.Until(dl)
	}
	b.mu.Lock()
	b.left = append(b.left, left)
	b.mu.Unlock()
	return nil
}

func (b *budgets) last() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.left[len(b.left)-1]
}

// near reports whether got is the budget want, less the little time the test
// took to get there.
func near(got, want time.Duration) bool {
	if want == 0 {
		return got == 0
	}
	slack := 5 * time.Second
	if want <= slack {
		slack = want / 2
	}
	return got > want-slack && got <= want
}

// dials records the timeout of the dialer of every connection a client opens.
type dials struct {
	mu       sync.Mutex
	timeouts []time.Duration
}

func watchDials(c *Client) *dials {
	d := &dials{}
	c.onDial = func(nd *net.Dialer) {
		d.mu.Lock()
		d.timeouts = append(d.timeouts, nd.Timeout)
		d.mu.Unlock()
	}
	return d
}

func (d *dials) seen() []time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]time.Duration(nil), d.timeouts...)
}

func (m *mockServer) req(i int) recordedReq {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reqs[i]
}

func (m *mockServer) total() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.reqs)
}

func sameJSON(t *testing.T, got []byte, want string) bool {
	t.Helper()
	var a, b any
	if err := json.Unmarshal(got, &a); err != nil {
		t.Fatalf("not JSON: %q", got)
	}
	if err := json.Unmarshal([]byte(want), &b); err != nil {
		t.Fatalf("bad expectation: %q", want)
	}
	return reflect.DeepEqual(a, b)
}

func hasWire(wire []string, want string) bool {
	for _, w := range wire {
		if w == want {
			return true
		}
	}
	return false
}

func drain(st *ExecStream, err error) error {
	if err != nil {
		return err
	}
	for _, ok := st.Next(); ok; _, ok = st.Next() {
	}
	_ = st.Close()
	return st.Err()
}

// ---------- 1. handles by id, no request ----------

func TestVersionIs030(t *testing.T) {
	m := newMock(t)
	if !strings.HasPrefix(Version, "0.3.") {
		t.Fatalf("Version = %q", Version)
	}
	if _, err := m.client(t).Limits(ctx); err != nil {
		t.Fatal(err)
	}
	if ua := m.last().Header.Get("User-Agent"); !strings.HasPrefix(ua, "sbbox-go-sdk/"+Version+" ") {
		t.Fatalf("user agent %q", ua)
	}
}

func TestRefSendsNoRequestAndHasOnlyTheID(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	sb := c.Sandboxes.Ref("sbx-1")
	if m.total() != 0 {
		t.Fatalf("Ref sent %v", m.wire())
	}
	fetched, err := c.Sandboxes.Get(ctx, "sbx-1")
	if err != nil || reflect.TypeOf(sb) != reflect.TypeOf(fetched) {
		t.Fatalf("Ref and Get must return the same type: %T / %T (%v)", sb, fetched, err)
	}
	m.reset()
	if sb.ID != "sbx-1" || sb.State != "" {
		t.Fatalf("id %q state %q", sb.ID, sb.State)
	}
	if !reflect.DeepEqual(sb.SandboxInfo, SandboxInfo{ID: "sbx-1"}) {
		t.Fatalf("an unfetched handle holds the id only: %+v", sb.SandboxInfo)
	}
	if len(sb.Versions) != 0 || len(sb.Metadata) != 0 || sb.PortURL(80) != "" {
		t.Fatalf("record fields must be absent: %+v", sb.SandboxInfo)
	}
	if sb.Commands == nil || sb.Files == nil || sb.Pty == nil {
		t.Fatal("the handle is not wired")
	}
	if m.total() != 0 {
		t.Fatalf("reading the handle sent %v", m.wire())
	}
}

func TestRefHandleRunsTheWholeSurfaceWithoutAGet(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	sb := c.Sandboxes.Ref("sbx-1")
	fail := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	res, err := sb.Exec(ctx, []string{"echo", "hi"}, nil)
	fail("exec", err)
	if !strings.Contains(res.Stdout, "echo hi") {
		t.Fatalf("exec: %+v", res)
	}
	fail("exec stream", drain(sb.ExecStream(ctx, []string{"x"}, nil)))
	res, err = sb.Exec(ctx, []string{"x"}, &ExecOptions{OnStdout: func(string) {}})
	fail("exec with callbacks", err)
	if res.ExitCode != 3 {
		t.Fatalf("exec with callbacks: %+v", res)
	}
	_, err = sb.RunCode(ctx, "1+1", nil)
	fail("run code", err)
	n, err := sb.Files.Write(ctx, "/f", []byte("abc"), "")
	fail("write", err)
	if n != 3 {
		t.Fatalf("written %d", n)
	}
	b, err := sb.Files.Read(ctx, "/f", "")
	fail("read", err)
	if string(b) != "abc" {
		t.Fatalf("read %q", b)
	}
	rc, err := sb.Files.ReadStream(ctx, "/f", nil)
	fail("read stream", err)
	rc.Close()
	_, err = sb.Files.Download(ctx, "/f", filepath.Join(t.TempDir(), "f"), nil)
	fail("download", err)
	_, err = sb.Files.WriteMany(ctx, []FileWrite{{Path: "/g", Data: "1"}}, nil)
	fail("write many", err)
	_, err = sb.Files.List(ctx, "/", "")
	fail("list", err)
	bg, err := sb.Commands.Start(ctx, []string{"cat"}, nil)
	fail("start", err)
	if bg.ExecID != "bg1" {
		t.Fatalf("start: %+v", bg.ExecID)
	}
	_, err = sb.Commands.List(ctx)
	fail("commands list", err)
	fail("commands kill", sb.Commands.Kill(ctx, 4242, 0))
	fail("send stdin", sb.Commands.SendStdin(ctx, 4242, "x"))
	_, err = sb.Pty.Open(ctx, nil)
	fail("pty open", err)
	fail("set timeout", sb.SetTimeout(ctx, 60))
	_, err = sb.Metrics(ctx, 0, 0)
	fail("metrics", err)
	_, err = sb.MetricsPage(ctx, 0, 0)
	fail("metrics page", err)
	_, err = c.Sandboxes.Grant(ctx, sb.ID, "bob", nil)
	fail("grant", err)
	fail("kill", sb.Kill(ctx))
	wire := m.wire()
	if hasWire(wire, "GET /sandboxes/sbx-1") {
		t.Fatalf("a ref handle must not fetch the record: %v", wire)
	}
	if wire[0] != "POST /sandboxes/sbx-1/exec" {
		t.Fatalf("the first request must be the first call: %v", wire)
	}
	if sb.State != "" {
		t.Fatalf("nothing filled the record in, yet State = %q", sb.State)
	}
}

func TestRefHandleFillsInFromRefreshAndLifecycleAnswers(t *testing.T) {
	m := newMock(t)
	m.clone, m.migrate = 0, 0
	c := m.client(t)
	sb := c.Sandboxes.Ref("sbx-1")
	if err := sb.Resume(ctx, 0); err != nil || sb.State != "running" || sb.TemplateID != "tpl-base" {
		t.Fatalf("resume: %v %+v", err, sb.SandboxInfo)
	}
	if w := m.wire(); len(w) != 1 || w[0] != "POST /sandboxes/sbx-1/resume" {
		t.Fatalf("resume on a ref handle: %v", w)
	}
	sb2 := c.Sandboxes.Ref("sbx-1")
	if err := sb2.Refresh(ctx); err != nil || sb2.Region != "westus2" || !strings.HasPrefix(sb2.PortURL(80), "https://80-") {
		t.Fatalf("refresh: %v %+v", err, sb2.SandboxInfo)
	}
	m.reset()
	sb3 := c.Sandboxes.Ref("sbx-1")
	if err := sb3.Freeze(ctx, true); err != nil || sb3.State != "frozen" || sb3.Region != "westus2" {
		t.Fatalf("freeze: %v %+v", err, sb3.SandboxInfo)
	}
	sb4 := c.Sandboxes.Ref("sbx-1")
	if up, err := sb4.GrowDisk(ctx, 40, nil); err != nil || !up.Done() || sb4.DiskSizeGB != 40 {
		t.Fatalf("grow disk: %v %+v", err, sb4.SandboxInfo)
	}
	if cl, err := sb4.Clone(ctx, 0, nil); err != nil || cl.ID != "sbx-clone" {
		t.Fatalf("clone: %v", err)
	}
	sb5 := c.Sandboxes.Ref("sbx-1")
	if err := sb5.Reset(ctx); err != nil || sb5.State != "running" {
		t.Fatalf("reset: %v", err)
	}
	sb6 := c.Sandboxes.Ref("sbx-1")
	if err := sb6.Rollback(ctx, 0); err != nil || sb6.TemplateID != "tpl-base" {
		t.Fatalf("rollback: %v", err)
	}
	sb7 := c.Sandboxes.Ref("sbx-1")
	if mg, err := sb7.Migrate(ctx, MigrateOptions{TemplateID: "tpl-new"}); err != nil || len(mg.Changed) != 2 || sb7.CPUCount != 4 {
		t.Fatalf("migrate: %v %+v", err, sb7.SandboxInfo)
	}
	if w := m.wire(); hasWire(w, "GET /sandboxes/sbx-1") {
		t.Fatalf("lifecycle calls must not fetch the record: %v", w)
	}
}

func TestRefToAKilledSandboxFailsOnFirstUse(t *testing.T) {
	m := newMock(t)
	sb := m.client(t).Sandboxes.Ref("sbx-gone")
	if m.total() != 0 {
		t.Fatal("the id must not be checked")
	}
	if _, err := sb.Exec(ctx, []string{"x"}, nil); !IsNotFound(err) {
		t.Fatalf("want *NotFoundError, got %v", err)
	}
	if w := m.wire(); len(w) != 1 || w[0] != "POST /sandboxes/sbx-gone/exec" {
		t.Fatalf("wire: %v", w)
	}
}

func TestEmptyIDsAreRefusedClientSide(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	for _, id := range []string{"", "   "} {
		sb := c.Sandboxes.Ref(id)
		calls := map[string]func() error{
			"exec":    func() error { _, err := sb.Exec(ctx, []string{"x"}, nil); return err },
			"stream":  func() error { _, err := sb.ExecStream(ctx, []string{"x"}, nil); return err },
			"refresh": func() error { return sb.Refresh(ctx) },
			"kill":    func() error { return sb.Kill(ctx) },
			"resume":  func() error { return sb.Resume(ctx, 0) },
			"freeze":  func() error { return sb.Freeze(ctx, true) },
			"read":    func() error { _, err := sb.Files.Read(ctx, "/f", ""); return err },
			"write":   func() error { _, err := sb.Files.Write(ctx, "/f", "x", ""); return err },
			"ws":      func() error { _, err := sb.Pty.ConnectWS(ctx, nil); return err },
			"by id":   func() error { _, err := c.Sandboxes.Get(ctx, id); return err },
		}
		for name, call := range calls {
			if err := call(); err == nil || !strings.Contains(err.Error(), "empty id") {
				t.Fatalf("%s with id %q: %v", name, id, err)
			}
		}
	}
	sb := c.Sandboxes.Ref("sbx-1")
	cmd := sb.Commands.Attach("", 0)
	pty := sb.Pty.Attach(" ", 0)
	calls := map[string]func() error{
		"input":      func() error { _, err := cmd.Input(ctx, "x"); return err },
		"close":      func() error { return cmd.Close(ctx) },
		"wait":       func() error { _, err := cmd.Wait(ctx); return err },
		"connect":    func() error { _, err := cmd.Connect(ctx); return err },
		"result":     func() error { _, err := cmd.Result(ctx, nil); return err },
		"kill":       func() error { return cmd.Kill(ctx, 0) },
		"pty input":  func() error { return pty.Input(ctx, []byte("x")) },
		"pty resize": func() error { return pty.Resize(ctx, 1, 2) },
		"pty kill":   func() error { return pty.Kill(ctx) },
		"pty conn":   func() error { _, err := pty.Connect(ctx); return err },
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Fatalf("%s on a handle without an exec id must fail", name)
		}
	}
	if m.total() != 0 {
		t.Fatalf("an empty id must send nothing: %v", m.wire())
	}
}

func TestCommandAttachNeedsNoRequest(t *testing.T) {
	m := newMock(t)
	sb := m.client(t).Sandboxes.Ref("sbx-1")
	cmd := sb.Commands.Attach("bg1", 4242)
	if m.total() != 0 || cmd.ExecID != "bg1" || cmd.PID != 4242 || cmd.Stdout() != "" || cmd.Stderr() != "" {
		t.Fatalf("attach: %v %+v", m.wire(), cmd.ExecID)
	}
	if n, err := cmd.Input(ctx, "hello"); err != nil || n != 5 {
		t.Fatalf("input: %v %d", err, n)
	}
	if err := cmd.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if code, err := cmd.Wait(ctx); err != nil || code != 7 {
		t.Fatalf("wait: %v %d", err, code)
	}
	if err := drain(cmd.ConnectFrom(ctx, 2)); err != nil || m.last().Query != "from_seq=2" {
		t.Fatalf("connect: %v %q", err, m.last().Query)
	}
	if err := cmd.Kill(ctx, 15); err != nil || !sameJSON(t, m.last().Body, `{"pid":4242,"signal":15}`) {
		t.Fatalf("kill: %v %s", err, m.last().Body)
	}
	want := []string{
		"POST /sandboxes/sbx-1/commands/bg1/input",
		"POST /sandboxes/sbx-1/commands/bg1/close",
		"POST /sandboxes/sbx-1/commands/bg1/wait",
		"GET /sandboxes/sbx-1/commands/bg1/connect",
		"POST /sandboxes/sbx-1/commands/kill",
	}
	if got := m.wire(); !reflect.DeepEqual(got, want) {
		t.Fatalf("wire:\n%v\nwant\n%v", got, want)
	}
	res, err := sb.Commands.Attach("bg1", 0).Result(ctx, nil)
	if err != nil || res.Stdout != "bg out" || res.Stderr != "warn" || res.ExitCode != 7 {
		t.Fatalf("result: %v %+v", err, res)
	}
}

func TestCommandAttachWithoutAPidLooksItUpToKill(t *testing.T) {
	m := newMock(t)
	sb := m.client(t).Sandboxes.Ref("sbx-1")
	cmd := sb.Commands.Attach("bg1", 0)
	if cmd.PID != 0 || m.total() != 0 {
		t.Fatal("attach must not look anything up")
	}
	if err := cmd.Kill(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if got := m.wire(); !reflect.DeepEqual(got, []string{"GET /sandboxes/sbx-1/commands", "POST /sandboxes/sbx-1/commands/kill"}) {
		t.Fatalf("wire: %v", got)
	}
	if !sameJSON(t, m.last().Body, `{"pid":4242,"signal":9}`) || cmd.PID != 4242 {
		t.Fatalf("kill body %s, pid %d", m.last().Body, cmd.PID)
	}
	m.reset()
	if err := cmd.Kill(ctx, 0); err != nil { // remembered: no second lookup
		t.Fatal(err)
	}
	if got := m.wire(); !reflect.DeepEqual(got, []string{"POST /sandboxes/sbx-1/commands/kill"}) {
		t.Fatalf("second kill: %v", got)
	}
	m.reset()
	unknown := sb.Commands.Attach("nope", 0)
	err := unknown.Kill(ctx, 0)
	var nf *NotFoundError
	if !errors.As(err, &nf) || Status(err) != 404 || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("want a client-side *NotFoundError, got %v", err)
	}
	if len(nf.Header) != 0 || nf.Body != "" {
		t.Fatalf("an error the SDK made carries no response: %v %q", nf.Header, nf.Body)
	}
	if got := m.wire(); !reflect.DeepEqual(got, []string{"GET /sandboxes/sbx-1/commands"}) {
		t.Fatalf("nothing may be signalled: %v", got)
	}
	if unknown.PID != 0 {
		t.Fatal("no pid to remember")
	}
}

func TestPtyAttachNeedsNoRequest(t *testing.T) {
	m := newMock(t)
	sb := m.client(t).Sandboxes.Ref("sbx-1")
	p := sb.Pty.Attach("pty1", 0)
	if m.total() != 0 || p.ExecID != "pty1" || p.PID != 0 {
		t.Fatalf("attach: %v", m.wire())
	}
	if err := p.Input(ctx, []byte("ls\n")); err != nil {
		t.Fatal(err)
	}
	if err := p.Resize(ctx, 40, 120); err != nil || !sameJSON(t, m.last().Body, `{"rows":40,"cols":120}`) {
		t.Fatalf("resize: %v", err)
	}
	st, err := p.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for ev, ok := st.Next(); ok; ev, ok = st.Next() {
		if ev.Exit {
			kinds = append(kinds, "exit")
		} else {
			kinds = append(kinds, "data")
		}
	}
	if fmt.Sprint(kinds) != "[data exit]" {
		t.Fatalf("events: %v", kinds)
	}
	if err := p.Kill(ctx); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"POST /sandboxes/sbx-1/pty/pty1/input",
		"POST /sandboxes/sbx-1/pty/pty1/resize",
		"GET /sandboxes/sbx-1/pty/pty1/connect",
		"POST /sandboxes/sbx-1/pty/pty1/kill",
	}
	if got := m.wire(); !reflect.DeepEqual(got, want) {
		t.Fatalf("wire: %v", got)
	}
	if sb.Pty.Attach("pty1", 99).PID != 99 {
		t.Fatal("pid not kept")
	}
}

// ---------- 2. budgets ----------

func TestEveryListedCallTakesARequestTimeout(t *testing.T) {
	m := newMock(t)
	b := &budgets{}
	c := m.client(t, WithRequestHook(b.hook))
	sb := c.Sandboxes.Ref("sbx-1")
	const boot = 120 * time.Second
	type budgetCase struct {
		name string
		def  time.Duration
		call func(ctx context.Context, o ...CallOption) error
	}
	cases := []budgetCase{
		{"create", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Create(ctx, CreateOptions{}, o...)
			return err
		}},
		{"freeze by id", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Freeze(ctx, "sbx-1", false, o...)
			return err
		}},
		{"freeze", boot, func(ctx context.Context, o ...CallOption) error { return sb.Freeze(ctx, false, o...) }},
		{"resume by id", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Resume(ctx, "sbx-1", 0, o...)
			return err
		}},
		{"resume", boot, func(ctx context.Context, o ...CallOption) error { return sb.Resume(ctx, 0, o...) }},
		{"rollback by id", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Rollback(ctx, "sbx-1", 0, 0, o...)
			return err
		}},
		{"rollback", boot, func(ctx context.Context, o ...CallOption) error { return sb.Rollback(ctx, 0, o...) }},
		{"clone by id", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Clone(ctx, "sbx-1", 0, nil, o...)
			return err
		}},
		{"clone", boot, func(ctx context.Context, o ...CallOption) error { _, err := sb.Clone(ctx, 0, nil, o...); return err }},
		{"reset by id", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Reset(ctx, "sbx-1", o...)
			return err
		}},
		{"reset", boot, func(ctx context.Context, o ...CallOption) error { return sb.Reset(ctx, o...) }},
		{"migrate by id", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Migrate(ctx, "sbx-1", MigrateOptions{TemplateID: "tpl-new"}, o...)
			return err
		}},
		{"migrate", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := sb.Migrate(ctx, MigrateOptions{TemplateID: "tpl-new"}, o...)
			return err
		}},
		{"grow disk by id", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.GrowDisk(ctx, "sbx-1", 40, nil, o...)
			return err
		}},
		{"grow disk", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := sb.GrowDisk(ctx, 40, nil, o...)
			return err
		}},
		{"templates build", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Templates.Build(ctx, TemplateBuildRequest{Image: "i"}, o...)
			return err
		}},
		{"exec", 90 * time.Second, func(ctx context.Context, o ...CallOption) error {
			_, err := sb.Exec(ctx, []string{"x"}, nil, o...)
			return err
		}},
		{"exec with callbacks", 90 * time.Second, func(ctx context.Context, o ...CallOption) error {
			_, err := sb.Exec(ctx, []string{"x"}, &ExecOptions{OnStdout: func(string) {}}, o...)
			return err
		}},
		{"exec stream", 90 * time.Second, func(ctx context.Context, o ...CallOption) error {
			return drain(sb.ExecStream(ctx, []string{"x"}, nil, o...))
		}},
		{"run code", 90 * time.Second, func(ctx context.Context, o ...CallOption) error {
			_, err := sb.RunCode(ctx, "1+1", nil, o...)
			return err
		}},
		{"commands start", boot, func(ctx context.Context, o ...CallOption) error {
			_, err := sb.Commands.Start(ctx, []string{"x"}, nil, o...)
			return err
		}},
		{"pty open", boot, func(ctx context.Context, o ...CallOption) error { _, err := sb.Pty.Open(ctx, nil, o...); return err }},
		// The client's own default (60 s), as in 0.2.
		{"set timeout", 60 * time.Second, func(ctx context.Context, o ...CallOption) error { return sb.SetTimeout(ctx, 30, o...) }},
		{"grant", 60 * time.Second, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Grant(ctx, "sbx-1", "bob", nil, o...)
			return err
		}},
		{"templates grant", 60 * time.Second, func(ctx context.Context, o ...CallOption) error {
			_, err := c.Templates.Grant(ctx, "tpl-1", "bob", nil, o...)
			return err
		}},
	}
	for _, tc := range cases {
		m.mu.Lock()
		m.clone, m.migrate = 0, 0
		m.mu.Unlock()
		if err := tc.call(ctx); err != nil || !near(b.last(), tc.def) {
			t.Fatalf("%s default: %v, budget %s, want %s", tc.name, err, b.last(), tc.def)
		}
		if err := tc.call(ctx, WithRequestTimeout(300*time.Second)); err != nil || !near(b.last(), 300*time.Second) {
			t.Fatalf("%s with 300 s: %v, budget %s", tc.name, err, b.last())
		}
		if err := tc.call(ctx, WithRequestTimeout(7500*time.Millisecond)); err != nil || !near(b.last(), 7500*time.Millisecond) {
			t.Fatalf("%s with 7.5 s: %v, budget %s", tc.name, err, b.last())
		}
		if body := string(m.last().Body); strings.Contains(strings.ToLower(body), "requesttimeout") || strings.Contains(body, "request_timeout") {
			t.Fatalf("%s: the budget must not be sent: %s", tc.name, body)
		}
		// The context deadline still wins when it is the shorter one.
		sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := tc.call(sctx, WithRequestTimeout(300*time.Second))
		cancel()
		if err != nil || !near(b.last(), 30*time.Second) {
			t.Fatalf("%s under a context deadline: %v, budget %s", tc.name, err, b.last())
		}
	}
	if hasWire(m.wire(), "GET /sandboxes/sbx-1") {
		t.Fatal("no budgeted call may fetch the record")
	}
}

func TestCommandBudgetFollowsTheCommandTimeoutUnlessReplaced(t *testing.T) {
	m := newMock(t)
	b := &budgets{}
	sb := m.client(t, WithRequestHook(b.hook)).Sandboxes.Ref("sbx-1")
	calls := map[string]func(o ...CallOption) error{
		"exec": func(o ...CallOption) error {
			_, err := sb.Exec(ctx, []string{"x"}, &ExecOptions{Timeout: 5}, o...)
			return err
		},
		"exec stream": func(o ...CallOption) error {
			return drain(sb.ExecStream(ctx, []string{"x"}, &ExecOptions{Timeout: 5}, o...))
		},
		"run code": func(o ...CallOption) error {
			_, err := sb.RunCode(ctx, "1+1", &RunCodeOptions{Timeout: 5}, o...)
			return err
		},
	}
	for name, call := range calls {
		if err := call(); err != nil || !near(b.last(), 35*time.Second) {
			t.Fatalf("%s: the default stays the command timeout + 30 s: %v %s", name, err, b.last())
		}
		if err := call(WithRequestTimeout(400 * time.Second)); err != nil || !near(b.last(), 400*time.Second) {
			t.Fatalf("%s with 400 s: %v %s", name, err, b.last())
		}
		if got := m.lastBody(t)["timeout"]; got != float64(5) {
			t.Fatalf("%s: the command's own timeout is untouched, got %v", name, got)
		}
	}
	// The budget follows ExecOptions.Timeout, not a "timeout" in the extra body.
	if _, err := sb.Exec(ctx, []string{"x"}, &ExecOptions{Timeout: 5}, WithExtraBody(map[string]any{"timeout": 7})); err != nil {
		t.Fatal(err)
	}
	if m.lastBody(t)["timeout"] != float64(7) || !near(b.last(), 35*time.Second) {
		t.Fatalf("extra timeout: body %v, budget %s", m.lastBody(t), b.last())
	}
}

func TestRequestTimeoutOptionWinsOverTheOptionsStruct(t *testing.T) {
	m := newMock(t)
	m.migrate = 0
	b := &budgets{}
	c := m.client(t, WithRequestHook(b.hook))
	if _, err := c.Sandboxes.Create(ctx, CreateOptions{RequestTimeout: 200 * time.Second}); err != nil || !near(b.last(), 200*time.Second) {
		t.Fatalf("CreateOptions.RequestTimeout: %v %s", err, b.last())
	}
	if _, err := c.Sandboxes.Create(ctx, CreateOptions{RequestTimeout: 200 * time.Second}, WithRequestTimeout(50*time.Second)); err != nil || !near(b.last(), 50*time.Second) {
		t.Fatalf("option over struct: %v %s", err, b.last())
	}
	if _, err := c.Sandboxes.Migrate(ctx, "sbx-1", MigrateOptions{TemplateID: "t", RequestTimeout: 200 * time.Second}, WithRequestTimeout(50*time.Second)); err != nil || !near(b.last(), 50*time.Second) {
		t.Fatalf("migrate option over struct: %v %s", err, b.last())
	}
}

func TestARequestTimeoutEndsTheRequest(t *testing.T) {
	m := newMock(t)
	defer close(m.block)
	sb := m.client(t).Sandboxes.Ref("sbx-1")
	start := time.Now()
	_, err := sb.Exec(ctx, []string{"block"}, &ExecOptions{Timeout: 600}, WithRequestTimeout(150*time.Millisecond))
	if !IsResultUnknown(err) || time.Since(start) > 10*time.Second {
		t.Fatalf("want a *ResultUnknownError after 150 ms, got %v after %s", err, time.Since(start))
	}
	if m.lastBody(t)["timeout"] != float64(600) {
		t.Fatalf("the command timeout must go out unchanged: %v", m.lastBody(t))
	}
}

func TestConnectTimeoutIsTheClientsOnEveryKindOfCall(t *testing.T) {
	m := newMock(t)
	if DefaultConnectTimeout != 10*time.Second {
		t.Fatalf("default connect timeout %s", DefaultConnectTimeout)
	}
	// One fresh client per call, so that each call has to connect.
	calls := map[string]func(c *Client) error{
		"default budget": func(c *Client) error { _, err := c.Limits(ctx); return err },
		"long request timeout": func(c *Client) error {
			_, err := c.Sandboxes.Resume(ctx, "sbx-1", 0, WithRequestTimeout(500*time.Second))
			return err
		},
		"long command": func(c *Client) error {
			_, err := c.Sandboxes.Ref("sbx-1").Exec(ctx, []string{"x"}, &ExecOptions{Timeout: 600})
			return err
		},
		"file transfer": func(c *Client) error {
			_, err := c.Sandboxes.Ref("sbx-1").Files.Write(ctx, "/f", "x", "")
			return err
		},
		"no deadline (wait)": func(c *Client) error {
			_, err := c.Sandboxes.Ref("sbx-1").Commands.Attach("bg1", 0).Wait(ctx)
			return err
		},
		"no deadline (connect)": func(c *Client) error {
			return drain(c.Sandboxes.Ref("sbx-1").Commands.Attach("bg1", 0).Connect(ctx))
		},
		"websocket terminal": func(c *Client) error {
			ws, err := c.Sandboxes.Ref("sbx-1").Pty.ConnectWS(ctx, &PtyOptions{Rows: 40})
			if err == nil {
				err = ws.Close()
			}
			return err
		},
	}
	settings := []struct {
		opts []Option
		want time.Duration
	}{
		{nil, 10 * time.Second},
		{[]Option{WithTimeout(900 * time.Second)}, 10 * time.Second}, // the client's budget does not raise it
		{[]Option{WithConnectTimeout(3 * time.Second)}, 3 * time.Second},
		{[]Option{WithConnectTimeout(0)}, 0}, // no bound of its own
	}
	for _, set := range settings {
		for name, call := range calls {
			c := m.client(t, set.opts...)
			d := watchDials(c)
			if err := call(c); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			seen := d.seen()
			if len(seen) == 0 {
				t.Fatalf("%s: the call did not connect through the SDK's dialer", name)
			}
			for _, got := range seen {
				if got != set.want {
					t.Fatalf("%s: connect timeout %s, want %s", name, got, set.want)
				}
			}
			for _, hc := range []*http.Client{c.http, c.long} {
				if tr := hc.Transport.(*http.Transport); tr.TLSHandshakeTimeout != set.want {
					t.Fatalf("%s: TLS handshake timeout %s, want %s", name, tr.TLSHandshakeTimeout, set.want)
				}
			}
			c.Close()
		}
	}
}

func TestACallersHTTPClientIsLeftAlone(t *testing.T) {
	m := newMock(t)
	tr := &http.Transport{}
	hc := &http.Client{Transport: tr}
	c := m.client(t, WithHTTPClient(hc), WithConnectTimeout(time.Second))
	d := watchDials(c)
	if _, err := c.Limits(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Sandboxes.Ref("sbx-1").Exec(ctx, []string{"x"}, nil); err != nil {
		t.Fatal(err)
	}
	if len(d.seen()) != 0 || tr.DialContext != nil || tr.TLSHandshakeTimeout != 0 || hc.CheckRedirect != nil {
		t.Fatalf("the caller's client was touched: dials %v", d.seen())
	}
	tr.CloseIdleConnections()
	// The SDK's own clients do not follow redirects.
	own := m.client(t)
	for _, h := range []*http.Client{own.http, own.long} {
		if h.CheckRedirect == nil || !errors.Is(h.CheckRedirect(nil, nil), http.ErrUseLastResponse) {
			t.Fatal("an SDK-built client must not follow redirects")
		}
	}
}

// ---------- 2b. no wait on 503 ----------

func busyCalls(c *Client) map[string]func(ctx context.Context, o ...CallOption) error {
	sb := c.Sandboxes.Ref("sbx-1")
	return map[string]func(ctx context.Context, o ...CallOption) error{
		"clone by id": func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Clone(ctx, "sbx-1", 0, nil, o...)
			return err
		},
		"clone": func(ctx context.Context, o ...CallOption) error { _, err := sb.Clone(ctx, 0, nil, o...); return err },
		"reset by id": func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Reset(ctx, "sbx-1", o...)
			return err
		},
		"reset": func(ctx context.Context, o ...CallOption) error { return sb.Reset(ctx, o...) },
		"migrate by id": func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Migrate(ctx, "sbx-1", MigrateOptions{TemplateID: "tpl-new"}, o...)
			return err
		},
		"migrate": func(ctx context.Context, o ...CallOption) error {
			_, err := sb.Migrate(ctx, MigrateOptions{TemplateID: "tpl-new"}, o...)
			return err
		},
	}
}

func checkImmediate503(t *testing.T, m *mockServer, name string, err error, took time.Duration) {
	t.Helper()
	var se *ServerError
	if !errors.As(err, &se) || se.Status != 503 {
		t.Fatalf("%s: want the 503 as *ServerError, got %v", name, err)
	}
	if se.RetryAfter != 7*time.Second || se.Header.Get("retry-after") != "7" || se.RequestID != "req-busy" {
		t.Fatalf("%s: RetryAfter %s, header %q", name, se.RetryAfter, se.Header.Get("Retry-After"))
	}
	if n := m.total(); n != 1 {
		t.Fatalf("%s: exactly one request, got %v", name, m.wire())
	}
	if took > 3*time.Second {
		t.Fatalf("%s: the 503 must come back at once, took %s", name, took)
	}
}

func TestWaitOnBusyFalseReturnsThe503AtOnce(t *testing.T) {
	m := newMock(t)
	m.busy = true
	// A deadline far enough away that 0.2 would have waited for Retry-After.
	dctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	for name, call := range busyCalls(m.client(t)) {
		m.reset()
		start := time.Now()
		err := call(dctx, WithWaitOnBusy(false))
		checkImmediate503(t, m, name, err, time.Since(start))
	}
}

func TestRetriesZeroMeansNoWaitOnBusyEither(t *testing.T) {
	m := newMock(t)
	m.busy = true
	dctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	for name, call := range busyCalls(m.client(t, WithRetries(0))) {
		m.reset()
		start := time.Now()
		err := call(dctx)
		checkImmediate503(t, m, name, err, time.Since(start))
	}
}

func TestRetriesZeroRepeatsNothing(t *testing.T) {
	m := newMock(t)
	m.fail = 5
	c := m.client(t, WithRetries(0))
	if _, err := c.Regions(ctx); !IsServerError(err) {
		t.Fatalf("want the 503, got %v", err)
	}
	if got := m.wire(); !reflect.DeepEqual(got, []string{"GET /regions"}) {
		t.Fatalf("wire: %v", got)
	}
	// A negative count is no retries either.
	m.reset()
	if _, err := m.client(t, WithRetries(-2)).Regions(ctx); !IsServerError(err) || m.total() != 1 {
		t.Fatalf("negative retries: %v %v", err, m.wire())
	}
}

func TestWaitOnBusyIsOnByDefault(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	if sb, err := c.Sandboxes.Clone(ctx, "sbx-1", 0, nil); err != nil || sb.ID != "sbx-clone" {
		t.Fatalf("clone: %v", err)
	}
	if n := m.count("POST", "/sandboxes/sbx-1/clone"); n != 3 {
		t.Fatalf("two 503s waited out, as in 0.2: %d requests", n)
	}
	// Saying so changes nothing.
	m.mu.Lock()
	m.clone = 1
	m.mu.Unlock()
	m.reset()
	if _, err := c.Sandboxes.Clone(ctx, "sbx-1", 0, nil, WithWaitOnBusy(true)); err != nil || m.total() != 2 {
		t.Fatalf("WithWaitOnBusy(true): %v %v", err, m.wire())
	}
}

// ---------- 3. pass-through ----------

var (
	extraX = map[string]any{"newField": map[string]any{"a": 1}, "flag": nil}
	extraQ = map[string]any{"dryRun": true, "n": 2, "skip": nil}
)

type extraCase struct {
	name string
	call func(c *Client, o ...CallOption) error
	wire string
	own  string // the body the SDK builds on its own; "" = none
}

func extraCases() []extraCase {
	ref := func(c *Client) *Sandbox { return c.Sandboxes.Ref("sbx-1") }
	return []extraCase{
		{"create", func(c *Client, o ...CallOption) error {
			_, err := c.Sandboxes.Create(ctx, CreateOptions{}, o...)
			return err
		},
			"POST /sandboxes", `{"templateName":"base"}`},
		{"resume by id", func(c *Client, o ...CallOption) error {
			_, err := c.Sandboxes.Resume(ctx, "sbx-1", 0, o...)
			return err
		},
			"POST /sandboxes/sbx-1/resume", `{}`},
		{"resume", func(c *Client, o ...CallOption) error { return ref(c).Resume(ctx, 0, o...) },
			"POST /sandboxes/sbx-1/resume", `{}`},
		{"rollback by id", func(c *Client, o ...CallOption) error {
			_, err := c.Sandboxes.Rollback(ctx, "sbx-1", 0, 0, o...)
			return err
		},
			"POST /sandboxes/sbx-1/rollback", `{"version":0}`},
		{"rollback", func(c *Client, o ...CallOption) error { return ref(c).Rollback(ctx, 0, o...) },
			"POST /sandboxes/sbx-1/rollback", `{"version":0}`},
		{"clone by id", func(c *Client, o ...CallOption) error {
			_, err := c.Sandboxes.Clone(ctx, "sbx-1", 0, nil, o...)
			return err
		},
			"POST /sandboxes/sbx-1/clone", `{"version":0}`},
		{"clone", func(c *Client, o ...CallOption) error { _, err := ref(c).Clone(ctx, 0, nil, o...); return err },
			"POST /sandboxes/sbx-1/clone", `{"version":0}`},
		{"reset by id", func(c *Client, o ...CallOption) error { _, err := c.Sandboxes.Reset(ctx, "sbx-1", o...); return err },
			"POST /sandboxes/sbx-1/reset", ""},
		{"reset", func(c *Client, o ...CallOption) error { return ref(c).Reset(ctx, o...) },
			"POST /sandboxes/sbx-1/reset", ""},
		{"freeze by id", func(c *Client, o ...CallOption) error {
			_, err := c.Sandboxes.Freeze(ctx, "sbx-1", true, o...)
			return err
		},
			"POST /sandboxes/sbx-1/freeze", ""},
		{"freeze", func(c *Client, o ...CallOption) error { return ref(c).Freeze(ctx, true, o...) },
			"POST /sandboxes/sbx-1/freeze", ""},
		{"migrate by id", func(c *Client, o ...CallOption) error {
			_, err := c.Sandboxes.Migrate(ctx, "sbx-1", MigrateOptions{TemplateID: "tpl-new"}, o...)
			return err
		}, "POST /sandboxes/sbx-1/migrate", `{"templateId":"tpl-new"}`},
		{"migrate", func(c *Client, o ...CallOption) error {
			_, err := ref(c).Migrate(ctx, MigrateOptions{TemplateID: "tpl-new"}, o...)
			return err
		}, "POST /sandboxes/sbx-1/migrate", `{"templateId":"tpl-new"}`},
		{"grow disk by id", func(c *Client, o ...CallOption) error {
			_, err := c.Sandboxes.GrowDisk(ctx, "sbx-1", 40, nil, o...)
			return err
		},
			"PATCH /sandboxes/sbx-1/resources", `{"diskSizeGB":40}`},
		{"grow disk", func(c *Client, o ...CallOption) error { _, err := ref(c).GrowDisk(ctx, 40, nil, o...); return err },
			"PATCH /sandboxes/sbx-1/resources", `{"diskSizeGB":40}`},
		{"set timeout by id", func(c *Client, o ...CallOption) error { return c.Sandboxes.SetTimeout(ctx, "sbx-1", 30, o...) },
			"POST /sandboxes/sbx-1/timeout", `{"timeout":30}`},
		{"set timeout", func(c *Client, o ...CallOption) error { return ref(c).SetTimeout(ctx, 30, o...) },
			"POST /sandboxes/sbx-1/timeout", `{"timeout":30}`},
		{"grant", func(c *Client, o ...CallOption) error {
			_, err := c.Sandboxes.Grant(ctx, "sbx-1", "bob", nil, o...)
			return err
		},
			"PUT /sandboxes/sbx-1/grants/bob", `{"perm":"read"}`},
		{"templates grant", func(c *Client, o ...CallOption) error {
			_, err := c.Templates.Grant(ctx, "tpl-1", "bob", nil, o...)
			return err
		},
			"PUT /templates/tpl-1/grants/bob", `{"perm":"read"}`},
		{"exec", func(c *Client, o ...CallOption) error {
			_, err := ref(c).Exec(ctx, []string{"x"}, nil, o...)
			return err
		},
			"POST /sandboxes/sbx-1/exec", `{"command":["x"],"timeout":60}`},
		{"exec stream", func(c *Client, o ...CallOption) error { return drain(ref(c).ExecStream(ctx, []string{"x"}, nil, o...)) },
			"POST /sandboxes/sbx-1/sse/exec", `{"command":["x"],"timeout":60}`},
		{"exec with callbacks", func(c *Client, o ...CallOption) error {
			_, err := ref(c).Exec(ctx, []string{"x"}, &ExecOptions{OnStderr: func(string) {}}, o...)
			return err
		}, "POST /sandboxes/sbx-1/sse/exec", `{"command":["x"],"timeout":60}`},
		{"run code", func(c *Client, o ...CallOption) error { _, err := ref(c).RunCode(ctx, "1+1", nil, o...); return err },
			"POST /sandboxes/sbx-1/run-code", `{"code":"1+1","language":"python","timeout":60}`},
		{"commands start", func(c *Client, o ...CallOption) error {
			_, err := ref(c).Commands.Start(ctx, []string{"x"}, nil, o...)
			return err
		},
			"POST /sandboxes/sbx-1/commands/start", `{"command":["x"]}`},
		{"pty open", func(c *Client, o ...CallOption) error { _, err := ref(c).Pty.Open(ctx, nil, o...); return err },
			"POST /sandboxes/sbx-1/pty", `{"command":["/bin/bash"],"rows":24,"cols":80}`},
		{"templates build", func(c *Client, o ...CallOption) error {
			_, err := c.Templates.Build(ctx, TemplateBuildRequest{Image: "i"}, o...)
			return err
		}, "POST /templates/build", `{"image":"i"}`},
	}
}

func TestExtraBodyAndExtraQueryAreMerged(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	for _, tc := range extraCases() {
		fresh := func() {
			m.mu.Lock()
			m.clone, m.migrate = 0, 0
			m.reqs = nil
			m.mu.Unlock()
		}
		fresh()
		if err := tc.call(c); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		base := m.req(0)
		if base.Method+" "+base.Path != tc.wire || base.Query != "" {
			t.Fatalf("%s: %s %s ?%s", tc.name, base.Method, base.Path, base.Query)
		}
		if tc.own == "" { // a call without a body stays without one
			if len(base.Body) != 0 || base.Header.Get("Content-Type") != "" {
				t.Fatalf("%s: must send no body, sent %q (%s)", tc.name, base.Body, base.Header.Get("Content-Type"))
			}
		} else if !sameJSON(t, base.Body, tc.own) {
			t.Fatalf("%s: body %s, want %s", tc.name, base.Body, tc.own)
		}

		fresh()
		if err := tc.call(c, WithExtraBody(map[string]any{}), WithExtraQuery(nil)); err != nil { // empty = absent
			t.Fatalf("%s with empty extras: %v", tc.name, err)
		}
		if got := m.req(0); !bytes.Equal(got.Body, base.Body) || got.Query != "" || got.Header.Get("Content-Type") != base.Header.Get("Content-Type") {
			t.Fatalf("%s: empty extras changed the request: %q ?%s", tc.name, got.Body, got.Query)
		}

		fresh()
		if err := tc.call(c, WithExtraBody(extraX), WithExtraQuery(extraQ)); err != nil {
			t.Fatalf("%s with extras: %v", tc.name, err)
		}
		got := m.req(0)
		want := map[string]any{}
		if tc.own != "" {
			_ = json.Unmarshal([]byte(tc.own), &want)
		}
		want["newField"] = map[string]any{"a": float64(1)}
		want["flag"] = nil
		var sent map[string]any
		if err := json.Unmarshal(got.Body, &sent); err != nil || !reflect.DeepEqual(sent, want) {
			t.Fatalf("%s: merged body %s, want %v", tc.name, got.Body, want)
		}
		if _, has := sent["flag"]; !has || !bytes.Contains(got.Body, []byte(`"flag":null`)) {
			t.Fatalf("%s: a nil value is sent as null: %s", tc.name, got.Body)
		}
		if got.Header.Get("Content-Type") != "application/json" {
			t.Fatalf("%s: content type %q", tc.name, got.Header.Get("Content-Type"))
		}
		if got.Query != "dryRun=true&n=2" { // nil is left out
			t.Fatalf("%s: query %q", tc.name, got.Query)
		}
		if got.Method+" "+got.Path != tc.wire {
			t.Fatalf("%s: path changed: %s %s", tc.name, got.Method, got.Path)
		}
	}
}

func TestExtraBodyKeysWinOverTheSDKs(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	_, err := c.Sandboxes.Create(ctx, CreateOptions{Template: "base", Timeout: 60, Metadata: map[string]string{"a": "b"}},
		WithExtraBody(map[string]any{"timeout": 5, "metadata": map[string]any{"z": 1}, "new": []int{1}}))
	if err != nil || !sameJSON(t, m.last().Body, `{"templateName":"base","timeout":5,"metadata":{"z":1},"new":[1]}`) {
		t.Fatalf("create: %v %s", err, m.last().Body)
	}
	_, _ = c.Sandboxes.Rollback(ctx, "sbx-1", 2, 0, WithExtraBody(map[string]any{"version": 3}))
	if !sameJSON(t, m.last().Body, `{"version":3}`) {
		t.Fatalf("rollback: %s", m.last().Body)
	}
	// Several options add up; the later one wins on a shared key.
	if err := c.Sandboxes.SetTimeout(ctx, "sbx-1", 30, WithExtraBody(map[string]any{"a": 1, "b": 1}), WithExtraBody(map[string]any{"b": 2})); err != nil ||
		!sameJSON(t, m.last().Body, `{"timeout":30,"a":1,"b":2}`) {
		t.Fatalf("two extra bodies: %v %s", err, m.last().Body)
	}
	// What cannot be encoded is refused before anything is sent.
	m.reset()
	if err := c.Sandboxes.SetTimeout(ctx, "sbx-1", 30, WithExtraBody(map[string]any{"bad": make(chan int)})); err == nil || m.total() != 0 {
		t.Fatalf("an unencodable extra field: %v %v", err, m.wire())
	}
}

func TestExtraQueryKeysWinAndReachLists(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	if _, err := c.Sandboxes.ListPage(ctx, []string{"running"}, WithExtraQuery(map[string]any{"limit": 1, "cursor": "a b"})); err != nil {
		t.Fatal(err)
	}
	if q := m.last().Query; q != "cursor=a+b&limit=1&state=running" {
		t.Fatalf("list query %q", q)
	}
	if _, err := c.Sandboxes.ListPage(ctx, []string{"running"}, WithExtraQuery(map[string]any{"state": "frozen"})); err != nil || m.last().Query != "state=frozen" {
		t.Fatalf("the caller's state wins: %v %q", err, m.last().Query)
	}
	if _, err := c.Sandboxes.ListPage(ctx, []string{"running"}, WithExtraQuery(map[string]any{"state": nil})); err != nil || m.last().Query != "" {
		t.Fatalf("a nil value leaves the parameter out: %v %q", err, m.last().Query)
	}
	if _, err := c.Templates.ListPage(ctx, WithExtraQuery(map[string]any{"limit": 5})); err != nil || m.last().Query != "limit=5" {
		t.Fatalf("templates: %v %q", err, m.last().Query)
	}
	var none *int
	seven := 7
	vals := map[string]any{"s": "x y", "t": true, "f": false, "i": int64(-3), "u": uint8(9), "fl": 1.5, "whole": 2.0, "p": &seven, "nilp": none}
	if _, err := c.Templates.ListPage(ctx, WithExtraQuery(vals)); err != nil {
		t.Fatal(err)
	}
	if q := m.last().Query; q != "f=false&fl=1.5&i=-3&p=7&s=x+y&t=true&u=9&whole=2" {
		t.Fatalf("scalars as text: %q", q)
	}
}

func TestLifetimesGoOnTheWireAsGiven(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	sb := c.Sandboxes.Ref("sbx-1")
	cases := []struct {
		opt  []CallOption
		n    int
		wire string
	}{
		{nil, 300, `{"timeout":300}`},
		{[]CallOption{WithLifetime(300)}, 0, `{"timeout":300}`},
		{[]CallOption{WithLifetime(1.5)}, 0, `{"timeout":1.5}`},
		{[]CallOption{WithLifetime(1.5)}, 999, `{"timeout":1.5}`}, // the option replaces the int
		{[]CallOption{WithLifetime(0.25)}, 0, `{"timeout":0.25}`},
		{[]CallOption{WithLifetime(0)}, 60, `{"timeout":0}`},
	}
	for _, tc := range cases {
		check := func(what string, err error, want string) {
			t.Helper()
			if err != nil || string(m.last().Body) != want {
				t.Fatalf("%s (%d, %d options): %v, sent %s, want %s", what, tc.n, len(tc.opt), err, m.last().Body, want)
			}
		}
		check("set timeout", sb.SetTimeout(ctx, tc.n, tc.opt...), tc.wire)
		check("set timeout by id", c.Sandboxes.SetTimeout(ctx, "sbx-1", tc.n, tc.opt...), tc.wire)
		check("resume", sb.Resume(ctx, tc.n, tc.opt...), tc.wire)
		_, err := c.Sandboxes.Resume(ctx, "sbx-1", tc.n, tc.opt...)
		check("resume by id", err, tc.wire)
		field := strings.TrimSuffix(strings.TrimPrefix(tc.wire, "{"), "}") // "timeout":…
		_, err = c.Sandboxes.Rollback(ctx, "sbx-1", 0, tc.n, tc.opt...)
		check("rollback by id", err, "{"+field+`,"version":0}`)
		_, err = c.Sandboxes.Create(ctx, CreateOptions{Timeout: tc.n}, tc.opt...)
		check("create", err, `{"templateName":"base",`+field+"}")
	}
	// The handle's Rollback has no int lifetime: the option is how to give one.
	if err := sb.Rollback(ctx, 0, WithLifetime(90.5)); err != nil || string(m.last().Body) != `{"timeout":90.5,"version":0}` {
		t.Fatalf("handle rollback: %v %s", err, m.last().Body)
	}
	// 0.2 meanings of the int arguments are unchanged.
	if err := sb.Resume(ctx, 0); err != nil || string(m.last().Body) != `{}` {
		t.Fatalf("resume(0) sends no lifetime: %s", m.last().Body)
	}
	if err := sb.SetTimeout(ctx, 0); err != nil || string(m.last().Body) != `{"timeout":0}` {
		t.Fatalf("set timeout(0) clears: %s", m.last().Body)
	}
	// The command timeout of exec is not a lifetime: WithLifetime does not touch it.
	if _, err := sb.Exec(ctx, []string{"x"}, nil, WithLifetime(1.5)); err != nil || m.lastBody(t)["timeout"] != float64(60) {
		t.Fatalf("exec: %v %v", err, m.lastBody(t))
	}
}

func TestLifetimeMustBeAFiniteNumber(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	sb := c.Sandboxes.Ref("sbx-1")
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		o := WithLifetime(bad)
		_, errResume := c.Sandboxes.Resume(ctx, "sbx-1", 0, o)
		_, errRollback := c.Sandboxes.Rollback(ctx, "sbx-1", 0, 0, o)
		_, errCreate := c.Sandboxes.Create(ctx, CreateOptions{}, o)
		for name, err := range map[string]error{
			"set timeout": sb.SetTimeout(ctx, 5, o), "resume": errResume, "rollback": errRollback, "create": errCreate,
			"handle resume": sb.Resume(ctx, 0, o),
		} {
			if err == nil || !strings.Contains(err.Error(), "finite") {
				t.Fatalf("%s with %v: %v", name, bad, err)
			}
		}
	}
	if m.total() != 0 {
		t.Fatalf("nothing may be sent: %v", m.wire())
	}
}

func TestListPagesKeepTheEnvelope(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	page, err := c.Sandboxes.ListPage(ctx, nil)
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != "sbx-1" || page.HasMore {
		t.Fatalf("page: %v %+v", err, page)
	}
	if !sameJSON(t, page.Raw, `{"sandboxes":[{"id":"sbx-1","template_id":"tpl-base","state":"running","portUrl":"https://{port}-sbx-1.x"}],"hasMore":false}`) {
		t.Fatalf("raw: %s", page.Raw)
	}
	rows, err := c.Sandboxes.List(ctx)
	if err != nil || !reflect.DeepEqual(rows, page.Items) {
		t.Fatalf("List is unchanged and returns the same rows: %v %+v", err, rows)
	}
	const answer = `{"sandboxes": [],  "hasMore": true, "nextCursor": "c2"}`
	m.on("GET /sandboxes", func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(answer))
	})
	page, err = c.Sandboxes.ListPage(ctx, []string{"running", "frozen"})
	if err != nil || len(page.Items) != 0 || !page.HasMore || string(page.Raw) != answer {
		t.Fatalf("has more: %v %+v", err, page)
	}
	if m.last().Query != "state=running%2Cfrozen" {
		t.Fatalf("states: %q", m.last().Query)
	}

	tpls, err := c.Templates.ListPage(ctx)
	if err != nil || len(tpls.Items) != 1 || tpls.Items[0].ID != "tpl-1" || tpls.HasMore {
		t.Fatalf("templates: %v %+v", err, tpls)
	}
	var env map[string]any
	if json.Unmarshal(tpls.Raw, &env) != nil || env["templates"] == nil {
		t.Fatalf("templates raw: %s", tpls.Raw)
	}
	plain, err := c.Templates.List(ctx)
	if err != nil || !reflect.DeepEqual(plain, tpls.Items) {
		t.Fatalf("Templates.List is unchanged: %v", err)
	}
	m.on("GET /templates", func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		writeJSON(w, 200, map[string]any{"templates": []map[string]any{{"id": "tpl-1"}}, "hasMore": true})
	})
	if tpls, err = c.Templates.ListPage(ctx); err != nil || !tpls.HasMore {
		t.Fatalf("templates has more: %v", err)
	}
	m.on("GET /templates", func(w http.ResponseWriter, _ *http.Request, _ []byte) { // a bare array is a whole listing
		writeJSON(w, 200, []map[string]any{{"id": "tpl-9", "name": "base"}})
	})
	if tpls, err = c.Templates.ListPage(ctx); err != nil || len(tpls.Items) != 1 || tpls.Items[0].Name != "base" || tpls.HasMore ||
		!sameJSON(t, tpls.Raw, `[{"id":"tpl-9","name":"base"}]`) {
		t.Fatalf("bare array: %v %+v", err, tpls)
	}
}

func TestMetricsPageExposesTheRawAnswer(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	byID, err := c.Sandboxes.MetricsPage(ctx, "sbx-1", 10, 20)
	if err != nil || m.last().Query != "end=20&start=10" {
		t.Fatalf("by id: %v %q", err, m.last().Query)
	}
	onHandle, err := c.Sandboxes.Ref("sbx-1").MetricsPage(ctx, 0, 0)
	if err != nil || m.last().Query != "" {
		t.Fatalf("handle: %v", err)
	}
	plain, err := c.Sandboxes.Metrics(ctx, "sbx-1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, page := range []*Page[Metric]{byID, onHandle} {
		if len(page.Items) != 1 || page.Items[0].MemTotal != 2048 || page.HasMore || !reflect.DeepEqual(page.Items, plain) {
			t.Fatalf("items: %+v", page.Items)
		}
		var raw []map[string]any
		if json.Unmarshal(page.Raw, &raw) != nil || raw[0]["cpuUsedPct"] != 12.5 {
			t.Fatalf("raw: %s", page.Raw)
		}
	}
}

// ---------- 4. errors carry the answer ----------

func TestErrorCarriesStatusHeaderAndRawBody(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	const raw = `{"detail": {"code": "sb_box_concurrency_limit",  "limit": 20, "message": "too many"}}`
	m.on("POST /sandboxes", func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", "req-1")
		w.Header().Set("X-Extra", "kept")
		w.WriteHeader(409)
		_, _ = w.Write([]byte(raw))
	})
	_, err := c.Sandboxes.Create(ctx, CreateOptions{})
	var le *LimitError
	if !errors.As(err, &le) || le.Status != 409 || le.Code != "sb_box_concurrency_limit" || le.Limit() != 20 {
		t.Fatalf("want *LimitError, got %v", err)
	}
	if le.Body != raw {
		t.Fatalf("the body text exactly as received: %q", le.Body)
	}
	if le.Header.Get("x-extra") != "kept" || le.Header.Get("X-EXTRA") != "kept" || le.Header.Get("nope") != "" {
		t.Fatalf("header lookups ignore case: %v", le.Header)
	}
	if le.Header.Get("X-Request-Id") != "req-1" || le.RequestID != "req-1" || le.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("headers: %v", le.Header)
	}
	if got := err.Error(); got != "sbbox: 409 sb_box_concurrency_limit: too many" {
		t.Fatalf("the header and the body are not part of the message: %q", got)
	}
	if !sameJSON(t, le.Detail, raw) {
		t.Fatalf("detail stays the body as JSON: %s", le.Detail)
	}
}

func TestErrorBodyThatIsNotJSON(t *testing.T) {
	m := newMock(t)
	c := m.client(t, WithRetries(0))
	m.on("GET /regions", func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("Via", "edge")
		w.WriteHeader(502)
		_, _ = w.Write([]byte("<html>bad gateway</html>"))
	})
	_, err := c.Regions(ctx)
	e := unwrap(err)
	if !IsServerError(err) || e.Status != 502 || e.Body != "<html>bad gateway</html>" || e.Header.Get("via") != "edge" {
		t.Fatalf("502: %v %+v", err, e)
	}
	m.on("GET /limits", func(w http.ResponseWriter, _ *http.Request, _ []byte) { w.WriteHeader(500) })
	_, err = c.Limits(ctx)
	if e = unwrap(err); e == nil || e.Status != 500 || e.Body != "" || e.Header == nil {
		t.Fatalf("500 without a body: %v", err)
	}
}

func TestErrorsOfStreamedCallsCarryTheAnswerToo(t *testing.T) {
	m := newMock(t)
	sb := m.client(t).Sandboxes.Ref("sbx-gone")
	dir := t.TempDir()
	calls := map[string]func() error{
		"exec stream": func() error { _, err := sb.ExecStream(ctx, []string{"x"}, nil); return err },
		"exec with callbacks": func() error {
			_, err := sb.Exec(ctx, []string{"x"}, &ExecOptions{OnStdout: func(string) {}})
			return err
		},
		"read stream":        func() error { _, err := sb.Files.ReadStream(ctx, "/f", nil); return err },
		"read":               func() error { _, err := sb.Files.Read(ctx, "/f", ""); return err },
		"download":           func() error { _, err := sb.Files.Download(ctx, "/f", filepath.Join(dir, "f"), nil); return err },
		"download to writer": func() error { _, err := sb.Files.Download(ctx, "/f", &bytes.Buffer{}, nil); return err },
		"write stream": func() error {
			_, err := sb.Files.WriteStream(ctx, "/f", chunks{r: strings.NewReader("a")}, nil)
			return err
		},
		"command connect": func() error { _, err := sb.Commands.Attach("bg1", 0).Connect(ctx); return err },
		"pty connect":     func() error { _, err := sb.Pty.Attach("p", 0).Connect(ctx); return err },
		"wait":            func() error { _, err := sb.Commands.Attach("bg1", 0).Wait(ctx); return err },
	}
	for name, call := range calls {
		err := call()
		var nf *NotFoundError
		if !errors.As(err, &nf) || nf.Status != 404 {
			t.Fatalf("%s: want *NotFoundError, got %v", name, err)
		}
		if nf.Header.Get("x-request-id") != "req-404" || !sameJSON(t, []byte(nf.Body), `{"detail":"sandbox not found"}`) {
			t.Fatalf("%s: header %v body %q", name, nf.Header, nf.Body)
		}
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("a failed download left %v", entries)
	}
}

func TestWebSocketHandshakeErrorCarriesTheAnswer(t *testing.T) {
	m := newMock(t)
	_, err := m.client(t, WithAPIKey("gsk-wrong")).Sandboxes.Ref("sbx-1").Pty.ConnectWS(ctx, nil)
	var ae *AuthenticationError
	if !errors.As(err, &ae) || ae.Status != 401 {
		t.Fatalf("want *AuthenticationError, got %v", err)
	}
	if ae.Header.Get("content-type") != "application/json" || !strings.Contains(ae.Body, "Invalid API key") {
		t.Fatalf("header %v body %q", ae.Header, ae.Body)
	}
}

func TestExchangeErrorCarriesTheAnswer(t *testing.T) {
	ex := newExchangeMock(t)
	_, err := ex.client(t, StaticToken("not-trusted")).Sandboxes.Get(ctx, "sbx-abc123")
	var ae *AuthenticationError
	if !errors.As(err, &ae) || ae.Status != 401 {
		t.Fatalf("want *AuthenticationError, got %v", err)
	}
	if ae.Header.Get("Content-Type") != "application/json" || !sameJSON(t, []byte(ae.Body), `{"detail":"token refused"}`) {
		t.Fatalf("header %v body %q", ae.Header, ae.Body)
	}
	ex2 := newExchangeMock(t)
	ex2.status = 503
	_, err = ExchangeOIDCToken(ctx, "tok-1", WithBaseURL(ex2.base()))
	e := unwrap(err)
	if e == nil || e.Status != 503 || e.Header.Get("retry-after") != "5" || !sameJSON(t, []byte(e.Body), `{"detail":"come back"}`) {
		t.Fatalf("503 from the exchange: %v", err)
	}
}

func TestErrorsWithoutAResponseHaveNoHeaderAndNoBody(t *testing.T) {
	c, err := New(WithAPIKey(testKey), WithBaseURL("http://sbbox.invalid"), WithRetries(0),
		WithHTTPClient(&http.Client{Transport: failingRT{err: errors.New("refused")}}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Sandboxes.Create(ctx, CreateOptions{})
	if !IsTransport(err) || unwrap(err) != nil || Status(err) != 0 {
		t.Fatalf("a transport failure is not an *APIError: %v", err)
	}
	// A failure reported inside a stream is not a response either.
	m := newMock(t)
	_, err = m.client(t).Sandboxes.Ref("sbx-1").Exec(ctx, []string{"explode"}, &ExecOptions{OnStdout: func(string) {}})
	e := unwrap(err)
	if e == nil || e.Status != 0 || len(e.Header) != 0 || e.Body != "" || e.Header.Get("x") != "" {
		t.Fatalf("stream failure: %v %+v", err, e)
	}
}

// echoServer answers every request 409 and echoes the credential the request
// carried (X-Api-Key, or the bearer token) plus another API key: in a nested
// JSON detail or in a plain-text body (mode), and in a response header.
type echoServer struct {
	srv  *httptest.Server
	mu   sync.Mutex
	mode string // "json", "text" or "clean"
}

const (
	echoOtherKey = "gsk-other-key-1.x_y"
	echoClean    = `{"detail":  "nothing secret here", "n": [1, 2]}`
)

func newEchoServer(t *testing.T) *echoServer {
	e := &echoServer{mode: "json"}
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cred := r.Header.Get("X-Api-Key")
		if cred == "" {
			cred = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		}
		e.mu.Lock()
		mode := e.mode
		e.mu.Unlock()
		w.Header().Set("X-Request-Id", "req-"+cred)
		switch mode {
		case "clean":
			w.Header().Set("X-Echo", "nothing")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(409)
			_, _ = w.Write([]byte(echoClean))
		case "text":
			w.Header().Set("X-Echo", "you sent "+cred+" / "+echoOtherKey)
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(409)
			_, _ = w.Write([]byte("refused: key " + cred + " (also " + echoOtherKey + ")"))
		default:
			w.Header().Set("X-Echo", "you sent "+cred+" / "+echoOtherKey)
			writeJSON(w, 409, map[string]any{
				"detail": map[string]any{
					"code":    "echo_" + cred,
					"message": "refused " + cred,
					"reason":  "saw " + echoOtherKey,
					"nested":  map[string]any{"list": []any{"k=" + cred, map[string]any{"deep": cred + " and " + echoOtherKey}}},
				},
				"recovery": []string{"drop " + cred},
			})
		}
	}))
	t.Cleanup(e.srv.Close)
	return e
}

func (e *echoServer) set(mode string) {
	e.mu.Lock()
	e.mode = mode
	e.mu.Unlock()
}

// exposed is every piece of text an error shows: its string and debug forms
// and each field that holds something of the response.
func exposed(err error) map[string]string {
	out := map[string]string{
		"Error()": err.Error(),
		"%v":      fmt.Sprintf("%v", err),
		"%+v":     fmt.Sprintf("%+v", err),
		"%#v":     fmt.Sprintf("%#v", err),
	}
	if e := unwrap(err); e != nil {
		out["APIError %+v"] = fmt.Sprintf("%+v", *e)
		out["APIError %#v"] = fmt.Sprintf("%#v", e)
		out["Message"] = e.Message
		out["Detail"] = string(e.Detail)
		out["Body"] = e.Body
		out["Code"] = e.Code
		out["RequestID"] = e.RequestID
		out["Fields"] = fmt.Sprintf("%#v", e.Fields)
		for k, vals := range e.Header {
			out["Header "+k] = strings.Join(vals, "\n")
		}
	}
	return out
}

func assertNoCredential(t *testing.T, name string, err error, credentials ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: want an error", name)
	}
	for where, text := range exposed(err) {
		for _, cred := range credentials {
			if strings.Contains(text, cred) {
				t.Fatalf("%s: %s shows the credential %q: %s", name, where, cred, text)
			}
		}
	}
}

func TestRedactionCoversEverythingAnErrorExposes(t *testing.T) {
	echo := newEchoServer(t)
	// A key that does not look like "gsk-…": it is the client's own all the same.
	const ownKey = "plainsecret-0123456789"
	const oidcToken = "eyJoidc.token-abc.sig_123"
	base := echo.srv.URL + "/api/sb-box/v1"
	c, err := New(WithAPIKey(ownKey), WithBaseURL(base), WithRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	keyless, err := NewFromOIDC(StaticToken(oidcToken), WithBaseURL(base))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(keyless.Close)
	sb := c.Sandboxes.Ref("sbx-1")
	dir := t.TempDir()
	calls := map[string]func() error{
		"plain get":         func() error { _, err := c.Limits(ctx); return err },
		"plain post":        func() error { _, err := c.Sandboxes.Create(ctx, CreateOptions{}); return err },
		"exec":              func() error { _, err := sb.Exec(ctx, []string{"x"}, nil); return err },
		"exec stream (sse)": func() error { _, err := sb.ExecStream(ctx, []string{"x"}, nil); return err },
		"exec with callbacks": func() error {
			_, err := sb.Exec(ctx, []string{"x"}, &ExecOptions{OnStdout: func(string) {}})
			return err
		},
		"command connect": func() error { _, err := sb.Commands.Attach("bg1", 0).Connect(ctx); return err },
		"pty connect":     func() error { _, err := sb.Pty.Attach("p", 0).Connect(ctx); return err },
		"read stream":     func() error { _, err := sb.Files.ReadStream(ctx, "/f", nil); return err },
		"download":        func() error { _, err := sb.Files.Download(ctx, "/f", filepath.Join(dir, "f"), nil); return err },
		"write stream": func() error {
			_, err := sb.Files.WriteStream(ctx, "/f", chunks{r: strings.NewReader("a")}, nil)
			return err
		},
		"websocket handshake": func() error { _, err := sb.Pty.ConnectWS(ctx, nil); return err },
		"keyless exchange":    func() error { _, err := ExchangeOIDCToken(ctx, oidcToken, WithBaseURL(base)); return err },
		"keyless client":      func() error { _, err := keyless.Limits(ctx); return err },
	}
	for _, mode := range []string{"json", "text"} {
		echo.set(mode)
		for name, call := range calls {
			name = name + " (" + mode + ")"
			err := call()
			e := unwrap(err)
			if e == nil || e.Status != 409 {
				t.Fatalf("%s: want the 409, got %v", name, err)
			}
			assertNoCredential(t, name, err, ownKey, oidcToken, echoOtherKey, "gsk-other")
			// Neither the client's key nor the OIDC token is of the "gsk-…" form.
			const mask = "[redacted]"
			for _, text := range []string{e.Body, string(e.Detail), e.Header.Get("X-Echo"), e.RequestID} {
				if !strings.Contains(text, mask) {
					t.Fatalf("%s: the credential is replaced by %s, not cut out: %q", name, mask, text)
				}
			}
			if !strings.Contains(e.Body, "gsk-REDACTED") || !strings.Contains(e.Header.Get("x-echo"), "gsk-REDACTED") {
				t.Fatalf("%s: another API key reads gsk-REDACTED: %q", name, e.Body)
			}
			if mode == "json" {
				var detail map[string]any
				if json.Unmarshal(e.Detail, &detail) != nil || json.Unmarshal([]byte(e.Body), &detail) != nil {
					t.Fatalf("%s: Detail and Body stay valid JSON: %s", name, e.Detail)
				}
				if e.Code != "echo_"+mask || e.Message != "refused "+mask {
					t.Fatalf("%s: code %q message %q", name, e.Code, e.Message)
				}
				deep := e.Fields["nested"].(map[string]any)["list"].([]any)[1].(map[string]any)["deep"]
				if deep != mask+" and gsk-REDACTED" || e.Fields["reason"] != "saw gsk-REDACTED" {
					t.Fatalf("%s: nested strings are redacted in place: %v", name, e.Fields)
				}
				if rec := stringList(e.Fields["recovery"]); len(rec) != 1 || rec[0] != "drop "+mask {
					t.Fatalf("%s: recovery %v", name, rec)
				}
			}
		}
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("a failed download left %v", entries)
	}

	// A response that echoes no credential is carried byte for byte.
	echo.set("clean")
	for name, call := range calls {
		e := unwrap(call())
		if e == nil || e.Body != echoClean || string(e.Detail) != echoClean || e.Header.Get("X-Echo") != "nothing" || e.Message != "nothing secret here" {
			t.Fatalf("%s: a clean response must not change: %+v", name, e)
		}
	}
}

func TestRedactionMasksAndTheShortCredentialRule(t *testing.T) {
	echo := newEchoServer(t)
	echo.set("text")
	body := func(key string) string {
		t.Helper()
		c, err := New(WithAPIKey(key), WithBaseURL(echo.srv.URL), WithRetries(0))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_, err = c.Limits(ctx)
		e := unwrap(err)
		if e == nil || e.Status != 409 {
			t.Fatalf("want the 409, got %v", err)
		}
		return e.Body
	}
	// A credential shorter than 8 characters is not looked for: it could be
	// part of ordinary text.
	if got := body("refused"); got != "refused: key refused (also gsk-REDACTED)" {
		t.Fatalf("a 7-character key must not rewrite the text: %q", got)
	}
	// 8 characters is a credential.
	if got := body("refused:"); got != "[redacted] key [redacted] (also gsk-REDACTED)" {
		t.Fatalf("an 8-character key is replaced wherever it appears: %q", got)
	}
	// A key of the gsk- form keeps the gsk mask, another form reads [redacted].
	if got := body("gsk-mine-12345"); got != "refused: key gsk-REDACTED (also gsk-REDACTED)" {
		t.Fatalf("gsk key: %q", got)
	}
	if got := body("sk_live_0123456789"); got != "refused: key [redacted] (also gsk-REDACTED)" {
		t.Fatalf("other key: %q", got)
	}
	for _, tc := range []struct{ in, want string }{
		{"a short1 b", "a short1 b"},
		{"a longer12 b", "a [redacted] b"},
		{"tok-1234 and gsk-abc", "[redacted] and gsk-REDACTED"},
	} {
		got := redactText(tc.in, []secret{apiKeySecret("short1"), apiKeySecret("longer12"), tokenSecret("tok-1234"), tokenSecret("tok")})
		if got != tc.want {
			t.Fatalf("redactText(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	if s := apiKeySecret("gsk-abc.def"); s.mask != "gsk-REDACTED" {
		t.Fatalf("mask %q", s.mask)
	}
	if s := apiKeySecret("gsk-abc def"); s.mask != "[redacted]" {
		t.Fatalf("a key that is not wholly of the gsk form: %q", s.mask)
	}
}

func TestRedactionOfTheOtherErrorTexts(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	// The mock's 500 echoes an API key in its detail.
	_, err := c.Sandboxes.Create(ctx, CreateOptions{Template: "boom"})
	e := unwrap(err)
	if e == nil || e.Status != 500 || !strings.Contains(err.Error(), "gsk-REDACTED") || !strings.Contains(e.Message, "gsk-REDACTED") {
		t.Fatalf("want the redacted 500, got %v", err)
	}
	assertNoCredential(t, "500", err, "gsk-leaked")
	// A failure reported inside a stream.
	m.on("POST /sandboxes/sbx-1/sse/exec", func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		sse(w, "event: error\ndata: {\"error\":\"spawn failed for gsk-in-a-stream-1\",\"stage\":\"start\"}\n\n")
	})
	_, err = c.Sandboxes.Ref("sbx-1").Exec(ctx, []string{"x"}, &ExecOptions{OnStdout: func(string) {}})
	if e = unwrap(err); e == nil || e.Message != "spawn failed for gsk-REDACTED" {
		t.Fatalf("stream failure: %v", err)
	}
	assertNoCredential(t, "stream failure", err, "gsk-in-a-stream")
	// A template build that failed with a key in its log.
	_, err = c.Templates.WaitReady(ctx, "tpl-bad", time.Second, time.Millisecond)
	var be *TemplateBuildError
	if !errors.As(err, &be) || !strings.Contains(be.BuildError, "gsk-REDACTED") {
		t.Fatalf("build error: %v", err)
	}
	assertNoCredential(t, "build error", err, "gsk-secret")
	// A token source that fails with a key in its message.
	kc, err := NewFromOIDC(func(context.Context) (string, error) { return "", errors.New("vault said gsk-from-the-vault-9") }, WithBaseURL(m.srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	_, err = kc.Limits(ctx)
	var oe *OIDCError
	if !errors.As(err, &oe) || !strings.Contains(oe.Message, "gsk-REDACTED") || strings.Contains(oe.Message+err.Error(), "gsk-from-the-vault") {
		t.Fatalf("oidc error: %v", err)
	}
}

// ---------- 5. fixes ----------

func TestARedirectIsAnErrorNotAResult(t *testing.T) {
	m := newMock(t)
	var mu sync.Mutex
	hits := 0
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		writeJSON(w, 200, sandboxJSON("sbx-moved", "running"))
	}))
	defer elsewhere.Close()
	m.elsewhere = elsewhere.URL
	c := m.client(t)

	_, err := c.Sandboxes.Get(ctx, "sbx-moved")
	e, plain := err.(*APIError)
	if !plain || e.Status != 307 {
		t.Fatalf("want the general *APIError with status 307, got %T %v", err, err)
	}
	if e.Header.Get("location") != elsewhere.URL+"/sandboxes/sbx-moved" || e.RequestID != "req-307" || e.Body != "" {
		t.Fatalf("header %v body %q", e.Header, e.Body)
	}
	if got := err.Error(); got != "sbbox: 307: Temporary Redirect" {
		t.Fatalf("message %q", got)
	}
	if got := m.wire(); !reflect.DeepEqual(got, []string{"GET /sandboxes/sbx-moved"}) {
		t.Fatalf("not followed, and not retried: %v", got)
	}

	sb := c.Sandboxes.Ref("sbx-moved")
	dir := t.TempDir()
	calls := map[string]func() error{
		"exec":        func() error { _, err := sb.Exec(ctx, []string{"x"}, nil); return err },
		"exec stream": func() error { _, err := sb.ExecStream(ctx, []string{"x"}, nil); return err },
		"read":        func() error { _, err := sb.Files.Read(ctx, "/f", ""); return err },
		"read stream": func() error { _, err := sb.Files.ReadStream(ctx, "/f", nil); return err },
		"download":    func() error { _, err := sb.Files.Download(ctx, "/f", filepath.Join(dir, "f"), nil); return err },
		"write":       func() error { _, err := sb.Files.Write(ctx, "/f", "x", ""); return err },
		"resume":      func() error { return sb.Resume(ctx, 0) },
		"reset":       func() error { return sb.Reset(ctx) },
		"kill":        func() error { return sb.Kill(ctx) },
		"connect":     func() error { _, err := sb.Commands.Attach("c", 0).Connect(ctx); return err },
	}
	for name, call := range calls {
		m.reset()
		err := call()
		if e, plain := err.(*APIError); !plain || e.Status != 307 || e.Header.Get("Location") == "" {
			t.Fatalf("%s: want the general *APIError 307, got %T %v", name, err, err)
		}
		if m.total() != 1 {
			t.Fatalf("%s: one request, not retried: %v", name, m.wire())
		}
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("a redirected download left %v", entries)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits != 0 {
		t.Fatalf("the redirect was followed %d times: the API key left the API's origin", hits)
	}
}

func TestEvery3xxIsTheGeneralError(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	for _, status := range []int{300, 301, 302, 303, 304, 307, 308} {
		status := status
		m.on("GET /limits", func(w http.ResponseWriter, _ *http.Request, _ []byte) {
			w.Header().Set("Location", "/x")
			w.WriteHeader(status)
		})
		m.reset()
		_, err := c.Limits(ctx)
		if e, plain := err.(*APIError); !plain || e.Status != status || e.Header.Get("Location") != "/x" {
			t.Fatalf("%d: got %T %v", status, err, err)
		}
		if m.total() != 1 {
			t.Fatalf("%d: %v", status, m.wire())
		}
	}
	if e, plain := classify(&APIError{Status: 302}).(*APIError); !plain || e.Status != 302 {
		t.Fatal("a 3xx has no subclass")
	}
}

func TestConnectingToAStreamThatDoesNotExistIsNotFound(t *testing.T) {
	m := newMock(t)
	sb := m.client(t).Sandboxes.Ref("sbx-1")
	st, err := sb.Commands.Attach("gone", 0).Connect(ctx)
	var nf *NotFoundError
	if st != nil || !errors.As(err, &nf) || nf.Status != 404 || !strings.Contains(err.Error(), "command not found") {
		t.Fatalf("want *NotFoundError, got %v (stream %v)", err, st)
	}
	if got := m.wire(); !reflect.DeepEqual(got, []string{"GET /sandboxes/sbx-1/commands/gone/connect"}) {
		t.Fatalf("wire: %v", got)
	}
	if _, err := sb.Commands.Attach("gone", 0).ConnectFrom(ctx, 3); !IsNotFound(err) {
		t.Fatalf("ConnectFrom: %v", err)
	}
}

func TestResultLeavesAMissingStreamToWait(t *testing.T) {
	m := newMock(t)
	sb := m.client(t).Sandboxes.Ref("sbx-1")
	// The stream is gone but the exit status is still held: Result reports it.
	m.on("GET /sandboxes/sbx-1/commands/bg1/connect", func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		writeJSON(w, 404, map[string]any{"detail": "command not found"})
	})
	res, err := sb.Commands.Attach("bg1", 0).Result(ctx, nil)
	if err != nil || res.Stdout != "" || res.ExitCode != 7 {
		t.Fatalf("result: %v %+v", err, res)
	}
	// Unknown to wait as well: *NotFoundError.
	m.reset()
	if _, err := sb.Commands.Attach("gone", 0).Result(ctx, nil); !IsNotFound(err) {
		t.Fatalf("want *NotFoundError, got %v", err)
	}
	want := []string{"GET /sandboxes/sbx-1/commands/gone/connect", "POST /sandboxes/sbx-1/commands/gone/wait"}
	if got := m.wire(); !reflect.DeepEqual(got, want) {
		t.Fatalf("wire: %v", got)
	}
}

func TestFromSeqZeroIsAPosition(t *testing.T) {
	m := newMock(t)
	cmd := m.client(t).Sandboxes.Ref("sbx-1").Commands.Attach("bg1", 0)
	connectQuery := func() string {
		m.mu.Lock()
		defer m.mu.Unlock()
		for i := len(m.reqs) - 1; i >= 0; i-- {
			if strings.HasSuffix(m.reqs[i].Path, "/connect") {
				return m.reqs[i].Query
			}
		}
		return "?"
	}
	steps := []struct {
		name string
		call func() error
		want string
	}{
		{"ConnectFrom(0)", func() error { return drain(cmd.ConnectFrom(ctx, 0)) }, "from_seq=0"},
		{"Connect", func() error { return drain(cmd.Connect(ctx)) }, ""},
		{"ConnectFrom(17)", func() error { return drain(cmd.ConnectFrom(ctx, 17)) }, "from_seq=17"},
		{"ConnectFrom(-1)", func() error { return drain(cmd.ConnectFrom(ctx, -1)) }, ""},
		{"Result(nil)", func() error { _, err := cmd.Result(ctx, nil); return err }, ""},
		{"Result(zero options)", func() error { _, err := cmd.Result(ctx, &ResultOptions{}); return err }, ""},
		{"Result(FromStart)", func() error { _, err := cmd.Result(ctx, &ResultOptions{FromStart: true}); return err }, "from_seq=0"},
		{"Result(FromSeq 5)", func() error { _, err := cmd.Result(ctx, &ResultOptions{FromSeq: 5}); return err }, "from_seq=5"},
		{"Result(FromSeq 5, FromStart)", func() error {
			_, err := cmd.Result(ctx, &ResultOptions{FromSeq: 5, FromStart: true})
			return err
		}, "from_seq=5"},
	}
	for _, s := range steps {
		if err := s.call(); err != nil || connectQuery() != s.want {
			t.Fatalf("%s: %v, query %q, want %q", s.name, err, connectQuery(), s.want)
		}
	}
}

func dirNames(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return strings.Join(names, ",")
}

func TestFailedDownloadLeavesNothingBehind(t *testing.T) {
	m := newMock(t)
	sb := m.client(t, WithRetries(0)).Sandboxes.Ref("sbx-1")
	dir := t.TempDir()
	dest := filepath.Join(dir, "out.bin")
	if _, err := sb.Files.Download(ctx, "/missing", dest, nil); !IsNotFound(err) {
		t.Fatalf("missing: %v", err)
	}
	if got := dirNames(t, dir); got != "" {
		t.Fatalf("no empty file, no temporary file: %s", got)
	}

	broken := func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		w.Header().Set("Content-Length", "100000")
		w.WriteHeader(200)
		_, _ = w.Write([]byte("partial"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		panic(http.ErrAbortHandler) // the connection breaks mid-body
	}
	m.on("GET /sandboxes/sbx-1/files/stream", broken)
	n, err := sb.Files.Download(ctx, "/big", dest, nil)
	if !IsTransport(err) || n != int64(len("partial")) {
		t.Fatalf("broken download: %v after %d bytes", err, n)
	}
	if got := dirNames(t, dir); got != "" {
		t.Fatalf("no partial file: %s", got)
	}

	if err := os.WriteFile(dest, []byte("previous"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dest, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Files.Download(ctx, "/big", dest, nil); !IsTransport(err) {
		t.Fatalf("broken download over a file: %v", err)
	}
	if kept, _ := os.ReadFile(dest); string(kept) != "previous" || dirNames(t, dir) != "out.bin" {
		t.Fatalf("the file that was there must keep its content: %q, dir %s", kept, dirNames(t, dir))
	}
	if _, err := sb.Files.Download(ctx, "/missing-too", dest, nil); err == nil {
		t.Fatal("still broken")
	}

	m.on("GET /sandboxes/sbx-1/files/stream", nil)
	big := bytes.Repeat([]byte("0123456789"), 1000)
	m.mu.Lock()
	m.files["/big"] = big
	m.mu.Unlock()
	if _, err := sb.Files.Download(ctx, "/missing", dest, nil); !IsNotFound(err) {
		t.Fatalf("missing over a file: %v", err)
	}
	if kept, _ := os.ReadFile(dest); string(kept) != "previous" {
		t.Fatalf("a 404 must not touch the destination: %q", kept)
	}
	if n, err := sb.Files.Download(ctx, "/big", dest, nil); err != nil || n != int64(len(big)) {
		t.Fatalf("download: %v %d", err, n)
	}
	if onDisk, _ := os.ReadFile(dest); !bytes.Equal(onDisk, big) || dirNames(t, dir) != "out.bin" {
		t.Fatalf("after a download: dir %s", dirNames(t, dir))
	}
	if runtime.GOOS != "windows" {
		if fi, _ := os.Stat(dest); fi.Mode().Perm() != 0o640 {
			t.Fatalf("a replaced file keeps its permissions: %v", fi.Mode().Perm())
		}
	}
	if n, err := sb.Files.Download(ctx, "/big", filepath.Join(dir, "new.bin"), nil); err != nil || n != int64(len(big)) || dirNames(t, dir) != "new.bin,out.bin" {
		t.Fatalf("new file: %v, dir %s", err, dirNames(t, dir))
	}

	// A writer is the caller's: written as the bytes arrive.
	var buf bytes.Buffer
	if n, err := sb.Files.Download(ctx, "/big", &buf, nil); err != nil || n != int64(len(big)) || !bytes.Equal(buf.Bytes(), big) {
		t.Fatalf("writer: %v", err)
	}
	m.on("GET /sandboxes/sbx-1/files/stream", broken)
	buf.Reset()
	if _, err := sb.Files.Download(ctx, "/big", &buf, nil); !IsTransport(err) || buf.String() != "partial" {
		t.Fatalf("a writer gets what arrived: %v %q", err, buf.String())
	}
	// A local failure is still not a transport error, and leaves nothing.
	m.on("GET /sandboxes/sbx-1/files/stream", nil)
	if _, err := sb.Files.Download(ctx, "/big", filepath.Join(dir, "no", "such", "dir"), nil); err == nil || IsTransport(err) {
		t.Fatalf("local failure: %v", err)
	}
	if dirNames(t, dir) != "new.bin,out.bin" {
		t.Fatalf("dir %s", dirNames(t, dir))
	}
}

func TestDownloadWritesThroughASymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	m := newMock(t)
	m.files["/f"] = []byte("data")
	dir := t.TempDir()
	real, link := filepath.Join(dir, "real.bin"), filepath.Join(dir, "link.bin")
	if err := os.WriteFile(real, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	if n, err := m.client(t).Sandboxes.Ref("sbx-1").Files.Download(ctx, "/f", link, nil); err != nil || n != 4 {
		t.Fatalf("download: %v %d", err, n)
	}
	fi, err := os.Lstat(link)
	if err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("the link must stay a link: %v", err)
	}
	if got, _ := os.ReadFile(real); string(got) != "data" || dirNames(t, dir) != "link.bin,real.bin" {
		t.Fatalf("the link's target gets the bytes: %q, dir %s", got, dirNames(t, dir))
	}
}

func TestFreezeAnswersThatAreNotTheRecord(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	m.on("POST /sandboxes/sbx-1/freeze", func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		writeJSON(w, 200, map[string]any{"state": "frozen", "status": "already frozen"})
	})
	// "already frozen" is not the record: it is read once.
	info, err := c.Sandboxes.Freeze(ctx, "sbx-1", true)
	if err != nil || info.ID != "sbx-1" || info.TemplateID != "tpl-base" {
		t.Fatalf("by id: %v %+v", err, info)
	}
	if got := m.wire(); !reflect.DeepEqual(got, []string{"POST /sandboxes/sbx-1/freeze", "GET /sandboxes/sbx-1"}) {
		t.Fatalf("wire: %v", got)
	}
	sb := c.Sandboxes.Ref("sbx-1")
	if err := sb.Freeze(ctx, false); err != nil || sb.Region != "westus2" {
		t.Fatalf("handle: %v %+v", err, sb.SandboxInfo)
	}
	// A 202 without wait is a state, not a record: the handle keeps what it knew.
	fz, err := c.Sandboxes.Get(ctx, "sbx-freeze")
	if err != nil {
		t.Fatal(err)
	}
	m.reset()
	if err := fz.Freeze(ctx, false); err != nil || fz.State != "freezing" || fz.TemplateID != "tpl-base" || fz.Region != "westus2" {
		t.Fatalf("202 without wait: %v %+v", err, fz.SandboxInfo)
	}
	if got := m.wire(); !reflect.DeepEqual(got, []string{"POST /sandboxes/sbx-freeze/freeze"}) {
		t.Fatalf("no read without wait: %v", got)
	}
	ref := c.Sandboxes.Ref("sbx-freeze")
	if err := ref.Freeze(ctx, false); err != nil || ref.State != "freezing" || ref.TemplateID != "" {
		t.Fatalf("202 on a ref handle: %v %+v", err, ref.SandboxInfo)
	}
	by, err := c.Sandboxes.Freeze(ctx, "sbx-freeze", false)
	if err != nil || by.ID != "sbx-freeze" || by.State != "freezing" {
		t.Fatalf("by id without wait, as in 0.2: %v %+v", err, by)
	}
}

func TestUnchangedFor02Callers(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	sb, err := c.Sandboxes.Create(ctx, CreateOptions{Template: "py312", Timeout: 3600})
	if err != nil || string(m.last().Body) != `{"templateName":"py312","timeout":3600}` {
		t.Fatalf("create: %v %s", err, m.last().Body)
	}
	if err := sb.Resume(ctx, 600); err != nil || string(m.last().Body) != `{"timeout":600}` {
		t.Fatalf("resume: %s", m.last().Body)
	}
	if err := sb.Resume(ctx, 0); err != nil || string(m.last().Body) != `{}` {
		t.Fatalf("resume(0): %s", m.last().Body)
	}
	if err := sb.SetTimeout(ctx, 0); err != nil || string(m.last().Body) != `{"timeout":0}` {
		t.Fatalf("set timeout: %s", m.last().Body)
	}
	if err := sb.Reset(ctx); err != nil || len(m.last().Body) != 0 || m.last().Query != "" || m.last().Header.Get("Content-Type") != "" {
		t.Fatalf("reset: %q", m.last().Body)
	}
	if _, err := sb.Exec(ctx, ShellCommand("x"), nil); err != nil || string(m.last().Body) != `{"command":["/bin/sh","-c","x"],"timeout":60}` {
		t.Fatalf("exec: %s", m.last().Body)
	}
	if _, err := c.Templates.Grant(ctx, "tpl-1", "bob", &GrantOptions{Perm: "write", Reason: "r"}); err != nil ||
		string(m.last().Body) != `{"perm":"write","reason":"r"}` {
		t.Fatalf("grant: %s", m.last().Body)
	}
	if _, err := c.Templates.Build(ctx, TemplateBuildRequest{Name: "n", Image: "i", CPUCount: 2}); err != nil ||
		string(m.last().Body) != `{"name":"n","image":"i","cpuCount":2}` {
		t.Fatalf("build: %s", m.last().Body)
	}
	cmd := sb.Commands.Attach("bg1", 4242)
	if err := drain(cmd.Connect(ctx)); err != nil || m.last().Query != "" {
		t.Fatalf("connect: %q", m.last().Query)
	}
}
