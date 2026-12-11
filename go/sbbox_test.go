package sbbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

var ctx = context.Background()

func TestNewKeyResolution(t *testing.T) {
	t.Setenv("SBBOX_API_KEY", "")
	t.Setenv("GSK_API_KEY", "")
	t.Setenv("SBBOX_BASE_URL", "")
	if _, err := New(); err == nil || !strings.Contains(err.Error(), "SBBOX_API_KEY") || !strings.Contains(err.Error(), "GSK_API_KEY") {
		t.Fatalf("want missing-key error naming both vars, got %v", err)
	}
	t.Setenv("GSK_API_KEY", "gsk-env")
	c, err := New()
	if err != nil || c.apiKey != "gsk-env" || c.BaseURL() != defaultBaseURL {
		t.Fatalf("env fallback: %v %+v", err, c)
	}
	t.Setenv("SBBOX_API_KEY", "gsk-primary")
	t.Setenv("SBBOX_BASE_URL", "https://example.test/api/sb-box/v1/")
	c, _ = New()
	if c.apiKey != "gsk-primary" || c.BaseURL() != "https://example.test/api/sb-box/v1" {
		t.Fatalf("precedence: %+v", c)
	}
	c, _ = New(WithAPIKey("gsk-arg"), WithBaseURL("http://x"), WithUserAgentSuffix("myapp/1"))
	if c.apiKey != "gsk-arg" || !strings.HasSuffix(c.userAgent(), " myapp/1") {
		t.Fatalf("args: %+v %s", c, c.userAgent())
	}
}

func TestAuthAndUserAgent(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	if _, err := c.Limits(ctx); err != nil {
		t.Fatal(err)
	}
	r := m.last()
	if r.Header.Get("X-Api-Key") != testKey || !strings.HasPrefix(r.Header.Get("User-Agent"), "sbbox-go-sdk/"+Version+" ") {
		t.Fatalf("headers: %v", r.Header)
	}
	bad := m.client(t, WithAPIKey("gsk-wrong"))
	_, err := bad.Limits(ctx)
	if !IsAuthentication(err) || Status(err) != 401 {
		t.Fatalf("want 401 AuthenticationError, got %v", err)
	}
}

func TestAccountEndpointsAndRetry(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	reg, err := c.Regions(ctx) // first answer is a 503 → retried
	if err != nil || reg.Default != "westus2" || len(reg.Regions) != 2 {
		t.Fatalf("regions: %v %+v", err, reg)
	}
	if n := m.count("GET", "/regions"); n != 2 {
		t.Fatalf("want 2 attempts, got %d", n)
	}
	lim, _ := c.Limits(ctx)
	if lim.Plan != "plus" || lim.Limits.MaxConcurrentSandboxes != 20 || lim.Usage.RunningSandboxes != 1 {
		t.Fatalf("limits: %+v", lim)
	}
	u, err := c.Usage(ctx, 7)
	if err != nil || m.last().Query != "days=7" || u.Direct.Credits != 1.5 || len(u.Daily) != 1 || u.Daily[0].Direct.RunSec != 60 || u.Daily[0].Day != "20261104" || len(u.Raw) == 0 {
		t.Fatalf("usage: %v %+v", err, u)
	}
}

func TestNoRetryOnServerErrorForCreate(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	_, err := c.Sandboxes.Create(ctx, CreateOptions{Template: "boom"})
	if !IsServerError(err) {
		t.Fatalf("want ServerError, got %v", err)
	}
	if strings.Contains(err.Error(), "gsk-leaked") || !strings.Contains(err.Error(), "gsk-REDACTED") {
		t.Fatalf("key not redacted: %v", err)
	}
	if n := m.count("POST", "/sandboxes"); n != 1 {
		t.Fatalf("create must not retry, got %d attempts", n)
	}
}

func TestTemplates(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	b, err := c.Templates.Build(ctx, TemplateBuildRequest{Name: "n", Image: "python:3.12", CPUCount: 2, MemoryMB: 4096})
	if err != nil || b.TemplateID != "tpl-new" || b.Status != "building" {
		t.Fatalf("build: %v %+v", err, b)
	}
	body := m.lastBody(t)
	if body["image"] != "python:3.12" || body["cpuCount"] != float64(2) || body["memoryMB"] != float64(4096) {
		t.Fatalf("build body: %v", body)
	}
	tpl, err := c.Templates.WaitReady(ctx, "tpl-new", time.Minute, 5*time.Millisecond)
	if err != nil || tpl.Status != "ready" || tpl.CPUCount != 2 {
		t.Fatalf("wait: %v %+v", err, tpl)
	}
	if n := m.count("GET", "/templates/tpl-new"); n != 3 {
		t.Fatalf("want 3 polls, got %d", n)
	}
	_, err = c.Templates.WaitReady(ctx, "tpl-bad", time.Minute, time.Millisecond)
	var be *TemplateBuildError
	if !errors.As(err, &be) || be.BuildError == "" || strings.Contains(err.Error(), "gsk-secret") {
		t.Fatalf("want TemplateBuildError (redacted), got %v", err)
	}
	if _, err := c.Templates.Build(ctx, TemplateBuildRequest{Name: "x"}); !IsValidation(err) || Status(err) != 422 {
		t.Fatalf("422 → ValidationError: %v", err)
	}
	_, err = c.Templates.Build(ctx, TemplateBuildRequest{Image: "i", CPUCount: 99})
	var le *LimitError
	if !errors.As(err, &le) || le.Code != "sb_box_spec_limit" || le.Limit() != 4 || le.Requested() != 99 || le.Plan() != "plus" {
		t.Fatalf("spec limit: %v", err)
	}
	list, err := c.Templates.List(ctx)
	if err != nil || len(list) != 1 || list[0].Namespace != "private" || !list[0].IsOwner {
		t.Fatalf("list: %v %+v", err, list)
	}
	sh, _ := c.Templates.Shared(ctx)
	if len(sh) != 1 || sh[0].ID != "tpl-s" {
		t.Fatalf("shared: %+v", sh)
	}
	if err := c.Templates.Delete(ctx, "tpl-1"); err != nil {
		t.Fatal(err)
	}
	g, err := c.Templates.Grant(ctx, "tpl-1", "bob", nil)
	if err != nil || g.Permission != "read" || m.lastBody(t)["perm"] != "read" {
		t.Fatalf("grant default read: %v %+v", err, g)
	}
	g, _ = c.Templates.Grant(ctx, "tpl-1", "bob", &GrantOptions{Perm: "write"})
	if g.Permission != "write" {
		t.Fatalf("grant write: %+v", g)
	}
	gs, _ := c.Templates.Grants(ctx, "tpl-1")
	if len(gs) != 1 || gs[0].GranteeID != "bob" {
		t.Fatalf("grants: %+v", gs)
	}
	if err := c.Templates.Revoke(ctx, "tpl-1", "bob"); err != nil || m.last().Method != "DELETE" {
		t.Fatalf("revoke: %v", err)
	}
	_, err = c.Templates.Get(ctx, "tpl-gone")
	var rr *RegionRetiredError
	if !errors.As(err, &rr) || !IsNotFound(err) || !IsRegionRetired(err) || rr.Region() != "eastus" {
		t.Fatalf("region retired: %v", err)
	}
}

func TestSandboxLifecycle(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	sb, err := c.Sandboxes.Create(ctx, CreateOptions{Timeout: 300, OnTimeout: "kill", Metadata: map[string]string{"a": "b"}, EnvVars: map[string]string{"X": "1"},
		Network: &Network{AllowOut: []string{"pypi.org"}}})
	if err != nil {
		t.Fatal(err)
	}
	body := m.lastBody(t)
	if body["templateName"] != "base" || body["timeout"] != float64(300) || body["lifecycle"].(map[string]any)["onTimeout"] != "kill" ||
		body["metadata"].(map[string]any)["a"] != "b" || body["envVars"].(map[string]any)["X"] != "1" || body["network"].(map[string]any)["allowOut"].([]any)[0] != "pypi.org" {
		t.Fatalf("create body: %v", body)
	}
	if _, ok := body["timeoutMs"]; ok {
		t.Fatal("timeoutMs must never be sent")
	}
	if sb.ID != "sbx-1" || sb.State != "running" || sb.TrafficAccessToken != "tok" || sb.Metadata["k"] != "v" || len(sb.Versions) != 1 {
		t.Fatalf("record: %+v", sb.SandboxInfo)
	}
	if got := sb.PortURL(8080); got != "https://8080-sbx-1.sandbox.example.test" {
		t.Fatalf("port url: %s", got)
	}
	_, _ = c.Sandboxes.Create(ctx, CreateOptions{TemplateID: "tpl-9", Template: "ignored"})
	if b := m.lastBody(t); b["templateId"] != "tpl-9" || b["templateName"] != nil {
		t.Fatalf("templateId precedence: %v", b)
	}

	rows, err := c.Sandboxes.List(ctx, "running", "frozen")
	if err != nil || m.last().Query != "state=running%2Cfrozen" || len(rows) != 1 || rows[0].TemplateID != "tpl-base" || rows[0].PortURLFor(80) != "https://80-sbx-1.x" {
		t.Fatalf("list: %v %q %+v", err, m.last().Query, rows)
	}
	_, _ = c.Sandboxes.List(ctx)
	if m.last().Query != "" {
		t.Fatalf("list without state must send no query, got %q", m.last().Query)
	}
	sh, _ := c.Sandboxes.Shared(ctx)
	if len(sh) != 1 || sh[0].State != "frozen" {
		t.Fatalf("shared: %+v", sh)
	}
	got, err := c.Sandboxes.Get(ctx, "sbx-1")
	if err != nil || got.ID != "sbx-1" || got.Commands == nil || got.Files == nil || got.Pty == nil {
		t.Fatalf("get: %v %+v", err, got)
	}
	_, err = c.Sandboxes.Get(ctx, "sbx-killed")
	if !IsNotFound(err) || IsRegionRetired(err) {
		t.Fatalf("killed → NotFoundError: %v", err)
	}

	if err := sb.Freeze(ctx, true); err != nil || sb.State != "frozen" {
		t.Fatalf("freeze 200: %v %s", err, sb.State)
	}
	if err := sb.Resume(ctx, 120); err != nil || sb.State != "running" || m.lastBody(t)["timeout"] != float64(120) {
		t.Fatalf("resume: %v", err)
	}
	_ = sb.Resume(ctx, 0)
	if len(m.lastBody(t)) != 0 {
		t.Fatalf("resume without timeout must send {}: %v", m.lastBody(t))
	}
	if err := sb.Rollback(ctx, 0); err != nil || m.lastBody(t)["version"] != float64(0) {
		t.Fatalf("rollback: %v", err)
	}
	if err := sb.Rollback(ctx, 5); !IsValidation(err) {
		t.Fatalf("rollback bad version → 400 ValidationError: %v", err)
	} else if e := unwrap(err); e.Message != "unknown version" || e.Fields["reason"] != "no_such_version" {
		t.Fatalf("error-shape parsing: %+v", e)
	}
	clone, err := sb.Clone(ctx, 0, map[string]string{"c": "d"})
	if err != nil || clone.ID != "sbx-clone" {
		t.Fatalf("clone: %v", err)
	}
	if n := m.count("POST", "/sandboxes/sbx-1/clone"); n != 3 {
		t.Fatalf("clone must honour Retry-After on 503, got %d attempts", n)
	}
	if err := sb.SetTimeout(ctx, 0); err != nil || m.lastBody(t)["timeout"] != float64(0) {
		t.Fatalf("set timeout 0: %v", err)
	}
	if err := sb.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	ms, err := sb.Metrics(ctx, 10, 20)
	if err != nil || len(ms) != 1 || ms[0].CPUUsedPct != 12.5 || m.last().Query != "end=20&start=10" {
		t.Fatalf("metrics: %v %+v %q", err, ms, m.last().Query)
	}
	g, err := c.Sandboxes.Grant(ctx, "sbx-1", "bob", &GrantOptions{Perm: "write", ExpiresAt: "2027-01-01T00:00:00Z"})
	if err != nil || g.SandboxID != "sbx-1" || g.ExpiresAt != "2027-01-01T00:00:00Z" {
		t.Fatalf("grant: %v %+v", err, g)
	}
	gs, _ := c.Sandboxes.Grants(ctx, "sbx-1")
	if len(gs) != 1 || gs[0].Permission != "write" {
		t.Fatalf("grants: %+v", gs)
	}
	if err := c.Sandboxes.Revoke(ctx, "sbx-1", "bob"); err != nil {
		t.Fatal(err)
	}
	if err := sb.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sb.Kill(ctx); err != nil || m.last().Method != "DELETE" || m.last().Path != "/sandboxes/sbx-1" {
		t.Fatalf("kill: %v", err)
	}
}

func TestFreeze202Polls(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	start := time.Now()
	info, err := c.Sandboxes.Freeze(ctx, "sbx-freeze", true)
	if err != nil || info.State != "frozen" {
		t.Fatalf("freeze wait: %v %+v", err, info)
	}
	if n := m.count("GET", "/sandboxes/sbx-freeze"); n != 3 {
		t.Fatalf("want 3 polls, got %d", n)
	}
	if time.Since(start) < 4*time.Second {
		t.Fatalf("poll interval should be 2s, took %s", time.Since(start))
	}
	m2 := newMock(t)
	info, err = m2.client(t).Sandboxes.Freeze(ctx, "sbx-freeze", false)
	if err != nil || info.State != "freezing" || info.ID != "sbx-freeze" || m2.count("GET", "/sandboxes/sbx-freeze") != 0 {
		t.Fatalf("freeze no-wait: %v %+v", err, info)
	}
}

func TestFreezeWaitToleratesRunning(t *testing.T) {
	old := freezePollInterval
	freezePollInterval = 10 * time.Millisecond
	t.Cleanup(func() { freezePollInterval = old })

	m := newMock(t)
	m.freezeStates = []string{"running", "freezing", "frozen"}
	info, err := m.client(t).Sandboxes.Freeze(ctx, "sbx-freeze", true)
	if err != nil || info.State != "frozen" {
		t.Fatalf("freeze wait through running: %v %+v", err, info)
	}
	if n := m.count("GET", "/sandboxes/sbx-freeze"); n != 3 {
		t.Fatalf("want 3 polls, got %d", n)
	}

	m2 := newMock(t)
	m2.freezeStates = []string{"freezing", "failed"}
	_, err = m2.client(t).Sandboxes.Freeze(ctx, "sbx-freeze", true)
	var ce *ConflictError
	if !errors.As(err, &ce) || !strings.Contains(ce.Error(), `"failed"`) {
		t.Fatalf("want ConflictError naming failed, got %v", err)
	}
	if n := m2.count("GET", "/sandboxes/sbx-freeze"); n != 2 {
		t.Fatalf("want 2 polls before failure, got %d", n)
	}
}

func TestErrorMapping(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	_, err := c.Sandboxes.Create(ctx, CreateOptions{Template: "nocredits"})
	var ic *InsufficientCreditsError
	if !errors.As(err, &ic) || !IsInsufficientCredits(err) || ic.Balance() != -3.5 || ic.Code != "sb_box_insufficient_credits" {
		t.Fatalf("402: %v", err)
	}
	_, err = c.Sandboxes.Create(ctx, CreateOptions{Template: "needplan"})
	var pr *PlanRequiredError
	if !errors.As(err, &pr) || !IsPlanRequired(err) || pr.Plan() != "plus" || pr.Upgrade() != "https://x/upgrade" {
		t.Fatalf("403 plan: %v", err)
	}
	_, err = c.Sandboxes.Create(ctx, CreateOptions{Template: "toomany"})
	var le *LimitError
	if !errors.As(err, &le) || !IsLimit(err) || le.Limit() != 1 || le.Current() != 1 || le.Plan() != "free" {
		t.Fatalf("409 limit: %v", err)
	}
	_, err = c.Sandboxes.Resume(ctx, "sbx-expired", 0)
	var me *MemoryExpiredError
	if !errors.As(err, &me) || !IsMemoryExpired(err) || me.Code != "memory_expired" || len(me.Recovery()) != 1 || me.Recovery()[0] != "reset" {
		t.Fatalf("428: %v", err)
	}
	_, err = c.Sandboxes.Reset(ctx, "sbx-lost")
	var de *DiskLostError
	if !IsDiskLost(err) || Status(err) != 410 || !errors.As(err, &de) || len(de.Recovery()) != 1 || de.Recovery()[0] != "rollback" || de.Resumable() == nil || *de.Resumable() {
		t.Fatalf("410: %v", err)
	}
	if e := unwrap(err); e.RequestID != "" && e.Detail == nil {
		t.Fatalf("detail kept: %+v", e)
	}
	if Status(errors.New("plain")) != 0 || IsNotFound(nil) {
		t.Fatal("non-SDK errors classify as nothing")
	}
	if Redact("key gsk-abc.def_1 here") != "key gsk-REDACTED here" {
		t.Fatal("redact")
	}
}

func TestExecAndStream(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	res, err := sb.Exec(ctx, []string{"echo", "hi"}, &ExecOptions{Cwd: "/tmp", User: "root", Env: map[string]string{"A": "1"}, Timeout: 5})
	if err != nil || res.ExitCode != 0 || !strings.Contains(res.Stdout, "cwd=/tmp user=root") {
		t.Fatalf("exec: %v %+v", err, res)
	}
	b := m.lastBody(t)
	if b["timeout"] != float64(5) || b["envVars"].(map[string]any)["A"] != "1" || b["command"].([]any)[1] != "hi" {
		t.Fatalf("exec body: %v", b)
	}
	_, _ = sb.Exec(ctx, []string{"echo"}, nil)
	if m.lastBody(t)["timeout"] != float64(60) {
		t.Fatal("default timeout 60")
	}
	res, err = sb.Exec(ctx, []string{"false"}, nil)
	if err != nil || res.ExitCode != 1 || res.Stderr != "nope\n" {
		t.Fatalf("non-zero exit is data: %v %+v", err, res)
	}
	_, err = sb.Exec(ctx, ShellCommand("sleep 999"), &ExecOptions{Timeout: 1})
	var te *CommandTimeoutError
	if !errors.As(err, &te) || !IsCommandTimeout(err) || !te.Killed() || te.Fields["stage"] != "timeout" {
		t.Fatalf("408: %v", err)
	}

	st, err := sb.ExecStream(ctx, []string{"echo", "hi"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	var out string
	exit := -1
	for ev, ok := st.Next(); ok; ev, ok = st.Next() {
		kinds = append(kinds, ev.Kind)
		switch ev.Kind {
		case "execId":
			if ev.ExecID != "e1" {
				t.Fatalf("execId: %+v", ev)
			}
		case "stdout", "stderr":
			out += ev.Kind + ":" + ev.Data + ";"
		case "exit":
			exit = ev.ExitCode
		}
	}
	if st.Err() != nil || strings.Join(kinds, ",") != "execId,stdout,stderr,exit" || out != "stdout:hello\n;stderr:warn;" || exit != 3 {
		t.Fatalf("stream: %v %v %q %d", st.Err(), kinds, out, exit)
	}
	st, _ = sb.ExecStream(ctx, []string{"explode"}, nil)
	var last ExecEvent
	for ev, ok := st.Next(); ok; ev, ok = st.Next() {
		last = ev
	}
	if last.Kind != "error" || last.Data != "spawn failed" || last.Stage != "start" {
		t.Fatalf("error event: %+v", last)
	}
}

func TestRunCode(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	r, err := sb.RunCode(ctx, "1+1", nil)
	if err != nil || r.Stdout != "x\n" || r.ExecutionCount != 1 || r.Error != nil || len(r.Results) != 1 || !bytes.Contains(r.Results[0], []byte(`"isMainResult":true`)) {
		t.Fatalf("run-code: %v %+v", err, r)
	}
	b := m.lastBody(t)
	if b["language"] != "python" || b["timeout"] != float64(60) {
		t.Fatalf("defaults: %v", b)
	}
	_, _ = sb.RunCode(ctx, "x", &RunCodeOptions{Language: "js", ContextID: "ctx1", Images: "omit", Timeout: 9})
	b = m.lastBody(t)
	if b["language"] != "js" || b["contextId"] != "ctx1" || b["images"] != "omit" || b["timeout"] != float64(9) {
		t.Fatalf("options: %v", b)
	}
	r, err = sb.RunCode(ctx, "1/0", nil)
	if err != nil || r.Error == nil || r.Error.Name != "ZeroDivisionError" {
		t.Fatalf("interpreter error is data: %v %+v", err, r)
	}
	_, err = sb.RunCode(ctx, "unavailable", nil)
	var iu *InterpreterUnavailableError
	if !errors.As(err, &iu) || iu.Message != "interpreter unavailable" {
		t.Fatalf("409 interpreter: %v", err)
	}
}

func TestBackgroundCommands(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	bg, err := sb.Commands.Start(ctx, []string{"cat"}, &StartOptions{Cwd: "/w"})
	if err != nil || bg.ExecID != "bg1" || bg.PID != 4242 || m.lastBody(t)["cwd"] != "/w" {
		t.Fatalf("start: %v %+v", err, bg)
	}
	n, err := bg.Input(ctx, "hello")
	if err != nil || n != 5 {
		t.Fatalf("input: %v %d", err, n)
	}
	if err := bg.Close(ctx); err != nil {
		t.Fatal(err)
	}
	code, err := bg.Wait(ctx)
	if err != nil || code != 7 {
		t.Fatalf("wait: %v %d", err, code)
	}
	st, err := bg.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []ExecEvent
	for {
		ev, ok := st.Next()
		if !ok {
			break
		}
		got = append(got, ev)
	}
	if st.Err() != nil || len(got) != 4 ||
		got[0].Kind != "stdout" || got[0].Data != "bg out" || got[0].Seq != 1 ||
		got[1].Kind != "stderr" || got[1].Seq != 2 ||
		got[2].Kind != "gap" || !strings.HasPrefix(got[2].Data, "output gap") ||
		got[3].Kind != "done" || got[3].Data != "disconnected" {
		t.Fatalf("connect events: %+v err=%v", got, st.Err())
	}
	if m.connectFromSeq != "" {
		t.Fatalf("plain Connect must not send from_seq, got %q", m.connectFromSeq)
	}
	st2, err := bg.ConnectFrom(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	st2.Close()
	if m.connectFromSeq != "2" {
		t.Fatalf("ConnectFrom(2) sent from_seq=%q", m.connectFromSeq)
	}
	if _, err := sb.Commands.Attach("gone", 1).Connect(ctx); !IsNotFound(err) {
		t.Fatalf("reaped → NotFound: %v", err)
	}
	list, _ := sb.Commands.List(ctx)
	if len(list) != 1 || list[0].PID != 4242 {
		t.Fatalf("list: %+v", list)
	}
	if err := bg.Kill(ctx, 0); err != nil || m.lastBody(t)["signal"] != float64(9) || m.lastBody(t)["pid"] != float64(4242) {
		t.Fatalf("kill default signal: %v", err)
	}
	if err := sb.Commands.Kill(ctx, 4242, 15); err != nil || m.lastBody(t)["signal"] != float64(15) {
		t.Fatalf("kill 15: %v", err)
	}
	if err := sb.Commands.SendStdin(ctx, 4242, "q\n"); err != nil || m.lastBody(t)["data"] != "q\n" {
		t.Fatalf("send-stdin: %v", err)
	}
}

func TestFiles(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	data := []byte{0, 1, 2, 0xff, 'h', 'i'}
	n, err := sb.Files.Write(ctx, "/tmp/bin", data, "")
	if err != nil || n != int64(len(data)) || m.last().Query != "path=%2Ftmp%2Fbin" {
		t.Fatalf("write bytes: %v %d %q", err, n, m.last().Query)
	}
	got, err := sb.Files.Read(ctx, "/tmp/bin", "")
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("round trip: %v %v", err, got)
	}
	if _, err := sb.Files.Write(ctx, "/tmp/t.txt", "héllo", "root"); err != nil || !strings.Contains(m.last().Query, "user=root") {
		t.Fatalf("write string: %v", err)
	}
	s, _ := sb.Files.ReadText(ctx, "/tmp/t.txt", "")
	if s != "héllo" {
		t.Fatalf("read text: %q", s)
	}
	if _, err := sb.Files.Write(ctx, "/tmp/r", strings.NewReader("reader"), ""); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if n, err := sb.Files.ReadTo(ctx, "/tmp/r", "", &buf); err != nil || n != 6 || buf.String() != "reader" {
		t.Fatalf("read to: %v %d %q", err, n, buf.String())
	}
	if _, err := sb.Files.Write(ctx, "/x", 42, ""); err == nil {
		t.Fatal("unsupported type must error")
	}
	if _, err := sb.Files.Read(ctx, "/nope", ""); !IsNotFound(err) {
		t.Fatalf("missing file: %v", err)
	}
	ls, err := sb.Files.List(ctx, "", "")
	if err != nil || len(ls) != 2 || !ls[1].IsDir || ls[0].Size != 5 || m.last().Query != "path=%2F" {
		t.Fatalf("list: %v %+v", err, ls)
	}
	ls, err = sb.Files.List(ctx, "/missing", "")
	if err != nil || len(ls) != 0 {
		t.Fatalf("missing dir is empty: %v %+v", err, ls)
	}
}

func TestPty(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	p, err := sb.Pty.Open(ctx, nil)
	if err != nil || p.ExecID != "pty1" || p.PID != 99 {
		t.Fatalf("open: %v %+v", err, p)
	}
	b := m.lastBody(t)
	if b["rows"] != float64(24) || b["cols"] != float64(80) || b["command"].([]any)[0] != "/bin/bash" {
		t.Fatalf("defaults: %v", b)
	}
	if err := p.Input(ctx, []byte("ls\n")); err != nil {
		t.Fatalf("input: %v", err)
	}
	if err := p.Resize(ctx, 50, 100); err != nil || m.lastBody(t)["cols"] != float64(100) {
		t.Fatalf("resize: %v", err)
	}
	st, err := p.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ev, _ := st.Next()
	if ev.Data != "$ " {
		t.Fatalf("data: %+v", ev)
	}
	ev, _ = st.Next()
	if !ev.Exit || ev.Reason != "eof" {
		t.Fatalf("exit: %+v", ev)
	}
	if _, ok := st.Next(); ok {
		t.Fatal("stream must end after exit")
	}
	if err := p.Kill(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPtyWebSocket(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	ws, err := sb.Pty.ConnectWS(ctx, &PtyOptions{Rows: 40, Cols: 120})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	ev, ok := ws.Next() // ping is answered transparently first
	if !ok || ev.Data != "$ " {
		t.Fatalf("first: %+v %v", ev, ok)
	}
	ev, _ = ws.Next()
	if len(ev.Data) != 300 {
		t.Fatalf("large frame: %d", len(ev.Data))
	}
	if err := ws.Input("echo hi\n"); err != nil {
		t.Fatal(err)
	}
	ev, _ = ws.Next()
	if ev.Data != "echo hi\n" {
		t.Fatalf("echo: %+v", ev)
	}
	if err := ws.Resize(10, 20); err != nil {
		t.Fatal(err)
	}
	if ev, _ = ws.Next(); ev.Data != "resized" {
		t.Fatalf("resize: %+v", ev)
	}
	if err := ws.Kill(); err != nil {
		t.Fatal(err)
	}
	ev, ok = ws.Next()
	if !ok || !ev.Exit || ev.ExitCode != 130 {
		t.Fatalf("exit: %+v %v", ev, ok)
	}
	if _, ok := ws.Next(); ok {
		t.Fatal("closed after exit")
	}
	bad := m.client(t, WithAPIKey("gsk-nope"))
	sbBad, _ := bad.Sandboxes.Get(ctx, "sbx-1")
	if sbBad != nil {
		t.Fatal("unexpected")
	}
	sbBad = bad.Sandboxes.handle(&SandboxInfo{ID: "sbx-1"})
	if _, err := sbBad.Pty.ConnectWS(ctx, nil); !IsAuthentication(err) {
		t.Fatalf("ws 401: %v", err)
	}
}

func TestSSEParser(t *testing.T) {
	r := newSSEReader(nopCloser{strings.NewReader("event: a\ndata: {\"x\":1}\ndata: {\"y\":2}\nid: 7\n\n: keepalive\n\ndata:bare\n")})
	ev, err := r.next()
	if err != nil || ev.Event != "a" || ev.Data != "{\"x\":1}\n{\"y\":2}" || ev.ID != "7" {
		t.Fatalf("multi-line: %+v %v", ev, err)
	}
	ev, err = r.next()
	if err != nil || ev.Data != "bare" || ev.Event != "" {
		t.Fatalf("eof-terminated: %+v %v", ev, err)
	}
	if _, err := r.next(); err == nil {
		t.Fatal("want EOF")
	}
}

type nopCloser struct{ *strings.Reader }

func (nopCloser) Close() error { return nil }

func TestMetadataValidation(t *testing.T) {
	m := newMock(t)
	_, err := m.client(t).Sandboxes.Create(ctx, CreateOptions{Metadata: map[string]string{" ": "v"}})
	if err == nil || m.count("POST", "/sandboxes") != 0 {
		t.Fatalf("empty metadata key must fail client-side: %v", err)
	}
}

// ---------- 0.2: transport ----------

// recordingRT forwards to the default transport and records what went through.
type recordingRT struct {
	mu        sync.Mutex
	paths     []string
	deadlines []time.Duration // time left on the request context; 0 = none
}

func (r *recordingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	left := time.Duration(0)
	if dl, ok := req.Context().Deadline(); ok {
		left = time.Until(dl)
	}
	r.mu.Lock()
	r.paths = append(r.paths, req.URL.Path)
	r.deadlines = append(r.deadlines, left)
	r.mu.Unlock()
	return http.DefaultTransport.RoundTrip(req)
}

func (r *recordingRT) lastDeadline() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deadlines[len(r.deadlines)-1]
}

func (r *recordingRT) uniquePaths(trim string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for _, p := range r.paths {
		p = strings.TrimPrefix(p, trim)
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

// failingRT answers GETs from the mock and fails everything else with err,
// without going through net/http's transport (no httptrace events).
type failingRT struct{ err error }

func (f failingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet {
		return http.DefaultTransport.RoundTrip(req)
	}
	return nil, f.err
}

func TestDefaultHeadersRideEveryRequest(t *testing.T) {
	m := newMock(t)
	c := m.client(t, WithDefaultHeaders(map[string]string{"X-Trace": "t-1"}))
	sb, err := c.Sandboxes.Get(ctx, "sbx-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Exec(ctx, []string{"echo", "hi"}, nil); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.reqs) != 2 {
		t.Fatalf("want 2 requests, got %d", len(m.reqs))
	}
	for _, r := range m.reqs {
		if r.Header.Get("X-Trace") != "t-1" || r.Header.Get("X-Api-Key") != testKey {
			t.Fatalf("headers of %s: %v", r.Path, r.Header)
		}
	}
}

func TestDefaultHeadersCannotReplaceSDKHeaders(t *testing.T) {
	for _, name := range []string{"X-Api-Key", "user-agent"} {
		_, err := New(WithAPIKey(testKey), WithDefaultHeaders(map[string]string{name: "x"}))
		if err == nil || !strings.Contains(err.Error(), "WithDefaultHeaders") {
			t.Fatalf("%s: want a construction error, got %v", name, err)
		}
	}
}

func TestRequestHookRunsOnEveryRequest(t *testing.T) {
	m := newMock(t)
	n := 0
	c := m.client(t, WithRequestHook(func(r *http.Request) error {
		n++
		r.Header.Set("X-Stamp", fmt.Sprint(n))
		return nil
	}))
	sb, err := c.Sandboxes.Get(ctx, "sbx-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Files.List(ctx, "/tmp", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Regions(ctx); err != nil { // one 503, then retried: the hook sees both attempts
		t.Fatal(err)
	}
	ws, err := sb.Pty.ConnectWS(ctx, &PtyOptions{Rows: 40})
	if err != nil {
		t.Fatal(err)
	}
	ws.Close()
	m.mu.Lock()
	var stamps []string
	for _, r := range m.reqs {
		stamps = append(stamps, r.Header.Get("X-Stamp"))
	}
	m.mu.Unlock()
	if strings.Join(stamps, ",") != "1,2,3,4,5" {
		t.Fatalf("stamps: %v", stamps)
	}

	boom := errors.New("no credential")
	c = m.client(t, WithRequestHook(func(*http.Request) error { return boom }))
	before := len(m.reqs)
	if _, err := c.Limits(ctx); !errors.Is(err, boom) || IsTransport(err) {
		t.Fatalf("hook error must fail the call: %v", err)
	}
	if len(m.reqs) != before {
		t.Fatal("nothing may be sent when the hook fails")
	}
}

func TestTwoPoolsByDefaultAndSizedByLimits(t *testing.T) {
	c, err := New(WithAPIKey(testKey))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.http == c.long || c.http.Transport == c.long.Transport {
		t.Fatal("short and long calls must not share a pool by default")
	}
	if cap(c.gate.sem) != 100 || cap(c.longGate.sem) != 200 || c.poolTimeout != 15*time.Second {
		t.Fatalf("defaults: %d %d %s", cap(c.gate.sem), cap(c.longGate.sem), c.poolTimeout)
	}
	for _, h := range []*http.Client{c.http, c.long} {
		tr := h.Transport.(*http.Transport)
		if tr.MaxIdleConns != 20 || tr.MaxIdleConnsPerHost != 20 {
			t.Fatalf("idle defaults: %d %d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
		}
	}
	c, _ = New(WithAPIKey(testKey), WithPoolLimits(PoolLimits{MaxConns: 7, MaxIdleConns: 3}), WithLongPoolLimits(PoolLimits{MaxConns: 9}), WithPoolTimeout(3*time.Second))
	if cap(c.gate.sem) != 7 || cap(c.longGate.sem) != 9 || c.poolTimeout != 3*time.Second ||
		c.http.Transport.(*http.Transport).MaxIdleConnsPerHost != 3 || c.long.Transport.(*http.Transport).MaxIdleConnsPerHost != 20 {
		t.Fatalf("sized: %d %d %s", cap(c.gate.sem), cap(c.longGate.sem), c.poolTimeout)
	}

	// A supplied client carries both kinds of call, and pooling is the caller's …
	mine := &http.Client{}
	c, _ = New(WithAPIKey(testKey), WithHTTPClient(mine))
	if c.http != mine || c.long != mine || c.gate != nil || c.longGate != nil {
		t.Fatalf("supplied client: %+v", c)
	}
	// … unless a limit is asked for.
	c, _ = New(WithAPIKey(testKey), WithHTTPClient(mine), WithLongPoolLimits(PoolLimits{MaxConns: 5}))
	if c.gate != nil || cap(c.longGate.sem) != 5 {
		t.Fatal("explicit limit on a supplied client")
	}
	long := &http.Client{}
	c, _ = New(WithAPIKey(testKey), WithLongHTTPClient(long))
	if c.long != long || c.http == long || cap(c.gate.sem) != 100 || c.longGate != nil {
		t.Fatal("supplied long client only")
	}
}

func TestLongRunningCallsUseTheLongPool(t *testing.T) {
	m := newMock(t)
	short, long := &recordingRT{}, &recordingRT{}
	c := m.client(t, WithHTTPClient(&http.Client{Transport: short}), WithLongHTTPClient(&http.Client{Transport: long}))
	sb, err := c.Sandboxes.Get(ctx, "sbx-1")
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	drain := func(st *ExecStream, err error) {
		t.Helper()
		must(err)
		for _, ok := st.Next(); ok; _, ok = st.Next() {
		}
		must(st.Err())
	}
	_, err = sb.Exec(ctx, []string{"echo", "hi"}, nil)
	must(err)
	drain(sb.ExecStream(ctx, []string{"echo", "hi"}, nil))
	_, err = sb.Files.Write(ctx, "/tmp/a", []byte("x"), "")
	must(err)
	_, err = sb.Files.Read(ctx, "/tmp/a", "")
	must(err)
	rc, err := sb.Files.ReadStream(ctx, "/tmp/a", nil)
	must(err)
	rc.Close()
	_, err = sb.RunCode(ctx, "1+1", nil)
	must(err)
	bg, err := sb.Commands.Start(ctx, []string{"sleep", "1"}, nil)
	must(err)
	_, err = bg.Wait(ctx)
	must(err)
	drain(bg.Connect(ctx))
	p, err := sb.Pty.Open(ctx, nil)
	must(err)
	ps, err := p.Connect(ctx)
	must(err)
	ps.Close()
	must(sb.SetTimeout(ctx, 60))
	_, err = sb.Files.List(ctx, "/tmp", "")
	must(err)

	wantLong := []string{"/commands/bg1/connect", "/commands/bg1/wait", "/exec", "/files/stream", "/pty/pty1/connect", "/run-code", "/sse/exec"}
	wantShort := []string{"", "/commands/start", "/files/list", "/pty", "/timeout"}
	if got := long.uniquePaths("/sandboxes/sbx-1"); strings.Join(got, " ") != strings.Join(wantLong, " ") {
		t.Fatalf("long pool carried %v", got)
	}
	if got := short.uniquePaths("/sandboxes/sbx-1"); strings.Join(got, " ") != strings.Join(wantShort, " ") {
		t.Fatalf("short pool carried %v", got)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func recvErr(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("call did not return")
		return nil
	}
}

// Real sockets: more long calls than the long pool has connections. The ones
// that find no free connection fail with PoolTimeoutError after the pool
// timeout, without sending anything, while short calls are unaffected.
func TestPoolTimeoutOnRealSockets(t *testing.T) {
	m := newMock(t)
	c := m.client(t, WithLongPoolLimits(PoolLimits{MaxConns: 2}), WithPoolTimeout(150*time.Millisecond))
	defer c.Close()
	sb := c.Sandboxes.handle(&SandboxInfo{ID: "sbx-1"})
	const calls = 6
	errs := make(chan error, calls)
	start := time.Now()
	for i := 0; i < calls; i++ {
		go func() {
			_, err := sb.Exec(ctx, []string{"block"}, nil)
			errs <- err
		}()
	}
	for i := 0; i < calls-2; i++ {
		err := recvErr(t, errs)
		var pe *PoolTimeoutError
		if !errors.As(err, &pe) || pe.Pool != "long" || pe.Size != 2 || pe.Wait != 150*time.Millisecond {
			t.Fatalf("want PoolTimeoutError for the long pool, got %v", err)
		}
		if !IsPoolTimeout(err) || !IsTransport(err) || !errors.Is(err, ErrPoolTimeout) || IsResultUnknown(err) {
			t.Fatalf("classification of %v", err)
		}
		var te *TransportError
		if !errors.As(err, &te) {
			t.Fatalf("errors.As(*TransportError) must hold for %v", err)
		}
	}
	if waited := time.Since(start); waited < 150*time.Millisecond || waited > 5*time.Second {
		t.Fatalf("pool wait took %s, want about the pool timeout", waited)
	}
	// Both long connections are still busy; a short call goes straight through.
	if lim, err := c.Limits(ctx); err != nil || lim.Plan != "plus" {
		t.Fatalf("short call while the long pool is full: %v", err)
	}
	waitFor(t, "the two execs that got a connection", func() bool { return m.count("POST", "/sandboxes/sbx-1/exec") == 2 })
	close(m.block)
	for i := 0; i < 2; i++ {
		if err := recvErr(t, errs); err != nil {
			t.Fatalf("an exec that held a connection failed: %v", err)
		}
	}
	// The slots came back with the responses.
	if _, err := sb.Exec(ctx, []string{"echo"}, nil); err != nil {
		t.Fatal(err)
	}
	if n := m.count("POST", "/sandboxes/sbx-1/exec"); n != 3 {
		t.Fatalf("calls that timed out in the pool must send nothing: %d requests", n)
	}
}

func TestPoolTimeoutIsNotRetriedAndStreamsHoldTheirSlot(t *testing.T) {
	m := newMock(t)
	c := m.client(t, WithPoolLimits(PoolLimits{MaxConns: 1}), WithLongPoolLimits(PoolLimits{MaxConns: 1}), WithPoolTimeout(50*time.Millisecond))
	held := make(chan error, 1)
	go func() {
		_, err := c.Sandboxes.Get(ctx, "sbx-block")
		held <- err
	}()
	waitFor(t, "the blocked GET", func() bool { return m.count("GET", "/sandboxes/sbx-block") == 1 })
	// A GET is retried on other transport errors, never on a full pool.
	if _, err := c.Regions(ctx); !IsPoolTimeout(err) {
		t.Fatalf("want PoolTimeoutError, got %v", err)
	}
	if n := m.count("GET", "/regions"); n != 0 {
		t.Fatalf("nothing may be sent, got %d requests", n)
	}
	close(m.block)
	if err := recvErr(t, held); err != nil {
		t.Fatal(err)
	}

	// An open stream keeps its connection until it is closed or read to the end.
	sb := c.Sandboxes.handle(&SandboxInfo{ID: "sbx-1"})
	if _, err := sb.Files.Write(ctx, "/f", "data", ""); err != nil {
		t.Fatal(err)
	}
	rc, err := sb.Files.ReadStream(ctx, "/f", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Exec(ctx, []string{"echo"}, nil); !IsPoolTimeout(err) {
		t.Fatalf("stream still open: want PoolTimeoutError, got %v", err)
	}
	rc.Close()
	if _, err := sb.Exec(ctx, []string{"echo"}, nil); err != nil {
		t.Fatalf("after Close: %v", err)
	}
	rc, _ = sb.Files.ReadStream(ctx, "/f", nil)
	if b, err := io.ReadAll(rc); err != nil || string(b) != "data" { // read to EOF, never closed
		t.Fatalf("read: %v %q", err, b)
	}
	if _, err := sb.Exec(ctx, []string{"echo"}, nil); err != nil {
		t.Fatalf("after EOF: %v", err)
	}
	// A WebSocket terminal counts against the long pool while it is open.
	ws, err := sb.Pty.ConnectWS(ctx, &PtyOptions{Rows: 40})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Exec(ctx, []string{"echo"}, nil); !IsPoolTimeout(err) {
		t.Fatalf("terminal open: want PoolTimeoutError, got %v", err)
	}
	ws.Close()
	if _, err := sb.Exec(ctx, []string{"echo"}, nil); err != nil {
		t.Fatalf("after terminal close: %v", err)
	}
	// A cancelled context ends the wait for a connection as a plain transport error.
	rc, _ = sb.Files.ReadStream(ctx, "/f", nil)
	defer rc.Close()
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := sb.Exec(cctx, []string{"echo"}, nil); !IsTransport(err) || IsPoolTimeout(err) || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled while waiting: %v", err)
	}
}

func TestBootCallsTakeARequestTimeout(t *testing.T) {
	m := newMock(t)
	m.clone, m.migrate = 0, 0
	rt := &recordingRT{}
	c := m.client(t, WithHTTPClient(&http.Client{Transport: rt}))
	sb := c.Sandboxes.handle(&SandboxInfo{ID: "sbx-1"})
	near := func(d time.Duration) bool {
		got := rt.lastDeadline()
		return got > d-5*time.Second && got <= d
	}
	calls := map[string]func(context.Context, ...CallOption) error{
		"resume":   func(ctx context.Context, o ...CallOption) error { return sb.Resume(ctx, 0, o...) },
		"rollback": func(ctx context.Context, o ...CallOption) error { return sb.Rollback(ctx, 0, o...) },
		"clone":    func(ctx context.Context, o ...CallOption) error { _, err := sb.Clone(ctx, 0, nil, o...); return err },
		"reset":    func(ctx context.Context, o ...CallOption) error { return sb.Reset(ctx, o...) },
		"create": func(ctx context.Context, o ...CallOption) error {
			_, err := c.Sandboxes.Create(ctx, CreateOptions{RequestTimeout: callTimeoutOrZero(o)})
			return err
		},
		"migrate": func(ctx context.Context, o ...CallOption) error {
			_, err := sb.Migrate(ctx, MigrateOptions{TemplateID: "tpl-new", RequestTimeout: callTimeoutOrZero(o)})
			return err
		},
	}
	for name, call := range calls {
		if err := call(ctx, WithRequestTimeout(200*time.Second)); err != nil || !near(200*time.Second) {
			t.Fatalf("%s with a request timeout: %v, deadline in %s", name, err, rt.lastDeadline())
		}
		if err := call(ctx); err != nil || !near(120*time.Second) {
			t.Fatalf("%s default: %v, deadline in %s", name, err, rt.lastDeadline())
		}
		// The context deadline still wins when it is the shorter one.
		sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := call(sctx, WithRequestTimeout(200*time.Second))
		cancel()
		if err != nil || !near(30*time.Second) {
			t.Fatalf("%s under a context deadline: %v, deadline in %s", name, err, rt.lastDeadline())
		}
	}
	// The service methods take the option as well.
	if _, err := c.Sandboxes.Resume(ctx, "sbx-1", 0, WithRequestTimeout(300*time.Second)); err != nil || !near(300*time.Second) {
		t.Fatalf("service resume: %v", err)
	}
	if _, err := c.Sandboxes.Rollback(ctx, "sbx-1", 0, 0, WithRequestTimeout(300*time.Second)); err != nil || !near(300*time.Second) {
		t.Fatalf("service rollback: %v", err)
	}
	if _, err := c.Sandboxes.Reset(ctx, "sbx-1", WithRequestTimeout(300*time.Second)); err != nil || !near(300*time.Second) {
		t.Fatalf("service reset: %v", err)
	}
	if _, err := c.Sandboxes.Clone(ctx, "sbx-1", 0, nil, WithRequestTimeout(300*time.Second)); err != nil || !near(300*time.Second) {
		t.Fatalf("service clone: %v", err)
	}
}

func callTimeoutOrZero(o []CallOption) time.Duration {
	var cfg callConfig
	for _, f := range o {
		f(&cfg)
	}
	return cfg.requestTimeout
}

// ---------- 0.2: result unknown ----------

func TestConnectionLostAfterSendingIsResultUnknown(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	drop := c.Sandboxes.handle(&SandboxInfo{ID: "sbx-drop"})
	sb := c.Sandboxes.handle(&SandboxInfo{ID: "sbx-1"})
	check := func(name string, err error) {
		t.Helper()
		var ru *ResultUnknownError
		if !errors.As(err, &ru) || !IsResultUnknown(err) || !IsTransport(err) || IsPoolTimeout(err) || !strings.Contains(err.Error(), "result unknown") {
			t.Fatalf("%s: want ResultUnknownError, got %v", name, err)
		}
	}
	_, err := drop.Exec(ctx, []string{"make", "install"}, nil)
	check("exec", err)
	_, err = drop.RunCode(ctx, "x = 1", nil)
	check("run code", err)
	_, err = drop.ExecStream(ctx, []string{"make", "install"}, nil)
	check("exec stream", err)
	_, err = drop.Exec(ctx, []string{"make", "install"}, &ExecOptions{OnStdout: func(string) {}})
	check("exec with callbacks", err)
	for _, p := range []string{"/exec", "/run-code", "/sse/exec"} {
		if n := m.count("POST", "/sandboxes/sbx-drop"+p); n == 0 || (p != "/sse/exec" && n != 1) {
			t.Fatalf("%s: sent %d times; these calls are never retried", p, n)
		}
	}

	// The stream opened and then broke before the exit event.
	st, err := sb.ExecStream(ctx, []string{"cut"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	for ev, ok := st.Next(); ok; ev, ok = st.Next() {
		seen = append(seen, ev.Kind+":"+ev.Data)
	}
	if strings.Join(seen, ",") != "stdout:a" {
		t.Fatalf("events before the break: %v", seen)
	}
	check("broken stream", st.Err())
	var got []string
	_, err = sb.Exec(ctx, []string{"cut"}, &ExecOptions{OnStdout: func(s string) { got = append(got, s) }})
	check("broken stream with callbacks", err)
	if len(got) != 1 || got[0] != "a" {
		t.Fatalf("callback saw %v", got)
	}

	// The command's own deadline passing while it runs is "unknown" as well.
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, err = sb.Exec(short, []string{"block"}, nil)
	check("deadline while running", err)
	close(m.block)
}

func TestConnectionNeverMadeIsAPlainTransportError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // nothing listens here any more
	c, _ := New(WithAPIKey(testKey), WithBaseURL("http://"+addr))
	sb := c.Sandboxes.handle(&SandboxInfo{ID: "sbx-1"})
	for name, call := range map[string]func() error{
		"exec":        func() error { _, err := sb.Exec(ctx, []string{"make"}, nil); return err },
		"run code":    func() error { _, err := sb.RunCode(ctx, "1", nil); return err },
		"exec stream": func() error { _, err := sb.ExecStream(ctx, []string{"make"}, nil); return err },
	} {
		if err := call(); !IsTransport(err) || IsResultUnknown(err) {
			t.Fatalf("%s: want a plain TransportError, got %v", name, err)
		}
	}
	// A context that is already over: nothing was sent either.
	m := newMock(t)
	done, cancel := context.WithCancel(ctx)
	cancel()
	_, err = m.client(t).Sandboxes.handle(&SandboxInfo{ID: "sbx-1"}).Exec(done, []string{"make"}, nil)
	if !IsTransport(err) || IsResultUnknown(err) || m.count("POST", "/sandboxes/sbx-1/exec") != 0 {
		t.Fatalf("cancelled before sending: %v", err)
	}
}

func TestOtherCallsKeepThePlainTransportError(t *testing.T) {
	m := newMock(t)
	sb := m.client(t, WithRetries(0)).Sandboxes.handle(&SandboxInfo{ID: "sbx-drop"})
	if err := sb.SetTimeout(ctx, 60); !IsTransport(err) || IsResultUnknown(err) {
		t.Fatalf("set timeout: %v", err)
	}
	if _, err := sb.Commands.Start(ctx, []string{"x"}, nil); !IsTransport(err) || IsResultUnknown(err) {
		t.Fatalf("commands start: %v", err)
	}
}

// With a RoundTripper of the caller's there is no connection trace; the error
// itself decides.
func TestResultUnknownWithACustomRoundTripper(t *testing.T) {
	m := newMock(t)
	c := m.client(t, WithRetries(0), WithHTTPClient(&http.Client{Transport: failingRT{errors.New("read: connection reset by peer")}}))
	sb, err := c.Sandboxes.Get(ctx, "sbx-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Exec(ctx, []string{"make"}, nil); !IsResultUnknown(err) {
		t.Fatalf("reset after send: %v", err)
	}
	if err := sb.SetTimeout(ctx, 60); !IsTransport(err) || IsResultUnknown(err) {
		t.Fatalf("other calls: %v", err)
	}
	dial := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	c = m.client(t, WithHTTPClient(&http.Client{Transport: failingRT{dial}}))
	sb, _ = c.Sandboxes.Get(ctx, "sbx-1")
	if _, err := sb.Exec(ctx, []string{"make"}, nil); !IsTransport(err) || IsResultUnknown(err) {
		t.Fatalf("dial failure: %v", err)
	}
}

// ---------- 0.2: files ----------

// chunks is a reader whose type says nothing about its length.
type chunks struct{ r io.Reader }

func (c chunks) Read(p []byte) (int, error) { return c.r.Read(p) }

func TestWriteStreamsAnOpenFileWithItsLength(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	data := bytes.Repeat([]byte("ab"), 1_500_000)
	src := filepath.Join(t.TempDir(), "big.bin")
	if err := os.WriteFile(src, data, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Read(make([]byte, 2)); err != nil { // written from the current position
		t.Fatal(err)
	}
	n, err := sb.Files.Write(ctx, "/data/big.bin", f, "")
	if err != nil || n != 2_999_998 {
		t.Fatalf("write file: %v %d", err, n)
	}
	r := m.last()
	if r.ContentLength != 2_999_998 || len(r.TransferEncoding) != 0 || r.Header.Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("framing: length=%d te=%v ct=%q", r.ContentLength, r.TransferEncoding, r.Header.Get("Content-Type"))
	}
	if !bytes.Equal(m.files["/data/big.bin"], data[2:]) {
		t.Fatal("stored bytes differ")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("the caller's file must stay open: %v", err)
	}
	n, err = sb.Files.WriteStream(ctx, "/data/again.bin", f, &WriteOptions{User: "root"})
	if err != nil || n != 3_000_000 || !strings.Contains(m.last().Query, "user=root") || m.last().ContentLength != 3_000_000 {
		t.Fatalf("write stream: %v %d", err, n)
	}
	// An empty file is a zero-length body, not a chunked one.
	empty := filepath.Join(t.TempDir(), "empty")
	_ = os.WriteFile(empty, nil, 0o600)
	ef, _ := os.Open(empty)
	defer ef.Close()
	if n, err := sb.Files.WriteStream(ctx, "/data/empty", ef, nil); err != nil || n != 0 || m.last().ContentLength != 0 || len(m.last().TransferEncoding) != 0 {
		t.Fatalf("empty file: %v %d %+v", err, n, m.last())
	}
}

func TestWriteStreamsAReader(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	n, err := sb.Files.WriteStream(ctx, "/a", chunks{strings.NewReader("hello")}, nil)
	if err != nil || n != 5 || string(m.files["/a"]) != "hello" {
		t.Fatalf("unknown length: %v %d", err, n)
	}
	if r := m.last(); r.ContentLength != -1 || len(r.TransferEncoding) != 1 || r.TransferEncoding[0] != "chunked" {
		t.Fatalf("unknown length must go out chunked: %d %v", r.ContentLength, r.TransferEncoding)
	}
	n, err = sb.Files.WriteStream(ctx, "/b", chunks{strings.NewReader("hello")}, &WriteOptions{Size: 5})
	if err != nil || n != 5 || m.last().ContentLength != 5 || len(m.last().TransferEncoding) != 0 {
		t.Fatalf("declared size: %v %d %+v", err, n, m.last())
	}
	for name, r := range map[string]io.Reader{"bytes.Buffer": bytes.NewBufferString("xyz"), "bytes.Reader": bytes.NewReader([]byte("xyz")), "strings.Reader": strings.NewReader("xyz")} {
		if n, err := sb.Files.Write(ctx, "/c", r, ""); err != nil || n != 3 || m.last().ContentLength != 3 {
			t.Fatalf("%s: %v %d length=%d", name, err, n, m.last().ContentLength)
		}
	}
	// A reader that ends before the declared size fails; the write is not retried.
	before := m.count("POST", "/sandboxes/sbx-1/files/stream")
	if _, err := sb.Files.WriteStream(ctx, "/d", chunks{strings.NewReader("hi")}, &WriteOptions{Size: 5}); !IsTransport(err) {
		t.Fatalf("short reader: %v", err)
	}
	if n := m.count("POST", "/sandboxes/sbx-1/files/stream") - before; n > 1 {
		t.Fatalf("file writes are never retried, got %d attempts", n)
	}
}

func TestWriteChecksWhatTheSandboxStored(t *testing.T) {
	m := newMock(t)
	two := 2
	m.shortWrite = &two
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	_, err := sb.Files.Write(ctx, "/a", []byte("hello"), "")
	var iw *IncompleteWriteError
	if !errors.As(err, &iw) || iw.Expected != 5 || iw.Written != 2 || iw.Path != "/a" || !strings.Contains(err.Error(), "sent 5 bytes") {
		t.Fatalf("bytes: %v", err)
	}
	if _, err := sb.Files.Write(ctx, "/a", "hello", ""); !errors.As(err, &iw) {
		t.Fatalf("string: %v", err)
	}
	if _, err := sb.Files.Write(ctx, "/a", bytes.NewReader([]byte("hello")), ""); !errors.As(err, &iw) {
		t.Fatalf("sized reader: %v", err)
	}
	if _, err := sb.Files.WriteStream(ctx, "/a", chunks{strings.NewReader("hello")}, &WriteOptions{Size: 5}); !errors.As(err, &iw) {
		t.Fatalf("declared size: %v", err)
	}
	// Length unknown: nothing to compare.
	if n, err := sb.Files.WriteStream(ctx, "/a", chunks{strings.NewReader("hello")}, nil); err != nil || n != 2 {
		t.Fatalf("unknown length: %v %d", err, n)
	}
	before := len(m.reqs)
	if _, err := sb.Files.WriteStream(ctx, "/a", strings.NewReader("hello"), &WriteOptions{Size: 4}); err == nil || !strings.Contains(err.Error(), "Size=4") {
		t.Fatalf("size that contradicts the reader: %v", err)
	}
	if _, err := sb.Files.Write(ctx, "/a", 5, ""); err == nil {
		t.Fatal("unsupported type must error")
	}
	if _, err := sb.Files.WriteStream(ctx, "/a", nil, nil); err == nil {
		t.Fatal("nil reader must error")
	}
	if len(m.reqs) != before {
		t.Fatal("rejected input must not reach the server")
	}
}

func TestWriteMany(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	got, err := sb.Files.WriteMany(ctx, []FileWrite{{Path: "/a", Data: "x"}, {Path: "/b", Data: []byte("yz")}, {Path: "/c", Data: bytes.NewReader([]byte("123"))},
		{Path: "/d", Data: chunks{strings.NewReader("4444")}, Size: 4}, {Path: "/e", Data: "55555"}}, nil)
	if err != nil || fmt.Sprint(got) != "[1 2 3 4 5]" {
		t.Fatalf("write many: %v %v", err, got)
	}
	for p, want := range map[string]string{"/a": "x", "/b": "yz", "/c": "123", "/d": "4444", "/e": "55555"} {
		if string(m.files[p]) != want {
			t.Fatalf("%s stored %q", p, m.files[p])
		}
	}
	got, err = sb.Files.WriteMany(ctx, []FileWrite{{Path: "/u1", Data: "1"}, {Path: "/u2", Data: "22", User: "alice"}}, &WriteManyOptions{User: "root", Concurrency: 1})
	if err != nil || fmt.Sprint(got) != "[1 2]" {
		t.Fatalf("users: %v %v", err, got)
	}
	users := map[string]string{}
	m.mu.Lock()
	for _, r := range m.reqs {
		if strings.Contains(r.Query, "%2Fu") {
			users[r.Query] = ""
		}
	}
	m.mu.Unlock()
	if _, ok := users["path=%2Fu1&user=root"]; !ok || len(users) != 2 {
		t.Fatalf("users sent: %v", users)
	}
	if _, ok := users["path=%2Fu2&user=alice"]; !ok {
		t.Fatalf("per-file user: %v", users)
	}
	if got, err := sb.Files.WriteMany(ctx, nil, nil); err != nil || len(got) != 0 {
		t.Fatalf("no files: %v %v", err, got)
	}
	// The first failure is returned.
	if _, err := sb.Files.WriteMany(ctx, []FileWrite{{Path: "/ok", Data: "1"}, {Path: "/bad", Data: 42}}, nil); err == nil || !strings.Contains(err.Error(), "unsupported data type") {
		t.Fatalf("bad entry: %v", err)
	}
}

func TestWriteManyBoundsItsConcurrency(t *testing.T) {
	m := newMock(t)
	// Each write holds a long-pool slot; with a pool of 2 and no pool wait, a
	// third concurrent write would fail.
	c := m.client(t, WithLongPoolLimits(PoolLimits{MaxConns: 2}), WithPoolTimeout(time.Millisecond))
	sb := c.Sandboxes.handle(&SandboxInfo{ID: "sbx-1"})
	var files []FileWrite
	for i := 0; i < 20; i++ {
		files = append(files, FileWrite{Path: fmt.Sprintf("/f%d", i), Data: strings.Repeat("z", i+1)})
	}
	got, err := sb.Files.WriteMany(ctx, files, &WriteManyOptions{Concurrency: 2})
	if err != nil || len(got) != 20 || got[19] != 20 {
		t.Fatalf("bounded: %v %v", err, got)
	}
}

func TestReadStreamAndDownload(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	big := bytes.Repeat([]byte("0123456789"), 100_000)
	m.files["/big"] = big
	rc, err := sb.Files.ReadStream(ctx, "/big", &ReadOptions{User: "root"})
	if err != nil || !strings.Contains(m.last().Query, "user=root") {
		t.Fatalf("read stream: %v", err)
	}
	var sizes []int
	total := 0
	buf := make([]byte, 300_000)
	for {
		n, err := io.ReadFull(rc, buf)
		if n > 0 {
			sizes = append(sizes, n)
			total += n
		}
		if err != nil {
			break
		}
	}
	rc.Close()
	if total != len(big) || fmt.Sprint(sizes) != "[300000 300000 300000 100000]" {
		t.Fatalf("chunks: %v", sizes)
	}
	dest := filepath.Join(t.TempDir(), "out.bin")
	n, err := sb.Files.Download(ctx, "/big", dest, nil)
	onDisk, _ := os.ReadFile(dest)
	if err != nil || n != int64(len(big)) || !bytes.Equal(onDisk, big) {
		t.Fatalf("download to a path: %v %d", err, n)
	}
	var w bytes.Buffer
	if n, err := sb.Files.Download(ctx, "/big", &w, nil); err != nil || n != int64(len(big)) || !bytes.Equal(w.Bytes(), big) {
		t.Fatalf("download to a writer: %v %d", err, n)
	}
	if _, err := sb.Files.ReadStream(ctx, "/missing", nil); !IsNotFound(err) {
		t.Fatalf("missing: %v", err)
	}
	gone := filepath.Join(t.TempDir(), "never")
	if _, err := sb.Files.Download(ctx, "/missing", gone, nil); !IsNotFound(err) {
		t.Fatalf("download missing: %v", err)
	}
	if _, err := os.Stat(gone); !os.IsNotExist(err) {
		t.Fatal("a missing remote file must not create the local one")
	}
	if _, err := sb.Files.Download(ctx, "/big", 42, nil); err == nil {
		t.Fatal("unsupported dest must error")
	}
	if _, err := sb.Files.Download(ctx, "/big", filepath.Join(t.TempDir(), "no", "such", "dir"), nil); err == nil || IsTransport(err) {
		t.Fatalf("local failure is not a transport error: %v", err)
	}
}

// ---------- 0.2: resources / migrate / create ----------

func TestGrowDisk(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	sb, _ := c.Sandboxes.Get(ctx, "sbx-1")
	r, err := sb.GrowDisk(ctx, 40, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m.last().Method != "PATCH" || m.last().Path != "/sandboxes/sbx-1/resources" || fmt.Sprint(m.lastBody(t)) != "map[diskSizeGB:40]" {
		t.Fatalf("request: %s %s %v", m.last().Method, m.last().Path, m.lastBody(t))
	}
	if !r.Done() || r.Applied["diskSizeGB"] != "host+guest" || len(r.Pending) != 0 || sb.DiskSizeGB != 40 || r.Sandbox.DiskSizeGB != 40 || len(r.Raw) == 0 {
		t.Fatalf("grow: %+v handle=%d", r, sb.DiskSizeGB)
	}
	r, err = c.Sandboxes.GrowDisk(ctx, "sbx-1", 60, &GrowDiskOptions{Apply: "later"})
	if err != nil || m.lastBody(t)["apply"] != "later" || m.lastBody(t)["diskSizeGB"] != float64(60) {
		t.Fatalf("later: %v %v", err, m.lastBody(t))
	}
	if r.Done() || r.Pending["diskSizeGB"] != "guest-resize" || r.Applied["diskSizeGB"] != "recorded" {
		t.Fatalf("later: %+v", r)
	}
	before := len(m.reqs)
	if _, err := sb.GrowDisk(ctx, 40, &GrowDiskOptions{Apply: "soon"}); err == nil || len(m.reqs) != before {
		t.Fatalf("bad apply must fail client-side: %v", err)
	}
	if _, err := sb.GrowDisk(ctx, 0, nil); err == nil || len(m.reqs) != before {
		t.Fatalf("a size that is not positive must fail client-side: %v", err)
	}
	if err := sb.Rollback(ctx, -1); err == nil || len(m.reqs) != before {
		t.Fatalf("a negative version must fail client-side: %v", err)
	}
	if _, err := sb.GrowDisk(ctx, 10, nil); !IsValidation(err) || sb.DiskSizeGB != 40 {
		t.Fatalf("not larger → 400: %v", err)
	}
	if n := m.count("PATCH", "/sandboxes/sbx-1/resources"); n != 3 {
		t.Fatalf("grow is not retried: %d requests", n)
	}
}

func TestMigrateWaitsOutRetryAfter(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	sb, _ := c.Sandboxes.Get(ctx, "sbx-1")
	mg, err := sb.Migrate(ctx, MigrateOptions{TemplateID: "tpl-new"})
	if err != nil {
		t.Fatal(err)
	}
	if n := m.count("POST", "/sandboxes/sbx-1/migrate"); n != 2 {
		t.Fatalf("migrate must honour Retry-After on 503, got %d attempts", n)
	}
	if fmt.Sprint(m.lastBody(t)) != "map[templateId:tpl-new]" {
		t.Fatalf("body: %v", m.lastBody(t))
	}
	if mg.FromTemplateID != "tpl-base" || mg.ToTemplateID != "tpl-new" || strings.Join(mg.Changed, ",") != "guestImage,cpuCount" || len(mg.Raw) == 0 || mg.Sandbox.CPUCount != 4 {
		t.Fatalf("migration: %+v", mg)
	}
	if sb.TemplateID != "tpl-new" || sb.CPUCount != 4 {
		t.Fatalf("handle not updated: %+v", sb.SandboxInfo)
	}
	mg, err = c.Sandboxes.Migrate(ctx, "sbx-1", MigrateOptions{Template: "bigger"})
	if err != nil || fmt.Sprint(m.lastBody(t)) != "map[templateName:bigger]" || mg.ToTemplateID != "tpl-by-name" {
		t.Fatalf("by name: %v %v", err, m.lastBody(t))
	}
	before := len(m.reqs)
	for _, bad := range []MigrateOptions{{}, {TemplateID: "a", Template: "b"}} {
		if _, err := sb.Migrate(ctx, bad); err == nil {
			t.Fatalf("%+v must fail client-side", bad)
		}
	}
	if len(m.reqs) != before {
		t.Fatal("invalid targets must not reach the server")
	}
}

func TestCreateSendsRegion(t *testing.T) {
	m := newMock(t)
	c := m.client(t)
	if _, err := c.Sandboxes.Create(ctx, CreateOptions{Template: "mine", Region: "westus2"}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(m.lastBody(t)) != "map[region:westus2 templateName:mine]" {
		t.Fatalf("body: %v", m.lastBody(t))
	}
	_, _ = c.Sandboxes.Create(ctx, CreateOptions{})
	if _, ok := m.lastBody(t)["region"]; ok {
		t.Fatal("region must be omitted when unset")
	}
}

// ---------- 0.2: commands ----------

func TestExecWithCallbacksStreamsAndReturnsTheResult(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	var out, errs []string
	r, err := sb.Exec(ctx, []string{"sh", "-c", "x"}, &ExecOptions{Cwd: "/w", Timeout: 9,
		OnStdout: func(s string) { out = append(out, s) }, OnStderr: func(s string) { errs = append(errs, s) }})
	if err != nil {
		t.Fatal(err)
	}
	b := m.lastBody(t)
	if m.last().Path != "/sandboxes/sbx-1/sse/exec" || fmt.Sprint(b["command"]) != "[sh -c x]" || b["cwd"] != "/w" || b["timeout"] != float64(9) {
		t.Fatalf("request: %s %v", m.last().Path, b)
	}
	if r.Stdout != "hello\n" || r.Stderr != "warn" || r.ExitCode != 3 {
		t.Fatalf("result: %+v", r)
	}
	if fmt.Sprint(out) != "[hello\n]" || fmt.Sprint(errs) != "[warn]" {
		t.Fatalf("callbacks: %q %q", out, errs)
	}
	// One callback is enough.
	r, err = sb.Exec(ctx, []string{"x"}, &ExecOptions{OnStderr: func(string) {}})
	if err != nil || r.Stdout != "hello\n" || r.Stderr != "warn" || m.last().Path != "/sandboxes/sbx-1/sse/exec" {
		t.Fatalf("one callback: %v %+v", err, r)
	}
	// None: the plain route.
	if _, err := sb.Exec(ctx, []string{"x"}, &ExecOptions{}); err != nil || m.last().Path != "/sandboxes/sbx-1/exec" {
		t.Fatalf("no callbacks: %v %s", err, m.last().Path)
	}
}

func TestExecWithCallbacksMapsStreamErrors(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	cb := &ExecOptions{OnStdout: func(string) {}}
	_, err := sb.Exec(ctx, []string{"slow"}, cb)
	var te *CommandTimeoutError
	if !errors.As(err, &te) || !IsCommandTimeout(err) || Status(err) != 408 || te.Message != "timed out" || te.Fields["stage"] != "timeout" {
		t.Fatalf("timeout event: %v", err)
	}
	_, err = sb.Exec(ctx, []string{"explode"}, cb)
	var ae *APIError
	if !errors.As(err, &ae) || IsCommandTimeout(err) || IsTransport(err) || ae.Message != "spawn failed" || ae.Fields["stage"] != "start" || err.Error() != "sbbox: spawn failed" {
		t.Fatalf("error event: %v", err)
	}
	_, err = sb.Exec(ctx, []string{"noexit"}, cb)
	if !IsResultUnknown(err) || !strings.Contains(err.Error(), "without an exit status") {
		t.Fatalf("no exit event: %v", err)
	}
}

func TestBackgroundResultCollectsOutputAndExitCode(t *testing.T) {
	m := newMock(t)
	sb, _ := m.client(t).Sandboxes.Get(ctx, "sbx-1")
	bg, err := sb.Commands.Start(ctx, []string{"job"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var seen, seenErr []string
	r, err := bg.Result(ctx, &ResultOptions{OnStdout: func(s string) { seen = append(seen, s) }, OnStderr: func(s string) { seenErr = append(seenErr, s) }})
	if err != nil || r.Stdout != "bg out" || r.Stderr != "warn" || r.ExitCode != 7 {
		t.Fatalf("result: %v %+v", err, r)
	}
	if fmt.Sprint(seen) != "[bg out]" || fmt.Sprint(seenErr) != "[warn]" || bg.Stdout() != "bg out" || bg.Stderr() != "warn" {
		t.Fatalf("seen: %v %v handle: %q %q", seen, seenErr, bg.Stdout(), bg.Stderr())
	}
	if m.last().Path != "/sandboxes/sbx-1/commands/bg1/wait" || m.connectFromSeq != "" {
		t.Fatalf("last call: %s from_seq=%q", m.last().Path, m.connectFromSeq)
	}
	// Connect on its own keeps nothing on the handle (0.3.1); FromSeq re-attaches.
	bg2 := sb.Commands.Attach("bg1", 4242)
	st, _ := bg2.Connect(ctx)
	for _, ok := st.Next(); ok; _, ok = st.Next() {
	}
	if bg2.Stdout() != "" || bg2.Stderr() != "" {
		t.Fatalf("connect must not accumulate: %q %q", bg2.Stdout(), bg2.Stderr())
	}
	if r, err := bg2.Result(ctx, &ResultOptions{FromSeq: 2}); err != nil || m.connectFromSeq != "2" || r.Stdout != "bg out" {
		t.Fatalf("from seq: %v %q %+v", err, m.connectFromSeq, r)
	}
	if r, err := sb.Commands.Attach("bg1", 1).Result(ctx, nil); err != nil || r.ExitCode != 7 {
		t.Fatalf("nil options: %v %+v", err, r)
	}
	// A command the server no longer knows has no stream and no exit status.
	if _, err := sb.Commands.Attach("gone", 1).Result(ctx, nil); !IsNotFound(err) {
		t.Fatalf("reaped: %v", err)
	}
}
