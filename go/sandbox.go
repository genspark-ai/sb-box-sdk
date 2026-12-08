package sbbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Sandbox is a handle bound to a client. Its embedded SandboxInfo is the
// record as of the last call that returned one (Refresh updates it); on a
// handle made with Sandboxes.Ref it holds the ID only until then.
type Sandbox struct {
	SandboxInfo
	c        *Client
	Commands *Commands
	Files    *Files
	Pty      *Pty
}

func readJSON(resp *http.Response, out any) error {
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return &TransportError{Err: err}
	}
	if len(bytes.TrimSpace(b)) == 0 {
		return nil
	}
	return decode(b, out)
}

func (sb *Sandbox) svc() *SandboxesService { return sb.c.Sandboxes }

// Refresh reloads the record.
func (sb *Sandbox) Refresh(ctx context.Context) error {
	cur, err := sb.svc().Get(ctx, sb.ID)
	if err != nil {
		return err
	}
	sb.SandboxInfo = cur.SandboxInfo
	return nil
}

func (sb *Sandbox) adopt(info *SandboxInfo, err error) error {
	if err != nil {
		return err
	}
	if info != nil && info.ID != "" {
		sb.SandboxInfo = *info
	} else if info != nil && info.State != "" {
		sb.State = info.State
	}
	return nil
}

// Kill deletes the sandbox.
func (sb *Sandbox) Kill(ctx context.Context) error { return sb.svc().Kill(ctx, sb.ID) }

// Freeze snapshots the sandbox (see SandboxesService.Freeze). The handle
// takes the record the answer (or the wait) gave; an answer that is only a
// state ("freezing", without wait) updates State alone.
func (sb *Sandbox) Freeze(ctx context.Context, wait bool, opts ...CallOption) error {
	info, whole, err := sb.svc().freeze(ctx, sb.ID, wait, opts)
	if err != nil {
		return err
	}
	if whole {
		sb.SandboxInfo = *info
	} else if info.State != "" {
		sb.State = info.State
	}
	return nil
}

// Resume brings the sandbox back (timeout seconds, 0 = unchanged;
// WithLifetime for a lifetime with a fraction).
func (sb *Sandbox) Resume(ctx context.Context, timeout int, opts ...CallOption) error {
	return sb.adopt(sb.svc().Resume(ctx, sb.ID, timeout, opts...))
}

// Rollback restores a save point (0 = newest). WithLifetime sets the
// sandbox's new lifetime.
func (sb *Sandbox) Rollback(ctx context.Context, version int, opts ...CallOption) error {
	return sb.adopt(sb.svc().Rollback(ctx, sb.ID, version, 0, opts...))
}

// Clone creates a new sandbox from this one's save point.
func (sb *Sandbox) Clone(ctx context.Context, version int, metadata map[string]string, opts ...CallOption) (*Sandbox, error) {
	return sb.svc().Clone(ctx, sb.ID, version, metadata, opts...)
}

// SetTimeout sets the lifetime deadline in seconds (0 clears it).
// WithLifetime gives a lifetime with a fraction in place of seconds.
func (sb *Sandbox) SetTimeout(ctx context.Context, seconds int, opts ...CallOption) error {
	return sb.svc().SetTimeout(ctx, sb.ID, seconds, opts...)
}

// Reset reboots the sandbox from its disk.
func (sb *Sandbox) Reset(ctx context.Context, opts ...CallOption) error {
	return sb.adopt(sb.svc().Reset(ctx, sb.ID, opts...))
}

// GrowDisk grows the disk to diskSizeGB (see SandboxesService.GrowDisk) and
// updates the handle from the answer. opts nil = apply now.
func (sb *Sandbox) GrowDisk(ctx context.Context, diskSizeGB int, opts *GrowDiskOptions, callOpts ...CallOption) (*ResourceUpdate, error) {
	out, err := sb.svc().GrowDisk(ctx, sb.ID, diskSizeGB, opts, callOpts...)
	if err != nil {
		return nil, err
	}
	_ = sb.adopt(out.Sandbox, nil)
	return out, nil
}

// Migrate moves the sandbox onto another template, keeping its disk (see
// SandboxesService.Migrate), and updates the handle from the answer.
func (sb *Sandbox) Migrate(ctx context.Context, opts MigrateOptions, callOpts ...CallOption) (*Migration, error) {
	out, err := sb.svc().Migrate(ctx, sb.ID, opts, callOpts...)
	if err != nil {
		return nil, err
	}
	_ = sb.adopt(out.Sandbox, nil)
	return out, nil
}

// Metrics returns samples (unix seconds; 0 = server default).
func (sb *Sandbox) Metrics(ctx context.Context, start, end int64) ([]Metric, error) {
	return sb.svc().Metrics(ctx, sb.ID, start, end)
}

// MetricsPage is Metrics with the answer as received (Page.Raw).
func (sb *Sandbox) MetricsPage(ctx context.Context, start, end int64) (*Page[Metric], error) {
	return sb.svc().MetricsPage(ctx, sb.ID, start, end)
}

// PortURL returns the public URL of a guest port. It is "" while the record
// has not been fetched (a handle made with Sandboxes.Ref, before Refresh):
// there is no port URL to fill in yet.
func (sb *Sandbox) PortURL(port int) string { return sb.PortURLFor(port) }

// ShellCommand wraps a shell string as an argv: ["/bin/sh", "-c", s].
func ShellCommand(s string) []string { return []string{"/bin/sh", "-c", s} }

func execBody(command []string, opts *ExecOptions) (map[string]any, int) {
	body := map[string]any{"command": command}
	timeout := 60
	if opts != nil {
		if opts.Cwd != "" {
			body["cwd"] = opts.Cwd
		}
		if len(opts.Env) > 0 {
			body["envVars"] = opts.Env
		}
		if opts.User != "" {
			body["user"] = opts.User
		}
		if opts.Timeout > 0 {
			timeout = opts.Timeout
		}
	}
	body["timeout"] = timeout
	return body, timeout
}

// Exec runs a command to completion. A non-zero exit is returned in the
// result, not as an error; only a server-side timeout is an error (408).
//
// With opts.OnStdout / opts.OnStderr the output is streamed: each callback
// gets the chunks as they arrive, and the result still carries the whole
// output. Exec is never retried; a connection lost after the request was sent
// is a *ResultUnknownError. WithRequestTimeout replaces the request budget
// (the command's Timeout + 30 s); the command's own Timeout is unchanged.
func (sb *Sandbox) Exec(ctx context.Context, command []string, opts *ExecOptions, callOpts ...CallOption) (*CommandResult, error) {
	if opts != nil && (opts.OnStdout != nil || opts.OnStderr != nil) {
		return sb.execCallbacks(ctx, command, opts, callOpts)
	}
	body, timeout := execBody(command, opts)
	var out CommandResult
	err := sb.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(sb.ID, "/exec"), json: body, timeout: time.Duration(timeout+30) * time.Second, long: true, sent: true}, newCallConfig(callOpts), &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (sb *Sandbox) execCallbacks(ctx context.Context, command []string, opts *ExecOptions, callOpts []CallOption) (*CommandResult, error) {
	st, err := sb.ExecStream(ctx, command, opts, callOpts...)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	var stdout, stderr strings.Builder
	for ev, ok := st.Next(); ok; ev, ok = st.Next() {
		switch ev.Kind {
		case "stdout":
			stdout.WriteString(ev.Data)
			if opts.OnStdout != nil {
				opts.OnStdout(ev.Data)
			}
		case "stderr":
			stderr.WriteString(ev.Data)
			if opts.OnStderr != nil {
				opts.OnStderr(ev.Data)
			}
		case "exit":
			return &CommandResult{Stdout: stdout.String(), Stderr: stderr.String(), ExitCode: ev.ExitCode}, nil
		case "error":
			return nil, streamFailure(ev)
		}
	}
	if err := st.Err(); err != nil {
		return nil, err
	}
	return nil, transportError(errors.New("the command's output stream ended without an exit status"), true)
}

// streamFailure is the error an "error" event of a streamed command stands for.
func streamFailure(ev ExecEvent) error {
	msg := Redact(ev.Data)
	if msg == "" {
		msg = "command failed"
	}
	detail, _ := json.Marshal(map[string]string{"error": msg, "stage": ev.Stage})
	base := &APIError{Message: msg, Detail: detail, Fields: map[string]any{"error": msg, "stage": ev.Stage}}
	if ev.Stage == "timeout" {
		base.Status = http.StatusRequestTimeout
		return &CommandTimeoutError{base}
	}
	return base
}

// ExecStream runs a command and streams its output as events. The command is
// never retried; when the stream breaks before the "exit" event, Err is a
// *ResultUnknownError. WithRequestTimeout replaces the budget of the stream
// (the command's Timeout + 30 s).
func (sb *Sandbox) ExecStream(ctx context.Context, command []string, opts *ExecOptions, callOpts ...CallOption) (*ExecStream, error) {
	body, timeout := execBody(command, opts)
	spec := &requestSpec{method: http.MethodPost, path: sbPath(sb.ID, "/sse/exec"), json: body, timeout: time.Duration(timeout+30) * time.Second, accept: "text/event-stream", long: true, sent: true}
	if err := newCallConfig(callOpts).apply(spec); err != nil {
		return nil, err
	}
	resp, err := sb.c.do(ctx, spec)
	if err != nil {
		return nil, err
	}
	return &ExecStream{sse: newSSEReader(resp.Body), sent: true}, nil
}

// RunCode runs code in the sandbox's stateful interpreter (public base only).
// WithRequestTimeout replaces the request budget (Timeout + 30 s).
func (sb *Sandbox) RunCode(ctx context.Context, code string, opts *RunCodeOptions, callOpts ...CallOption) (*CodeResult, error) {
	body := map[string]any{"code": code, "language": "python"}
	timeout := 60
	if opts != nil {
		if opts.Language != "" {
			body["language"] = opts.Language
		}
		if opts.ContextID != "" {
			body["contextId"] = opts.ContextID
		}
		if len(opts.Env) > 0 {
			body["envVars"] = opts.Env
		}
		if opts.Timeout > 0 {
			timeout = opts.Timeout
		}
		if opts.Images != "" {
			body["images"] = opts.Images
		}
	}
	body["timeout"] = timeout
	var out CodeResult
	err := sb.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(sb.ID, "/run-code"), json: body, timeout: time.Duration(timeout+30) * time.Second, long: true, sent: true}, newCallConfig(callOpts), &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// Commands covers background commands.
type Commands struct{ sb *Sandbox }

// BackgroundCommand is a command started with Commands.Start, or a handle
// made from its exec id with Commands.Attach (PID 0 = not known).
type BackgroundCommand struct {
	ExecID string `json:"execId"`
	PID    int    `json:"pid"`
	sb     *Sandbox

	mu     sync.Mutex
	stdout string
	stderr string
}

// Stdout returns the standard output the last Result on this handle
// collected ("" before one). Reading a Connect / ConnectFrom stream keeps
// nothing on the handle: each chunk goes to the consumer only.
func (b *BackgroundCommand) Stdout() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stdout
}

// Stderr returns the standard error the last Result on this handle collected
// ("" before one); see Stdout.
func (b *BackgroundCommand) Stderr() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stderr
}

// Result follows the command to its end and returns its output and exit
// code: it attaches to the output stream (calling opts.OnStdout / OnStderr
// per chunk), then asks for the exit status. Output produced before this
// handle attached is only included while the server still holds it. Result
// is the call that collects: the output it read is in the returned
// CommandResult, and is what Stdout / Stderr of the handle hold afterwards
// (also when Result fails part-way).
//
// WithRequestTimeout(d) is the silence bound of the output stream, as on
// Connect — Result fails with a *TransportError when the stream delivers
// nothing for longer than d — and the budget of the wait for the exit status
// that follows it. The stream is closed before Result returns, however it
// returns (a panic in a callback included).
func (b *BackgroundCommand) Result(ctx context.Context, opts *ResultOptions, callOpts ...CallOption) (*CommandResult, error) {
	if opts == nil {
		opts = &ResultOptions{}
	}
	var from *int64
	switch {
	case opts.FromSeq > 0:
		from = &opts.FromSeq
	case opts.FromStart:
		from = new(int64)
	}
	st, err := b.connect(ctx, from, callOpts)
	if err != nil && !IsNotFound(err) {
		return nil, err
	}
	// A 404: already exited and no longer attachable — there is no stream to
	// follow, only the exit status is left.
	var stdout, stderr string
	var streamErr error
	if st != nil {
		stdout, stderr, streamErr = followStream(st, opts)
	}
	b.mu.Lock()
	b.stdout, b.stderr = stdout, stderr
	b.mu.Unlock()
	if streamErr != nil {
		return nil, streamErr
	}
	// The wait for the exit status has the same bound as the stream.
	budget := time.Duration(-1)
	if d := silenceBound(callOpts); d > 0 {
		budget = d
	}
	code, err := b.wait(ctx, budget)
	if err != nil {
		return nil, err
	}
	return &CommandResult{Stdout: stdout, Stderr: stderr, ExitCode: code}, nil
}

// followStream reads a command's output stream to its end, handing each
// chunk to the callbacks, and returns the output it read. The stream is
// closed when it returns, however it returns.
func followStream(st *ExecStream, opts *ResultOptions) (stdout, stderr string, err error) {
	defer st.Close()
	var out, errOut strings.Builder
	for ev, ok := st.Next(); ok; ev, ok = st.Next() {
		switch ev.Kind {
		case "stdout":
			out.WriteString(ev.Data)
			if opts.OnStdout != nil {
				opts.OnStdout(ev.Data)
			}
		case "stderr":
			errOut.WriteString(ev.Data)
			if opts.OnStderr != nil {
				opts.OnStderr(ev.Data)
			}
		}
	}
	err = st.Err()
	if err != nil && !IsTransport(err) {
		err = &TransportError{Err: err}
	}
	return out.String(), errOut.String(), err
}

func startBody(command []string, opts *StartOptions) map[string]any {
	body := map[string]any{"command": command}
	if opts != nil {
		if opts.Cwd != "" {
			body["cwd"] = opts.Cwd
		}
		if len(opts.Env) > 0 {
			body["envVars"] = opts.Env
		}
		if opts.User != "" {
			body["user"] = opts.User
		}
	}
	return body
}

// Start launches a command in the background. WithRequestTimeout bounds the
// request (default 120 s: the start may first have to resume a frozen sandbox).
func (c *Commands) Start(ctx context.Context, command []string, opts *StartOptions, callOpts ...CallOption) (*BackgroundCommand, error) {
	var out BackgroundCommand
	if err := c.sb.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(c.sb.ID, "/commands/start"), json: startBody(command, opts), timeout: bootTimeout}, newCallConfig(callOpts), &out); err != nil {
		return nil, err
	}
	out.sb = c.sb
	return &out, nil
}

// List returns the running background commands.
func (c *Commands) List(ctx context.Context) ([]ProcessInfo, error) {
	var out []ProcessInfo
	err := c.sb.c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: sbPath(c.sb.ID, "/commands"), retry: true}, &out)
	return out, err
}

// Kill sends a signal to a pid (signal 0 = 9).
func (c *Commands) Kill(ctx context.Context, pid, signal int) error {
	if signal == 0 {
		signal = 9
	}
	return c.sb.c.doJSON(ctx, &requestSpec{method: http.MethodPost, path: sbPath(c.sb.ID, "/commands/kill"), json: map[string]int{"pid": pid, "signal": signal}}, nil)
}

// SendStdin writes to a pid's stdin.
func (c *Commands) SendStdin(ctx context.Context, pid int, data string) error {
	return c.sb.c.doJSON(ctx, &requestSpec{method: http.MethodPost, path: sbPath(c.sb.ID, "/commands/send-stdin"), json: map[string]any{"pid": pid, "data": data}}, nil)
}

// Attach returns a handle for a running command from its exec id, without
// sending a request (the "ref" of the other SDKs). pid 0 = not known: Input,
// Close, Wait, Connect / ConnectFrom and Result go by the exec id alone, and
// Kill looks the pid up first. The output the handle has seen (Stdout /
// Stderr) starts empty. An empty exec id is refused client-side: every call
// on such a handle fails before anything is sent.
func (c *Commands) Attach(execID string, pid int) *BackgroundCommand {
	return &BackgroundCommand{ExecID: execID, PID: pid, sb: c.sb}
}

func (b *BackgroundCommand) path(rest string) string {
	return sbPath(b.sb.ID, "/commands/", url.PathEscape(b.ExecID), rest)
}

// Input writes to the command's stdin; returns the byte count written.
func (b *BackgroundCommand) Input(ctx context.Context, data string) (int, error) {
	var out struct {
		Written int `json:"written"`
	}
	err := b.sb.c.doJSON(ctx, &requestSpec{method: http.MethodPost, path: b.path("/input"), json: map[string]string{"data": data}}, &out)
	return out.Written, err
}

// Close closes the command's stdin.
func (b *BackgroundCommand) Close(ctx context.Context) error {
	return b.sb.c.doJSON(ctx, &requestSpec{method: http.MethodPost, path: b.path("/close")}, nil)
}

// Wait blocks until the command exits and returns its exit code.
func (b *BackgroundCommand) Wait(ctx context.Context) (int, error) {
	return b.wait(ctx, -1)
}

// wait is Wait with a budget for the request (negative: none).
func (b *BackgroundCommand) wait(ctx context.Context, timeout time.Duration) (int, error) {
	var out struct {
		ExitCode int `json:"exitCode"`
	}
	err := b.sb.c.doJSON(ctx, &requestSpec{method: http.MethodPost, path: b.path("/wait"), timeout: timeout, long: true}, &out)
	return out.ExitCode, err
}

// Kill signals the command (signal 0 = 9). The signal goes by pid: when the
// handle has none (Commands.Attach with pid 0), the running commands are
// listed once, the pid of the row with this exec id is kept on the handle
// (PID), and then the signal is sent. No such row is a *NotFoundError (Status
// 404) made by the SDK: no signal is sent.
func (b *BackgroundCommand) Kill(ctx context.Context, signal int) error {
	if strings.TrimSpace(b.ExecID) == "" {
		return errors.New("sbbox: BackgroundCommand.Kill: the handle has no exec id")
	}
	b.mu.Lock()
	pid := b.PID
	b.mu.Unlock()
	if pid == 0 {
		rows, err := b.sb.Commands.List(ctx)
		if err != nil {
			return err
		}
		for _, r := range rows {
			if r.ExecID == b.ExecID {
				pid = r.PID
				break
			}
		}
		if pid == 0 {
			return &NotFoundError{&APIError{Status: http.StatusNotFound, Fields: map[string]any{},
				Message: fmt.Sprintf("command %s is not running in sandbox %s (it is not in the list of commands)", b.ExecID, b.sb.ID)}}
		}
		b.mu.Lock()
		b.PID = pid
		b.mu.Unlock()
	}
	return b.sb.Commands.Kill(ctx, pid, signal)
}

// Connect attaches to the command's output stream (SSE; user guide §8.3 /
// §15.4). Each chunk is handed to the consumer and nothing is kept: reading
// the stream does not fill Stdout / Stderr of the handle, so a long-running
// command costs no memory beyond the chunk in hand (Result is the call that
// collects).
// The stream yields "stdout" / "stderr" events carrying Seq, a "gap"
// event when the server had to drop unread output, "error" on a server-side
// failure, and a final "done" event once the command has exited. Detaching
// never kills the command. A stream that does not exist (an unknown exec id,
// a command the server already reaped) is a *NotFoundError, not an empty
// stream; a reaped command may also answer an "error" event followed by
// "done". Connect sends no position.
//
// The stream holds a connection until it ends, is closed, or ctx is done:
// defer its Close. It has no deadline of its own — it lasts as long as the
// command. WithRequestTimeout(d) gives it a silence bound: the longest it may
// wait for the response headers, and then for the next bytes, without
// receiving any. It is not the life of the stream (one that keeps delivering
// runs on), time the consumer takes between two events does not count, and it
// is never sent to the server. When it is exceeded the call (or Next, with
// Err) fails with a *TransportError wrapping context.DeadlineExceeded and the
// response is closed; the command keeps running. Other options are ignored.
//
// The request is sent here, not at the first Next: a stream that is opened
// has made its request, so close it even when it is never read.
func (b *BackgroundCommand) Connect(ctx context.Context, opts ...CallOption) (*ExecStream, error) {
	return b.connect(ctx, nil, opts)
}

// ConnectFrom is Connect re-attaching after fromSeq (the last Seq you
// processed) so nothing is replayed. 0 is a position too: from the first
// event (from_seq=0). A negative fromSeq sends no position, like Connect.
// It takes the options of Connect.
func (b *BackgroundCommand) ConnectFrom(ctx context.Context, fromSeq int64, opts ...CallOption) (*ExecStream, error) {
	if fromSeq < 0 {
		return b.connect(ctx, nil, opts)
	}
	return b.connect(ctx, &fromSeq, opts)
}

// silenceBound is the WithRequestTimeout of a long-lived stream: there it
// bounds each wait for bytes, not the stream.
func silenceBound(opts []CallOption) time.Duration {
	if d := newCallConfig(opts).requestTimeout; d > 0 {
		return d
	}
	return 0
}

func (b *BackgroundCommand) connect(ctx context.Context, fromSeq *int64, opts []CallOption) (*ExecStream, error) {
	spec := &requestSpec{method: http.MethodGet, path: b.path("/connect"), timeout: -1, accept: "text/event-stream", long: true, idle: silenceBound(opts)}
	if fromSeq != nil {
		spec.query = url.Values{"from_seq": {strconv.FormatInt(*fromSeq, 10)}}
	}
	resp, err := b.sb.c.do(ctx, spec)
	if err != nil {
		return nil, err
	}
	return &ExecStream{sse: newSSEReader(resp.Body)}, nil
}

// Files covers the sandbox filesystem.
type Files struct{ sb *Sandbox }

func fileQuery(path, user string) url.Values {
	q := url.Values{"path": {path}}
	if user != "" {
		q.Set("user", user)
	}
	return q
}

// Write stores data (a []byte, a string or an io.Reader) at path; returns the
// byte count written. user "" = the sandbox default user. An io.Reader is
// streamed as by WriteStream. When the byte count is known it is compared
// with what the sandbox stored (*IncompleteWriteError).
func (f *Files) Write(ctx context.Context, path string, data any, user string) (int64, error) {
	switch d := data.(type) {
	case []byte:
		return f.write(ctx, path, bytes.NewReader(d), int64(len(d)), false, user, 0)
	case string:
		return f.write(ctx, path, strings.NewReader(d), int64(len(d)), false, user, 0)
	case io.Reader:
		return f.WriteStream(ctx, path, d, &WriteOptions{User: user})
	default:
		return 0, fmt.Errorf("sbbox: Files.Write: unsupported data type %T", data)
	}
}

// WriteStream stores what r yields at path without loading it whole; returns
// the byte count written. When the length is known — opts.Size, or detected
// for *os.File (from its current position), *bytes.Reader, *bytes.Buffer,
// *strings.Reader and anything else with Len() int — it is sent as
// Content-Length and compared with what the sandbox stored
// (*IncompleteWriteError); otherwise the body goes out chunked and nothing is
// compared. r is not closed. File writes are never retried.
func (f *Files) WriteStream(ctx context.Context, path string, r io.Reader, opts *WriteOptions) (int64, error) {
	if r == nil {
		return 0, errors.New("sbbox: Files.WriteStream: nil reader")
	}
	if opts == nil {
		opts = &WriteOptions{}
	}
	size := int64(-1)
	if n, ok := readerSize(r); ok {
		size = n
	}
	if opts.Size > 0 {
		if size >= 0 && size != opts.Size {
			return 0, fmt.Errorf("sbbox: Files.WriteStream: Size=%d does not match the %d bytes of the reader", opts.Size, size)
		}
		size = opts.Size
	}
	return f.write(ctx, path, r, size, true, opts.User, opts.Timeout)
}

// readerSize is the number of bytes r will yield, when its type tells.
func readerSize(r io.Reader) (int64, bool) {
	switch v := r.(type) {
	case *os.File:
		fi, err := v.Stat()
		if err != nil || !fi.Mode().IsRegular() {
			return 0, false
		}
		pos, err := v.Seek(0, io.SeekCurrent)
		if err != nil || pos > fi.Size() {
			return 0, false
		}
		return fi.Size() - pos, true
	case interface{ Len() int }:
		return int64(v.Len()), true
	}
	return 0, false
}

const fileTimeout = 10 * time.Minute

func (f *Files) write(ctx context.Context, path string, r io.Reader, size int64, stream bool, user string, timeout time.Duration) (int64, error) {
	if timeout <= 0 {
		timeout = fileTimeout
	}
	var out struct {
		Written *int64 `json:"written"`
	}
	spec := &requestSpec{method: http.MethodPost, path: sbPath(f.sb.ID, "/files/stream"), query: fileQuery(path, user), raw: r, timeout: timeout, long: true, rawStream: stream, rawLen: size}
	if err := f.sb.c.doJSON(ctx, spec, &out); err != nil {
		return 0, err
	}
	if out.Written == nil {
		return 0, nil
	}
	if size >= 0 && *out.Written != size {
		return *out.Written, &IncompleteWriteError{Path: path, Expected: size, Written: *out.Written}
	}
	return *out.Written, nil
}

// WriteMany writes several files, opts.Concurrency at a time (default 4), and
// returns the byte count of each, in the order given. The first failure
// cancels the writes still running and is returned; the counts of the files
// that did not complete are 0.
func (f *Files) WriteMany(ctx context.Context, files []FileWrite, opts *WriteManyOptions) ([]int64, error) {
	if opts == nil {
		opts = &WriteManyOptions{}
	}
	workers := opts.Concurrency
	if workers <= 0 {
		workers = 4
	}
	if workers > len(files) {
		workers = len(files)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	counts := make([]int64, len(files))
	var (
		wg       sync.WaitGroup
		once     sync.Once
		firstErr error
	)
	next := make(chan int)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				fw := files[i]
				user := fw.User
				if user == "" {
					user = opts.User
				}
				var n int64
				var err error
				if r, ok := fw.Data.(io.Reader); ok {
					n, err = f.WriteStream(ctx, fw.Path, r, &WriteOptions{User: user, Size: fw.Size})
				} else {
					n, err = f.Write(ctx, fw.Path, fw.Data, user)
				}
				counts[i] = n
				if err != nil {
					once.Do(func() { firstErr = err; cancel() })
				}
			}
		}()
	}
feed:
	for i := range files {
		select {
		case next <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(next)
	wg.Wait()
	if firstErr == nil && ctx.Err() != nil && len(files) > 0 {
		// The caller's context ended before every file was handed out.
		return counts, &TransportError{Err: ctx.Err()}
	}
	return counts, firstErr
}

// Open returns the file's body as a stream; the caller closes it.
func (f *Files) Open(ctx context.Context, path, user string) (io.ReadCloser, error) {
	return f.ReadStream(ctx, path, &ReadOptions{User: user})
}

// ReadStream returns the file's body as a stream, never held in memory as a
// whole; the caller closes it. opts nil = default user, 10 minutes.
func (f *Files) ReadStream(ctx context.Context, path string, opts *ReadOptions) (io.ReadCloser, error) {
	if opts == nil {
		opts = &ReadOptions{}
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = fileTimeout
	}
	resp, err := f.sb.c.do(ctx, &requestSpec{method: http.MethodGet, path: sbPath(f.sb.ID, "/files/stream"), query: fileQuery(path, opts.User), retry: true, timeout: timeout, accept: "*/*", long: true})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// Download streams the file into dest — a local path or an io.Writer — and
// returns the byte count.
//
// With a path, the bytes go to a temporary file in the same directory
// (<dest>.<random>.part) that is renamed onto dest once the whole file has
// arrived. On any failure (a missing file, a broken connection, a full disk)
// the temporary file is removed: no empty or partial file is left, and a
// file that was already at dest keeps its content. A dest that is a symbolic
// link is written through, and a replaced file keeps its permission bits.
//
// An io.Writer is written as the bytes arrive and is the caller's to discard
// when the transfer fails.
func (f *Files) Download(ctx context.Context, path string, dest any, opts *ReadOptions) (int64, error) {
	var w io.Writer
	var part *partFile
	switch d := dest.(type) {
	case string:
		// Ask for the file first: nothing is created for a missing remote file.
	case io.Writer:
		w = d
	default:
		return 0, fmt.Errorf("sbbox: Files.Download: unsupported dest type %T (want a path or an io.Writer)", dest)
	}
	rc, err := f.ReadStream(ctx, path, opts)
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	if name, ok := dest.(string); ok {
		if part, err = newPartFile(name); err != nil {
			return 0, err
		}
		w = part.f
	}
	sink := &sinkWriter{w: w}
	n, err := io.Copy(sink, rc)
	if part != nil {
		if cerr := part.finish(err == nil); err == nil && cerr != nil {
			err = cerr
			sink.err = cerr
		}
	}
	if err != nil {
		if sink.err != nil {
			return n, sink.err // the local side failed
		}
		return n, &TransportError{Err: err}
	}
	return n, nil
}

// partFile is the temporary file of a download to a path.
type partFile struct {
	f     *os.File
	final string
}

func newPartFile(dest string) (*partFile, error) {
	final := dest
	// Write through a symbolic link, as writing to dest itself would.
	if resolved, err := filepath.EvalSymlinks(dest); err == nil {
		final = resolved
	}
	suffix := make([]byte, 6)
	if _, err := rand.Read(suffix); err != nil {
		return nil, err
	}
	tmp := final + "." + hex.EncodeToString(suffix) + ".part"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return nil, err
	}
	return &partFile{f: f, final: final}, nil
}

// finish closes the temporary file and, when the transfer was complete,
// renames it onto the destination; otherwise (or when that fails) it is
// removed.
func (p *partFile) finish(complete bool) error {
	tmp := p.f.Name()
	err := p.f.Close()
	if complete && err == nil {
		if fi, serr := os.Stat(p.final); serr == nil {
			// A replaced file keeps its permissions.
			_ = os.Chmod(tmp, fi.Mode().Perm())
		}
		err = os.Rename(tmp, p.final)
	}
	if !complete || err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

// sinkWriter remembers a write error, to tell a local failure from a broken
// download.
type sinkWriter struct {
	w   io.Writer
	err error
}

func (s *sinkWriter) Write(p []byte) (int, error) {
	n, err := s.w.Write(p)
	if err != nil {
		s.err = err
	}
	return n, err
}

// Read returns the file's bytes.
func (f *Files) Read(ctx context.Context, path, user string) ([]byte, error) {
	rc, err := f.Open(ctx, path, user)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return nil, &TransportError{Err: err}
	}
	return b, nil
}

// ReadText returns the file as a UTF-8 string.
func (f *Files) ReadText(ctx context.Context, path, user string) (string, error) {
	b, err := f.Read(ctx, path, user)
	return string(b), err
}

// ReadTo copies the file into w and returns the byte count.
func (f *Files) ReadTo(ctx context.Context, path, user string, w io.Writer) (int64, error) {
	rc, err := f.Open(ctx, path, user)
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	n, err := io.Copy(w, rc)
	if err != nil {
		return n, &TransportError{Err: err}
	}
	return n, nil
}

// List returns a directory's entries ("" = "/"; missing dir = empty).
func (f *Files) List(ctx context.Context, path, user string) ([]FileEntry, error) {
	if path == "" {
		path = "/"
	}
	var out []FileEntry
	err := f.sb.c.doJSON(ctx, &requestSpec{method: http.MethodGet, path: sbPath(f.sb.ID, "/files/list"), query: fileQuery(path, user), retry: true}, &out)
	return out, err
}

// Pty covers interactive terminals.
type Pty struct{ sb *Sandbox }

// PtySession is an open terminal: one started with Pty.Open, or a handle made
// from its exec id with Pty.Attach.
type PtySession struct {
	ExecID string `json:"execId"`
	PID    int    `json:"pid"`
	sb     *Sandbox
}

// Open starts a terminal (opts nil = /bin/bash 24×80). WithRequestTimeout
// bounds the request (default 120 s).
func (p *Pty) Open(ctx context.Context, opts *PtyOptions, callOpts ...CallOption) (*PtySession, error) {
	body := map[string]any{"command": []string{"/bin/bash"}, "rows": 24, "cols": 80}
	if opts != nil {
		if len(opts.Command) > 0 {
			body["command"] = opts.Command
		}
		if opts.Rows > 0 {
			body["rows"] = opts.Rows
		}
		if opts.Cols > 0 {
			body["cols"] = opts.Cols
		}
		if opts.Cwd != "" {
			body["cwd"] = opts.Cwd
		}
		if len(opts.Env) > 0 {
			body["envVars"] = opts.Env
		}
	}
	var out PtySession
	if err := p.sb.c.call(ctx, &requestSpec{method: http.MethodPost, path: sbPath(p.sb.ID, "/pty"), json: body, timeout: bootTimeout}, newCallConfig(callOpts), &out); err != nil {
		return nil, err
	}
	out.sb = p.sb
	return &out, nil
}

// Attach returns a handle for an open terminal from its exec id, without
// sending a request (the "ref" of the other SDKs). Input, Resize, Kill and
// Connect go by the exec id alone; pid 0 = not known. An empty exec id is
// refused client-side: every call on such a handle fails before anything is
// sent.
func (p *Pty) Attach(execID string, pid int) *PtySession {
	return &PtySession{ExecID: execID, PID: pid, sb: p.sb}
}

func (s *PtySession) path(rest string) string {
	return sbPath(s.sb.ID, "/pty/", url.PathEscape(s.ExecID), rest)
}

// Input sends raw bytes to the terminal.
func (s *PtySession) Input(ctx context.Context, data []byte) error {
	return s.sb.c.doJSON(ctx, &requestSpec{method: http.MethodPost, path: s.path("/input"), raw: bytes.NewReader(data)}, nil)
}

// Resize changes the terminal size.
func (s *PtySession) Resize(ctx context.Context, rows, cols int) error {
	return s.sb.c.doJSON(ctx, &requestSpec{method: http.MethodPost, path: s.path("/resize"), json: map[string]int{"rows": rows, "cols": cols}}, nil)
}

// Kill ends the terminal.
func (s *PtySession) Kill(ctx context.Context) error {
	return s.sb.c.doJSON(ctx, &requestSpec{method: http.MethodPost, path: s.path("/kill")}, nil)
}

// Connect streams the terminal's output (SSE). The stream holds a connection
// until it ends, is closed, or ctx is done: defer its Close.
// WithRequestTimeout(d) is its silence bound, as on a command's Connect: the
// longest wait for the response headers and for the next bytes; on expiry
// Next returns false and Err is a *TransportError wrapping
// context.DeadlineExceeded.
func (s *PtySession) Connect(ctx context.Context, opts ...CallOption) (*PtyStream, error) {
	resp, err := s.sb.c.do(ctx, &requestSpec{method: http.MethodGet, path: s.path("/connect"), timeout: -1, accept: "text/event-stream", long: true, idle: silenceBound(opts)})
	if err != nil {
		return nil, err
	}
	return &PtyStream{sse: newSSEReader(resp.Body)}, nil
}

// ConnectWS opens a bidirectional terminal over WebSocket (GET …/ws/pty).
// opts nil = /bin/bash 24×80.
func (p *Pty) ConnectWS(ctx context.Context, opts *PtyOptions) (*PtyWS, error) {
	if err := checkPath(sbPath(p.sb.ID, "/ws/pty")); err != nil {
		return nil, err
	}
	u, err := url.Parse(p.sb.c.baseURL + sbPath(p.sb.ID, "/ws/pty"))
	if err != nil {
		return nil, err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	c := p.sb.c
	// A terminal holds its connection for as long as it is open: it counts
	// against the long-running pool until Close (or the end of the stream).
	release, err := c.longGate.acquire(ctx, c.poolTimeout)
	if err != nil {
		return nil, err
	}
	key, err := c.authKey(ctx)
	if err != nil {
		release()
		return nil, err
	}
	dial := func(key string) (*wsConn, error) {
		hdr := http.Header{}
		for k, v := range c.headers {
			hdr.Set(k, v)
		}
		hdr.Set("X-Api-Key", key)
		hdr.Set("User-Agent", c.userAgent())
		if c.hook != nil {
			// The hook sees the handshake as the GET request it is.
			hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+sbPath(p.sb.ID, "/ws/pty"), nil)
			if err != nil {
				return nil, err
			}
			hreq.Header = hdr
			if err := c.hook(hreq); err != nil {
				return nil, fmt.Errorf("sbbox: request hook: %w", err)
			}
			hdr = hreq.Header
		}
		return wsDial(ctx, u.String(), hdr, c)
	}
	conn, err := dial(key)
	if err != nil && IsAuthentication(err) && c.oidc.renewable() {
		// A keyless client's key was refused: one fresh exchange, one more try.
		if key, err = c.oidc.replace(ctx, key); err == nil {
			conn, err = dial(key)
		}
	}
	if err != nil {
		release()
		return nil, err
	}
	first := map[string]any{}
	if opts != nil {
		if len(opts.Command) > 0 {
			first["command"] = opts.Command
		}
		if opts.Rows > 0 {
			first["rows"] = opts.Rows
		}
		if opts.Cols > 0 {
			first["cols"] = opts.Cols
		}
		if opts.Cwd != "" {
			first["cwd"] = opts.Cwd
		}
		if len(opts.Env) > 0 {
			first["envVars"] = opts.Env
		}
	}
	if err := conn.writeJSON(first); err != nil {
		conn.Close()
		release()
		return nil, err
	}
	ws := &PtyWS{conn: conn, release: release}
	// The context the terminal was opened with ends it, like every stream.
	ws.stop = context.AfterFunc(ctx, ws.drop)
	return ws, nil
}

// PtyWS is a WebSocket terminal. It holds its connection (and a slot of the
// pool for long-running calls) until the terminal exits, Close is called, or
// the context ConnectWS was given is done: defer Close. Close is idempotent
// and may be called while Next is waiting; after it Next returns false.
type PtyWS struct {
	conn    *wsConn
	release func()
	stop    func() bool
	once    sync.Once
	// closed: the consumer called Close; frames already read from the socket
	// are not handed out after it.
	closed atomic.Bool
}

// drop closes the socket and gives the pool slot back, once. It is what the
// context watcher runs.
func (w *PtyWS) drop() {
	w.once.Do(func() {
		_ = w.conn.conn.Close()
		w.release()
	})
}

// finish is drop for the reader's side (the terminal ended, the socket
// broke): the context watcher is unregistered first.
func (w *PtyWS) finish() {
	if w.stop != nil {
		w.stop()
	}
	w.drop()
}

// Next returns the next output / exit / error event; false on close.
func (w *PtyWS) Next() (PtyEvent, bool) {
	for {
		if w.closed.Load() {
			return PtyEvent{}, false
		}
		msg, err := w.conn.readText()
		if err != nil || w.closed.Load() {
			w.finish()
			return PtyEvent{}, false
		}
		var f struct {
			Type     string `json:"type"`
			Data     string `json:"data"`
			ExitCode int    `json:"exitCode"`
			Error    string `json:"error"`
		}
		if json.Unmarshal(msg, &f) != nil {
			continue
		}
		switch f.Type {
		case "stdout", "data":
			return PtyEvent{Data: f.Data}, true
		case "exit":
			w.finish()
			return PtyEvent{Exit: true, ExitCode: f.ExitCode, Reason: "exit"}, true
		case "error":
			w.finish()
			return PtyEvent{Exit: true, Error: f.Error}, true
		}
	}
}

// Input sends keystrokes.
func (w *PtyWS) Input(data string) error {
	return w.conn.writeJSON(map[string]string{"type": "stdin", "data": data})
}

// Resize changes the terminal size.
func (w *PtyWS) Resize(rows, cols int) error {
	return w.conn.writeJSON(map[string]any{"type": "resize", "rows": rows, "cols": cols})
}

// Kill ends the terminal process.
func (w *PtyWS) Kill() error { return w.conn.writeJSON(map[string]string{"type": "kill"}) }

// Close closes the connection. Calling it again, or after the terminal has
// ended, does nothing.
func (w *PtyWS) Close() error {
	w.closed.Store(true)
	if w.stop != nil {
		w.stop()
	}
	var err error
	w.once.Do(func() {
		err = w.conn.Close()
		w.release()
	})
	return err
}
