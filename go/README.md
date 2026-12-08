# SB-Box Go SDK

Go client for [Genspark SB-Box](https://www.genspark.ai/sb-box/intro) sandboxes — create isolated
machines, run commands, move files, freeze and resume them, all from Go.

[Product page](https://www.genspark.ai/sb-box/intro) · [Documentation](https://www.genspark.ai/sb-box/docs) ·
[API reference on pkg.go.dev](https://pkg.go.dev/github.com/genspark-ai/sb-box-sdk/go)

- Go 1.21+, standard library only (no third-party dependencies).
- Context-aware, typed errors, automatic retries for idempotent calls.

## Install

```bash
go get github.com/genspark-ai/sb-box-sdk/go
```

## Quickstart

```go
package main

import (
	"context"
	"fmt"
	"log"

	sbbox "github.com/genspark-ai/sb-box-sdk/go"
)

func main() {
	ctx := context.Background()
	client, err := sbbox.New() // reads SBBOX_API_KEY (or GSK_API_KEY)
	if err != nil {
		log.Fatal(err)
	}

	sb, err := client.Sandboxes.Create(ctx, sbbox.CreateOptions{Template: "base", Timeout: 600})
	if err != nil {
		log.Fatal(err)
	}
	defer sb.Kill(ctx)

	res, _ := sb.Exec(ctx, []string{"echo", "hello"}, nil)
	fmt.Print(res.Stdout) // hello

	sb.Files.Write(ctx, "/home/user/a.txt", "some text", "")
	text, _ := sb.Files.ReadText(ctx, "/home/user/a.txt", "")
	fmt.Println(text)

	sb.Freeze(ctx, true)  // snapshot; only the disk bills while frozen
	sb.Resume(ctx, 0)     // back in about a second, memory included
	fmt.Println(sb.PortURL(3000)) // public URL of a port served inside the sandbox
}
```

## Configuration

| Option | Environment | Default |
|---|---|---|
| `sbbox.WithAPIKey(key)` | `SBBOX_API_KEY`, then `GSK_API_KEY` | required (not with `NewFromOIDC`, see below) |
| `sbbox.WithBaseURL(url)` | `SBBOX_BASE_URL` | `https://www.genspark.ai/api/sb-box/v1` |
| `sbbox.WithTimeout(d)` | — | 60 s per request |
| `sbbox.WithRetries(n)` | — | 3; `0` repeats nothing, the wait on `503` + `Retry-After` included |
| `sbbox.WithConnectTimeout(d)` | — | 10 s to connect, whatever the budget of the call is |
| `sbbox.WithUserAgentSuffix(s)` | — | — |
| `sbbox.WithDefaultHeaders(map[string]string{…})` | — | added to every request (not `X-Api-Key` / `User-Agent`: `New` fails) |
| `sbbox.WithRequestHook(func(*http.Request) error)` | — | runs on every request before it is sent, e.g. to refresh a credential |
| `sbbox.WithPoolLimits(l)`, `sbbox.WithLongPoolLimits(l)` (`sbbox.PoolLimits{MaxConns, MaxIdleConns}`) | — | 100 connections for short calls, 200 for long-running ones; 20 idle kept |
| `sbbox.WithPoolTimeout(d)` | — | 15 s to get a free connection, then `*PoolTimeoutError` |
| `sbbox.WithHTTPClient(c)`, `sbbox.WithLongHTTPClient(c)` | — | the SDK's own two pools |

Per call — trailing options of the lifecycle and command calls (`Create`, `Freeze`, `Resume`,
`Rollback`, `Clone`, `Reset`, `Migrate`, `GrowDisk`, `SetTimeout`, `Grant`, `Exec`, `ExecStream`,
`RunCode`, `Commands.Start`, `Pty.Open`, `Templates.Build`), on the handle and on
`client.Sandboxes` by id alike:

| Option | What it does |
|---|---|
| `sbbox.WithRequestTimeout(d)` | how long each request of the call may take, in place of the default (120 s for the lifecycle calls, `Commands.Start`, `Pty.Open` and `Templates.Build`; the command `Timeout` + 30 s for `Exec` / `ExecStream` / `RunCode`; `WithTimeout` for `SetTimeout` and `Grant`). Never sent to the server |
| `sbbox.WithWaitOnBusy(false)` | `Clone` / `Reset` / `Migrate`: return the first `503` at once (`*ServerError`, `RetryAfter`) instead of waiting it out |
| `sbbox.WithExtraBody(map[string]any{…})`, `sbbox.WithExtraQuery(map[string]any{…})` | fields and query parameters the SDK does not model yet; your key wins over the SDK's |
| `sbbox.WithLifetime(seconds)` | `SetTimeout` / `Resume` / `Rollback` / `Create`: a lifetime with a fraction (`1.5`), sent as given |

Retries: reads and idempotent lifecycle calls retry on 502/503/504 and connection errors;
`Create`, `Exec`, `RunCode` and file writes never retry.

All durations sent to the API (`Timeout` on create / resume / exec / run code,
`SetTimeout`) are **seconds**.

## Keyless access from CI (OIDC)

No key in your pipeline: make a trust rule for the job's identity in the API keys settings
(where keyless access is enabled for your account), then let the job exchange its own OIDC
token for a short-lived key.

```go
const audience = "gsk/tr-…" // shown on the trust rule

// GitHub Actions job with `permissions: id-token: write`
client, err := sbbox.NewFromOIDC(sbbox.GitHubActionsTokenSource(audience))
if err != nil {
	log.Fatal(err)
}
sb, err := client.Sandboxes.Create(ctx, sbbox.CreateOptions{})
```

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    permissions:
      id-token: write   # lets the job ask for its OIDC token
      contents: read
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with: { go-version: stable }
      - run: go run ./ci/sandbox-tests   # no SBBOX_API_KEY secret
```

The token is exchanged on the first request (not in `NewFromOIDC`), the key is renewed shortly
before it expires, and exchanged once more when a request is answered `401`. Concurrent
requests share one exchange. `NewFromOIDC` takes every option of `New` except `WithAPIKey`,
and does not read `SBBOX_API_KEY` / `GSK_API_KEY`.

A `sbbox.TokenSource` is any `func(ctx context.Context) (string, error)` that returns a fresh
token, so every OIDC issuer works the same way — GitLab `id_tokens` (read the variable), a
Kubernetes projected service-account token (read its file on each call):

```go
client, err := sbbox.NewFromOIDC(func(ctx context.Context) (string, error) {
	b, err := os.ReadFile("/var/run/secrets/tokens/sbbox") // audience: the rule's
	return strings.TrimSpace(string(b)), err
})
```

`sbbox.StaticToken(token)` works for one short job: its key cannot be renewed, and once it has
expired calls fail with `*OIDCError`. The rule's subjects must equal the token's `sub` exactly.
A refused token is an `*AuthenticationError` that says what to check; a token that cannot be
obtained, or a key that expired and cannot be renewed, is an `*OIDCError` (`sbbox.IsOIDC`).
`sbbox.GitHubActionsToken(ctx, audience)` returns the job's token itself, and
`sbbox.ExchangeOIDCToken(ctx, token)` does a single exchange and returns the
`*sbbox.ExchangedKey` (`APIKey`, `KeyID`, `ExpiresIn`, `Scopes`, `Rule`) — printing it never
shows the key.

## What you can do

```go
// Account
client.Regions(ctx); client.Limits(ctx); client.Usage(ctx, 30)

// Templates
b, _ := client.Templates.Build(ctx, sbbox.TemplateBuildRequest{Name: "py", Image: "python:3.12"})
tpl, err := client.Templates.WaitReady(ctx, b.TemplateID, 0, 0) // *sbbox.TemplateBuildError on failure
client.Templates.List(ctx); client.Templates.Shared(ctx); client.Templates.Get(ctx, id)
client.Templates.Delete(ctx, id)
client.Templates.Grant(ctx, id, userID, &sbbox.GrantOptions{Perm: "read"}) // Grants / Revoke

// Sandboxes
client.Sandboxes.Create / List(ctx, "running", "frozen") / Shared / Get / Kill
sb := client.Sandboxes.Ref(id)                                         // a handle from an id: no request (see below)
page, _ := client.Sandboxes.ListPage(ctx, []string{"running"})         // page.Items, page.HasMore, page.Raw
client.Sandboxes.Create(ctx, sbbox.CreateOptions{Template: "mine", Region: "westus2"}) // where the name is looked up
client.Sandboxes.Freeze(ctx, id, true) / Resume / Rollback / Clone / SetTimeout / Reset / Metrics
client.Sandboxes.GrowDisk / Migrate
client.Sandboxes.Grant / Grants / Revoke

// Sandbox handle
sb.Exec(ctx, argv, &sbbox.ExecOptions{Cwd: "/w", Timeout: 120})       // exit code is data, not an error
st, _ := sb.ExecStream(ctx, sbbox.ShellCommand("make test"), nil)        // SSE: stdout / stderr / exit
for ev, ok := st.Next(); ok; ev, ok = st.Next() { fmt.Print(ev.Data) }
sb.RunCode(ctx, "import math; math.pi", nil)                           // stateful interpreter (base template)
bg, _ := sb.Commands.Start(ctx, []string{"npm", "run", "dev"}, nil)     // Input / Close / Wait / Kill / Connect / Result
sb.Files.Write / Read / ReadText / ReadTo / Open / List
sb.Files.WriteStream / WriteMany / ReadStream / Download               // large files, see below

// Output as it arrives, and still the full result at the end
res, err := sb.Exec(ctx, sbbox.ShellCommand("make test"), &sbbox.ExecOptions{
	OnStdout: func(s string) { fmt.Print(s) },
	OnStderr: func(s string) { fmt.Fprint(os.Stderr, s) },
})
res, err = bg.Result(ctx, nil) // follow a background command to its end: res.Stdout, res.Stderr, res.ExitCode

// Disk and template
up, _ := sb.GrowDisk(ctx, 40, nil)                                     // up.Applied, up.Pending, up.Done()
mg, _ := sb.Migrate(ctx, sbbox.MigrateOptions{TemplateID: "tpl-…"})    // keeps the disk, cold boot; mg.Changed
p, _ := sb.Pty.Open(ctx, nil); p.Input(ctx, []byte("ls\n")); p.Connect(ctx)
ws, _ := sb.Pty.ConnectWS(ctx, &sbbox.PtyOptions{Rows: 40, Cols: 120}) // bidirectional WebSocket terminal
```

`Freeze(ctx, true)` waits until the sandbox is frozen even when the server answers
"freezing"; `Clone` waits while the clone is still starting.

## Handles from ids

A service that keeps sandbox ids in its own store does not need to fetch a record before
every call:

```go
sb := client.Sandboxes.Ref(sandboxID) // no request, no error
res, err := sb.Exec(ctx, []string{"make", "test"}, nil,
	sbbox.WithRequestTimeout(10*time.Minute))  // the first request is the exec itself
if sbbox.IsNotFound(err) { /* unknown id, or the sandbox was killed */ }

cmd := sb.Commands.Attach(execID, 0) // a running command from its exec id; pid 0 = not known
st, err := cmd.ConnectFrom(ctx, lastSeq) // 0 = from the first event
err = cmd.Kill(ctx, 15)              // looks the pid up once, then signals
term := sb.Pty.Attach(ptyExecID, 0)  // Input / Resize / Kill / Connect
```

`Ref` returns the same `*Sandbox` as `Get`, holding the id only: `State` is `""` and
`PortURL(port)` is `""` until `Refresh` — or a lifecycle call that answers the record
(`Freeze`, `Resume`, `Rollback`, `Reset`, `GrowDisk`, `Migrate`) — fills the record in. Nothing
else fetches it. An empty id is refused on first use, before anything is sent.

```go
// One request, no waiting, and a field the SDK does not know yet:
_, err := client.Sandboxes.Reset(ctx, id, sbbox.WithWaitOnBusy(false),
	sbbox.WithExtraBody(map[string]any{"someNewField": true}))
var api *sbbox.APIError
if errors.As(err, &api) && api.Status == 503 {
	retryIn := api.RetryAfter                  // also api.Header.Get("Retry-After"), api.Body
}
client.Sandboxes.SetTimeout(ctx, id, 0, sbbox.WithLifetime(90.5)) // 90.5 s from now
```

## Errors

Every failed call returns an error wrapping `*sbbox.APIError` (`Status`, `Code`,
`Message`, `Detail`, `RetryAfter`, `RequestID`, `Fields`, and the response itself: `Header`,
an `http.Header`, and `Body`, its raw text — on streamed calls and the keyless exchange too).
Use the typed errors or helpers to branch:

```go
sb, err := client.Sandboxes.Create(ctx, sbbox.CreateOptions{})
var limit *sbbox.LimitError
switch {
case sbbox.IsInsufficientCredits(err): // 402 — add credits
case sbbox.IsPlanRequired(err):        // 403 — upgrade required
case errors.As(err, &limit):           // 409 — limit.Limit(), limit.Current()
case sbbox.IsNotFound(err):            // 404 — unknown id, or the sandbox was killed
case sbbox.IsMemoryExpired(err):       // 428 — resume refused; call Reset
case sbbox.IsDiskLost(err):            // 410 — disk gone; branch on Recovery(): reset/recreate after Resume, resume/rollback/recreate after Reset
case sbbox.IsCommandTimeout(err):      // 408 — exec / run code hit its timeout
case sbbox.IsResultUnknown(err):       // connection lost after an exec / run code was sent: it may have run
case sbbox.IsPoolTimeout(err):         // no free connection within the pool timeout; nothing was sent
case sbbox.IsTransport(err):           // any other network failure (also true for the two above)
}
```

| Status | Type |
|---|---|
| 400 / 422 | `*ValidationError` |
| 401 | `*AuthenticationError` |
| 402 | `*InsufficientCreditsError` |
| 403 | `*PlanRequiredError`, else `*ForbiddenError` |
| 404 | `*NotFoundError` (`*RegionRetiredError` for a retired region) |
| 408 | `*CommandTimeoutError` |
| 409 | `*LimitError`, `*InterpreterUnavailableError`, else `*ConflictError` |
| 410 | `*DiskLostError` |
| 428 | `*MemoryExpiredError` |
| 499 | `*ClientDisconnectedError` |
| 5xx | `*InterpreterStartFailedError` (502 interpreter), else `*ServerError` |
| 3xx, any other 4xx | `*APIError` itself — the SDK does not follow redirects: `Header.Get("Location")` says where one pointed |
| — | `*TransportError` — no response (connection / IO failure) |
| — | `*ResultUnknownError` — the connection broke after an `Exec` / `ExecStream` / `RunCode` request was sent: the command may have run. Also a `*TransportError`; these calls are never retried for you |
| — | `*PoolTimeoutError` — no free connection within the pool timeout; nothing was sent. Also a `*TransportError` (`errors.Is(err, sbbox.ErrPoolTimeout)`) |
| — | `*IncompleteWriteError` — a file write stored a different number of bytes than were sent (`Expected`, `Written`) |
| — | `*OIDCError` — keyless access: the OIDC token could not be obtained, or its key expired and cannot be renewed (`sbbox.IsOIDC`) |

Redaction covers everything an error exposes. Whatever an error carries of the response —
`Error()`, `Message`, `Detail`, `Body`, `Code`, `Fields`, the values of `Header`, and what
`%v` / `%+v` / `%#v` print — is redacted when the error is built: an API key (`gsk-…`) reads
`gsk-REDACTED`, and any other credential the request itself carried — an API key that is not
of that form, the OIDC token of a keyless exchange — reads `[redacted]` wherever the response
echoes it (looked for as a literal only when it is 8 characters or longer, so that it cannot
rewrite ordinary text). JSON object keys are left alone. Nothing else is changed: a response that echoes no
credential is carried byte for byte.

## Running many sandboxes from one process

Use one client for the whole process (it is safe for concurrent use) and size its pools for
your concurrency. Short calls (`Get`, `SetTimeout`, `Kill`, …) and long-running calls (`Exec`,
`ExecStream`, `RunCode`, file transfer, `Wait` / `Connect` of a background command,
`Pty` connect) use two separate pools, so a burst of long commands cannot make the short calls
queue:

```go
client, err := sbbox.New(
	sbbox.WithPoolLimits(sbbox.PoolLimits{MaxConns: 200, MaxIdleConns: 50}),
	sbbox.WithLongPoolLimits(sbbox.PoolLimits{MaxConns: 500, MaxIdleConns: 50}),
	sbbox.WithPoolTimeout(15*time.Second),
)
```

A long-running call holds one connection for as long as the command or stream lasts, so the
long pool's `MaxConns` is the number of commands, streams and transfers that can be in flight
at once. A call that finds no free connection waits up to the pool timeout and then fails with
`*PoolTimeoutError` — nothing was sent, and it is not retried. A stream (`ExecStream`,
`Connect`, `ReadStream`, a WebSocket terminal) gives its connection back when it ends or is
closed, so close the ones you abandon.

`WithHTTPClient` / `WithLongHTTPClient` replace the pools with your own `*http.Client`; with
only `WithHTTPClient`, that client carries both kinds of call. Pooling is then yours: the SDK
bounds concurrency only where you also pass `WithPoolLimits` / `WithLongPoolLimits`.

## Large files

```go
f, _ := os.Open("dataset.tar")
defer f.Close()
sb.Files.Write(ctx, "/data/dataset.tar", f, "")                 // streamed; length checked
sb.Files.Download(ctx, "/data/out.parquet", "out.parquet", nil) // streamed to disk (or to an io.Writer)

rc, _ := sb.Files.ReadStream(ctx, "/var/log/app.log", nil)      // io.ReadCloser
defer rc.Close()

sb.Files.WriteMany(ctx, []sbbox.FileWrite{
	{Path: "/app/a.txt", Data: "text"},
	{Path: "/app/b.bin", Data: []byte{1, 2, 3}},
	{Path: "/app/c.tar", Data: f},
}, nil) // 4 at a time by default
```

An `io.Reader` is never loaded whole. Its length is taken from `*os.File` (from the current
position), `*bytes.Reader`, `*bytes.Buffer`, `*strings.Reader` and anything else with `Len()`;
any other reader is sent with chunked transfer encoding unless you pass
`WriteStream(ctx, path, r, &sbbox.WriteOptions{Size: n})`. Pass the size when you know it, so
the write is checked against what the sandbox stored (`*IncompleteWriteError`).

## Streams

`ExecStream`, a command's `Connect` / `ConnectFrom`, a terminal's `Connect`, `Files.ReadStream`
and the WebSocket terminal each hold one connection of the long-running pool until the stream
ends, is closed, or its context is done. Defer `Close` on every stream you open — it is safe to
call twice, and from another goroutine while `Next` is waiting (`Next` then returns false and
`Err` is nil):

```go
st, err := sb.Commands.Attach(execID, 0).Connect(ctx,
	sbbox.WithRequestTimeout(30*time.Second)) // give up when the stream is silent for 30 s
if err != nil {
	return err
}
defer st.Close()
for ev, ok := st.Next(); ok; ev, ok = st.Next() {
	if ev.Kind == "stdout" && strings.Contains(ev.Data, "ready") {
		return nil // stopping early: the deferred Close releases the connection
	}
}
return st.Err() // a *TransportError wrapping context.DeadlineExceeded after 30 s of silence
```

- On `Connect`, `ConnectFrom`, `Result` and a terminal's `Connect`, `WithRequestTimeout(d)` is
  a **silence bound**: the longest wait for the response headers and then for the next bytes.
  It is not the life of the stream — a command that keeps printing is followed for as long as
  it runs. `Result` bounds its wait for the exit status with the same duration. Without it
  these streams have no bound of their own. (On `ExecStream` it stays the budget of the whole
  stream.)
- Reading a `Connect` stream keeps nothing: each chunk goes to your loop only. `Result` is the
  call that collects — its `CommandResult` has the whole output, and `bg.Stdout()` /
  `bg.Stderr()` hold what the last `Result` collected.
- `Exec` with callbacks, `Result` and `Files.Download` close their stream before they return,
  however they return.

## Things worth knowing

- **A frozen sandbox wakes on use.** The first `Exec`, file, terminal or port request resumes
  a frozen sandbox by itself (that call takes a few seconds longer); you rarely call `Resume`.
- **`SetTimeout(ctx, seconds)` sets the lifetime from now**, whether that is later or earlier
  than the current deadline; `0` clears the deadline. To only ever extend, `Refresh` and
  compare with `sb.TimeoutAt` first.
- **`Exec` is never retried.** On `*ResultUnknownError`, look at the sandbox before running
  the command again.
- **The per-call budget and the context both apply.** `WithRequestTimeout` (or the call's
  default) bounds each request of the call; a shorter context deadline still ends it first.
  Connecting has its own bound (`WithConnectTimeout`, 10 s) that no budget raises.
- **`WithRetries(0)` means one request per call**: no retry of reads, and no wait on a `503`
  from `Clone` / `Reset` / `Migrate`. `Freeze(ctx, true)` and `Templates.WaitReady` still poll.
- **`Files.Download` to a path is all or nothing**: the bytes go to a temporary file beside
  the destination, renamed onto it when the transfer is complete.
- **`WithHTTPClient` is used as it is.** Its dial timeout and redirect policy are yours; set
  `CheckRedirect` to return `http.ErrUseLastResponse` so the API key never follows a redirect.

## Examples

`examples/quickstart` and `examples/smoke` (`SBBOX_API_KEY=… go run ./smoke` from the
`examples` directory) exercise the full create → exec → files → run code → freeze →
resume → kill path.

## License

MIT
