# Changelog

## 0.3.2 — 2026-12-11

### Changed
- `Rollback` with a negative version and `GrowDisk` with a size that is not positive return an
  error before anything is sent (the API answers both with a 400), like a bad `Apply`.

## 0.3.1 — 2026-12-08

Streams that end when their consumer does, and a bound on a silent command or terminal stream
([#14](https://github.com/genspark-ai/sb-box-sdk/issues/14)). Existing calls keep compiling.

### Added
- `WithRequestTimeout(d)` on `BackgroundCommand.Connect`, `ConnectFrom` and `Result` and on
  `PtySession.Connect` (a trailing `...CallOption`). On these long-lived streams it is a
  **silence bound**: the longest wait for the response headers, and then for the next bytes,
  without receiving any — not the life of the stream. A stream that keeps delivering runs as
  long as the command does, and the time the consumer takes between two events does not count.
  When it is exceeded the call (or `Next`, with `Err`) fails with a plain `*TransportError`
  wrapping `context.DeadlineExceeded`, and the response is closed. `Result` bounds its
  follow-up wait for the exit status with the same duration. Not given: no bound, as before.
  It is never sent to the server. `ExecStream` keeps its own meaning (the budget of the whole
  stream) and its own error (`*ResultUnknownError`).

### Fixed
- **A context that ends releases the stream even when nobody reads it.** An `ExecStream`, a
  command or terminal `Connect` stream, or a `Files.ReadStream` body that was neither read to
  its end nor closed kept its slot of the long-running pool after its context was cancelled or
  its budget ran out (the connection itself was dropped): enough of them and every later
  long call failed with `*PoolTimeoutError`. The slot is now given back as soon as the context
  is done. `defer stream.Close()` remains the way to release a stream you stop reading.
- **The WebSocket terminal ends with its context.** `Pty.ConnectWS` used the context for the
  handshake only: cancelling it afterwards left the socket and its pool slot open until
  `Close`. Cancelling it now closes the terminal, like every other stream. The socket is also
  closed when the terminal exits (it was left open until `Close`), and `PtyWS.Close` can be
  called more than once (the second call returned an error).
- **`Result` closes the stream however it returns**, a panic in `OnStdout` / `OnStderr`
  included (the stream stayed open).
- **`Close` while a `Next` is waiting ends the iteration without an error**: `Next` returns
  false and `Err` is nil (it was the error of the interrupted read, and the two calls raced on
  the stream's state). `Close` is safe to call from another goroutine, on every stream type.
  After `Close`, `Next` returns false; a `Files.ReadStream` body returns `io.EOF` (it returned
  net/http's "read on closed response body").
- **Reading a `Connect` / `ConnectFrom` stream no longer keeps the output.** Before: every
  chunk was also appended to the handle, so `Stdout()` / `Stderr()` grew for as long as the
  stream was read, and `Result` returned everything the handle had ever seen (a `Connect`
  followed by a `Result` returned the output twice). Now: the stream hands each chunk to the
  consumer and keeps nothing; `Result` returns what it read itself, and `Stdout()` /
  `Stderr()` hold what the last `Result` collected — replaced by the next one, kept when a
  `Result` fails part-way, `""` before any.

### Behaviour to be aware of
- `Connect`, `ConnectFrom`, `Result` and `PtySession.Connect` gained a variadic
  `...CallOption` parameter. Calls compile unchanged; code that stores these methods in a
  typed func value, or matches them with its own interface, needs the new signature.
- In Go a stream sends its request when it is opened (`Connect` returns the `*NotFoundError`
  of a missing stream itself), so a stream that is never read has still made one request:
  close it.

## 0.3.0 — 2026-12-08

What a server-side integrator — a service that calls the API on behalf of its users — still
needed to use the SDK for every call
([#10](https://github.com/genspark-ai/sb-box-sdk/issues/10)). Additive: existing calls keep
compiling and send the same requests; the changes a 0.2 caller can observe are under "Fixed".

### Handles by id
- `client.Sandboxes.Ref(id) *Sandbox`: the handle `Get` returns, without the request (no
  context, no error). Its record is empty (`State` is `""`, `PortURL(port)` returns `""`) until
  `Refresh` or a lifecycle call whose answer is the record fills it in; the whole per-sandbox
  surface works on it at once. The id is not checked: an unknown or killed sandbox is a
  `*NotFoundError` on the first call. An empty id is refused client-side — every call on such a
  handle fails before anything is sent.
- `sb.Commands.Attach(execID, pid)` and `sb.Pty.Attach(execID, pid)` are the handles by exec id
  (the `ref` of the other SDKs; `pid` 0 = not known). They send nothing; an empty exec id is
  refused on first use.
- `BackgroundCommand.Kill` on a handle whose pid is not known lists the commands once, keeps
  the pid on the handle, then signals; no matching row is a `*NotFoundError` made by the SDK
  and no signal is sent.

### Budgets
- `opts ...CallOption` on `Create`, `Freeze`, `SetTimeout`, `GrowDisk`, `Migrate`, `Grant`,
  `Exec`, `ExecStream`, `RunCode`, `Commands.Start`, `Pty.Open`, `Templates.Build` and
  `Templates.Grant` — next to `Resume`, `Rollback`, `Clone`, `Reset`, which had it — on the
  handle and on `client.Sandboxes` by id alike.
- `WithRequestTimeout(d)` on all of them, in place of the call's default (120 s for
  the lifecycle calls, `Commands.Start`, `Pty.Open` and `Templates.Build`; the command
  `Timeout` + 30 s for `Exec` / `ExecStream` / `RunCode`; the client's `WithTimeout` for
  `SetTimeout` and `Grant`). It wins over
  `CreateOptions.RequestTimeout` / `MigrateOptions.RequestTimeout`, which stay.
- `WithWaitOnBusy(false)` on `Clone` / `Reset` / `Migrate`: the first `503` comes back at once
  as a `*ServerError` with `RetryAfter`, after exactly one request.
- `WithConnectTimeout(d)` (client option, default 10 s, `DefaultConnectTimeout`).

### Pass-through
- `WithExtraBody(map[string]any)` and `WithExtraQuery(map[string]any)` on every call listed
  above. Top-level keys are merged into the JSON body and your key wins over the SDK's; a nil
  body value is sent as `null`, a nil query value leaves the parameter out; a call without a
  body (`Freeze`, `Reset`) still sends none when there is nothing to add.
- `WithLifetime(seconds float64)` on `SetTimeout`, `Resume`, `Rollback` and `Create`: a lifetime
  with a fraction, sent as given (`1.5` → `1.5`, `300` → `300`, `0` → `0`) in place of the `int`
  argument. NaN and infinities are refused before anything is sent.
- `Sandboxes.ListPage(ctx, states, opts...)`, `Templates.ListPage(ctx, opts...)` and
  `Sandboxes.MetricsPage` / `Sandbox.MetricsPage` return a `*Page[T]{Items, HasMore, Raw}`: the
  rows with the answer's `hasMore` and the answer as received. `List` and `Metrics` are
  unchanged; `WithExtraQuery` for a listing goes on `ListPage`.
- `APIError.Header` (`http.Header`) and `APIError.Body` (the body text): every error returned
  for an HTTP response carries it — plain calls, SSE and file streams, the WebSocket handshake,
  the keyless exchange. Empty for errors that are not a response. Both are redacted like every
  other field of the error (see "Fixed"); a response that echoes no credential is carried byte
  for byte.
- `ResultOptions.FromStart`: `Result` from the first event (`from_seq=0`); the zero value of
  `FromSeq` still means "no position".

### Fixed
- **Redaction covers everything an error exposes**, not only `Error()`. In 0.2 the string
  form was redacted but the fields were raw: `APIError.Message`, `Detail`, `Fields` (and so
  `Recovery()`, `Plan()`, `Upgrade()`, `Region()`), `Code` and `RequestID` held the response
  as received — as did `%#v` of an `*APIError` — and so did `TemplateBuildError.BuildError`
  and the `Message` of an `*OIDCError` made from a failing token source. They are now redacted
  when the error is built, with the new `Header` values and `Body`: an API key (`gsk-…`) reads
  `gsk-REDACTED`; any other credential the request carried — an API key that is not of that
  form, the OIDC token of a keyless exchange — reads `[redacted]` wherever it appears, when
  it is 8 characters or longer (0.2 replaced the token in `Message` only, by `[token]`).
  `Detail` stays valid JSON. The message of a failure reported inside a command stream is
  redacted the same way.
- **Redirects are not followed.** The SDK's own HTTP clients used to follow a `3xx` (taking
  the `X-Api-Key` header to wherever it pointed) and return whatever was there as the result.
  A `3xx` is now returned as a plain `*APIError` (`Status`, `Header.Get("Location")`), and is
  never retried. A client passed with `WithHTTPClient` keeps its own redirect policy.
- **The connect timeout is 10 s** (`WithConnectTimeout`) on the SDK's own transports — the TCP
  dial, and the TLS handshake after it — instead of the standard library's 30 s dial, and no
  longer depends on anything else; the WebSocket terminal, which had no dial timeout, has it
  too. A call's budget or context deadline shorter than it still ends the call first.
- **`Commands.Start` and `Pty.Open` have a 120 s request budget** by default (it was the
  client's `WithTimeout`, 60 s): a start that first resumes a frozen sandbox can take longer
  than a short call. `WithRequestTimeout` replaces it; a shorter context deadline still ends
  the call first.
- **`WithRetries(0)` repeats nothing**: it also turns off the `503` + `Retry-After` wait of
  `Clone` / `Reset` / `Migrate`, which with a context deadline used to wait until that deadline.
- **`ConnectFrom(ctx, 0)` sends `from_seq=0`** (from the first event); it used to send no
  position, like `Connect`, which still sends none. A negative value sends none.
- **`Files.Download` to a path** writes to a temporary file beside it (`<dest>.<random>.part`)
  and renames it when the whole file has arrived: a failed download no longer leaves an empty
  or partial file, and no longer truncates a file that was already there. The destination is
  now replaced rather than rewritten in place (a symbolic link is still written through, and
  a replaced file keeps its permission bits).
- **`BackgroundCommand.Kill`** on a handle with `PID` 0 looks the pid up instead of sending
  pid 0.
- **`Freeze` and an answer that is not the record.** "Already frozen" is followed by one read
  of the record (by id and on the handle), and a `202` without `wait` updates the handle's
  `State` only: both used to replace the handle's record with an id and a state.
- **An empty id is refused before anything is sent** (`Get(ctx, "")`, `Kill(ctx, "")`, an empty
  user id of a grant, …); it used to build a request for another route.

### Behaviour to be aware of
- The methods listed under "Budgets" gained a variadic `...CallOption` parameter, and
  `SetTimeout` / `Grant` as well. Calls compile unchanged; code that stores these methods in a
  typed func value, or matches them with its own interface, needs the new signature.
- `BackgroundCommand.Connect` on a stream that does not exist was already a `*NotFoundError`
  in Go (the other SDKs fixed it in 0.3), and lifetimes were never truncated: the `int`
  arguments stay, `WithLifetime` adds fractions.

## 0.2.0 — 2026-12-08

For services that drive many sandboxes from one process, plus guide parity
([#1](https://github.com/genspark-ai/sb-box-sdk/issues/1)). Existing calls keep compiling.

### Transport
- Two connection pools: short calls and long-running calls (`Exec`, `ExecStream`, `RunCode`,
  file transfer, background-command `Wait` / `Connect`, PTY connect) no longer share one.
  Sized with `WithPoolLimits` / `WithLongPoolLimits` (`PoolLimits{MaxConns, MaxIdleConns}`;
  defaults 100 / 200 connections, 20 idle); `WithLongHTTPClient` next to `WithHTTPClient`.
  A client passed with `WithHTTPClient` alone carries both, unbounded unless limits are set.
- `WithPoolTimeout(d)` (default 15 s): waiting for a free connection has its own budget and
  fails with `*PoolTimeoutError` (`ErrPoolTimeout`, `IsPoolTimeout`; a `*TransportError`).
  Nothing is sent and the call is not retried.
- `WithDefaultHeaders(map[string]string)` and `WithRequestHook(func(*http.Request) error)`.
- Per-call request timeout (was a fixed 120 s): `WithRequestTimeout(d)` as a trailing option
  of `Resume`, `Rollback`, `Clone`, `Reset`; `CreateOptions.RequestTimeout`,
  `MigrateOptions.RequestTimeout`.
- `*ResultUnknownError` (`IsResultUnknown`; a `*TransportError`) when the connection breaks
  after an `Exec` / `ExecStream` / `RunCode` request was sent; `ExecStream.Err()` returns it
  when the stream breaks before the exit event.
- `Client.Close()` drops the idle connections of the SDK's pools.

### Files
- `Files.WriteStream(ctx, path, r, *WriteOptions)`: streamed from an `io.Reader`, with
  `Size` or a detected length sent as `Content-Length`. `Files.Write` streams an `io.Reader`
  the same way and no longer closes it.
- The stored byte count is checked when the length is known (`*IncompleteWriteError`).
- `Files.ReadStream`, `Files.Download(ctx, path, dest, opts)` (a path or an `io.Writer`),
  `Files.WriteMany` (4 at a time by default).

### Endpoints
- `GrowDisk(ctx, diskSizeGB, *GrowDiskOptions)` (`PATCH /sandboxes/{id}/resources`) →
  `*ResourceUpdate` (`Applied`, `Pending`, `Done()`).
- `Migrate(ctx, MigrateOptions{TemplateID | Template})` (`POST /sandboxes/{id}/migrate`) →
  `*Migration` (`Changed`); waits out 503 + `Retry-After`.
- Both on the sandbox handle (which is updated from the answer) and on `client.Sandboxes` by id.
- `CreateOptions.Region`.

### Commands
- `ExecOptions.OnStdout` / `OnStderr`: `Exec` streams the output to the callbacks and returns
  the same `*CommandResult`.
- `BackgroundCommand.Result(ctx, *ResultOptions)` → `*CommandResult`; `Stdout()` / `Stderr()`
  hold what `Connect` saw.

### Keyless access (OIDC)
- `NewFromOIDC(token TokenSource, opts...)`: no stored key — the workload's OIDC token is
  exchanged for a short-lived key on the first request, renewed before it expires, and
  exchanged once more when a request is answered 401. Concurrent requests share one exchange;
  the WebSocket terminal uses the exchanged key too. Every option of `New` except `WithAPIKey`.
- `TokenSource` (`func(ctx) (string, error)`), `GitHubActionsTokenSource(audience)`,
  `GitHubActionsToken(ctx, audience)`, `StaticToken(token)` (one key, not renewable).
- `ExchangeOIDCToken(ctx, token, opts...)` → `*ExchangedKey` for a single exchange; the key is
  never shown by `fmt` or `encoding/json`.
- `*OIDCError` (`IsOIDC`); a refused token is an `*AuthenticationError` that says what to check.

### Behaviour to be aware of
- The default client now has its own transports and bounds calls in flight (100 short, 200
  long-running); before, it used `http.DefaultTransport` without a bound. Raise the limits if
  you run more at once.
- `Resume`, `Rollback`, `Clone` and `Reset` gained a variadic `...CallOption` parameter. Calls
  compile unchanged; code that stores these methods in a typed func value or matches them
  with its own interface needs the new signature.

## 0.1.1 — 2026-11-06

### Added
- `ExecEvent.Seq`; `BackgroundCommand.Connect` follows the real server stream (`stdout` /
  `stderr` with sequence numbers, `gap`, terminal `done`) and `ConnectFrom(ctx, fromSeq)`
  re-attaches after a disconnect.
- `(*DiskLostError).Recovery()` / `.Resumable()` expose the server's 410 `disk_lost` hints.

### Fixed
- `Freeze(ctx, id, true)` keeps polling while the record still reads `running` after a 202 and
  returns a `*ConflictError` for `failed` / `exited` / `unknown` instead of succeeding silently.

### Docs
- 410 `disk_lost` guidance per endpoint; `Connect` after exit may yield `error` + `done` or 404.

## 0.1.0 — 2026-11-04

Initial release.

- Client with API-key / base-URL / timeout / retry options and `SBBOX_API_KEY`,
  `GSK_API_KEY`, `SBBOX_BASE_URL` environment fallbacks.
- Account: regions, limits, usage.
- Templates: build, wait for ready, list, shared, get, delete, grants.
- Sandboxes: create, list, shared, get, kill, freeze (with wait), resume,
  rollback, clone, timeout, reset, metrics, grants.
- Sandbox handle: exec, streaming exec (SSE), run code, background commands,
  files (write / read / list), PTY over SSE and WebSocket.
- Typed errors mapped from every documented status / code.
