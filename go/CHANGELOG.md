# Changelog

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
