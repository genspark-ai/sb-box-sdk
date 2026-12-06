# Changelog

## 0.2.0 — unreleased

For services that drive many sandboxes from one process, plus guide parity
([#1](https://github.com/genspark-ai/sb-box-sdk/issues/1)). No breaking changes.

### Transport
- Two budgets for requests in flight: short calls and long-running calls (`exec`, `execStream`,
  `runCode`, file transfer, background-command `wait` / `connect`, `pty` `connect`) no longer
  compete. Sized with `new SbBox({ limits: { maxConnections }, longLimits: { maxConnections } })`
  (100 / 200; there was no bound before — `Infinity` removes it); `longFetch` next to `fetch`.
- A `fetch` / `longFetch` you supply is unbounded unless `limits` / `longLimits` are set.
- `poolTimeout` (15 s): waiting for a free slot has its own budget and throws `PoolTimeoutError`
  (an `SbBoxConnectionError`) before anything is sent. Not retried.
- `defaultHeaders` and `onRequest` (a hook that can change the headers of every request).
- `requestTimeout` on `create`, `resume`, `rollback`, `clone`, `reset` (was a fixed 120 s) and on `migrate`.
- `ResultUnknownError` (an `SbBoxConnectionError`) when the connection breaks after an `exec` /
  `execStream` / `runCode` request was sent.
- A connection that breaks while a response or a stream is being read now always surfaces as
  `SbBoxConnectionError`; some paths used to let the runtime's own error through.
- Leaving a `for await` over `execStream()`, `connect()` or `parseSse()` early now closes the
  connection.

### Files
- `files.write` also takes a `Blob`, a web `ReadableStream`, a Node `Readable` or an (async)
  iterable of `Uint8Array` chunks, streamed; `{ size }`; the stored byte count is checked
  (`IncompleteWriteError`).
- `files.readStream(path)`, `files.download(path, dest)`, `files.writeMany(files, { concurrency })`.

### Endpoints
- `sandbox.growDisk(diskSizeGB, { apply })` (`PATCH /sandboxes/{id}/resources`) → `ResourceUpdate`.
- `sandbox.migrate({ templateId } | { template })` (`POST /sandboxes/{id}/migrate`) → `Migration`.
- `sandboxes.create({ region })`.

### Commands
- `sandbox.exec(cmd, { onStdout, onStderr })`: streamed to callbacks (sync or async), same
  `CommandResult`.
- `BackgroundCommand.result()` → `CommandResult`; `.stdout` / `.stderr` hold what `connect()` saw.

### Keyless access (OIDC)
- `SbBox.fromOidc(token, options?)`: no stored key — the workload's OIDC token (or a function,
  sync or async, returning a fresh one) is exchanged for a short-lived key on first use, renewed
  before it expires, and exchanged once more when a key is answered 401. Concurrent requests
  share one exchange. Takes every client option except `apiKey`.
- `githubActionsToken(audience)`; `OidcError`; `exchangeOidcToken(token, { baseUrl, fetch, timeout })`
  → `ExchangedKey` for a single exchange (the key is hidden from `JSON.stringify` / `util.inspect`).

## 0.1.2 — 2026-11-06

### Added
- `BackgroundCommand.connect()` follows the real server stream: `stdout` / `stderr` events carry
  `seq`, `gap` events report lost output, and the stream ends with `done` (not `exit`).
- `connect({ fromSeq })` re-attaches after a disconnect from a given sequence number
  (`?from_seq=` / `Last-Event-ID`).
- `DiskLostError.recovery` / `.resumable` expose the server's 410 `disk_lost` recovery hints.

### Fixed
- `User-Agent` now reports the real package version (0.1.1 still sent `0.1.0`).
- Offline tests no longer depend on `SBBOX_*` / `GSK_API_KEY` in the developer's shell.

### Docs
- 410 `disk_lost` guidance per endpoint; `connect()` after exit may yield `error` + `done` or 404.

## 0.1.1

- No code changes. First release published through the repository's GitHub Actions trusted publisher (npm provenance).

## 0.1.0 — 2026-11-04

Initial release.

- `SbBox` client: regions, limits, usage, templates (build / waitReady / list / shared / get /
  delete / grants) and sandboxes (create / list / shared / get / kill / freeze / resume / rollback /
  clone / setTimeout / reset / metrics / grants).
- `Sandbox` handle: `exec`, `execStream` (SSE), `runCode`, background `commands`, `files`
  (bytes/text), `pty` (SSE and WebSocket), `portUrl`.
- Typed error classes mapped from HTTP status and error codes; API keys redacted from messages.
- Built-in retries for reads and idempotent lifecycle calls; `Retry-After` honoured on clone / reset.
- ESM + CommonJS builds, bundled type declarations, zero runtime dependencies.
