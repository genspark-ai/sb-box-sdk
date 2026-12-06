# Changelog

## 0.3.0 — unreleased

For services that drive many sandboxes from one process, plus guide parity
([#1](https://github.com/genspark-ai/sb-box-sdk/issues/1)).

### Compatibility
- `CreateSandboxRequest` gained the public field `region`. Code that builds the struct with
  every field spelled out must add it (or `..Default::default()`); the constructors
  (`base()`, `template()`, `template_id()`) are unaffected.
- `Error` gained variants (it is `#[non_exhaustive]`, so matches already have a wildcard arm).
- `Files::write` now returns `Error::IncompleteWrite` when the sandbox reports a different
  byte count than was sent (it used to return that count).
- The default HTTP clients have a 10 s connect timeout.

### Transport
- Two connection pools: short calls and long-running calls (`exec`, `exec_with`,
  `exec_stream`, `run_code`, file transfer, `commands` wait / connect, `pty` connect) no longer
  share one. Sized with `ClientBuilder::limits(PoolLimits)` / `long_limits(PoolLimits)`
  (100 / 200 concurrent requests, 20 idle connections); `long_http_client(..)` next to
  `http_client(..)`. A client you supply is unbounded unless limits are set.
- `ClientBuilder::pool_timeout` (15 s): waiting for a free slot in a pool has its own budget
  and its own error, `Error::PoolTimeout` (`Error::is_transport()`); nothing was sent, and it
  is never retried. A long-running call holds its slot until its body or stream is finished or
  dropped.
- `ClientBuilder::default_header` / `default_headers` and `ClientBuilder::request_hook`
  (runs on every request before it is sent).
- `Sandboxes::with_request_timeout` / `Sandbox::with_request_timeout`: the request timeout
  of `create`, `resume`, `rollback`, `clone_sandbox`, `reset`, `migrate` (was a fixed 120 s).
- `Error::ResultUnknown` (`Error::is_transport()`) when the connection breaks after an `exec` /
  `exec_with` / `exec_stream` / `run_code` request was sent.

### Files
- `Files::write_stream(path, body, size, user)`: a streamed body (`tokio::fs::File`,
  `reqwest::Body::wrap_stream`); with `size` it is sent with `Content-Length` and the stored
  byte count is checked (`Error::IncompleteWrite`).
- `Files::upload(path, src, user)`, `Files::download(path, dest, user)`,
  `Files::write_many(files, user, concurrency)`; `read_stream` returns the named `ByteStream`.
  Local file failures are `Error::Io`.

### Endpoints
- `grow_disk(disk_size_gb, apply)` (`PATCH /sandboxes/{id}/resources`) → `ResourceUpdate`,
  on the handle and on `Sandboxes` by id; `DiskApply::{Now, Later}`.
- `migrate(&MigrateTarget)` (`POST /sandboxes/{id}/migrate`, honours `Retry-After` on 503) →
  `Migration`, on the handle and on `Sandboxes` by id.
- `CreateSandboxRequest::region(..)`.

### Commands
- `Sandbox::exec_with(cmd, &opts, on_stdout, on_stderr)`: output handed to closures as it
  arrives, same `CommandResult`. A timeout is `Error::CommandTimeout`, another failure reported
  by the stream is `Error::Command`, a stream without an exit status is `Error::ResultUnknown`.
- `BackgroundCommand::result(on_stdout, on_stderr)` → `CommandResult`; `stdout()` / `stderr()`
  hold what `connect*` saw.

### Keyless access (OIDC)
- `Client::from_oidc(source)` / `ClientBuilder::oidc_token(source)`: no stored key — the
  workload's OIDC token is exchanged for a short-lived key on the first request, the key is
  renewed before it expires, and it is exchanged once more when a request is answered `401`.
  `source` is an `OidcToken`: `fixed(token)` (also from `&str` / `String`; cannot renew),
  `provider(async fn)`, `provider_sync(fn)` or `github_actions(audience)`.
- `github_actions_token(audience)`; `exchange_oidc_token(token, base_url)` → `ExchangedKey`
  for a single exchange; `oidc::exchange_url(base_url)`; `Error::Oidc`.
- Works with `blocking::Client` (`from_oidc`) and the WebSocket PTY. A streamed file write
  answered `401` is not sent again (the next call has the new key).
- `Debug` of `Client` no longer prints the API key.

- `blocking::Client::with_request_timeout`, `grow_sandbox_disk`, `migrate_sandbox`;
  `blocking::Sandbox::exec_with`, `exec_argv_with`, `grow_disk`, `migrate`, `upload_file`,
  `download_file`, `read_file_stream`, `write_files`.

## 0.2.0 — 2026-11-06

### Breaking
- `ExecEvent` is now `#[non_exhaustive]` and gained `Gap { message }` and `Done`. Exhaustive
  `match` statements must add a `_ => {}` arm; background-command streams now end with `Done`
  (not `Exit`), so loops that waited for `Exit` on `connect()` must handle `Done`.
- `Error::DiskLost` gained a `recovery: Vec<String>` field. Patterns written as
  `Error::DiskLost { body }` must become `Error::DiskLost { body, recovery }` or
  `Error::DiskLost { body, .. }`.

### Added
- `BackgroundCommand::connect_from(from_seq)` and `connect_with_seq(from_seq) -> SeqEventStream`
  (yields `(Option<u64>, ExecEvent)`) for re-attaching after a disconnect.
- `UsageTotals` parses the camelCase `runSec` used by `GET /usage`.

### Fixed
- Offline tests no longer depend on `SBBOX_*` / `GSK_API_KEY` in the developer's shell.

### Docs
- 410 `disk_lost` guidance per endpoint; `connect()` after exit may yield `error` + `done` or 404.

## 0.1.0 — 2026-11-04

Initial release.

- Async `Client` (reqwest + rustls) with `templates()` and `sandboxes()` services and
  `regions / limits / usage`.
- `Sandbox` handle: `exec`, `exec_stream` (SSE), `run_code`, background `commands`, `files`
  (raw bytes), `pty`, lifecycle (`freeze` with wait, `resume`, `rollback`, `clone_sandbox`,
  `set_timeout`, `reset`, `metrics`, `kill`), `port_url`.
- Typed `Error` enum covering every documented status / code, with key redaction and
  automatic retries for idempotent calls.
- Optional features: `blocking` (sync wrapper), `ws` (WebSocket PTY).
