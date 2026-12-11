# Changelog

## 0.4.2 — 2026-12-11

### Changed
- `rollback` with a negative version and `grow_disk` with a size of 0 return `Error::Config`
  before anything is sent (the API answers both with a 400).

## 0.4.1 — 2026-12-08

0.4.1 (the 0.3.1 rules): what `API.md` calls "Rules added in 0.3.1", in this crate
([#14](https://github.com/genspark-ai/sb-box-sdk/issues/14)).

### Added
- `BackgroundCommand::with_request_timeout(d)` and `PtySession::with_request_timeout(d)`: a
  silence bound on the handle's output streams — a command's `connect`, `connect_from`,
  `connect_with_seq` and the stream `result` follows, and a PTY's `connect`. It is the longest
  the stream may go without receiving a byte (and the longest wait for the response headers),
  not the life of the stream: a stream that keeps delivering runs as long as the command does.
  When it is exceeded the stream yields `Error::Transport` (`is_transport()`, "timed out" in
  its text) — the plain transport error; `exec_stream` keeps its `Error::ResultUnknown` —
  drops its response and ends. `result` gives the request for the exit status that follows
  its stream the same budget (`wait` called by itself stays unbounded). Not set: no bound, as before. It is never sent to
  the server, and it is not taken from the sandbox handle the command handle was made from.

### Fixed
- Reading a command's `connect` / `connect_from` / `connect_with_seq` stream no longer keeps
  the output on the handle: each chunk goes to the consumer and nowhere else, so following a
  long-running command costs no memory beyond the chunk in hand. Before: every stdout / stderr
  chunk a `connect*` stream yielded was also appended to the handle, and `stdout()` /
  `stderr()` returned everything any stream of the handle (or of a clone) had yielded. After:
  `stdout()` / `stderr()` are empty after reading `connect*`.
- `BackgroundCommand::result` is the call that collects. It returns the whole stdout / stderr
  of the stream it followed, and `stdout()` / `stderr()` hold the same afterwards (what
  arrived, when the stream failed); a second `result` replaces what the handle holds. Before: it returned, and left on the handle, everything
  the handle had seen so far — a second `result`, or a `result` after a `connect`, returned
  the earlier output with the new appended. After: each `result` returns and leaves its own.

### Verified, unchanged
- A stream ends when its consumer does. Every streamed answer — `exec_stream`, `exec_with`,
  a command's `connect*` / `result`, a PTY's `connect`, `files().read_stream` / `download`,
  the WebSocket PTY, and the `blocking` mirrors — owns its response, with no background task
  in between: dropping the stream, leaving the loop, a panic in a callback or dropping the
  call's future releases the pool slot and closes the connection — also when `download` fails
  locally (the destination cannot be written). A call that is made but never awaited sends no
  request: the request goes out when the future is polled, and a stream exists once the
  response headers are in. 0.4.0 already behaved this
  way (the new tests pass against it); they now pin it, with a server that watches each
  connection being closed.

### Compatibility
- `BackgroundCommand::stdout()` / `stderr()` after reading a `connect*` stream: everything the
  stream yielded → empty. Collect the chunks yourself, or call `result`.
- `BackgroundCommand::result` called more than once, or after a `connect*` stream: the output
  of all of them added up → the output of that call.

## 0.4.0 — 2026-12-08

0.4.0 (the 0.3 rules): what `API.md` calls "Rules added in 0.3", in this crate — which is one
minor ahead of the other SDKs. What a server-side integrator, a service that calls the API on
behalf of its users, still needed to use the SDK for every call
([#10](https://github.com/genspark-ai/sb-box-sdk/issues/10)). Additive; what a 0.3.0 caller
can observe is under "Fixed" and "Compatibility".

### Handles by id
- `client.sandboxes().attach(id)?`: the `Sandbox` that `get(id)` returns, without the request
  (`ref` is a keyword). Only its id is known — `state()` is `""`, the optional fields of
  `info()` are `None`, `port_url(..)` is `None` — until `refresh()` or a lifecycle call whose
  answer is the record (`freeze`, `resume`, `rollback`, `reset`, `grow_disk`, `migrate`) fills
  it in. The whole per-sandbox surface works on it and nothing fetches the record on its own.
  An empty id is `Error::Config`.
- `sb.commands().attach(exec_id, pid)?` and `sb.pty().attach(exec_id, pid)?` (`pid:
  Option<i64>`): the `BackgroundCommand` / `PtySession` of a running command or terminal, from
  its exec id, without a request.

### Budgets
- `with_request_timeout(d)` on `Sandboxes`, `Sandbox` and (new) `Templates` now governs every
  call with a budget: `create`, `freeze`, `resume`, `rollback`, `clone_sandbox`, `reset`,
  `migrate`, `grow_disk`, `exec`, `exec_stream`, `exec_with`, `run_code`, `commands().start`,
  `pty().open`, `templates().build` — on the handle and by id. The defaults are unchanged,
  except the one of `commands().start` / `pty().open` (see "Fixed").
- `with_wait_on_busy(false)` on `Sandboxes` / `Sandbox`: `clone_sandbox`, `reset` and `migrate`
  return the first `503` at once (`Error::Server` with `retry_after`), after one request.
- `ClientBuilder::connect_timeout(d)` (10 s, as before) on the HTTP clients the SDK builds.

### Pass-through
- `with_extra_body(serde_json::Value)` (an object) and `with_extra_query(pairs)` on
  `Sandboxes`, `Sandbox` and `Templates`, for what the SDK does not model yet: top-level
  fields merged into the JSON body (your key wins, a shallow merge) and query parameters
  (yours replaces the SDK's), on `create`, `freeze`, `resume`, `rollback`, `clone_sandbox`,
  `reset`, `migrate`, `grow_disk`, `set_timeout`, `exec`, `exec_stream`, `exec_with`,
  `run_code`, `commands().start`, `pty().open`, `templates().build` and `grant`;
  `with_extra_query` also on `list` / `list_page`. `freeze` still sends no body unless you add
  fields; `reset` still sends `{}`.
- `with_lifetime(seconds: f64)` on `Sandboxes` / `Sandbox`: the lifetime `set_timeout`,
  `resume`, `rollback` and `create` send, as given (`1.5` → `1.5`, `300.0` → `300.0`), in place
  of their whole-second argument. `NaN` and infinities are `Error::Config`.
- `Sandboxes::list_page(&states)`, `Templates::list_page()`, `Sandboxes::metrics_page(id, ..)`
  / `Sandbox::metrics_page(..)` → `Page<T> { items, has_more, raw }`: the rows with the
  answer's `hasMore` and the decoded answer as received. `list` and `metrics` are unchanged.
- `ApiErrorBody` gained `headers` (`HeaderMap`, re-exported as `sbbox::HeaderMap`) and `body`
  (the response text) on every path — plain calls, event streams, file streams, the keyless
  exchange, the WebSocket handshake; `Error::headers()` is a shortcut. Neither is part of the
  error's `Display`. Both are redacted like the rest of the error (see "Fixed"): a `gsk-…`
  key reads `gsk-REDACTED`, another credential of the request `[redacted]`; an answer that echoes no credential is carried byte for byte.
- `Error::Api`: the general API error, for an answer that is neither a result nor one of the
  other variants (a `3xx`, a `4xx` with no variant of its own).
- `blocking`: `Client::attach_sandbox`, `list_sandboxes_page`, `list_templates_page`,
  `with_wait_on_busy`, `with_extra_body`, `with_extra_query`, `with_lifetime`; the same
  `with_*` on `blocking::Sandbox`, and `metrics_page`. `Client::with_request_timeout` now also
  reaches `grow_sandbox_disk` and `build_template`.

### Fixed
- A `3xx` answer is `Error::Api` (status and `Location` in `body().headers`), never a result
  and never retried. The HTTP clients the SDK builds no longer follow redirects (they used to
  follow up to ten, request headers included), and neither does `exchange_oidc_token`. A `reqwest::Client` you supply keeps its own redirect policy.
- A `4xx` with no variant of its own (`405`, `418`, `429`, …) is `Error::Api`; it used to be
  `Error::Server`. `status()`, `code()` and `retry_after()` are unchanged on it (a `429` keeps
  its `Retry-After`, the keyless exchange's included), and it is not retried — it never was:
  only connection errors and `502` / `503` / `504` are. A `5xx` stays `Error::Server`.
- `commands().start` and `pty().open` have a request budget of 120 s, like the other calls
  that start something, whatever the client's `timeout`; it used to be the client's `timeout`
  (60 s by default). `with_request_timeout` replaces it.
- `ClientBuilder::retries(0)` also turns off the `503` + `Retry-After` wait of `clone_sandbox`
  / `reset` / `migrate`: it used to wait for up to 120 s regardless.
- `BackgroundCommand::connect_from(0)` and `connect_with_seq(0)` send `from_seq=0` (from the
  first event); they used to send no position. `connect()` still sends none, and
  `connect_with_seq(None)` is the stream with sequence ids and no position.
- `Files::download` writes to a temporary file beside the destination
  (`<dest>.<random>.part`) and renames it when the whole file has arrived. A download that
  fails or is dropped no longer leaves an empty or partial file and no longer truncates a file
  that was already there. A destination that is a symbolic link is written through, and a
  replaced file keeps its permissions.
- `BackgroundCommand::kill` on a handle without a pid reads `GET …/commands` once, takes the
  pid of the row with its exec id and remembers it (`pid()` returns it afterwards); when no
  row matches it is `Error::NotFound` and no kill is sent. It used to be `Error::Config`.
- A WebSocket handshake the server refuses (`pty().connect_ws`) is the API error of its status
  (`Error::NotFound`, `Error::Authentication`, …) with the answer on it; it used to be
  `Error::Transport`.
- Redaction covers everything an error exposes, applied once when the error is built.
  Redacted before: `message` and the `Display` text of API errors, and the text of
  `Error::Transport` / `ResultUnknown` / `PoolTimeout`. Not redacted before, redacted now:
  `ApiErrorBody::detail` (every string value, at any depth; keys are left alone) and therefore
  the `Debug` output (`{:?}` / `{:#?}`) of `Error` and `ApiErrorBody`, which printed `detail`
  as received; `code`, `request_id` and the fields taken from the body (`LimitInfo`,
  `recovery`, `errors`, `plan`, `upgrade`, `region`); `Error::Command::stage`;
  `Error::TemplateBuild::build_error`; the parser's own message in a "malformed response"
  `Error::Transport` (only the quoted body was redacted). The new `body` and the values of
  `headers` are redacted too (header values that are not text are left alone). A `gsk-…`
  token reads `gsk-REDACTED`. Any other credential the request itself carried — an API key
  that is not of that form, the OIDC token of a keyless exchange — reads `[redacted]`, in
  headers and `detail` as well as in the message; it is looked for as a literal only when it
  is 8 characters or longer. The OIDC token used to read `<token>`, in the message only.
- A negative `Retry-After` header is ignored instead of panicking.

### Compatibility
- `ApiErrorBody` gained the public fields `headers` and `body`. Code that builds the struct
  with every field spelled out must add them (or `..Default::default()`).
- `ApiErrorBody::detail` is no longer the body exactly as parsed when the answer echoes a
  credential: those strings read `gsk-REDACTED` / `[redacted]`. Nothing else in it changes.
- `Error` gained the variant `Api` (it is `#[non_exhaustive]`). Code that matched
  `Error::Server` to catch a `4xx` such as `429` must match `Error::Api` (or test
  `e.status()`): before → after, `405` / `418` / `429` and any other `4xx` without its own
  variant: `Error::Server` → `Error::Api`.
- `commands().start` / `pty().open`: default request budget, the client's `timeout` (60 s) →
  120 s.
- `with_request_timeout` used to cover the boot calls only (`create`, `resume`, `rollback`,
  `clone_sandbox`, `reset`, `migrate`). A handle that carries one — set on it, or kept from the
  `Sandboxes` that made it — now applies it to `freeze`, `grow_disk`, `exec`, `exec_stream`,
  `exec_with`, `run_code`, `commands().start` and `pty().open` as well, in place of their
  defaults. Set it on a clone of the handle to scope it to one call:
  `sb.clone().with_request_timeout(d).reset()`.
- `BackgroundCommand::connect_with_seq` takes `impl Into<Option<u64>>` instead of `u64`
  (a `u64` argument still compiles).

## 0.3.0 — 2026-12-08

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
