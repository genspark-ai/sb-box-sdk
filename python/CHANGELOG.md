# Changelog

## 0.3.2 — 2026-12-11

Changed
- `rollback(version=…)` with a negative version and `grow_disk(…)` with a size that is not positive
  raise `ValueError` before anything is sent (the API answers both with a 400), like a bad `apply`.

## 0.3.1 — 2026-12-08

Two things found while putting a service onto 0.3.0
([#14](https://github.com/genspark-ai/sb-box-sdk/issues/14)).

Fixed
- A stream the consumer stops reading is closed. `exec_stream` and a command's or a terminal's
  `connect()` were generators wrapped around the HTTP stream: when the consumer stopped early —
  `break`, an exception in its loop or in an `exec(on_stdout=…)` / `result(…)` callback, a
  cancelled task — the response stayed open, and its pooled connection busy, until the generators
  were finalised (in the async client, only when the garbage collector and then the event loop
  got to them). They now return a `Stream` / `AsyncStream`, which closes the response when the
  stream ends, fails, times out or is cancelled while waiting; on `close()` / `aclose()`; and
  when a `with` / `async with` block is left. `exec` with callbacks, `result()` and
  `files.download` close it before they return or raise. A bare `for … break` still has no hook
  of its own: use the `with` form to release the connection at that point (the README has the
  table of what each form guarantees).
- Iterating `connect()` no longer keeps the output. In 0.3.0 every `stdout` / `stderr` chunk a
  `connect()` iteration yielded was also appended to `cmd.stdout` / `cmd.stderr`, so a consumer
  with its own copy held the output twice and a long-running command grew the handle without
  bound. Now `connect()` keeps nothing — `cmd.stdout` / `cmd.stderr` are empty after it — and
  `result()` is the call that collects: it returns the whole output as before and leaves it on
  `cmd.stdout` / `cmd.stderr`. A second `result()` on the same handle holds what that call
  collected (0.3.0 appended it to the first).
- A transport error whose cause has no text (a read timeout) names the cause:
  `GET …/connect: ReadTimeout` instead of an empty message.

Added
- `request_timeout=` on `BackgroundCommand.connect()` / `.result()` and `Pty.connect()` (sync and
  async): the longest the stream may stay silent — the wait for the answer to begin included —
  not how long it runs. On expiry the stream raises `TransportError` and is closed. For
  `result()` it also bounds the request for the exit status that follows the stream. Not given:
  no bound, as before.
- `sbbox.Stream` / `sbbox.AsyncStream`: what `exec_stream`, `connect()` and `files.read_stream`
  return — still iterators, plus `close()` / `aclose()`, `.closed`, and `with` / `async with`.

Changed for 0.3.0 callers
- The streamed calls return an iterator object instead of a generator: `.send()` / `.throw()` /
  `.asend()` / `.athrow()` are gone (iteration, `close()` / `aclose()` are as they were). In the
  async client `exec_stream`, `connect` and `read_stream` were and are called without `await`.

## 0.3.0 — 2026-12-08

What a server-side integrator — a service that calls the API on behalf of its users — still
needed to use the SDK for every call
([#10](https://github.com/genspark-ai/sb-box-sdk/issues/10)). Additive; the changes a 0.2
caller can observe are under "Fixed".

Handles by id
- `client.sandboxes.ref(id)`: the handle `get(id)` returns, without the request. Its record
  fields are empty (`state` is `None`) until `refresh()` or a lifecycle call fills them in; the
  whole per-sandbox surface works on it.
- `sandbox.commands.ref(exec_id, pid=None)` and `sandbox.pty.ref(exec_id, pid=None)`: handles for
  a running command / terminal from its exec id, without a request. `kill()` on a command handle
  without a pid looks the pid up (`GET …/commands`) first.

Budgets
- `request_timeout=` on the by-id forms (`client.sandboxes.resume / freeze / reset / rollback /
  clone / migrate / grow_disk (id, …)`), which now take every option of the handle methods; on
  `Sandbox.freeze` and `Sandbox.grow_disk`; on `exec`, `exec_stream`, `run_code`,
  `commands.start`, `pty.open` and `templates.build` (defaults unchanged: 120 s, and the command
  `timeout` + 30 s).
- `Client(connect_timeout=10)`.
- `wait_on_busy=False` on `reset` / `clone` / `migrate`: no wait on `503` + `Retry-After`.

Pass-through
- `extra_body=` / `extra_query=` on `create`, `freeze`, `resume`, `rollback`, `clone`, `reset`,
  `migrate`, `grow_disk`, `set_timeout`, `exec`, `exec_stream`, `run_code`, `commands.start`,
  `pty.open`, `templates.build` and `grant`; `extra_query=` on `sandboxes.list` and
  `templates.list`. Top-level keys are merged into the JSON body; your key wins over the SDK's.
- `sandboxes.list()` and `templates.list()` return a `ListResult`: still a `list`, plus
  `.has_more` and `.raw`. `metrics()` returns one too (`.raw`).
- Errors raised for an HTTP response carry it: `.headers` (case-insensitive) and `.body` (the
  body text), next to `.status`. Both are redacted like the rest of the error (see "Fixed"); a
  response that echoes no credential is carried byte for byte.

Fixed
- Redaction covers everything an error exposes. In 0.2 only the message (`str(e)`, `e.message`,
  `repr(e)`) had `gsk-…` keys replaced by `gsk-REDACTED`: `e.detail` held the parsed body as
  received, `e.code` and `e.request_id` were taken from it unredacted, and the OIDC token of a
  keyless exchange was not replaced anywhere. Now `e.detail` (every string in it, at any depth;
  mapping keys are left alone), `e.code`, `e.request_id`, `e.body`, the values of `e.headers`,
  and `TemplateBuildError.build_error` / `.template` are redacted too, and the credential the
  request carried (the API key, or the OIDC token of the exchange) is replaced by `[redacted]`
  wherever the response echoes it.
- An empty (or blank) id is refused with `ValueError` by every by-id call, sandboxes and templates
  alike, before any request (`client.sandboxes.get("")` used to send a request to another route).
- The connect timeout no longer follows the budget of the call. It was the call's whole budget
  (60 s by default, 120 s for the lifecycle calls, the value of `request_timeout`, 600 s for file
  transfer); it is now `connect_timeout` (10 s) on every call, or the call's budget when that is
  shorter.
- `Client(retries=0)` also turns off the `503` + `Retry-After` wait of `reset` / `clone` /
  `migrate`: it used to wait up to 120 s regardless.
- Lifetimes are sent as given: `set_timeout(1.5)` and `resume / rollback / create (timeout=1.5)`
  send `1.5` (they sent `1`), and a float such as `300.0` is sent as `300.0` (it was `300`).
  `NaN` / infinite values raise `ValueError`.
- A `3xx` answer raises `SbBoxError` (with `.status` and `.headers["location"]`); it used to be
  returned as if it were the result.
- `BackgroundCommand.connect()` raises `NotFoundError` for a stream that does not exist; it used
  to yield nothing. `result()` still goes on to `wait()`.
- `connect(from_seq=0)` sends `from_seq=0` (from the first event); it used to send no position.
- `files.download(path, dest)` to a path writes to a temporary file beside `dest` and renames it
  when complete: a failed download no longer leaves an empty or partial file, and no longer
  truncates a file that was already there.
- `BackgroundCommand.kill()` on a handle whose pid is not known (0) looks the pid up instead of
  sending pid 0.
- The package ships `py.typed`, so type checkers use its annotations.

## 0.2.0 — 2026-12-08

For services that drive many sandboxes from one process, plus guide parity
([#1](https://github.com/genspark-ai/sb-box-sdk/issues/1)). No breaking changes.

Transport
- Two connection pools: short calls and long-running calls (`exec`, `exec_stream`, `run_code`,
  file transfer, `commands.*.wait/connect`, `pty.connect`) no longer share one. Sized with
  `Client(limits=…, long_limits=…)`; `long_transport=` next to `transport=`. A transport you
  supply owns its pool: the SDK sets no limit and refuses `limits=` / `long_limits=` next to it.
- `Client(pool_timeout=15)`: waiting for a free connection has its own budget and raises
  `PoolTimeoutError` (a `TransportError`); it used to inherit the request timeout. Not retried.
- `Client(default_headers=…)` and `Client(auth=httpx.Auth)`.
- `request_timeout=` on `create`, `resume`, `rollback`, `clone`, `reset`, `migrate` (was a fixed 120 s).
- `ResultUnknownError` (a `TransportError`) when the connection breaks after an `exec` /
  `exec_stream` / `run_code` request was sent.

Files
- `files.write` also takes an open binary file or an (async) iterator of chunks, streamed;
  `size=`; the stored byte count is checked (`IncompleteWriteError`).
- `files.read_stream(path)`, `files.download(path, dest)`, `files.write_many(...)`.

Endpoints
- `sandbox.grow_disk(disk_size_gb, apply=…)` (`PATCH /sandboxes/{id}/resources`) → `ResourceUpdate`.
- `sandbox.migrate(template_id | template=…)` (`POST /sandboxes/{id}/migrate`) → `Migration`.
- `sandboxes.create(region=…)`.

Commands
- `sandbox.exec(cmd, on_stdout=…, on_stderr=…)`: streamed to callbacks (sync or async in the
  async client), same `CommandResult`.
- `BackgroundCommand.result()` → `CommandResult`; `.stdout` / `.stderr` hold what `connect()` saw.

Keyless access (OIDC)
- `Client.from_oidc(token)` / `AsyncClient.from_oidc(token)`: no stored key — the workload's OIDC
  token (or a callable returning a fresh one) is exchanged for a short-lived key on first use,
  renewed before it expires, and exchanged once more when a key is answered 401.
- `sbbox.github_actions_token(audience)`; `OidcError`; `sbbox.oidc.exchange()` for a single exchange.

Other
- Package classifier: `Development Status :: 5 - Production/Stable` (was Beta).

## 0.1.0 — 2026-11-06

Published to PyPI on 2026-11-06 from the tree described below (the first tag was cut after the
post-review fixes, so this release already contains them).

Included fixes (post-review, 2026-11-05):
- `BackgroundCommand.connect()` follows the real stream: `ExecEvent.seq` from the SSE id, `gap`
  and terminal `done` events, `connect(from_seq=…)` to re-attach; 404 ends the iterator.
- `BackgroundCommand.wait()` / `connect()` and `Pty.connect()` run without the 60 s default
  deadline (`NO_DEADLINE`); `exec_stream` keeps `timeout + 30 s`.
- `freeze(wait=True)` keeps polling on `running`, raises `ConflictError` on `failed`/`exited`.
- `Files.read` uses the idempotent-GET retry policy.
- `DiskLostError.recovery` / `.resumable` expose the 410 body so callers can branch on it.
- Package and examples pass `mypy --strict`; tests are isolated from `SBBOX_*` env vars.


First release: sync and async clients covering sandboxes (create / list / get / kill / freeze / resume /
rollback / clone / reset / timeout / metrics / sharing), commands (exec, streaming exec, background
commands, run-code), files, PTY, templates (build, wait, list, sharing) and account calls (regions,
limits, usage). Typed errors for every documented status code.
