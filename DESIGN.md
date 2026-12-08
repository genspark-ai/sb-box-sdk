# SB-Box SDKs — one design, four languages

Packages (MIT, each versioned and published on its own — see the per-package CHANGELOG for the current version):

| Language | Package | Import | Runtime |
|---|---|---|---|
| Python | `genspark-sbbox` (PyPI) | `import sbbox` | 3.9+, `httpx` only dependency; sync `Client` + async `AsyncClient` |
| TypeScript | `@genspark/sb-box` (npm) | `import { SbBox } from '@genspark/sb-box'` | Node 18+ (global `fetch`, `ReadableStream`); ESM + CJS builds, `.d.ts` |
| Go | `github.com/genspark-ai/sb-box-sdk/go` | `import sbbox "github.com/genspark-ai/sb-box-sdk/go"` | Go 1.21+, stdlib only |
| Rust | `genspark-sbbox` (crates.io, lib `sbbox`) | `use sbbox::Client;` | tokio + reqwest (rustls); features `blocking`, `ws` |

Layout in this repo: `{python,typescript,go,rust}/` at the root; each is self-contained (its own README,
LICENSE, tests, examples, CHANGELOG). `API.md` beside them is the contract; the SDKs never read the
backend code.

## Surface (identical shape; idiomatic casing per language)

```
client = Client(api_key=None, base_url=None, timeout=60, retries=3, user_agent_suffix=None,
                default_headers=None, auth=None, limits=None, long_limits=None, pool_timeout=15,
                connect_timeout=10)
client.regions()                       -> Regions
client.limits()                        -> Limits
client.usage(days=30)                  -> Usage
client.templates.build(...)            -> TemplateBuild (template_id, status, region)
client.templates.wait_ready(id, timeout=600, interval=5) -> Template
client.templates.list() / shared() / get(id) / delete(id)
client.templates.grant(id, user_id, perm="read", expires_at=None, reason=None) / grants(id) / revoke(id, user_id)
client.sandboxes.create(template="base"|None, template_id=None, timeout=None, on_timeout="freeze",
                        metadata=None, env_vars=None, network=None, region=None, request_timeout=None) -> Sandbox
client.sandboxes.list(state=None) -> [SandboxSummary]      # state: str | list[str]
client.sandboxes.shared() -> [Sandbox]
client.sandboxes.get(id) -> Sandbox                          # also client.sandboxes.connect(id) alias
client.sandboxes.ref(id) -> Sandbox                          # 0.3: same handle, no request, record absent until refresh()
client.sandboxes.kill(id) / freeze(id, wait=True) / resume(id, timeout=None) / rollback(id, version=0, timeout=None)
client.sandboxes.clone(id, version=0, metadata=None) -> Sandbox
client.sandboxes.set_timeout(id, seconds) / reset(id) / metrics(id, start=None, end=None)
client.sandboxes.grant / grants / revoke (as templates)

Sandbox (handle bound to the client; refreshable):
  .id .state .template_id .region .port_url(port) .metadata .versions .created_at .frozen_at .timeout_at
  .refresh() .kill() .freeze(wait=True) .resume(timeout=None) .rollback(version=0) .clone(version=0, metadata=None)
  .set_timeout(seconds) .reset() .metrics(start=None, end=None)
  .grow_disk(disk_size_gb, apply=None) -> ResourceUpdate(applied, pending) ; .migrate(template_id=None, template=None) -> Migration(changed)
  .exec(..., on_stdout=None, on_stderr=None)   # streamed to callbacks, same CommandResult
  .exec(command: list[str] | str, cwd=None, env=None, user=None, timeout=60) -> CommandResult(stdout, stderr, exit_code)
      # a str command runs as ["/bin/sh", "-c", str]
  .exec_stream(...) -> iterator of ExecEvent(kind: "stdout"|"stderr"|"exit"|"error", data, exit_code, exec_id)
  .run_code(code, language="python", context_id=None, env=None, timeout=60, images="base64") -> CodeResult
  .commands.start(command, cwd=None, env=None, user=None) -> BackgroundCommand(exec_id, pid)
      BackgroundCommand: .input(data) .close() .wait() -> int .kill(signal=9) .connect() -> ExecEvent iterator
                         .result(on_stdout=None, on_stderr=None) -> CommandResult
  .commands.list() / .kill(pid, signal=9) / .send_stdin(pid, data)
  .files.write(path, data: bytes | str, user=None) -> int
  .files.read(path, user=None) -> bytes ; .files.read_text(path, encoding="utf-8", user=None)
  .files.write also takes an open file / iterator of chunks (size=None) ; .files.write_many(files)
  .files.read_stream(path) -> chunks ; .files.download(path, dest) -> int
  .files.list(path="/", user=None) -> [FileEntry(name, path, is_dir, size)]
  .pty.open(command=None, rows=24, cols=80, cwd=None, env=None) -> Pty(exec_id, pid)
      Pty: .input(bytes|str) .resize(rows, cols) .kill() .connect() -> iterator of PtyEvent(data | exit_code)
  (WebSocket PTY: TypeScript, Go and Rust (`ws` feature) ship `pty.connectWs()`; Python documents the frame protocol and
   leaves it to the caller — no extra dependency in 0.1.)

0.3 additions (API.md, "Rules added in 0.3" is the normative text):
  client.sandboxes.<lifecycle call>(id, ...)   # by-id forms take every option of the handle methods
  .commands.ref(exec_id, pid=None) -> BackgroundCommand ; .pty.ref(exec_id, pid=None) -> Pty      # no request
  request_timeout=   on create freeze resume rollback clone reset migrate grow_disk
                        exec exec_stream run_code commands.start pty.open templates.build
  wait_on_busy=True  on reset clone migrate          # False: the 503 comes back at once
  extra_body= extra_query=   on the calls above, set_timeout and grant ; extra_query= on the two list() calls
  set_timeout(seconds: number) ; resume/rollback/create(timeout: number)     # sent as given, fractions included
  sandboxes.list() / templates.list() -> list with .has_more and .raw ; metrics() -> list with .raw
  SbBoxError: .status .headers (case-insensitive) .body (raw text)

0.3.1 additions (API.md, "Rules added in 0.3.1"):
  exec_stream / connect / files.read_stream -> a stream object: iterable as before, plus close and the
      language's scoped form (Python `Stream` / `AsyncStream`: `close()` / `aclose()`, `with` / `async with`)
  BackgroundCommand.connect(from_seq=None, request_timeout=None) ; .result(..., request_timeout=None)
  Pty.connect(request_timeout=None)                  # request_timeout here = the longest silence
  connect() keeps no output on the handle ; result() collects and sets .stdout / .stderr
```

Per-language spelling of the 0.2 client options and additions (same behaviour everywhere):

| | Python | TypeScript | Go | Rust |
|---|---|---|---|---|
| extra headers | `default_headers=` | `defaultHeaders` | `WithDefaultHeaders` | `default_headers(..)` |
| per-request hook | `auth=` (`httpx.Auth`) | `onRequest` | `WithRequestHook` | `request_hook(..)` |
| pool sizes | `limits=`, `long_limits=` | `limits`, `longLimits` | `WithPoolLimits`, `WithLongPoolLimits` | `limits(..)`, `long_limits(..)` |
| pool wait (15 s) | `pool_timeout=` | `poolTimeout` | `WithPoolTimeout` | `pool_timeout(..)` |
| own transport | `transport=`, `long_transport=` | `fetch`, `longFetch` | `WithHTTPClient`, `WithLongHTTPClient` | `http_client(..)`, `long_http_client(..)` |
| per-call budget | `request_timeout=` | `requestTimeout` | `WithRequestTimeout` / `RequestTimeout` | `.with_request_timeout(..)` |
| callback exec | `exec(on_stdout=, on_stderr=)` | `exec(cmd, {onStdout, onStderr})` | `ExecOptions.OnStdout/OnStderr` | `exec_with(..)` |
| streamed write | `files.write(path, file \| iterator, size=)` | `files.write(path, stream, {size})` | `Files.WriteStream` | `write_stream`, `upload` |
| streamed read | `files.read_stream`, `files.download` | `files.readStream`, `files.download` | `Files.ReadStream`, `Files.Download` | `read_stream`, `download` |
| disk / template | `grow_disk`, `migrate` | `growDisk`, `migrate` | `GrowDisk`, `Migrate` | `grow_disk`, `migrate` |
| keyless client | `Client.from_oidc(token)` | `SbBox.fromOidc(token)` | `NewFromOIDC(token)` | `Client::from_oidc(token)` |
| GitHub job token | `github_actions_token(audience)` | `githubActionsToken(audience)` | `GitHubActionsToken(ctx, audience)` | `github_actions_token(audience)` |
| new errors | `PoolTimeoutError`, `ResultUnknownError`, `IncompleteWriteError` | same names | `*PoolTimeoutError`, `*ResultUnknownError`, `*IncompleteWriteError` | `Error::PoolTimeout`, `ResultUnknown`, `IncompleteWrite` |

Per-language spelling of the 0.3 additions (same behaviour everywhere; `API.md`, "Rules added in 0.3"):

| | Python | TypeScript | Go | Rust |
|---|---|---|---|---|
| sandbox handle by id | `sandboxes.ref(id)` | `sandboxes.ref(id)` | `Sandboxes.Ref(id)` | `sandboxes().attach(id)` (`ref` is a keyword) |
| command / PTY handle by exec id | `commands.ref(exec_id, pid=None)`, `pty.ref(exec_id, pid=None)` | `commands.ref(execId, pid?)`, `pty.ref(execId, pid?)` | `Commands.Attach(execID, pid)`, `Pty.Attach(execID, pid)` (already there; `pid` 0 = not known) | `commands().attach(exec_id, pid)`, `pty().attach(exec_id, pid)` (`Option`) |
| state of an unfetched handle | `None` | `'unknown'` | `""` | `""` |
| per-call budget | `request_timeout=` | `requestTimeout` | `WithRequestTimeout(d)` on every listed call | `.with_request_timeout(d)` on every listed call |
| connect timeout (10 s) | `Client(connect_timeout=)` | — (`fetch` has no connect phase) | `WithConnectTimeout(d)` | `connect_timeout(d)` |
| no wait on 503 | `wait_on_busy=False` | `waitOnBusy: false` | `WithWaitOnBusy(false)` | `.with_wait_on_busy(false)` |
| extra fields | `extra_body=`, `extra_query=` | `extraBody`, `extraQuery` | `WithExtraBody(map)`, `WithExtraQuery(map)` | `.with_extra_body(value)`, `.with_extra_query(pairs)` |
| fractional lifetime | `set_timeout(1.5)`, `resume(timeout=1.5)` | `setTimeout(1.5)`, `resume({timeout: 1.5})` | `WithLifetime(seconds float64)` (the `int` parameters stay) | `.with_lifetime(secs: f64)` (the `u64` parameters stay) |
| list envelope | `ListResult` (a `list`): `.has_more`, `.raw` | the array, with `hasMore` and `raw` as non-enumerable properties | `ListPage` → `Page[T]{Items, HasMore, Raw}`; `List` unchanged | `list_page` → `Page<T>{items, has_more, raw}`; `list` unchanged |
| metrics raw | `metrics().raw` | `metrics().raw` (same way) | `MetricsPage` | `metrics_page` |
| the answer on an error | `err.status`, `err.headers`, `err.body` | `err.status`, `err.headers` (`Headers`), `err.body` | `APIError.Status`, `.Header` (`http.Header`), `.Body` | `ApiErrorBody.status`, `.headers` (`HeaderMap`), `.body` |

A caller that supplies its own transport owns connection pooling for it: the SDK applies no
limit to it by default, in every language. An explicit limit next to it is applied where the
SDK keeps the count itself (TypeScript, Go, Rust) and refused where the limit lives in the
transport (Python).

Errors: see `API.md` table — one base class `SbBoxError` with `status`, `code`, `message`, `detail`
(the parsed body), `retry_after`, `request_id` (the `x-request-id` header when present), and for
an error raised for an HTTP response the response's `headers` (case-insensitive) and raw `body` text.

Behaviour rules (all three):
- Key resolution: argument → `SBBOX_API_KEY` → `GSK_API_KEY`; missing key raises at client construction
  with a message that names both variables. Base URL: argument → `SBBOX_BASE_URL` → production.
- `User-Agent: sbbox-python-sdk/0.1.0 (+https://www.genspark.ai/sb-box/docs)` etc.
- Timeouts: per-request default 60 s; `exec`/`run_code` requests use `timeout + 30 s`; `create`/`clone`/
  `resume` use 120 s; `wait` calls use their own deadline. Each of these is a default a per-call
  `request_timeout` replaces. Connecting has its own bound (`connect_timeout`, 10 s) that no budget widens.
- Retries exactly as in `API.md`; never retry non-idempotent calls. `retries=0` repeats nothing, the
  `503` + `Retry-After` wait included; `wait_on_busy=False` turns that wait off for one call.
- Only `2xx` is a result; redirects are not followed by the SDK's own transport.
- A handle made from an id sends nothing until it is used.
- Two connection pools (short calls / long-running calls) and a bounded pool wait — see `API.md`,
  "Connections". Errors: `PoolTimeoutError`, `ResultUnknownError`, `IncompleteWriteError`.
- Redact `gsk-[A-Za-z0-9._-]+` in every error message and log line.
- No telemetry, no global state, no implicit `print`.

Tests (offline, required to pass in CI): a tiny in-process mock server per language that implements the
contract from `API.md` for the happy path and the documented error bodies, covering: auth header,
create/get/list/kill, freeze 200 + 202-then-poll, resume, rollback, clone 503 Retry-After, exec 200
(non-zero exit) + 408, sse/exec event parsing, run-code (results + error), files write/read/list
(bytes round-trip), commands start/input/wait, templates build + wait_ready (building → ready; →
error raises), limits/usage/regions, every error class mapping, redaction of the key in errors.
For the 0.3 rules, asserted on the requests the mock received: a `ref` handle (sandbox, command, PTY)
sends no request when built and no `GET /sandboxes/{id}` when used; the budget of every listed call,
default and overridden, and a connect timeout that does not move; one request and an immediate `503`
with `wait_on_busy=False` and with `retries=0`; `extra_body` / `extra_query` merged on every listed
call, the caller's key winning, no body where there was none; the bytes of a lifetime (`300`, `1.5`);
list results that still compare equal to a plain list and carry `has_more` / `raw`; `status`,
`headers`, `body` on errors of plain and streamed calls; a `3xx` raised; `NotFoundError` from a
missing stream; `from_seq=0` in the query; no file after a failed download.

Smoke (manual, against a real environment): `examples/smoke.*` reads `SBBOX_API_KEY` / `SBBOX_BASE_URL`,
creates from `base`, runs `echo`, writes/reads a file, `run_code("1+1")`, freezes (wait), resumes, kills.

README per package: install, 10-line quickstart (create → exec → files → freeze/resume → kill), the
error classes, configuration (env vars), link to `/sb-box/docs`. No internal details (clusters,
providers, engines, pricing numbers).
