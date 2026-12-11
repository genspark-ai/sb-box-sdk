# SB-Box REST API — contract for the SDKs

Source of truth: the public user guide (https://www.genspark.ai/sb-box/docs,
§2, §3, §8.5, §15, §16). This file condenses it for SDK authors. When they disagree, the
guide wins; fix this file.

## Transport

- Base URL `https://www.genspark.ai/api/sb-box/v1` (configurable via `SBBOX_BASE_URL`).
- Auth on every call: header `X-Api-Key: gsk-…` **or** `Authorization: Bearer gsk-…`. The SDKs
  read the key from an explicit argument, else `SBBOX_API_KEY`, else `GSK_API_KEY`.
- JSON bodies (`Content-Type: application/json`) except the two file-stream routes.
- **All lifetimes are seconds.** Never send `timeoutMs`.
- `User-Agent: sbbox-<lang>-sdk/<version>` on every request.
- Killed sandboxes answer `404 sandbox not found` everywhere, like unknown ids.
- **Only `2xx` is a result.** The SDK's own transport does not follow redirects (the API key
  never travels to another origin); a `3xx` that reaches the SDK is raised as an error (table
  below) and is never retried.

## Keyless access (OIDC)

A CI job or a Kubernetes workload can get an API key without storing one. The account's owner
makes a **trust rule** (API keys settings → Trust rules; available where keyless access is
enabled for the account): an issuer (GitHub Actions, GitLab.com, or an AKS / EKS / GKE cluster),
the exact token subjects it trusts, and what the key may do. The rule has an `audience`
(`gsk/tr-…`). The workload asks its platform for an OIDC token **with that audience** and
exchanges it — on the API's origin, not under `/api/sb-box/v1`:

| Method / path | Request | Response |
|---|---|---|
| `POST {origin}/api/oidc/exchange` | `Authorization: Bearer <OIDC token>`, no body | `201 {"status":"ok","data":{"api_key","key_id","expires_in","scopes":[…],"rule"}}` |

| Status | Meaning | SDK error |
|---|---|---|
| `201` | key issued (`200` is accepted as success too) | — |
| `401` | `{"detail":"token refused"}` — deliberately says nothing more: the issuer, subject, audience or lifetime did not match a rule. A `gsk/tr-…` audience that names no rule (unknown, or deleted) is also `401` | `AuthenticationError` |
| `404` | the token's audience is not a trust rule's audience (`gsk/tr-…`), or keyless access is not available on this origin | `NotFoundError` |
| `429` | too many exchanges, or too many unexpired keys for the rule; carries `Retry-After` | the language's general API error, with `retry_after` |
| `503` | try again; may carry `Retry-After` | `ServerError`, with `retry_after` |

`expires_in` is a whole number of seconds (10 min – 6 h, set by the rule). The key is used like
any other (`X-Api-Key`), works only for what the rule grants, and stops working when the rule is
deleted. A token can be exchanged more than once while it is valid. Subjects are compared
exactly — use the `sub` the platform really puts in the token (GitHub's may carry ids:
`repo:<owner>@<id>/<repo>@<id>:ref:refs/heads/<branch>`).

SDKs — the same rules in every language:
- A constructor takes either a token or a function returning a fresh one, and exchanges on first
  use. An API key given together with it is an error; API-key environment variables are not read.
- **Renewal**: a new key is fetched when the held one has less than `min(60 s, 10 % of
  expires_in)` left. A missing `expires_in` is taken as 3600 s.
- **`401` on a request**: with a token function, exchange once more and repeat the request once.
  A body that can be sent only once (a stream) is not repeated: the `401` is returned and the
  key is renewed for the next call. The WebSocket (PTY) handshake sends the current key; where
  the language can see a refused handshake's status (Go, Rust) it is repeated once the same way.
- **A fixed token is exchanged once.** When its key runs out (or is answered `401`) the SDK
  raises instead of exchanging the same token again.
- The exchange request carries the token only: no default headers, no request hook. It is never
  retried automatically.
- A helper asks GitHub Actions for the job's token (`ACTIONS_ID_TOKEN_REQUEST_URL` / `_TOKEN`,
  `permissions: id-token: write`).
- Neither the token nor the key is logged, shown by `repr` / `Debug`, or echoed in an error.

## Error envelope

Two shapes, by route:
- `{"detail": <string | object>}` — most routes. Object form carries `code` (`sb_box_plan_required`,
  `sb_box_insufficient_credits`, `sb_box_concurrency_limit`, `sb_box_spec_limit`,
  `sb_box_build_concurrency_limit`, `sb_box_region_retired`) plus fields (`plan`, `limit`, `current`,
  `requested`, `balance`, `message`, `upgrade`, `region`).
- `{"error": <string>, …}` — `exec`, `run-code` (extra: `sandbox_id`, `state`, `suggestion`,
  `stage`, `killed`), `rollback` (extra: `reason`, `recovery`, `resumable`).
- Top-level `{"reason": "memory_expired", "recovery": ["reset"]}` on `428` (resume / rollback / clone).
- `422` FastAPI validation: `{"status": -2, "message": "...", "errors": [{"loc": [...], "msg": ...}]}`.
- `503` may carry `Retry-After` (clone still starting, reset storage busy).

Status → SDK error class (every class exposes `status`, `code`, `message`, `detail`, `retry_after`,
and — for an error raised for an HTTP response — the response's `headers` and raw `body` text; see
"Errors carry the answer"):

| Status | Class | Notes |
|---|---|---|
| 3xx | the language's general API error (the base class; no subclass) | a redirect is not followed and is not a result; `status` is the `3xx`, `headers` has `Location` |
| 400 | `ValidationError` | bad input |
| 401 | `AuthenticationError` | missing / invalid key |
| 402 | `InsufficientCreditsError` | `code=sb_box_insufficient_credits`, `balance` |
| 403 | `PlanRequiredError` when `code=sb_box_plan_required` (`plan`, `upgrade`), else `ForbiddenError` (not enabled / permission denied) |
| 404 | `NotFoundError` (`code=sb_box_region_retired` → `RegionRetiredError` subclass) |
| 408 | `CommandTimeoutError` (exec: `stage=timeout`, `killed`) |
| 409 | `LimitError` when `code` ends with `_limit` (`plan`, `limit`, `current`/`requested`); `InterpreterUnavailableError` when `code=sb_box_interpreter_unavailable`; else `ConflictError` |
| 410 | `DiskLostError` — `disk_lost`, body `{"error","reason":"disk_lost","resumable":false,"recovery":[…]}`. Follow `recovery`: on **resume** it is `["reset","recreate"]` (the sandbox was never frozen, so there is no save point); on **reset** it is `["resume","rollback","recreate"]` (`rollback(0)` restores the newest save point); on **rollback** 410 = never frozen → create a new sandbox |
| 422 | `ValidationError` (collect `errors[]`) |
| 428 | `MemoryExpiredError` (`recovery`) |
| 499 | `ClientDisconnectedError` |
| 502 | `InterpreterStartFailedError` when `code=sb_box_interpreter_start_failed`, else `ServerError` |
| 5xx | `ServerError` |
| any other 4xx | the language's general API error |
| transport | `ConnectionError`-equivalent of the language |

Retry policy (built in, configurable, default on): idempotent reads (GET) and `freeze`/`resume`/
`timeout`/`kill` retry up to 3× with jittered backoff (0.5 s, 1 s, 2 s) on connection errors and
502/503/504; `clone` and `reset` honour `Retry-After` on 503 (default 2 s) up to the call deadline;
`create`, `exec`, `run-code`, `commands/*`, file writes are **never** retried automatically.
`migrate` honours `Retry-After` on 503 like `reset`. That wait can be turned off per call
(`wait_on_busy=False`), and a client built with `retries=0` repeats nothing at all — see "Budgets
on every call". A call that is never retried and whose
connection breaks after the request was sent (`exec`, `sse/exec`, `run-code`) surfaces a distinct
"result unknown" error: the command may have run.

Connections: short calls and long-running calls (`exec`, `sse/exec`, `run-code`, file transfer,
`commands/*/wait`, `commands/*/connect`, `pty/*/connect`, `ws/pty`) use separate pools; waiting for a free
connection has its own budget (default 15 s) and its own error.

## Rules added in 0.3 (the same in every SDK)

Everything in this section is additive: a caller that uses none of it sends the same requests
and gets the same results as before, except for the fixes listed at its end. Names are given in
Python spelling; `DESIGN.md` has the spelling per language. "MUST" / "MUST NOT" are requirements
on every SDK.

### Handles by id — no request

1. `client.sandboxes.ref(id)` returns a sandbox handle of **the same type** `sandboxes.get(id)`
   returns, and MUST NOT send a request. It is not asynchronous in any language (no promise /
   future / context). An empty (or blank) id is refused client-side, before any request: by
   `ref` when it is called — or at the handle's first use, where the language's `ref` cannot
   fail — and by every by-id call of the SDK, sandboxes and templates alike.
2. An unfetched handle has its `id`; **every other record field is absent** — the language's
   "no value" (`None` / `undefined` / zero value / `None`), `versions` and `metadata` empty, the
   raw record empty. `state` in particular holds nothing the server did not report: `None`
   (Python), `'unknown'` (TypeScript, whose `state` is not optional), `""` (Go, Rust). `port_url`
   fails with a clear client-side error (there is no `portUrl` yet).
3. The record is filled in by `refresh()` (`GET /sandboxes/{id}`) and by every lifecycle call
   whose answer is the record (`freeze`, `resume`, `rollback`, `reset`, `grow_disk`, `migrate`) —
   exactly as on a fetched handle. Nothing else fetches it: no method of an unfetched handle
   sends a `GET /sandboxes/{id}` the caller did not ask for. `freeze` is the one call that
   reads it, as always, when the answer is not the record: the "already frozen" answer is
   followed by exactly one `GET /sandboxes/{id}`, and `wait` polls it; a `202` taken without
   waiting sends no `GET` and sets only the state it was told.
4. The whole per-sandbox surface works on it at once: `exec`, `exec_stream`, `run_code`, every
   `files` call, `commands`, `pty`, the lifecycle calls, metrics, grants, `kill`.
5. The id is not checked. An unknown or killed sandbox shows as `NotFoundError` on the first
   call that reaches the API.
6. Addressing needs the id only. Every route is under the one base URL whatever the sandbox's
   region; the SDK does not route by region and a handle needs no `region`.
7. `sandbox.commands.ref(exec_id, pid=None)` and `sandbox.pty.ref(exec_id, pid=None)` return the
   handle types `commands.start` / `pty.open` return, and MUST NOT send a request. An empty exec
   id is refused client-side. `pid` is the language's "not known" (`0` in Python and Go, `None`
   in Rust) unless given.
   - Command handle — by exec id alone: `input`, `close` (close input), `wait`,
     `connect(from_seq=…)`, `result`. `kill(signal)` goes by pid (`POST …/commands/kill`): with
     a known pid it sends that one request; without, it first reads `GET …/commands` once,
     takes the `pid` of the row whose `execId` matches, remembers it on the handle, then kills.
     No matching row → `NotFoundError` (status 404) raised client-side, and no kill is sent.
   - PTY handle — by exec id alone: `input`, `resize`, `kill`, `connect`. (`pty/…/connect`
     takes no position; `from_seq` exists on a command's stream only.)
   - Output a handle "has seen" (`stdout` / `stderr` accumulated by `connect` / `result`) starts
     empty on a `ref` handle.

### Budgets on every call

1. **`request_timeout`** (seconds) is accepted, on the handle methods **and on the by-id forms**
   (`client.sandboxes.<call>(id, …)`), by: `create`, `freeze`, `resume`, `rollback`, `clone`,
   `reset`, `migrate`, `grow_disk`, `exec`, `exec_stream`, `run_code`, `commands.start`,
   `pty.open`, `templates.build`. The by-id forms take every option the handle methods take.
2. When it is not given the budget is what it was: 120 s for `create`, `freeze` (the request,
   not the wait for `frozen`), `resume`, `rollback`, `clone`, `reset`, `migrate`, `grow_disk`,
   `commands.start`, `pty.open`, `templates.build`; the command's `timeout` **+ 30 s** for
   `exec`, `exec_stream`, `run_code` (so 90 s with the default `timeout` of 60).
3. `request_timeout` replaces that number and nothing else. It is applied the way the default
   budget of that call is applied in that language (per attempt; a streamed call keeps its
   0.2 meaning). It is never sent to the server: the command's own `timeout` in the body is
   unchanged, and with `request_timeout` shorter than the command's `timeout` the request simply
   ends first (a timeout of the transport kind — for `exec` / `exec_stream` / `run_code`, "result
   unknown").
4. **Connect timeout.** Connecting has its own bound, a client setting: `connect_timeout`,
   default **10 s**. It applies to every call, including the ones without a deadline (`wait`,
   the `connect` streams). No budget ever raises it — not a per-call `request_timeout`, not the
   client's `timeout`, not a command timeout. A budget shorter than it bounds the whole call,
   connecting included. Where the language's transport has no separate connect phase
   (TypeScript `fetch`) or the caller supplied the transport, the SDK has nothing to set and
   the call's budget is the only bound.
5. **`wait_on_busy`** (default `True`) on `reset`, `clone`, `migrate` — handle and by-id forms,
   one name everywhere. `False` turns off the `503` + `Retry-After` wait of that call: the first
   `503` is raised at once as `ServerError` with `retry_after` set, after exactly one request.
   The existing `timeout` of these calls (how long the wait may last, default 120 s) keeps its
   meaning when the wait is on.
6. **`retries=0`** on the client means no automatic repetition of any kind: no retry of reads
   and idempotent calls on connection errors or 502/503/504, **and** no `503` + `Retry-After`
   wait (as if every call said `wait_on_busy=False`). Every call then sends exactly one
   request. Not retries, and unaffected: the polling a caller asks for (`freeze(wait=True)`,
   `templates.wait_ready`) and the keyless-access re-exchange after a `401`.

### Pass-through: what the SDK does not model yet

1. **`extra_body`** — a mapping of top-level JSON fields — and **`extra_query`** — a mapping of
   query parameters — are accepted, on the handle methods and the by-id forms, by: `create`,
   `freeze`, `resume`, `rollback`, `clone`, `reset`, `migrate`, `grow_disk`, `set_timeout`,
   `exec`, `exec_stream`, `run_code`, `commands.start`, `pty.open`, `templates.build`, and
   `grant` (sandboxes and templates). `sandboxes.list` and `templates.list` accept
   `extra_query`. The small control calls on a running process (`input`, `close`, `kill`,
   `send_stdin`, `resize`) and the file routes take neither.
2. Merge rule for the body: `body = {…the fields the SDK builds, …extra_body}` — a **shallow**
   merge of top-level keys, and on a key present in both **the caller's value wins** (the whole
   value: nested objects are replaced, not merged). The SDK does not validate, rename or drop
   anything in `extra_body`; a null value is sent as JSON `null`.
3. A call that sends no body (`freeze`, `reset`) still sends none when `extra_body` is absent
   or empty; with keys, the body is that object with `Content-Type: application/json`.
4. `extra_query` is merged the same way (the caller's key wins over one the SDK sets, such as
   `state` on a listing). Values are scalars rendered as text — booleans as `true` / `false` —
   and a null value leaves the parameter out. Absent or empty: the URL is unchanged.
5. Neither changes the request budget, the retry class of the call, or how the answer is read.
6. **Lifetimes go on the wire as given.** `set_timeout(seconds)` and the `timeout` of `resume`,
   `rollback` and `create` accept any finite number of seconds and send it unchanged: never
   rounded, truncated or converted. An integer is written as a JSON integer (`300` → `300`); a
   number with a fraction keeps it (`1.5` → `1.5`). An integral float is still the caller's
   number: it is written the way the language's JSON encoder writes that value — `300.0` in
   Python and Rust, `300` in TypeScript and Go (which cannot tell it from the integer) — and
   both spellings are the same JSON number. `NaN` and infinities are refused client-side.
   The command `timeout` of `exec` / `run_code` is not a lifetime and stays a whole number.
7. **List results keep their envelope.** `sandboxes.list()` and `templates.list()` return what
   they returned (the rows, as the language's list type, with unchanged indexing, iteration,
   length and equality) and also expose `has_more` — the answer's `hasMore`, `false` when the
   answer has none (`GET /templates` today) — and `raw`, the decoded answer exactly as received
   (the whole object, or the array when the server answers a bare one). `metrics()` exposes
   `raw` (the array as received) the same way. Where a language cannot attach fields to the
   list type it already returns (Go slices, Rust `Vec`), the existing call is left as it is and
   a second call returns the envelope (`DESIGN.md`).

### Errors carry the answer

Every error raised for an HTTP response — whatever its class, and on every path (plain calls,
SSE streams, file streams, the keyless exchange) — exposes, next to `code`, `message`, `detail`,
`retry_after` and `request_id`:

- `status` — the HTTP status;
- `headers` — all response headers, in a mapping whose lookups ignore case;
- `body` — the response body as text, exactly as received (empty string when there was none),
  whether or not it was JSON. `detail` stays the parsed form.

An error that was not raised for a response (transport failures, client-side waits and checks)
has `status` 0, empty `headers` and an empty `body`. `headers` and `body` are not part of the
error's message / string form.
**Redaction covers everything an error exposes.** Whatever of the response an error carries —
its message / string form, `detail`, `body`, the values of `headers`, and the language's debug
form (`repr`, `%+v`, `{:?}`, `util.inspect`) — goes through the SDK's redaction first: an API key
(a `gsk-…` token) is replaced by `gsk-REDACTED`, and any other credential the request itself
carried — an API key that is not of that form, the OIDC token of a keyless exchange — is
replaced by `[redacted]` wherever it appears (looked for as a literal only when it is 8
characters or longer, so that it cannot rewrite ordinary text). JSON object keys are left alone.
Nothing else is changed: a response that echoes no credential is carried byte for byte. Redaction is applied once, when the error is built, so every field of the
error object holds redacted text (Go's `Message` and `Detail` fields included).

### Fixes in 0.3 (behaviour a 0.2 caller can observe)

1. A `3xx` answer raises the general API error instead of being returned as a result
   ("Transport").
2. `connect()` on a command stream that does not exist (`404`) raises `NotFoundError` instead
   of yielding nothing — when the stream is opened, which in a lazy iterator is the first read.
   `result()` (connect, then `wait`) keeps going: a `404` from the stream means there is nothing
   to follow, and the `wait` that comes next reports the exit status or the `NotFoundError`.
3. `connect(from_seq=0)` sends `?from_seq=0` (from the first event). Only an absent `from_seq`
   sends no position.
4. A file `download` to a path writes to a temporary file in the destination's directory
   (`<dest>.<random>.part`) and renames it onto the destination when the whole file has
   arrived. On any failure (`404`, a broken connection, a full disk) the temporary file is
   removed: no empty or partial file is left, and a file that was already at the destination
   keeps its content. A destination given as an open file / writer is written as the bytes
   arrive and is the caller's to discard.
5. The connect timeout no longer follows a call's budget (rule 4 of "Budgets on every call").
6. Lifetimes are no longer truncated to whole seconds (rule 6 of "Pass-through").
7. `retries=0` also turns off the `503` + `Retry-After` wait.
8. Python: the package ships `py.typed`.

## Rules added in 0.3.1 (the same in every SDK)

### A stream ends when its consumer does

Every streamed answer the SDK hands out — `exec_stream`, a command's `connect()` / `result()`, a
PTY `connect`, `files.read_stream` — owns one HTTP response. **Leaving the iteration for any
reason closes that response at once**: reaching the end, `break`, an error raised in the
consumer's loop or callback, a cancelled task / context, dropping the stream object where the
language has deterministic destruction. The connection goes back to the pool (or is closed)
before control returns to the caller; it never waits for garbage collection. A stream object
also exposes an explicit close (`close()` / `aclose()` / `Close()` / drop) and, where the
language has them, works as a context manager / `using` / `defer`-friendly value. Closing twice
is harmless. After a close, further iteration yields nothing.

Where a language gives an iterator no hook when a bare loop is left (`for` / `async for` in
Python left by `break`, `return` or an exception in the loop body), the **scoped form** carries
the guarantee — `with` / `async with`, or an explicit close — and the SDK's own loops do
(`exec` with callbacks, `result()`, `download`: closed before the call returns or raises, also
when a callback or a local write fails). A bare loop there closes when the stream object is
released. A close issued while a read is pending ends the iteration without an error. Where the
request goes out at the first read (Python, TypeScript), closing a stream that was never read
sends no request; where the call that returns the stream sends it (Go; Rust once the call is
awaited), there is nothing to withhold and closing it closes the connection.

### A silence bound on command and PTY streams

`request_timeout` is also accepted by a command's `connect()` and `result()` and by a PTY
`connect`. On these long-lived streams it is a **silence bound**: the longest the stream may go
without receiving a byte (it also bounds the wait for the response headers), not the life of the
stream — a stream that keeps delivering runs as long as the command does. When it is exceeded the call fails with the
language's timeout / transport error, and the response is closed. Not given: what it was (no
bound of its own). It is never sent to the server.
On expiry a command or PTY stream fails with the language's plain transport / timeout error
(`exec_stream` keeps its own "result unknown": the command may have run). `result(request_timeout)`
bounds the follow-up `wait` request with the same number as well as the stream.

### Iterating a command stream does not keep its output

`connect()` hands each chunk to the consumer and keeps nothing: iterating it does **not**
accumulate stdout / stderr on the command handle, so a long-running command costs no memory
beyond the chunk in hand. `result()` is the call that collects: it returns the whole stdout and
stderr (and the exit code) in its result, and — where the handle has `stdout` / `stderr` fields
— leaves them holding what it collected, as before. A handle's `stdout` / `stderr` are
therefore empty after a plain `connect()` iteration (0.3.0 filled them; listed under "Fixed"
in each changelog as a behaviour change).
A second `result()` replaces what the handle holds (it does not append); a `result()` that fails
part-way leaves what it had collected.

## Endpoints

### Account

| Method / path | Body / query | Response |
|---|---|---|
| `GET /regions` | — | `{"regions": [..], "default": "westus2"}` |
| `GET /limits` | — | `{"plan","planRequired","limits":{maxConcurrentSandboxes,maxCpu,maxMemoryMB,maxDiskGB,maxConcurrentBuilds},"usage":{runningSandboxes,buildingTemplates}}` |
| `GET /usage?days=30` | `days` 1–366 | `{"days","from","to","rateCard":{…},"direct":{runSec,cpuCoreSec,memGBSec,diskGBSec,credits},"daily":[{"day":"YYYYMMDD","direct":{run_sec,cpu_core_sec,mem_gb_sec,disk_gb_sec,credits}}]}` (extra fields exist; keep raw) |

### Templates

Record: `id, name, description, namespace ("public"|"private"), base_image, status ("building"|"ready"|"error"),
buildError?, region, is_owner, can_create, cogen_id?, created_at, updated_at` (plus `cpuCount, memoryMB,
diskSizeGB` on GET; `startCmd`/`readyCmd` are build inputs only and are NOT returned).

| Method / path | Body / query | Response |
|---|---|---|
| `POST /templates/build` | `{name?, image | dockerfile, cpuCount=1, memoryMB=2048, diskSizeGB=20, startCmd?, readyCmd?, region?, logPaths?[≤8], description?}` | `{"templateId","status":"building","region","owner"}` — async; poll GET until `ready`/`error` |
| `GET /templates` | — | `{"templates":[record…]}` |
| `GET /templates/shared` | — | `[record…]` |
| `GET /templates/{id}` | — | record |
| `DELETE /templates/{id}` | — | `{"status":"deleted"}` |
| `PUT /templates/{id}/grants/{userId}` | `{perm:"read"|"write"="read", expires_at?, reason?}` | `{"template_id","grantee_id","permission","granted_at","expires_at"}` |
| `GET /templates/{id}/grants` | — | `[{grantee_id,permission,granted_at,expires_at}]` |
| `DELETE /templates/{id}/grants/{userId}` | — | `{"status":"revoked"}` |

### Sandboxes — lifecycle

Record (create/get/freeze/resume/rollback/clone/reset answer the record; some fields only when set):
`id, templateId, state, region, portUrl ("https://{port}-<id>.sandbox…", literal `{port}` placeholder),
domain, createdAt, startedAt, frozenAt?, timeoutAt?, cpuCount, memoryMB, diskSizeGB, idleTimeout,
versions?[{version, frozenAt, label}], metadata{…, cogenId}, trafficAccessToken? (create only, when
allowPublicTraffic=false), is_owner?, has_write?, cogen_id?, template_id?, created_at?, updated_at?`.
States: `starting, running, freezing, frozen, exited, failed, unknown` (list only), `killed` is never returned.

| Method / path | Body / query | Response / notes |
|---|---|---|
| `POST /sandboxes` | `{templateName? | templateId?, region? (where a templateName is looked up), timeout? (s, 0/omit = none), lifecycle:{onTimeout:"freeze"|"kill"}?, metadata?, envVars?, network:{allowInternetAccess?,allowOut?[],denyOut?[],allowPublicTraffic?,maskRequestHost?}?}` | record (state running). `templateName:"base"` = newest public base. Serialised per account; may wait up to 10 s |
| `GET /sandboxes?state=a,b` | `state` ⊆ {starting,running,freezing,frozen,exited,failed,unknown,all}; omit = all | `{"sandboxes":[compact rows: id, template_id, state, region, portUrl, domain, cogen_id, created_at, updated_at], "hasMore": false}` |
| `GET /sandboxes/shared` | — | `[record…]` |
| `GET /sandboxes/{id}` | — | record |
| `DELETE /sandboxes/{id}` | — | `{"status":"killed"}` |
| `POST /sandboxes/{id}/freeze` | — | 200 record (frozen) · 200 `{"state":"frozen","status":"already frozen"}` · **202** `{"state":"freezing",…}` → poll GET until `frozen` (SDK `freeze(wait=True)` polls, default 90 s) |
| `POST /sandboxes/{id}/resume` | `{timeout?}` (seconds; a JSON number, fractions allowed) | record (running); idempotent. 410 `disk_lost` = never frozen and the disk is gone → `recovery: ["reset","recreate"]` |
| `POST /sandboxes/{id}/rollback` | `{version=0, timeout?}` | record; `version 0` = newest save point (the latest freeze), which is not in `versions`. `versions` lists the save points before it, oldest first: after the first freeze its one entry is the state the sandbox started from, and each later freeze adds the previous freeze's state under the next number. At most 5 are kept (the oldest are dropped; numbers are not reused); an unknown number is 404. Only a settled sandbox (frozen / failed / exited) can be rolled back: 409 while it is running. 410 `disk_lost` here = never frozen and the disk is gone → create a new sandbox |
| `POST /sandboxes/{id}/clone` | `{version=0, metadata?}` | new record (owner = caller); 503 + Retry-After while starting |
| `POST /sandboxes/{id}/timeout` | `{timeout}` (seconds; a JSON number, fractions allowed; 0 clears) | `{"status":"ok"}` |
| `POST /sandboxes/{id}/reset` | — | record (running); 410 `disk_lost` → `recovery: ["resume","rollback","recreate"]` — `rollback(0)` when `versions` is non-empty |
| `GET /sandboxes/{id}/metrics?start=&end=` | unix seconds | `[{timestamp,timestampUnix,cpuCount,cpuUsedPct,memUsed,memTotal,memCache,diskUsed,diskTotal}]` |
| `PATCH /sandboxes/{id}/resources` | `{diskSizeGB (required, grow only), apply?: "now"|"later"}` | `{"sandbox": record, "applied": {"diskSizeGB": "host+guest"|"host"|"recorded"}, "pending": {} | {"diskSizeGB": "guest-resize"|"next-resume"}}`; 400 smaller than the current size / out of range (the current size is accepted and changes nothing), 409 `sb_box_spec_limit` or mid-transition |
| `POST /sandboxes/{id}/migrate` | `{templateId | templateName}` | `{"sandbox": record, "migration": {"fromTemplateId","toTemplateId","changed":[…]}}` — cold boot keeping the disk; `changed: []` = nothing differed, no restart; 400 same template / not ready, 409 limit or busy, 410 `disk_lost`, 503 `Retry-After` |
| `PUT/GET/DELETE /sandboxes/{id}/grants[/{userId}]` | as templates | as templates (`sandbox_id`) |

### Sandboxes — commands (frozen sandboxes auto-resume)

| Method / path | Body | Response |
|---|---|---|
| `POST /sandboxes/{id}/exec` | `{command:[argv…] (required), cwd?, envVars?, user?, timeout=60 (≤600)}` | `{"stdout","stderr","exitCode"}` — non-zero exit is still 200; 408 `{"error","stage":"timeout","killed":true}` |
| `POST /sandboxes/{id}/sse/exec` | same | `text/event-stream`: `event: execId` `{"execId"}` → `stdout`/`stderr` `{"data"}` (with `id:` seq) → `exit` `{"exitCode"}` **or** `error` `{"error","stage"}` |
| `POST /sandboxes/{id}/run-code` | `{code (required), language="python", contextId?, envVars?, timeout=60 (≤540), images="base64"|"omit"}` | `{"stdout","stderr","executionCount","complete","error":{name,value,traceback}|null,"results":[mime bundles: text/html/markdown/svg/png/jpeg/pdf/latex/json/javascript/data/chart/omitted/isMainResult]}`; 409 `sb_box_interpreter_unavailable`, 502 `sb_box_interpreter_start_failed` |
| `POST /sandboxes/{id}/commands/start` | `{command, cwd?, envVars?, user?}` | `{"execId","pid"}` |
| `GET /sandboxes/{id}/commands` | — | `[{execId,pid,sandboxId}]` |
| `POST /sandboxes/{id}/commands/{execId}/input` | `{data}` | `{"written"}` |
| `POST /sandboxes/{id}/commands/{execId}/close` | — | `{"status":"ok"}` |
| `POST /sandboxes/{id}/commands/{execId}/wait` | — | `{"exitCode"}` (blocks) |
| `GET /sandboxes/{id}/commands/{execId}/connect` | header `Last-Event-ID` or `?from_seq=` to reattach (`from_seq=N` = the events after sequence `N`; `from_seq=0` = from the first event) | SSE: `stdout`/`stderr` `{"data"}` with `id:` = sequence, `event: gap` `{"error"}` (output lost between seqs), `event: error`, terminal `event: done` `{"status":"disconnected"}`. After the command has exited the stream is either 404 (unknown execId) or `event: error` ("session not re-attachable …") followed by `done`. SDKs raise `NotFoundError` for the 404 (a stream that does not exist is not an empty stream) and end the iterator after `done`. Detaching never kills the process (guide §8.3 / §15.4) |
| `POST /sandboxes/{id}/commands/kill` | `{pid, signal=9}` | `{"status":"ok"}` |
| `POST /sandboxes/{id}/commands/send-stdin` | `{pid, data}` | `{"status":"ok"}` |

### Sandboxes — files (frozen sandboxes auto-resume)

| Method / path | Body / query | Response |
|---|---|---|
| `POST /sandboxes/{id}/files/stream?path=&user=` | raw bytes body, `Content-Type: application/octet-stream` | `{"written": n}` |
| `GET /sandboxes/{id}/files/stream?path=&user=` | — | raw bytes; 400 directory, 403 permission, 404 file not found |
| `GET /sandboxes/{id}/files/list?path=/&user=` | — | `[{name,path,isDir,size}]` (`[]` also for a missing dir) |

### Sandboxes — PTY

| Method / path | Body | Response |
|---|---|---|
| `POST /sandboxes/{id}/pty` | `{command=["/bin/bash"], rows=24, cols=80, cwd?, envVars?}` | `{"execId","pid"}` |
| `POST /sandboxes/{id}/pty/{execId}/input` | raw bytes | `{"status":"ok"}` |
| `GET /sandboxes/{id}/pty/{execId}/connect` | — | SSE: `event: data` `{"data"}` … `event: exit` `{"exitCode"}` (a `reason` field such as `"eof"` may be present but is undocumented) |
| `POST /sandboxes/{id}/pty/{execId}/resize` | `{rows, cols}` | `{"status":"ok"}` |
| `POST /sandboxes/{id}/pty/{execId}/kill` | — | `{"status":"ok"}` |
| `GET /sandboxes/{id}/ws/pty` (WebSocket) | first frame `{command?,cwd?,rows?,cols?,envVars?}` within 10 s; then `{"type":"stdin","data"}`, `{"type":"resize","rows","cols"}`, `{"type":"kill"}` | server frames `{"type":"stdout","data","seq"}`, `{"type":"exit","exitCode"}`, `{"type":"error","error"}`; auth `?api_key=` or `X-Api-Key` |

## Things the SDKs must get right

1. `portUrl` contains the literal `{port}`; provide `port_url(port)` that substitutes it.
2. `state=killed` never comes back; a kill makes every later call 404.
3. `freeze` can answer 202; expose `wait` (poll GET until `frozen`, 2 s interval, 90 s cap).
4. `templates.build` is async; expose `wait_ready(id, timeout=600, interval=5)` that returns the record
   or raises `TemplateBuildError` (status `error`, carries `buildError`).
5. `exec` exit codes are data, not errors. Only `CommandTimeoutError` (408) is raised.
6. File writes send raw bytes; strings are UTF-8 encoded. Reads return bytes (helpers for text).
7. SSE parsing: lines `event:`, `data:`, `id:`; blank line ends an event; `data` is JSON.
8. Never log or echo the API key; redact `gsk-…` in error strings.
9. `metadata` values are strings; reject non-string values client-side with a clear error.
10. Deprecated inputs (`timeoutMs`, `version` on resume, `namespace`/`templateNamespace` on create,
    `pause`) are not exposed.
11. `POST /timeout` sets the lifetime from now — it can shorten as well as extend; `0` clears it.
12. Large files are streamed in both directions; when the length is known it is sent as
    `Content-Length` and compared with `written`.
13. A handle made from an id (`ref`) sends no request until it is used, and never fetches the
    record on its own.
14. A per-call budget never widens the connect timeout; `retries=0` repeats nothing.
15. `extra_body` keys win over the SDK's; lifetimes are sent as given; lists keep `has_more`
    and `raw`.
16. Every HTTP error carries `status`, `headers` and the raw `body`; a `3xx` is an error.
17. A failed download leaves no file behind; a missing command stream is `NotFoundError`;
    `from_seq=0` is a position.
18. Arguments the API can only answer with a 400 are refused client-side, before any request: a
    negative `version` on rollback, a disk size that is not positive on `growDisk`, an `apply`
    that is neither `now` nor `later`.
