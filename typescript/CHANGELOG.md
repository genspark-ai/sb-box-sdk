# Changelog

## 0.3.2 — 2026-12-11

### Changed
- `rollback({ version })` with a version that is not a whole number ≥ 0 and `growDisk(size)` with a
  size that is not a positive whole number throw `TypeError` before anything is sent (the API
  answers both with a 400), like a bad `apply`.

## 0.3.1 — 2026-12-08

Streams ([#14](https://github.com/genspark-ai/sb-box-sdk/issues/14)). The requests a 0.3.0
caller sends are unchanged.

### Fixed
- **Ending a stream while it is waiting for data.** `return()` on the iterator of
  `execStream()`, a command's `connect()`, a terminal's `connect()` or `files.readStream()`,
  called while a `next()` was still waiting for the server, did not end anything until the next
  byte arrived: on a silent stream the response, its connection and its slot in `longLimits`
  were held for as long as the silence lasted. Now the read is aborted, the response is closed
  and the slot is given back before `return()` resolves, and the waiting `next()` resolves as
  done (not as an error). Leaving a `for await` by `break` or by a throw, `return()` between
  reads, a callback that throws in `exec(cmd, { onStdout })` / `result({ onStdout })` and a
  failing destination in `files.download` already closed the response at once in 0.3.0 and
  still do; they are now covered by tests that watch the connection on the server side.
- **Iterating `connect()` no longer keeps the output on the handle** (behaviour change).
  Before: every `stdout` / `stderr` chunk a `connect()` iteration yielded was also appended to
  `BackgroundCommand.stdout` / `.stderr`, so a long-running command grew the handle without
  bound and a consumer that kept its own copy held the output twice; `result()` returned (and
  left on the handle) everything any earlier `connect()` or `result()` on that handle had seen
  plus its own. After: `connect()` hands each chunk to the consumer and keeps nothing —
  `stdout` / `stderr` stay `''` after a plain iteration. `result()` is the call that collects:
  it returns the stdout / stderr of that call and leaves exactly that on the handle (a second
  `result()` replaces it, it does not append; one that fails part-way leaves what it had
  collected).
- `pty.connectWs`: a handler that throws now closes the socket (it stayed open), and the
  failure is passed to `onError` as `handler failed: …` when there is one; opening that fails
  closes the socket too. `PtyWebSocket.close()` may be called twice.

### Added
- **`close()` on every stream.** `execStream()`, a command's `connect()`, a terminal's
  `connect()` and `files.readStream()` return an `SbBoxStream<T>`: the async generator they
  returned before (`for await`, `next()`, `return()`, `throw()`), plus `close()` — end the
  stream now and release its connection, at any time, also while a read is waiting. Closing
  twice is harmless; after a close, iteration yields nothing; closing a stream that was never
  read sends no request. Where the runtime has `Symbol.asyncDispose` the stream also works
  with `await using`.
- **A silence bound on command and terminal streams**: `requestTimeout` on
  `command.connect({ requestTimeout })`, `command.result({ requestTimeout })` and
  `pty.connect({ requestTimeout })`. It is the longest the stream may go without receiving a
  byte, the wait for the response included — not the life of the stream: one that keeps
  delivering runs as long as the command does. Past it the call throws `SbBoxConnectionError`
  (the plain transport error; `execStream` keeps its `ResultUnknownError`) and the response is
  closed. `result({ requestTimeout })` bounds its follow-up `wait` request with the same
  number. Not given: as before (no bound on the stream). Never sent to the server.
- New exported types: `SbBoxStream`, `PtyConnectOptions`.

## 0.3.0 — 2026-12-08

Additive, except for the list under "Fixed": a caller that uses none of the new options sends
the same requests and gets the same results as with 0.2.

### Added
- **Handles by id, no request.** `sbbox.sandboxes.ref(id)` returns a `Sandbox` synchronously
  (not a promise) without sending anything: `id` is set, `state` is `'unknown'` and every other
  record field is `undefined` until `refresh()` or a lifecycle call that answers the record.
  The whole per-sandbox surface works on it at once. `sandbox.commands.ref(execId, pid?)` and
  `sandbox.pty.ref(execId, pid?)` do the same for a running command / terminal (`pid` is `0`
  when not given). `BackgroundCommand.kill()` on a handle without a pid reads the command list
  once, keeps the pid, then kills; a command that is not listed is a `NotFoundError` and no kill
  is sent.
- **`requestTimeout` on every call that has a budget of its own**: `create`, `freeze`,
  `resume`, `rollback`, `clone`, `reset`, `migrate`, `growDisk` (handle methods and the
  `sbbox.sandboxes.<call>(id, …)` forms), `exec`, `execStream`, `runCode`, `commands.start`,
  `pty.open`, `templates.build`. It replaces the default (120 s; the command timeout + 30 s for
  `exec` / `execStream` / `runCode`) and is never sent to the server.
- The by-id forms on `sbbox.sandboxes` take every option of the handle method of the same name.
- **`waitOnBusy: false`** on `clone`, `reset`, `migrate`: the first `503` is thrown at once as
  `ServerError` with `retryAfter`, after exactly one request.
- **`extraBody` / `extraQuery`** on `create`, `freeze`, `resume`, `rollback`, `clone`, `reset`,
  `migrate`, `growDisk`, `setTimeout`, `exec`, `execStream`, `runCode`, `commands.start`,
  `pty.open`, `templates.build` and `grant` (sandboxes and templates); `extraQuery` on
  `sandboxes.list(state, { extraQuery })` and `templates.list({ extraQuery })`. A shallow merge
  in which your keys win; a call that sends no body still sends none when `extraBody` is absent
  or empty; query values are sent as text (`true` / `false` for booleans) and `null` /
  `undefined` leaves the parameter out.
- **List results keep their envelope.** `sandboxes.list()` and `templates.list()` return the
  same array as before, which now also has `hasMore` (`false` when the answer has none) and
  `raw` (the decoded answer as received) as non-enumerable properties; `metrics()` has `raw`.
  Typed as `ListResult<T>` (`T[] & { hasMore, raw }`); `length`, indexing, iteration,
  `JSON.stringify` and equality with a plain array are unchanged.
- **Errors carry the answer.** `SbBoxError.headers` (a `Headers`: lookups ignore case) and
  `SbBoxError.body` (the response body as text) on every error raised for an HTTP response —
  plain calls, SSE streams, file streams, the keyless exchange. Errors not raised for a
  response have `status` 0, empty `headers` and `body` `''`. Both fields are redacted like the
  rest of the error (see "Fixed"): `body` is the response exactly as received unless it echoes
  a credential. `errorFromResponse` takes the body text and a list of credentials to redact
  as optional fourth and fifth arguments.
- `redact(text, secrets?)` takes extra credentials to replace with `[redacted]` (each looked
  for as a literal, when it is 8 characters or longer);
  `redactDeep(value, secrets?)` does the same for every string inside parsed JSON.
- New exported types: `ListResult`, `ListOptions`, `PassThroughOptions`, `ExtraBody`,
  `ExtraQuery`, `WaitOnBusyOption`, `FreezeOptions`, `ResumeOptions`, `RollbackOptions`,
  `CloneOptions`, `ResetOptions`, `GrowDiskOptions`, `PtyOpenOptions`.

### Fixed (behaviour a 0.2 caller can observe)
- **Redirects are not followed.** Requests are sent with `redirect: 'manual'` (also to a `fetch`
  you supply, and for the keyless exchange), so the API key never travels to another origin. A
  `3xx` is thrown as the base `SbBoxError` (`status` is the `3xx`, `headers` has `Location`) and
  is never retried. 0.2 followed redirects.
- **Redaction covers everything an error exposes**, not only `message`. In 0.2 only the
  message was redacted, and only for `gsk-…` tokens. These were carried as received and are
  redacted now, when the error is built:
  - `detail` — every string inside the parsed body, at any depth (object values and array
    items; keys are left alone), and the text itself when the body was not JSON;
  - `code` and `requestId`;
  - `cause` of an `SbBoxConnectionError` / `ResultUnknownError` — when the runtime's error (or
    its own cause) has a credential in its message or stack, the cause is a copy with the same
    `name` and `code` and redacted text; otherwise it is the runtime's error itself, as before;
  - `TemplateBuildError.buildError`;
  - the errors made from an SSE `error` event (`exec` with callbacks): `detail.error`;
  - the keyless exchange: the OIDC token that was sent is replaced in `detail` and `code` too
    (0.2 removed it from the message only);
  - any other credential the request itself carried — an API key not of the `gsk-` form
    (given to the client or obtained by a keyless exchange), the OIDC token of an exchange — is
    replaced by `[redacted]`, in all of the above and in `message`. It is looked for as a
    literal, and only when it is 8 characters or longer. A `gsk-…` token reads `gsk-REDACTED`.

  So `util.inspect(err)`, `JSON.stringify(err)` and `err.stack` show no credential. A response
  that echoes none is unchanged: `detail` is the same parsed value, byte for byte.
- **`freeze` on a sandbox that is already frozen** reads the record: the "already frozen" answer
  is not the record, so the SDK sends one `GET /sandboxes/{id}` and fills the handle from it
  (handle and by-id forms, fetched and `ref` handles alike). 0.2 only set `state`. A `202`
  without `wait` still only sets the state it was told (no GET).
- **`connect()` on a command stream that does not exist** (`404`) throws `NotFoundError` on the
  first iteration instead of yielding nothing. `result()` is unchanged: a missing stream is left
  to `wait()`, which reports the exit code or the `NotFoundError`.
- **`connect({ fromSeq: 0 })` sends `?from_seq=0`** (from the first event). Only an omitted
  `fromSeq` sends no position; 0.2 dropped the `0`.
- **`files.download(path, '<local path>')`** writes to `<dest>.<random>.part` in the
  destination's directory and renames it onto the destination when the whole file has arrived.
  On any failure the temporary file is removed: no empty or partial file is left, and a file
  that was already at the destination keeps its content (0.2 truncated it first). A stream you
  pass in is written as the bytes arrive, as before.
- **`retries: 0` also turns off the `503` + `Retry-After` wait** of `clone` / `reset` /
  `migrate`: every call sends exactly one request. The polling you ask for
  (`freeze({ wait: true })`, `templates.waitReady`) and the keyless re-exchange after a `401`
  are not retries and are unaffected.
- **Lifetimes** (`setTimeout(seconds)`, `timeout` of `create` / `resume` / `rollback`) are sent
  as given, fractions included (as before); `NaN` and infinities are now refused with a
  `RangeError` instead of being sent as `null`.
- `sandboxes.ref('')` and the by-id forms refuse an empty id with a `TypeError` instead of
  sending a request to a wrong URL.
- `sandboxes.list()` returns the rows when the server answers a bare array (0.2 returned `[]`).
- There is no connect-timeout setting in this SDK: `fetch` has no separate connect phase, so a
  call's budget is the only bound (and a `fetch` you supply owns its own).

## 0.2.0 — 2026-12-08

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
