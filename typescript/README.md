# @genspark/sb-box

TypeScript / JavaScript SDK for [Genspark SB-Box](https://www.genspark.ai/sb-box/intro)
([documentation](https://www.genspark.ai/sb-box/docs)) — fast
sandboxes you can create, run commands in, freeze and resume, from Node 18+ (or any runtime with
`fetch`).

```bash
npm install @genspark/sb-box
```

## Quickstart

```ts
import { SbBox } from '@genspark/sb-box'

const sbbox = new SbBox({ apiKey: process.env.SBBOX_API_KEY })

const sandbox = await sbbox.sandboxes.create({ timeout: 600 })        // public "base" template
const r = await sandbox.exec('python3 -c "print(6*7)"')
console.log(r.stdout, r.exitCode)                                      // "42\n" 0

await sandbox.files.write('/home/user/hello.txt', 'hi there')
console.log(await sandbox.files.readText('/home/user/hello.txt'))

const code = await sandbox.runCode('import sys; sys.version')         // stateful interpreter
console.log(code.results[0])

await sandbox.freeze()           // memory + disk kept; only disk is billed while frozen
await sandbox.resume()           // back in about a second, processes intact
await sandbox.kill()
```

Reconnect to an existing sandbox with `await sbbox.sandboxes.get(id)` (one request: the handle
comes with the record), or with `sbbox.sandboxes.ref(id)` — synchronous, no request:

```ts
const sandbox = sbbox.sandboxes.ref('sbx-…')        // nothing is sent; the id is not checked
await sandbox.exec('make test')                     // an unknown or killed id: NotFoundError here
sandbox.state                                       // 'unknown' until you ask
await sandbox.refresh()                             // GET the record: state, templateId, portUrl(), …

const cmd = sandbox.commands.ref(execId)            // a command started earlier, by its exec id
for await (const ev of cmd.connect({ fromSeq: 0, requestTimeout: 60 })) { /* … */ }   // give up after 60 s of silence
```

## Configuration

| Option | Env var | Default |
|---|---|---|
| `apiKey` | `SBBOX_API_KEY` (or `GSK_API_KEY`) | — (required, unless the client is made with `SbBox.fromOidc`) |
| `baseUrl` | `SBBOX_BASE_URL` | `https://www.genspark.ai/api/sb-box/v1` |
| `timeout` | | 60 s per request |
| `retries` | | 3 retries (after the first attempt) for reads and idempotent lifecycle calls on 502/503/504 and connection errors. `0` repeats nothing at all: no retry, and no wait on `503` + `Retry-After` in `clone` / `reset` / `migrate` — every call sends exactly one request. `create`, `exec`, `runCode`, file writes never retry |
| `defaultHeaders` | | added to every request (not `X-Api-Key` / `User-Agent`) |
| `onRequest` | | `(req: { method, url, headers }) => void \| Promise<void>` — runs before every request (and every retry), e.g. to sign it or refresh a credential |
| `limits`, `longLimits` | | `{ maxConnections }`: 100 short calls and 200 long-running calls in flight at once |
| `poolTimeout` | | 15 s to get a free slot, then `PoolTimeoutError`; `null` waits without limit |
| `fetch`, `longFetch` | | your own `fetch` (proxy, custom agent); `longFetch` carries the long-running calls and defaults to `fetch` |
| `requestTimeout` (per call) | | seconds one request of the call may take; never sent to the server. 120 s on `create`, `freeze`, `resume`, `rollback`, `clone`, `reset`, `migrate`, `growDisk` (handle methods and the `sbbox.sandboxes.<call>(id, …)` forms), `commands.start`, `pty.open`, `templates.build`; the command's `timeout` + 30 s on `exec`, `execStream`, `runCode` |
| `requestTimeout` on a stream | | `command.connect()`, `command.result()`, `pty.connect()`: a **silence bound** — the longest the stream may go without receiving a byte (the wait for the response included), not the life of the stream. Past it: `SbBoxConnectionError`, and the stream is closed. `result()` bounds its `wait` request with the same number. Not given: no bound |
| `waitOnBusy` (per call) | | `clone / reset / migrate ({ waitOnBusy: false })`: do not wait out `503` + `Retry-After`; the first `503` is thrown at once (`ServerError`, `retryAfter`) |
| `extraBody`, `extraQuery` (per call) | | fields the SDK does not model yet — see "Pass-through" |

Create a key in the Genspark console. All lifetimes in this SDK are **seconds**, sent as given
(`setTimeout(1.5)` sends `1.5`).

There is no connect-timeout setting: `fetch` has no separate connect phase, so the budget of a
call (`timeout`, `requestTimeout`) is the only bound, connecting included. To bound connecting
on its own, pass a `fetch` whose dispatcher / agent does.

Redirects are never followed (requests go out with `redirect: 'manual'`, so the API key stays
on the API's origin): only `2xx` is a result, and a `3xx` is thrown as an `SbBoxError` whose
`headers` carry `Location`.

## Keyless access from CI (OIDC)

No key in your pipeline: make a trust rule for the job's identity in the API keys settings
(where keyless access is enabled for your account), then let the job exchange its own OIDC
token for a short-lived key.

```yaml
# .github/workflows/sandbox.yml
jobs:
  run:
    runs-on: ubuntu-latest
    permissions:
      id-token: write   # lets the job ask GitHub for its OIDC token
      contents: read
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with: { node-version: 22 }
      - run: npm ci && node run.mjs
```

```ts
// run.mjs
import { SbBox, githubActionsToken } from '@genspark/sb-box'

const AUDIENCE = 'gsk/tr-…' // shown on the trust rule

const sbbox = SbBox.fromOidc(() => githubActionsToken(AUDIENCE))
const sandbox = await sbbox.sandboxes.create()
console.log((await sandbox.exec('echo hello')).stdout)
await sandbox.kill()
```

`fromOidc(token, options?)` takes every client option except `apiKey`. The token is exchanged on
the first request (not when the client is made), the key is renewed shortly before it expires,
and a request answered `401` gets one fresh exchange and one more try. Pass a function (sync or
async) so the client can get a fresh token whenever it renews the key; a plain token string
works for one short job. Any OIDC token works the same way (GitLab `id_tokens`, a Kubernetes
projected service-account token read from its file). The rule's subjects must equal the token's
`sub` exactly. A refused token throws `AuthenticationError`; a key that expired and cannot be
renewed throws `OidcError`. `exchangeOidcToken(token, { baseUrl?, fetch?, timeout? })` does a
single exchange and returns an `ExchangedKey` (`apiKey`, `keyId`, `expiresIn`, `scopes`, `rule`);
the key is left out of `JSON.stringify` and `console.log` output.

## What's in the box

- `sbbox.regions()`, `sbbox.limits()`, `sbbox.usage(days)`
- `sbbox.templates` — `build()`, `waitReady()`, `list()`, `shared()`, `get()`, `delete()`, `grant()`, `grants()`, `revoke()`
- `sbbox.sandboxes` — `create({ template, timeout, onTimeout, metadata, envVars, network, region })`, `list(state)`, `shared()`, `get(id)`, `ref(id)` (a handle without a request), plus id-based `kill/freeze/resume/rollback/clone/setTimeout/reset/growDisk/migrate/metrics`, which take every option of the handle methods
- `Sandbox` handle
  - `exec(command, { cwd, envVars, user, timeout })` → `{ stdout, stderr, exitCode }` (non-zero exit is **not** an error)
  - `exec(command, { onStdout, onStderr })` streams the output to callbacks (sync or async) and still returns the full result
  - `execStream(command)` → `for await (const ev of …)` with `stdout` / `stderr` / `exit` / `error` events
  - every stream (`execStream`, `connect()` of a command or a terminal, `files.readStream`) is an async iterator with `close()` — see "Streams"
  - `runCode(code, { language, contextId, timeout, images })` → rich results (text, html, png, …)
  - `commands.start()` → background process with `input()`, `connect()`, `wait()`, `kill()`; `result({ onStdout, onStderr })` follows it to its end → `{ stdout, stderr, exitCode }`. Iterating `connect()` keeps nothing on the handle; `result()` is the call that collects (and leaves what it collected in `command.stdout` / `.stderr`)
  - `commands.ref(execId, pid?)` / `pty.ref(execId, pid?)` → the same handles for a command / terminal that is already running, without a request. `kill()` on a command handle without a pid looks the pid up first (one `GET …/commands`); `connect()` on a stream that does not exist throws `NotFoundError`
  - `files.write(path, bytes | string | Blob | ReadableStream | Readable | iterable of chunks, { size })`, `files.writeMany({ path: data })`, `files.read(path)`, `files.readText(path)`, `files.readStream(path)` → chunks, `files.download(path, dest)`, `files.list(path)`
  - `pty.open({ command, rows, cols, cwd, envVars })` (SSE output) and `pty.connectWs()` (WebSocket; needs Node 22+ or `npm i ws`)
  - `freeze({ wait })` (an "already frozen" answer is followed by one read of the record), `resume()`, `rollback({ version })`, `clone()`, `reset()`, `setTimeout(seconds)`, `metrics()`
  - `growDisk(diskSizeGB, { apply })` → `ResourceUpdate { applied, pending, done }`; `migrate({ templateId } | { template })` → `Migration { changed }` (keeps the disk, cold boot)
  - `portUrl(port)` — public URL of a service listening inside the sandbox
  - `grant(userId, { perm })` / `grants()` / `revoke(userId)` to share with teammates

Streaming a long command:

```ts
for await (const ev of sandbox.execStream(['npm', 'test'], { timeout: 300 })) {
  if (ev.kind === 'stdout') process.stdout.write(ev.data!)
  else if (ev.kind === 'exit') console.log('exit', ev.exitCode)
}
```

## Streams

`execStream()`, a command's `connect()`, a terminal's `connect()` and `files.readStream()` each
own one HTTP response. Leaving the iteration for any reason — the end, `break`, an error thrown
in the loop, `return()` on the iterator — closes that response before control returns to you:
the connection and its slot in `longLimits` are released at once, never at garbage collection.
A plain `for await` is enough. For a stream you drive by hand there is `close()`:

```ts
const events = command.connect()
const first = await events.next()
await events.close()        // ends it now, also while a next() is waiting for data; twice is harmless
```

After a close the iterator yields nothing; a stream that was never read sends no request. Where
the runtime has `Symbol.asyncDispose`, `await using events = command.connect()` works too. The
calls that iterate for you — `exec(cmd, { onStdout })`, `command.result()`, `files.download()` —
close the stream before they return or throw, also when your callback or the destination fails.
Closing a stream does not kill the command.

Building your own template:

```ts
const { templateId } = await sbbox.templates.build({ name: 'py312', image: 'python:3.12', cpuCount: 2, memoryMB: 4096 })
const tpl = await sbbox.templates.waitReady(templateId)          // throws TemplateBuildError on failure
const sb = await sbbox.sandboxes.create({ templateId: tpl.id })
```

## Lists

`sandboxes.list()` and `templates.list()` return a plain array of rows that also carries the
answer's envelope as two non-enumerable properties: `hasMore` (`false` when the answer has
none) and `raw` (the decoded answer as received). `metrics()` carries `raw` the same way.
Length, indexing, iteration, `JSON.stringify` and equality are those of the array.

```ts
const rows = await sbbox.sandboxes.list('running', { extraQuery: { limit: 100 } })
console.log(rows.length, rows.hasMore, rows.raw)
```

## Pass-through: fields the SDK does not model yet

`extraBody` (top-level JSON fields) and `extraQuery` (query parameters) are accepted by
`create`, `freeze`, `resume`, `rollback`, `clone`, `reset`, `migrate`, `growDisk`, `setTimeout`,
`exec`, `execStream`, `runCode`, `commands.start`, `pty.open`, `templates.build` and `grant`,
on the handle methods and the by-id forms; the two `list()` calls accept `extraQuery`.

```ts
await sbbox.sandboxes.create({ template: 'base', extraBody: { someNewField: { a: 1 } }, extraQuery: { preview: true } })
await sandbox.setTimeout(600, { extraBody: { someNewField: 'x' } })
```

The body is `{ ...what the SDK builds, ...extraBody }`: a shallow merge in which your key wins,
whole value; nothing in it is validated or dropped, and `null` is sent as JSON `null`. A call
that sends no body (`freeze`, `reset`) still sends none unless `extraBody` has keys. Query
values are sent as text (`true` / `false` for booleans); `null` / `undefined` leaves the
parameter out, your key winning over one the SDK sets. Neither changes the budget or the
retries of the call.

## Errors

Every failure is an `SbBoxError` with `status`, `code`, `message`, `detail` (the parsed body),
`retryAfter` and `requestId`. An error raised for an HTTP response — on plain calls, streams,
file transfers and the keyless exchange — also has `headers` (the response's `Headers`;
`err.headers.get('retry-after')`) and `body` (the response body as text, exactly as received).
Redaction covers everything an error exposes: `message`, `code`, `detail` (every string inside
it), `body`, the values of `headers`, `requestId`, and so `String(err)`, `util.inspect(err)`,
`JSON.stringify(err)` and `err.stack`. A `gsk-…` token reads `gsk-REDACTED`; any other credential
the request itself carried — an API key not of the `gsk-` form, the OIDC token of a keyless
exchange — reads `[redacted]` (it is looked for as a literal, and only when it is 8 characters
or longer). JSON object keys are left alone. A response that echoes no credential is carried
byte for byte.
Errors that are not an HTTP answer (connection failures, timeouts, client-side checks) have
`status` 0, empty `headers` and `body` `''`. A status without a class of its own — a `3xx`
(redirects are not followed), an unlisted `4xx` — is the base `SbBoxError`. Catch the subclass
you care about:

| Class | When |
|---|---|
| `AuthenticationError` | 401 — missing or invalid key; with `fromOidc`, the OIDC token was refused |
| `PlanRequiredError` (`plan`, `upgrade`) | 403 — your plan cannot do this |
| `InsufficientCreditsError` (`balance`) | 402 |
| `LimitError` (`limit`, `current`) | 409 — concurrency / spec / build limits |
| `NotFoundError`, `RegionRetiredError` | 404 — unknown or killed sandbox, retired region |
| `CommandTimeoutError` (`killed`) | 408 — `exec` ran past its timeout |
| `MemoryExpiredError` (`recovery`) | 428 — frozen memory expired; `reset()` boots from disk |
| `DiskLostError` | 410 — the disk is gone; branch on `.recovery`: after `resume()` it is `["reset","recreate"]` (never frozen); after `reset()` it is `["resume","rollback","recreate"]` (`rollback(0)` restores the newest save point); otherwise create a new sandbox |
| `InterpreterUnavailableError`, `InterpreterStartFailedError` | `runCode` on an image without the interpreter |
| `ResultUnknownError` | the connection broke after an `exec` / `execStream` / `runCode` request was sent: the command may have run. An `SbBoxConnectionError` subclass; these calls are never retried for you |
| `PoolTimeoutError` | no free slot within `poolTimeout`; nothing was sent. An `SbBoxConnectionError` subclass |
| `IncompleteWriteError` (`path`, `expected`, `written`) | `files.write` stored a different number of bytes than were sent |
| `OidcError` | keyless access: no OIDC token could be had (`githubActionsToken` outside a job with `id-token: write`), or the key expired and a plain-string token cannot renew it |
| `ValidationError` | 400 / 422 |
| `ServerError`, `SbBoxConnectionError` | 5xx, network / timeout |
| `TemplateBuildError`, `WaitTimeoutError` | raised by the `wait*` helpers |

API keys are redacted from everything an error carries, not only its message (see above).

## Running many sandboxes from one process

Use one client for the whole process (it is safe to share) and size its two budgets for your
concurrency. Short calls (`get`, `setTimeout`, `kill`, …) and long-running calls (`exec`,
`execStream`, `runCode`, file transfer, background-command `wait` / `connect`, `pty` `connect`)
are counted separately, so a burst of long commands cannot make the short calls queue:

```ts
const sbbox = new SbBox({
  limits: { maxConnections: 200 },
  longLimits: { maxConnections: 500 },
  poolTimeout: 15,
})
```

A long-running call holds one slot for as long as the command or stream lasts, so
`longLimits.maxConnections` is the number of commands, streams and transfers that can be in
flight at once. A request that cannot get a slot within `poolTimeout` seconds fails with
`PoolTimeoutError` before anything is sent. A stream gives its slot back when it ends or when you
leave the `for await` loop; a stream you start and then abandon keeps it.

The SDK sends through the runtime's `fetch`, which has no per-client connection pool to size, so
the client keeps these budgets itself. To control the sockets as well (keep-alive, proxy), pass
your own `fetch` / `longFetch`. Pooling is then yours: the SDK sets no budget for a `fetch` you
supply unless you also set `limits` / `longLimits`.

## Large files

```ts
import { createReadStream, statSync } from 'node:fs'

await sandbox.files.write('/data/dataset.tar', createReadStream('dataset.tar'), {
  size: statSync('dataset.tar').size,                               // streamed; length checked
})
await sandbox.files.download('/data/out.parquet', 'out.parquet')    // streamed to disk; all or nothing
for await (const chunk of sandbox.files.readStream('/var/log/app.log')) {
  // …
}
```

`files.download` to a path writes to `<dest>.<random>.part` beside the destination and renames
it when the whole file has arrived; if it fails, the temporary file is removed and a file that
was already there keeps its content. A stream you pass as the destination is written as the
bytes arrive and is yours to discard.

A stream or an iterable of chunks is sent with chunked transfer encoding unless you pass `size`;
pass it when you know it, so the write is checked against what the sandbox stored. A `Blob`
carries its own length. Streamed uploads need a `fetch` that accepts a stream body (Node 18+
does).

## Things worth knowing

- **A frozen sandbox wakes on use.** The first `exec`, file, terminal or port request resumes a
  frozen sandbox by itself (that call takes a few seconds longer); you rarely call `resume()`.
- **`setTimeout(seconds)` sets the lifetime from now**, whether that is later or earlier than
  the current deadline; `0` clears the deadline. To only ever extend, compare with
  `(await sandbox.refresh()).timeoutAt` first.
- **`exec` is never retried.** On `ResultUnknownError`, look at the sandbox before running the
  command again.
- **`requestTimeout` is the request's budget, not the command's.** `exec(cmd, { timeout: 300,
  requestTimeout: 10 })` still asks the sandbox for a 300 s command; the request ends after
  10 s with `ResultUnknownError` while the command may keep running.
- **`connect({ fromSeq: 0 })` is a position** (from the first event); omit `fromSeq` to send
  none.

## License

MIT
