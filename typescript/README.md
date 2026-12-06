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

Reconnect to an existing sandbox with `await sbbox.sandboxes.get(id)`.

## Configuration

| Option | Env var | Default |
|---|---|---|
| `apiKey` | `SBBOX_API_KEY` (or `GSK_API_KEY`) | — (required, unless the client is made with `SbBox.fromOidc`) |
| `baseUrl` | `SBBOX_BASE_URL` | `https://www.genspark.ai/api/sb-box/v1` |
| `timeout` | | 60 s per request |
| `retries` | | 3 retries (after the first attempt) for reads and idempotent lifecycle calls on 502/503/504 and connection errors; `0` disables. `create`, `exec`, `runCode`, file writes never retry |
| `defaultHeaders` | | added to every request (not `X-Api-Key` / `User-Agent`) |
| `onRequest` | | `(req: { method, url, headers }) => void \| Promise<void>` — runs before every request (and every retry), e.g. to sign it or refresh a credential |
| `limits`, `longLimits` | | `{ maxConnections }`: 100 short calls and 200 long-running calls in flight at once |
| `poolTimeout` | | 15 s to get a free slot, then `PoolTimeoutError`; `null` waits without limit |
| `fetch`, `longFetch` | | your own `fetch` (proxy, custom agent); `longFetch` carries the long-running calls and defaults to `fetch` |
| `requestTimeout` (per call) | | `create / resume / rollback / clone / reset / migrate ({ requestTimeout })`: 120 s |

Create a key in the Genspark console. All lifetimes in this SDK are **seconds**.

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
- `sbbox.sandboxes` — `create({ template, timeout, onTimeout, metadata, envVars, network, region })`, `list(state)`, `shared()`, `get()`, plus id-based `kill/freeze/resume/rollback/clone/setTimeout/reset/growDisk/migrate/metrics`
- `Sandbox` handle
  - `exec(command, { cwd, envVars, user, timeout })` → `{ stdout, stderr, exitCode }` (non-zero exit is **not** an error)
  - `exec(command, { onStdout, onStderr })` streams the output to callbacks (sync or async) and still returns the full result
  - `execStream(command)` → `for await (const ev of …)` with `stdout` / `stderr` / `exit` / `error` events
  - `runCode(code, { language, contextId, timeout, images })` → rich results (text, html, png, …)
  - `commands.start()` → background process with `input()`, `connect()`, `wait()`, `kill()`; `result({ onStdout, onStderr })` follows it to its end → `{ stdout, stderr, exitCode }`
  - `files.write(path, bytes | string | Blob | ReadableStream | Readable | iterable of chunks, { size })`, `files.writeMany({ path: data })`, `files.read(path)`, `files.readText(path)`, `files.readStream(path)` → chunks, `files.download(path, dest)`, `files.list(path)`
  - `pty.open()` (SSE output) and `pty.connectWs()` (WebSocket; needs Node 22+ or `npm i ws`)
  - `freeze({ wait })`, `resume()`, `rollback({ version })`, `clone()`, `reset()`, `setTimeout(seconds)`, `metrics()`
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

Building your own template:

```ts
const { templateId } = await sbbox.templates.build({ name: 'py312', image: 'python:3.12', cpuCount: 2, memoryMB: 4096 })
const tpl = await sbbox.templates.waitReady(templateId)          // throws TemplateBuildError on failure
const sb = await sbbox.sandboxes.create({ templateId: tpl.id })
```

## Errors

Every failure is an `SbBoxError` with `status`, `code`, `message`, `detail` (raw body) and
`retryAfter`. Catch the subclass you care about:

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

API keys are redacted from every error message.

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
await sandbox.files.download('/data/out.parquet', 'out.parquet')    // streamed to disk
for await (const chunk of sandbox.files.readStream('/var/log/app.log')) {
  // …
}
```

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

## License

MIT
