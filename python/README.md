# SB-Box Python SDK

Python SDK for [Genspark SB-Box](https://www.genspark.ai/sb-box/intro) ([documentation](https://www.genspark.ai/sb-box/docs)).

Cloud sandboxes for AI agents — create an isolated Linux machine in about a second, run commands and
code in it, read and write files, freeze it when idle and resume it later with memory intact.

```bash
pip install genspark-sbbox
```

Python 3.9+. The only dependency is `httpx`. Sync (`sbbox.Client`) and async (`sbbox.AsyncClient`)
clients expose the same surface.

## Quickstart

```python
import sbbox

client = sbbox.Client()  # reads SBBOX_API_KEY (or GSK_API_KEY)

with client.sandboxes.create() as sb:  # public "base" image; killed on exit
    print(sb.exec("python3 --version").stdout)

    sb.files.write("/home/user/hello.py", "print('hi from the sandbox')")
    print(sb.exec(["python3", "/home/user/hello.py"]).stdout)

    result = sb.run_code("import math; math.pi * 2")  # stateful interpreter (base image)
    print(result.text)  # "6.283185307179586"

    print(sb.port_url(8000))  # public URL for a service listening on :8000
```

Keep a machine around between sessions:

```python
sb = client.sandboxes.create("base", timeout=0)  # no deadline; the idle timer still applies
sb.exec("git clone https://github.com/you/project /home/user/project")
sb.freeze()  # memory + disk kept, no compute billed
...
sb = client.sandboxes.get("sbx-…")  # later, anywhere
sb.resume()  # ~1 s, processes still there
sb.exec("cd /home/user/project && make test")
sb.kill()
```

Get an API key from the Genspark console and keep it in `SBBOX_API_KEY`. Full guide:
<https://www.genspark.ai/sb-box/docs>.

## What you can do

| | |
|---|---|
| **Sandboxes** | `client.sandboxes.create(template="base", timeout=None, on_timeout="freeze"\|"kill", metadata=…, env_vars=…, network=…, region=…)`, `.list(state=…)` (a list with `.has_more` and `.raw`), `.get(id)`, `.ref(id)` (a handle without a request), `.shared()` |
| **Lifecycle** | `sb.freeze(wait=True)`, `sb.resume()`, `sb.rollback(version=0)`, `sb.clone()`, `sb.reset()`, `sb.set_timeout(seconds)`, `sb.kill()`, `sb.refresh()`, `sb.metrics()`; `sb.grow_disk(disk_size_gb)` → `ResourceUpdate(applied, pending)`; `sb.migrate(template_id)` → `Migration(changed)` (keeps the disk, cold boot) |
| **Commands** | `sb.exec(cmd, cwd=…, env=…, user=…, timeout=60)` → `CommandResult(stdout, stderr, exit_code)`; `sb.exec_stream(cmd)` yields `ExecEvent`s; `sb.commands.start(cmd)` → background handle with `.input() .close() .wait() .kill() .connect()`; `sb.exec(cmd, on_stdout=…, on_stderr=…)` streams the output to callbacks and still returns the full result; `sb.commands.start(cmd).result()` follows a background command to its end |
| **Code** | `sb.run_code(code, language="python", context_id=…)` → `CodeResult(stdout, stderr, error, results)`; `result.text` is the main result |
| **Files** | `sb.files.write(path, bytes\|str\|open file\|iterator of chunks, size=…)`, `.write_many({path: data})`, `.read(path)` → bytes, `.read_text(path)`, `.read_stream(path)` → chunks, `.download(path, dest)`, `.list(path)` |
| **PTY** | `sb.pty.open(rows=24, cols=80)` → `.input() .resize() .kill() .connect()` (yields `PtyEvent`s) |
| **Templates** | `client.templates.build(image=… \| dockerfile=…, cpu_count=1, memory_mb=2048, disk_size_gb=20)` then `client.templates.wait_ready(id)`; `.list() .shared() .get() .delete()` |
| **Sharing** | `sb.grant(user_id, perm="read"\|"write")`, `.grants()`, `.revoke(user_id)` — same on templates |
| **Account** | `client.regions()`, `client.limits()`, `client.usage(days=30)` |

A `str` command runs through `/bin/sh -c`; a `list` is executed as-is. All timeouts are **seconds**.
A non-zero exit code is returned in `CommandResult.exit_code`, not raised.

Streaming output:

```python
for ev in sb.exec_stream("for i in 1 2 3; do echo $i; sleep 1; done"):
    if ev.kind == "stdout":
        print(ev.data, end="")
    elif ev.kind == "exit":
        print("exit", ev.exit_code)
```

Every streamed answer — `sb.exec_stream(…)`, `cmd.connect()`, `pty.connect()`,
`sb.files.read_stream(…)` — is a `Stream` (`AsyncStream` in the async client): an iterator that
owns one HTTP response. Read to its end, it closes itself. **When you may stop before the end,
use it in a `with` block** (or call `close()`): the connection is released as the block is left,
whatever the reason — `break`, `return`, an exception.

```python
with sb.exec_stream("tail -f /var/log/app.log") as events:
    for ev in events:
        if ev.kind == "stdout" and "ready" in ev.data:
            break  # the response is closed here; the command keeps running
```

```python
async with sb.exec_stream("tail -f /var/log/app.log") as events:  # or contextlib.aclosing(...)
    async for ev in events:
        if "ready" in ev.data:
            break
```

What is guaranteed, by form:

| | sync | async |
|---|---|---|
| the stream ends, fails or times out | closed before the loop is left / the error reaches you | the same |
| the task is cancelled while waiting for the next item | — | closed before the cancellation reaches you |
| `with` / `async with`, `close()` / `await aclose()` | closed at that point, whatever the reason | the same |
| a bare loop left by `break`, `return` or an exception in its body | closed when the stream object is released: on CPython as the loop is left if nothing else refers to it (an exception keeps it for as long as its traceback) | closed by the event loop soon after the object is released — on its next turn, not before your code goes on |
| `exec(on_stdout=…)`, `cmd.result(…)`, `files.download(…)` | the SDK owns the loop: closed before the call returns or raises, a callback that raises included | the same, a cancellation included |

Closing twice is harmless, a closed stream yields nothing more, and a stream that was never read
sends no request.

`cmd.connect(request_timeout=30)`, `cmd.result(request_timeout=30)` and
`pty.connect(request_timeout=30)` bound the **silence** of a command's or a terminal's stream:
the longest it may go without a byte (the wait for the answer to begin included), not how long it
runs. When it is exceeded the stream raises `TransportError` and is closed. Without it these
streams have no bound of their own.

Iterating `cmd.connect()` hands you each chunk and keeps nothing; `cmd.result()` is the call that
collects — it returns the whole stdout / stderr and leaves them on `cmd.stdout` / `cmd.stderr`.

Async:

```python
async with sbbox.AsyncClient() as client:
    sb = await client.sandboxes.create()
    print((await sb.exec("uname -a")).stdout)
    await sb.kill()
```

## Working by id, from a service

A service that calls the API on behalf of its users usually holds a sandbox id, not a `Sandbox`.
`client.sandboxes.ref(id)` gives the same handle `get(id)` does without asking the API for the
record first, so each operation is one request:

```python
sb = client.sandboxes.ref("sbx-…")  # no request
sb.exec("make test", timeout=300, request_timeout=320)  # POST …/exec, nothing else
sb.files.write("/home/user/in.json", payload)

cmd = sb.commands.ref(exec_id)  # a command started earlier, by its exec id — no request
cmd.input("yes\n")
with cmd.connect(from_seq=last_seq, request_timeout=60) as events:  # from_seq=0: from the first event
    for ev in events:  # request_timeout: give up after 60 s without a byte
        ...
term = sb.pty.ref(exec_id)  # likewise: input / resize / kill / connect
```

A `ref` handle has its `id` and nothing else: `state`, `template_id`, `region`, … are `None`
(`versions`, `metadata`, `raw` empty; `port_url()` raises `ValueError`) until `sb.refresh()` or a
lifecycle call that answers the record (`resume`, `freeze`, `reset`, …) fills them in. The id is
not checked: an unknown or killed sandbox raises `NotFoundError` on first use. `commands.ref(…)`
needs the pid only to `kill()`: pass `pid=` if you kept it, otherwise `kill()` looks it up.

The by-id forms take the same options as the handle methods:

```python
client.sandboxes.resume(sbx_id, timeout=1800, request_timeout=30)
client.sandboxes.reset(sbx_id, wait_on_busy=False)  # a 503 comes back at once (ServerError.retry_after)
client.sandboxes.clone(sbx_id, extra_body={"someNewField": 1}, extra_query={"dryRun": True})
```

- **`request_timeout=`** — how long the request may take — on `create`, `freeze`, `resume`,
  `rollback`, `clone`, `reset`, `migrate`, `grow_disk`, `exec`, `exec_stream`, `run_code`,
  `commands.start`, `pty.open` and `templates.build`. Default: 120 s, and for `exec` /
  `exec_stream` / `run_code` the command's `timeout` + 30 s. It never changes how long
  connecting may take: that is `Client(connect_timeout=10)`.
- **`wait_on_busy=False`** on `reset` / `clone` / `migrate` turns off the wait on `503` +
  `Retry-After`. `Client(retries=0)` turns off every automatic repetition, that wait included:
  each call is exactly one request, and the retry policy is yours.
- **`extra_body=` / `extra_query=`** send fields the API accepts and the SDK has no parameter for
  yet, on the calls above plus `set_timeout` and `grant` (`extra_query=` also on the two `list()`
  calls). Top-level keys are merged into the JSON body; where a key is also set by the SDK,
  yours wins.
- **Lifetimes are sent as you give them**: `set_timeout(1.5)` and `resume(timeout=90.5)` send
  `1.5` and `90.5`; `300` goes out as `300` and `300.0` as `300.0`.
- **Lists keep the answer's envelope**: `client.sandboxes.list()` and `client.templates.list()`
  return a `ListResult` — a `list` in every respect — with `.has_more` and `.raw`;
  `sb.metrics()` has `.raw`.

## Keyless access from CI (OIDC)

No key in your pipeline: make a trust rule for the job's identity in the API keys settings
(where keyless access is enabled for your account), then let the job exchange its own OIDC
token for a short-lived key.

```python
import sbbox

AUDIENCE = "gsk/tr-…"  # shown on the trust rule

# GitHub Actions job with `permissions: id-token: write`
client = sbbox.Client.from_oidc(lambda: sbbox.github_actions_token(AUDIENCE))
with client.sandboxes.create() as sb:
    print(sb.exec("echo hello").stdout)
```

Pass a callable so the client can get a fresh token whenever it renews the key; a plain token
string works for one short job. Any OIDC token works the same way (GitLab `id_tokens`, a
Kubernetes projected service-account token read from its file). The rule's subjects must equal
the token's `sub` exactly. A refused token raises `AuthenticationError`; a key that expired and
cannot be renewed raises `OidcError`.

## Errors

Every error derives from `sbbox.SbBoxError` and carries `status`, `code`, `message`, `detail`
(the parsed response body), `retry_after` and `request_id`. An error raised for an HTTP response
also carries the response itself — `headers` (lookups ignore case) and `body` (the raw text) —
so you can map it onto your own errors without the response at hand:

```python
try:
    client.sandboxes.reset(sbx_id, wait_on_busy=False)
except sbbox.SbBoxError as e:
    e.status, e.headers.get("Retry-After"), e.body  # 503, "5", '{"detail": "…"}'
```

Everything an error exposes is redacted: an API key that the response echoes is replaced by
`gsk-REDACTED` in `str(e)`, `e.message`, `e.code`, `e.detail` (every string inside it), `e.body`,
the header values and `repr(e)`, and so is the credential the request itself carried (your key,
or the OIDC token of a keyless exchange); a response that echoes no credential is carried byte
for byte.

| Exception | When |
|---|---|
| `AuthenticationError` (401) | missing or invalid key |
| `PlanRequiredError` (403) | your plan does not include SB-Box — see `.plan`, `.upgrade` |
| `InsufficientCreditsError` (402) | out of credits — `.balance` |
| `LimitError` (409) | concurrency / spec / build limit — `.limit`, `.current`, `.requested` |
| `NotFoundError` (404) | unknown or killed sandbox / template; `RegionRetiredError` subclass |
| `CommandTimeoutError` (408) | `exec` exceeded its timeout (`.killed`) |
| `MemoryExpiredError` (428) | the frozen memory image expired — call `sb.reset()` |
| `DiskLostError` (410) | the disk is gone — branch on `.recovery`: after `resume` it is `["reset","recreate"]` (never frozen); after `reset` it is `["resume","rollback","recreate"]` (`sb.rollback(0)` restores the newest save point); otherwise create a new sandbox |
| `InterpreterUnavailableError` / `InterpreterStartFailedError` | `run_code` on an image without the interpreter |
| `ResultUnknownError` | the connection broke after an `exec` / `run_code` request was sent: the command may have run. A `TransportError` subclass; these calls are never retried for you |
| `PoolTimeoutError` | no free connection within `pool_timeout`; nothing was sent. A `TransportError` subclass |
| `IncompleteWriteError` | `files.write` stored a different number of bytes than were sent (`.expected`, `.written`) |
| `ValidationError` (400/422), `ConflictError` (409), `ServerError` (5xx), `TransportError` | the usual |
| `SbBoxError` itself | any other 4xx, and a `3xx`: redirects are not followed and are not a result (`.headers["location"]`) |
| `TemplateBuildError`, `WaitTimeout` | raised by the client-side waits |

API keys are redacted from every error message.

## Configuration

| Setting | Argument | Environment | Default |
|---|---|---|---|
| API key | `Client(api_key=…)` | `SBBOX_API_KEY`, then `GSK_API_KEY` | required |
| Base URL | `Client(base_url=…)` | `SBBOX_BASE_URL` | `https://www.genspark.ai/api/sb-box/v1` |
| Request timeout | `Client(timeout=60)` | — | 60 s (`exec`/`run_code` use their own timeout + 30 s) |
| Retries | `Client(retries=3)` | — | reads and idempotent lifecycle calls retry on 502/503/504 and connection errors; `create`, `exec`, `run_code`, file writes never retry. `retries=0`: nothing is repeated, the `503` wait of `reset` / `clone` / `migrate` included |
| Connect timeout | `Client(connect_timeout=10)` | — | 10 s to connect, on every call; a call's budget never widens it |
| Extra headers | `Client(default_headers={…})` | — | added to every request (not `X-Api-Key` / `User-Agent`) |
| Auth hook | `Client(auth=httpx.Auth)` | — | runs on every request, e.g. to refresh a credential |
| Connection pools | `Client(limits=…, long_limits=…)` (`httpx.Limits`) | — | 100 connections for short calls, 200 for long-running ones |
| Pool wait | `Client(pool_timeout=15)` | — | 15 s to get a free connection, then `PoolTimeoutError` |
| Per-call budget | `request_timeout=…` on `create / freeze / resume / rollback / clone / reset / migrate / grow_disk / commands.start / pty.open / templates.build` and on `exec / exec_stream / run_code` | — | 120 s; `exec` / `run_code`: their `timeout` + 30 s |

### Running many sandboxes from one process

Use one client for the whole process (it is safe to share) and size its pools for your
concurrency. Short calls (`get`, `set_timeout`, `kill`, …) and long-running calls (`exec`,
`exec_stream`, `run_code`, file transfer, `commands.*.wait/connect`, `pty.connect`) use two
separate pools, so a burst of long commands cannot make the short calls queue:

```python
import httpx, sbbox

client = sbbox.AsyncClient(
    limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
    long_limits=httpx.Limits(max_connections=500, max_keepalive_connections=50),
    pool_timeout=15,
)
```

A long-running call holds one connection for as long as the command or stream lasts, so
`long_limits.max_connections` is the number of commands, streams and transfers that can be in
flight at once. `transport=` / `long_transport=` replace the pools with your own.

### Large files

```python
with open("dataset.tar", "rb") as f:
    sb.files.write("/data/dataset.tar", f)  # streamed; length checked
sb.files.download("/data/out.parquet", "out.parquet")  # streamed to disk; no file is left if it fails
for chunk in sb.files.read_stream("/var/log/app.log"):
    ...
```

An iterator of chunks is sent with chunked transfer encoding unless you pass `size=`; pass it
when you know it, so the write is checked against what the sandbox stored.

### Things worth knowing

- **A frozen sandbox wakes on use.** The first `exec`, file, terminal or port request resumes a
  frozen sandbox by itself (that call takes a few seconds longer); you rarely call `resume`.
- **`set_timeout(seconds)` sets the lifetime from now**, whether that is later or earlier than
  the current deadline; `0` clears the deadline. To only ever extend, compare with
  `sb.refresh().timeout_at` first.
- **`exec` is never retried.** On `ResultUnknownError`, look at the sandbox before running the
  command again.
- **`download` is all or nothing.** The bytes go to a temporary file beside the destination
  (`<dest>.<random>.part`), renamed onto it when the whole file has arrived; a failure removes
  it and leaves what was at the destination untouched.
- **A command stream that does not exist is an error.** `cmd.connect()` raises `NotFoundError`
  for an unknown exec id (or a killed sandbox) rather than yielding nothing.
- **Type hints ship with the package** (`py.typed`).

## Tests

`pytest` runs the offline suite (`tests/`, no network). The end-to-end suite in
[`e2e/`](e2e/README.md) runs every endpoint against a real account: `pytest e2e`.

## License

MIT
