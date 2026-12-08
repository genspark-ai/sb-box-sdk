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
| **Sandboxes** | `client.sandboxes.create(template="base", timeout=None, on_timeout="freeze"\|"kill", metadata=…, env_vars=…, network=…, region=…)`, `.list(state=…)`, `.get(id)`, `.shared()` |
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

Async:

```python
async with sbbox.AsyncClient() as client:
    sb = await client.sandboxes.create()
    print((await sb.exec("uname -a")).stdout)
    await sb.kill()
```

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
(the raw response body), `retry_after` and `request_id`.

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
| `TemplateBuildError`, `WaitTimeout` | raised by the client-side waits |

API keys are redacted from every error message.

## Configuration

| Setting | Argument | Environment | Default |
|---|---|---|---|
| API key | `Client(api_key=…)` | `SBBOX_API_KEY`, then `GSK_API_KEY` | required |
| Base URL | `Client(base_url=…)` | `SBBOX_BASE_URL` | `https://www.genspark.ai/api/sb-box/v1` |
| Request timeout | `Client(timeout=60)` | — | 60 s (`exec`/`run_code` use their own timeout + 30 s) |
| Retries | `Client(retries=3)` | — | reads and idempotent lifecycle calls retry on 502/503/504 and connection errors; `create`, `exec`, `run_code`, file writes never retry |
| Extra headers | `Client(default_headers={…})` | — | added to every request (not `X-Api-Key` / `User-Agent`) |
| Auth hook | `Client(auth=httpx.Auth)` | — | runs on every request, e.g. to refresh a credential |
| Connection pools | `Client(limits=…, long_limits=…)` (`httpx.Limits`) | — | 100 connections for short calls, 200 for long-running ones |
| Pool wait | `Client(pool_timeout=15)` | — | 15 s to get a free connection, then `PoolTimeoutError` |
| Per-call budget | `create / resume / rollback / clone / reset / migrate (request_timeout=…)` | — | 120 s |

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
sb.files.download("/data/out.parquet", "out.parquet")  # streamed to disk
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

## Tests

`pytest` runs the offline suite (`tests/`, no network). The end-to-end suite in
[`e2e/`](e2e/README.md) runs every endpoint against a real account: `pytest e2e`.

## License

MIT
