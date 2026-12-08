# genspark-sbbox

Rust SDK for [SB-Box](https://www.genspark.ai/sb-box/intro) — cloud sandboxes for agents and code
execution. A sandbox starts in about a second, keeps its memory when frozen, and exposes
commands, files, a stateful code interpreter and terminals over one API key.

```toml
[dependencies]
genspark-sbbox = "0.4"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quickstart

```rust
use sbbox::{Client, CreateSandboxRequest, ExecOptions};

#[tokio::main]
async fn main() -> sbbox::Result<()> {
    let client = Client::from_env()?;                       // SBBOX_API_KEY=gsk-...

    let mut sb = client.sandboxes()
        .create(&CreateSandboxRequest::base().timeout(600)) // public base image, 10 min
        .await?;

    let out = sb.exec("python3 -c 'print(6*7)'", &ExecOptions::default()).await?;
    println!("{}", out.stdout);                             // 42

    sb.files().write_text("/home/user/notes.md", "# hi\n", None).await?;
    println!("{}", sb.files().read_text("/home/user/notes.md", None).await?);

    sb.freeze(true).await?;                                 // memory + disk kept, no compute billed
    sb.resume(None).await?;                                 // back in about a second
    sb.kill().await?;
    Ok(())
}
```

Get a key from the [SB-Box console](https://www.genspark.ai/sb-box); the full API is described in
the [user guide](https://www.genspark.ai/sb-box/docs).

## What you can do

| Area | Calls |
|---|---|
| Account | `client.regions()`, `client.limits()`, `client.usage(days)` |
| Templates | `client.templates().build(..)`, `.wait_ready(id, ..)`, `.list()`, `.list_page()`, `.shared()`, `.get(id)`, `.delete(id)`, `.grant / .grants / .revoke` |
| Sandboxes | `client.sandboxes().create(..)`, `.list(&states)`, `.list_page(&states)`, `.shared()`, `.get(id)`, `.attach(id)` (a handle without a request), `.kill(id)`, `.freeze(id, wait)`, `.resume(id, timeout)`, `.rollback(id, version, ..)`, `.clone_sandbox(id, version, metadata)`, `.set_timeout(id, secs)`, `.reset(id)`, `.metrics(id, start, end)`, `.metrics_page(id, start, end)`, `.grow_disk(id, gb, apply)`, `.migrate(id, &target)`; the same on a handle (`sb.grow_disk(40, None)`, `sb.migrate(&MigrateTarget::id("tpl-…"))`) |
| Commands | `sb.exec(cmd, &opts)`, `sb.exec_with(cmd, &opts, on_stdout, on_stderr)` (output handed to closures as it arrives, same `CommandResult`), `sb.exec_stream(cmd, &opts)` (a `Stream` of `ExecEvent`), `sb.commands().start(..)` → `input / close / wait / kill / connect / result`; `sb.commands().attach(exec_id, pid)` for a command that is already running |
| Code | `sb.run_code(code, &opts)` — stateful interpreter with `context_id`, rich `results` (text / html / png / …) |
| Files | `sb.files().write / write_text / write_stream / upload / write_many / read / read_text / read_stream / download / list` |
| PTY | `sb.pty().open(..)` → `input / resize / kill / connect`; `sb.pty().attach(exec_id, pid)`; `sb.pty().connect_ws(..)` with the `ws` feature |

`sb.exec` accepts a `&str` (run through `/bin/sh -c`) or an argv slice (`&["ls", "-la"]`).
A non-zero exit code is returned in `CommandResult::exit_code`, not raised; only a timeout
raises `Error::CommandTimeout`. All lifetimes and timeouts are **seconds**.

`sb.port_url(3000)` gives the public URL of a port the sandbox is listening on.

`sb.grow_disk(gb, apply)` grows the disk (grow only; `ResourceUpdate::done()` says whether
anything is still pending). `sb.migrate(&target)` moves the sandbox onto another template and
keeps its disk — a cold boot, like `reset`; `Migration::changed` lists what differed.
`CreateSandboxRequest::template("mine").region("westus2")` names the region a template name
is looked up in.

### Running many sandboxes from one process

Use one client for the whole process (it is cheap to clone and safe to share) and size its
pools for your concurrency. Short calls (`get`, `set_timeout`, `kill`, …) and long-running
calls (`exec`, `exec_with`, `exec_stream`, `run_code`, file transfer, `commands` wait /
connect, `pty` connect) use two separate pools, so a burst of long commands cannot make the
short calls queue:

```rust
use std::time::Duration;
use sbbox::{Client, PoolLimits};

let client = Client::builder()
    .limits(PoolLimits::new(200).max_idle_per_host(50))
    .long_limits(PoolLimits::new(500).max_idle_per_host(50))
    .pool_timeout(Duration::from_secs(15))
    .build()?;
```

A long-running call holds one slot for as long as the command or stream lasts (until the
response body is read, or the stream is finished or dropped), so `long_limits` is the number
of commands, streams and transfers that can be in flight at once. A call that finds no free
slot within `pool_timeout` fails with `Error::PoolTimeout`; nothing was sent.
`.http_client(..)` / `.long_http_client(..)` replace the `reqwest::Client` of each pool with
your own. Pooling is then yours: the SDK sets no bound for a client you supply unless you also
set `.limits(..)` / `.long_limits(..)`.

### Calling the API for your users

A service that keeps sandbox ids in its own store does not need the record to act on one:

```rust
let sb = client.sandboxes().attach("sbx-…")?;              // no request
let out = sb.exec("make test", &ExecOptions::default()).await?;
let cmd = sb.commands().attach("exec-…", None)?;           // a command started earlier
cmd.kill(None).await?;                                      // looks the pid up, then kills
```

An attached handle knows only its id (`state()` is `""`, `port_url(..)` is `None`) until
`refresh()` or a lifecycle call whose answer is the record fills it in; nothing fetches the
record on its own. An unknown or killed sandbox shows as `Error::NotFound` on the first call
that reaches the API.

Per-call options are set on the service or on a handle and apply to the calls made through
that value; set them on a clone to scope them to one call:

```rust
use std::time::Duration;

// A budget for one call (the default is 120 s for lifecycle and start calls, the command's timeout + 30 s
// for exec / exec_stream / run_code). It is never sent to the server.
sb.clone().with_request_timeout(Duration::from_secs(15)).exec("true", &ExecOptions::default()).await?;

// clone_sandbox / reset / migrate wait out a 503 + Retry-After for up to 120 s; ask for the 503 instead.
match sb.clone().with_wait_on_busy(false).reset().await {
    Err(e) if e.status() == Some(503) => println!("busy, retry in {:?}", e.retry_after()),
    other => { other?; }
}

// What the SDK does not model yet: top-level body fields (yours win) and query parameters.
client.sandboxes()
    .with_extra_body(serde_json::json!({"newField": "value"}))
    .with_extra_query([("dryRun", true)])
    .create(&CreateSandboxRequest::base())
    .await?;

// A fractional lifetime, sent as given.
sb.clone().with_lifetime(1.5).set_timeout(0).await?;       // {"timeout":1.5}

// A list with its envelope.
let page = client.sandboxes().list_page(&["running"]).await?;
println!("{} rows, more: {}, raw: {}", page.items.len(), page.has_more, page.raw);
```

`Client::builder().retries(0)` repeats nothing at all — no retry of idempotent calls and no
wait on a busy answer — so every call is exactly one request.

### Streams

A stream ends when its consumer does. `exec_stream`, a command's `connect` / `connect_from` /
`connect_with_seq`, a terminal's `connect` and `files().read_stream` each own their HTTP
response: dropping the stream — leaving the loop early, an error, a cancelled task — releases
its pool slot and closes the connection at once. The same holds for the calls that drive a
stream for you (`exec_with`, `result`, `download`) when their future is dropped.

```rust
use std::time::Duration;
use futures_util::StreamExt;

let cmd = sb.commands().attach("exec-…", None)?
    .with_request_timeout(Duration::from_secs(30));         // a silence bound, not a deadline
let mut events = cmd.connect().await?;
while let Some(event) = events.next().await {
    match event? {                                          // Error::Transport after 30 s without a byte
        sbbox::ExecEvent::Stdout(chunk) => print!("{chunk}"),
        sbbox::ExecEvent::Done => break,
        _ => {}
    }
}
```

`with_request_timeout` on a command or terminal handle bounds the silence of its streams —
the longest gap without a byte, and the wait for the response headers — not their life: a
stream that keeps delivering runs as long as the command does. `result` gives the request for
the exit status that follows its stream the same budget. Without it a stream has no bound of
its own. (A call you never `.await` sends nothing: the request goes out when the future is
polled, and the stream exists once the response headers are in.)

Reading `connect` keeps nothing: each chunk goes to you and nowhere else, so a long-running
command costs no memory beyond the chunk in hand. `cmd.result(on_stdout, on_stderr)` is the
call that collects — it returns the whole stdout / stderr and the exit code, and `cmd.stdout()`
/ `cmd.stderr()` hold the same afterwards (a second `result` replaces it; one that fails
part-way leaves what it had collected).

### Large files

```rust
sb.files().upload("/data/dataset.tar", "dataset.tar", None).await?;       // streamed; length checked
sb.files().download("/data/out.parquet", "out.parquet", None).await?;     // streamed to disk; complete or absent

let mut chunks = sb.files().read_stream("/var/log/app.log", None).await?; // Stream of Bytes
while let Some(chunk) = chunks.next().await {
    let chunk = chunk?;
}
```

`write_stream(path, body, size, user)` takes anything that converts into a `reqwest::Body` — a
`tokio::fs::File`, or a stream of chunks through `reqwest::Body::wrap_stream`. It is sent with
chunked transfer encoding unless you pass `size`; pass it when you know it, so the write is
checked against what the sandbox stored (`Error::IncompleteWrite`).
`write_many(files, user, concurrency)` writes several files at once (4 at a time by default).
`download` writes to a temporary file beside the destination and renames it when the whole
file has arrived: a failed download leaves no file behind and does not touch one that was
already there.

### Things worth knowing

- **A frozen sandbox wakes on use.** The first `exec`, file, terminal or port request resumes
  a frozen sandbox by itself (that call takes a few seconds longer); you rarely call `resume`.
- **`set_timeout(seconds)` sets the lifetime from now**, whether that is later or earlier than
  the current deadline; `0` clears the deadline. To only ever extend, compare with
  `sb.refresh().await?.timeout_at` first.
- **`exec` is never retried.** On `Error::ResultUnknown`, look at the sandbox before running
  the command again.

## Keyless access from CI (OIDC)

No key in your pipeline: make a trust rule for the job's identity in the API keys settings
(where keyless access is enabled for your account), then let the job exchange its own OIDC
token for a short-lived key.

```yaml
# .github/workflows/ci.yml
jobs:
  test:
    runs-on: ubuntu-latest
    permissions:
      id-token: write   # lets the job ask GitHub for its OIDC token
      contents: read
    steps:
      - uses: actions/checkout@v4
      - run: cargo run --release
```

```rust
use sbbox::{Client, CreateSandboxRequest, ExecOptions, OidcToken};

const AUDIENCE: &str = "gsk/tr-…"; // shown on the trust rule

#[tokio::main]
async fn main() -> sbbox::Result<()> {
    // GitHub Actions job with `permissions: id-token: write`
    let client = Client::from_oidc(OidcToken::github_actions(AUDIENCE))?;
    let sb = client.sandboxes().create(&CreateSandboxRequest::base()).await?;
    println!("{}", sb.exec("echo hello", &ExecOptions::default()).await?.stdout);
    sb.kill().await?;
    Ok(())
}
```

Nothing is sent when the client is built: the token is exchanged on the first request, the key
is renewed shortly before it expires, and it is replaced once when a request is answered `401`.
Give the client a source that can return a fresh token each time it renews; a fixed token
(`Client::from_oidc("eyJ…")`, `OidcToken::fixed(..)`) works for one short job. Any OIDC token
works the same way:

```rust
// GitLab `id_tokens`, or any token your platform hands you through an async call
let source = OidcToken::provider(|| async { fetch_token().await });
// a Kubernetes projected service-account token, read from its file each time
let source = OidcToken::provider_sync(|| Ok(std::fs::read_to_string("/var/run/secrets/tokens/sbbox")?));

let client = Client::builder().oidc_token(source).timeout(Duration::from_secs(30)).build()?;
```

The rule's subjects must equal the token's `sub` exactly. A refused token is
`Error::Authentication`; a key that expired and cannot be renewed (a fixed token) is
`Error::Oidc`, as is a token that could not be obtained. `sbbox::github_actions_token(audience)`
returns the job's token by itself, and `sbbox::exchange_oidc_token(token, base_url)` does a
single exchange (`ExchangedKey { api_key, key_id, expires_in, scopes, rule, raw }`). Neither
the token nor the key appears in error messages or `Debug` output. The `blocking` client
(`blocking::Client::from_oidc(..)`) and the WebSocket PTY work the same way. A streamed file
write (`write_stream`, `upload`) that is answered `401` is not sent a second time — its body is
gone — but the key is renewed, so repeating the call works.

## Errors

Everything returns `sbbox::Result<T>`; `sbbox::Error` has one variant per API condition:

| Variant | When |
|---|---|
| `Authentication` | 401 — missing / invalid key |
| `InsufficientCredits { balance }` | 402 — add credits |
| `PlanRequired { plan, upgrade }` | 403 — the feature needs a higher plan |
| `Forbidden` | 403 — permission denied |
| `NotFound`, `RegionRetired { region }` | 404 — unknown or killed sandbox / template |
| `CommandTimeout { killed }` | 408 — `exec` exceeded its timeout |
| `Limit { info }` (`LimitInfo { code, plan, limit, current, requested }`) | 409 — concurrency / spec / build limit |
| `InterpreterUnavailable`, `InterpreterStartFailed` | `run_code` on a template without the interpreter |
| `Conflict` | 409 — operation conflicts with the sandbox's state |
| `DiskLost` | 410 — the disk is gone; branch on `recovery`: after `resume` it is `["reset","recreate"]` (never frozen); after `reset` it is `["resume","rollback","recreate"]` (`rollback(0)` restores the newest save point); otherwise create a new sandbox |
| `MemoryExpired { recovery }` | 428 — snapshot expired; `reset` boots from disk |
| `Validation { errors }` | 400 / 422 |
| `Server`, `ClientDisconnected`, `Transport` | 5xx / 499 / network |
| `Api` | the general API error: an answer that is neither a result nor one of the above — a `4xx` with no variant of its own (`405`, `418`, `429`; `e.retry_after()` when the server sent `Retry-After`) or a `3xx` (redirects are not followed; `Location` is in `body().headers`) |
| `ResultUnknown` | the connection broke after an `exec` / `exec_stream` / `exec_with` / `run_code` request was sent: the command may have run. Counts as a transport error (`e.is_transport()`); these calls are never retried for you |
| `PoolTimeout` | no free slot in the pool within `pool_timeout`; nothing was sent. Counts as a transport error (`e.is_transport()`) |
| `IncompleteWrite { path, expected, written }` | a file write stored a different number of bytes than were sent |
| `Command { message, stage }` | `exec_with`: the command stream reported a failure other than a timeout |
| `Io` | `files().upload` / `download`: the local file could not be read or written |
| `Oidc` | keyless access: the OIDC token could not be obtained, or the key it bought expired and cannot be renewed |
| `TemplateBuild`, `WaitTimeout`, `Config` | client-side |

Every API variant carries an `ApiErrorBody`: `status`, `code`, `message`, the parsed `detail`,
`retry_after`, `request_id`, and the answer itself — `headers` (a `HeaderMap`; lookups ignore
case) and `body` (the response text, JSON or not). `e.status()`, `e.code()`,
`e.headers()`, `e.is_not_found()` are shortcuts; `e.body()` is `None` for an error that was not
made from a response (transport failures, client-side checks). Redaction covers
everything an error exposes: `Display`, `Debug` (`{:?}`), `message`, `code`, every string value
in `detail`, `body` and the header values went through it when the error was built, so an
error can be logged as is. An API key (a `gsk-…` token) reads `gsk-REDACTED`; any other
credential the request itself carried — an API key that is not of that form, the OIDC token of
a keyless exchange — reads `[redacted]` (looked for only when it is 8 characters or longer).
Nothing else is changed: an answer that echoes no credential is carried byte for byte.
Idempotent calls retry automatically on connection errors and 502/503/504 (3 attempts,
jittered backoff); `create`, `exec`, `run_code` and writes are never retried, and neither is a
`3xx`.

## Configuration

| Setting | Builder | Environment | Default |
|---|---|---|---|
| API key | `.api_key(..)` | `SBBOX_API_KEY`, then `GSK_API_KEY` | required |
| Keyless (OIDC) | `.oidc_token(source)`, `Client::from_oidc(source)` | — | instead of an API key: the token is exchanged for a short-lived key |
| Base URL | `.base_url(..)` | `SBBOX_BASE_URL` | `https://www.genspark.ai/api/sb-box/v1` |
| Timeout | `.timeout(Duration)` | — | 60 s per request |
| Retries | `.retries(n)` | — | 3; `0` repeats nothing, the wait on `503` + `Retry-After` included |
| Connect timeout | `.connect_timeout(Duration)` | — | 10 s on the clients the SDK builds; no per-call budget raises it |
| User agent | `.user_agent_suffix(..)` | — | `sbbox-rust-sdk/<version>` |
| HTTP client | `.http_client(reqwest::Client)`, `.long_http_client(reqwest::Client)` | — | default rustls clients, one per pool, that follow no redirect (a client you supply keeps its own connect timeout and redirect policy) |
| Extra headers | `.default_header(name, value)`, `.default_headers(..)` | — | added to every request (not `X-Api-Key` / `User-Agent`) |
| Request hook | `.request_hook(\|req\| ..)` | — | runs on every request before it is sent, e.g. to refresh a credential |
| Connection pools | `.limits(PoolLimits)`, `.long_limits(PoolLimits)` | — | 100 concurrent short calls, 200 long-running ones; 20 idle connections each |
| Pool wait | `.pool_timeout(Duration)` | — | 15 s to get a free slot, then `Error::PoolTimeout` |
| Per-call budget | `.with_request_timeout(Duration)` on `client.sandboxes()`, a handle, `client.templates()` | — | 120 s for `create`, `freeze`, `resume`, `rollback`, `clone_sandbox`, `reset`, `migrate`, `grow_disk`, `commands().start`, `pty().open`, `templates().build`; the command's timeout + 30 s for `exec`, `exec_stream`, `exec_with`, `run_code` |
| Silence bound | `.with_request_timeout(Duration)` on a command or PTY handle | — | none; the longest a `connect` / `result` stream may go without a byte |
| Per-call options | `.with_wait_on_busy(bool)`, `.with_extra_body(json)`, `.with_extra_query(pairs)`, `.with_lifetime(f64)` | — | see "Calling the API for your users" |

## Features

- `blocking` — `sbbox::blocking::Client` / `Sandbox`, a synchronous wrapper for scripts and tests
  (`exec_with`, `grow_disk`, `migrate`, `upload_file`, `download_file`, `read_file_stream`,
  `write_files`, `attach_sandbox`, the `*_page` lists and the `with_*` per-call options
  included; background commands and `write_stream` through `as_async()`).
- `ws` — `sb.pty().connect_ws(..)`: an interactive terminal over WebSocket (`tokio-tungstenite`).

## Examples

```sh
SBBOX_API_KEY=gsk-... cargo run --example quickstart
SBBOX_API_KEY=gsk-... cargo run --example smoke        # create → exec → files → run_code → freeze → resume → kill
```

## License

MIT
