# Changelog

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
