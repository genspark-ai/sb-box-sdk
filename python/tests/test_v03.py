"""0.3: handles by id, budgets on every call, pass-through fields, errors that carry the answer, fixes."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Dict, Iterator, List

import httpx
import pytest
from conftest import TPL, MockAPI, _json

import sbbox
from sbbox._client import DEFAULT_CONNECT_TIMEOUT

BASE = "https://api.test/api/sb-box/v1"
SB = "/sandboxes/sbx-abc123"


@pytest.fixture(autouse=True)
def _no_real_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: List[float] = []
    monkeypatch.setattr("sbbox._client.time.sleep", slept.append)

    async def nosleep(s: float) -> None:
        slept.append(s)

    monkeypatch.setattr("sbbox._client.asyncio.sleep", nosleep)


def _client(api: MockAPI, **kw: Any) -> sbbox.Client:
    return sbbox.Client("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(api.handler), **kw)


def _aclient(api: MockAPI, **kw: Any) -> sbbox.AsyncClient:
    async def h(req: httpx.Request) -> httpx.Response:
        await req.aread()
        return api.handler(req)

    return sbbox.AsyncClient("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(h), **kw)


def _timeouts(req: httpx.Request) -> Dict[str, Any]:
    return dict(req.extensions["timeout"])


def _wire(api: MockAPI) -> List[str]:
    """Every request so far as ``METHOD path``, without the API prefix."""
    return [f"{r.method} {r.url.path.replace('/api/sb-box/v1', '')}" for r in api.requests]


def _query(req: httpx.Request) -> Dict[str, str]:
    return dict(req.url.params)


# ---------- 1. handles by id, no request ----------


def test_ref_makes_no_request_and_has_only_the_id(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    assert api.requests == []
    assert isinstance(sb, sbbox.Sandbox) and type(sb) is type(client.sandboxes.get("sbx-abc123"))
    api.requests.clear()
    assert sb.id == "sbx-abc123"
    assert sb.state is None and sb.template_id is None and sb.region is None and sb.created_at is None
    assert sb.versions == [] and sb.metadata == {} and sb.raw == {}
    with pytest.raises(ValueError, match="portUrl"):
        sb.port_url(80)
    assert api.requests == []


@pytest.mark.parametrize("bad", ["", "  ", None])
def test_ref_needs_an_id(client: sbbox.Client, bad: Any) -> None:
    with pytest.raises(ValueError, match="sandbox_id"):
        client.sandboxes.ref(bad)


def test_ref_handle_runs_the_whole_surface_without_a_get(
    api: MockAPI, client: sbbox.Client, tmp_path: Path
) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    assert sb.exec("echo hi").stdout == "/bin/sh -c echo hi"
    assert [e.kind for e in sb.exec_stream("x")] == ["execId", "stdout", "stderr", "exit"]
    assert sb.exec("x", on_stdout=lambda _d: None).exit_code == 3
    assert sb.run_code("1+1").text == "2"
    assert sb.files.write("/f", b"abc") == 3
    assert sb.files.read("/f") == b"abc" and sb.files.read_text("/f") == "abc"
    assert b"".join(sb.files.read_stream("/f")) == b"abc"
    assert sb.files.download("/f", tmp_path / "f") == 3
    assert sb.files.write_many({"/g": "1"}) == [1]
    assert sb.files.list("/")[0].name == "a.txt"
    assert sb.commands.start("cat").exec_id == "bg1"
    assert sb.commands.list()[0].pid == 42
    sb.commands.kill(42)
    sb.commands.send_stdin(42, "x")
    assert sb.pty.open().exec_id == "pty1"
    sb.set_timeout(60)
    assert sb.metrics()[0].cpu_used_pct == 2.5
    sb.grant("bob")
    sb.grants()
    sb.revoke("bob")
    sb.kill()
    assert f"GET {SB}" not in _wire(api), "a ref handle must not fetch the record"
    assert _wire(api)[0] == f"POST {SB}/exec"


def test_ref_handle_fills_in_from_refresh_and_lifecycle_answers(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    assert sb.resume() is sb and sb.state == "running" and sb.template_id == "tpl-base"
    assert _wire(api) == [f"POST {SB}/resume"]
    sb2 = client.sandboxes.ref("sbx-abc123")
    assert sb2.refresh().region == "westus2" and sb2.port_url(80).startswith("https://80-")
    sb3 = client.sandboxes.ref("sbx-abc123")
    assert sb3.freeze().state == "frozen"
    assert sb3.grow_disk(40).done and sb3.disk_size_gb == 40
    assert sb3.clone().id == "sbx-clone"
    assert sb3.reset().state == "running" and sb3.rollback().id == "sbx-abc123"
    assert sb3.migrate("tpl-new").changed == ["guestImage", "cpuCount"]
    assert f"GET {SB}" not in _wire(api)[2:]


def test_ref_to_a_killed_sandbox_fails_on_first_use(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.ref("sbx-gone")
    with pytest.raises(sbbox.NotFoundError):
        sb.exec("x")
    assert _wire(api) == ["POST /sandboxes/sbx-gone/exec"]


def test_command_ref_needs_no_request(api: MockAPI, client: sbbox.Client) -> None:
    cmd = client.sandboxes.ref("sbx-abc123").commands.ref("bg1", pid=42)
    assert api.requests == []
    assert isinstance(cmd, sbbox.BackgroundCommand) and (cmd.exec_id, cmd.pid, cmd.sandbox_id) == (
        "bg1",
        42,
        "sbx-abc123",
    )
    assert cmd.input("hello") == 5 and api.body() == {"data": "hello"}
    cmd.close()
    assert cmd.wait() == 7
    assert [e.kind for e in cmd.connect(from_seq=2)] == ["stdout", "stderr", "gap", "done"]
    assert api.connect_from_seq == "2"
    cmd.kill(15)
    assert api.body() == {"pid": 42, "signal": 15}
    assert _wire(api) == [
        f"POST {SB}/commands/bg1/input",
        f"POST {SB}/commands/bg1/close",
        f"POST {SB}/commands/bg1/wait",
        f"GET {SB}/commands/bg1/connect",
        f"POST {SB}/commands/kill",
    ]
    res = client.sandboxes.ref("sbx-abc123").commands.ref("bg1").result()
    assert (res.stdout, res.stderr, res.exit_code) == ("bg", "warn", 7)


def test_command_ref_without_a_pid_looks_it_up_to_kill(api: MockAPI, client: sbbox.Client) -> None:
    cmd = client.sandboxes.ref("sbx-abc123").commands.ref("bg1")
    assert cmd.pid == 0 and api.requests == []
    cmd.kill()
    assert _wire(api) == [f"GET {SB}/commands", f"POST {SB}/commands/kill"]
    assert api.body() == {"pid": 42, "signal": 9} and cmd.pid == 42
    cmd.kill()  # remembered: no second lookup
    assert _wire(api)[2:] == [f"POST {SB}/commands/kill"]
    unknown = client.sandboxes.ref("sbx-abc123").commands.ref("nope")
    api.requests.clear()
    with pytest.raises(sbbox.NotFoundError, match="nope") as e:
        unknown.kill()
    assert e.value.status == 404 and _wire(api) == [f"GET {SB}/commands"]  # nothing was signalled
    with pytest.raises(ValueError, match="exec_id"):
        client.sandboxes.ref("sbx-abc123").commands.ref("")


def test_pty_ref_needs_no_request(api: MockAPI, client: sbbox.Client) -> None:
    pty = client.sandboxes.ref("sbx-abc123").pty.ref("pty1")
    assert api.requests == [] and isinstance(pty, sbbox.Pty) and pty.exec_id == "pty1" and pty.pid == 0
    pty.input("ls\n")
    assert api.files["__pty_input__"] == b"ls\n"
    pty.resize(40, 120)
    assert api.body() == {"rows": 40, "cols": 120}
    assert [e.kind for e in pty.connect()] == ["data", "exit"]
    pty.kill()
    assert _wire(api) == [
        f"POST {SB}/pty/pty1/input",
        f"POST {SB}/pty/pty1/resize",
        f"GET {SB}/pty/pty1/connect",
        f"POST {SB}/pty/pty1/kill",
    ]
    assert client.sandboxes.ref("sbx-abc123").pty.ref("pty1", pid=99).pid == 99


async def test_async_ref_handles(api: MockAPI, aclient: sbbox.AsyncClient, tmp_path: Path) -> None:
    async with aclient as c:
        sb = c.sandboxes.ref("sbx-abc123")  # not awaited: no request
        assert isinstance(sb, sbbox.AsyncSandbox) and sb.state is None and sb.raw == {} and api.requests == []
        assert (await sb.exec("echo hi")).ok
        assert [e.kind async for e in sb.exec_stream("x")][-1] == "exit"
        assert (await sb.run_code("1+1")).text == "2"
        assert await sb.files.write("/f", b"abc") == 3 and await sb.files.read("/f") == b"abc"
        assert await sb.files.download("/f", tmp_path / "f") == 3
        cmd = sb.commands.ref("bg1")
        assert isinstance(cmd, sbbox.AsyncBackgroundCommand)
        assert await cmd.input("hi") == 2 and await cmd.wait() == 7
        assert [e.kind async for e in cmd.connect(from_seq=0)][-1] == "done" and api.connect_from_seq == "0"
        await cmd.close()
        await cmd.kill()
        assert api.body() == {"pid": 42, "signal": 9}
        pty = sb.pty.ref("pty1")
        assert isinstance(pty, sbbox.AsyncPty)
        await pty.input(b"x")
        await pty.resize(1, 2)
        assert [e.kind async for e in pty.connect()] == ["data", "exit"]
        await pty.kill()
        assert (await sb.resume()).state == "running"
        assert f"GET {SB}" not in _wire(api)
        assert _wire(api).count(f"GET {SB}/commands") == 1


# ---------- 2. budgets ----------

BY_ID: Dict[str, Callable[[sbbox.Client, Any], Any]] = {
    "resume": lambda c, kw: c.sandboxes.resume("sbx-abc123", **kw),
    "freeze": lambda c, kw: c.sandboxes.freeze("sbx-abc123", **kw),
    "reset": lambda c, kw: c.sandboxes.reset("sbx-abc123", **kw),
    "rollback": lambda c, kw: c.sandboxes.rollback("sbx-abc123", **kw),
    "clone": lambda c, kw: c.sandboxes.clone("sbx-abc123", **kw),
    "migrate": lambda c, kw: c.sandboxes.migrate("sbx-abc123", "tpl-new", **kw),
    "grow_disk": lambda c, kw: c.sandboxes.grow_disk("sbx-abc123", 40, **kw),
}
PATH_OF = {"grow_disk": "resources"}


@pytest.mark.parametrize("call", sorted(BY_ID))
def test_by_id_lifecycle_calls_take_a_request_timeout(api: MockAPI, call: str) -> None:
    c = _client(api)
    BY_ID[call](c, {})
    req = api.requests[-1]
    assert req.url.path.endswith("/" + PATH_OF.get(call, call))
    assert _timeouts(req) == {"connect": 10.0, "read": 120.0, "write": 120.0, "pool": 15.0}
    BY_ID[call](c, {"request_timeout": 7.5})
    assert _timeouts(api.requests[-1]) == {"connect": 7.5, "read": 7.5, "write": 7.5, "pool": 15.0}
    BY_ID[call](c, {"request_timeout": 300})
    assert _timeouts(api.requests[-1]) == {"connect": 10.0, "read": 300.0, "write": 300.0, "pool": 15.0}
    assert f"GET {SB}" not in _wire(api)


def test_handle_freeze_and_grow_disk_take_a_request_timeout(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    sb.freeze(request_timeout=33)
    assert _timeouts(api.last)["read"] == 33
    sb.grow_disk(40, request_timeout=44)
    assert _timeouts(api.last)["read"] == 44


COMMAND_CALLS: Dict[str, Any] = {
    # name -> (call, path, default budget with the default command timeout, default with timeout=5)
    "exec": (lambda sb, kw: sb.exec("x", **kw), "/exec", 90.0, 35.0),
    "exec_cb": (lambda sb, kw: sb.exec("x", on_stdout=lambda _d: None, **kw), "/sse/exec", 90.0, 35.0),
    "exec_stream": (lambda sb, kw: list(sb.exec_stream("x", **kw)), "/sse/exec", 90.0, 35.0),
    "run_code": (lambda sb, kw: sb.run_code("1+1", **kw), "/run-code", 90.0, 35.0),
    "commands.start": (lambda sb, kw: sb.commands.start("x", **kw), "/commands/start", 120.0, None),
    "pty.open": (lambda sb, kw: sb.pty.open(**kw), "/pty", 120.0, None),
}


@pytest.mark.parametrize("name", sorted(COMMAND_CALLS))
def test_command_calls_take_a_request_timeout(api: MockAPI, client: sbbox.Client, name: str) -> None:
    call, path, default, with_5 = COMMAND_CALLS[name]
    sb = client.sandboxes.ref("sbx-abc123")
    call(sb, {})
    assert api.last.url.path.endswith(path)
    assert _timeouts(api.last) == {"connect": 10.0, "read": default, "write": default, "pool": 15.0}
    if with_5 is not None:  # the default stays "command timeout + 30 s"
        call(sb, {"timeout": 5})
        assert _timeouts(api.last)["read"] == with_5 and api.body()["timeout"] == 5
        call(sb, {"timeout": 5, "request_timeout": 400})
        assert _timeouts(api.last) == {"connect": 10.0, "read": 400.0, "write": 400.0, "pool": 15.0}
        assert api.body()["timeout"] == 5  # the command's own limit is untouched
    call(sb, {"request_timeout": 2})
    assert _timeouts(api.last) == {"connect": 2.0, "read": 2.0, "write": 2.0, "pool": 15.0}
    assert "request_timeout" not in json.dumps(api.body()) and "requestTimeout" not in json.dumps(api.body())


def test_template_build_takes_a_request_timeout(api: MockAPI, client: sbbox.Client) -> None:
    client.templates.build(image="i")
    assert _timeouts(api.last)["read"] == 120
    client.templates.build(image="i", request_timeout=9)
    assert _timeouts(api.last)["read"] == 9


def test_connect_timeout_is_the_clients_on_every_kind_of_call(api: MockAPI) -> None:
    assert DEFAULT_CONNECT_TIMEOUT == 10
    c = _client(api)
    sb = c.sandboxes.create(request_timeout=500)
    c.regions()  # the client's default budget (60 s)
    sb.exec("x", timeout=600)  # 630 s budget
    sb.files.write("/f", b"x")  # 600 s budget
    sb.commands.start("x").wait()  # no deadline
    list(sb.commands.ref("bg1").connect())
    assert [_timeouts(r)["connect"] for r in api.requests] == [10.0] * len(api.requests)
    assert _timeouts(api.requests[1])["read"] == 60 and _timeouts(api.requests[2])["read"] == 630
    assert _timeouts(api.requests[-1])["read"] is None

    c3 = _client(api, connect_timeout=3)
    c3.sandboxes.resume("sbx-abc123", request_timeout=200)
    assert _timeouts(api.last) == {"connect": 3, "read": 200.0, "write": 200.0, "pool": 15.0}
    c3.sandboxes.resume("sbx-abc123", request_timeout=1)  # a shorter budget bounds connecting too
    assert _timeouts(api.last)["connect"] == 1
    cnone = _client(api, connect_timeout=None, timeout=20)  # no separate bound: the call's budget
    cnone.regions()
    assert _timeouts(api.last)["connect"] == 20


async def test_async_budgets(api: MockAPI) -> None:
    async with _aclient(api, connect_timeout=4) as c:
        sb = c.sandboxes.ref("sbx-abc123")
        await sb.exec("x", request_timeout=400)
        assert _timeouts(api.last) == {"connect": 4, "read": 400.0, "write": 400.0, "pool": 15.0}
        [e async for e in sb.exec_stream("x", timeout=5)]
        assert _timeouts(api.last)["read"] == 35
        await sb.run_code("1+1", request_timeout=8)
        assert _timeouts(api.last)["read"] == 8
        await sb.commands.start("x", request_timeout=9)
        assert _timeouts(api.last)["read"] == 9
        await sb.pty.open(request_timeout=11)
        assert _timeouts(api.last)["read"] == 11
        await c.sandboxes.grow_disk("sbx-abc123", 40, request_timeout=12)
        assert _timeouts(api.last)["read"] == 12
        await c.sandboxes.freeze("sbx-abc123", request_timeout=13)
        assert _timeouts(api.last)["read"] == 13
        await c.sandboxes.rollback("sbx-abc123", request_timeout=14)
        assert _timeouts(api.last) == {"connect": 4, "read": 14.0, "write": 14.0, "pool": 15.0}
        await c.templates.build(image="i", request_timeout=15)
        assert _timeouts(api.last)["read"] == 15


BUSY = ["clone", "reset", "migrate"]


def _always_busy(api: MockAPI, call: str) -> None:
    api.routes[("POST", f"{SB}/{call}")] = lambda _r: _json(
        503, {"detail": "busy"}, {"Retry-After": "7", "X-Request-Id": "req-busy"}
    )


@pytest.mark.parametrize("call", BUSY)
def test_wait_on_busy_false_returns_the_503_at_once(api: MockAPI, call: str) -> None:
    _always_busy(api, call)
    c = _client(api)
    for by_id in (True, False):
        api.requests.clear()
        with pytest.raises(sbbox.ServerError) as e:
            if by_id:
                BY_ID[call](c, {"wait_on_busy": False})
            else:
                sb = c.sandboxes.ref("sbx-abc123")
                args = ("tpl-new",) if call == "migrate" else ()
                getattr(sb, call)(*args, wait_on_busy=False)
        assert _wire(api) == [f"POST {SB}/{call}"], "exactly one request, no wait"
        assert e.value.status == 503 and e.value.retry_after == 7 and e.value.headers["retry-after"] == "7"


@pytest.mark.parametrize("call", BUSY)
def test_retries_zero_means_no_wait_on_busy_either(api: MockAPI, call: str) -> None:
    _always_busy(api, call)
    c = _client(api, retries=0)
    with pytest.raises(sbbox.ServerError):
        BY_ID[call](c, {})
    assert _wire(api) == [f"POST {SB}/{call}"]


def test_retries_zero_repeats_nothing(api: MockAPI) -> None:
    api.fail_first = 5
    c = _client(api, retries=0)
    with pytest.raises(sbbox.ServerError):
        c.regions()
    with pytest.raises(sbbox.ServerError):
        c.sandboxes.ref("sbx-abc123").refresh()
    assert _wire(api) == ["GET /regions", f"GET {SB}"]


def test_wait_on_busy_is_on_by_default(api: MockAPI, client: sbbox.Client) -> None:
    assert client.sandboxes.clone("sbx-abc123").id == "sbx-clone"
    assert len(api.calls("POST", "/clone")) == 3  # two 503s waited out, as in 0.2


@pytest.mark.parametrize("call", BUSY)
async def test_async_wait_on_busy(api: MockAPI, call: str) -> None:
    _always_busy(api, call)
    async with _aclient(api) as c:
        sb = c.sandboxes.ref("sbx-abc123")
        args = ("tpl-new",) if call == "migrate" else ()
        with pytest.raises(sbbox.ServerError):
            await getattr(sb, call)(*args, wait_on_busy=False)
        with pytest.raises(sbbox.ServerError):
            await getattr(c.sandboxes, call)("sbx-abc123", *args, wait_on_busy=False)
        assert _wire(api) == [f"POST {SB}/{call}"] * 2
    api.requests.clear()
    async with _aclient(api, retries=0) as c0:
        with pytest.raises(sbbox.ServerError):
            await getattr(c0.sandboxes, call)("sbx-abc123", *args)
        assert _wire(api) == [f"POST {SB}/{call}"]


# ---------- 3. pass-through ----------

X = {"newField": {"a": 1}, "flag": None}
Q = {"dryRun": True, "n": 2, "skip": None}

EXTRA_CALLS: Dict[str, Any] = {
    # name -> (call, path, the body the SDK builds on its own)
    "create": (lambda c, kw: c.sandboxes.create(**kw), "/sandboxes", {"templateName": "base"}),
    "resume": (lambda c, kw: c.sandboxes.resume("sbx-abc123", **kw), f"{SB}/resume", {}),
    "rollback": (lambda c, kw: c.sandboxes.rollback("sbx-abc123", **kw), f"{SB}/rollback", {"version": 0}),
    "clone": (lambda c, kw: c.sandboxes.clone("sbx-abc123", **kw), f"{SB}/clone", {"version": 0}),
    "reset": (lambda c, kw: c.sandboxes.reset("sbx-abc123", **kw), f"{SB}/reset", None),
    "freeze": (lambda c, kw: c.sandboxes.freeze("sbx-abc123", **kw), f"{SB}/freeze", None),
    "migrate": (
        lambda c, kw: c.sandboxes.migrate("sbx-abc123", "tpl-new", **kw),
        f"{SB}/migrate",
        {"templateId": "tpl-new"},
    ),
    "grow_disk": (
        lambda c, kw: c.sandboxes.grow_disk("sbx-abc123", 40, **kw),
        f"{SB}/resources",
        {"diskSizeGB": 40},
    ),
    "set_timeout": (
        lambda c, kw: c.sandboxes.set_timeout("sbx-abc123", 30, **kw),
        f"{SB}/timeout",
        {"timeout": 30},
    ),
    "grant": (
        lambda c, kw: c.sandboxes.grant("sbx-abc123", "bob", **kw),
        f"{SB}/grants/bob",
        {"perm": "read"},
    ),
    "exec": (
        lambda c, kw: c.sandboxes.ref("sbx-abc123").exec(["x"], **kw),
        f"{SB}/exec",
        {"command": ["x"], "timeout": 60},
    ),
    "exec_stream": (
        lambda c, kw: list(c.sandboxes.ref("sbx-abc123").exec_stream(["x"], **kw)),
        f"{SB}/sse/exec",
        {"command": ["x"], "timeout": 60},
    ),
    "exec_cb": (
        lambda c, kw: c.sandboxes.ref("sbx-abc123").exec(["x"], on_stderr=lambda _d: None, **kw),
        f"{SB}/sse/exec",
        {"command": ["x"], "timeout": 60},
    ),
    "run_code": (
        lambda c, kw: c.sandboxes.ref("sbx-abc123").run_code("1+1", **kw),
        f"{SB}/run-code",
        {"code": "1+1", "language": "python", "timeout": 60, "images": "base64"},
    ),
    "commands.start": (
        lambda c, kw: c.sandboxes.ref("sbx-abc123").commands.start(["x"], **kw),
        f"{SB}/commands/start",
        {"command": ["x"]},
    ),
    "pty.open": (
        lambda c, kw: c.sandboxes.ref("sbx-abc123").pty.open(**kw),
        f"{SB}/pty",
        {"rows": 24, "cols": 80},
    ),
    "templates.build": (
        lambda c, kw: c.templates.build(image="i", **kw),
        "/templates/build",
        {"image": "i", "cpuCount": 1, "memoryMB": 2048, "diskSizeGB": 20},
    ),
    "templates.grant": (
        lambda c, kw: c.templates.grant("tpl-base", "bob", **kw),
        "/templates/tpl-base/grants/bob",
        {"perm": "read"},
    ),
}


@pytest.mark.parametrize("name", sorted(EXTRA_CALLS))
def test_extra_body_and_extra_query_are_merged(api: MockAPI, name: str) -> None:
    call, path, own = EXTRA_CALLS[name]
    c = _client(api)
    call(c, {})
    req = api.requests[-1]
    assert req.url.path == "/api/sb-box/v1" + path and req.url.query == b""
    if own is None:  # a call without a body stays without one
        assert req.content == b"" and "content-type" not in req.headers
    else:
        assert json.loads(req.content) == own
    call(c, {"extra_body": {}, "extra_query": {}})  # empty = absent
    assert (api.requests[-1].content, api.requests[-1].url.query) == (req.content, b"")

    call(c, {"extra_body": X, "extra_query": Q})
    req = api.requests[-1]
    assert json.loads(req.content) == {**(own or {}), "newField": {"a": 1}, "flag": None}
    assert req.headers["content-type"] == "application/json"
    assert _query(req) == {"dryRun": "true", "n": "2"}  # None is left out
    assert req.url.path == "/api/sb-box/v1" + path


def test_extra_body_keys_win_over_the_sdks(api: MockAPI, client: sbbox.Client) -> None:
    client.sandboxes.create(
        "base", timeout=60, metadata={"a": "b"}, extra_body={"timeout": 5, "metadata": {"z": 1}, "new": [1]}
    )
    assert api.body() == {"templateName": "base", "timeout": 5, "metadata": {"z": 1}, "new": [1]}
    client.sandboxes.rollback("sbx-abc123", version=2, extra_body={"version": 3})
    assert api.body() == {"version": 3}
    client.sandboxes.ref("sbx-abc123").exec("x", timeout=5, extra_body={"timeout": 7})
    assert api.body()["timeout"] == 7 and _timeouts(api.last)["read"] == 35  # the budget follows timeout=


def test_extra_query_keys_win_and_reach_lists(api: MockAPI, client: sbbox.Client) -> None:
    rows = client.sandboxes.list("running", extra_query={"limit": 1, "cursor": "abc"})
    assert _query(api.last) == {"state": "running", "limit": "1", "cursor": "abc"} and rows.has_more is True
    client.sandboxes.list("running", extra_query={"state": "frozen"})
    assert _query(api.last) == {"state": "frozen"}
    client.templates.list(extra_query={"limit": 5})
    assert _query(api.last) == {"limit": "5"}


def test_extra_fields_on_the_handle_methods(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    for call in (
        lambda: sb.resume(extra_body=X, extra_query=Q),
        lambda: sb.rollback(extra_body=X, extra_query=Q),
        lambda: sb.reset(extra_body=X, extra_query=Q),
        lambda: sb.freeze(extra_body=X, extra_query=Q),
        lambda: sb.clone(extra_body=X, extra_query=Q),
        lambda: sb.migrate("tpl-new", extra_body=X, extra_query=Q),
        lambda: sb.grow_disk(40, extra_body=X, extra_query=Q),
        lambda: sb.set_timeout(1, extra_body=X, extra_query=Q),
        lambda: sb.grant("bob", extra_body=X, extra_query=Q),
    ):
        api.requests.clear()
        api.clone_calls = api.migrate_calls = 5
        call()
        assert api.body(0)["newField"] == {"a": 1} and _query(api.requests[0]) == {"dryRun": "true", "n": "2"}


async def test_async_extra_fields(api: MockAPI) -> None:
    async with _aclient(api) as c:
        sb = c.sandboxes.ref("sbx-abc123")
        api.clone_calls = api.migrate_calls = 5
        for co in (
            c.sandboxes.create(extra_body=X, extra_query=Q),
            sb.resume(extra_body=X, extra_query=Q),
            sb.rollback(extra_body=X, extra_query=Q),
            sb.reset(extra_body=X, extra_query=Q),
            sb.freeze(extra_body=X, extra_query=Q),
            sb.clone(extra_body=X, extra_query=Q),
            sb.migrate("tpl-new", extra_body=X, extra_query=Q),
            sb.grow_disk(40, extra_body=X, extra_query=Q),
            sb.set_timeout(1.5, extra_body=X, extra_query=Q),
            sb.grant("bob", extra_body=X, extra_query=Q),
            sb.exec("x", extra_body=X, extra_query=Q),
            sb.run_code("1+1", extra_body=X, extra_query=Q),
            sb.commands.start("x", extra_body=X, extra_query=Q),
            sb.pty.open(extra_body=X, extra_query=Q),
            c.templates.build(image="i", extra_body=X, extra_query=Q),
            c.templates.grant("tpl-base", "bob", extra_body=X, extra_query=Q),
            c.sandboxes.clone("sbx-abc123", extra_body=X, extra_query=Q),
            c.sandboxes.set_timeout("sbx-abc123", 2, extra_body=X, extra_query=Q),
        ):
            api.requests.clear()
            await co
            assert api.body(0)["newField"] == {"a": 1} and api.body(0)["flag"] is None
            assert _query(api.requests[0]) == {"dryRun": "true", "n": "2"}
        [e async for e in sb.exec_stream("x", extra_body=X, extra_query=Q)]
        assert api.body()["newField"] == {"a": 1} and _query(api.last)["n"] == "2"
        rows = await c.sandboxes.list(extra_query={"limit": 1})
        assert rows.has_more and _query(api.last) == {"limit": "1"}


@pytest.mark.parametrize(
    ("given", "wire"),
    [
        (300, b'{"timeout": 300}'),
        (300.0, b'{"timeout": 300.0}'),
        (1.5, b'{"timeout": 1.5}'),
        (0, b'{"timeout": 0}'),
    ],
)
def test_lifetimes_go_on_the_wire_as_given(
    api: MockAPI, client: sbbox.Client, given: Any, wire: bytes
) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    sb.set_timeout(given)
    assert api.last.content == wire
    client.sandboxes.set_timeout("sbx-abc123", given)
    assert api.last.content == wire
    sb.resume(timeout=given)
    assert api.last.content == wire
    client.sandboxes.resume("sbx-abc123", timeout=given)
    assert api.last.content == wire
    sb.rollback(timeout=given)
    assert api.body() == {"version": 0, "timeout": given} and wire[1:-1] in api.last.content
    client.sandboxes.create(timeout=given)
    assert wire[1:-1] in api.last.content


def test_lifetime_must_be_a_finite_number(api: MockAPI, client: sbbox.Client) -> None:
    for bad in (float("nan"), float("inf")):
        with pytest.raises(ValueError, match="finite"):
            client.sandboxes.set_timeout("sbx-abc123", bad)
    assert api.requests == []


async def test_async_fractional_lifetimes(api: MockAPI) -> None:
    async with _aclient(api) as c:
        await c.sandboxes.set_timeout("sbx-abc123", 0.25)
        assert api.last.content == b'{"timeout": 0.25}'
        await c.sandboxes.resume("sbx-abc123", timeout=90.5)
        assert api.last.content == b'{"timeout": 90.5}'
        await c.sandboxes.ref("sbx-abc123").resume(timeout=300.0)
        assert api.last.content == b'{"timeout": 300.0}'


def test_lists_keep_their_envelope_and_stay_lists(api: MockAPI, client: sbbox.Client) -> None:
    rows = client.sandboxes.list()
    assert isinstance(rows, list) and isinstance(rows, sbbox.ListResult)
    assert len(rows) == 1 and rows[0].id == "sbx-abc123" and [r.id for r in rows] == ["sbx-abc123"]
    assert rows == [rows[0]] and rows == list(rows) and rows[:1] == [rows[0]] and bool(rows)
    assert rows + [] == [rows[0]] and sorted(rows, key=lambda r: r.id) == [rows[0]]
    assert rows.has_more is False
    assert rows.raw == {
        "sandboxes": [{"id": "sbx-abc123", "template_id": "tpl-base", "state": "running"}],
        "hasMore": False,
    }
    api.routes[("GET", "/sandboxes")] = lambda _r: _json(
        200, {"sandboxes": [], "hasMore": True, "nextCursor": "c2"}
    )
    page = client.sandboxes.list()
    assert page == [] and not page and page.has_more is True and page.raw["nextCursor"] == "c2"

    tpls = client.templates.list()
    assert isinstance(tpls, list) and tpls[0].id == "tpl-base" and len(tpls) == 1
    assert tpls.has_more is False and tpls.raw == {"templates": [TPL]}
    api.routes[("GET", "/templates")] = lambda _r: _json(200, {"templates": [TPL], "hasMore": True})
    assert client.templates.list().has_more is True
    api.routes[("GET", "/templates")] = lambda _r: _json(200, [TPL])  # a bare array is a whole listing
    bare = client.templates.list()
    assert bare[0].name == "base" and bare.has_more is False and bare.raw == [TPL]


def test_metrics_expose_the_raw_answer(api: MockAPI, client: sbbox.Client) -> None:
    for points in (client.sandboxes.metrics("sbx-abc123"), client.sandboxes.ref("sbx-abc123").metrics()):
        assert isinstance(points, list) and len(points) == 1 and points[0].mem_total == 4
        assert points.raw[0]["cpuUsedPct"] == 2.5 and points.raw[0] is points[0].raw
        assert points.has_more is False


async def test_async_lists_and_metrics(api: MockAPI, aclient: sbbox.AsyncClient) -> None:
    async with aclient as c:
        rows = await c.sandboxes.list()
        assert rows == [rows[0]] and rows.has_more is False and "sandboxes" in rows.raw
        tpls = await c.templates.list()
        assert tpls[0].id == "tpl-base" and tpls.raw == {"templates": [TPL]}
        points = await c.sandboxes.metrics("sbx-abc123")
        assert points[0].cpu_count == 1 and points.raw[0]["timestampUnix"] == 1


# ---------- 4. errors carry the answer ----------


def test_error_carries_status_headers_and_raw_body(api: MockAPI, client: sbbox.Client) -> None:
    raw = '{"detail": {"code": "sb_box_concurrency_limit",  "limit": 20, "message": "too many"}}'
    api.routes[("POST", "/sandboxes")] = lambda _r: httpx.Response(
        409,
        content=raw.encode(),
        headers={"Content-Type": "application/json", "X-Request-Id": "req-1", "X-Extra": "kept"},
    )
    with pytest.raises(sbbox.LimitError) as e:
        client.sandboxes.create()
    err = e.value
    assert err.status == 409 and err.code == "sb_box_concurrency_limit" and err.limit == 20
    assert err.body == raw, "the body text exactly as received"
    assert err.headers["x-extra"] == "kept" and err.headers["X-EXTRA"] == "kept"  # case-insensitive
    assert err.headers.get("X-Request-Id") == "req-1" == err.request_id
    assert "x-extra" in err.headers and "nope" not in err.headers and err.headers.get("nope") is None
    assert dict(err.headers)["content-type"] == "application/json"
    assert (
        err.detail == json.loads(raw) and str(err) == "too many (status=409, code=sb_box_concurrency_limit)"
    )


def test_error_body_that_is_not_json(api: MockAPI, client: sbbox.Client) -> None:
    api.routes[("GET", "/regions")] = lambda _r: httpx.Response(
        502, content=b"<html>bad gateway</html>", headers={"Content-Type": "text/html", "Via": "edge"}
    )
    with pytest.raises(sbbox.ServerError) as e:
        client.regions()
    assert (e.value.status, e.value.body, e.value.headers["via"]) == (502, "<html>bad gateway</html>", "edge")
    api.routes[("GET", "/limits")] = lambda _r: httpx.Response(500)
    with pytest.raises(sbbox.ServerError) as e2:
        client.limits()
    assert e2.value.body == "" and e2.value.status == 500


def test_errors_of_streamed_calls_carry_the_answer_too(
    api: MockAPI, client: sbbox.Client, tmp_path: Path
) -> None:
    sb = client.sandboxes.ref("sbx-gone")
    calls: List[Callable[[], Any]] = [
        lambda: list(sb.exec_stream("x")),
        lambda: sb.exec("x", on_stdout=lambda _d: None),
        lambda: list(sb.files.read_stream("/f")),
        lambda: sb.files.download("/f", tmp_path / "f"),
        lambda: list(sb.commands.ref("bg1").connect()),
        lambda: list(sb.pty.ref("p").connect()),
        lambda: sb.files.write("/f", iter([b"a"])),
    ]
    for call in calls:
        with pytest.raises(sbbox.NotFoundError) as e:
            call()
        assert e.value.status == 404 and e.value.headers["x-request-id"] == "req-404"
        assert json.loads(e.value.body) == {"detail": "sandbox not found"}


def test_errors_without_a_response_have_empty_headers_and_body() -> None:
    def boom(_r: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    c = sbbox.Client("gsk-test-key", base_url=BASE, retries=0, transport=httpx.MockTransport(boom))
    with pytest.raises(sbbox.TransportError) as e:
        c.regions()
    assert e.value.status == 0 and dict(e.value.headers) == {} and e.value.body == ""
    w = sbbox.WaitTimeout("late")
    assert w.status == 0 and len(w.headers) == 0 and w.body == ""


async def test_async_error_carries_the_answer(api: MockAPI, aclient: sbbox.AsyncClient) -> None:
    async with aclient as c:
        with pytest.raises(sbbox.NotFoundError) as e:
            await c.sandboxes.get("sbx-gone")
        assert (
            e.value.headers["X-Request-ID"] == "req-404" and e.value.body == '{"detail":"sandbox not found"}'
        )
        with pytest.raises(sbbox.NotFoundError) as e2:
            [x async for x in c.sandboxes.ref("sbx-gone").exec_stream("x")]
        assert e2.value.status == 404 and e2.value.headers["x-request-id"] == "req-404"


# ---------- 5. fixes ----------


def test_py_typed_ships_with_the_package() -> None:
    pkg = Path(sbbox.__file__).parent
    assert (pkg / "py.typed").is_file()
    pyproject = (pkg.parent / "pyproject.toml").read_text()
    assert '[tool.setuptools.package-data]\nsbbox = ["py.typed"]' in pyproject


def test_version_is_in_the_user_agent(api: MockAPI, client: sbbox.Client) -> None:
    assert sbbox.__version__ == "0.3.1"
    client.regions()
    assert api.last.headers["user-agent"].startswith("sbbox-python-sdk/0.3.1 ")


def test_a_redirect_is_an_error_not_a_result(api: MockAPI, client: sbbox.Client, tmp_path: Path) -> None:
    with pytest.raises(sbbox.SbBoxError) as e:
        client.sandboxes.get("sbx-moved")
    err = e.value
    assert type(err) is sbbox.SbBoxError and err.status == 307
    assert err.headers["location"] == "https://elsewhere.test/sandboxes/sbx-moved"
    assert err.request_id == "req-307" and str(err) == "HTTP 307 (status=307)"
    assert _wire(api) == ["GET /sandboxes/sbx-moved"], "not followed, and not retried"

    sb = client.sandboxes.ref("sbx-moved")
    calls: List[Callable[[], Any]] = [
        lambda: sb.exec("x"),
        lambda: list(sb.exec_stream("x")),
        lambda: sb.files.read("/f"),
        lambda: list(sb.files.read_stream("/f")),
        lambda: sb.files.download("/f", tmp_path / "f"),
        lambda: sb.files.write("/f", b"x"),
        lambda: sb.resume(),
        lambda: sb.reset(),
        lambda: list(sb.commands.ref("c").connect()),
    ]
    for call in calls:
        api.requests.clear()
        with pytest.raises(sbbox.SbBoxError) as e2:
            call()
        assert e2.value.status == 307 and len(api.requests) == 1
        assert all(r.url.host == "api.test" for r in api.requests)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("status", [300, 301, 302, 303, 304, 308])
def test_every_3xx_is_the_general_error(api: MockAPI, client: sbbox.Client, status: int) -> None:
    api.routes[("GET", "/limits")] = lambda _r: httpx.Response(status, headers={"Location": "/x"})
    with pytest.raises(sbbox.SbBoxError) as e:
        client.limits()
    assert type(e.value) is sbbox.SbBoxError and e.value.status == status
    assert type(sbbox.errors.error_for_response(status, None)) is sbbox.SbBoxError


async def test_async_redirect_is_an_error(api: MockAPI, aclient: sbbox.AsyncClient) -> None:
    async with aclient as c:
        with pytest.raises(sbbox.SbBoxError) as e:
            await c.sandboxes.get("sbx-moved")
        assert e.value.status == 307 and len(api.requests) == 1
        with pytest.raises(sbbox.SbBoxError) as e2:
            [x async for x in c.sandboxes.ref("sbx-moved").exec_stream("x")]
        assert e2.value.status == 307 and e2.value.headers["Location"].startswith("https://elsewhere.test")


def test_connecting_to_a_stream_that_does_not_exist_is_not_found(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    it = sb.commands.ref("gone").connect()
    assert api.requests == []  # lazy: the request goes out at the first read
    with pytest.raises(sbbox.NotFoundError, match="command not found") as e:
        next(it)
    assert e.value.status == 404 and _wire(api) == [f"GET {SB}/commands/gone/connect"]
    with pytest.raises(sbbox.NotFoundError):
        list(client.sandboxes.ref("sbx-gone").commands.ref("bg1").connect())


def test_result_leaves_a_missing_stream_to_wait(api: MockAPI, client: sbbox.Client) -> None:
    # The stream is gone but the exit status is still held: result() reports it, as in 0.2.
    api.routes[("GET", f"{SB}/commands/bg1/connect")] = lambda _r: _json(404, {"detail": "command not found"})
    res = client.sandboxes.ref("sbx-abc123").commands.ref("bg1").result()
    assert (res.stdout, res.exit_code) == ("", 7)
    # Unknown to wait as well: NotFoundError.
    with pytest.raises(sbbox.NotFoundError):
        client.sandboxes.ref("sbx-abc123").commands.ref("gone").result()
    assert _wire(api)[-2:] == [f"GET {SB}/commands/gone/connect", f"POST {SB}/commands/gone/wait"]


async def test_async_connect_not_found(api: MockAPI, aclient: sbbox.AsyncClient) -> None:
    async with aclient as c:
        with pytest.raises(sbbox.NotFoundError):
            [e async for e in c.sandboxes.ref("sbx-abc123").commands.ref("gone").connect()]
        api.routes[("GET", f"{SB}/commands/bg1/connect")] = lambda _r: _json(404, {"detail": "x"})
        assert (await c.sandboxes.ref("sbx-abc123").commands.ref("bg1").result()).exit_code == 7


def test_from_seq_zero_is_a_position(api: MockAPI, client: sbbox.Client) -> None:
    cmd = client.sandboxes.ref("sbx-abc123").commands.ref("bg1")
    list(cmd.connect(from_seq=0))
    assert api.last.url.query == b"from_seq=0" and api.connect_from_seq == "0"
    list(cmd.connect())
    assert api.last.url.query == b"" and api.connect_from_seq is None
    list(cmd.connect(from_seq=None))
    assert api.last.url.query == b""
    list(cmd.connect(from_seq=17))
    assert api.last.url.query == b"from_seq=17"
    cmd.result(from_seq=0)
    assert api.calls("GET", "/commands/bg1/connect")[-1].url.query == b"from_seq=0"


class _Breaks(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A body that sends one chunk and then loses the connection."""

    def __iter__(self) -> Iterator[bytes]:
        yield b"partial"
        raise httpx.ReadError("connection reset")

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield b"partial"
        raise httpx.ReadError("connection reset")


def _broken(_r: httpx.Request) -> httpx.Response:
    return httpx.Response(200, stream=_Breaks())


def test_failed_download_leaves_nothing_behind(api: MockAPI, client: sbbox.Client, tmp_path: Path) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    dest = tmp_path / "out.bin"
    with pytest.raises(sbbox.NotFoundError):
        sb.files.download("/missing", dest)
    assert not dest.exists() and list(tmp_path.iterdir()) == [], "no empty file, no temporary file"

    api.routes[("GET", f"{SB}/files/stream")] = _broken
    with pytest.raises(sbbox.TransportError):
        sb.files.download("/big", dest)
    assert list(tmp_path.iterdir()) == [], "no partial file"

    dest.write_bytes(b"previous")
    os.chmod(dest, 0o640)
    with pytest.raises(sbbox.TransportError):
        sb.files.download("/big", dest)
    assert dest.read_bytes() == b"previous" and [p.name for p in tmp_path.iterdir()] == ["out.bin"]

    del api.routes[("GET", f"{SB}/files/stream")]
    api.files["/big"] = b"0123456789" * 1000
    assert sb.files.download("/big", dest) == 10_000
    assert dest.read_bytes() == api.files["/big"] and [p.name for p in tmp_path.iterdir()] == ["out.bin"]
    assert (dest.stat().st_mode & 0o777) == 0o640  # a replaced file keeps its permissions
    assert sb.files.download("/big", str(tmp_path / "new.bin")) == 10_000
    assert sorted(p.name for p in tmp_path.iterdir()) == ["new.bin", "out.bin"]

    buf = io.BytesIO()  # an open file is the caller's: written as the bytes arrive
    assert sb.files.download("/big", buf) == 10_000 and buf.getvalue() == api.files["/big"]
    with pytest.raises(sbbox.NotFoundError):
        sb.files.download("/missing", buf)
    assert not buf.closed


def test_download_writes_through_a_symlink(api: MockAPI, client: sbbox.Client, tmp_path: Path) -> None:
    api.files["/f"] = b"data"
    real = tmp_path / "real.bin"
    link = tmp_path / "link.bin"
    real.write_bytes(b"old")
    link.symlink_to(real)
    assert client.sandboxes.ref("sbx-abc123").files.download("/f", link) == 4
    assert link.is_symlink() and real.read_bytes() == b"data"


async def test_async_failed_download_leaves_nothing_behind(api: MockAPI, tmp_path: Path) -> None:
    async with _aclient(api) as c:
        sb = c.sandboxes.ref("sbx-abc123")
        dest = tmp_path / "out.bin"
        with pytest.raises(sbbox.NotFoundError):
            await sb.files.download("/missing", dest)
        assert list(tmp_path.iterdir()) == []
        api.routes[("GET", f"{SB}/files/stream")] = _broken
        dest.write_bytes(b"previous")
        with pytest.raises(sbbox.TransportError):
            await sb.files.download("/big", dest)
        assert dest.read_bytes() == b"previous" and [p.name for p in tmp_path.iterdir()] == ["out.bin"]
        del api.routes[("GET", f"{SB}/files/stream")]
        api.files["/big"] = b"x" * 2_000_000
        assert await sb.files.download("/big", dest) == 2_000_000
        assert dest.stat().st_size == 2_000_000 and [p.name for p in tmp_path.iterdir()] == ["out.bin"]


def test_unchanged_for_0_2_callers(api: MockAPI, client: sbbox.Client) -> None:
    """The requests a 0.2 caller makes are byte-for-byte what they were."""
    sb = client.sandboxes.create("py312", timeout=3600)
    assert api.last.content == b'{"templateName": "py312", "timeout": 3600}'
    sb.resume(timeout=600)
    assert api.last.content == b'{"timeout": 600}'
    sb.resume()
    assert api.last.content == b"{}"
    sb.set_timeout(0)
    assert api.last.content == b'{"timeout": 0}'
    sb.reset()
    assert api.last.content == b"" and api.last.url.query == b""
    sb.exec("x")
    assert api.last.content == b'{"command": ["/bin/sh", "-c", "x"], "timeout": 60}'


# ---------- an empty id never reaches the wire ----------


@pytest.mark.parametrize("bad", ["", "   "])
def test_by_id_calls_refuse_an_empty_id_before_any_request(
    api: MockAPI, client: sbbox.Client, bad: str
) -> None:
    before = len(api.requests)
    calls = [
        lambda: client.sandboxes.get(bad),
        lambda: client.sandboxes.kill(bad),
        lambda: client.sandboxes.freeze(bad),
        lambda: client.sandboxes.resume(bad),
        lambda: client.sandboxes.set_timeout(bad, 60),
        lambda: client.sandboxes.ref(bad),
        lambda: client.templates.get(bad),
        lambda: client.templates.delete(bad),
    ]
    for call in calls:
        with pytest.raises(ValueError):
            call()
    assert len(api.requests) == before


# ---------- redaction covers everything an error exposes ----------

_OTHER = "gsk-other.KEY_2-abc"
_LEAKS = ("gsk-test-key", _OTHER, "gsk-other", "plain-secret-key-123", "oidc.jwt.token-value")


def _echo_json(req: httpx.Request) -> httpx.Response:
    """A server that hands the credentials back: nested in the JSON detail, and in a header."""
    key = req.headers.get("x-api-key") or req.headers["authorization"].split(" ", 1)[1]
    return httpx.Response(
        403,
        json={
            "detail": {
                "code": f"bad_{key}",
                "message": f"key {key} may not do this",
                "tried": [key, {"deep": [f"x {_OTHER} y", 7, None, True]}],
            }
        },
        headers={"X-Echo": f"key={key}; other={_OTHER}", "X-Request-Id": f"req-{key}", "X-Plain": "kept"},
    )


def _echo_text(req: httpx.Request) -> httpx.Response:
    key = req.headers.get("x-api-key") or req.headers["authorization"].split(" ", 1)[1]
    return httpx.Response(500, content=f"upstream said: {key} / {_OTHER}".encode(), headers={"X-Echo": key})


def _assert_clean(err: sbbox.SbBoxError, also_absent: str = "") -> None:
    exposed = {
        "str": str(err),
        "repr": repr(err),
        "message": err.message,
        "args": repr(err.args),
        "detail": json.dumps(err.detail, default=str),
        "body": err.body,
        "headers": repr(dict(err.headers)) + repr(err.headers.multi_items()),
        "code": str(err.code),
        "request_id": str(err.request_id),
        "vars": repr({k: v for k, v in vars(err).items()}),
    }
    for where, text in exposed.items():
        for leak in _LEAKS + ((also_absent,) if also_absent else ()):
            assert leak not in text, f"{leak!r} is exposed by {where}: {text}"
    assert "redacted" in err.body.lower() and "redacted" in err.headers["x-echo"].lower()


REDACT_PATHS: Dict[str, Callable[[sbbox.Client, Path], Any]] = {
    "plain": lambda c, _t: c.sandboxes.create(),
    "by_id": lambda c, _t: c.sandboxes.resume("sbx-abc123"),
    "sse": lambda c, _t: list(c.sandboxes.ref("sbx-abc123").exec_stream("x")),
    "sse_cb": lambda c, _t: c.sandboxes.ref("sbx-abc123").exec("x", on_stdout=lambda _d: None),
    "sse_connect": lambda c, _t: list(c.sandboxes.ref("sbx-abc123").commands.ref("bg1").connect()),
    "file_stream": lambda c, _t: list(c.sandboxes.ref("sbx-abc123").files.read_stream("/f")),
    "file_download": lambda c, t: c.sandboxes.ref("sbx-abc123").files.download("/f", t / "f"),
    "file_read": lambda c, _t: c.sandboxes.ref("sbx-abc123").files.read("/f"),
    "file_write": lambda c, _t: c.sandboxes.ref("sbx-abc123").files.write("/f", iter([b"a"])),
}


@pytest.mark.parametrize("path", sorted(REDACT_PATHS))
@pytest.mark.parametrize("key", ["gsk-test-key", "plain-secret-key-123"])
def test_an_echoed_key_is_redacted_everywhere(path: str, key: str, tmp_path: Path) -> None:
    for handler, cls in ((_echo_json, sbbox.ForbiddenError), (_echo_text, sbbox.ServerError)):
        c = sbbox.Client(key, base_url=BASE, retries=0, transport=httpx.MockTransport(handler))
        with pytest.raises(cls) as e:
            REDACT_PATHS[path](c, tmp_path)
        err = e.value
        _assert_clean(err)
        assert err.headers["x-plain" if handler is _echo_json else "x-echo"]  # the rest is kept
        if handler is _echo_json:
            mark = "gsk-REDACTED" if key.startswith("gsk-") else "[redacted]"
            d = err.detail["detail"]
            assert d["message"] == f"key {mark} may not do this" and err.message == d["message"]
            assert d["tried"] == [mark, {"deep": ["x gsk-REDACTED y", 7, None, True]}]
            assert err.code == f"bad_{mark}" and err.request_id == f"req-{mark}"
            assert (
                err.headers["X-Echo"] == f"key={mark}; other=gsk-REDACTED"
                and err.headers["x-plain"] == "kept"
            )
            assert json.loads(err.body)["detail"]["tried"][0] == mark
        else:
            mark = "gsk-REDACTED" if key.startswith("gsk-") else "[redacted]"
            assert err.body == f"upstream said: {mark} / gsk-REDACTED" == err.detail
    assert list(tmp_path.iterdir()) == []


async def test_async_echoed_key_is_redacted(tmp_path: Path) -> None:
    async def h(req: httpx.Request) -> httpx.Response:
        await req.aread()
        return _echo_json(req)

    async with sbbox.AsyncClient(
        "gsk-test-key", base_url=BASE, retries=0, transport=httpx.MockTransport(h)
    ) as c:
        sb = c.sandboxes.ref("sbx-abc123")

        async def stream() -> None:
            [e async for e in sb.exec_stream("x")]

        async def chunks() -> None:
            [b async for b in sb.files.read_stream("/f")]

        for co in (c.sandboxes.create(), stream(), chunks(), sb.files.download("/f", tmp_path / "f")):
            with pytest.raises(sbbox.ForbiddenError) as e:
                await co
            _assert_clean(e.value)


def test_error_events_of_a_stream_are_redacted(api: MockAPI, client: sbbox.Client) -> None:
    from conftest import _sse

    api.routes[("POST", f"{SB}/sse/exec")] = lambda _r: _sse(
        [("error", {"error": f"agent refused {_OTHER}", "stage": "exec"})]
    )
    with pytest.raises(sbbox.SbBoxError) as e:
        client.sandboxes.ref("sbx-abc123").exec("x", on_stdout=lambda _d: None)
    assert _OTHER not in str(e.value) + repr(e.value) + json.dumps(e.value.detail)
    assert e.value.detail == {"error": "agent refused gsk-REDACTED", "stage": "exec"}


def test_keyless_exchange_error_redacts_the_token_and_keys() -> None:
    token = "oidc.jwt.token-value"

    def h(req: httpx.Request) -> httpx.Response:
        assert req.headers["authorization"] == f"Bearer {token}"
        return httpx.Response(
            401,
            json={"detail": f"token refused: {token}", "seen": [token, {"k": _OTHER}]},
            headers={"WWW-Authenticate": f'Bearer token="{token}"', "X-Echo": _OTHER},
        )

    def plain(req: httpx.Request) -> httpx.Response:
        return httpx.Response(503, content=f"busy {token} {_OTHER}".encode(), headers={"X-Echo": token})

    calls: List[Callable[[], Any]] = [
        lambda: sbbox.oidc.exchange(token, base_url=BASE, transport=httpx.MockTransport(h)),
        lambda: sbbox.Client.from_oidc(token, base_url=BASE, transport=httpx.MockTransport(h)).regions(),
        lambda: sbbox.Client.from_oidc(
            lambda: token, base_url=BASE, transport=httpx.MockTransport(h)
        ).regions(),
    ]
    for call in calls:
        with pytest.raises(sbbox.AuthenticationError) as e:
            call()
        err = e.value
        _assert_clean(err, also_absent=token)
        assert err.detail == {
            "detail": "token refused: [redacted]",
            "seen": ["[redacted]", {"k": "gsk-REDACTED"}],
        }
        assert err.headers["www-authenticate"] == 'Bearer token="[redacted]"'
        assert err.message.startswith("token refused: [redacted] (the OIDC token was refused")
    with pytest.raises(sbbox.ServerError) as e2:
        sbbox.oidc.exchange(token, base_url=BASE, transport=httpx.MockTransport(plain))
    _assert_clean(e2.value, also_absent=token)
    assert e2.value.body == "busy [redacted] gsk-REDACTED"


async def test_async_keyless_exchange_error_is_redacted() -> None:
    token = "oidc.jwt.token-value"

    async def h(req: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"detail": f"no: {token} {_OTHER}"}, headers={"X-Echo": token})

    with pytest.raises(sbbox.AuthenticationError) as e:
        await sbbox.oidc.aexchange(token, base_url=BASE, transport=httpx.MockTransport(h))
    _assert_clean(e.value, also_absent=token)
    async with sbbox.AsyncClient.from_oidc(token, base_url=BASE, transport=httpx.MockTransport(h)) as c:
        with pytest.raises(sbbox.AuthenticationError) as e2:
            await c.regions()
        _assert_clean(e2.value, also_absent=token)


def test_a_response_without_a_credential_is_carried_byte_for_byte(api: MockAPI, client: sbbox.Client) -> None:
    raw = '{"detail":  {"code": "sb_box_spec_limit", "message": "gsk is not a key; nor is gsk_x",\n "n": [1, 2.50, null]}}'
    hdrs = [("Content-Type", "application/json"), ("X-Multi", "a"), ("X-Multi", "b"), ("X-Odd", "  gsk  -x ")]

    def h(_r: httpx.Request) -> httpx.Response:
        return httpx.Response(409, content=raw.encode(), headers=hdrs)

    api.routes[("POST", "/sandboxes")] = h
    api.routes[("GET", f"{SB}/files/stream")] = h
    api.routes[("POST", f"{SB}/sse/exec")] = h
    sb = client.sandboxes.ref("sbx-abc123")
    calls: List[Callable[[], Any]] = [
        lambda: client.sandboxes.create(),
        lambda: list(sb.files.read_stream("/f")),
        lambda: list(sb.exec_stream("x")),
    ]
    for call in calls:
        with pytest.raises(sbbox.LimitError) as e:
            call()
        err = e.value
        assert err.body == raw and err.body.encode() == raw.encode()
        assert err.detail == json.loads(raw) and err.code == "sb_box_spec_limit"
        assert err.headers.get_list("x-multi") == ["a", "b"] and err.headers["x-odd"] == "  gsk  -x "
        assert err.message == "gsk is not a key; nor is gsk_x"


def test_template_build_error_is_redacted(api: MockAPI, client: sbbox.Client) -> None:
    api.routes[("GET", "/templates/tpl-bad")] = lambda _r: _json(
        200, dict(TPL, id="tpl-bad", status="error", buildError=f"step 3: echo {_OTHER} failed")
    )
    with pytest.raises(sbbox.TemplateBuildError) as e:
        client.templates.wait_ready("tpl-bad")
    err = e.value
    assert err.build_error == "step 3: echo gsk-REDACTED failed" == err.template.build_error
    assert _OTHER not in str(err) + repr(err) + repr(err.template.raw) + repr(vars(err))
    assert err.template.id == "tpl-bad" and err.template.status == "error"


def test_redact_helpers() -> None:
    from sbbox.errors import redact, redact_value

    assert redact("no secret here") == "no secret here"
    assert redact("a gsk-abc.DEF_1-2 b") == "a gsk-REDACTED b"
    assert redact("tok abcdefgh-1 end", ["abcdefgh-1"]) == "tok [redacted] end"
    assert redact("short ab stays", ["ab"]) == "short ab stays"  # too short to be a credential
    value = {"gsk-key-name": ["gsk-a", ("gsk-b", 1)], "n": 1.5, "t": True, "z": None}
    assert redact_value(value) == {
        "gsk-key-name": ["gsk-REDACTED", ["gsk-REDACTED", 1]],
        "n": 1.5,
        "t": True,
        "z": None,
    }
    same = {"a": [1, "x", {"b": None}]}
    assert redact_value(same) == same
