"""0.2: transport options, streaming files, grow_disk / migrate, callback exec, result-unknown."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any, AsyncIterator, Dict, Iterator, List

import httpx
import pytest
from conftest import SBX, MockAPI, _json, _sse

import sbbox
from sbbox._client import DEFAULT_LIMITS, DEFAULT_LONG_LIMITS

BASE = "https://api.test/api/sb-box/v1"


@pytest.fixture(autouse=True)
def _no_real_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sbbox._client.time.sleep", lambda _s: None)


def _client(api: MockAPI, **kw: Any) -> sbbox.Client:
    return sbbox.Client("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(api.handler), **kw)


def _timeouts(req: httpx.Request) -> Dict[str, Any]:
    return dict(req.extensions["timeout"])


# ---------- transport ----------


def test_default_headers_ride_every_request(api: MockAPI) -> None:
    c = _client(api, default_headers={"X-Trace": "t-1"})
    c.sandboxes.get("sbx-abc123").exec("echo hi")
    assert [r.headers["x-trace"] for r in api.requests] == ["t-1", "t-1"]
    assert api.last.headers["x-api-key"] == "gsk-test-key"


@pytest.mark.parametrize("name", ["X-Api-Key", "user-agent"])
def test_default_headers_cannot_replace_sdk_headers(name: str) -> None:
    with pytest.raises(ValueError, match="default_headers"):
        sbbox.Client("gsk-test-key", default_headers={name: "x"})


def test_auth_hook_runs_on_every_request(api: MockAPI) -> None:
    class Stamp(httpx.Auth):
        def __init__(self) -> None:
            self.n = 0

        def auth_flow(self, request: httpx.Request) -> Iterator[httpx.Request]:
            self.n += 1
            request.headers["X-Stamp"] = str(self.n)
            yield request

    c = _client(api, auth=Stamp())
    sb = c.sandboxes.get("sbx-abc123")
    sb.files.list("/tmp")
    assert [r.headers["x-stamp"] for r in api.requests] == ["1", "2"]


def test_two_pools_by_default_and_sized_by_limits() -> None:
    c = sbbox.Client("gsk-test-key")
    assert c._http._long is not c._http._http
    assert c._http._http._transport._pool._max_connections == DEFAULT_LIMITS.max_connections  # type: ignore[attr-defined]
    assert c._http._long._transport._pool._max_connections == DEFAULT_LONG_LIMITS.max_connections  # type: ignore[attr-defined]
    c.close()
    c = sbbox.Client(
        "gsk-test-key", limits=httpx.Limits(max_connections=7), long_limits=httpx.Limits(max_connections=9)
    )
    assert c._http._http._transport._pool._max_connections == 7  # type: ignore[attr-defined]
    assert c._http._long._transport._pool._max_connections == 9  # type: ignore[attr-defined]
    c.close()


def test_limits_are_refused_next_to_your_own_transport(api: MockAPI) -> None:
    t = httpx.MockTransport(api.handler)
    for kw in (
        {"transport": t, "limits": httpx.Limits(max_connections=1)},
        {"transport": t, "long_limits": httpx.Limits(max_connections=1)},
        {"long_transport": t, "long_limits": httpx.Limits(max_connections=1)},
    ):
        with pytest.raises(ValueError, match="has no effect"):
            sbbox.Client("gsk-test-key", **kw)  # type: ignore[arg-type]
    sbbox.Client("gsk-test-key", long_transport=t, limits=httpx.Limits(max_connections=1)).close()


def test_long_running_calls_use_the_long_pool() -> None:
    short, long = MockAPI(), MockAPI()
    c = sbbox.Client(
        "gsk-test-key",
        base_url=BASE,
        transport=httpx.MockTransport(short.handler),
        long_transport=httpx.MockTransport(long.handler),
    )
    sb = c.sandboxes.get("sbx-abc123")
    sb.exec("echo hi")
    list(sb.exec_stream("echo hi"))
    sb.files.write("/tmp/a", b"x")
    long.files["/tmp/a"] = b"x"
    sb.files.read("/tmp/a")
    list(sb.files.read_stream("/tmp/a"))
    sb.run_code("1+1")
    bg = sb.commands.start("sleep 1")
    bg.wait()
    list(bg.connect())
    sb.set_timeout(60)
    sb.files.list("/tmp")
    paths = lambda a: sorted({r.url.path.rsplit("/sbx-abc123", 1)[-1] for r in a.requests})  # noqa: E731
    assert paths(long) == [
        "/commands/bg1/connect",
        "/commands/bg1/wait",
        "/exec",
        "/files/stream",
        "/run-code",
        "/sse/exec",
    ]
    assert paths(short) == ["", "/commands/start", "/files/list", "/timeout"]


def test_pool_wait_has_its_own_short_budget(api: MockAPI) -> None:
    c = _client(api)
    sb = c.sandboxes.create(request_timeout=200)
    # 0.3: the budget of a call no longer widens the connect timeout (the client's, 10 s).
    assert _timeouts(api.last) == {"connect": 10, "read": 200, "write": 200, "pool": 15.0}
    sb.commands.start("sleep 1").wait()
    assert _timeouts(api.last)["read"] is None and _timeouts(api.last)["pool"] == 15.0
    c2 = _client(api, pool_timeout=3)
    c2.regions()
    assert _timeouts(api.last)["pool"] == 3


def test_pool_timeout_is_a_distinct_error_and_is_not_retried() -> None:
    calls: List[str] = []

    def h(req: httpx.Request) -> httpx.Response:
        calls.append(req.url.path)
        raise httpx.PoolTimeout("pool full")

    c = sbbox.Client("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(h))
    with pytest.raises(sbbox.PoolTimeoutError) as e:
        c.sandboxes.get("sbx-abc123")  # a GET: retried on other transport errors
    assert isinstance(e.value, sbbox.TransportError) and len(calls) == 1


@pytest.mark.parametrize("call", ["create", "resume", "rollback", "clone", "reset", "migrate"])
def test_boot_calls_take_a_request_timeout(api: MockAPI, call: str) -> None:
    c = _client(api)
    sb = c.sandboxes.get("sbx-abc123")
    api.clone_calls = api.migrate_calls = 5
    if call == "create":
        c.sandboxes.create(request_timeout=200)
    elif call == "migrate":
        sb.migrate("tpl-new", request_timeout=200)
    else:
        getattr(sb, call)(request_timeout=200)
    assert _timeouts(api.last)["read"] == 200
    if call == "create":
        c.sandboxes.create()
    elif call == "migrate":
        sb.migrate("tpl-new")
    else:
        getattr(sb, call)()
    assert _timeouts(api.last)["read"] == 120


# ---------- result unknown ----------


def _failing(exc: Exception) -> sbbox.Client:
    def h(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return _json(200, SBX)
        raise exc

    return sbbox.Client("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(h))


@pytest.mark.parametrize("call", ["exec", "run_code", "exec_stream", "exec_cb"])
def test_a_connection_lost_after_sending_is_result_unknown(call: str) -> None:
    sb = _failing(httpx.ReadError("reset by peer")).sandboxes.get("sbx-abc123")
    with pytest.raises(sbbox.ResultUnknownError):
        if call == "exec":
            sb.exec("make install")
        elif call == "run_code":
            sb.run_code("x = 1")
        elif call == "exec_stream":
            list(sb.exec_stream("make install"))
        else:
            sb.exec("make install", on_stdout=lambda _d: None)


def test_a_connection_never_made_is_a_plain_transport_error() -> None:
    sb = _failing(httpx.ConnectError("refused")).sandboxes.get("sbx-abc123")
    with pytest.raises(sbbox.TransportError) as e:
        sb.exec("make install")
    assert not isinstance(e.value, sbbox.ResultUnknownError)


def test_other_calls_keep_the_plain_transport_error() -> None:
    sb = _failing(httpx.ReadError("reset by peer")).sandboxes.get("sbx-abc123")
    with pytest.raises(sbbox.TransportError) as e:
        sb.set_timeout(60)
    assert not isinstance(e.value, sbbox.ResultUnknownError)


# ---------- files ----------


def test_write_streams_an_open_file_with_its_length(
    api: MockAPI, client: sbbox.Client, tmp_path: Path
) -> None:
    src = tmp_path / "big.bin"
    src.write_bytes(b"ab" * 1_500_000)
    sb = client.sandboxes.get("sbx-abc123")
    with open(src, "rb") as f:
        f.read(2)  # written from the current position
        assert sb.files.write("/data/big.bin", f) == 2_999_998
    assert api.last.headers["content-length"] == "2999998"
    assert api.last.headers["content-type"] == "application/octet-stream"
    assert "transfer-encoding" not in api.last.headers
    assert api.files["/data/big.bin"] == (b"ab" * 1_500_000)[2:]


def test_write_streams_an_iterator(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.get("sbx-abc123")
    assert sb.files.write("/a", iter([b"he", b"llo"])) == 5
    assert api.last.headers["transfer-encoding"] == "chunked" and api.files["/a"] == b"hello"
    assert sb.files.write("/b", iter([b"he", b"llo"]), size=5) == 5
    assert api.last.headers["content-length"] == "5"
    assert sb.files.write("/c", io.BytesIO(b"xyz")) == 3


def test_write_checks_what_the_sandbox_stored(api: MockAPI, client: sbbox.Client) -> None:
    api.routes[("POST", "/sandboxes/sbx-abc123/files/stream")] = _json(200, {"written": 2})
    sb = client.sandboxes.get("sbx-abc123")
    with pytest.raises(sbbox.IncompleteWriteError) as e:
        sb.files.write("/a", b"hello")
    assert (e.value.expected, e.value.written, e.value.path) == (5, 2, "/a")
    with pytest.raises(sbbox.IncompleteWriteError):
        sb.files.write("/a", io.BytesIO(b"hello"))
    assert sb.files.write("/a", iter([b"hello"])) == 2  # length unknown: nothing to compare
    with pytest.raises(ValueError, match="size=4"):
        sb.files.write("/a", b"hello", size=4)
    with pytest.raises(TypeError):
        sb.files.write("/a", 5)  # type: ignore[arg-type]


def test_write_many(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.get("sbx-abc123")
    assert sb.files.write_many({"/a": "x", "/b": b"yz"}) == [1, 2]
    assert sb.files.write_many([("/c", io.BytesIO(b"123"))], user="root") == [3]
    assert (api.files["/a"], api.files["/b"], api.files["/c"]) == (b"x", b"yz", b"123")
    assert "user=root" in str(api.last.url)


def test_read_stream_and_download(api: MockAPI, client: sbbox.Client, tmp_path: Path) -> None:
    api.files["/big"] = b"0123456789" * 10
    sb = client.sandboxes.get("sbx-abc123")
    chunks = list(sb.files.read_stream("/big", chunk_size=30))
    assert [len(c) for c in chunks] == [30, 30, 30, 10] and b"".join(chunks) == api.files["/big"]
    assert sb.files.download("/big", tmp_path / "out.bin") == 100
    assert (tmp_path / "out.bin").read_bytes() == api.files["/big"]
    buf = io.BytesIO()
    assert sb.files.download("/big", buf) == 100 and buf.getvalue() == api.files["/big"]
    with pytest.raises(sbbox.NotFoundError):
        list(sb.files.read_stream("/missing"))


# ---------- resources / migrate / create ----------


def test_grow_disk(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.get("sbx-abc123")
    r = sb.grow_disk(40)
    assert api.last.method == "PATCH" and api.body() == {"diskSizeGB": 40}
    assert r.done and r.applied == {"diskSizeGB": "host+guest"} and sb.disk_size_gb == 40
    r = client.sandboxes.grow_disk("sbx-abc123", 60, apply="later")
    assert api.body() == {"diskSizeGB": 60, "apply": "later"}
    assert not r.done and r.pending == {"diskSizeGB": "guest-resize"}
    with pytest.raises(ValueError):
        sb.grow_disk(40, apply="soon")
    sent = len(api.requests)
    for size in (0, -5):
        with pytest.raises(ValueError):
            sb.grow_disk(size)
    with pytest.raises(ValueError):
        sb.rollback(version=-1)
    with pytest.raises(ValueError):
        client.sandboxes.rollback("sbx-abc123", version=-1)
    assert len(api.requests) == sent  # refused before anything is sent


def test_migrate_waits_out_retry_after(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.get("sbx-abc123")
    m = sb.migrate("tpl-new")
    assert api.migrate_calls == 2 and api.body() == {"templateId": "tpl-new"}
    assert (m.from_template_id, m.to_template_id, m.changed) == (
        "tpl-base",
        "tpl-new",
        ["guestImage", "cpuCount"],
    )
    assert sb.template_id == "tpl-new" and sb.cpu_count == 4
    client.sandboxes.migrate("sbx-abc123", template="bigger")
    assert api.body() == {"templateName": "bigger"}
    for bad in ({}, {"template_id": "a", "template": "b"}):
        with pytest.raises(ValueError):
            sb.migrate(**bad)


def test_create_sends_region(api: MockAPI, client: sbbox.Client) -> None:
    client.sandboxes.create("mine", region="westus2")
    assert api.body() == {"templateName": "mine", "region": "westus2"}
    client.sandboxes.create()
    assert "region" not in api.body()


# ---------- commands ----------


def test_exec_with_callbacks_streams_and_returns_the_result(api: MockAPI, client: sbbox.Client) -> None:
    out: List[str] = []
    err: List[str] = []
    r = client.sandboxes.get("sbx-abc123").exec(["sh", "-c", "x"], on_stdout=out.append, on_stderr=err.append)
    assert api.last.url.path.endswith("/sse/exec") and api.body()["command"] == ["sh", "-c", "x"]
    assert (r.stdout, r.stderr, r.exit_code) == ("hi\n", "warn", 3)
    assert (out, err) == (["hi\n"], ["warn"])
    r = client.sandboxes.get("sbx-abc123").exec("x", on_stderr=err.append)  # one callback is enough
    assert r.stdout == "hi\n"


def test_exec_with_callbacks_maps_stream_errors(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.get("sbx-abc123")
    route = ("POST", "/sandboxes/sbx-abc123/sse/exec")
    api.routes[route] = lambda _r: _sse(
        [("stdout", {"data": "a"}), ("error", {"error": "timed out", "stage": "timeout"})]
    )
    with pytest.raises(sbbox.CommandTimeoutError):
        sb.exec("sleep 99", on_stdout=lambda _d: None)
    api.routes[route] = lambda _r: _sse([("error", {"error": "agent gone", "stage": "exec"})])
    with pytest.raises(sbbox.SbBoxError, match="agent gone") as e:
        sb.exec("x", on_stdout=lambda _d: None)
    assert not isinstance(e.value, sbbox.CommandTimeoutError)
    api.routes[route] = lambda _r: _sse([("stdout", {"data": "a"})])
    with pytest.raises(sbbox.ResultUnknownError):
        sb.exec("x", on_stdout=lambda _d: None)


def test_background_result_collects_output_and_exit_code(api: MockAPI, client: sbbox.Client) -> None:
    bg = client.sandboxes.get("sbx-abc123").commands.start("job")
    seen: List[str] = []
    r = bg.result(on_stdout=seen.append)
    assert (r.stdout, r.stderr, r.exit_code) == ("bg", "warn", 7)
    assert seen == ["bg"] and (bg.stdout, bg.stderr) == ("bg", "warn")
    assert api.last.url.path.endswith("/commands/bg1/wait")


# ---------- async ----------


async def test_async_files_stream_both_ways(api: MockAPI, aclient: sbbox.AsyncClient, tmp_path: Path) -> None:
    sb = await aclient.sandboxes.get("sbx-abc123")

    async def gen() -> AsyncIterator[bytes]:
        yield b"he"
        yield b"llo"

    assert await sb.files.write("/a", gen()) == 5 and api.files["/a"] == b"hello"
    assert await sb.files.write("/b", iter([b"x", b"y"]), size=2) == 2
    src = tmp_path / "f"
    src.write_bytes(b"z" * 2_500_000)
    with open(src, "rb") as f:
        assert await sb.files.write("/c", f) == 2_500_000
    assert api.last.headers["content-length"] == "2500000" and len(api.files["/c"]) == 2_500_000
    assert await sb.files.write_many({"/d": "1", "/e": b"22", "/f": io.BytesIO(b"333")}, concurrency=2) == [
        1,
        2,
        3,
    ]
    chunks = [c async for c in sb.files.read_stream("/c", chunk_size=1_000_000)]
    assert [len(c) for c in chunks] == [1_000_000, 1_000_000, 500_000]
    assert await sb.files.download("/c", tmp_path / "out") == 2_500_000
    assert (tmp_path / "out").read_bytes() == api.files["/c"]
    api.routes[("POST", "/sandboxes/sbx-abc123/files/stream")] = _json(200, {"written": 1})
    with pytest.raises(sbbox.IncompleteWriteError):
        await sb.files.write("/a", b"hello")


async def test_async_exec_callbacks_plain_and_coroutine(api: MockAPI, aclient: sbbox.AsyncClient) -> None:
    sb = await aclient.sandboxes.get("sbx-abc123")
    out: List[str] = []
    err: List[str] = []

    async def on_out(d: str) -> None:
        out.append(d)

    r = await sb.exec("x", on_stdout=on_out, on_stderr=err.append)
    assert (r.stdout, r.stderr, r.exit_code, out, err) == ("hi\n", "warn", 3, ["hi\n"], ["warn"])
    bg = await sb.commands.start("job")
    r = await bg.result(on_stdout=on_out)
    assert (r.stdout, r.exit_code, out[-1]) == ("bg", 7, "bg")


async def test_async_resources_migrate_headers_and_unknown(api: MockAPI) -> None:
    async def h(req: httpx.Request) -> httpx.Response:
        await req.aread()
        return api.handler(req)

    c = sbbox.AsyncClient(
        "gsk-test-key", base_url=BASE, transport=httpx.MockTransport(h), default_headers={"X-Trace": "t"}
    )
    sb = await c.sandboxes.create(region="westus2", request_timeout=200)
    assert api.last.headers["x-trace"] == "t" and _timeouts(api.last)["read"] == 200
    assert json.loads(api.last.content)["region"] == "westus2"
    assert (await sb.grow_disk(40)).done and sb.disk_size_gb == 40
    api.migrate_calls = 5  # past the 503s: the wait itself is covered by the sync test
    assert (await c.sandboxes.migrate("sbx-abc123", "tpl-new")).to_template_id == "tpl-new"
    await c.aclose()

    async def dead(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return _json(200, SBX)
        raise httpx.ReadError("reset")

    c = sbbox.AsyncClient("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(dead))
    sb = await c.sandboxes.get("sbx-abc123")
    with pytest.raises(sbbox.ResultUnknownError):
        await sb.exec("x")
    with pytest.raises(sbbox.ResultUnknownError):
        await sb.exec("x", on_stdout=lambda _d: None)
    await c.aclose()


async def test_async_two_pools_and_pool_timeout() -> None:
    c = sbbox.AsyncClient("gsk-test-key")
    assert c._http._long is not c._http._http
    await c.aclose()

    async def h(req: httpx.Request) -> httpx.Response:
        raise httpx.PoolTimeout("pool full")

    c = sbbox.AsyncClient("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(h))
    with pytest.raises(sbbox.PoolTimeoutError):
        await c.regions()
    await c.aclose()
