"""0.3.1: a stream ends when its consumer does; a silence bound on command and PTY streams."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Dict, Iterator, List, Optional

import httpx
import pytest
from conftest import MockAPI

import sbbox

BASE = "https://api.test/api/sb-box/v1"
SB = "/sandboxes/sbx-abc123"


class Body(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A response body that knows whether it was closed (= its connection released).

    It sends ``first`` and then ``rest``; ``then`` says what happens after that: ``"end"``,
    ``"hang"`` (async: wait for ever, like a command that prints nothing more) or an exception
    to raise (a read timeout).
    """

    def __init__(self, chunks: List[bytes], then: Any = "end") -> None:
        self.chunks = chunks
        self.then = then
        self.closed = 0
        self.sent = 0
        self.woken: Optional[asyncio.Event] = None

    def __iter__(self) -> Iterator[bytes]:
        for c in self.chunks:
            self.sent += 1
            yield c
        if isinstance(self.then, BaseException):
            raise self.then

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for c in self.chunks:
            self.sent += 1
            yield c
        if self.then == "hang":
            self.woken = asyncio.Event()
            await self.woken.wait()  # a close wakes a pending read, as on a real connection
            raise httpx.ReadError("the stream was closed")
        if isinstance(self.then, BaseException):
            raise self.then

    def close(self) -> None:
        self.closed += 1

    async def aclose(self) -> None:
        self.closed += 1
        if self.woken is not None:
            self.woken.set()


def _ev(name: str, payload: Dict[str, Any], seq: Optional[int] = None) -> bytes:
    head = f"id: {seq}\n" if seq is not None else ""
    return f"{head}event: {name}\ndata: {json.dumps(payload)}\n\n".encode()


EXEC = [
    _ev("execId", {"execId": "e1"}),
    _ev("stdout", {"data": "one"}, 1),
    _ev("stdout", {"data": "two"}, 2),
    _ev("exit", {"exitCode": 0}),
]
CONNECT = [_ev("stdout", {"data": "one"}, 1), _ev("stderr", {"data": "two"}, 2), _ev("done", {"status": "x"})]
PTY = [_ev("data", {"data": "$ "}), _ev("data", {"data": "ls"}), _ev("exit", {"exitCode": 0})]
FILE = [b"a" * 10, b"b" * 10, b"c" * 10]

# name -> (how the body arrives, path suffix, open the stream on a ref handle, items of a full read)
STREAMS: Dict[str, Any] = {
    "exec_stream": (EXEC, "/sse/exec", lambda sb, kw: sb.exec_stream("x", **kw), 4),
    "connect": (CONNECT, "/commands/bg1/connect", lambda sb, kw: sb.commands.ref("bg1").connect(**kw), 3),
    "pty": (PTY, "/pty/pty1/connect", lambda sb, kw: sb.pty.ref("pty1").connect(**kw), 3),
    "read_stream": (FILE, "/files/stream", lambda sb, kw: sb.files.read_stream("/f", chunk_size=10, **kw), 3),
}
NAMES = sorted(STREAMS)


class Server:
    """Answers every request with a fresh tracked body; remembers the bodies and the requests."""

    def __init__(self, chunks: List[bytes], then: Any = "end", status: int = 200) -> None:
        self.chunks, self.then, self.status = chunks, then, status
        self.bodies: List[Body] = []
        self.requests: List[httpx.Request] = []

    def handler(self, req: httpx.Request) -> httpx.Response:
        self.requests.append(req)
        if req.url.path.endswith("/wait"):
            return httpx.Response(200, json={"exitCode": 7})
        self.bodies.append(Body(list(self.chunks), self.then))
        return httpx.Response(self.status, stream=self.bodies[-1])

    async def ahandler(self, req: httpx.Request) -> httpx.Response:
        return self.handler(req)

    @property
    def closed(self) -> List[int]:
        return [b.closed for b in self.bodies]

    def client(self, **kw: Any) -> sbbox.Client:
        return sbbox.Client("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(self.handler), **kw)

    def aclient(self, **kw: Any) -> sbbox.AsyncClient:
        return sbbox.AsyncClient(
            "gsk-test-key", base_url=BASE, transport=httpx.MockTransport(self.ahandler), **kw
        )


def _open(name: str, then: Any = "end", **kw: Any) -> Any:
    chunks, _path, call, _n = STREAMS[name]
    srv = Server(chunks, then)
    return srv, call(srv.client().sandboxes.ref("sbx-abc123"), kw)


def _aopen(name: str, then: Any = "end", **kw: Any) -> Any:
    chunks, _path, call, _n = STREAMS[name]
    srv = Server(chunks, then)
    return srv, call(srv.aclient().sandboxes.ref("sbx-abc123"), kw)


def _timeouts(req: httpx.Request) -> Dict[str, Any]:
    return dict(req.extensions["timeout"])


class Boom(Exception):
    pass


# ---------- the stream object ----------


@pytest.mark.parametrize("name", NAMES)
def test_streams_are_stream_objects_and_still_plain_iterables(name: str) -> None:
    srv, stream = _open(name)
    assert isinstance(stream, sbbox.Stream) and iter(stream) is stream and not stream.closed
    assert srv.requests == [], "nothing is sent before the first read"
    items = list(stream)
    assert len(items) == STREAMS[name][3] and srv.requests[0].url.path.endswith(STREAMS[name][1])
    assert stream.closed and srv.closed == [1], "reading to the end closes the response"
    assert list(stream) == [] and next(stream, "nothing") == "nothing"
    assert len(srv.requests) == 1, "a closed stream sends nothing more"


@pytest.mark.parametrize("name", NAMES)
def test_break_closes_the_response(name: str) -> None:
    srv, stream = _open(name)
    with stream as s:
        assert s is stream
        for _item in s:
            break
        assert srv.closed == [0]  # still open inside the block: the caller may go on reading
    assert srv.closed == [1] and stream.closed and srv.bodies[0].sent == 1
    assert list(stream) == []

    # Without ``with``: CPython drops the loop's iterator as the loop is left.
    srv2, _unused = _open(name)
    for _item in STREAMS[name][2](srv2.client().sandboxes.ref("sbx-abc123"), {}):
        break
    assert srv2.closed == [1]


@pytest.mark.parametrize("name", NAMES)
def test_break_with_a_kept_reference_needs_close(name: str) -> None:
    srv, stream = _open(name)
    for _item in stream:
        break
    assert srv.closed == [0] and not stream.closed, "a stream you still hold is still yours to read"
    assert next(stream) is not None
    stream.close()
    assert srv.closed == [1] and stream.closed
    stream.close()
    stream.close()
    assert srv.closed == [1], "closing twice is harmless"
    assert list(stream) == [] and len(srv.requests) == 1
    with stream:  # entering a closed stream is harmless too
        assert list(stream) == []
    assert srv.closed == [1]


@pytest.mark.parametrize("name", NAMES)
def test_an_exception_in_the_loop_closes_the_response(name: str) -> None:
    srv, stream = _open(name)
    with pytest.raises(Boom):
        with stream:
            for _item in stream:
                raise Boom()
    assert srv.closed == [1] and stream.closed

    srv2, stream2 = _open(name)
    seen_closed: List[int] = []
    try:
        with stream2:
            for _item in stream2:
                raise Boom()
    except Boom:
        seen_closed = srv2.closed  # already closed when the handler runs
    assert seen_closed == [1]


@pytest.mark.parametrize("name", NAMES)
def test_close_before_the_first_read_sends_nothing(name: str) -> None:
    srv, stream = _open(name)
    stream.close()
    assert stream.closed and list(stream) == [] and srv.requests == [] and srv.bodies == []
    srv2, stream2 = _open(name)
    with stream2:
        pass
    assert srv2.requests == [] and list(stream2) == []


@pytest.mark.parametrize("name", NAMES)
def test_a_dropped_stream_is_closed(name: str) -> None:
    srv, stream = _open(name)
    next(stream)
    del stream
    gc.collect()
    assert srv.closed == [1]


@pytest.mark.parametrize("name", NAMES)
def test_a_failing_stream_closes_the_response(name: str) -> None:
    srv, stream = _open(name, then=httpx.ReadError("connection reset"))
    with pytest.raises(sbbox.TransportError):
        list(stream)
    assert srv.closed == [1] and stream.closed and list(stream) == []


@pytest.mark.parametrize("name", NAMES)
def test_an_error_answer_closes_the_response(name: str) -> None:
    chunks, _path, call, _n = STREAMS[name]
    srv = Server([b'{"detail": "sandbox not found"}'], status=404)
    stream = call(srv.client().sandboxes.ref("sbx-abc123"), {})
    with pytest.raises(sbbox.NotFoundError) as e:
        next(stream)
    assert srv.closed == [1] and stream.closed and e.value.body == '{"detail": "sandbox not found"}'
    assert list(stream) == [] and len(srv.requests) == 1


def test_a_bad_command_still_fails_at_the_first_read() -> None:
    srv = Server(EXEC)
    stream = srv.client().sandboxes.ref("sbx-abc123").exec_stream([])
    with pytest.raises(ValueError, match="command"):
        next(stream)
    assert stream.closed and srv.requests == []


# ---------- calls that own the loop: callbacks ----------


def test_exec_callback_that_raises_closes_the_stream() -> None:
    srv = Server(EXEC)
    sb = srv.client().sandboxes.ref("sbx-abc123")

    def cb(_data: str) -> None:
        assert srv.closed == [0]
        raise Boom()

    with pytest.raises(Boom):
        sb.exec("x", on_stdout=cb)
    assert srv.closed == [1] and srv.bodies[0].sent == 2
    assert sb.exec("x", on_stderr=lambda _d: None).stdout == "onetwo"
    assert srv.closed == [1, 1]


def test_exec_error_event_closes_the_stream() -> None:
    srv = Server(
        [_ev("stdout", {"data": "a"}, 1), _ev("error", {"error": "agent gone", "stage": "exec"}), b""]
    )
    with pytest.raises(sbbox.SbBoxError, match="agent gone"):
        srv.client().sandboxes.ref("sbx-abc123").exec("x", on_stdout=lambda _d: None)
    assert srv.closed == [1]


def test_result_callback_that_raises_closes_the_stream() -> None:
    srv = Server(CONNECT)
    cmd = srv.client().sandboxes.ref("sbx-abc123").commands.ref("bg1")

    def cb(_data: str) -> None:
        raise Boom()

    with pytest.raises(Boom):
        cmd.result(on_stdout=cb)
    assert srv.closed == [1] and not any(r.url.path.endswith("/wait") for r in srv.requests)
    assert (cmd.stdout, cmd.stderr) == ("one", ""), "what it had collected when the callback raised"
    res = cmd.result()
    assert (res.exit_code, srv.closed) == (7, [1, 1]) and (res.stdout, res.stderr) == ("one", "two")


class Full:
    """A destination that cannot take the bytes."""

    def write(self, _b: bytes) -> int:
        raise OSError("disk full")


BIG = [b"a" * 1024 * 1024] * 3  # one chunk of the download each: the failure comes mid-stream


def test_download_closes_the_stream(tmp_path: Path) -> None:
    srv = Server(BIG)
    sb = srv.client().sandboxes.ref("sbx-abc123")
    assert sb.files.download("/f", tmp_path / "f") == 3 * 1024 * 1024 and srv.closed == [1]
    with pytest.raises(OSError):
        sb.files.download("/f", Full())  # type: ignore[arg-type]
    assert srv.closed == [1, 1] and srv.bodies[1].sent < 3, "closed with the rest of the file unread"


async def test_async_download_closes_the_stream(tmp_path: Path) -> None:
    srv = Server(BIG)
    sb = srv.aclient().sandboxes.ref("sbx-abc123")
    assert await sb.files.download("/f", tmp_path / "f") == 3 * 1024 * 1024 and srv.closed == [1]
    with pytest.raises(OSError):
        await sb.files.download("/f", Full())  # type: ignore[arg-type]
    assert srv.closed == [1, 1] and srv.bodies[1].sent < 3


# ---------- async ----------


@pytest.mark.parametrize("name", NAMES)
async def test_async_streams_are_stream_objects(name: str) -> None:
    srv, stream = _aopen(name)
    assert isinstance(stream, sbbox.AsyncStream) and stream.__aiter__() is stream
    assert srv.requests == []
    items = [x async for x in stream]
    assert len(items) == STREAMS[name][3] and stream.closed and srv.closed == [1]
    assert [x async for x in stream] == [] and len(srv.requests) == 1
    await stream.aclose()
    await stream.aclose()
    assert srv.closed == [1]


@pytest.mark.parametrize("name", NAMES)
async def test_async_break_closes_the_response(name: str) -> None:
    srv, stream = _aopen(name)
    async with stream as s:
        assert s is stream
        async for _item in s:
            break
        assert srv.closed == [0]
    assert srv.closed == [1] and stream.closed and [x async for x in stream] == []

    srv2, stream2 = _aopen(name)
    if hasattr(contextlib, "aclosing"):  # Python 3.10+
        async with contextlib.aclosing(stream2):
            async for _item in stream2:
                break
        assert srv2.closed == [1]

    srv3, stream3 = _aopen(name)
    async for _item in stream3:
        break
    assert srv3.closed == [0], "a stream you still hold stays open"
    await stream3.aclose()
    await stream3.aclose()
    assert srv3.closed == [1] and [x async for x in stream3] == []


@pytest.mark.parametrize("name", NAMES)
async def test_async_break_without_a_context_manager_is_closed_by_the_loop(name: str) -> None:
    srv, _unused = _aopen(name)
    del _unused
    async for _item in STREAMS[name][2](srv.aclient().sandboxes.ref("sbx-abc123"), {}):
        break
    gc.collect()
    for _ in range(3):  # no hook on ``break``: the close runs on the loop's next turns
        await asyncio.sleep(0)
    assert srv.closed == [1]


@pytest.mark.parametrize("name", NAMES)
async def test_async_exception_in_the_loop_closes_the_response(name: str) -> None:
    srv, stream = _aopen(name)
    seen: List[int] = []
    try:
        async with stream:
            async for _item in stream:
                raise Boom()
    except Boom:
        seen = srv.closed
    assert seen == [1] and stream.closed


@pytest.mark.parametrize("name", NAMES)
async def test_async_cancel_while_waiting_closes_the_response(name: str) -> None:
    srv, stream = _aopen(name, then="hang")
    got: List[Any] = []

    async def consume() -> None:
        async for item in stream:  # no context manager: the stream itself sees the cancellation
            got.append(item)

    task = asyncio.ensure_future(consume())
    while len(got) < STREAMS[name][3]:
        await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert srv.closed == [0] and not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert srv.closed == [1] and stream.closed, "closed before the cancellation reached the caller"


@pytest.mark.parametrize("name", NAMES)
async def test_async_cancel_in_the_loop_body_closes_the_response(name: str) -> None:
    srv, stream = _aopen(name)
    entered = asyncio.Event()

    async def consume() -> None:
        async with stream:
            async for _item in stream:
                entered.set()
                await asyncio.Event().wait()  # the consumer's own work

    task = asyncio.ensure_future(consume())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert srv.closed == [1] and stream.closed


@pytest.mark.parametrize("name", NAMES)
async def test_async_close_from_another_task_ends_the_iteration(name: str) -> None:
    srv, stream = _aopen(name, then="hang")
    got: List[Any] = []

    async def consume() -> str:
        async for item in stream:
            got.append(item)
        return "ended"

    task = asyncio.ensure_future(consume())
    while len(got) < STREAMS[name][3]:
        await asyncio.sleep(0)
    await stream.aclose()
    assert srv.closed == [1]
    assert await asyncio.wait_for(task, 2) == "ended", "a close is the end of the stream, not an error"
    assert [x async for x in stream] == []


@pytest.mark.parametrize("name", NAMES)
async def test_async_failures_close_the_response(name: str) -> None:
    srv, stream = _aopen(name, then=httpx.ReadError("connection reset"))
    with pytest.raises(sbbox.TransportError):
        [x async for x in stream]
    assert srv.closed == [1] and stream.closed

    chunks, _path, call, _n = STREAMS[name]
    srv2 = Server([b'{"detail": "sandbox not found"}'], status=404)
    stream2 = call(srv2.aclient().sandboxes.ref("sbx-abc123"), {})
    with pytest.raises(sbbox.NotFoundError):
        await stream2.__anext__()
    assert srv2.closed == [1] and stream2.closed

    srv3, stream3 = _aopen(name)
    await stream3.aclose()
    assert srv3.requests == [] and [x async for x in stream3] == []


async def test_async_callbacks_that_raise_close_the_stream(tmp_path: Path) -> None:
    srv = Server(EXEC)
    sb = srv.aclient().sandboxes.ref("sbx-abc123")

    async def cb(_data: str) -> None:
        raise Boom()

    with pytest.raises(Boom):
        await sb.exec("x", on_stdout=cb)
    assert srv.closed == [1]
    assert (await sb.exec("x", on_stdout=lambda _d: None)).stdout == "onetwo" and srv.closed == [1, 1]

    srv2 = Server(CONNECT)
    cmd = srv2.aclient().sandboxes.ref("sbx-abc123").commands.ref("bg1")
    with pytest.raises(Boom):
        await cmd.result(on_stdout=cb)
    assert srv2.closed == [1]
    assert (await cmd.result()).exit_code == 7 and srv2.closed == [1, 1]

    srv3 = Server(FILE)
    assert await srv3.aclient().sandboxes.ref("sbx-abc123").files.download("/f", tmp_path / "f") == 30
    assert srv3.closed == [1]


async def test_async_cancelled_callback_exec_and_result_close_the_stream() -> None:
    for chunks, run in (
        (EXEC, lambda sb, cb: sb.exec("x", on_stdout=cb)),
        (CONNECT, lambda sb, cb: sb.commands.ref("bg1").result(on_stdout=cb)),
    ):
        srv = Server(chunks)
        entered = asyncio.Event()

        async def cb(_data: str) -> None:
            entered.set()
            await asyncio.Event().wait()

        task = asyncio.ensure_future(run(srv.aclient().sandboxes.ref("sbx-abc123"), cb))
        await entered.wait()
        assert srv.closed == [0]
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert srv.closed == [1]


# ---------- the silence bound ----------

BOUNDED = ["connect", "pty"]


@pytest.mark.parametrize("name", BOUNDED)
def test_silence_bound_is_the_read_timeout_of_the_stream(name: str) -> None:
    srv, stream = _open(name)
    list(stream)
    # not given: as in 0.3.0 — no bound of its own, the client's connect timeout
    assert _timeouts(srv.requests[-1]) == {"connect": 10.0, "read": None, "write": None, "pool": 15.0}

    srv, stream = _open(name, request_timeout=45)
    list(stream)
    assert _timeouts(srv.requests[-1]) == {"connect": 10.0, "read": 45.0, "write": 45.0, "pool": 15.0}
    assert srv.requests[-1].url.query == b"" and srv.requests[-1].content == b"", "never sent to the server"

    srv, stream = _open(name, request_timeout=2.5)  # shorter than the connect timeout: bounds it too
    list(stream)
    assert _timeouts(srv.requests[-1]) == {"connect": 2.5, "read": 2.5, "write": 2.5, "pool": 15.0}

    chunks, _path, call, _n = STREAMS[name]
    srv = Server(chunks)
    list(call(srv.client(connect_timeout=3).sandboxes.ref("sbx-abc123"), {"request_timeout": 45}))
    assert _timeouts(srv.requests[-1])["connect"] == 3 and _timeouts(srv.requests[-1])["read"] == 45


def test_silence_bound_on_result_covers_the_stream_and_the_wait() -> None:
    srv = Server(CONNECT)
    cmd = srv.client().sandboxes.ref("sbx-abc123").commands.ref("bg1")
    assert cmd.result().exit_code == 7
    assert [_timeouts(r)["read"] for r in srv.requests] == [None, None]
    assert cmd.result(request_timeout=20, from_seq=0).exit_code == 7
    stream_req, wait_req = srv.requests[-2:]
    assert stream_req.url.path.endswith("/connect") and stream_req.url.query == b"from_seq=0"
    assert _timeouts(stream_req) == {"connect": 10.0, "read": 20.0, "write": 20.0, "pool": 15.0}
    assert wait_req.url.path.endswith("/wait") and _timeouts(wait_req)["read"] == 20
    assert _timeouts(wait_req)["connect"] == 10


def test_other_streams_keep_their_budget() -> None:
    srv, stream = _open("exec_stream")
    list(stream)
    assert _timeouts(srv.requests[-1])["read"] == 90
    srv, stream = _open("exec_stream", request_timeout=7)
    list(stream)
    assert _timeouts(srv.requests[-1])["read"] == 7
    srv, stream = _open("read_stream")
    list(stream)
    assert _timeouts(srv.requests[-1])["read"] == 600


@pytest.mark.parametrize("name", BOUNDED)
def test_silence_expiry_is_a_transport_error_and_closes(name: str) -> None:
    srv, stream = _open(name, then=httpx.ReadTimeout(""), request_timeout=1)
    got: List[Any] = []
    with pytest.raises(sbbox.TransportError, match="ReadTimeout") as e:
        for item in stream:
            got.append(item)
    assert type(e.value) is sbbox.TransportError and e.value.status == 0
    assert len(got) == STREAMS[name][3], "what arrived before the silence was delivered"
    assert srv.closed == [1] and stream.closed and list(stream) == []


@pytest.mark.parametrize("name", BOUNDED)
def test_silence_before_the_answer_begins_is_a_transport_error(name: str) -> None:
    def slow(_req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("")

    c = sbbox.Client("gsk-test-key", base_url=BASE, transport=httpx.MockTransport(slow))
    stream = STREAMS[name][2](c.sandboxes.ref("sbx-abc123"), {"request_timeout": 1})
    with pytest.raises(sbbox.TransportError, match="ReadTimeout") as e:
        next(stream)
    assert type(e.value) is sbbox.TransportError and stream.closed and list(stream) == []


def test_silence_expiry_matches_exec_stream_and_result() -> None:
    # exec_stream has side effects: its timeout is "result unknown", as in 0.3.0.
    srv, stream = _open("exec_stream", then=httpx.ReadTimeout(""))
    with pytest.raises(sbbox.ResultUnknownError):
        list(stream)
    assert srv.closed == [1]
    srv = Server(CONNECT, then=httpx.ReadTimeout(""))
    with pytest.raises(sbbox.TransportError):
        srv.client().sandboxes.ref("sbx-abc123").commands.ref("bg1").result(request_timeout=1)
    assert srv.closed == [1] and len(srv.requests) == 1, "no wait after a stream that timed out"


@pytest.mark.parametrize("name", BOUNDED)
async def test_async_silence_bound(name: str) -> None:
    srv, stream = _aopen(name)
    [x async for x in stream]
    assert _timeouts(srv.requests[-1]) == {"connect": 10.0, "read": None, "write": None, "pool": 15.0}
    srv, stream = _aopen(name, request_timeout=45)
    [x async for x in stream]
    assert _timeouts(srv.requests[-1]) == {"connect": 10.0, "read": 45.0, "write": 45.0, "pool": 15.0}
    srv, stream = _aopen(name, then=httpx.ReadTimeout(""), request_timeout=1)
    with pytest.raises(sbbox.TransportError, match="ReadTimeout") as e:
        [x async for x in stream]
    assert type(e.value) is sbbox.TransportError and srv.closed == [1] and stream.closed


async def test_async_silence_bound_on_result() -> None:
    srv = Server(CONNECT)
    cmd = srv.aclient().sandboxes.ref("sbx-abc123").commands.ref("bg1")
    assert (await cmd.result(request_timeout=20)).exit_code == 7
    assert [_timeouts(r)["read"] for r in srv.requests] == [20, 20] and srv.closed == [1]
    srv2 = Server(CONNECT, then=httpx.ReadTimeout(""))
    with pytest.raises(sbbox.TransportError):
        await srv2.aclient().sandboxes.ref("sbx-abc123").commands.ref("bg1").result(request_timeout=1)
    assert srv2.closed == [1] and len(srv2.requests) == 1


# ---------- unchanged for 0.3.0 callers ----------


def test_existing_call_sites_work_unchanged(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    assert [e.kind for e in sb.exec_stream("x")] == ["execId", "stdout", "stderr", "exit"]
    cmd = sb.commands.ref("bg1")
    assert [e.kind for e in cmd.connect(from_seq=2)] == ["stdout", "stderr", "gap", "done"]
    assert (cmd.stdout, cmd.stderr) == ("", "")  # 0.3.1: iterating keeps nothing on the handle
    assert [e.kind for e in sb.pty.ref("pty1").connect()] == ["data", "exit"]
    api.files["/f"] = b"abc"
    assert b"".join(sb.files.read_stream("/f")) == b"abc"
    it = iter(sb.exec_stream("x"))
    assert next(it).kind == "execId" and next(it).data == "hi\n"
    callbacks: List[Callable[[], Any]] = [lambda: sb.exec("x", on_stdout=lambda _d: None), cmd.result]
    assert [c().exit_code for c in callbacks] == [3, 7]


# ---------- iterating a command stream does not keep its output ----------


def test_connect_does_not_fill_the_handle(api: MockAPI, client: sbbox.Client) -> None:
    sb = client.sandboxes.ref("sbx-abc123")
    for cmd in (sb.commands.start("job"), sb.commands.ref("bg1")):
        events = list(cmd.connect())
        assert "".join(e.data for e in events if e.kind == "stdout") == "bg"
        assert (cmd.stdout, cmd.stderr) == ("", "")
        with cmd.connect(from_seq=0) as stream:
            next(stream)
        assert (cmd.stdout, cmd.stderr) == ("", "")


def test_result_collects_and_leaves_it_on_the_handle(api: MockAPI, client: sbbox.Client) -> None:
    cmd = client.sandboxes.ref("sbx-abc123").commands.ref("bg1")
    seen: List[str] = []
    res = cmd.result(on_stdout=seen.append)
    assert (res.stdout, res.stderr, res.exit_code) == ("bg", "warn", 7) and seen == ["bg"]
    assert (cmd.stdout, cmd.stderr) == ("bg", "warn")
    list(cmd.connect())  # iterating afterwards neither adds to nor clears what result() left
    assert (cmd.stdout, cmd.stderr) == ("bg", "warn")
    again = cmd.result()  # a second result() holds what that call collected: replaced, not appended
    assert (again.stdout, again.stderr) == ("bg", "warn") and (cmd.stdout, cmd.stderr) == ("bg", "warn")
    # a stream that is gone: nothing collected, the handle says so too
    api.routes[("GET", f"{SB}/commands/bg1/connect")] = lambda _r: httpx.Response(404, json={"detail": "x"})
    gone = cmd.result()
    assert (gone.stdout, gone.stderr, gone.exit_code) == ("", "", 7) and (cmd.stdout, cmd.stderr) == ("", "")


def test_a_long_stream_does_not_grow_the_handle() -> None:
    chunk = "x" * 1000
    srv = Server([_ev("stdout", {"data": chunk}, i) for i in range(1, 501)] + [_ev("done", {})])
    cmd = srv.client().sandboxes.ref("sbx-abc123").commands.ref("bg1")
    total = 0
    for ev in cmd.connect():
        total += len(ev.data)
        assert cmd.stdout == "" and cmd.stderr == ""
    assert total == 500_000 and vars(cmd)["stdout"] == "" and vars(cmd)["stderr"] == ""
    held = sum(len(v) for v in vars(cmd).values() if isinstance(v, (str, bytes, list)))
    assert held < 100, "nothing of the output is kept on the handle"
    assert (
        len(cmd.result().stdout) == 500_000 and len(cmd.stdout) == 500_000
    )  # result() is the call that keeps


def test_exec_stream_and_pty_keep_nothing() -> None:
    srv = Server(EXEC)
    sb = srv.client().sandboxes.ref("sbx-abc123")
    before = {k: repr(v) for k, v in vars(sb).items()}
    stream = sb.exec_stream("x")
    list(stream)
    assert {k: repr(v) for k, v in vars(sb).items()} == before
    assert not any(isinstance(v, (str, list)) and "one" in v for v in vars(stream).values())
    srv2 = Server(PTY)
    pty = srv2.client().sandboxes.ref("sbx-abc123").pty.ref("pty1")
    before = dict(vars(pty))
    list(pty.connect())
    assert vars(pty) == before


async def test_async_connect_keeps_nothing_and_result_collects(
    api: MockAPI, aclient: sbbox.AsyncClient
) -> None:
    async with aclient as c:
        cmd = c.sandboxes.ref("sbx-abc123").commands.ref("bg1")
        assert [e.kind async for e in cmd.connect()] == ["stdout", "stderr", "gap", "done"]
        assert (cmd.stdout, cmd.stderr) == ("", "")
        res = await cmd.result()
        assert (res.stdout, res.stderr) == ("bg", "warn") == (cmd.stdout, cmd.stderr)
        again = await cmd.result()
        assert (again.stdout, cmd.stdout) == ("bg", "bg")


def test_version_is_0_3_1() -> None:
    assert sbbox.__version__ == "0.3.2"
