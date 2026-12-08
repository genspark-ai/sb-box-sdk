"""HTTP core shared by the sync and async clients: auth, retries, error mapping, SSE."""

from __future__ import annotations

import asyncio
import json
import os
import random
import time
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Iterator, Mapping, Sequence
from typing import Any, Callable, Dict, Generic, List, Optional, Set, TypeVar, Union

import httpx

from ._sse import aiter_sse, iter_sse
from ._version import __version__
from .errors import PoolTimeoutError, ResultUnknownError, TransportError, error_for_response, redact

DEFAULT_BASE_URL = "https://www.genspark.ai/api/sb-box/v1"
USER_AGENT = f"sbbox-python-sdk/{__version__} (+https://www.genspark.ai/sb-box/docs)"

_RETRY_STATUSES = (502, 503, 504)
_BACKOFF = (0.5, 1.0, 2.0)
DEFAULT_CONNECT_TIMEOUT = 10.0
DEFAULT_POOL_TIMEOUT = 15.0
# Short calls (get / list / kill / set_timeout ...) and long-running calls (exec, streams, file
# transfer, wait) ride separate connection pools, so a burst of long commands cannot keep the
# short calls waiting for a connection.
DEFAULT_LIMITS = httpx.Limits(max_connections=100, max_keepalive_connections=20)
DEFAULT_LONG_LIMITS = httpx.Limits(max_connections=200, max_keepalive_connections=20)
FILE_CHUNK = 1024 * 1024


class _NoDeadline:
    """Marker for calls that block for as long as the server does (wait / connect streams)."""

    def __repr__(self) -> str:
        return "NO_DEADLINE"


NO_DEADLINE = _NoDeadline()
RequestTimeout = Union[None, float, _NoDeadline]
Json = Dict[str, Any]
Body = Union[None, Mapping[str, Any], bytes]
# Headers a caller may not replace through ``default_headers`` (the SDK owns them).
_RESERVED_HEADERS = ("x-api-key", "user-agent")


def transport_error(
    method: str, path: str, exc: Optional[BaseException], *, sent: bool = False
) -> TransportError:
    """The SDK error for a request that produced no HTTP response.

    ``sent=True`` marks a call that is never retried because it has side effects (``exec``,
    ``run_code``): when the failure happened after the connection was made, the server may have
    run it, and the caller gets :class:`ResultUnknownError` instead of a plain transport error.
    """
    # A timeout of the transport often has no text of its own: name it.
    msg = f"{method} {path}: {redact(exc) or type(exc).__name__}"
    if isinstance(exc, httpx.PoolTimeout):
        return PoolTimeoutError(
            f"{method} {path}: no free connection in the pool ({redact(exc) or 'pool timeout'})"
        )
    if sent and not isinstance(exc, (httpx.ConnectError, httpx.ConnectTimeout)):
        return ResultUnknownError(msg)
    return TransportError(msg)


def resolve_api_key(api_key: Optional[str]) -> str:
    key = api_key or os.environ.get("SBBOX_API_KEY") or os.environ.get("GSK_API_KEY")
    if not key:
        raise ValueError(
            "SB-Box API key missing: pass api_key=... or set SBBOX_API_KEY (or GSK_API_KEY) in the environment"
        )
    return key.strip()


def resolve_base_url(base_url: Optional[str]) -> str:
    url = base_url or os.environ.get("SBBOX_BASE_URL") or DEFAULT_BASE_URL
    return url.rstrip("/")


def _retry_after(resp: httpx.Response) -> Optional[float]:
    v = resp.headers.get("retry-after")
    if not v:
        return None
    try:
        return float(v)
    except ValueError:
        return None


def merge_body(body: Optional[Mapping[str, Any]], extra: Optional[Mapping[str, Any]]) -> Optional[Json]:
    """The JSON body of a call with the caller's ``extra_body`` merged in.

    A shallow merge of top-level keys; a key present in both takes the caller's value (and a
    ``None`` there is sent as JSON ``null``). A call that sends no body stays without one
    unless ``extra_body`` has keys.
    """
    if not extra:
        return dict(body) if body is not None else None
    out: Json = dict(body or {})
    out.update({str(k): v for k, v in extra.items()})
    return out


def merge_query(params: Optional[Mapping[str, Any]], extra: Optional[Mapping[str, Any]]) -> Optional[Json]:
    """The query parameters of a call with the caller's ``extra_query`` merged in (caller's keys
    win; ``None`` values are left out)."""
    if not extra:
        return dict(params) if params is not None else None
    out: Json = dict(params or {})
    out.update({str(k): v for k, v in extra.items()})
    return out


def _parse_body(resp: httpx.Response) -> Any:
    if not resp.content:
        return None
    ctype = resp.headers.get("content-type", "")
    if "json" in ctype:
        try:
            return resp.json()
        except ValueError:
            pass
    try:
        return json.loads(resp.content)
    except ValueError:
        return resp.text


def sent_credentials(resp: httpx.Response) -> List[str]:
    """The credentials the request of ``resp`` carried (API key, bearer token): what an error
    built from the response must not hand back, should the server echo them."""
    try:
        sent = resp.request.headers
    except RuntimeError:  # a response that was not produced by a request
        return []
    out = [sent.get("x-api-key", "")]
    scheme, _, token = sent.get("authorization", "").partition(" ")
    out.append(token.strip() if token else scheme)
    return [s for s in out if s]


def raise_for_response(resp: httpx.Response) -> None:
    # Only 2xx is a result. Redirects are never followed (the API key stays on the API's
    # origin), so a 3xx is an error like any other answer that is not the one asked for.
    if resp.status_code < 300:
        return
    try:
        text = resp.text
    except Exception:  # an undecodable body must not hide the status
        text = ""
    raise error_for_response(
        resp.status_code,
        _parse_body(resp),
        retry_after=_retry_after(resp),
        request_id=resp.headers.get("x-request-id"),
        headers=resp.headers,
        text=text,
        secrets=sent_credentials(resp),
    )


T = TypeVar("T")
# Close tasks of async streams that were dropped without ``aclose()``: kept until they finish.
_CLOSING: Set["asyncio.Task[None]"] = set()


class Stream(Generic[T]):
    """A streamed answer: an iterator that owns one HTTP response and closes it.

    What ``exec_stream``, a command's or a terminal's ``connect()`` and ``files.read_stream``
    return. Iterate it as before (``for item in stream``). The request goes out at the first
    read. The response is closed, and its connection released,

    - when the stream ends or fails (the end, an error of the stream, a timeout): before the
      ``for`` loop is left / the error reaches you;
    - on ``close()`` and when a ``with`` block is left, whatever the reason — this is the form
      that guarantees it when *you* stop early (``break``, ``return``, an exception in the loop
      body)::

          with sb.exec_stream(cmd) as events:
              for ev in events:
                  if done(ev):
                      break

    - otherwise when the object is released. A bare ``for … break`` has no hook of its own;
      CPython releases the loop's iterator as the loop is left when nothing else refers to it,
      but an exception in the loop body keeps it alive for as long as its traceback.

    Closing twice is harmless; a closed stream yields nothing more.
    """

    def __init__(
        self,
        http: httpx.Client,
        method: str,
        path: str,
        build: Callable[[], Dict[str, Any]],
        convert: Callable[[Any], T],
        *,
        sse: bool,
        sent: bool = False,
        chunk_size: int = FILE_CHUNK,
    ) -> None:
        self._http = http
        self._method = method
        self._path = path
        self._build = build
        self._convert = convert
        self._sse = sse
        self._sent = sent
        self._chunk_size = chunk_size
        self._resp: Optional[httpx.Response] = None
        self._items: Optional[Iterator[Any]] = None
        self._closed = False

    @property
    def closed(self) -> bool:
        """Whether the stream is over: it ended, failed, or was closed."""
        return self._closed

    def _open(self) -> Iterator[Any]:
        resp = self._http.send(self._http.build_request(**self._build()), stream=True)
        self._resp = resp
        if resp.status_code >= 300:
            resp.read()
            raise_for_response(resp)
        return iter_sse(resp.iter_text()) if self._sse else resp.iter_bytes(self._chunk_size)

    def __iter__(self) -> "Stream[T]":
        return self

    def __next__(self) -> T:
        if self._closed:
            raise StopIteration
        try:
            if self._items is None:
                self._items = self._open()
            return self._convert(next(self._items))
        except StopIteration:
            self.close()
            raise
        except BaseException as e:
            # Closed under a pending read (another thread): that is the end, not a failure.
            ended = self._closed and isinstance(e, Exception)
            self.close()
            if ended:
                raise StopIteration from None
            if isinstance(e, httpx.HTTPError):
                raise transport_error(self._method, self._path, e, sent=self._sent) from e
            raise

    def close(self) -> None:
        """Close the response and release its connection. Safe to call at any time, any number
        of times; a stream that was never read sends nothing."""
        self._closed = True
        resp, self._resp, self._items = self._resp, None, None
        if resp is not None:
            resp.close()

    def __enter__(self) -> "Stream[T]":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


class AsyncStream(Generic[T]):
    """The async form of :class:`Stream`: an async iterator that owns one HTTP response.

    Iterate it as before (``async for item in stream``). The response is closed, and its
    connection released,

    - when the stream ends or fails, and when the task is cancelled while it waits for the
      next item: before ``async for`` is left / the error or the cancellation reaches you;
    - on ``await stream.aclose()`` and when an ``async with`` block is left, whatever the reason
      — the form that guarantees it when *you* stop early (``break``, ``return``, an exception
      or a cancellation in the loop body); ``contextlib.aclosing(stream)`` does the same::

          async with sb.exec_stream(cmd) as events:
              async for ev in events:
                  if done(ev):
                      break

    - otherwise soon after the object is released: ``async for … break`` has no hook of its
      own, so the close is then handed to the event loop (asyncio) and runs on its next turn,
      not before control returns to you.

    Closing twice is harmless; a closed stream yields nothing more.
    """

    def __init__(
        self,
        http: httpx.AsyncClient,
        method: str,
        path: str,
        build: Callable[[], Dict[str, Any]],
        convert: Callable[[Any], T],
        *,
        sse: bool,
        sent: bool = False,
        chunk_size: int = FILE_CHUNK,
    ) -> None:
        self._http = http
        self._method = method
        self._path = path
        self._build = build
        self._convert = convert
        self._sse = sse
        self._sent = sent
        self._chunk_size = chunk_size
        self._resp: Optional[httpx.Response] = None
        self._items: Optional[AsyncIterator[Any]] = None
        self._closed = False
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    @property
    def closed(self) -> bool:
        """Whether the stream is over: it ended, failed, or was closed."""
        return self._closed

    async def _open(self) -> AsyncIterator[Any]:
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:  # not asyncio: no fallback close for a dropped stream
            self._loop = None
        resp = await self._http.send(self._http.build_request(**self._build()), stream=True)
        self._resp = resp
        if resp.status_code >= 300:
            await resp.aread()
            raise_for_response(resp)
        return aiter_sse(resp.aiter_text()) if self._sse else resp.aiter_bytes(self._chunk_size)

    def __aiter__(self) -> "AsyncStream[T]":
        return self

    async def __anext__(self) -> T:
        if self._closed:
            raise StopAsyncIteration
        try:
            if self._items is None:
                self._items = await self._open()
            return self._convert(await self._items.__anext__())
        except StopAsyncIteration:
            await self.aclose()
            raise
        except BaseException as e:
            # Closed under a pending read (another task): that is the end, not a failure.
            ended = self._closed and isinstance(e, Exception)
            await self.aclose()
            if ended:
                raise StopAsyncIteration from None
            if isinstance(e, httpx.HTTPError):
                raise transport_error(self._method, self._path, e, sent=self._sent) from e
            raise

    async def aclose(self) -> None:
        """Close the response and release its connection. Safe to await at any time, any number
        of times; a stream that was never read sends nothing."""
        self._closed = True
        resp, self._resp, self._items = self._resp, None, None
        if resp is not None:
            await resp.aclose()

    async def __aenter__(self) -> "AsyncStream[T]":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    def __del__(self) -> None:
        # Dropped without aclose() (``async for … break``): nothing can be awaited here, so the
        # close is handed to the loop the stream was opened on.
        resp, loop = self._resp, self._loop
        if self._closed or resp is None or loop is None:
            return
        self._closed = True

        def spawn() -> None:
            task = loop.create_task(resp.aclose())
            _CLOSING.add(task)
            task.add_done_callback(_CLOSING.discard)

        try:
            if not loop.is_closed():
                loop.call_soon_threadsafe(spawn)
        except Exception:
            pass


class _Core:
    """Request construction + retry policy, independent of the httpx client flavour."""

    def __init__(
        self,
        api_key: Optional[str],
        base_url: Optional[str],
        timeout: float,
        retries: int,
        user_agent_suffix: Optional[str],
        default_headers: Optional[Mapping[str, str]] = None,
        pool_timeout: Optional[float] = DEFAULT_POOL_TIMEOUT,
        connect_timeout: Optional[float] = DEFAULT_CONNECT_TIMEOUT,
    ) -> None:
        self.api_key = resolve_api_key(api_key)
        self.base_url = resolve_base_url(base_url)
        self.timeout = timeout
        self.retries = max(0, retries)
        self.pool_timeout = pool_timeout
        self.connect_timeout = connect_timeout
        ua = USER_AGENT
        if user_agent_suffix:
            ua = f"{ua} {user_agent_suffix}"
        self.headers: Dict[str, str] = {}
        for k, v in (default_headers or {}).items():
            if str(k).lower() in _RESERVED_HEADERS:
                raise ValueError(f"default_headers may not set {k!r}; use api_key= / user_agent_suffix=")
            self.headers[str(k)] = str(v)
        self.headers.update({"X-Api-Key": self.api_key, "User-Agent": ua, "Accept": "application/json"})

    def url(self, path: str) -> str:
        return f"{self.base_url}/{path.lstrip('/')}"

    def build(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Mapping[str, Any]] = None,
        body: Body = None,
        timeout: RequestTimeout = None,
        stream: bool = False,
        content: Any = None,
        content_length: Optional[int] = None,
    ) -> Dict[str, Any]:
        headers = dict(self.headers)
        # Waiting for a free connection has its own, short budget (``pool_timeout``): a request
        # that cannot get one fails fast with PoolTimeoutError instead of using up its deadline.
        # Connecting is bounded by the client's ``connect_timeout`` whatever the call's budget
        # is: a long budget (a per-call ``request_timeout``, a command timeout) never widens
        # it; a budget shorter than it bounds connecting too.
        budget: Optional[float] = None
        if not isinstance(timeout, _NoDeadline):
            budget = float(timeout if timeout is not None else self.timeout)
        connect = self.connect_timeout
        if budget is not None and (connect is None or budget < connect):
            connect = budget
        deadline = httpx.Timeout(budget, connect=connect, pool=self.pool_timeout)
        kw: Dict[str, Any] = {
            "method": method,
            "url": self.url(path),
            "headers": headers,
            "timeout": deadline,
        }
        if params:
            kw["params"] = {k: v for k, v in params.items() if v is not None}
        if content is not None:
            # A streamed request body (file upload): chunks are sent as they are produced.
            headers["Content-Type"] = "application/octet-stream"
            if content_length is not None:
                headers["Content-Length"] = str(int(content_length))
            kw["content"] = content
        elif isinstance(body, (bytes, bytearray)):
            headers["Content-Type"] = "application/octet-stream"
            kw["content"] = bytes(body)
        elif body is not None:
            headers["Content-Type"] = "application/json"
            kw["content"] = json.dumps(dict(body)).encode()
        if stream:
            headers["Accept"] = "text/event-stream"
        return kw

    def backoff(self, attempt: int) -> float:
        base = _BACKOFF[min(attempt, len(_BACKOFF) - 1)]
        return base + random.uniform(0, base / 4)

    def busy_wait_until(self, window: float, wait_on_busy: bool) -> Optional[float]:
        """Until when a ``503`` is waited out and the request repeated (reset / clone / migrate).

        ``None`` — the 503 is raised at once — when the call says ``wait_on_busy=False`` or
        the client was built with ``retries=0`` (no automatic repetition of any kind).
        """
        if not wait_on_busy or self.retries <= 0:
            return None
        return time.monotonic() + window

    def should_retry(self, attempt: int, status: Optional[int], exc: Optional[Exception]) -> bool:
        if attempt >= self.retries:
            return False
        if exc is not None:
            return True
        return status in _RETRY_STATUSES


class _SyncHTTP:
    def __init__(
        self,
        core: _Core,
        transport: Optional[httpx.BaseTransport] = None,
        *,
        long_transport: Optional[httpx.BaseTransport] = None,
        limits: Optional[httpx.Limits] = None,
        long_limits: Optional[httpx.Limits] = None,
        auth: Optional[httpx.Auth] = None,
    ) -> None:
        self.core = core
        if transport is not None:
            self._http = httpx.Client(transport=transport, auth=auth)
        else:
            self._http = httpx.Client(limits=limits or DEFAULT_LIMITS, auth=auth)
        # Long-running calls: their own pool. A caller-supplied ``transport`` without a
        # ``long_transport`` carries both (the caller owns pooling then).
        if long_transport is not None:
            self._long = httpx.Client(transport=long_transport, auth=auth)
        elif transport is not None:
            self._long = self._http
        else:
            self._long = httpx.Client(limits=long_limits or DEFAULT_LONG_LIMITS, auth=auth)

    def close(self) -> None:
        self._http.close()
        if self._long is not self._http:
            self._long.close()

    def request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Mapping[str, Any]] = None,
        body: Body = None,
        timeout: RequestTimeout = None,
        retry: bool = False,
        retry_after_until: Optional[float] = None,
        long: bool = False,
        sent: bool = False,
        content: Optional[Iterable[bytes]] = None,
        content_length: Optional[int] = None,
    ) -> httpx.Response:
        kw = self.core.build(
            method,
            path,
            params=params,
            body=body,
            timeout=timeout,
            content=content,
            content_length=content_length,
        )
        http = self._long if long else self._http
        attempt = 0
        while True:
            exc: Optional[Exception] = None
            resp: Optional[httpx.Response] = None
            try:
                resp = http.request(**kw)
            except httpx.PoolTimeout as e:
                raise transport_error(method, path, e) from e
            except httpx.HTTPError as e:
                exc = e
            if resp is not None:
                # 503 + Retry-After honoured until the call deadline (clone / reset / migrate).
                if (
                    retry_after_until is not None
                    and resp.status_code == 503
                    and time.monotonic() < retry_after_until
                ):
                    delay = _retry_after(resp) or 2.0
                    if time.monotonic() + delay <= retry_after_until:
                        time.sleep(delay)
                        continue
                if not (retry and self.core.should_retry(attempt, resp.status_code, None)):
                    raise_for_response(resp)
                    return resp
            elif not (retry and self.core.should_retry(attempt, None, exc)):
                raise transport_error(method, path, exc, sent=sent) from exc
            time.sleep(self.core.backoff(attempt))
            attempt += 1

    def json(self, method: str, path: str, **kw: Any) -> Any:
        resp = self.request(method, path, **kw)
        return _parse_body(resp)

    def stream(
        self,
        method: str,
        path: str,
        convert: Callable[[Any], T],
        *,
        sse: bool,
        body: Callable[[], Body] = lambda: None,
        params: Optional[Mapping[str, Any]] = None,
        timeout: RequestTimeout = None,
        sent: bool = False,
        chunk_size: int = FILE_CHUNK,
    ) -> Stream[T]:
        """A streamed answer (SSE events, or the body in chunks) on the long-call pool. Nothing
        is sent, and ``body()`` is not built, before the first read."""
        return Stream(
            self._long,
            method,
            path,
            lambda: self.core.build(method, path, params=params, body=body(), timeout=timeout, stream=sse),
            convert,
            sse=sse,
            sent=sent,
            chunk_size=chunk_size,
        )


class _AsyncHTTP:
    def __init__(
        self,
        core: _Core,
        transport: Optional[httpx.AsyncBaseTransport] = None,
        *,
        long_transport: Optional[httpx.AsyncBaseTransport] = None,
        limits: Optional[httpx.Limits] = None,
        long_limits: Optional[httpx.Limits] = None,
        auth: Optional[httpx.Auth] = None,
    ) -> None:
        self.core = core
        if transport is not None:
            self._http = httpx.AsyncClient(transport=transport, auth=auth)
        else:
            self._http = httpx.AsyncClient(limits=limits or DEFAULT_LIMITS, auth=auth)
        if long_transport is not None:
            self._long = httpx.AsyncClient(transport=long_transport, auth=auth)
        elif transport is not None:
            self._long = self._http
        else:
            self._long = httpx.AsyncClient(limits=long_limits or DEFAULT_LONG_LIMITS, auth=auth)

    async def aclose(self) -> None:
        await self._http.aclose()
        if self._long is not self._http:
            await self._long.aclose()

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Mapping[str, Any]] = None,
        body: Body = None,
        timeout: RequestTimeout = None,
        retry: bool = False,
        retry_after_until: Optional[float] = None,
        long: bool = False,
        sent: bool = False,
        content: Optional[AsyncIterable[bytes]] = None,
        content_length: Optional[int] = None,
    ) -> httpx.Response:
        kw = self.core.build(
            method,
            path,
            params=params,
            body=body,
            timeout=timeout,
            content=content,
            content_length=content_length,
        )
        http = self._long if long else self._http
        attempt = 0
        while True:
            exc: Optional[Exception] = None
            resp: Optional[httpx.Response] = None
            try:
                resp = await http.request(**kw)
            except httpx.PoolTimeout as e:
                raise transport_error(method, path, e) from e
            except httpx.HTTPError as e:
                exc = e
            if resp is not None:
                if (
                    retry_after_until is not None
                    and resp.status_code == 503
                    and time.monotonic() < retry_after_until
                ):
                    delay = _retry_after(resp) or 2.0
                    if time.monotonic() + delay <= retry_after_until:
                        await asyncio.sleep(delay)
                        continue
                if not (retry and self.core.should_retry(attempt, resp.status_code, None)):
                    raise_for_response(resp)
                    return resp
            elif not (retry and self.core.should_retry(attempt, None, exc)):
                raise transport_error(method, path, exc, sent=sent) from exc
            await asyncio.sleep(self.core.backoff(attempt))
            attempt += 1

    async def json(self, method: str, path: str, **kw: Any) -> Any:
        resp = await self.request(method, path, **kw)
        return _parse_body(resp)

    def stream(
        self,
        method: str,
        path: str,
        convert: Callable[[Any], T],
        *,
        sse: bool,
        body: Callable[[], Body] = lambda: None,
        params: Optional[Mapping[str, Any]] = None,
        timeout: RequestTimeout = None,
        sent: bool = False,
        chunk_size: int = FILE_CHUNK,
    ) -> AsyncStream[T]:
        return AsyncStream(
            self._long,
            method,
            path,
            lambda: self.core.build(method, path, params=params, body=body(), timeout=timeout, stream=sse),
            convert,
            sse=sse,
            sent=sent,
            chunk_size=chunk_size,
        )


def normalize_command(command: Union[str, Sequence[str]]) -> List[str]:
    if isinstance(command, str):
        return ["/bin/sh", "-c", command]
    cmd = [str(c) for c in command]
    if not cmd:
        raise ValueError("command must not be empty")
    return cmd


def check_metadata(metadata: Optional[Mapping[str, Any]]) -> Optional[Dict[str, str]]:
    if metadata is None:
        return None
    out: Dict[str, str] = {}
    for k, v in metadata.items():
        if not isinstance(v, str):
            raise ValueError(f"metadata values must be strings; {k!r} is {type(v).__name__}")
        out[str(k)] = v
    return out


def compact(d: Mapping[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in d.items() if v is not None}
