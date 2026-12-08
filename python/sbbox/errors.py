"""Typed errors raised by the SB-Box SDK.

Every error exposes ``status`` (HTTP status, 0 for transport failures), ``code``
(the API's machine-readable code when present), ``message``, ``detail`` (the
parsed body) and ``retry_after`` / ``request_id`` when the server sent them.
An error raised for an HTTP response also carries the response itself:
``headers`` (case-insensitive) and ``body`` (the raw body text).

Everything an error exposes is redacted when the error is built: an API key
(``gsk-…``), and the credential the request itself carried, are replaced
wherever the response echoes them. A response that echoes none is kept as is.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any, List, Optional

import httpx

_KEY_RE = re.compile(r"gsk-[A-Za-z0-9._-]+")


# A credential shorter than this is not searched for: replacing it would rewrite ordinary text.
_MIN_SECRET = 8


def redact(text: Any, secrets: Sequence[str] = ()) -> str:
    """Replace any API key that leaked into a string with ``gsk-REDACTED``.

    ``secrets`` are credentials to remove as well, whatever they look like (the key or the
    OIDC token the request carried): each occurrence becomes ``[redacted]``.
    """
    out = str(text)
    for secret in secrets:
        if secret and len(secret) >= _MIN_SECRET and secret in out:
            out = out.replace(secret, "gsk-REDACTED" if _KEY_RE.fullmatch(secret) else "[redacted]")
    return _KEY_RE.sub("gsk-REDACTED", out)


def redact_value(value: Any, secrets: Sequence[str] = ()) -> Any:
    """``value`` with every string inside it redacted: the values of mappings and the items of
    lists, at any depth. Keys, numbers, booleans and ``None`` are left alone."""
    if isinstance(value, str):
        return redact(value, secrets)
    if isinstance(value, Mapping):
        return {k: redact_value(v, secrets) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact_value(v, secrets) for v in value]
    return value


def _redact_headers(headers: Optional[Mapping[str, str]], secrets: Sequence[str]) -> httpx.Headers:
    # multi_items keeps a header that was sent more than once; names are left alone.
    return httpx.Headers([(k, redact(v, secrets)) for k, v in httpx.Headers(headers).multi_items()])


class SbBoxError(Exception):
    def __init__(
        self,
        message: str,
        *,
        status: int = 0,
        code: Optional[str] = None,
        detail: Any = None,
        retry_after: Optional[float] = None,
        request_id: Optional[str] = None,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[str] = None,
        secrets: Sequence[str] = (),
    ) -> None:
        # Everything kept below came from the server (or names what was sent to it), so all of
        # it is redacted here, once: no field of the error can hand a credential back.
        self.message = redact(message, secrets)
        #: HTTP status of the response this error was raised for; 0 when there was none.
        self.status = status
        self.code = None if code is None else redact(code, secrets)
        #: The parsed response body (JSON when it was JSON, else the text), redacted.
        self.detail = redact_value(detail, secrets)
        self.retry_after = retry_after
        self.request_id = None if request_id is None else redact(request_id, secrets)
        #: The response headers; lookups ignore case (``err.headers["retry-after"]``). Empty
        #: when the error was not raised for an HTTP response. Values are redacted.
        self.headers: httpx.Headers = _redact_headers(headers, secrets)
        #: The response body as text ("" when there was none): as received, except that a
        #: credential it echoes is redacted.
        self.body: str = redact(body, secrets) if body else ""
        super().__init__(self.message)

    def __str__(self) -> str:
        bits = [self.message]
        if self.status:
            bits.append(f"(status={self.status}")
            if self.code:
                bits[-1] += f", code={self.code}"
            bits[-1] += ")"
        return " ".join(bits)

    def _field(self, name: str, default: Any = None) -> Any:
        if isinstance(self.detail, dict):
            inner = self.detail.get("detail")
            if isinstance(inner, dict) and name in inner:
                return inner[name]
            return self.detail.get(name, default)
        return default


class TransportError(SbBoxError):
    """The request never produced an HTTP response (connection refused, timeout, …)."""


class PoolTimeoutError(TransportError):
    """No free connection became available within ``pool_timeout``; nothing was sent.

    The client is doing more at once than its pool allows: raise ``limits`` / ``long_limits``,
    or lower the concurrency.
    """


class ResultUnknownError(TransportError):
    """The connection failed after the request was sent, so the outcome is not known.

    Raised by calls that are never retried because they have side effects (``exec``,
    ``run_code``): the command may or may not have run. Check the sandbox before repeating it.
    """


class IncompleteWriteError(SbBoxError):
    """A file write stored a different number of bytes than the caller sent."""

    def __init__(self, path: str, expected: int, written: int) -> None:
        super().__init__(f"write to {path}: sent {expected} bytes, the sandbox stored {written}")
        self.path = path
        self.expected = expected
        self.written = written


class ValidationError(SbBoxError):
    @property
    def errors(self) -> List[Any]:
        return list(self._field("errors", []) or [])


class AuthenticationError(SbBoxError):
    pass


class ForbiddenError(SbBoxError):
    pass


class PlanRequiredError(ForbiddenError):
    @property
    def plan(self) -> Optional[str]:
        v = self._field("plan")
        return None if v is None else str(v)

    @property
    def upgrade(self) -> Optional[str]:
        v = self._field("upgrade")
        return None if v is None else str(v)


class InsufficientCreditsError(SbBoxError):
    @property
    def balance(self) -> Any:
        return self._field("balance")


class NotFoundError(SbBoxError):
    pass


class RegionRetiredError(NotFoundError):
    @property
    def region(self) -> Optional[str]:
        v = self._field("region")
        return None if v is None else str(v)


class CommandTimeoutError(SbBoxError):
    @property
    def killed(self) -> bool:
        return bool(self._field("killed", False))


class ConflictError(SbBoxError):
    pass


class LimitError(ConflictError):
    @property
    def plan(self) -> Optional[str]:
        v = self._field("plan")
        return None if v is None else str(v)

    @property
    def limit(self) -> Any:
        return self._field("limit")

    @property
    def current(self) -> Any:
        return self._field("current")

    @property
    def requested(self) -> Any:
        return self._field("requested")


class InterpreterUnavailableError(ConflictError):
    pass


class DiskLostError(SbBoxError):
    """410 — the disk is gone. ``recovery`` lists the accepted next steps
    (``rollback`` when the sandbox has save points); otherwise create a new sandbox."""

    @property
    def recovery(self) -> List[str]:
        return [str(x) for x in (self._field("recovery", []) or [])]

    @property
    def resumable(self) -> Optional[bool]:
        v = self._field("resumable")
        return None if v is None else bool(v)


class MemoryExpiredError(SbBoxError):
    @property
    def recovery(self) -> List[str]:
        return [str(x) for x in (self._field("recovery", []) or [])]


class ClientDisconnectedError(SbBoxError):
    pass


class ServerError(SbBoxError):
    pass


class InterpreterStartFailedError(ServerError):
    pass


class TemplateBuildError(SbBoxError):
    """``templates.wait_ready`` saw the build finish with status ``error``."""

    def __init__(self, template_id: str, build_error: Optional[str], template: Any = None) -> None:
        super().__init__(f"template {template_id} failed to build: {build_error or 'unknown error'}")
        self.template_id = template_id
        self.build_error = None if build_error is None else redact(build_error)
        # The record is the server's text too (a build log can echo a key): rebuilt redacted.
        raw = getattr(template, "raw", None)
        if isinstance(raw, dict) and hasattr(type(template), "from_dict"):
            template = type(template).from_dict(redact_value(raw))
        self.template = template


class WaitTimeout(SbBoxError):
    """A client-side wait (freeze, build) exceeded its deadline."""


def _extract(body: Any) -> tuple[str, Optional[str]]:
    """Return (message, code) from either error envelope."""
    if isinstance(body, dict):
        code = body.get("code") or body.get("reason")
        d = body.get("detail")
        if isinstance(d, dict):
            code = d.get("code") or d.get("reason") or code
            msg = d.get("message") or d.get("error") or d.get("detail")
            if not isinstance(msg, str):
                msg = str(d)
            return msg, code
        if isinstance(d, str):
            return d, code
        for key in ("error", "message", "reason"):
            if isinstance(body.get(key), str):
                return body[key], code
        return str(body), code
    if isinstance(body, str) and body:
        return body, None
    return "", None


def error_for_response(
    status: int,
    body: Any,
    *,
    retry_after: Optional[float] = None,
    request_id: Optional[str] = None,
    headers: Optional[Mapping[str, str]] = None,
    text: Optional[str] = None,
    secrets: Sequence[str] = (),
) -> SbBoxError:
    """Map an HTTP error response to the right exception class (API.md table).

    ``body`` is the parsed body; ``headers`` and ``text`` (the raw body text) are kept on the
    error as ``.headers`` / ``.body``.
    """
    message, code = _extract(body)
    if not message:
        message = f"HTTP {status}"
    kw = dict(
        status=status,
        code=code,
        detail=body,
        retry_after=retry_after,
        request_id=request_id,
        headers=headers,
        body=text if text is not None else (body if isinstance(body, str) else None),
        secrets=secrets,
    )
    cls: type = ServerError
    if status in (400, 422):
        cls = ValidationError
    elif status == 401:
        cls = AuthenticationError
    elif status == 402:
        cls = InsufficientCreditsError
    elif status == 403:
        cls = PlanRequiredError if code == "sb_box_plan_required" else ForbiddenError
    elif status == 404:
        cls = RegionRetiredError if code == "sb_box_region_retired" else NotFoundError
    elif status == 408:
        cls = CommandTimeoutError
    elif status == 409:
        if code and code.endswith("_limit"):
            cls = LimitError
        elif code == "sb_box_interpreter_unavailable":
            cls = InterpreterUnavailableError
        else:
            cls = ConflictError
    elif status == 410:
        cls = DiskLostError
    elif status == 428:
        cls = MemoryExpiredError
    elif status == 499:
        cls = ClientDisconnectedError
    elif status == 502 and code == "sb_box_interpreter_start_failed":
        cls = InterpreterStartFailedError
    elif status >= 500:
        cls = ServerError
    else:
        # Any other 4xx, and a 3xx (redirects are not followed): the general API error.
        cls = SbBoxError
    err: SbBoxError = cls(message, **kw)
    return err


__all__ = [
    "AuthenticationError",
    "ClientDisconnectedError",
    "CommandTimeoutError",
    "ConflictError",
    "DiskLostError",
    "ForbiddenError",
    "IncompleteWriteError",
    "InsufficientCreditsError",
    "InterpreterStartFailedError",
    "InterpreterUnavailableError",
    "LimitError",
    "MemoryExpiredError",
    "NotFoundError",
    "PlanRequiredError",
    "PoolTimeoutError",
    "RegionRetiredError",
    "ResultUnknownError",
    "SbBoxError",
    "ServerError",
    "TemplateBuildError",
    "TransportError",
    "ValidationError",
    "WaitTimeout",
    "error_for_response",
    "redact",
]
