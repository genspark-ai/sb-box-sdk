"""Keyless access: exchange a workload's OIDC token for a short-lived API key.

A CI job or a Kubernetes workload proves who it is with the OIDC token its own
platform signs for it, and gets an API key that expires — nothing has to be
stored in the pipeline. The account's owner first declares which identities
are trusted (a *trust rule*, made in the API keys settings); the rule's
``audience`` is what the workload asks its platform to put in the token.

    client = sbbox.Client.from_oidc(lambda: sbbox.github_actions_token(AUDIENCE))

The client exchanges the token on first use and again shortly before the key
expires. Pass a callable so a fresh token can be obtained for each exchange;
a plain string works for a single short job.
"""

from __future__ import annotations

import asyncio
import inspect
import os
import threading
import time
from collections.abc import AsyncGenerator, Awaitable, Generator
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Union
from urllib.parse import quote, urlsplit

import httpx

from .errors import SbBoxError, TransportError, error_for_response, redact

EXCHANGE_PATH = "/api/oidc/exchange"
# Renew this long before the key expires, so a request never starts with a
# key that runs out while it is on the wire.
_RENEW_MARGIN = 60.0
_EXCHANGE_TIMEOUT = 30.0

TokenSource = Union[str, Callable[[], Union[str, Awaitable[str]]]]


class OidcError(SbBoxError):
    """The OIDC token could not be obtained, or no key can be had for it."""


@dataclass
class ExchangedKey:
    """The key an OIDC token bought. ``str()`` and ``repr()`` never show the key."""

    api_key: str = field(repr=False)
    key_id: Optional[str]
    expires_in: float
    scopes: List[str]
    rule: Optional[str]
    raw: Dict[str, Any] = field(repr=False, default_factory=dict)
    obtained_at: float = field(default_factory=lambda: time.monotonic(), repr=False)

    @property
    def expires_soon(self) -> bool:
        margin = min(_RENEW_MARGIN, self.expires_in / 10)
        return time.monotonic() >= self.obtained_at + self.expires_in - margin

    @classmethod
    def from_response(cls, body: Any) -> ExchangedKey:
        data = body.get("data") if isinstance(body, dict) else None
        if not isinstance(data, dict) or not isinstance(data.get("api_key"), str) or not data["api_key"]:
            raise OidcError("the exchange answered without a key", detail=None)
        shown = {k: v for k, v in data.items() if k != "api_key"}
        return cls(
            api_key=data["api_key"],
            key_id=data.get("key_id"),
            expires_in=float(data.get("expires_in") or 0) or 3600.0,
            scopes=[str(s) for s in (data.get("scopes") or [])],
            rule=data.get("rule"),
            raw=shown,
        )


def exchange_url(base_url: str) -> str:
    """Where tokens are exchanged for the API at ``base_url``: the same origin, ``/api/oidc/exchange``."""
    parts = urlsplit(base_url)
    if not parts.scheme or not parts.netloc:
        raise ValueError(f"base_url is not an absolute URL: {base_url!r}")
    return f"{parts.scheme}://{parts.netloc}{EXCHANGE_PATH}"


def _exchange_error(resp: httpx.Response) -> SbBoxError:
    try:
        body: Any = resp.json()
    except ValueError:
        body = resp.text
    retry_after: Optional[float]
    try:
        retry_after = float(resp.headers.get("retry-after", ""))
    except ValueError:
        retry_after = None
    from ._client import sent_credentials

    # The token the exchange sent is replaced wherever the answer echoes it.
    err = error_for_response(
        resp.status_code,
        body,
        retry_after=retry_after,
        headers=resp.headers,
        text=resp.text,
        secrets=sent_credentials(resp),
    )
    hint = {
        401: "the OIDC token was refused: check the trust rule's issuer and subjects against the token, "
        "and that the token's audience is the rule's",
        404: "keyless access is not available for this token: check its audience",
    }.get(resp.status_code)
    if hint:
        err.message = f"{err.message} ({hint})"
        err.args = (err.message,)
    return err


def exchange(
    token: str,
    *,
    base_url: Optional[str] = None,
    timeout: float = _EXCHANGE_TIMEOUT,
    transport: Optional[httpx.BaseTransport] = None,
) -> ExchangedKey:
    """Exchange ``token`` once. Most callers want :meth:`sbbox.Client.from_oidc` instead."""
    from ._client import USER_AGENT, resolve_base_url

    url = exchange_url(resolve_base_url(base_url))
    try:
        with httpx.Client(transport=transport) as http:
            resp = http.post(
                url, headers={"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}, timeout=timeout
            )
    except httpx.HTTPError as e:
        raise TransportError(f"POST {EXCHANGE_PATH}: {redact(e, [token])}") from e
    if resp.status_code != 201 and resp.status_code != 200:
        raise _exchange_error(resp)
    return ExchangedKey.from_response(resp.json())


async def aexchange(
    token: str,
    *,
    base_url: Optional[str] = None,
    timeout: float = _EXCHANGE_TIMEOUT,
    transport: Optional[httpx.AsyncBaseTransport] = None,
) -> ExchangedKey:
    """Async :func:`exchange`."""
    from ._client import USER_AGENT, resolve_base_url

    url = exchange_url(resolve_base_url(base_url))
    try:
        async with httpx.AsyncClient(transport=transport) as http:
            resp = await http.post(
                url, headers={"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}, timeout=timeout
            )
    except httpx.HTTPError as e:
        raise TransportError(f"POST {EXCHANGE_PATH}: {redact(e, [token])}") from e
    if resp.status_code != 201 and resp.status_code != 200:
        raise _exchange_error(resp)
    return ExchangedKey.from_response(resp.json())


def github_actions_token(audience: str, *, timeout: float = 30.0) -> str:
    """The OIDC token of the running GitHub Actions job, for ``audience``.

    The job needs ``permissions: id-token: write``. ``audience`` is the trust
    rule's audience. Call it each time a token is needed — a token lives a
    few minutes.
    """
    url = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL")
    request_token = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
    if not url or not request_token:
        raise OidcError(
            "not in a GitHub Actions job that may request an OIDC token: "
            "add `permissions: id-token: write` to the job"
        )
    sep = "&" if "?" in url else "?"
    try:
        resp = httpx.get(
            f"{url}{sep}audience={quote(audience, safe='')}",
            headers={"Authorization": f"Bearer {request_token}"},
            timeout=timeout,
        )
    except httpx.HTTPError as e:
        raise TransportError(f"GitHub OIDC token request: {type(e).__name__}") from e
    if resp.status_code != 200:
        raise OidcError(
            f"GitHub refused the OIDC token request (HTTP {resp.status_code})", status=resp.status_code
        )
    try:
        value = resp.json().get("value")
    except (ValueError, AttributeError):
        value = None
    if not isinstance(value, str) or not value:
        raise OidcError("GitHub answered the OIDC token request without a token")
    return value


class OidcAuth(httpx.Auth):
    """Puts a key obtained for an OIDC token on every request, renewing it before it expires.

    ``token`` is the token itself or a callable returning one (sync, or async
    for the async client). With a plain string the key cannot be renewed: once
    it has expired, requests fail with :class:`OidcError`.
    """

    def __init__(
        self,
        token: TokenSource,
        *,
        base_url: Optional[str] = None,
        transport: Optional[httpx.BaseTransport] = None,
        async_transport: Optional[httpx.AsyncBaseTransport] = None,
    ) -> None:
        self._token = token
        self._base_url = base_url
        self._transport = transport
        self._async_transport = async_transport
        self._key: Optional[ExchangedKey] = None
        self._lock = threading.Lock()
        self._alock: Optional[asyncio.Lock] = None

    @property
    def key(self) -> Optional[ExchangedKey]:
        """The key in use, if one has been obtained (its secret is hidden from ``repr``)."""
        return self._key

    def _stale(self) -> bool:
        return self._key is None or self._key.expires_soon

    def _renewable(self) -> bool:
        return callable(self._token) or self._key is None

    def _expired_for_good(self) -> OidcError:
        return OidcError(
            "the key obtained for the OIDC token has expired and cannot be renewed: "
            "pass a callable that returns a fresh token instead of a string"
        )

    # ---- sync
    def _token_now(self) -> str:
        if not callable(self._token):
            return self._token
        value = self._token()
        if inspect.isawaitable(value):
            if inspect.iscoroutine(value):
                value.close()
            raise OidcError("an async token source needs the async client (AsyncClient.from_oidc)")
        return str(value)

    def _ensure(self, force: bool = False) -> str:
        with self._lock:
            if force or self._stale():
                if not self._renewable():
                    raise self._expired_for_good()
                self._key = exchange(self._token_now(), base_url=self._base_url, transport=self._transport)
            assert self._key is not None
            return self._key.api_key

    def sync_auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        request.headers["X-Api-Key"] = self._ensure()
        response = yield request
        if response.status_code == 401 and callable(self._token):
            # The key was revoked or expired early: one fresh exchange, one more try.
            request.headers["X-Api-Key"] = self._ensure(force=True)
            yield request

    # ---- async
    async def _atoken_now(self) -> str:
        if not callable(self._token):
            return self._token
        value = self._token()
        if inspect.isawaitable(value):
            value = await value
        return str(value)

    async def _aensure(self, force: bool = False) -> str:
        if self._alock is None:
            self._alock = asyncio.Lock()
        async with self._alock:
            if force or self._stale():
                if not self._renewable():
                    raise self._expired_for_good()
                self._key = await aexchange(
                    await self._atoken_now(), base_url=self._base_url, transport=self._async_transport
                )
            assert self._key is not None
            return self._key.api_key

    async def async_auth_flow(self, request: httpx.Request) -> AsyncGenerator[httpx.Request, httpx.Response]:
        request.headers["X-Api-Key"] = await self._aensure()
        response = yield request
        if response.status_code == 401 and callable(self._token):
            request.headers["X-Api-Key"] = await self._aensure(force=True)
            yield request


__all__ = [
    "EXCHANGE_PATH",
    "ExchangedKey",
    "OidcAuth",
    "OidcError",
    "aexchange",
    "exchange",
    "exchange_url",
    "github_actions_token",
]
