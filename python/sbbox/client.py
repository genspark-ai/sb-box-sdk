"""Top-level clients."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Optional

import httpx

from ._client import DEFAULT_CONNECT_TIMEOUT, DEFAULT_POOL_TIMEOUT, _AsyncHTTP, _Core, _SyncHTTP
from .oidc import OidcAuth, TokenSource
from .sandboxes import AsyncSandboxes, Sandboxes
from .templates import AsyncTemplates, Templates
from .types import Limits, Regions, Usage

# What stands in for the API key until the OIDC exchange has put the real one on a request.
_KEYLESS = "keyless"


def _check_pools(transport: object, long_transport: object, limits: object, long_limits: object) -> None:
    # A transport the caller supplies owns its connections: the SDK cannot size it.
    if transport is not None and limits is not None:
        raise ValueError("limits= has no effect with transport=: size the pool on your transport")
    if (long_transport is not None or transport is not None) and long_limits is not None:
        raise ValueError(
            "long_limits= has no effect with transport= / long_transport=: size the pool on your transport"
        )


class Client:
    """Synchronous SB-Box client.

    ``api_key`` defaults to ``SBBOX_API_KEY`` / ``GSK_API_KEY``; ``base_url`` to ``SBBOX_BASE_URL``
    or the production API.

    Connections: short calls and long-running calls (``exec``, streams, file transfer, ``wait``)
    use two separate pools, sized by ``limits`` and ``long_limits`` (``httpx.Limits``). A request
    waits at most ``pool_timeout`` seconds for a free connection, then raises
    :class:`~sbbox.PoolTimeoutError`. ``default_headers`` are added to every request; ``auth`` is
    an ``httpx.Auth`` run on every request (for example to refresh a credential). ``transport`` /
    ``long_transport`` replace the pools altogether: you own pooling then, the SDK sets no limit
    (and refuses ``limits`` / ``long_limits`` next to them).

    Budgets: ``timeout`` is the budget of a call that has none of its own; ``connect_timeout``
    (10 s) bounds connecting on every call and is never widened by a call's budget (a per-call
    ``request_timeout``, a command timeout). ``retries=0`` turns off every automatic repetition:
    the retries of reads and idempotent calls and the wait on ``503`` of reset / clone / migrate.
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        *,
        base_url: Optional[str] = None,
        timeout: float = 60,
        retries: int = 3,
        user_agent_suffix: Optional[str] = None,
        transport: Optional[httpx.BaseTransport] = None,
        long_transport: Optional[httpx.BaseTransport] = None,
        default_headers: Optional[Mapping[str, str]] = None,
        auth: Optional[httpx.Auth] = None,
        limits: Optional[httpx.Limits] = None,
        long_limits: Optional[httpx.Limits] = None,
        pool_timeout: Optional[float] = DEFAULT_POOL_TIMEOUT,
        connect_timeout: Optional[float] = DEFAULT_CONNECT_TIMEOUT,
    ) -> None:
        _check_pools(transport, long_transport, limits, long_limits)
        self._core = _Core(
            api_key,
            base_url,
            timeout,
            retries,
            user_agent_suffix,
            default_headers=default_headers,
            pool_timeout=pool_timeout,
            connect_timeout=connect_timeout,
        )
        self._http = _SyncHTTP(
            self._core,
            transport,
            long_transport=long_transport,
            limits=limits,
            long_limits=long_limits,
            auth=auth,
        )
        self.sandboxes = Sandboxes(self._http)
        self.templates = Templates(self._http)

    @classmethod
    def from_oidc(
        cls,
        token: TokenSource,
        *,
        base_url: Optional[str] = None,
        timeout: float = 60,
        retries: int = 3,
        user_agent_suffix: Optional[str] = None,
        transport: Optional[httpx.BaseTransport] = None,
        long_transport: Optional[httpx.BaseTransport] = None,
        default_headers: Optional[Mapping[str, str]] = None,
        limits: Optional[httpx.Limits] = None,
        long_limits: Optional[httpx.Limits] = None,
        pool_timeout: Optional[float] = DEFAULT_POOL_TIMEOUT,
        connect_timeout: Optional[float] = DEFAULT_CONNECT_TIMEOUT,
    ) -> Client:
        """A client that needs no stored key: it trades an OIDC token for a short-lived one.

        ``token`` is the OIDC token of the workload (a CI job, a Kubernetes
        service account) or, better, a callable that returns a fresh one — for
        example ``lambda: sbbox.github_actions_token(audience)``. The token's
        audience must be the audience of a trust rule of the account. The key
        is obtained on first use and renewed shortly before it expires.
        """
        auth = OidcAuth(
            token,
            base_url=base_url,
            transport=transport,
        )
        return cls(
            _KEYLESS,
            base_url=base_url,
            timeout=timeout,
            retries=retries,
            user_agent_suffix=user_agent_suffix,
            transport=transport,
            long_transport=long_transport,
            default_headers=default_headers,
            auth=auth,
            limits=limits,
            long_limits=long_limits,
            pool_timeout=pool_timeout,
            connect_timeout=connect_timeout,
        )

    @property
    def base_url(self) -> str:
        return self._core.base_url

    def regions(self) -> Regions:
        return Regions.from_dict(self._http.json("GET", "/regions", retry=True) or {})

    def limits(self) -> Limits:
        return Limits.from_dict(self._http.json("GET", "/limits", retry=True) or {})

    def usage(self, days: int = 30) -> Usage:
        if not 1 <= int(days) <= 366:
            raise ValueError("days must be between 1 and 366")
        return Usage.from_dict(self._http.json("GET", "/usage", params={"days": int(days)}, retry=True) or {})

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"sbbox.Client(base_url={self.base_url!r})"


class AsyncClient:
    """Asynchronous SB-Box client (same surface as :class:`Client`, every method awaitable)."""

    def __init__(
        self,
        api_key: Optional[str] = None,
        *,
        base_url: Optional[str] = None,
        timeout: float = 60,
        retries: int = 3,
        user_agent_suffix: Optional[str] = None,
        transport: Optional[httpx.AsyncBaseTransport] = None,
        long_transport: Optional[httpx.AsyncBaseTransport] = None,
        default_headers: Optional[Mapping[str, str]] = None,
        auth: Optional[httpx.Auth] = None,
        limits: Optional[httpx.Limits] = None,
        long_limits: Optional[httpx.Limits] = None,
        pool_timeout: Optional[float] = DEFAULT_POOL_TIMEOUT,
        connect_timeout: Optional[float] = DEFAULT_CONNECT_TIMEOUT,
    ) -> None:
        _check_pools(transport, long_transport, limits, long_limits)
        self._core = _Core(
            api_key,
            base_url,
            timeout,
            retries,
            user_agent_suffix,
            default_headers=default_headers,
            pool_timeout=pool_timeout,
            connect_timeout=connect_timeout,
        )
        self._http = _AsyncHTTP(
            self._core,
            transport,
            long_transport=long_transport,
            limits=limits,
            long_limits=long_limits,
            auth=auth,
        )
        self.sandboxes = AsyncSandboxes(self._http)
        self.templates = AsyncTemplates(self._http)

    @classmethod
    def from_oidc(
        cls,
        token: TokenSource,
        *,
        base_url: Optional[str] = None,
        timeout: float = 60,
        retries: int = 3,
        user_agent_suffix: Optional[str] = None,
        transport: Optional[httpx.AsyncBaseTransport] = None,
        long_transport: Optional[httpx.AsyncBaseTransport] = None,
        default_headers: Optional[Mapping[str, str]] = None,
        limits: Optional[httpx.Limits] = None,
        long_limits: Optional[httpx.Limits] = None,
        pool_timeout: Optional[float] = DEFAULT_POOL_TIMEOUT,
        connect_timeout: Optional[float] = DEFAULT_CONNECT_TIMEOUT,
    ) -> AsyncClient:
        """A client that needs no stored key: it trades an OIDC token for a short-lived one.

        ``token`` is the OIDC token of the workload (a CI job, a Kubernetes
        service account) or, better, a callable that returns a fresh one — for
        example ``lambda: sbbox.github_actions_token(audience)``. The token's
        audience must be the audience of a trust rule of the account. The key
        is obtained on first use and renewed shortly before it expires.
        """
        auth = OidcAuth(
            token,
            base_url=base_url,
            async_transport=transport,
        )
        return cls(
            _KEYLESS,
            base_url=base_url,
            timeout=timeout,
            retries=retries,
            user_agent_suffix=user_agent_suffix,
            transport=transport,
            long_transport=long_transport,
            default_headers=default_headers,
            auth=auth,
            limits=limits,
            long_limits=long_limits,
            pool_timeout=pool_timeout,
            connect_timeout=connect_timeout,
        )

    @property
    def base_url(self) -> str:
        return self._core.base_url

    async def regions(self) -> Regions:
        return Regions.from_dict(await self._http.json("GET", "/regions", retry=True) or {})

    async def limits(self) -> Limits:
        return Limits.from_dict(await self._http.json("GET", "/limits", retry=True) or {})

    async def usage(self, days: int = 30) -> Usage:
        if not 1 <= int(days) <= 366:
            raise ValueError("days must be between 1 and 366")
        return Usage.from_dict(
            await self._http.json("GET", "/usage", params={"days": int(days)}, retry=True) or {}
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return f"sbbox.AsyncClient(base_url={self.base_url!r})"
