"""Keyless access: an OIDC token is exchanged for a short-lived key."""

from __future__ import annotations

from typing import Any, Dict, List

import httpx
import pytest
from conftest import SBX

import sbbox
from sbbox import oidc

BASE = "https://api.test/api/sb-box/v1"


class Exchange:
    """A mock of the API and of its exchange endpoint: tokens it accepts, keys it issued."""

    def __init__(self) -> None:
        self.accepted = {"tok-1", "tok-2", "tok-3"}
        self.issued: List[str] = []
        self.revoked: set = set()
        self.expires_in = 3600
        self.exchanges: List[httpx.Request] = []
        # Keys as they arrived: a retried request is the same object with its header replaced.
        self.calls: List[str] = []
        self.status = 201

    def handler(self, req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/oidc/exchange":
            self.exchanges.append(req)
            token = req.headers.get("authorization", "").removeprefix("Bearer ")
            if self.status != 201:
                return httpx.Response(self.status, json={"detail": "come back"}, headers={"Retry-After": "5"})
            if token not in self.accepted:
                return httpx.Response(401, json={"detail": "token refused"})
            key = f"gsk-key-{len(self.issued) + 1}"
            self.issued.append(key)
            data: Dict[str, Any] = {
                "api_key": key,
                "key_id": f"k{len(self.issued)}",
                "expires_in": self.expires_in,
                "scopes": ["gsk:sb-box"],
                "rule": "ci",
            }
            return httpx.Response(201, json={"status": "ok", "data": data})
        key = req.headers.get("x-api-key", "")
        self.calls.append(key)
        if key not in self.issued or key in self.revoked:
            return httpx.Response(401, json={"detail": "invalid api key"})
        return httpx.Response(200, json=SBX)


@pytest.fixture
def ex() -> Exchange:
    return Exchange()


def _client(ex: Exchange, token: Any) -> sbbox.Client:
    return sbbox.Client.from_oidc(token, base_url=BASE, transport=httpx.MockTransport(ex.handler))


def test_the_token_is_exchanged_on_first_use_and_the_key_reused(ex: Exchange) -> None:
    c = _client(ex, "tok-1")
    assert ex.exchanges == []  # nothing until the first request
    assert c.sandboxes.get("sbx-abc123").id == "sbx-abc123"
    c.sandboxes.get("sbx-abc123")
    assert len(ex.exchanges) == 1
    assert str(ex.exchanges[0].url) == "https://api.test/api/oidc/exchange"
    assert ex.exchanges[0].headers["authorization"] == "Bearer tok-1"
    assert ex.calls == ["gsk-key-1", "gsk-key-1"]


def test_a_callable_gives_a_fresh_token_for_each_exchange_and_the_key_is_renewed(
    ex: Exchange, monkeypatch: pytest.MonkeyPatch
) -> None:
    tokens = iter(["tok-1", "tok-2"])
    c = _client(ex, lambda: next(tokens))
    c.sandboxes.get("sbx-abc123")
    # the key nears its end: the next request exchanges again first
    now = oidc.time.monotonic()
    monkeypatch.setattr(oidc.time, "monotonic", lambda: now + 3600 - 30)
    c.sandboxes.get("sbx-abc123")
    assert [r.headers["authorization"] for r in ex.exchanges] == ["Bearer tok-1", "Bearer tok-2"]
    assert ex.calls == ["gsk-key-1", "gsk-key-2"]


def test_a_key_refused_early_is_replaced_once(ex: Exchange) -> None:
    tokens = iter(["tok-1", "tok-2"])
    c = _client(ex, lambda: next(tokens))
    c.sandboxes.get("sbx-abc123")
    ex.revoked.add("gsk-key-1")
    assert c.sandboxes.get("sbx-abc123").id == "sbx-abc123"
    assert ex.calls == ["gsk-key-1", "gsk-key-1", "gsk-key-2"]


def test_a_plain_token_cannot_renew_and_says_so(ex: Exchange, monkeypatch: pytest.MonkeyPatch) -> None:
    c = _client(ex, "tok-1")
    c.sandboxes.get("sbx-abc123")
    now = oidc.time.monotonic()
    monkeypatch.setattr(oidc.time, "monotonic", lambda: now + 3600)
    with pytest.raises(sbbox.OidcError, match="callable"):
        c.sandboxes.get("sbx-abc123")
    assert len(ex.exchanges) == 1


def test_a_refused_token_is_an_authentication_error_that_says_what_to_check(ex: Exchange) -> None:
    c = _client(ex, "not-trusted")
    with pytest.raises(sbbox.AuthenticationError) as e:
        c.sandboxes.get("sbx-abc123")
    assert "trust rule" in str(e.value) and "not-trusted" not in str(e.value)
    assert ex.calls == []


def test_an_exchange_that_cannot_decide_carries_retry_after(ex: Exchange) -> None:
    ex.status = 503
    with pytest.raises(sbbox.ServerError) as e:
        _client(ex, "tok-1").sandboxes.get("sbx-abc123")
    assert e.value.retry_after == 5


def test_the_key_never_shows_in_repr(ex: Exchange) -> None:
    key = oidc.exchange("tok-1", base_url=BASE, transport=httpx.MockTransport(ex.handler))
    assert key.api_key == "gsk-key-1" and (key.scopes, key.rule, key.expires_in) == (
        ["gsk:sb-box"],
        "ci",
        3600,
    )
    assert "gsk-key-1" not in repr(key) and "api_key" not in key.raw


def test_the_exchange_lives_on_the_apis_origin() -> None:
    assert (
        oidc.exchange_url("https://www.example.com/api/sb-box/v1")
        == "https://www.example.com/api/oidc/exchange"
    )
    assert (
        oidc.exchange_url("http://127.0.0.1:8080/api/sb-box/v1/") == "http://127.0.0.1:8080/api/oidc/exchange"
    )
    with pytest.raises(ValueError):
        oidc.exchange_url("api.test/v1")


def test_github_actions_token(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: List[httpx.Request] = []

    def get(url: str, **kw: Any) -> httpx.Response:
        req = httpx.Request("GET", url, headers=kw["headers"])
        seen.append(req)
        return httpx.Response(200, json={"value": "gh-oidc-token"}, request=req)

    monkeypatch.setattr(oidc.httpx, "get", get)
    monkeypatch.delenv("ACTIONS_ID_TOKEN_REQUEST_URL", raising=False)
    with pytest.raises(sbbox.OidcError, match="id-token: write"):
        sbbox.github_actions_token("gsk/tr-abc")
    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_URL", "https://gh.test/token?api-version=2")
    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "runner-token")
    assert sbbox.github_actions_token("gsk/tr-abc") == "gh-oidc-token"
    assert str(seen[0].url) == "https://gh.test/token?api-version=2&audience=gsk%2Ftr-abc"
    assert seen[0].headers["authorization"] == "Bearer runner-token"


async def test_async_client_exchanges_renews_and_takes_async_token_sources(
    ex: Exchange, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def h(req: httpx.Request) -> httpx.Response:
        await req.aread()
        return ex.handler(req)

    tokens = iter(["tok-1", "tok-2", "tok-3"])

    async def token() -> str:
        return next(tokens)

    c = sbbox.AsyncClient.from_oidc(token, base_url=BASE, transport=httpx.MockTransport(h))
    assert (await c.sandboxes.get("sbx-abc123")).id == "sbx-abc123"
    now = oidc.time.monotonic()
    monkeypatch.setattr(oidc.time, "monotonic", lambda: now + 3600 - 30)
    await c.sandboxes.get("sbx-abc123")
    ex.revoked.add("gsk-key-2")
    await c.sandboxes.get("sbx-abc123")
    assert ex.calls == [
        "gsk-key-1",
        "gsk-key-2",
        "gsk-key-2",
        "gsk-key-3",
    ]
    await c.aclose()


def test_an_async_token_source_needs_the_async_client(ex: Exchange) -> None:
    async def token() -> str:
        return "tok-1"

    with pytest.raises(sbbox.OidcError, match="async client"):
        _client(ex, token).sandboxes.get("sbx-abc123")
