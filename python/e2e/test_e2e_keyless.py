"""Keyless access: POST {origin}/api/oidc/exchange and a client that holds no stored key.

Needs a GitHub Actions job with ``permissions: id-token: write`` and ``SBBOX_OIDC_AUDIENCE``
(the audience of a trust rule of the account). Using a key for something its rule does not
grant cannot be expressed through this SDK and is not tested.
"""

from __future__ import annotations

import os
import re

import pytest

import sbbox
from sbbox import oidc

from .support import make_client, oidc_audience

needs_oidc = pytest.mark.skipif(
    not oidc_audience() or not os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL"),
    reason="keyless access is tested in a GitHub Actions job with SBBOX_OIDC_AUDIENCE set",
)


@needs_oidc
def test_client_works_without_any_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SBBOX_API_KEY", raising=False)
    monkeypatch.delenv("GSK_API_KEY", raising=False)
    with make_client() as keyless:
        assert keyless.limits().plan
        assert keyless.regions().regions
        assert "gsk-" not in repr(keyless)


@needs_oidc
def test_exchange_once(client: sbbox.Client) -> None:
    token = sbbox.github_actions_token(oidc_audience())
    key = oidc.exchange(token, base_url=client.base_url)
    assert isinstance(key, sbbox.ExchangedKey)
    assert key.api_key
    assert key.api_key not in repr(key) and key.api_key not in str(key)
    assert "api_key" not in key.raw
    assert key.key_id
    # Whole seconds, 10 minutes to 6 hours.
    assert key.expires_in > 0 and key.expires_in == int(key.expires_in)
    assert 600 <= key.expires_in <= 6 * 3600
    assert not key.expires_soon
    assert any("sbbox" in re.sub(r"[^a-z0-9]", "", s.lower()) for s in key.scopes), f"scopes = {key.scopes!r}"
    # The key works like any other.
    with sbbox.Client(api_key=key.api_key, base_url=client.base_url) as with_key:
        assert with_key.limits().plan


def test_exchange_refuses_what_is_not_a_token(client: sbbox.Client) -> None:
    """Runs with any credentials: the exchange is on the API's origin and takes no key."""
    with pytest.raises((sbbox.AuthenticationError, sbbox.NotFoundError)) as refused:
        oidc.exchange("sdk-e2e-not-a-token", base_url=client.base_url)
    err = refused.value
    assert err.status in (401, 404)
    assert "sdk-e2e-not-a-token" not in str(err)
