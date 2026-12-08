"""Sharing: PUT / GET / DELETE /sandboxes/{id}/grants[/{userId}] and the same on templates.

With one account there is nobody real to share with. Set ``SBBOX_E2E_GRANTEE_ID`` to the user id
of a second account to test the whole path strictly; without it the suite grants to a user id
that does not exist and accepts either answer the service gives (see README.md, "Not covered here").
"""

from __future__ import annotations

import datetime as dt
import os
import uuid
from typing import Callable, List, Optional

import pytest

import sbbox

from .support import now, parse_ts

REAL_GRANTEE = os.environ.get("SBBOX_E2E_GRANTEE_ID") or ""
GRANTEE = REAL_GRANTEE or f"sdk-e2e-no-such-user-{uuid.uuid4().hex}"
REFUSED = (sbbox.NotFoundError, sbbox.ValidationError, sbbox.ForbiddenError)


def _put(grant: Callable[[], sbbox.Grant]) -> sbbox.Grant:
    """PUT the grant. A user id that does not exist may be refused; a real one may not."""
    try:
        return grant()
    except REFUSED as e:
        if REAL_GRANTEE:
            raise
        pytest.skip(
            f"a grant to a user id that does not exist is refused ({type(e).__name__}, status {e.status}); "
            "set SBBOX_E2E_GRANTEE_ID to a second account's user id to test sharing"
        )


def _of(grants: List[sbbox.Grant], user_id: str) -> Optional[sbbox.Grant]:
    return next((g for g in grants if g.grantee_id == user_id), None)


def _round_trip(
    put: Callable[..., sbbox.Grant], listing: Callable[[], List[sbbox.Grant]], revoke: Callable[[str], None]
) -> None:
    assert _of(listing(), GRANTEE) is None
    try:
        grant = _put(lambda: put(GRANTEE))
        assert isinstance(grant, sbbox.Grant)
        assert grant.grantee_id == GRANTEE
        assert grant.permission == "read"
        assert grant.granted_at
        assert grant.expires_at is None

        listed = _of(listing(), GRANTEE)
        assert listed is not None, "the grant is not in grants()"
        assert listed.permission == "read"

        # PUT again replaces it: write, with an expiry and a reason.
        expires = (now() + dt.timedelta(hours=1)).replace(microsecond=0)
        changed = put(
            GRANTEE, perm="write", expires_at=expires.isoformat().replace("+00:00", "Z"), reason="sdk-e2e"
        )
        assert changed.permission == "write"
        got = parse_ts(changed.expires_at)
        assert got is not None and abs((got - expires).total_seconds()) < 5, (
            f"expires_at = {changed.expires_at!r}"
        )
        mine = [g for g in listing() if g.grantee_id == GRANTEE]
        assert len(mine) == 1 and mine[0].permission == "write"
    finally:
        try:
            revoke(GRANTEE)
        except sbbox.NotFoundError:
            pass  # nothing was granted
    assert _of(listing(), GRANTEE) is None, "the grant is still listed after revoke"


def test_sandbox_grants(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    assert isinstance(sb.grants(), list)
    _round_trip(lambda user, **kw: sb.grant(user, **kw), sb.grants, sb.revoke)


def test_sandbox_grants_by_id(client: sbbox.Client, shared_sandbox: sbbox.Sandbox) -> None:
    sid = shared_sandbox.id
    _round_trip(
        lambda user, **kw: client.sandboxes.grant(sid, user, **kw),
        lambda: client.sandboxes.grants(sid),
        lambda user: client.sandboxes.revoke(sid, user),
    )


def test_grants_of_an_unknown_sandbox(client: sbbox.Client) -> None:
    ghost = "sbx-sdk-e2e-does-not-exist"
    with pytest.raises(sbbox.NotFoundError):
        client.sandboxes.grants(ghost)
    with pytest.raises(sbbox.NotFoundError):
        client.sandboxes.grant(ghost, GRANTEE)
    with pytest.raises(sbbox.NotFoundError):
        client.sandboxes.revoke(ghost, GRANTEE)


def test_grant_rejects_an_unknown_permission(shared_sandbox: sbbox.Sandbox) -> None:
    with pytest.raises(ValueError):
        shared_sandbox.grant(GRANTEE, perm="admin")


@pytest.mark.slow
def test_template_grants(client: sbbox.Client, built_template: sbbox.Template) -> None:
    tid = built_template.id
    assert isinstance(client.templates.grants(tid), list)
    _round_trip(
        lambda user, **kw: client.templates.grant(tid, user, **kw),
        lambda: client.templates.grants(tid),
        lambda user: client.templates.revoke(tid, user),
    )


def test_grants_of_an_unknown_template(client: sbbox.Client) -> None:
    with pytest.raises(sbbox.NotFoundError):
        client.templates.grants("tpl-sdk-e2e-does-not-exist")
