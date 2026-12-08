"""How the service's errors arrive: the class, the status and what the error carries.

The errors that belong to one endpoint are tested with it (command timeout in test_e2e_exec,
missing file in test_e2e_files, plan limits in test_e2e_resources and test_e2e_templates,
"same template" in test_e2e_migrate). The ones that cannot be produced safely in a real account
are in the offline suite (see README.md).
"""

from __future__ import annotations

from typing import Callable, Dict

import pytest

import sbbox

from .support import SandboxMaker, wait_gone

GHOST = "sbx-sdk-e2e-does-not-exist"

CALLS: Dict[str, Callable[[sbbox.Client, str], object]] = {
    "get": lambda c, sid: c.sandboxes.get(sid),
    "kill": lambda c, sid: c.sandboxes.kill(sid),
    "freeze": lambda c, sid: c.sandboxes.freeze(sid),
    "resume": lambda c, sid: c.sandboxes.resume(sid),
    "rollback": lambda c, sid: c.sandboxes.rollback(sid),
    "clone": lambda c, sid: c.sandboxes.clone(sid),
    "reset": lambda c, sid: c.sandboxes.reset(sid),
    "set_timeout": lambda c, sid: c.sandboxes.set_timeout(sid, 60),
    "metrics": lambda c, sid: c.sandboxes.metrics(sid),
    "grow_disk": lambda c, sid: c.sandboxes.grow_disk(sid, 1000),
    "migrate": lambda c, sid: c.sandboxes.migrate(sid, template="base"),
    "grants": lambda c, sid: c.sandboxes.grants(sid),
}


@pytest.mark.parametrize("call", sorted(CALLS))
def test_unknown_sandbox_is_not_found(client: sbbox.Client, call: str) -> None:
    with pytest.raises(sbbox.NotFoundError) as not_found:
        CALLS[call](client, GHOST)
    err = not_found.value
    assert err.status == 404
    assert err.message
    assert err.detail is not None
    assert isinstance(err, sbbox.SbBoxError)
    assert "404" in str(err)


def test_killed_sandbox_is_not_found_like_an_unknown_one(
    client: sbbox.Client, new_sandbox: SandboxMaker
) -> None:
    sb = new_sandbox.create()
    sb.kill()
    wait_gone(client, sb.id)
    for name in ("get", "freeze", "resume", "reset", "set_timeout", "metrics", "grants", "kill"):
        with pytest.raises(sbbox.NotFoundError):
            CALLS[name](client, sb.id)
    with pytest.raises(sbbox.NotFoundError):
        sb.exec("echo no")
    with pytest.raises(sbbox.NotFoundError):
        sb.run_code("1")
    with pytest.raises(sbbox.NotFoundError):
        sb.files.write("/tmp/no", "no")
    with pytest.raises(sbbox.NotFoundError):
        sb.files.list("/")
    with pytest.raises(sbbox.NotFoundError):
        sb.commands.start("true")
    with pytest.raises(sbbox.NotFoundError):
        sb.commands.list()
    with pytest.raises(sbbox.NotFoundError):
        sb.pty.open()


def test_invalid_key_is_an_authentication_error(client: sbbox.Client) -> None:
    bogus = "gsk-sdk-e2e-not-a-real-key"
    with sbbox.Client(api_key=bogus, base_url=client.base_url, retries=0) as stranger:
        with pytest.raises(sbbox.AuthenticationError) as refused:
            stranger.limits()
    err = refused.value
    assert err.status == 401
    assert bogus not in str(err) and bogus not in err.message, "the key is echoed in the error"
    assert bogus not in repr(stranger)


def test_create_from_an_unknown_template(client: sbbox.Client, new_sandbox: SandboxMaker) -> None:
    with pytest.raises((sbbox.NotFoundError, sbbox.ValidationError)) as refused:
        new_sandbox.create(template_id="tpl-sdk-e2e-does-not-exist")
    assert refused.value.status in (400, 404, 422)
    with pytest.raises((sbbox.NotFoundError, sbbox.ValidationError)):
        new_sandbox.create(template="sdk-e2e-no-such-template-name")
