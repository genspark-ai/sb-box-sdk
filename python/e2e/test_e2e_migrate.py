"""Migrate: POST /sandboxes/{id}/migrate (move a sandbox onto another template, keeping its disk)."""

from __future__ import annotations

import pytest

import sbbox

from .support import DISK_DIR, SandboxMaker, boot_id, sh, wait_state


def test_migrate_to_the_same_template_is_refused(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    assert sb.template_id
    with pytest.raises(sbbox.ValidationError) as refused:
        sb.migrate(sb.template_id)
    assert refused.value.status == 400
    assert sb.refresh().state == "running"


def test_migrate_needs_exactly_one_target(shared_sandbox: sbbox.Sandbox) -> None:
    with pytest.raises(ValueError):
        shared_sandbox.migrate()
    with pytest.raises(ValueError):
        shared_sandbox.migrate("tpl-a", template="b")


def test_migrate_to_an_unknown_template(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    with pytest.raises((sbbox.NotFoundError, sbbox.ValidationError)):
        sb.migrate("tpl-sdk-e2e-does-not-exist")
    assert sb.refresh().state == "running"


@pytest.mark.slow
def test_migrate_keeps_the_disk(
    client: sbbox.Client, new_sandbox: SandboxMaker, built_template: sbbox.Template
) -> None:
    if not built_template.region:
        pytest.skip("the built template's record has no region")
    # The target's record says which region it is in: start the sandbox there.
    sb = new_sandbox.create(region=built_template.region)
    before = sb.template_id
    assert before and before != built_template.id
    booted = boot_id(sb)
    path = f"{DISK_DIR}/e2e-migrate.txt"
    sb.files.write(path, "kept")
    sh(sb, "sync")

    migration = sb.migrate(built_template.id)
    assert isinstance(migration, sbbox.Migration)
    assert migration.from_template_id == before
    assert migration.to_template_id == built_template.id
    assert migration.sandbox.get("id") == sb.id
    assert migration.changed, "two different templates, but `changed` is empty"

    wait_state(sb, "running")
    assert sb.template_id == built_template.id
    assert boot_id(sb) != booted, "something changed, so the machine must have been cold-booted"
    assert sb.files.read_text(path) == "kept"
    if built_template.cpu_count and "cpuCount" in migration.changed:
        assert sb.cpu_count == built_template.cpu_count
        assert int(sh(sb, "nproc")) == built_template.cpu_count

    # And back, by id through the client.
    back = client.sandboxes.migrate(sb.id, before)
    assert back.from_template_id == built_template.id
    assert back.to_template_id == before
    wait_state(sb, "running")
    assert sb.template_id == before
    assert sb.files.read_text(path) == "kept"
