"""Resources: PATCH /sandboxes/{id}/resources (grow the disk)."""

from __future__ import annotations

from typing import Any, Dict, Iterator

import pytest

import sbbox

from .support import Run, SandboxMaker

APPLIED = ("host+guest", "host", "recorded")
PENDING = ("guest-resize", "next-resume")


@pytest.fixture(scope="module")
def disk_sandbox(run: Run) -> Iterator[sbbox.Sandbox]:
    """A sandbox whose disk the tests of this module grow, one GB at a time."""
    maker = SandboxMaker(run, "resources")
    try:
        yield maker.create()
    finally:
        maker.cleanup()


def _disk(sb: sbbox.Sandbox) -> int:
    size = sb.refresh().disk_size_gb
    assert isinstance(size, int) and size > 0, f"sandbox {sb.id}: the record has no diskSizeGB ({size!r})"
    return size


def _max_disk(limits: Dict[str, Any]) -> int:
    return int(limits["maxDiskGB"])


def _check(update: sbbox.ResourceUpdate) -> None:
    assert update.applied.get("diskSizeGB") in APPLIED, f"applied = {update.applied!r}"
    assert set(update.pending) <= {"diskSizeGB"}, f"pending = {update.pending!r}"
    if update.pending:
        assert update.pending["diskSizeGB"] in PENDING, f"pending = {update.pending!r}"
    assert update.done == (not update.pending)
    assert update.sandbox.get("id"), "the answer carries no sandbox record"


def test_grow_disk(disk_sandbox: sbbox.Sandbox, limits: Dict[str, Any]) -> None:
    sb = disk_sandbox
    size = _disk(sb)
    if size + 1 > _max_disk(limits):
        with pytest.raises(sbbox.LimitError) as denied:
            sb.grow_disk(size + 1)
        assert denied.value.code == "sb_box_spec_limit"
        return
    update = sb.grow_disk(size + 1)
    _check(update)
    assert update.sandbox["id"] == sb.id
    if update.done:
        assert sb.disk_size_gb == size + 1
        assert _disk(sb) == size + 1


def test_grow_disk_later_by_id(
    client: sbbox.Client, disk_sandbox: sbbox.Sandbox, limits: Dict[str, Any]
) -> None:
    sb = disk_sandbox
    size = _disk(sb)
    if size + 1 > _max_disk(limits):
        pytest.skip(f"the disk is at the plan's maximum already ({size} GB of {_max_disk(limits)} GB)")
    update = client.sandboxes.grow_disk(sb.id, size + 1, apply="later")
    _check(update)
    assert update.applied["diskSizeGB"] == "recorded"
    assert not update.done


def test_grow_disk_to_the_current_size_changes_nothing(disk_sandbox: sbbox.Sandbox) -> None:
    sb = disk_sandbox
    size = _disk(sb)
    update = sb.grow_disk(size)
    assert isinstance(update, sbbox.ResourceUpdate)
    assert _disk(sb) == size


def test_grow_disk_cannot_shrink(disk_sandbox: sbbox.Sandbox) -> None:
    sb = disk_sandbox
    size = _disk(sb)
    with pytest.raises(sbbox.ValidationError) as refused:
        sb.grow_disk(size - 1)
    assert refused.value.status == 400
    assert _disk(sb) == size


def test_grow_disk_beyond_the_plan(disk_sandbox: sbbox.Sandbox, limits: Dict[str, Any]) -> None:
    sb = disk_sandbox
    size = _disk(sb)
    with pytest.raises(sbbox.LimitError) as denied:
        sb.grow_disk(max(size, _max_disk(limits)) + 1)
    err = denied.value
    assert err.status == 409
    assert err.code == "sb_box_spec_limit"
    assert err.limit is not None
    assert _disk(sb) == size


def test_grow_disk_rejects_unknown_apply(disk_sandbox: sbbox.Sandbox) -> None:
    with pytest.raises(ValueError):
        disk_sandbox.grow_disk(100, apply="soon")
