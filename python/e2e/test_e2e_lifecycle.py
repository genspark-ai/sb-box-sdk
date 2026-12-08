"""Sandbox lifecycle: create, get, list, shared, timeout, freeze, resume, clone, rollback, reset,
kill, metrics."""

from __future__ import annotations

import time
from typing import Dict, Iterator, List

import pytest

import sbbox

from .support import (
    DISK_DIR,
    Run,
    SandboxMaker,
    boot_id,
    parse_ts,
    sh,
    wait_gone,
    wait_state,
    wait_until,
)


def _ids(rows: List[sbbox.SandboxSummary]) -> List[str]:
    return [r.id for r in rows]


# ---------- create ----------


def test_create_with_options(
    client: sbbox.Client, new_sandbox: SandboxMaker, run: Run, regions: sbbox.Regions
) -> None:
    sb = new_sandbox.create(
        region=regions.default,
        timeout=900,
        on_timeout="kill",
        metadata={"colour": "teal"},
        env_vars={"E2E_CREATE_VAR": "from-create"},
    )
    assert sb.id
    assert sb.state == "running"
    assert sb.template_id
    assert sb.region == regions.default
    assert sb.created_at
    assert sb.timeout_at, "a sandbox created with a timeout has no timeoutAt"
    assert sb.metadata.get("colour") == "teal"
    assert sb.metadata.get("e2e_run") == run.id
    url = sb.port_url(8080)
    assert "{port}" not in url and "8080" in url and url.startswith("https://")
    # The record read back is the same sandbox with the same metadata.
    again = client.sandboxes.get(sb.id)
    assert again.id == sb.id
    assert again.metadata.get("colour") == "teal"
    assert sh(sb, 'printf %s "$E2E_CREATE_VAR"') == "from-create"


def test_create_without_timeout_has_no_deadline(new_sandbox: SandboxMaker) -> None:
    sb = new_sandbox.create(timeout=0)
    try:
        assert sb.state == "running"
        assert sb.refresh().timeout_at is None
    finally:
        sb.set_timeout(600)  # never leave a sandbox of the suite without a deadline


def test_create_in_another_region(new_sandbox: SandboxMaker, regions: sbbox.Regions) -> None:
    others = [r for r in regions.regions if r != regions.default]
    if not others:
        pytest.skip(f"the account sees one region only ({regions.regions})")
    # A region can be listed before the default template is built there: try each in turn.
    without_template = []
    for region in others:
        try:
            sb = new_sandbox.create(region=region)
        except sbbox.NotFoundError as e:
            if type(e) is sbbox.NotFoundError and "no ready template" in e.message:
                without_template.append(region)
                continue
            raise
        assert sb.state == "running"
        assert sb.region == region
        assert sh(sb, "echo up").strip() == "up"
        return
    pytest.skip(f"no other region has a ready default template (tried {without_template})")


def test_create_from_template_id(new_sandbox: SandboxMaker, shared_sandbox: sbbox.Sandbox) -> None:
    assert shared_sandbox.template_id
    sb = new_sandbox.create(template_id=shared_sandbox.template_id)
    assert sb.state == "running"
    assert sb.template_id == shared_sandbox.template_id


def test_create_rejects_non_string_metadata(client: sbbox.Client) -> None:
    with pytest.raises(ValueError):
        client.sandboxes.create(metadata={"n": 1})


# ---------- get / list ----------


def test_get_and_connect(client: sbbox.Client, shared_sandbox: sbbox.Sandbox) -> None:
    got = client.sandboxes.get(shared_sandbox.id)
    assert got.id == shared_sandbox.id
    assert got.state == "running"
    assert got.template_id == shared_sandbox.template_id
    assert got.region == shared_sandbox.region
    for field in ("cpu_count", "memory_mb", "disk_size_gb"):
        value = getattr(got, field)
        assert isinstance(value, int) and value > 0, f"{field} = {value!r}"
    assert client.sandboxes.connect(shared_sandbox.id).id == shared_sandbox.id
    # The handle got from `get` is usable.
    assert sh(got, "echo via-get").strip() == "via-get"


def test_refresh(shared_sandbox: sbbox.Sandbox) -> None:
    assert shared_sandbox.refresh() is shared_sandbox
    assert shared_sandbox.state == "running"


def test_list_and_state_filter(client: sbbox.Client, shared_sandbox: sbbox.Sandbox) -> None:
    sid = shared_sandbox.id
    rows = wait_until(
        lambda: [r for r in client.sandboxes.list() if r.id == sid], 30, f"sandbox {sid} in list()"
    )
    row = rows[0]
    assert row.state == "running"
    assert row.template_id == shared_sandbox.template_id
    assert row.region == shared_sandbox.region
    assert "{port}" not in row.port_url(80)

    running = client.sandboxes.list(state="running")
    assert sid in _ids(running)
    assert {r.state for r in running} == {"running"}
    assert sid in _ids(client.sandboxes.list(state=["running", "frozen"]))
    assert sid in _ids(client.sandboxes.list(state="all"))
    frozen = client.sandboxes.list(state="frozen")
    assert sid not in _ids(frozen)
    assert {r.state for r in frozen} <= {"frozen"}


def test_list_rejects_unknown_state(client: sbbox.Client) -> None:
    with pytest.raises(ValueError):
        client.sandboxes.list(state="killed")


def test_shared_sandboxes(client: sbbox.Client) -> None:
    shared = client.sandboxes.shared()
    assert isinstance(shared, list)
    assert all(isinstance(s, sbbox.Sandbox) and s.id for s in shared)


def test_limits_count_a_running_sandbox(client: sbbox.Client, shared_sandbox: sbbox.Sandbox) -> None:
    wait_until(
        lambda: client.limits().usage.get("runningSandboxes", 0) >= 1,
        30,
        f"limits().usage.runningSandboxes >= 1 while sandbox {shared_sandbox.id} runs",
    )


# ---------- timeout ----------


def test_set_timeout_extends_shortens_and_clears(new_sandbox: SandboxMaker) -> None:
    sb = new_sandbox.create(timeout=1800)
    first = parse_ts(sb.refresh().timeout_at)
    assert first is not None, f"sandbox {sb.id}: unreadable timeoutAt {sb.timeout_at!r}"

    sb.set_timeout(300)
    shorter = parse_ts(sb.refresh().timeout_at)
    assert shorter is not None and shorter < first, f"300 s did not shorten: {first} -> {shorter}"

    sb.set_timeout(3600)
    longer = parse_ts(sb.refresh().timeout_at)
    assert longer is not None and longer > first, f"3600 s did not extend: {first} -> {longer}"
    # Both deadlines count from the moment of their call, a few seconds apart.
    assert 3300 - 5 <= (longer - shorter).total_seconds() <= 3300 + 120

    try:
        sb.set_timeout(0)
        assert sb.refresh().timeout_at is None, "set_timeout(0) left a deadline"
    finally:
        sb.set_timeout(600)
    assert sb.refresh().timeout_at is not None


@pytest.fixture(scope="module")
def expiring(run: Run) -> Iterator[Dict[str, sbbox.Sandbox]]:
    """Two sandboxes with a 10 s lifetime, made together so their waits overlap."""
    maker = SandboxMaker(run, "timeout")
    try:
        yield {mode: maker.create(timeout=10, on_timeout=mode) for mode in ("kill", "freeze")}
    finally:
        maker.cleanup()


def test_timeout_kills_the_sandbox(client: sbbox.Client, expiring: Dict[str, sbbox.Sandbox]) -> None:
    wait_gone(client, expiring["kill"].id, timeout=180)


def test_timeout_freezes_the_sandbox(expiring: Dict[str, sbbox.Sandbox]) -> None:
    wait_state(expiring["freeze"], "frozen", timeout=180)


# ---------- freeze / resume ----------


def test_freeze_and_resume_keep_memory_and_disk(client: sbbox.Client, new_sandbox: SandboxMaker) -> None:
    sb = new_sandbox.create()
    booted = boot_id(sb)
    path = f"{DISK_DIR}/e2e-freeze.txt"
    sb.files.write(path, "before-freeze")

    assert sb.freeze() is sb
    assert sb.state == "frozen"
    assert sb.frozen_at
    wait_until(
        lambda: sb.id in _ids(client.sandboxes.list(state="frozen")), 30, f"sandbox {sb.id} in list(frozen)"
    )
    assert sb.id not in _ids(client.sandboxes.list(state="running"))

    assert sb.resume() is sb
    assert sb.state == "running"
    assert boot_id(sb) == booted, "the machine was rebooted between freeze and resume"
    assert sb.files.read_text(path) == "before-freeze"


def test_freeze_without_wait_and_wake_on_use(new_sandbox: SandboxMaker) -> None:
    sb = new_sandbox.create()
    sb.files.write(f"{DISK_DIR}/e2e-wake.txt", "still here")
    sb.freeze(wait=False)
    assert sb.state in ("freezing", "frozen")
    wait_state(sb, "frozen", timeout=120)
    # No resume: the command itself wakes the sandbox.
    assert sh(sb, f"cat {DISK_DIR}/e2e-wake.txt") == "still here"
    wait_state(sb, "running", timeout=60)


def test_lifecycle_by_id_is_idempotent(client: sbbox.Client, new_sandbox: SandboxMaker) -> None:
    """The same calls through ``client.sandboxes.<call>(id)``, without a handle; freeze and
    resume twice each."""
    sid = new_sandbox.create().id
    # Resuming a sandbox that was never frozen answers the running record.
    assert client.sandboxes.resume(sid).state == "running"
    assert client.sandboxes.freeze(sid).state == "frozen"
    # Freezing a frozen sandbox answers 200 "already frozen".
    assert client.sandboxes.freeze(sid).state == "frozen"
    resumed = client.sandboxes.resume(sid, timeout=900)
    assert resumed.state == "running"
    assert resumed.id == sid
    assert client.sandboxes.resume(sid).state == "running"
    assert client.sandboxes.get(sid).timeout_at
    client.sandboxes.set_timeout(sid, 600)
    assert isinstance(client.sandboxes.metrics(sid), list)
    client.sandboxes.kill(sid)
    wait_gone(client, sid)


# ---------- clone / rollback / reset ----------


def test_clone(client: sbbox.Client, new_sandbox: SandboxMaker) -> None:
    src = new_sandbox.create()
    src.files.write(f"{DISK_DIR}/e2e-clone.txt", "from-source")
    src.freeze()  # a save point for the clone to start from
    src.resume()

    clone = new_sandbox.adopt(src.clone(metadata=new_sandbox.metadata({"role": "clone"})))
    assert clone.id and clone.id != src.id
    wait_state(clone, "running")
    assert clone.metadata.get("role") == "clone"
    assert clone.files.read_text(f"{DISK_DIR}/e2e-clone.txt") == "from-source"

    # Two machines from here on: what one writes the other does not see.
    clone.files.write(f"{DISK_DIR}/e2e-clone-only.txt", "clone")
    with pytest.raises(sbbox.NotFoundError):
        src.files.read(f"{DISK_DIR}/e2e-clone-only.txt")
    assert src.refresh().state == "running"

    # The same call by id.
    second = new_sandbox.adopt(client.sandboxes.clone(src.id, version=0, metadata=new_sandbox.metadata()))
    assert second.id not in (src.id, clone.id)
    wait_state(second, "running")
    assert second.files.read_text(f"{DISK_DIR}/e2e-clone.txt") == "from-source"


def _running_after_rollback(sb: sbbox.Sandbox) -> None:
    """Bring a rolled-back sandbox to running. The record was seen to come back ``running``
    every time; ``API.md`` does not promise it, so a frozen one is resumed."""
    if sb.state == "frozen":
        sb.resume()
    wait_state(sb, "running")


def test_rollback_to_a_listed_version(client: sbbox.Client, new_sandbox: SandboxMaker) -> None:
    """``version=0`` is the newest save point; ``versions`` lists the ones before it. Only a
    settled sandbox can be rolled back."""
    sb = new_sandbox.create()
    path = f"{DISK_DIR}/e2e-rollback.txt"
    sb.files.write(path, "v1")
    sb.freeze()

    # The newest save point is the freeze itself: the sandbox comes back as it was frozen.
    assert sb.rollback(version=0) is sb
    _running_after_rollback(sb)
    assert sb.files.read_text(path) == "v1"

    # A running sandbox is refused, and nothing happens to it.
    sb.files.write(path, "v2")
    with pytest.raises(sbbox.ConflictError) as refused:
        sb.rollback()
    assert refused.value.status == 409
    assert type(refused.value) is sbbox.ConflictError, "a state conflict, not a plan limit"
    assert sb.refresh().state == "running"
    assert sb.files.read_text(path) == "v2"

    # A second freeze: the first one's state is now the last entry of the list.
    sb.freeze()
    numbers = [v.version for v in sb.versions]
    assert len(numbers) >= 2 and numbers == sorted(numbers), f"sandbox {sb.id}: versions {sb.versions!r}"
    rolled = client.sandboxes.rollback(sb.id, version=numbers[-1])
    assert rolled.id == sb.id
    sb.refresh()
    _running_after_rollback(sb)
    assert sb.files.read_text(path) == "v1"


def test_rollback_to_the_starting_state_and_to_an_unknown_version(new_sandbox: SandboxMaker) -> None:
    """After the first freeze the list has one entry: the state the sandbox started from."""
    sb = new_sandbox.create()
    path = f"{DISK_DIR}/e2e-rollback.txt"
    sb.files.write(path, "written before the first freeze")
    sb.freeze()
    assert len(sb.versions) == 1, f"sandbox {sb.id}: versions after the first freeze: {sb.versions!r}"
    start = sb.versions[0].version

    with pytest.raises(sbbox.NotFoundError) as unknown:
        sb.rollback(version=start + 1000)
    assert unknown.value.status == 404
    assert sb.refresh().state == "frozen", "a refused rollback changed the sandbox"

    sb.rollback(version=start)
    _running_after_rollback(sb)
    assert sh(sb, "echo up").strip() == "up"
    with pytest.raises(sbbox.NotFoundError):
        sb.files.read(path)


def test_reset_reboots_and_keeps_the_disk(client: sbbox.Client, new_sandbox: SandboxMaker) -> None:
    sb = new_sandbox.create()
    booted = boot_id(sb)
    path = f"{DISK_DIR}/e2e-reset.txt"
    sb.files.write(path, "on-disk")
    sh(sb, "sync")

    assert sb.reset() is sb
    wait_state(sb, "running")
    again = boot_id(sb)
    assert again != booted, "reset did not reboot the machine"
    assert sb.files.read_text(path) == "on-disk"

    # The same call by id.
    assert client.sandboxes.reset(sb.id).id == sb.id
    wait_state(sb, "running")
    assert boot_id(sb) != again
    assert sb.files.read_text(path) == "on-disk"


# ---------- kill ----------


def test_kill(client: sbbox.Client, new_sandbox: SandboxMaker) -> None:
    """Every later call answers 404; test_e2e_errors goes through the calls one by one."""
    sb = new_sandbox.create()
    sb.kill()
    assert sb.state == "killed"
    wait_gone(client, sb.id)
    assert sb.id not in _ids(client.sandboxes.list())
    with pytest.raises(sbbox.NotFoundError):
        sb.refresh()
    with pytest.raises(sbbox.NotFoundError):
        sb.exec("echo no")
    with pytest.raises(sbbox.NotFoundError):
        client.sandboxes.kill(sb.id)


def test_context_manager_kills(client: sbbox.Client, new_sandbox: SandboxMaker) -> None:
    with new_sandbox.create() as sb:
        assert sh(sb, "echo inside").strip() == "inside"
    wait_gone(client, sb.id)


# ---------- metrics ----------


def test_metrics(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    sh(sb, "echo warm")
    deadline = time.monotonic() + 90
    points = sb.metrics()
    while not points and time.monotonic() < deadline:
        time.sleep(5)
        points = sb.metrics()
    assert isinstance(points, list)
    if not points:
        pytest.skip(f"sandbox {sb.id}: no metric point within 90 s of its start")
    point = points[-1]
    assert isinstance(point, sbbox.MetricPoint)
    assert point.timestamp
    assert isinstance(point.timestamp_unix, int) and point.timestamp_unix > 0
    for name in ("cpu_count", "cpu_used_pct", "mem_used", "mem_total", "disk_used", "disk_total"):
        value = getattr(point, name)
        assert isinstance(value, (int, float)) and value >= 0, f"metrics: {name} = {value!r}"

    start, end = point.timestamp_unix - 300, point.timestamp_unix + 300
    window = sb.metrics(start=start, end=end)
    assert window, "the window around a known point is empty"
    assert all(start <= (p.timestamp_unix or 0) <= end for p in window)
