"""Fixtures of the end-to-end suite (see README.md in this directory).

The suite talks to a real SB-Box environment through the SDK's public API. Without credentials
every test is skipped.
"""

from __future__ import annotations

import itertools
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

import pytest

import sbbox

from .support import (
    BUILD_IMAGE,
    BUILD_TIMEOUT,
    NO_CREDENTIALS,
    RUN_ID,
    Run,
    SandboxMaker,
    credentials,
    fail,
    learn,
    make_client,
    scrub_report,
    sh,
)

_HERE = Path(__file__).resolve().parent
_RUN: Optional[Run] = None
_DIRS = itertools.count(1)


def pytest_collection_modifyitems(config: pytest.Config, items: List[pytest.Item]) -> None:
    if credentials() is not None:
        return
    skip = pytest.mark.skip(reason=NO_CREDENTIALS)
    for item in items:
        if _HERE in Path(str(item.path)).resolve().parents:
            item.add_marker(skip)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: Any) -> Iterator[None]:
    """Nothing private in the output: the log of a run is public. A failing assertion can show a
    whole record, and a record carries the account's id; it is taken out of every report here,
    before the terminal, the summary or the JUnit XML are written from it."""
    outcome: Any = yield
    scrub_report(outcome.get_result())


def pytest_terminal_summary(terminalreporter: Any) -> None:
    if _RUN is None:
        return
    terminalreporter.write_line(
        f"sdk-e2e run {_RUN.id}: {len(_RUN.sandboxes)} sandbox(es) and {len(_RUN.templates)} template(s) "
        f"created; {len(_RUN.swept)} leftover(s) of earlier runs removed"
    )


# ---------- client and account ----------


@pytest.fixture(scope="session")
def client() -> Iterator[sbbox.Client]:
    """The client of the run: keyless when ``SBBOX_OIDC_AUDIENCE`` is set, else from the API key."""
    if credentials() is None:
        pytest.skip(NO_CREDENTIALS)
    c = make_client()
    refused: Optional[sbbox.SbBoxError] = None
    try:
        c.limits()
    except sbbox.SbBoxError as e:
        refused = e
    if refused is not None:
        c.close()
        fail(
            f"the credentials of this run do not work against {c.base_url}: "
            f"{type(refused).__name__}: {refused}"
        )
    try:
        yield c
    finally:
        c.close()


@pytest.fixture(scope="session")
def limits(client: sbbox.Client) -> Dict[str, Any]:
    """The plan's limits as read at the start of the run (``maxCpu``, ``maxDiskGB`` …)."""
    return client.limits().limits


@pytest.fixture(scope="session")
def regions(client: sbbox.Client) -> sbbox.Regions:
    return client.regions()


# ---------- hygiene ----------


@pytest.fixture(scope="session", autouse=True)
def run(client: sbbox.Client) -> Iterator[Run]:
    """Sweeps the suite's old leftovers first; at the end, checks that this run left nothing."""
    global _RUN
    r = Run(client)
    _RUN = r
    r.sweep()
    yield r
    left = r.leftovers()
    if left:
        fail(f"sdk-e2e run {r.id} did not end clean:\n  " + "\n  ".join(left))


@pytest.fixture
def new_sandbox(run: Run, request: pytest.FixtureRequest) -> Iterator[SandboxMaker]:
    """Creates sandboxes for one test (``.create(**options)``); they are killed when it ends."""
    maker = SandboxMaker(run, request.node.name)
    try:
        yield maker
    finally:
        maker.cleanup()


@pytest.fixture(scope="module")
def shared_sandbox(run: Run, request: pytest.FixtureRequest) -> Iterator[sbbox.Sandbox]:
    """One sandbox from the public base image for the tests of a module that leave its lifecycle
    state alone."""
    maker = SandboxMaker(run, f"shared:{request.module.__name__}")
    try:
        yield maker.create()
    finally:
        maker.cleanup()


@pytest.fixture
def workdir(shared_sandbox: sbbox.Sandbox) -> str:
    """A fresh directory in the shared sandbox, writable by every user."""
    path = f"/tmp/{RUN_ID}-{next(_DIRS)}"
    sh(shared_sandbox, f"mkdir -p {path} && chmod 777 {path}")
    return path


# ---------- templates (slow) ----------


def _build_spec(limits: Dict[str, Any]) -> Dict[str, int]:
    """A small template within the plan: two CPUs when the plan allows, to differ from the base."""
    return {
        "cpu_count": 2 if int(limits.get("maxCpu") or 1) >= 2 else 1,
        "memory_mb": min(2048, int(limits.get("maxMemoryMB") or 2048)),
        "disk_size_gb": min(20, int(limits.get("maxDiskGB") or 20)),
    }


def start_build(client: sbbox.Client, run: Run, suffix: str, **spec: Any) -> sbbox.TemplateBuild:
    """Start a build of the suite's image; skips when the plan's build limit is in the way."""
    try:
        build = client.templates.build(
            name=run.template_name(suffix),
            image=BUILD_IMAGE,
            description=f"{run.template_name(suffix)} (SDK end-to-end test; safe to delete)",
            **spec,
        )
    except sbbox.LimitError as e:
        pytest.skip(
            f"the account cannot start a template build ({e.code}: limit={e.limit}, current={e.current})"
        )
    learn(build.raw)
    run.templates[build.template_id] = suffix
    return build


@pytest.fixture(scope="session")
def template_builds(
    client: sbbox.Client, run: Run, limits: Dict[str, Any], request: pytest.FixtureRequest
) -> Iterator[Dict[str, sbbox.TemplateBuild]]:
    """Starts the builds the selected tests need, together, so they take the time of one:
    ``main`` (shared by the tests that need a template of the run) and ``spare`` (deleted by one)."""
    wanted = {name for item in request.session.items for name in getattr(item, "fixturenames", ())}
    spec = _build_spec(limits)
    builds: Dict[str, sbbox.TemplateBuild] = {}
    try:
        if "built_template" in wanted:
            builds["main"] = start_build(client, run, "main", **spec)
        if "disposable_template" in wanted:
            try:
                builds["spare"] = start_build(client, run, "spare", **dict(spec, cpu_count=1))
            except pytest.skip.Exception:
                if not builds:
                    raise
                # One build slot only: the spare is built when its test asks for it.
        yield builds
    finally:
        for build in builds.values():
            run.delete_template(build.template_id)


@pytest.fixture(scope="session")
def built_template(
    client: sbbox.Client, run: Run, limits: Dict[str, Any], template_builds: Dict[str, sbbox.TemplateBuild]
) -> sbbox.Template:
    """A ready private template built by this run from a public image; deleted at the end."""
    if "main" not in template_builds:
        template_builds["main"] = start_build(client, run, "main", **_build_spec(limits))
    return client.templates.wait_ready(template_builds["main"].template_id, timeout=BUILD_TIMEOUT)


@pytest.fixture(scope="session")
def disposable_template(
    client: sbbox.Client, run: Run, limits: Dict[str, Any], template_builds: Dict[str, sbbox.TemplateBuild]
) -> sbbox.Template:
    """A second ready template, for the test that deletes one."""
    if "spare" not in template_builds:
        if "main" in template_builds:  # it holds the build slot: let it finish first
            client.templates.wait_ready(template_builds["main"].template_id, timeout=BUILD_TIMEOUT)
        template_builds["spare"] = start_build(client, run, "spare", **dict(_build_spec(limits), cpu_count=1))
    return client.templates.wait_ready(template_builds["spare"].template_id, timeout=BUILD_TIMEOUT)
