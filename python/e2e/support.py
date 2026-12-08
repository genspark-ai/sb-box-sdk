"""Shared machinery of the end-to-end suite: credentials, the run's marker, bounded waits, cleanup.

Everything the suite creates carries the marker below, so a run can find and remove its own
resources — and only those.
"""

from __future__ import annotations

import datetime as dt
import functools
import hashlib
import os
import re
import threading
import time
import uuid
from typing import Any, Callable, Dict, Generic, Iterator, List, Optional, Sequence, Set, TypeVar

import pytest

import sbbox
from sbbox.errors import redact

T = TypeVar("T")
E = TypeVar("E")

#: ``metadata.purpose`` of every sandbox of the suite, and the prefix of every template name.
PURPOSE = "sdk-e2e"
#: Metadata key that holds the id of the run that made a sandbox.
RUN_KEY = "e2e_run"
RUN_ID = uuid.uuid4().hex[:10]
TEMPLATE_PREFIX = f"{PURPOSE}-"

#: Lifetime of every sandbox of the suite (seconds). A run that dies without cleaning up leaves
#: nothing behind for longer than this: the sandboxes are created with ``on_timeout="kill"``.
SANDBOX_TIMEOUT = 1800
#: The session-start sweep removes the suite's own leftovers older than this (seconds).
LEFTOVER_AGE = 3600
#: How long the sweep may take; it is best effort.
SWEEP_BUDGET = 60.0
#: Budget of one template build (seconds).
BUILD_TIMEOUT = float(os.environ.get("SBBOX_E2E_BUILD_TIMEOUT") or 900)
#: The public image the suite builds its templates from.
BUILD_IMAGE = os.environ.get("SBBOX_E2E_IMAGE") or "ubuntu:24.04"
#: A directory on the sandbox's disk (not a memory file system) that every user may write to.
DISK_DIR = "/var/tmp"

NO_CREDENTIALS = (
    "no SB-Box credentials: set SBBOX_API_KEY (and SBBOX_BASE_URL for another environment), "
    "or SBBOX_OIDC_AUDIENCE in a GitHub Actions job with `permissions: id-token: write`"
)


# ---------- credentials ----------


def credentials() -> Optional[str]:
    """``"oidc"``, ``"key"`` or ``None``: how this run authenticates."""
    if os.environ.get("SBBOX_OIDC_AUDIENCE"):
        return "oidc"
    if os.environ.get("SBBOX_API_KEY") or os.environ.get("GSK_API_KEY"):
        return "key"
    return None


def oidc_audience() -> str:
    return os.environ.get("SBBOX_OIDC_AUDIENCE") or ""


def make_client() -> sbbox.Client:
    audience = oidc_audience()
    if audience:
        return sbbox.Client.from_oidc(lambda: sbbox.github_actions_token(audience))
    return sbbox.Client()


def make_async_client() -> sbbox.AsyncClient:
    audience = oidc_audience()
    if audience:
        return sbbox.AsyncClient.from_oidc(lambda: sbbox.github_actions_token(audience))
    return sbbox.AsyncClient()


# ---------- small helpers ----------


#: Keys of a record whose values never go into the output of a run: the account's id, tokens.
_PRIVATE_KEYS = r"cogen_?id|owner|traffic_?access_?token|api_?key"
_PRIVATE_PAIR = re.compile(rf"""(?i)(?<![a-z_])((?:{_PRIVATE_KEYS})['"]?\s*[:=]\s*['"]?)([^'",\s}})\]]+)""")
_PRIVATE_VALUES: Set[str] = set()


def learn(record: Any) -> None:
    """Remember the private values a record carries, so ``scrub`` hides them wherever they show."""
    if isinstance(record, dict):
        for key, value in record.items():
            if isinstance(value, str) and re.fullmatch(_PRIVATE_KEYS, str(key), re.I):
                if len(value) >= 6:
                    _PRIVATE_VALUES.add(value)
            else:
                learn(value)
    elif isinstance(record, (list, tuple)):
        for value in record:
            learn(value)


def scrub(text: Any) -> str:
    """``text`` without API keys, the account's id or access tokens. Sandbox and template ids stay."""
    out = redact(text)
    for value in sorted(_PRIVATE_VALUES, key=len, reverse=True):
        out = out.replace(value, "<redacted>")
    return _PRIVATE_PAIR.sub(lambda m: f"{m.group(1)}<redacted>", out)


def _scrub_tree(obj: Any, seen: Set[int]) -> Any:
    """Scrub every string inside pytest's failure representation, in place where it can."""
    if isinstance(obj, str):
        return scrub(obj)
    if isinstance(obj, (list, tuple)):
        return type(obj)(_scrub_tree(x, seen) for x in obj)
    if isinstance(obj, dict):
        return {k: _scrub_tree(v, seen) for k, v in obj.items()}
    if hasattr(obj, "__dict__") and type(obj).__module__.startswith("_pytest") and id(obj) not in seen:
        seen.add(id(obj))
        for name, value in list(vars(obj).items()):
            object.__setattr__(obj, name, _scrub_tree(value, seen))
    return obj


def scrub_report(report: Any) -> None:
    """Take private values out of a test report: the failure text, the skip reason and the
    captured output. The terminal, the summary and the JUnit XML are all written from it."""
    longrepr = report.longrepr
    if longrepr is not None:
        try:
            longrepr = _scrub_tree(longrepr, set())
            if scrub(str(longrepr)) != str(longrepr):
                longrepr = scrub(str(longrepr))
        except Exception:  # noqa: BLE001 - an unknown shape: fall back to plain text
            longrepr = scrub(str(report.longrepr))
        report.longrepr = longrepr
    report.sections = [(name, scrub(content)) for name, content in report.sections]


def fail(message: str) -> Any:
    """Fail the test with ``message`` (private values scrubbed, no traceback noise)."""
    pytest.fail(scrub(message), pytrace=False)


def parse_ts(value: Any) -> Optional[dt.datetime]:
    """A timestamp of a record as an aware datetime; ``None`` when it cannot be read."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) or (isinstance(value, str) and re.fullmatch(r"\d+(\.\d+)?", value)):
        number = float(value)
        if number > 1e11:  # milliseconds
            number /= 1000
        return dt.datetime.fromtimestamp(number, tz=dt.timezone.utc)
    text = str(value).strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    m = re.fullmatch(r"(.*[T ]\d\d:\d\d:\d\d)(\.\d+)?(.*)", text)
    if m:  # Python 3.9 reads only 3 or 6 fractional digits
        frac = (m.group(2) or ".0")[1:]
        text = f"{m.group(1)}.{(frac + '000000')[:6]}{m.group(3)}"
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.timezone.utc)


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def payload(size: int, seed: int = 0) -> bytes:
    """``size`` bytes that are cheap to make, do not compress to nothing and differ per ``seed``."""
    block = hashlib.sha256(f"{RUN_ID}:{seed}".encode()).digest()
    out = bytearray()
    counter = 0
    while len(out) < size:
        out += hashlib.sha256(block + counter.to_bytes(8, "big")).digest()
        counter += 1
    return bytes(out[:size])


def wait_until(probe: Callable[[], T], timeout: float, what: str, *, interval: float = 1.0) -> T:
    """Call ``probe`` until it returns something truthy; fail with ``what`` after ``timeout`` s."""
    deadline = time.monotonic() + timeout
    while True:
        last = probe()
        if last:
            return last
        if time.monotonic() >= deadline:
            fail(f"{what}: not reached within {timeout:g}s (last: {last!r})")
        time.sleep(min(interval, max(0.05, deadline - time.monotonic())))


def run_bounded(fn: Callable[[], T], timeout: float, what: str) -> T:
    """Run a call that has no deadline of its own on a thread and give up after ``timeout`` s."""
    box: Dict[str, Any] = {}

    def target() -> None:
        try:
            box["value"] = fn()
        except BaseException as e:  # noqa: BLE001 - handed to the test thread
            box["error"] = e

    thread = threading.Thread(target=target, daemon=True, name=f"e2e-bounded:{what}")
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        fail(f"{what}: still running after {timeout:g}s")
    if "error" in box:
        raise box["error"]
    value: T = box["value"]
    return value


class Follower(Generic[E]):
    """Reads an event stream on a thread, so a test can act while the stream is open and never
    waits for it without a deadline."""

    def __init__(self, stream: Callable[[], Iterator[E]], what: str) -> None:
        self.what = what
        self.events: List[E] = []
        self.error: Optional[BaseException] = None
        self._cond = threading.Condition()
        self._done = False
        self._thread = threading.Thread(
            target=self._run, args=(stream,), daemon=True, name=f"e2e-follow:{what}"
        )
        self._thread.start()

    def _run(self, stream: Callable[[], Iterator[E]]) -> None:
        try:
            for ev in stream():
                with self._cond:
                    self.events.append(ev)
                    self._cond.notify_all()
        except BaseException as e:  # noqa: BLE001 - reported by wait_for / finish
            self.error = e
        finally:
            with self._cond:
                self._done = True
                self._cond.notify_all()

    @property
    def done(self) -> bool:
        return self._done

    def snapshot(self) -> List[E]:
        with self._cond:
            return list(self.events)

    def _check(self) -> None:
        if self.error is not None:
            raise AssertionError(redact(f"{self.what}: the stream failed: {self.error!r}")) from self.error

    def wait_for(self, seen: Callable[[List[E]], bool], timeout: float, what: str) -> bool:
        """Wait until ``seen(events)``; ``False`` when ``timeout`` passed or the stream ended first."""
        deadline = time.monotonic() + timeout
        with self._cond:
            while not seen(self.events):
                self._check()
                remaining = deadline - time.monotonic()
                if self._done or remaining <= 0:
                    return False
                self._cond.wait(remaining)
        return True

    def expect(self, seen: Callable[[List[E]], bool], timeout: float, what: str) -> None:
        if not self.wait_for(seen, timeout, what):
            state = "the stream ended" if self._done else f"nothing after {timeout:g}s"
            fail(f"{self.what}: {what}: {state}; events so far: {self.snapshot()!r:.600}")

    def finish(self, timeout: float) -> List[E]:
        """Wait for the stream to end and return every event."""
        self._thread.join(timeout)
        if self._thread.is_alive():
            fail(f"{self.what}: the stream did not end within {timeout:g}s; events: {self.snapshot()!r:.600}")
        self._check()
        return self.snapshot()


def output(events: Sequence[Any], kind: str = "stdout") -> str:
    """The text carried by the events of one kind, joined."""
    return "".join(ev.data for ev in events if ev.kind == kind)


def wait_state(sb: sbbox.Sandbox, state: str, timeout: float = 120) -> sbbox.Sandbox:
    """Refresh ``sb`` until it is in ``state``."""
    deadline = time.monotonic() + timeout
    while True:
        sb.refresh()
        if sb.state == state:
            return sb
        if time.monotonic() >= deadline:
            fail(f"sandbox {sb.id}: expected state {state!r} within {timeout:g}s, last state {sb.state!r}")
        time.sleep(1.0)


def is_gone(client: sbbox.Client, sandbox_id: str) -> bool:
    try:
        client.sandboxes.get(sandbox_id)
    except sbbox.NotFoundError:
        return True
    return False


def wait_gone(client: sbbox.Client, sandbox_id: str, timeout: float = 30) -> None:
    """A killed sandbox answers 404; allow the kill a moment to be seen by every reader."""
    deadline = time.monotonic() + timeout
    while not is_gone(client, sandbox_id):
        if time.monotonic() >= deadline:
            fail(f"sandbox {sandbox_id}: still visible {timeout:g}s after it was killed")
        time.sleep(1.0)


def template_gone(client: sbbox.Client, template_id: str) -> bool:
    try:
        client.templates.get(template_id)
    except sbbox.NotFoundError:
        return True
    return False


def sh(sb: sbbox.Sandbox, command: str, **kw: Any) -> str:
    """Run a shell command that must succeed; its stdout."""
    res = sb.exec(command, **kw)
    if res.exit_code != 0:
        fail(f"sandbox {sb.id}: `{command}` exited {res.exit_code}: {res.stderr.strip()!r:.300}")
    return res.stdout


def boot_id(sb: sbbox.Sandbox) -> str:
    """Changes on every boot of the machine, and only then."""
    value = sh(sb, "cat /proc/sys/kernel/random/boot_id").strip()
    assert value, f"sandbox {sb.id}: empty boot id"
    return value


# ---------- the run: marker, registry, cleanup ----------


class Run:
    """Everything one session of the suite created, and how to remove it."""

    def __init__(self, client: sbbox.Client) -> None:
        self.client = client
        self.id = RUN_ID
        self.started = now()
        #: id → label of every sandbox / template this run made (kept after removal).
        self.sandboxes: Dict[str, str] = {}
        self.templates: Dict[str, str] = {}
        self.killed: Set[str] = set()
        self.deleted: Set[str] = set()
        self.swept: List[str] = []
        self.problems: List[str] = []

    # -- marker
    def metadata(self, label: str, extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        md = {"purpose": PURPOSE, RUN_KEY: self.id, "e2e_test": label[:80]}
        md.update(extra or {})
        return md

    def template_name(self, suffix: str) -> str:
        return f"{TEMPLATE_PREFIX}{self.id}-{suffix}"

    def _is_mine(self, metadata: Dict[str, Any]) -> bool:
        return metadata.get("purpose") == PURPOSE and RUN_KEY in metadata

    def _metadata_of(self, row: sbbox.SandboxSummary) -> Dict[str, Any]:
        """The list's rows are compact; the metadata comes from the record."""
        md = row.raw.get("metadata")
        if isinstance(md, dict):
            return md
        try:
            return self.client.sandboxes.get(row.id).metadata
        except sbbox.SbBoxError:
            return {}

    # -- sandboxes
    def create(self, label: str, **kw: Any) -> sbbox.Sandbox:
        """``client.sandboxes.create`` with the run's marker, a bounded lifetime and a registry entry."""
        kw["metadata"] = self.metadata(label, kw.get("metadata"))
        kw.setdefault("timeout", SANDBOX_TIMEOUT)
        kw.setdefault("on_timeout", "kill")
        try:
            sb = self.client.sandboxes.create(**kw)
        except sbbox.LimitError as e:
            pytest.skip(
                scrub(
                    f"the account cannot start another sandbox ({e.code}: limit={e.limit}, "
                    f"current={e.current}, requested={e.requested}): {e.message}"
                )
            )
        self.adopt(sb, label)
        return sb

    def adopt(self, sb: sbbox.Sandbox, label: str) -> sbbox.Sandbox:
        learn(sb.raw)
        self.adopt_id(sb.id, label)
        return sb

    def adopt_id(self, sandbox_id: str, label: str) -> None:
        """Register a sandbox this run made, so the end-of-run check removes and reports it."""
        self.sandboxes[sandbox_id] = label

    def kill(self, sandbox_id: str) -> None:
        """Kill a sandbox of this run; one that is already gone is fine."""
        self.killed.add(sandbox_id)
        try:
            self.client.sandboxes.kill(sandbox_id)
        except sbbox.NotFoundError:
            return
        except sbbox.SbBoxError as e:
            self.problems.append(f"sandbox {sandbox_id} could not be killed: {type(e).__name__}: {e}")

    # -- templates
    def delete_template(self, template_id: str) -> None:
        self.deleted.add(template_id)
        try:
            self.client.templates.delete(template_id)
        except sbbox.NotFoundError:
            return
        except sbbox.SbBoxError as e:
            self.problems.append(f"template {template_id} could not be deleted: {type(e).__name__}: {e}")

    # -- session start: leftovers of earlier runs
    def sweep(self) -> None:
        """Remove the suite's own resources older than ``LEFTOVER_AGE``. Nothing else is touched:
        a sandbox must carry the suite's metadata, a template the suite's name and this owner."""
        deadline = time.monotonic() + SWEEP_BUDGET
        cutoff = now() - dt.timedelta(seconds=LEFTOVER_AGE)
        try:
            for row in self.client.sandboxes.list():
                if time.monotonic() >= deadline:
                    break
                created = parse_ts(row.created_at)
                if created is None or created > cutoff:
                    continue
                if self._is_mine(self._metadata_of(row)):
                    self.kill(row.id)
                    self.swept.append(row.id)
            for tpl in self.client.templates.list():
                if time.monotonic() >= deadline:
                    break
                created = parse_ts(tpl.created_at)
                if created is None or created > cutoff:
                    continue
                if (tpl.name or "").startswith(TEMPLATE_PREFIX) and tpl.is_owner is True:
                    self.delete_template(tpl.id)
                    self.swept.append(tpl.id)
        except sbbox.SbBoxError as e:
            self.problems.append(f"the leftover sweep stopped early: {type(e).__name__}: {e}")

    # -- session end: nothing of this run may be left
    def leftovers(self) -> List[str]:
        """What this run left behind (after removing it), as a list of findings."""
        found: List[str] = []
        for sid, label in self.sandboxes.items():
            # A sandbox the run killed gets a moment for the kill to be seen; one it never killed
            # is a finding in itself.
            if sid in self.killed and _eventually(functools.partial(is_gone, self.client, sid)):
                continue
            if is_gone(self.client, sid):
                continue
            self.kill(sid)
            found.append(f"sandbox {sid} ({label}) was still there at the end of the run; killed now")
        for tid, label in self.templates.items():
            if tid in self.deleted and _eventually(functools.partial(template_gone, self.client, tid)):
                continue
            if template_gone(self.client, tid):
                continue
            self.delete_template(tid)
            found.append(f"template {tid} ({label}) was still there at the end of the run; deleted now")
        # Anything carrying this run's id that the registry never saw (a call that failed half way).
        since = self.started - dt.timedelta(minutes=10)
        try:
            for row in self.client.sandboxes.list():
                created = parse_ts(row.created_at)
                if row.id in self.sandboxes or (created is not None and created < since):
                    continue
                if self._metadata_of(row).get(RUN_KEY) == self.id:
                    self.kill(row.id)
                    found.append(f"sandbox {row.id} of this run was not tracked; killed now")
            for tpl in self.client.templates.list():
                if tpl.id not in self.templates and (tpl.name or "").startswith(self.template_name("")):
                    self.delete_template(tpl.id)
                    found.append(f"template {tpl.id} ({tpl.name}) of this run was not tracked; deleted now")
        except sbbox.SbBoxError as e:
            found.append(f"the end-of-run check could not list the account: {type(e).__name__}: {e}")
        return [scrub(f) for f in found + self.problems]


def _eventually(probe: Callable[[], bool], timeout: float = 30) -> bool:
    deadline = time.monotonic() + timeout
    while not probe():
        if time.monotonic() >= deadline:
            return False
        time.sleep(1.0)
    return True


class SandboxMaker:
    """What a test uses to create sandboxes: each is removed when the test (or module) ends."""

    def __init__(self, run: Run, label: str) -> None:
        self.run = run
        self.label = label
        self.made: List[str] = []

    def create(self, **kw: Any) -> sbbox.Sandbox:
        sb = self.run.create(self.label, **kw)
        self.made.append(sb.id)
        return sb

    def adopt(self, sb: sbbox.Sandbox) -> sbbox.Sandbox:
        """Take charge of a sandbox the test made another way (a clone)."""
        self.run.adopt(sb, self.label)
        self.made.append(sb.id)
        return sb

    def metadata(self, extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        return self.run.metadata(self.label, extra)

    def cleanup(self) -> None:
        for sid in self.made:
            self.run.kill(sid)
