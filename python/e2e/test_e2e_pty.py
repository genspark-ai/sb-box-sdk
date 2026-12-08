"""Terminals over HTTP: POST /pty, {execId}/input, resize, connect, kill.

The WebSocket terminal (``/ws/pty``) is not part of the Python SDK and is not covered here.
"""

from __future__ import annotations

import time
from typing import Callable, List

import sbbox

from .support import Follower, fail


def _follow(pty: sbbox.Pty) -> "Follower[sbbox.PtyEvent]":
    return Follower(pty.connect, f"connect() of terminal {pty.exec_id} in sandbox {pty.sandbox_id}")


def _screen(events: List[sbbox.PtyEvent]) -> str:
    return "".join(ev.data for ev in events if ev.kind == "data")


def _type_until(
    pty: sbbox.Pty, follower: "Follower[sbbox.PtyEvent]", line: str, shown: Callable[[str], bool], what: str
) -> None:
    """Type ``line`` until the terminal shows what it prints. Typing again is harmless and covers
    the moment before the output stream is attached."""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        pty.input(line)
        if follower.wait_for(lambda events: shown(_screen(events)), 5, what):
            return
        if follower.done:
            break
    fail(
        f"terminal {pty.exec_id} in sandbox {pty.sandbox_id}: {what}; screen: {_screen(follower.snapshot())!r:.600}"
    )


def test_pty_input_resize_exit(shared_sandbox: sbbox.Sandbox) -> None:
    pty = shared_sandbox.pty.open(rows=24, cols=80)
    assert isinstance(pty, sbbox.Pty)
    assert pty.exec_id
    assert pty.pid > 0
    follower = _follow(pty)
    try:
        # The typed text holds no "pty-42": only the shell's answer does.
        _type_until(pty, follower, "echo pty-$((6*7))\n", lambda s: "pty-42" in s, "the answer to `echo`")
        _type_until(
            pty, follower, "stty size\n", lambda s: "24 80" in s, "the size the terminal was opened with"
        )
        pty.resize(40, 132)
        _type_until(pty, follower, "stty size\n", lambda s: "40 132" in s, "the size after resize(40, 132)")
        pty.input(b"exit 3\n")
        events = follower.finish(60)
    finally:
        if not follower.done:
            pty.kill()
    assert events[-1].kind == "exit"
    assert events[-1].exit_code == 3
    assert {ev.kind for ev in events} == {"data", "exit"}


def test_pty_command_cwd_env(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    pty = shared_sandbox.pty.open(["/bin/sh"], rows=30, cols=100, cwd=workdir, env={"E2E_PTY": "pty value"})
    follower = _follow(pty)
    try:
        _type_until(
            pty,
            follower,
            'printf "%s|%s|%s\\n" "$PWD" "$E2E_PTY" "$(stty size)"\n',
            lambda s: f"{workdir}|pty value|30 100" in s,
            "the working directory, variable and size given to open()",
        )
        pty.input("exit\n")
        events = follower.finish(60)
    finally:
        if not follower.done:
            pty.kill()
    assert events[-1].kind == "exit"
    assert events[-1].exit_code == 0


def test_pty_kill(shared_sandbox: sbbox.Sandbox) -> None:
    pty = shared_sandbox.pty.open()
    follower = _follow(pty)
    _type_until(pty, follower, "echo pty-$((6*7))\n", lambda s: "pty-42" in s, "the answer to `echo`")
    pty.kill()
    events = follower.finish(60)
    assert events, "the stream ended without any event"
    assert events[-1].kind == "exit"
