"""Commands that run to their end: POST /sandboxes/{id}/exec and /sse/exec."""

from __future__ import annotations

from typing import List

import pytest

import sbbox

from .support import output, run_bounded, sh


def test_exec_shell_string(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.exec("echo hello && echo $((6 * 7))")
    assert isinstance(res, sbbox.CommandResult)
    assert res.stdout == "hello\n42\n"
    assert res.stderr == ""
    assert res.exit_code == 0
    assert res.ok


def test_exec_argv_is_not_interpreted(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.exec(["/bin/echo", "a b", "$HOME", "*"])
    assert res.stdout == "a b $HOME *\n"
    assert res.exit_code == 0


def test_exec_env(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.exec('printf "%s|%s" "$E2E_A" "$E2E_B"', env={"E2E_A": "one two", "E2E_B": "x=y"})
    assert res.stdout == "one two|x=y"


def test_exec_cwd(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    assert shared_sandbox.exec("pwd", cwd=workdir).stdout.strip() == workdir
    assert shared_sandbox.exec(["/bin/pwd"], cwd="/").stdout.strip() == "/"


def test_exec_user(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    default_user = sh(sb, "id -un").strip()
    assert default_user
    assert sb.exec("id -un", user=default_user).stdout.strip() == default_user
    as_root = sb.exec("id -u", user="root")
    assert as_root.exit_code == 0, as_root.stderr
    assert as_root.stdout.strip() == "0"


def test_exec_non_zero_exit_is_data(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.exec("echo out; echo err >&2; exit 3")
    assert res.exit_code == 3
    assert not res.ok
    assert res.stdout == "out\n"
    assert res.stderr == "err\n"


def test_exec_large_output(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.exec("seq 1 50000")
    assert res.exit_code == 0
    lines = res.stdout.split()
    assert len(lines) == 50000 and lines[0] == "1" and lines[-1] == "50000"


def test_exec_timeout(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    with pytest.raises(sbbox.CommandTimeoutError) as timed_out:
        sb.exec("sleep 120", timeout=2)
    err = timed_out.value
    assert err.status == 408
    assert err.killed is True
    assert isinstance(err.detail, dict) and err.detail.get("stage") == "timeout"
    # The sandbox is fine afterwards.
    assert sh(sb, "echo after").strip() == "after"


def test_exec_rejects_an_empty_command(shared_sandbox: sbbox.Sandbox) -> None:
    with pytest.raises(ValueError):
        shared_sandbox.exec([])


def test_exec_stream_events(shared_sandbox: sbbox.Sandbox) -> None:
    events = run_bounded(
        lambda: list(shared_sandbox.exec_stream("echo a; echo b >&2; exit 3")), 90, "exec_stream"
    )
    kinds = [ev.kind for ev in events]
    assert kinds[0] == "execId" and events[0].exec_id
    assert kinds[-1] == "exit" and events[-1].exit_code == 3
    assert set(kinds[1:-1]) <= {"stdout", "stderr"}
    assert output(events, "stdout") == "a\n"
    assert output(events, "stderr") == "b\n"
    assert all(ev.seq for ev in events if ev.kind in ("stdout", "stderr")), "an output event without id:"


def test_exec_stream_options(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    events = run_bounded(
        lambda: list(
            shared_sandbox.exec_stream('printf "%s|%s" "$PWD" "$E2E_S"', cwd=workdir, env={"E2E_S": "v"})
        ),
        90,
        "exec_stream with options",
    )
    assert output(events) == f"{workdir}|v"
    assert events[-1].kind == "exit" and events[-1].exit_code == 0


def test_exec_stream_arrives_in_order(shared_sandbox: sbbox.Sandbox) -> None:
    events = run_bounded(
        lambda: list(shared_sandbox.exec_stream("for i in 1 2 3; do echo $i; sleep 1; done")),
        90,
        "exec_stream loop",
    )
    assert output(events) == "1\n2\n3\n"
    assert events[-1].exit_code == 0


def test_exec_with_callbacks(shared_sandbox: sbbox.Sandbox) -> None:
    out: List[str] = []
    err: List[str] = []
    res = run_bounded(
        lambda: shared_sandbox.exec(
            "echo one; echo two >&2; echo three; exit 5", on_stdout=out.append, on_stderr=err.append
        ),
        90,
        "exec with callbacks",
    )
    assert res.exit_code == 5
    assert res.stdout == "one\nthree\n" == "".join(out)
    assert res.stderr == "two\n" == "".join(err)


def test_exec_with_callbacks_timeout(shared_sandbox: sbbox.Sandbox) -> None:
    seen: List[str] = []
    with pytest.raises(sbbox.CommandTimeoutError) as timed_out:
        run_bounded(
            lambda: shared_sandbox.exec("echo started; sleep 120", timeout=2, on_stdout=seen.append),
            90,
            "streamed exec that times out",
        )
    assert timed_out.value.status == 408
    assert "".join(seen) == "started\n"
