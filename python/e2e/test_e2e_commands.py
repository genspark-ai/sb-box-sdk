"""Background commands: /commands/start, list, {execId}/input, close, wait, connect, kill,
send-stdin."""

from __future__ import annotations

from typing import Callable, List

import sbbox

from .support import Follower, output, run_bounded


def _follow(cmd: sbbox.BackgroundCommand) -> "Follower[sbbox.ExecEvent]":
    return Follower(cmd.connect, f"connect() of command {cmd.exec_id} in sandbox {cmd.sandbox_id}")


def _saw(text: str, kind: str = "stdout") -> Callable[[List[sbbox.ExecEvent]], bool]:
    return lambda events: text in output(events, kind)


def test_start_list_wait(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    cmd = sb.commands.start("read line; exit 7")
    assert isinstance(cmd, sbbox.BackgroundCommand)
    assert cmd.exec_id
    assert cmd.pid > 0
    assert cmd.sandbox_id == sb.id

    listed = [p for p in sb.commands.list() if p.exec_id == cmd.exec_id]
    assert len(listed) == 1, f"the running command is not in commands.list(): {sb.commands.list()!r}"
    assert listed[0].pid == cmd.pid
    assert listed[0].sandbox_id == sb.id

    assert cmd.input("go\n") == 3
    assert cmd.wait(timeout=60) == 7


def test_start_options(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    cmd = shared_sandbox.commands.start(
        'printf "%s|%s\\n" "$PWD" "$E2E_BG"; read line; exit 0', cwd=workdir, env={"E2E_BG": "bg value"}
    )
    follower = _follow(cmd)
    follower.expect(_saw(f"{workdir}|bg value\n"), 60, "the command's first line")
    cmd.close()
    assert cmd.wait(timeout=60) == 0
    follower.finish(60)


def test_input_and_connect(shared_sandbox: sbbox.Sandbox) -> None:
    cmd = shared_sandbox.commands.start('read a; echo "got:$a"; echo "warn:$a" >&2; read b; exit 5')
    follower = _follow(cmd)
    assert cmd.input("hello\n") == len("hello\n")
    follower.expect(_saw("got:hello\n"), 60, "the echo of the first line")
    follower.expect(_saw("warn:hello\n", "stderr"), 60, "the stderr line")
    assert cmd.input(b"bye\n") == 4
    events = follower.finish(60)

    assert events[-1].kind == "done"
    assert {ev.kind for ev in events} <= {"stdout", "stderr", "done"}
    assert all(ev.seq for ev in events if ev.kind in ("stdout", "stderr"))
    assert "got:hello\n" in output(events, "stdout") and "warn:hello\n" in output(events, "stderr")
    assert (cmd.stdout, cmd.stderr) == ("", ""), "iterating connect() keeps nothing on the handle"
    assert cmd.wait(timeout=60) == 5


def test_send_stdin_by_pid_and_close(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    cmd = sb.commands.start('read a; echo "pid-got:$a"; cat >/dev/null; exit 9')
    follower = _follow(cmd)
    sb.commands.send_stdin(cmd.pid, "via-pid\n")
    follower.expect(_saw("pid-got:via-pid\n"), 60, "the echo of the line sent by pid")
    # `cat` ends when its input is closed, and only then.
    cmd.close()
    assert cmd.wait(timeout=60) == 9
    follower.finish(60)


def test_kill(shared_sandbox: sbbox.Sandbox) -> None:
    cmd = shared_sandbox.commands.start("echo up; exec sleep 600")
    follower = _follow(cmd)
    follower.expect(_saw("up\n"), 60, "the command's first line")
    cmd.kill()
    code = cmd.wait(timeout=60)
    assert code != 0, "a command killed with signal 9 reported exit code 0"
    follower.finish(60)


def test_kill_by_pid_with_a_signal(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    cmd = sb.commands.start("trap 'exit 42' TERM; echo ready; while :; do sleep 0.2; done")
    follower = _follow(cmd)
    follower.expect(_saw("ready\n"), 60, "the trap being in place")
    sb.commands.kill(cmd.pid, signal=15)
    assert cmd.wait(timeout=60) == 42
    follower.finish(60)


def test_result_follows_to_the_end(shared_sandbox: sbbox.Sandbox) -> None:
    out: List[str] = []
    err: List[str] = []
    cmd = shared_sandbox.commands.start("sleep 3; echo out; echo err >&2; exit 4")
    res = run_bounded(lambda: cmd.result(on_stdout=out.append, on_stderr=err.append), 90, "result()")
    assert isinstance(res, sbbox.CommandResult)
    assert res.exit_code == 4
    assert res.stdout == "out\n" == "".join(out)
    assert res.stderr == "err\n" == "".join(err)


def test_detach_and_reattach_from_seq(shared_sandbox: sbbox.Sandbox) -> None:
    cmd = shared_sandbox.commands.start("echo one; read a; echo two; read b; exit 0")

    def first_chunk() -> sbbox.ExecEvent:
        for ev in cmd.connect():
            if ev.kind == "stdout":
                return ev  # leaving the loop detaches
        raise AssertionError("the stream ended without output")

    first = run_bounded(first_chunk, 60, "first output of the command")
    assert first.data == "one\n"
    assert first.seq is not None

    # Detaching did not kill it: it still takes input and answers.
    cmd.input("\n")
    again: "Follower[sbbox.ExecEvent]" = Follower(
        lambda: cmd.connect(from_seq=int(first.seq or 0)), f"re-attach to command {cmd.exec_id}"
    )
    again.expect(_saw("two\n"), 60, "the output after re-attaching")
    cmd.close()
    events = again.finish(60)
    assert output(events) == "two\n", "output before from_seq was replayed"
    assert events[-1].kind == "done"
    assert cmd.wait(timeout=60) == 0


def test_connect_to_a_finished_command_ends(shared_sandbox: sbbox.Sandbox) -> None:
    cmd = shared_sandbox.commands.start("sleep 2; exit 0")
    assert cmd.wait(timeout=60) == 0
    # 404, or `error` then `done`: either way the iterator ends.
    events = run_bounded(lambda: list(cmd.connect()), 60, "connect() after the command exited")
    assert {ev.kind for ev in events} <= {"stdout", "stderr", "error", "done"}
