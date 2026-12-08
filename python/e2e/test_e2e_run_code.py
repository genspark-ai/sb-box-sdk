"""Code interpreter: POST /sandboxes/{id}/run-code."""

from __future__ import annotations

import pytest

import sbbox

from .support import SandboxMaker


def test_run_code_result(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.run_code("1 + 1")
    assert isinstance(res, sbbox.CodeResult)
    assert res.error is None
    assert res.complete is True
    assert res.text == "2"
    assert res.results and res.results[-1].is_main_result
    assert isinstance(res.execution_count, int)


def test_run_code_stdout_and_stderr(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.run_code('import sys\nprint("to out")\nprint("to err", file=sys.stderr)')
    assert res.error is None
    assert res.stdout == "to out\n"
    assert res.stderr == "to err\n"
    assert res.text is None, "a statement has no result"


def test_run_code_keeps_state(shared_sandbox: sbbox.Sandbox) -> None:
    sb = shared_sandbox
    first = sb.run_code("e2e_counter = 41")
    assert first.error is None
    second = sb.run_code("e2e_counter + 1")
    assert second.text == "42"


def test_run_code_error_is_data(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.run_code('print("before")\n1 / 0')
    assert res.error is not None
    assert isinstance(res.error, sbbox.CodeError)
    assert res.error.name == "ZeroDivisionError"
    assert "division by zero" in res.error.value
    assert res.error.traceback
    assert res.stdout == "before\n"
    assert res.text is None
    # The interpreter is still there.
    assert shared_sandbox.run_code("2 * 3").text == "6"


def test_run_code_env(shared_sandbox: sbbox.Sandbox) -> None:
    res = shared_sandbox.run_code('import os\nos.environ.get("E2E_RC")', env={"E2E_RC": "rc value"})
    assert res.error is None
    assert res.text == "rc value"  # the text of a string result is the string itself


def test_run_code_sees_the_sandbox(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    sb = shared_sandbox
    sb.files.write(f"{workdir}/n.txt", "20")
    res = sb.run_code(f'int(open("{workdir}/n.txt").read()) + 1')
    assert res.text == "21"


def test_run_code_rejects_unknown_images_mode(shared_sandbox: sbbox.Sandbox) -> None:
    with pytest.raises(ValueError):
        shared_sandbox.run_code("1", images="inline")


@pytest.mark.slow
def test_run_code_without_an_interpreter(new_sandbox: SandboxMaker, built_template: sbbox.Template) -> None:
    """A template built from a plain OS image has no interpreter."""
    sb = new_sandbox.create(template_id=built_template.id)
    try:
        res = sb.run_code("1 + 1")
    except (sbbox.InterpreterUnavailableError, sbbox.InterpreterStartFailedError) as e:
        assert e.status in (409, 502)
        assert e.code in ("sb_box_interpreter_unavailable", "sb_box_interpreter_start_failed")
        return
    pytest.skip(f"the built image runs code (1 + 1 = {res.text}); the error is not reachable with it")
