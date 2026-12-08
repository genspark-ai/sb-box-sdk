"""``AsyncClient`` end to end on the core path: create, exec, files, code, a background command,
kill. Everything else is covered through the sync client, which shares the request code."""

from __future__ import annotations

import asyncio
from typing import AsyncIterator, Dict, List, Union

import pytest

import sbbox

from .support import SANDBOX_TIMEOUT, Run, learn, make_async_client, payload, sha256

BUDGET = 300.0


async def _core_path(run: Run, label: str) -> None:
    async with make_async_client() as aclient:
        assert (await aclient.regions()).regions
        assert (await aclient.limits()).plan
        try:
            sb = await aclient.sandboxes.create(
                metadata=run.metadata(label), timeout=SANDBOX_TIMEOUT, on_timeout="kill"
            )
        except sbbox.LimitError as e:
            pytest.skip(f"the account cannot start another sandbox ({e.code}: limit={e.limit})")
        learn(sb.raw)
        run.adopt_id(sb.id, label)
        try:
            assert isinstance(sb, sbbox.AsyncSandbox)
            assert sb.state == "running"
            assert (await aclient.sandboxes.get(sb.id)).id == sb.id
            assert sb.id in [row.id for row in await aclient.sandboxes.list(state="running")]

            res = await sb.exec("echo async && exit 2")
            assert (res.stdout, res.exit_code) == ("async\n", 2)

            kinds = [ev.kind async for ev in sb.exec_stream("echo a; echo b >&2")]
            assert kinds[0] == "execId" and kinds[-1] == "exit"

            seen: List[str] = []

            async def on_stdout(chunk: str) -> None:
                seen.append(chunk)

            streamed = await sb.exec("echo one; echo two", on_stdout=on_stdout)
            assert streamed.stdout == "one\ntwo\n" == "".join(seen)

            with pytest.raises(sbbox.CommandTimeoutError):
                await sb.exec("sleep 120", timeout=2)

            assert await sb.files.write("/tmp/e2e-async.txt", "async text") == 10
            assert await sb.files.read_text("/tmp/e2e-async.txt") == "async text"
            data = payload(3 * 1024 * 1024, seed=3)

            async def chunks() -> AsyncIterator[bytes]:
                for i in range(0, len(data), 500_000):
                    yield data[i : i + 500_000]

            assert await sb.files.write("/tmp/e2e-async.bin", chunks(), size=len(data)) == len(data)
            back = b"".join([piece async for piece in sb.files.read_stream("/tmp/e2e-async.bin")])
            assert sha256(back) == sha256(data)
            several: Dict[str, Union[str, bytes]] = {"/tmp/e2e-m1": "1", "/tmp/e2e-m2": b"22"}
            assert await sb.files.write_many(several) == [1, 2]
            names = [entry.name for entry in await sb.files.list("/tmp")]
            assert {"e2e-async.txt", "e2e-async.bin", "e2e-m1", "e2e-m2"} <= set(names)
            with pytest.raises(sbbox.NotFoundError):
                await sb.files.read("/tmp/e2e-no-such-file")

            code = await sb.run_code("6 * 7")
            assert code.text == "42"

            cmd = await sb.commands.start("sleep 3; echo bg; exit 6")
            assert isinstance(cmd, sbbox.AsyncBackgroundCommand)
            done = await cmd.result()
            assert (done.stdout, done.exit_code) == ("bg\n", 6)

            assert (await sb.freeze()).state == "frozen"
            assert (await sb.resume()).state == "running"
        finally:
            try:
                await sb.kill()
            except sbbox.NotFoundError:
                pass
        for _ in range(30):  # a killed sandbox answers 404; allow the kill a moment to be seen
            try:
                await aclient.sandboxes.get(sb.id)
            except sbbox.NotFoundError:
                break
            await asyncio.sleep(1)
        else:
            pytest.fail(f"sandbox {sb.id}: still visible 30 s after it was killed", pytrace=False)


async def test_async_core_path(run: Run, request: pytest.FixtureRequest) -> None:
    await asyncio.wait_for(_core_path(run, request.node.name), BUDGET)
