"""Files: POST / GET /sandboxes/{id}/files/stream, GET /files/list."""

from __future__ import annotations

import hashlib
import io
import os
from pathlib import Path
from typing import Dict, Iterator, Union

import pytest

import sbbox

from .support import payload, run_bounded, sh, sha256

MB = 1024 * 1024
#: Size of the large round trip, in MiB.
LARGE_MB = int(os.environ.get("SBBOX_E2E_LARGE_MB") or 16)


def _remote_sha256(sb: sbbox.Sandbox, path: str) -> str:
    return sh(sb, f"sha256sum {path}", timeout=120).split()[0]


def test_write_and_read_text(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    sb = shared_sandbox
    text = "héllo, wörld ✓\nsecond line\n"
    path = f"{workdir}/text.txt"
    assert sb.files.write(path, text) == len(text.encode("utf-8"))
    assert sb.files.read_text(path) == text
    assert sb.files.read(path) == text.encode("utf-8")
    assert sh(sb, f"cat {path}") == text


def test_write_and_read_bytes(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    sb = shared_sandbox
    data = bytes(range(256)) * 64
    path = f"{workdir}/bytes.bin"
    assert sb.files.write(path, data) == len(data)
    assert sb.files.read(path) == data
    assert sb.files.write(path, bytearray(b"\x00\xff")) == 2
    assert sb.files.read(path) == b"\x00\xff", "a second, shorter write did not replace the file"
    assert sb.files.write(path, memoryview(b"view")) == 4
    assert sb.files.read(path) == b"view"


def test_write_an_empty_file(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    sb = shared_sandbox
    path = f"{workdir}/empty"
    assert sb.files.write(path, b"") == 0
    assert sb.files.read(path) == b""
    assert sh(sb, f"stat -c %s {path}").strip() == "0"


def test_write_what_a_command_reads(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    sb = shared_sandbox
    sb.files.write(f"{workdir}/script.sh", "#!/bin/sh\necho ran:$1\n")
    assert sb.exec(["/bin/sh", f"{workdir}/script.sh", "ok"]).stdout == "ran:ok\n"
    sh(sb, f"printf made-by-exec > {workdir}/from-exec.txt")
    assert sb.files.read_text(f"{workdir}/from-exec.txt") == "made-by-exec"


def test_streamed_upload_and_download(shared_sandbox: sbbox.Sandbox, workdir: str, tmp_path: Path) -> None:
    """A multi-MB payload from an iterator of chunks (no length known), read back in chunks."""
    sb = shared_sandbox
    data = payload(6 * MB + 12345, seed=1)
    path = f"{workdir}/stream.bin"

    def chunks() -> Iterator[bytes]:
        for i in range(0, len(data), 300_000):
            yield data[i : i + 300_000]

    assert run_bounded(lambda: sb.files.write(path, chunks()), 300, "streamed upload") == len(data)
    assert _remote_sha256(sb, path) == sha256(data)

    digest = hashlib.sha256()
    total = 0
    pieces = 0
    for piece in sb.files.read_stream(path, chunk_size=MB, timeout=300):
        digest.update(piece)
        total += len(piece)
        pieces += 1
    assert total == len(data)
    assert digest.hexdigest() == sha256(data)
    assert pieces > 1, "read_stream gave the whole file as one chunk"


def test_streamed_upload_with_a_declared_size(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    """An iterator sent with its length: the count is checked against what was stored."""
    sb = shared_sandbox
    data = payload(MB + 4321, seed=4)
    path = f"{workdir}/sized.bin"
    pieces = (data[i : i + 200_000] for i in range(0, len(data), 200_000))
    assert sb.files.write(path, pieces, size=len(data)) == len(data)
    into = io.BytesIO()  # download() also takes an open file
    assert sb.files.download(path, into) == len(data)
    assert sha256(into.getvalue()) == sha256(data)


def test_large_file_round_trip(shared_sandbox: sbbox.Sandbox, workdir: str, tmp_path: Path) -> None:
    """An open file up, the same file down to disk, checksums compared at every step."""
    sb = shared_sandbox
    source = tmp_path / "large.bin"
    block = payload(MB, seed=2)
    expect = hashlib.sha256()
    with source.open("wb") as f:
        for i in range(LARGE_MB):
            piece = i.to_bytes(8, "big") + block[8:]
            f.write(piece)
            expect.update(piece)
    size = LARGE_MB * MB
    path = f"{workdir}/large.bin"

    with source.open("rb") as f:
        assert run_bounded(lambda: sb.files.write(path, f), 600, "large upload") == size
    assert sh(sb, f"stat -c %s {path}").strip() == str(size)
    assert _remote_sha256(sb, path) == expect.hexdigest()

    dest = tmp_path / "back.bin"
    assert run_bounded(lambda: sb.files.download(path, dest), 600, "large download") == size
    assert dest.stat().st_size == size
    got = hashlib.sha256()
    with dest.open("rb") as f:
        for piece in iter(lambda: f.read(MB), b""):
            got.update(piece)
    assert got.hexdigest() == expect.hexdigest()


def test_write_many(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    sb = shared_sandbox
    files: Dict[str, Union[str, bytes]] = {
        f"{workdir}/many-a.txt": "alpha",
        f"{workdir}/many-b.bin": b"\x01\x02\x03",
        f"{workdir}/many-c.txt": "",
    }
    assert sb.files.write_many(files) == [5, 3, 0]
    assert sb.files.read_text(f"{workdir}/many-a.txt") == "alpha"
    assert sb.files.read(f"{workdir}/many-b.bin") == b"\x01\x02\x03"
    assert sb.files.write_many([(f"{workdir}/many-a.txt", "replaced")]) == [8]
    assert sb.files.read_text(f"{workdir}/many-a.txt") == "replaced"


def test_list(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    sb = shared_sandbox
    sb.files.write(f"{workdir}/a.txt", "12345")
    sh(sb, f"mkdir {workdir}/sub && touch {workdir}/sub/inner")
    entries = {e.name: e for e in sb.files.list(workdir)}
    assert set(entries) == {"a.txt", "sub"}
    a, sub = entries["a.txt"], entries["sub"]
    assert isinstance(a, sbbox.FileEntry)
    assert (a.path, a.is_dir, a.size) == (f"{workdir}/a.txt", False, 5)
    assert (sub.path, sub.is_dir) == (f"{workdir}/sub", True)
    assert [e.name for e in sb.files.list(f"{workdir}/sub")] == ["inner"]
    assert sb.files.list()  # the root directory


def test_list_a_missing_directory_is_empty(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    assert shared_sandbox.files.list(f"{workdir}/no-such-dir") == []


def test_read_a_missing_file(shared_sandbox: sbbox.Sandbox, workdir: str, tmp_path: Path) -> None:
    sb = shared_sandbox
    missing = f"{workdir}/no-such-file"
    with pytest.raises(sbbox.NotFoundError) as not_found:
        sb.files.read(missing)
    assert not_found.value.status == 404
    with pytest.raises(sbbox.NotFoundError):
        sb.files.read_text(missing)
    with pytest.raises(sbbox.NotFoundError):
        next(iter(sb.files.read_stream(missing)))
    with pytest.raises(sbbox.NotFoundError):
        sb.files.download(missing, tmp_path / "never.bin")


def test_read_a_directory(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    with pytest.raises(sbbox.ValidationError) as refused:
        shared_sandbox.files.read(workdir)
    assert refused.value.status == 400


#: A file another user may not read is refused: 403, or 404 when the user cannot even see it.
REFUSED = (sbbox.ForbiddenError, sbbox.NotFoundError)


def test_other_user(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    """``user=`` on write, read and list: the file belongs to that user, and only it gets in."""
    sb = shared_sandbox
    private = f"{workdir}/private"
    made = sb.exec(f"mkdir -m 700 {private}", user="root")
    assert made.exit_code == 0, made.stderr
    path = f"{private}/secret.txt"

    assert sb.files.write(path, "for root only", user="root") == 13
    assert sh(sb, f"stat -c %U {path}", user="root").strip() == "root"
    assert sb.files.read_text(path, user="root") == "for root only"
    assert [e.name for e in sb.files.list(private, user="root")] == ["secret.txt"]

    default_user = sh(sb, "id -un").strip()
    if default_user == "root":
        pytest.skip("commands run as root by default here: there is no user to be refused")
    # The directory cannot be entered by anyone else: the file is refused, its content not returned.
    with pytest.raises(REFUSED) as denied:
        sb.files.read(path, user=default_user)
    assert denied.value.status in (403, 404)


def test_other_user_unreadable_file(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    """A file of root with mode 0600 in a directory everybody can enter."""
    sb = shared_sandbox
    path = f"{workdir}/root-only.txt"
    assert sb.files.write(path, "for root only", user="root") == 13
    sh(sb, f"chmod 600 {path}", user="root")
    assert sb.files.read_text(path, user="root") == "for root only"
    assert "root-only.txt" in [e.name for e in sb.files.list(workdir)]

    default_user = sh(sb, "id -un").strip()
    if default_user == "root":
        pytest.skip("commands run as root by default here: there is no user to be refused")
    with pytest.raises(REFUSED) as denied:
        sb.files.read(path, user=default_user)
    assert denied.value.status in (403, 404)


def test_write_rejects_a_wrong_size(shared_sandbox: sbbox.Sandbox, workdir: str) -> None:
    with pytest.raises(ValueError):
        shared_sandbox.files.write(f"{workdir}/x", b"abc", size=5)
