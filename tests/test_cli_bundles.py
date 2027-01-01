"""Unit tests for ``opc export``, ``opc import`` and ``opc inspect``: the files they read
and write, and their arguments. No database; ``tests/integration/test_cli_bundles.py`` has
the end-to-end runs."""

from __future__ import annotations

import json
import os
import random
import signal
import stat
import subprocess
import sys
import time
from typing import TYPE_CHECKING, Any

import psycopg
import pytest

from open_postgres_checkpointer import cli as cli_module
from open_postgres_checkpointer.ext import (
    ExportedBlob,
    ExportedCheckpoint,
    ExportedWrite,
    ThreadExport,
)

from .conftest import exit_code, opens
from .test_ext_bundle_stream import (
    BLOB_FIELDS,
    CHECKPOINT,
    THREAD,
    WRITE_FIELDS,
    end,
    frame,
    record,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable
    from pathlib import Path


def _v2() -> bytes:
    """Two checkpoints in two namespaces, three versions of two channels, one a NULL, and
    one pending write."""
    sub = {
        "kind": "checkpoint",
        "checkpoint_ns": "child:1",
        "checkpoint_id": "02",
        "parent_checkpoint_id": None,
        "type": None,
        "checkpoint": {"id": "02"},
        "metadata": {},
    }
    messages = {**BLOB_FIELDS, "channel": "messages"}
    return frame(
        THREAD
        + CHECKPOINT
        + record(sub)
        + record({**messages, "size": 3}, b"abc")
        + record({**messages, "version": "2", "size": 5}, b"abcde")
        + record({**BLOB_FIELDS, "channel": "never", "type": "empty", "size": None})
        + record({**WRITE_FIELDS, "channel": "messages", "size": 2}, b"zz")
        + end(checkpoints=2, blobs=3, writes=1)
    )


def _v1() -> bytes:
    """The rows of :func:`_v2`."""
    return ThreadExport(
        format_version=1,
        thread_id="t",
        checkpoints=(
            ExportedCheckpoint("", "01", None, None, {"id": "01"}, {}),
            ExportedCheckpoint("child:1", "02", None, None, {"id": "02"}, {}),
        ),
        blobs=(
            ExportedBlob("", "messages", "1", "msgpack", b"abc"),
            ExportedBlob("", "messages", "2", "msgpack", b"abcde"),
            ExportedBlob("", "never", "1", "empty", None),
        ),
        writes=(ExportedWrite("", "01", "task", "", 0, "messages", "msgpack", b"zz"),),
    ).to_bytes()


# ── opc inspect ─────────────────────────────────────────────────────────────────────────


# ids: the default one holds the bundle's bytes, which hold the time they were made, and
# pytest-xdist refuses to run when its workers collect different ids
@pytest.mark.parametrize(
    ("version", "data"), [(1, _v1()), (2, _v2())], ids=["v1", "v2"]
)
def test_inspect_reports_what_a_bundle_of_either_version_holds(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], version: int, data: bytes
) -> None:
    bundle = tmp_path / "t.bundle"
    bundle.write_bytes(data)

    cli_module.main(["inspect", str(bundle), "--json"])

    assert json.loads(capsys.readouterr().out) == {
        "format_version": version,
        "thread_id": "t",
        "checkpoints": 2,
        "blobs": 3,
        "writes": 1,
        "namespaces": [
            {"checkpoint_ns": "", "checkpoints": 1, "blobs": 3, "writes": 1},
            {"checkpoint_ns": "child:1", "checkpoints": 1, "blobs": 0, "writes": 0},
        ],
        "channels": [
            {"channel": "messages", "blob_bytes": 8, "write_bytes": 2},
            {"channel": "never", "blob_bytes": 0, "write_bytes": 0},
        ],
    }

    cli_module.main(["inspect", str(bundle)])
    text = capsys.readouterr().out
    assert f"Bundle format version {version}, thread 't'" in text
    assert "2 checkpoint(s), 3 blob(s), 1 write(s)" in text
    assert "'child:1'" in text
    assert "'messages'" in text


def test_inspect_escapes_control_characters_from_the_bundle(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bundle = tmp_path / "t.bundle"
    name = "\x1b]0;owned\x07"
    bundle.write_bytes(
        frame(
            record({"kind": "thread", "format_version": 2, "thread_id": name})
            + record({**BLOB_FIELDS, "channel": name}, b"abc")
            + end(checkpoints=0, blobs=1, writes=0)
        )
    )
    cli_module.main(["inspect", str(bundle)])
    assert "\x1b" not in capsys.readouterr().out


def test_inspect_prints_a_name_the_console_cannot_encode(tmp_path: Path) -> None:
    bundle = tmp_path / "t.bundle"
    bundle.write_bytes(
        frame(
            record({"kind": "thread", "format_version": 2, "thread_id": "\u65e5\u672c"})
            + end(checkpoints=0, blobs=0, writes=0)
        )
    )
    done = subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", "open_postgres_checkpointer", "inspect", str(bundle)],
        env={**os.environ, "PYTHONIOENCODING": "latin-1"},
        capture_output=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.startswith(b"Bundle format version 2, thread ")


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (b"", "truncated"),
        (_v2()[:-9], "truncated"),
        (_v1()[:-9], "invalid ThreadExport bundle"),
        (b"plain text", "invalid export bundle"),
    ],
    ids=["empty", "cut-v2", "cut-v1", "not-a-bundle"],
)
def test_inspect_refuses_a_damaged_bundle(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], data: bytes, message: str
) -> None:
    bundle = tmp_path / "t.bundle"
    bundle.write_bytes(data)
    assert exit_code(cli_module.main, ["inspect", str(bundle)]) == 1
    captured = capsys.readouterr()
    assert captured.err.startswith("opc inspect: ")
    assert message in captured.err
    assert captured.out == ""


def test_inspect_reads_stdin_and_imports_no_serializer(tmp_path: Path) -> None:
    """Offline and without a serde: neither a connection nor msgpack is ever loaded."""
    probe = (
        "import sys; from open_postgres_checkpointer import cli; "
        "cli.main(['inspect', '-', '--json']); "
        "sys.exit(3 if 'langgraph.checkpoint.serde.jsonplus' in sys.modules else 0)"
    )
    done = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal code
        [sys.executable, "-c", probe], input=_v2(), capture_output=True, check=False
    )
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout)["thread_id"] == "t"


@pytest.mark.parametrize(
    "argv", [("inspect", "gone"), ("import", "--input", "gone", "dbname=x")]
)
def test_a_missing_input_file_is_an_error_not_a_traceback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    argv: tuple[str, ...],
) -> None:
    monkeypatch.chdir(tmp_path)
    assert exit_code(cli_module.main, argv) == 1
    assert "No such file" in capsys.readouterr().err


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals and pipes")
@pytest.mark.parametrize("sent", [10, 150_000], ids=["first-block", "later-block"])
def test_ctrl_c_stops_a_command_that_waits_for_stdin(sent: int) -> None:
    """One Ctrl-C is enough, whichever block of the bundle the command waits for."""
    import fcntl
    import termios

    value = random.Random(0).randbytes(200_000)
    data = frame(THREAD + record({**BLOB_FIELDS, "size": len(value)}, value))[:sent]
    unread, stdin = os.pipe()
    with subprocess.Popen(
        [sys.executable, "-m", "open_postgres_checkpointer", "inspect", "-"],
        stdin=unread,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as inspecting:
        try:
            os.write(stdin, data[:10])
            for i in range(10, len(data), 4096):
                os.write(stdin, data[i : i + 4096])
            # an empty pipe: the command took it all and waits for more
            for _ in range(600):
                left = fcntl.ioctl(unread, termios.FIONREAD, bytes(4))
                if left == bytes(4):
                    break
                time.sleep(0.05)
            inspecting.send_signal(signal.SIGINT)
            _, err = inspecting.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            inspecting.kill()
            pytest.fail("still running 10 s after Ctrl-C")
        finally:
            os.close(stdin)
            os.close(unread)
    assert (inspecting.returncode, err) == (130, b"opc inspect: interrupted\n")


# ── opc export ──────────────────────────────────────────────────────────────────────────


@pytest.fixture
def exported(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Makes ``opc export`` stream these chunks; an exception among them is raised, a
    function called."""
    chunks: list[Any] = [b"first-", b"last"]

    async def stream(_saver: Any, _thread_id: str) -> AsyncGenerator[bytes]:
        for chunk in chunks:
            if isinstance(chunk, BaseException):
                raise chunk
            if callable(chunk):
                chunk()
                continue
            yield chunk

    opens(monkeypatch)
    monkeypatch.setattr(
        "open_postgres_checkpointer.ext.portability.aexport_thread_stream", stream
    )
    return chunks


def _names(directory: Path) -> Iterable[str]:
    return sorted(p.name for p in directory.iterdir())


def test_export_writes_the_file_and_says_so(
    tmp_path: Path, exported: list[Any], capsys: pytest.CaptureFixture[str]
) -> None:
    assert exported
    out = tmp_path / "t.bundle"
    cli_module.main(["export", "--thread-id", "t", "--output", str(out)])
    assert out.read_bytes() == b"first-last"
    if sys.platform != "win32":  # Windows has no owner-only mode bits
        assert stat.S_IMODE(out.stat().st_mode) == 0o600
    assert capsys.readouterr().out == f"Exported thread 't' to {out} (10 bytes).\n"

    cli_module.main(
        ["export", "--thread-id", "t", "--output", str(out), "--force", "--json"]
    )
    assert json.loads(capsys.readouterr().out) == {
        "thread_id": "t",
        "format_version": 2,
        "output": str(out),
        "bytes": 10,
    }


def test_export_replaces_a_file_only_when_told_to(
    tmp_path: Path, exported: list[Any], capsys: pytest.CaptureFixture[str]
) -> None:
    assert exported
    out = tmp_path / "t.bundle"
    out.write_bytes(b"precious")
    assert (
        exit_code(cli_module.main, ["export", "--thread-id", "t", "--output", str(out)])
        == 1
    )
    assert "already exists; pass --force" in capsys.readouterr().err
    assert out.read_bytes() == b"precious"

    cli_module.main(["export", "--thread-id", "t", "--output", str(out), "--force"])
    assert out.read_bytes() == b"first-last"
    assert _names(tmp_path) == ["t.bundle"]


@pytest.mark.skipif(sys.platform == "win32", reason="symlinks need a privilege there")
def test_export_writes_through_a_symlink(tmp_path: Path, exported: list[Any]) -> None:
    assert exported
    out = tmp_path / "t.bundle"
    out.write_bytes(b"precious")
    link = tmp_path / "link"
    link.symlink_to(out)
    assert (
        exit_code(
            cli_module.main, ["export", "--thread-id", "t", "--output", str(link)]
        )
        == 1
    )
    assert out.read_bytes() == b"precious"

    cli_module.main(["export", "--thread-id", "t", "--output", str(link), "--force"])
    assert out.read_bytes() == b"first-last"
    assert link.is_symlink()
    assert _names(tmp_path) == ["link", "t.bundle"]


def test_export_does_not_replace_a_file_that_appeared_while_it_ran(
    tmp_path: Path, exported: list[Any], capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "t.bundle"
    exported.append(lambda: out.write_bytes(b"precious"))
    assert (
        exit_code(cli_module.main, ["export", "--thread-id", "t", "--output", str(out)])
        == 1
    )
    assert "already exists" in capsys.readouterr().err
    assert out.read_bytes() == b"precious"
    assert _names(tmp_path) == ["t.bundle"]


def test_export_refuses_to_replace_what_is_not_a_file(
    tmp_path: Path, exported: list[Any], capsys: pytest.CaptureFixture[str]
) -> None:
    assert exported
    argv = ("export", "--thread-id", "t", "--output", str(tmp_path), "--force")
    assert exit_code(cli_module.main, argv) == 1
    assert "is not a regular file" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (psycopg.OperationalError("server closed the connection"), 1),
        (OSError(28, "No space left on device"), 1),
        (KeyboardInterrupt(), 130),
        (None, 1),  # a thread with no rows streams nothing
    ],
    ids=["database", "disk", "interrupt", "no-rows"],
)
@pytest.mark.parametrize("before", [None, b"precious"], ids=["new", "replacing"])
def test_a_failed_export_leaves_the_directory_as_it_was(
    tmp_path: Path,
    exported: list[Any],
    capsys: pytest.CaptureFixture[str],
    failure: BaseException | None,
    code: int,
    before: bytes | None,
) -> None:
    exported[:] = [] if failure is None else [b"first-", failure]
    out = tmp_path / "t.bundle"
    if before is not None:
        out.write_bytes(before)

    argv = ("export", "--thread-id", "t", "--output", str(out), "--force")
    assert exit_code(cli_module.main, argv) == code

    assert capsys.readouterr().err.startswith("opc export: ")
    assert _names(tmp_path) == ([] if before is None else ["t.bundle"])
    if before is not None:
        assert out.read_bytes() == before


# ── arguments ───────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "argv",
    [
        ("export", "--output", "x"),
        ("export", "--thread-id", "t"),
        ("import",),
        ("inspect",),
        ("export", "--thread-id", "t", "--output", "x", "--prepare-threshold", "-1"),
        ("import", "--input", "x", "--prepare-threshold", "bad"),
    ],
)
def test_bundle_commands_reject_bad_usage(argv: tuple[str, ...]) -> None:
    assert exit_code(cli_module.main, argv) == 2


def test_help_lists_the_commands_and_import_warns_about_trust(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert exit_code(cli_module.main, ["--help"]) == 0
    out = capsys.readouterr().out
    for command in ("export", "import", "inspect"):
        assert command in out

    assert exit_code(cli_module.main, ["import", "--help"]) == 0
    assert "only from a trusted source" in " ".join(capsys.readouterr().out.split())


@pytest.mark.usefixtures("no_connection")
def test_archive_does_not_take_an_empty_directory_for_the_current_one(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``--output-dir "$ARCHIVE_DIR"`` where the variable is not set."""
    argv = ["archive", "--older-than=1d", "--output-dir="]
    assert exit_code(cli_module.main, argv) == 1
    assert "'' is not an existing directory" in capsys.readouterr().err


@pytest.mark.usefixtures("no_connection")
@pytest.mark.parametrize(
    "bad",
    [
        ["--older-than", "0s"],
        ["--older-than", "1d", "--max-threads", "0"],
        ["--older-than", "1d", "--filter", "{}"],
        ["--older-than", "1d", "--filter", "[1]"],
        ["--older-than", "1d", "--filter", "tenant=a"],
        ["--older-than", "1d", "--filter", '{"tenant": "a", "tenant": "b"}'],
        ["--older-than", "1d", "--filter", '{"a": 1}', "--filter", '{"b": 1}'],
    ],
)
def test_archive_refuses_bad_arguments_before_connecting(
    bad: list[str], tmp_path: Path
) -> None:
    assert (
        exit_code(cli_module.main, ["archive", "--output-dir", str(tmp_path), *bad])
        == 2
    )
