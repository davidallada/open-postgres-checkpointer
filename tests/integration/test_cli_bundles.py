"""``opc export``, ``opc import`` and ``opc inspect`` run as a user runs them, against real
PostgreSQL."""

from __future__ import annotations

import asyncio
import json
import random
import signal
import subprocess
import sys
from typing import TYPE_CHECKING

import pytest

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.ext import aexport_thread

from ._lifecycle import big_graph, config, counts, put_values, read_back, run_turns
from .conftest import _new_database

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration

_OPC = (sys.executable, "-m", "open_postgres_checkpointer")


def _opc(*args: str, stdin: bytes = b"") -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [*_OPC, *args], check=False, capture_output=True, input=stdin, timeout=120
    )


async def test_a_thread_moves_to_another_database_through_a_file(
    ours: AsyncOpenPostgresCheckpointer, db: str, postgres_uri: str, tmp_path: Path
) -> None:
    await run_turns(big_graph().compile(checkpointer=ours), "t", 4)
    rows = await counts(db, "t")
    out = tmp_path / "t.bundle"

    done = _opc("export", db, "--thread-id", "t", "--output", str(out))
    assert done.returncode == 0, done.stderr
    assert done.stdout.decode() == (
        f"Exported thread 't' to {out} ({out.stat().st_size} bytes).\n"
    )

    seen = _opc("inspect", str(out), "--json")
    assert seen.returncode == 0, seen.stderr
    report = json.loads(seen.stdout)
    assert (report["format_version"], report["thread_id"]) == (2, "t")
    assert report["checkpoints"] == rows["checkpoints"]
    assert report["blobs"] == rows["checkpoint_blobs"]
    assert report["writes"] == rows["checkpoint_writes"]

    async with _new_database(postgres_uri, "other") as other:
        assert _opc("setup", other).returncode == 0
        args = ("import", other, "--input", str(out), "--prepare-threshold", "none")
        done = _opc(*args)
        assert (done.returncode, done.stdout) == (0, b"t\n"), done.stderr
        async with AsyncOpenPostgresCheckpointer.from_conn_string(other) as dst:
            assert await read_back(dst, "t") == await read_back(ours, "t")

        again = _opc(*args)
        assert again.returncode == 1
        assert again.stderr.startswith(b"opc import: thread 't' already exists")


async def test_a_thread_is_copied_through_a_pipe(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await run_turns(big_graph().compile(checkpointer=ours), "t", 2)

    bundle = _opc("export", db, "--thread-id", "t", "--output", "-")
    assert bundle.returncode == 0, bundle.stderr
    assert bundle.stderr.startswith(
        b"Exported thread 't' to - ("
    )  # stdout is the bundle

    args = ("import", db, "--input", "-", "--target-thread-id", "copy", "--json")
    done = _opc(*args, stdin=bundle.stdout)
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout) == {"thread_id": "copy", "format_version": 2}
    assert await read_back(ours, "copy") == await read_back(ours, "t")


async def test_import_takes_a_version_1_bundle(
    ours: AsyncOpenPostgresCheckpointer, db: str, tmp_path: Path
) -> None:
    await run_turns(big_graph().compile(checkpointer=ours), "t", 2)
    v1 = await aexport_thread(ours, "t")
    assert v1 is not None
    bundle = tmp_path / "v1.bundle"
    bundle.write_bytes(v1.to_bytes())

    done = _opc("import", db, "--input", str(bundle), "--target-thread-id", "copy")
    assert (done.returncode, done.stdout) == (0, b"copy\n"), done.stderr
    assert await read_back(ours, "copy") == await read_back(ours, "t")


async def test_an_import_succeeds_when_the_console_cannot_encode_its_thread_id(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exit code 1 says nothing was written, so it must not follow a committed import."""
    await run_turns(big_graph().compile(checkpointer=ours), "t", 1)
    bundle = _opc("export", db, "--thread-id", "t", "--output", "-").stdout

    monkeypatch.setenv("PYTHONIOENCODING", "latin-1")
    args = ("import", db, "--input", "-", "--target-thread-id", "\u65e5\u672c")
    done = _opc(*args, stdin=bundle)

    assert await read_back(ours, "\u65e5\u672c") == await read_back(ours, "t")
    assert done.returncode == 0, done.stderr.decode()[-200:]


async def test_failures_exit_1_and_write_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str, tmp_path: Path
) -> None:
    out = tmp_path / "absent.bundle"
    done = _opc("export", db, "--thread-id", "absent", "--output", str(out))
    assert done.returncode == 1
    assert done.stderr == b"opc export: thread 'absent' has no rows\n"
    assert list(tmp_path.iterdir()) == []

    await run_turns(big_graph().compile(checkpointer=ours), "t", 2)
    bundle = _opc("export", db, "--thread-id", "t", "--output", "-").stdout
    args = ("import", db, "--input", "-", "--target-thread-id", "copy")
    done = _opc(*args, stdin=bundle[:-30])
    assert done.returncode == 1
    assert done.stderr.startswith(b"opc import: invalid export bundle: it is truncated")
    assert not any((await counts(db, "copy")).values())
    assert (await ours.aget_tuple(config("copy"))) is None


async def test_ctrl_c_stops_an_export_whose_reader_does_not_read(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    value = random.Random(0).randbytes(1 << 20)  # does not compress, and fills the pipe
    await put_values(ours, "t", "01", {"ch": value})
    with subprocess.Popen(  # noqa: S603 -- fixed sys.executable + test arguments
        [*_OPC, "export", db, "--thread-id", "t", "--output", "-"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as exporting:
        try:
            assert exporting.stdout is not None
            exporting.stdout.read(1)  # it has begun to write
            await asyncio.sleep(1)  # and now waits for room
            exporting.send_signal(signal.SIGINT)
            exporting.wait(timeout=10)
        except subprocess.TimeoutExpired:
            exporting.kill()
            pytest.fail("still running 10 s after Ctrl-C")
        assert exporting.returncode == 130


async def test_export_into_a_pipe_closed_early_reports_it_once(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await run_turns(big_graph().compile(checkpointer=ours), "t", 2)
    with subprocess.Popen(  # noqa: S603 -- fixed sys.executable + test arguments
        [*_OPC, "export", db, "--thread-id", "t", "--output", "-"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as exporting:
        assert exporting.stdout is not None
        assert exporting.stderr is not None
        exporting.stdout.close()
        err = exporting.stderr.read()
    assert exporting.returncode == 1
    assert err == b"opc export: [Errno 32] Broken pipe\n"
