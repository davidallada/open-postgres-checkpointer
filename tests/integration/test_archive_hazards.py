# pyright: reportPrivateUsage=false
"""What ``ext.aarchive_expired``, its sync twin, ``opc archive`` and ``opc seed-heads`` do
when a callback misbehaves or a thread is unusual. The archive deletes the thread, so its bundle must be
whole and importable by then."""

from __future__ import annotations

import asyncio
import errno
import json
import os
import stat
import subprocess
import sys
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncCursor

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    PatchError,
)
from open_postgres_checkpointer import cli as cli_module
from open_postgres_checkpointer.ext import (
    ArchiveReport,
    aarchive_expired,
    aimport_thread_stream,
    archive_expired,
    portability,
)
from open_postgres_checkpointer.ext import _sql as ext_sql

from ._lifecycle import (
    META,
    backdate,
    config,
    execute,
    id_versioned_checkpoint,
    is_statement,
    put_checkpoint,
    root_ids,
)
from .conftest import saver_with_cursor
from .test_cli import _run_opc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

pytestmark = pytest.mark.integration

HOUR = timedelta(hours=1)
_HANG = 30  # a hang guard, not a latency claim


async def _idle(
    saver: AsyncOpenPostgresCheckpointer, uri: str, thread: str, value: Any
) -> None:
    await put_checkpoint(saver, config(thread), "01", value)
    await backdate(uri, thread)


async def _drain(_thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
    async for _ in chunks:
        pass


async def _forget(_thread_id: str, /) -> None:
    pass


# ── the sync twin's callbacks ───────────────────────────────────────────────────────────


async def test_a_sync_write_that_stops_early_deletes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """As for the async function: the thread is deleted next, so a ``write`` that took one
    chunk of several must not count as having stored the bundle."""
    await _idle(ours, db, "t", [os.urandom(200_000)])  # incompressible: a few chunks
    taken: list[bytes] = []

    def write(_thread_id: str, chunks: Iterator[bytes]) -> None:
        taken.append(next(chunks))

    def archive() -> None:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            archive_expired(saver, HOUR, write, discard=lambda _: None)

    async with asyncio.timeout(_HANG):
        with pytest.raises(ValueError, match="before it read the whole bundle"):
            await asyncio.to_thread(archive)
    assert len(taken) == 1
    assert await root_ids(db, "t") == ["01"]


_CHILD = """
import os, signal, sys, threading, time
from datetime import timedelta
from open_postgres_checkpointer import OpenPostgresCheckpointer
from open_postgres_checkpointer.ext import archive_expired
HOUR = timedelta(hours=1)
with OpenPostgresCheckpointer.from_conn_string(os.environ['OPC_TEST_URI']) as saver:
"""


def _child(db: str, body: str) -> tuple[int, str]:
    """Run ``body`` in the block of a sync saver in a process of its own: what it tests
    leaves threads behind that never end."""
    child = subprocess.Popen(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", _CHILD + body],
        env={**os.environ, "OPC_TEST_URI": db},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        out, err = child.communicate(timeout=_HANG)
    except subprocess.TimeoutExpired:
        child.kill()
        out, err = child.communicate()
        pytest.fail(f"the call never returned; stdout={out!r} stderr={err[-800:]!r}")
    return child.returncode, out


@pytest.mark.parametrize("callback", ["write", "discard"])
async def test_a_sync_callback_that_exits_ends_the_process(
    ours: AsyncOpenPostgresCheckpointer, db: str, callback: str
) -> None:
    """``sys.exit("disk full")`` in a script's ``write``. An error from ``write`` ends the
    call, and this one must not take the saver's loop with it and leave the caller waiting."""
    await _idle(ours, db, "t", ["v"])
    body = {
        "write": """
    def write(thread_id, chunks):
        sys.exit(3)
    archive_expired(saver, HOUR, write, discard=print)
""",
        "discard": """
    def write(thread_id, chunks):
        b''.join(chunks)
        at = {'thread_id': 't', 'checkpoint_ns': '', 'checkpoint_id': '01'}
        saver.put_writes({'configurable': at}, [('m', ['late'])], 'task')
    archive_expired(saver, HOUR, write, discard=lambda thread_id: sys.exit(3))
""",
    }[callback]

    code, _ = await asyncio.to_thread(_child, db, body)

    assert code == 3
    assert await root_ids(db, "t") == ["01"]


async def test_a_sync_write_may_read_with_a_bare_next(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """At the end ``next(chunks)`` raises ``StopIteration``, which no future carries. On
    Python 3.11 the call then never returns; later versions raise ``RuntimeError``."""
    await _idle(ours, db, "t", ["v"])
    body = """
    def write(thread_id, chunks):
        while True:
            next(chunks)
    try:
        archive_expired(saver, HOUR, write, discard=print)
    except Exception as e:
        print('raised', type(e).__name__, flush=True)
"""

    code, out = await asyncio.to_thread(_child, db, body)

    assert code == 0
    assert out.startswith("raised"), out
    assert await root_ids(db, "t") == ["01"]


async def test_a_sync_write_is_told_when_ctrl_c_cut_its_bundle(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Ctrl-C raises in the caller's thread while ``write`` goes on in its worker thread.
    ``chunks`` must then raise: a plain end makes ``write`` store a cut bundle as whole."""
    await _idle(ours, db, "t", [os.urandom(9_000_000)])  # more than one page of chunks
    body = """
    interrupted, over = threading.Event(), threading.Event()
    def write(thread_id, chunks):
        size = len(next(chunks))
        os.kill(os.getpid(), signal.SIGINT)
        interrupted.wait(20)
        try:
            size += sum(map(len, chunks))
        except BaseException as e:
            print('refused', type(e).__name__, flush=True)
        else:
            print('whole', 'all' if size > 9_000_000 else 'cut', flush=True)
        finally:
            over.set()
    try:
        archive_expired(saver, HOUR, write, discard=print)
    except KeyboardInterrupt:
        while saver._gate.calls:  # until the cancelled call has ended
            time.sleep(0.01)
        interrupted.set()
    over.wait(20)
"""

    code, out = await asyncio.to_thread(_child, db, body)

    assert code == 0
    assert out.startswith("refused"), out
    assert await root_ids(db, "t") == ["01"]


async def test_a_sync_write_that_swallows_its_iterators_error_deletes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The iterator is at its end after it raised, so only what it handed over counts."""
    await ours.aput_writes(config("t", "01"), [("m", "v" * 5000)], "task")
    # incompressible, so that chunks come out before the damaged write is read
    await _idle(ours, db, "t", [os.urandom(200_000)])
    await execute(db, "UPDATE checkpoint_writes SET blob = substr(blob, 1, 9)")
    swallowed: list[Exception] = []

    def write(_thread_id: str, chunks: Iterator[bytes]) -> None:
        try:
            for _ in chunks:
                pass
        except PatchError as e:
            swallowed.append(e)
        assert list(chunks) == []

    def archive() -> None:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            archive_expired(saver, HOUR, write, discard=lambda _: None)

    async with asyncio.timeout(_HANG):
        with pytest.raises(ValueError, match="before it read the whole bundle"):
            await asyncio.to_thread(archive)
    assert len(swallowed) == 1
    assert await root_ids(db, "t") == ["01"]


# ── threads the archive cannot store ────────────────────────────────────────────────────


async def test_a_thread_deleted_before_its_export_is_not_passed_to_write(
    db: str,
) -> None:
    """Another job deletes the thread after its rows were read. The export then yields
    nothing, which is no bundle: a ``write`` that imports it into a second store fails on
    it and ends the call for every other thread."""

    class DeletesFirst(AsyncCursor[Any]):
        async def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
            got = await super().execute(query, *args, **kwargs)
            exported = is_statement(query, ext_sql.ARCHIVE_ROWS_SQL)
            if exported and "gone" in args[0].values():
                await other.adelete_thread("gone")
            return got

    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as other,
        saver_with_cursor(db, DeletesFirst) as saver,
    ):
        await _idle(other, db, "gone", ["v"])
        await _idle(other, db, "next", ["v"])
        await execute(
            db,
            """UPDATE opc_thread_head SET touched_at = touched_at - interval '1 hour'
               WHERE thread_id = 'gone'""",
        )

        async def write(thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
            await aimport_thread_stream(
                other, chunks, target_thread_id=f"archived-{thread_id}"
            )

        async with asyncio.timeout(_HANG):
            report = await aarchive_expired(saver, HOUR, write, discard=_forget)

    assert report.thread_ids == ("next",)
    assert await root_ids(db, "archived-next") == ["01"]


async def test_an_unreadable_thread_does_not_hold_up_the_others(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A damaged value stays damaged, and its thread stays the longest idle. With as many
    such threads as ``max_threads``, each call picks the same ones again."""
    await _idle(ours, db, "damaged", ["v" * 5000])
    await execute(
        db,
        """UPDATE checkpoint_blobs SET blob = substr(blob, 1, 9)
           WHERE thread_id = 'damaged'""",
    )
    await _idle(ours, db, "good", ["v"])
    await execute(
        db,
        """UPDATE opc_thread_head SET touched_at = touched_at - interval '1 hour'
           WHERE thread_id = 'damaged'""",
    )

    archived: list[str] = []
    more = True
    calls = 0
    async with asyncio.timeout(_HANG):
        while more and calls < 4:
            report = await aarchive_expired(
                ours, HOUR, _drain, discard=_forget, max_threads=1
            )
            archived += report.thread_ids
            more = report.more
            calls += 1

    assert archived == ["good"]
    assert not more


async def test_failed_threads_are_reported_once_and_leave_max_threads_to_the_others(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for i, thread in enumerate(("bad1", "bad2", "a", "bad3", "b", "c")):
        await _idle(ours, db, thread, ["v" * 5000])
        await execute(
            db,
            """UPDATE opc_thread_head SET touched_at = touched_at - make_interval(hours => %s)
               WHERE thread_id = %s""",
            (9 - i, thread),
        )
    await execute(
        db,
        """UPDATE checkpoint_blobs SET blob = substr(blob, 1, 9)
           WHERE thread_id LIKE 'bad%%'""",
    )

    async with asyncio.timeout(_HANG):
        report = await aarchive_expired(
            ours, HOUR, _drain, discard=_forget, max_threads=2
        )

    assert report == ArchiveReport(("a", "b"), (), ("bad1", "bad2", "bad3"), more=True)
    assert await root_ids(db, "c") == ["01"]


async def test_a_thread_an_import_would_refuse_is_kept(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The saver compresses a value before it sends it, so it stores one of 1 GiB and more
    that import refuses. The limit is lowered here: the value need not be that large."""
    monkeypatch.setattr(portability, "_VALUE_LIMIT", 100_000)
    await _idle(ours, db, "t", ["v" * 300_000])
    bundles: dict[str, bytes] = {}

    async def write(thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        bundles[thread_id] = b"".join([c async for c in chunks])

    async with asyncio.timeout(_HANG):
        report = await aarchive_expired(ours, HOUR, write, discard=_forget)

    assert (report.failed, bundles) == (("t",), {})
    assert await root_ids(db, "t") == ["01"]


async def test_opc_archive_leaves_no_file_when_the_directory_sync_fails(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bundle has its final name by then, but the thread is kept, so the file would
    pass for the archive of a deleted thread, and each run would add one."""
    await _idle(ours, db, "t", ["v"])
    sync = os.fsync

    def fsync(fd: int) -> None:
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(errno.EIO, "I/O error")
        sync(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    async with asyncio.timeout(_HANG):
        with pytest.raises(OSError, match="I/O error"):
            await cli_module._archive(
                db,
                older_than=HOUR,
                output_dir=str(tmp_path),
                metadata_filter=None,
                max_threads=None,
                conn_kwargs=None,
            )

    assert await root_ids(db, "t") == ["01"]
    assert list(tmp_path.iterdir()) == []


# ── opc seed-heads ──────────────────────────────────────────────────────────────────────


async def test_opc_seed_heads_names_the_empty_thread_id_as_the_last(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``""`` is a thread id both savers take. ``null`` means that no thread was found."""
    del ours  # only its setup() is needed
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        for thread in ("", "b"):
            await upstream.aput(config(thread), id_versioned_checkpoint("01"), META, {})

    ran = await asyncio.to_thread(
        _run_opc, "seed-heads", db, "--max-threads", "1", "--json"
    )

    assert ran.returncode == 0, ran.stderr
    summary = json.loads(ran.stdout)
    assert (summary["seeded"], summary["more"]) == (1, True)
    assert summary["last_thread_id"] == ""
