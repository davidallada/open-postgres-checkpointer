"""Integration tests for ``aexport_thread_stream`` / ``aimport_thread_stream``: the version 2
bundle (ADR-0052) against version 1's rows, the connections both hold, and their memory."""

from __future__ import annotations

import asyncio
import dataclasses
import gc
import json
import random
import struct
import sys
import tracemalloc
from contextlib import aclosing
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import Rollback
from psycopg.errors import IdleInTransactionSessionTimeout

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    PatchError,
)
from open_postgres_checkpointer.ext import (
    ExportedBlob,
    ThreadExport,
    aexport_thread,
    aexport_thread_stream,
    aimport_thread,
    aimport_thread_stream,
    athread_digest,
    export_thread_stream,
    import_thread_stream,
    portability,
)

from ._lifecycle import (
    LEFTOVER_SIDE_ROWS,
    META,
    barrier,
    big_graph,
    collect,
    config,
    counts,
    execute,
    fetch,
    grow,
    install_barrier,
    messages,
    new_checkpoint,
    read_back,
    restore_blobs_table,
    run_turns,
)
from .conftest import _new_database, _subgraph_graph

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator

    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration

_HEADS = "SELECT thread_id, head_id, seq FROM opc_thread_head ORDER BY thread_id"


async def _streamed(saver: AsyncOpenPostgresCheckpointer, thread: str) -> list[bytes]:
    return await collect(aexport_thread_stream(saver, thread))


def _rows(data: bytes) -> dict[str, list[dict[str, Any]]]:
    """A bundle's records by kind, read from the format ADR-0052 documents and not by the
    importer, each with its value under ``blob``."""
    content = zstd.decompress(data)
    out: dict[str, list[dict[str, Any]]] = {}
    at = 0
    while at < len(content):
        (length,) = struct.unpack_from(">I", content, at)
        header = json.loads(content[at + 4 : at + 4 + length])
        at += 4 + length
        size = header.pop("size", None)
        header["blob"] = None if size is None else content[at : at + size]
        at += size or 0
        out.setdefault(header.pop("kind"), []).append(header)
    return out


def _as_v1(rows: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    return {k: v for k, v in rows.items() if k in ("checkpoint", "blob", "write")}


def _v1_rows(bundle: ThreadExport) -> dict[str, list[dict[str, Any]]]:
    return {
        "checkpoint": [
            {**dataclasses.asdict(c), "blob": None} for c in bundle.checkpoints
        ],
        "blob": [dataclasses.asdict(b) for b in bundle.blobs],
        "write": [dataclasses.asdict(w) for w in bundle.writes],
    }


async def _rich_threads(saver: AsyncOpenPostgresCheckpointer, db: str) -> None:
    """``src``: patches, two ``DeltaChannel`` lists, a compressed and a plain pending
    write, and a value row with a NULL blob, as upstream stores a channel with no value.
    ``sub``: subgraph namespaces beside the root one."""
    await run_turns(big_graph().compile(checkpointer=saver), "src", 6)
    await run_turns(_subgraph_graph().compile(checkpointer=saver), "sub", 2)
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    await saver.aput_writes(
        head.config, [("notes", ["pending-" + "z" * 1024]), ("small", 1)], "pw"
    )
    await execute(
        db,
        """INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type)
           VALUES ('src', '', 'never_set', '1', 'empty')""",
    )


async def _big_thread(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    versions: int,
    size: int,
    *,
    repeated: bool = False,
) -> None:
    """``versions`` checkpoints, each with its own ``size`` random bytes: nothing patches
    or compresses, so the thread takes ``versions * size`` bytes in every form. With
    ``repeated`` all hold the same bytes, and it takes that only once decoded."""
    last: RunnableConfig = config(thread)
    for i in range(versions):
        version = f"{i:04}"
        cp = new_checkpoint(
            f"c{version}",
            {"m": random.Random(0 if repeated else i).randbytes(size)},
            {"m": version},
        )
        last = await saver.aput(last, cp, META, {"m": version})


@pytest.mark.parametrize("batch", [1, 4096, 8 << 20], ids=["row", "4KiB", "default"])
async def test_a_stream_holds_the_rows_version_1_does_and_imports_them(
    saver: AsyncOpenPostgresCheckpointer,
    db: str,
    full_copies: bool,
    batch: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _rich_threads(saver, db)
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", batch)
    v1_of: dict[str, ThreadExport] = {}
    for thread in ("src", "sub"):
        v1 = await aexport_thread(saver, thread)
        assert v1 is not None
        v1_of[thread] = v1

        chunks = await collect(aexport_thread_stream(saver, thread))
        rows = _rows(b"".join(chunks))

        assert _as_v1(rows) == _v1_rows(v1)
        assert rows["thread"] == [
            {"format_version": 2, "thread_id": thread, "blob": None}
        ]
        assert rows["end"] == [
            {
                "checkpoints": len(v1.checkpoints),
                "blobs": len(v1.blobs),
                "writes": len(v1.writes),
                "blob": None,
            }
        ]

        dest = f"{thread}-copy"
        got = await aimport_thread_stream(saver, chunks, target_thread_id=dest)
        assert got == dest
        assert await read_back(saver, dest) == await read_back(saver, thread)
        copy = await aexport_thread(saver, dest)
        assert copy is not None
        assert dataclasses.replace(copy, thread_id=thread) == v1

    # the threads held what the comparison is about
    assert ExportedBlob("", "never_set", "1", "empty", None) in v1_of["src"].blobs
    assert any(c.checkpoint_ns for c in v1_of["sub"].checkpoints)
    stored = {
        kind
        for (kind,) in await fetch(
            db,
            """SELECT DISTINCT split_part(type, ':', 2) FROM checkpoint_blobs
               UNION SELECT DISTINCT 'w-' || split_part(type, ':', 2)
               FROM checkpoint_writes""",
        )
    }
    assert full_copies or stored >= {"zstd", "zstd-patch", "w-zstd"}


async def test_a_stream_pipes_into_another_database_which_upstream_reads(
    ours: AsyncOpenPostgresCheckpointer, db: str, postgres_uri: str
) -> None:
    await _rich_threads(ours, db)
    expected = await read_back(ours, "src")
    async with (
        _new_database(postgres_uri, "other") as other,
        AsyncOpenPostgresCheckpointer.from_conn_string(other) as dst,
    ):
        await dst.setup()
        dest = await aimport_thread_stream(dst, aexport_thread_stream(ours, "src"))
        assert dest == "src"
        assert await read_back(dst, "src") == expected
        async with AsyncPostgresSaver.from_conn_string(other) as upstream:
            assert await upstream.aget_tuple(config("src")) is not None
        # the imported thread's head row admits its next run
        await run_turns(big_graph().compile(checkpointer=dst), "src", 1)


async def test_import_stream_takes_an_empty_target_id_as_given(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """Only ``None`` means the exported thread's own id."""
    await run_turns(big_graph().compile(checkpointer=ours), "src", 1)

    dest = await aimport_thread_stream(
        ours, aexport_thread_stream(ours, "src"), target_thread_id=""
    )

    assert dest == ""
    assert await read_back(ours, "") == await read_back(ours, "src")


async def test_a_missing_thread_streams_nothing(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    assert await collect(aexport_thread_stream(ours, "absent")) == []


def _idle(saver: AsyncOpenPostgresCheckpointer) -> bool:
    stats = saver.pool.get_stats()
    return stats["pool_available"] == stats["pool_size"]


@pytest.mark.parametrize("how", ["aclosing", "garbage-collected"])
async def test_a_stream_stopped_early_gives_its_connection_back(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1)
    # until min_size connections are available: `_idle` compares counts
    await ours.pool.wait()
    await _big_thread(ours, "t", 4, 300_000)

    if how == "aclosing":
        async with aclosing(aexport_thread_stream(ours, "t")) as chunks:
            assert await anext(chunks)
            assert not _idle(ours)
    else:
        abandoned = aexport_thread_stream(ours, "t")
        assert await anext(abandoned)
        assert not _idle(ours)
        del abandoned
        gc.collect()
        async with asyncio.timeout(30):  # a hang guard
            while not _idle(ours):
                await asyncio.sleep(0.01)

    assert _idle(ours)


async def test_a_stopped_stream_sends_nothing_on_the_connection_it_gave_back(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its cursor is closed before the connection is back in the pool: a CLOSE sent later
    would land in, and abort, the next caller's transaction."""
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, max_size=1) as saver:
        await _big_thread(saver, "t", 4, 300_000)
        async with aclosing(aexport_thread_stream(saver, "t")) as chunks:
            assert await anext(chunks)
        async with saver.pool.connection() as conn, conn.transaction():
            await conn.execute("SELECT 1")
            gc.collect()
            await asyncio.sleep(0.2)  # lets any close still scheduled run now
            cur = await conn.execute("SELECT 'still usable'")
            assert await cur.fetchone() == ("still usable",)


async def test_a_reader_slower_than_the_idle_limit_loses_its_stream(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As docs/adoption.md says under "Limiting how long a call can take"."""
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1)
    limit = {"options": "-c idle_in_transaction_session_timeout=200"}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, max_size=1, conn_kwargs=limit
    ) as saver:
        await _big_thread(saver, "t", 4, 300_000)
        async with aclosing(aexport_thread_stream(saver, "t")) as chunks:
            assert await anext(chunks)
            await asyncio.sleep(1)
            with pytest.raises(IdleInTransactionSessionTimeout):
                await collect(chunks)
        assert await aexport_thread(saver, "t") is not None  # a new connection


async def test_a_stream_reads_one_snapshot(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1)
    await _big_thread(ours, "t", 4, 300_000)
    want = await aexport_thread(ours, "t")
    assert want is not None

    async with aclosing(aexport_thread_stream(ours, "t")) as chunks:
        first = await anext(chunks)
        await ours.adelete_thread("t")
        data = first + b"".join([chunk async for chunk in chunks])

    assert _as_v1({"write": [], **_rows(data)}) == _v1_rows(want)


async def test_an_export_that_fails_part_way_cannot_be_imported(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1)
    await _big_thread(ours, "t", 4, 300_000)
    await execute(
        db,
        """UPDATE checkpoint_blobs SET type = 'opc:zstd:bytes'
           WHERE thread_id = 't' AND version = '0003'""",
    )

    taken: list[bytes] = []

    async def take() -> None:
        async for chunk in aexport_thread_stream(ours, "t"):
            taken.append(chunk)

    with pytest.raises(PatchError, match="does not decompress"):
        await take()
    assert taken
    with pytest.raises(ValueError, match="truncated"):
        await aimport_thread_stream(ours, taken, target_thread_id="dst")
    assert not any((await counts(db, "dst")).values())


async def _stream(
    saver: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> bytes:
    """A bundle whose import takes several batches."""
    await _big_thread(saver, "src", 4, 300_000)
    data = b"".join(await collect(aexport_thread_stream(saver, "src")))
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 100_000)
    return data


def _count_inserted(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """How many rows an import has sent, after each batch."""
    inserted: list[int] = []
    insert = portability._Import.insert

    async def counting(self: Any, *rows: Any) -> None:
        await insert(self, *rows)
        inserted.append(self.rows)

    monkeypatch.setattr(portability._Import, "insert", counting)
    return inserted


@pytest.mark.parametrize("damage", ["cut", "trailing"])
async def test_damage_found_after_rows_went_in_rolls_them_back(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    damage: str,
) -> None:
    data = await _stream(ours, monkeypatch)
    heads = await fetch(db, _HEADS)
    inserted = _count_inserted(monkeypatch)

    with pytest.raises(ValueError, match="invalid export bundle"):
        await aimport_thread_stream(
            ours,
            [data[:-20]] if damage == "cut" else [data, b"x"],
            target_thread_id="dst",
        )

    assert inserted  # the damage came after rows were in, so a rollback removed them
    assert not any((await counts(db, "dst")).values())
    assert await fetch(db, _HEADS) == heads


@pytest.mark.parametrize("sync", [False, True], ids=["async", "sync"])
async def test_a_rollback_the_source_raises_reaches_the_caller_and_stores_nothing(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    sync: bool,
) -> None:
    """A source that reads another database can raise it. The import's own transaction took it
    for its own, and the call returned the thread's id."""
    data = await _stream(ours, monkeypatch)
    heads = await fetch(db, _HEADS)
    inserted = _count_inserted(monkeypatch)
    raised = Rollback()

    def source() -> Iterator[bytes]:
        yield data[:-20]
        raise raised

    def import_sync() -> str:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            return import_thread_stream(saver, source(), target_thread_id="dst")

    importing = (
        asyncio.to_thread(import_sync)
        if sync
        else aimport_thread_stream(ours, source(), target_thread_id="dst")
    )
    with pytest.raises(Rollback) as caught:
        await importing

    assert caught.value is raised
    assert inserted
    assert not any((await counts(db, "dst")).values())
    assert await fetch(db, _HEADS) == heads


async def test_import_stream_refuses_an_occupied_target_and_a_repeated_row(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await run_turns(big_graph().compile(checkpointer=ours), "src", 2)
    chunks = await collect(aexport_thread_stream(ours, "src"))
    before = await counts(db, "src")

    with pytest.raises(ValueError, match="already exists; import_thread_stream wrote"):
        await aimport_thread_stream(ours, chunks)  # defaults to the bundle's thread
    assert await counts(db, "src") == before

    content = zstd.decompress(b"".join(chunks))
    (length,) = struct.unpack_from(">I", content)
    thread, rest = content[: 4 + length], content[4 + length :]
    (length,) = struct.unpack_from(">I", rest)
    end: dict[str, Any] = {"kind": "end", **_rows(b"".join(chunks))["end"][0]}
    del end["blob"]
    old_end = json.dumps(end, separators=(",", ":")).encode()
    end["checkpoints"] += 1
    new_end = json.dumps(end, separators=(",", ":")).encode()
    assert rest.endswith(old_end)
    repeated = (
        thread
        + rest[: 4 + length]  # the first checkpoint, twice
        + rest[: -len(old_end) - 4]
        + struct.pack(">I", len(new_end))
        + new_end
    )
    with pytest.raises(ValueError, match="repeats a row key"):
        await aimport_thread_stream(
            ours, [zstd.compress(repeated)], target_thread_id="dst"
        )
    assert not any((await counts(db, "dst")).values())


async def test_import_stream_refuses_a_put_committed_during_it(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await run_turns(big_graph().compile(checkpointer=ours), "src", 2)
    chunks = await collect(aexport_thread_stream(ours, "src"))
    await install_barrier(db, "checkpoint_writes", "dst")

    async with barrier(db) as gate:
        importing = asyncio.create_task(
            aimport_thread_stream(ours, chunks, target_thread_id="dst")
        )
        await gate.reached()
        await ours.aput(config("dst"), new_checkpoint("ff", {}, {}), META, {})
        await gate.release()
        with pytest.raises(ValueError, match="written to during the import"):
            await importing

    assert [t.checkpoint["id"] async for t in ours.alist(config("dst"))] == ["ff"]


async def test_import_stream_works_after_rehydrate_and_makes_a_fresh_head(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    cp = empty_checkpoint()
    cp["id"] = "c1"
    cp["channel_values"] = {"m": messages(10)}
    cp["channel_versions"] = {"m": "1"}
    await ours.aput(config("src"), cp, META, {"m": "1"})
    chunks = await collect(aexport_thread_stream(ours, "src"))
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")

    await aimport_thread_stream(ours, chunks, target_thread_id="dst")

    heads = {t: (head, seq) for t, head, seq in await fetch(db, _HEADS)}
    assert heads["dst"][0] == "c1"
    assert heads["dst"][1] > heads["src"][1]
    assert await read_back(ours, "dst") == await read_back(ours, "src")


async def test_the_sync_saver_streams_out_and_in(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = big_graph().compile(checkpointer=saver)
        for turn in range(3):
            app.invoke(
                {"messages": [{"role": "user", "content": f"hi-{turn}"}]}, config("t")
            )
        # straight from one call into the other, on one saver
        dest = import_thread_stream(
            saver, export_thread_stream(saver, "t"), target_thread_id="copy"
        )
        assert dest == "copy"
        assert list(export_thread_stream(saver, "absent")) == []

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as reader:
        copy = await read_back(reader, "copy")
        assert copy == await read_back(reader, "t")
    assert len(copy) == 9  # 3 turns of 3 checkpoints: not an empty comparison


def _collect_after_inserts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Measure what an import holds, not psycopg's garbage: 3.3.6 dumps an array through a
    closure that names itself, so each batch's values wait for the cycle collector."""
    insert = portability._Import.insert

    async def collecting(self: Any, *rows: Any) -> None:
        await insert(self, *rows)
        gc.collect()

    monkeypatch.setattr(portability._Import, "insert", collecting)


async def test_memory_stays_near_one_batch_however_long_the_thread_is(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Python-allocated bytes only: zstd's window and libpq's buffers are not traced."""
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1 << 20)
    _collect_after_inserts(monkeypatch)
    size, versions = 1 << 20, 48
    await _big_thread(ours, "src", versions, size)
    gc.collect()

    tracemalloc.start()
    try:
        await aimport_thread_stream(
            ours, aexport_thread_stream(ours, "src"), target_thread_id="dst"
        )
        _, streamed = tracemalloc.get_traced_memory()
        tracemalloc.reset_peak()
        bundle = await aexport_thread(ours, "src")
        assert bundle is not None
        await aimport_thread(ours, bundle, target_thread_id="dst1")
        _, whole = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert streamed < 12 * size
    assert whole > versions * size  # the same measure sees version 1 hold the thread


async def test_a_block_that_decompresses_to_a_whole_thread_is_imported_in_batches(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1 << 20)
    _collect_after_inserts(monkeypatch)
    size, versions = 1 << 20, 48
    await _big_thread(ours, "src", versions, size, repeated=True)
    data = b"".join(await collect(aexport_thread_stream(ours, "src")))
    assert len(data) < 2 * size
    gc.collect()

    tracemalloc.start()
    try:
        await aimport_thread_stream(ours, [data], target_thread_id="dst")
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert peak < 12 * size


async def test_a_batch_of_tiny_rows_is_bounded_by_their_number(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bytes alone would let one batch hold every row of a thread of small writes."""
    monkeypatch.setattr(portability, "_STREAM_KEYS", 20)
    conf = await ours.aput(config("t"), new_checkpoint("c1", {}, {}), META, {})
    await ours.aput_writes(conf, [(f"c{i}", i) for i in range(90)], "task")
    fetch_batch = portability._fetch_batch
    sizes: list[int] = []

    async def recording(cur: Any, table: Any, tid: str, batch: Any) -> Any:
        sizes.append(len(batch))
        return await fetch_batch(cur, table, tid, batch)

    monkeypatch.setattr(portability, "_fetch_batch", recording)
    rows = _rows(b"".join(await collect(aexport_thread_stream(ours, "t"))))

    assert len(rows["write"]) == 90
    assert sizes == [1, 20, 20, 20, 20, 10]


# ── side rows without their value, and damage that must still be refused ────────────────


async def test_a_side_row_that_outlived_its_value_is_left_out(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 5)
    await restore_blobs_table(db)
    await ours.aprune(["t"])
    ((leftovers,),) = await fetch(db, LEFTOVER_SIDE_ROWS)
    assert leftovers > 0

    data = b"".join([c async for c in aexport_thread_stream(ours, "t")])
    await aimport_thread_stream(ours, [data], target_thread_id="copy")
    bundle = await aexport_thread(ours, "t")
    assert bundle is not None
    await aimport_thread(ours, bundle, target_thread_id="copy-v1")

    digest = await athread_digest(ours, "t")
    assert await athread_digest(ours, "copy") == digest is not None
    assert await athread_digest(ours, "copy-v1") == digest


async def test_a_thread_of_nothing_but_leftover_side_rows_streams_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 5)
    await restore_blobs_table(db)
    await ours.adelete_thread("t")
    ((leftovers,),) = await fetch(db, LEFTOVER_SIDE_ROWS)
    assert leftovers > 0

    assert [c async for c in aexport_thread_stream(ours, "t")] == []
    assert await aexport_thread(ours, "t") is None


@pytest.mark.parametrize("export", [aexport_thread, _streamed], ids=["v1", "stream"])
async def test_a_lost_value_that_a_checkpoint_names_is_refused(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    export: Callable[..., Awaitable[object]],
) -> None:
    """As in the middle of a restore: only its patch row says that the value was there."""
    await grow(ours, "t", 5)
    await restore_blobs_table(db)
    await execute(db, "DELETE FROM checkpoint_blobs WHERE version = '04'")

    with pytest.raises(PatchError, match=r"channel='m', version='04'\): it is lost"):
        await export(ours, "t")


async def test_a_patch_whose_base_is_gone_is_still_refused(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 5)
    await restore_blobs_table(db)
    await execute(
        db,
        """DELETE FROM checkpoint_blobs
           WHERE version IN (SELECT base_version FROM opc_blob_patch)""",
    )

    with pytest.raises(PatchError, match="base row was not found"):
        await collect(aexport_thread_stream(ours, "t"))


@pytest.mark.parametrize("stream", [False, True], ids=["v1", "stream"])
async def test_an_export_names_the_pending_write_that_does_not_decompress(
    ours: AsyncOpenPostgresCheckpointer, db: str, stream: bool
) -> None:
    await grow(ours, "t", 1)
    head = await ours.aget_tuple(config("t"))
    assert head is not None
    await ours.aput_writes(head.config, [("m", "w" * 4000)], "task-1")
    await execute(db, "UPDATE checkpoint_writes SET blob = 'x' WHERE type LIKE 'opc:%'")

    where = (
        "thread_id='t', checkpoint_ns='', checkpoint_id='.+', task_id='task-1', idx=0"
    )

    async def export() -> None:
        if stream:
            await collect(aexport_thread_stream(ours, "t"))
        else:
            await aexport_thread(ours, "t")

    with pytest.raises(PatchError, match=where):
        await export()
