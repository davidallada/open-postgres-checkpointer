# pyright: reportPrivateUsage=false
"""``ext.aget_thread_usage`` and ``opc usage``: rows and stored bytes per thread and channel."""

from __future__ import annotations

import json
import subprocess
import sys
from collections import defaultdict

import pytest
from psycopg import AsyncConnection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer.ext import (
    StoredSize,
    ThreadUsage,
    aget_thread_usage,
    get_thread_usage,
)
from open_postgres_checkpointer.ext import usage as usage_module

from ._lifecycle import (
    big_graph,
    execute,
    fetch,
    grow,
    messages,
    put_values,
    run_turns,
)

pytestmark = pytest.mark.integration


async def _seed(saver: AsyncOpenPostgresCheckpointer, uri: str) -> None:
    """``t``: patches, full copies, plain values and pending writes, in two namespaces."""
    last = await grow(saver, "t", 6)
    await saver.aput_writes(last, [("m", "small"), ("w", messages(40))], "task-1")
    await put_values(saver, "t", "s1", {"m": messages(30), "x": ["y"]}, ns="child:1")
    await run_turns(big_graph().compile(checkpointer=saver), "graph", 4)
    await grow(saver, "other", 2)
    # compressed by Postgres itself: 40,000 bytes long, far fewer stored
    await execute(
        uri,
        """INSERT INTO checkpoint_blobs VALUES
           ('t', '', 'pglz', '1', 'bytes', convert_to(repeat('abcd', 10000), 'UTF8')),
           ('t', '', 'none', '1', 'empty', NULL)""",
    )


def _kind(typ: str) -> str:
    if typ.startswith("opc:zstd-patch:"):
        return "patch"
    return "full_copy" if typ.startswith("opc:zstd:") else "plain"


async def _expected(uri: str, thread_id: str) -> dict[tuple[str, str, str], StoredSize]:
    """Rows and bytes by (table, channel, kind), added up here from each single row."""
    found: dict[tuple[str, str, str], list[int]] = defaultdict(list)
    for table in ("checkpoint_blobs", "checkpoint_writes"):
        for channel, typ, size in await fetch(
            uri,
            f"SELECT channel, type, pg_column_size(blob) FROM {table} WHERE thread_id = %s",  # noqa: S608
            (thread_id,),
        ):
            part = table.removeprefix("checkpoint_")
            found[part, channel, _kind(typ)].append(size or 0)
    return {key: StoredSize(len(sizes), sum(sizes)) for key, sizes in found.items()}


def _flat(usage: ThreadUsage) -> dict[tuple[str, str, str], StoredSize]:
    return {
        (part, c.channel, kind): size
        for c in usage.channels
        for part, values in (("blobs", c.blobs), ("writes", c.writes))
        for kind in ("plain", "full_copy", "patch")
        if (size := getattr(values, kind)).rows
    }


async def test_every_row_is_counted_once_under_its_channel_and_kind(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _seed(ours, db)
    usages = await aget_thread_usage(ours, ["t", "graph"])
    assert [u.thread_id for u in usages] == ["t", "graph"]
    for usage in usages:
        assert _flat(usage) == await _expected(db, usage.thread_id)
        assert await fetch(
            db,
            """SELECT count(*), sum(pg_column_size(checkpoint) + pg_column_size(metadata))
               FROM checkpoints WHERE thread_id = %s""",
            (usage.thread_id,),
        ) == [(usage.checkpoints.rows, usage.checkpoints.bytes)]
        sizes = [c.bytes for c in usage.channels]
        assert sizes == sorted(sizes, reverse=True)
        assert usage.bytes == usage.checkpoints.bytes + sum(
            size.bytes for size in _flat(usage).values()
        )

    channels = {c.channel: c for c in usages[0].channels}
    assert channels["m"].blobs.patch.rows > 0
    assert channels["m"].blobs.full_copy.rows > 0
    assert channels["m"].writes.plain.rows == 1
    assert channels["w"].writes.full_copy.rows == 1
    assert channels["none"].blobs.plain == StoredSize(1, 0)
    assert 0 < channels["pglz"].blobs.plain.bytes < 4_000


async def test_one_entry_per_id_in_the_order_asked(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    await grow(ours, "a", 1)
    await grow(ours, "b", 2)
    usages = await aget_thread_usage(ours, ["b", "missing", "a", "b"])
    assert [u.thread_id for u in usages] == ["b", "missing", "a", "b"]
    assert [u.checkpoints.rows for u in usages] == [2, 0, 1, 2]
    assert usages[1] == ThreadUsage("missing", StoredSize(), ())
    assert usages[1].bytes == 0


async def test_the_sync_twin(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await grow(saver, "t", 3)
        expected = await aget_thread_usage(saver, ["t"])
    with OpenPostgresCheckpointer.from_conn_string(db) as sync_saver:
        assert get_thread_usage(sync_saver, ["t"]) == expected


async def test_no_value_is_fetched_from_toast(db: str) -> None:
    await execute(
        db,
        """INSERT INTO checkpoint_blobs
           SELECT 't', '', 'big', '1', 'bytes', string_agg(sha256(i::text::bytea), ''::bytea)
           FROM generate_series(1, 4000) i""",
    )
    reads = """SELECT toast_blks_read + toast_blks_hit FROM pg_statio_user_tables
               WHERE relname = 'checkpoint_blobs'"""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:

        async def toast_reads() -> int:
            await conn.execute("SELECT pg_stat_force_next_flush()")
            row = await (await conn.execute(reads)).fetchone()
            assert row is not None
            return row[0]

        before = await toast_reads()
        named = await conn.execute(usage_module._USAGE_SQL, {"thread_ids": ["t"]})
        assert (
            len(await named.fetchall()) == 2
        )  # its checkpoints, none, and the channel
        assert await (
            await conn.execute(usage_module._TOP_THREADS_SQL, {"top": 5})
        ).fetchall() == [("t",)]
        assert await toast_reads() == before
        # the counter does see a statement that fetches the value
        await conn.execute("SELECT sum(length(blob || '')) FROM checkpoint_blobs")
        assert await toast_reads() > before


async def test_named_threads_are_found_by_index_without_statistics(db: str) -> None:
    for table in ("checkpoints", "checkpoint_blobs", "checkpoint_writes"):
        await execute(db, f"ALTER TABLE {table} SET (autovacuum_enabled = false)")
    for insert in (
        "INSERT INTO checkpoints SELECT 't' || i, '', '1', NULL, NULL, '{}', '{}'",
        "INSERT INTO checkpoint_blobs SELECT 't' || i, '', 'm', '1', 'bytes', 'x'",
        "INSERT INTO checkpoint_writes SELECT 't' || i, '', '1', 'k', 0, 'm', 'bytes', 'x'",
    ):
        await execute(db, f"{insert} FROM generate_series(1, 20000) i")
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            f"EXPLAIN {usage_module._USAGE_SQL}",
            {"thread_ids": [f"t{i}" for i in range(500)]},
        )
        plan = "\n".join(line for (line,) in await cur.fetchall())
    assert "Seq Scan" not in plan, plan
    assert plan.count("Index Cond: (thread_id = t.thread_id)") >= 3, plan


def _opc_usage(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", "open_postgres_checkpointer", "usage", *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )


async def test_opc_usage(ours: AsyncOpenPostgresCheckpointer, db: str) -> None:
    empty = _opc_usage(db, "--top", "3")
    assert (empty.returncode, empty.stdout) == (0, "No threads.\n"), empty.stderr

    await _seed(ours, db)
    named = _opc_usage(db, "--thread-id", "t", "--thread-id", "no\x1b[1m", "--json")
    assert named.returncode == 0, named.stderr
    expected = await aget_thread_usage(ours, ["t", "no\x1b[1m"])
    assert json.loads(named.stdout) == {
        "threads": json.loads(json.dumps([u.to_dict() for u in expected]))
    }

    # writes only: no checkpoint and no blob, and still the largest
    await execute(
        db,
        """INSERT INTO checkpoint_writes
           SELECT 'orphan', '', '1', 'k', 0, 'm', 'bytes',
                  string_agg(sha256(i::text::bytea), ''::bytea)
           FROM generate_series(1, 20000) i""",
    )
    usages = await aget_thread_usage(ours, ["t", "graph", "other", "orphan"])
    largest = sorted(usages, key=lambda u: -u.bytes)
    assert largest[0].thread_id == "orphan"
    top = _opc_usage(db, "--top", "3", "--json")
    assert [t["thread_id"] for t in json.loads(top.stdout)["threads"]] == [
        u.thread_id for u in largest[:3]
    ]

    text = _opc_usage(db, "--thread-id", "t", "--thread-id", "no\x1b[1m").stdout
    assert f"Thread 't': {expected[0].bytes:,} bytes\n" in text
    assert "  'm' writes: plain 1 (" in text
    (blobs,) = (c.blobs for c in expected[0].channels if c.channel == "m")
    assert (
        f"  'm' blobs: full copy {blobs.full_copy.rows} "
        f"({blobs.full_copy.bytes:,} bytes), "
        f"patch {blobs.patch.rows} ({blobs.patch.bytes:,} bytes)\n"
    ) in text
    assert "Thread 'no\\x1b[1m': 0 bytes\n  checkpoints: 0 (0 bytes)\n" in text
    assert "\x1b" not in text


def test_opc_usage_refuses_a_missing_or_double_choice() -> None:
    for args in ((), ("--top", "0"), ("--top", "1", "--thread-id", "t")):
        assert _opc_usage(*args).returncode == 2
