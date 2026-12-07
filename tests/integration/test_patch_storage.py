"""Patch storage (docs/architecture.md §4-§5) against real Postgres: what is written, and that every read
path turns it back into the values that were put.

Values here are message lists that grow by one message per checkpoint, the shape patches
exist for. Each starts at 20 messages (~6 KB): a patch is kept only below a quarter of its
base's stored size, so a base of one or two messages would be rewritten as a full copy.
"""

from __future__ import annotations

import asyncio
import hashlib
import operator
import os
import random
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any, Literal, TypedDict

import pytest
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.checkpoint.serde.types import TASKS, _DeltaSnapshot
from langgraph.graph import START, StateGraph
from langgraph.types import Command, Send, interrupt
from psycopg import AsyncConnection
from psycopg.errors import ForeignKeyViolation

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _patch, _sql
from open_postgres_checkpointer.ext import aexport_thread, aimport_thread
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import META, config, messages, new_checkpoint
from .conftest import (
    _Chat,
    _chat_graph,
    _DeltaChat,
    counted_saver,
    without_token,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointTuple,
    )

pytestmark = pytest.mark.integration

# Spelled out, not imported: a change to the stored format must fail these tests.
_PATCH = "opc:zstd-patch:msgpack"
_FULL = "opc:zstd:msgpack"


def _value(step: int) -> list[HumanMessage]:
    """What checkpoint ``step`` holds: 20 messages, plus one per step."""
    return messages(20 + step)


def _checkpoint(checkpoint_id: str, value: Any, version: str) -> Checkpoint:
    return new_checkpoint(checkpoint_id, {"m": value}, {"m": version})


async def _put(
    saver: AsyncOpenPostgresCheckpointer,
    parent: RunnableConfig,
    step: int,
    value: Any,
    *,
    run: str = "",
) -> RunnableConfig:
    """Checkpoint ``c{run}{step}`` holding ``value`` in channel ``m`` at version
    ``{run}{step}``; ``run`` keeps two runs on one thread apart, as LangGraph's random
    version suffix does."""
    version = f"{run}{step:02}"
    versions: ChannelVersions = {"m": version}
    return await saver.aput(
        parent, _checkpoint(f"c{version}", value, version), META, versions
    )


async def _grow(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    steps: int,
    *,
    delta: bool = False,
) -> RunnableConfig:
    """``steps`` checkpoints in a chain; checkpoint ``i`` holds ``_value(i)``."""
    last = config(thread)
    for i in range(1, steps + 1):
        value = _DeltaSnapshot(_value(i)) if delta else _value(i)
        last = await _put(saver, last, i, value)
    return last


async def _stored(uri: str, thread: str) -> list[tuple[str, str, str | None]]:
    """``(version, type, base version)`` of each stored value of ``thread``."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            """SELECT b.version, b.type, p.base_version FROM checkpoint_blobs b
               LEFT JOIN opc_blob_patch p USING (thread_id, checkpoint_ns, channel, version)
               WHERE b.thread_id = %s ORDER BY b.version""",
            (thread,),
        )
        return await cur.fetchall()


@pytest.fixture
async def fresh_reader(db: str) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    """A second saver on the same database that holds no base in memory."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        yield saver


# ── what is written ──────────────────────────────────────────────────────────


async def test_a_growing_value_is_stored_as_patches_against_its_first_full_copy(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _grow(ours, "t", 5)

    assert await _stored(db, "t") == [
        ("01", _FULL, None),
        *[(f"{i:02}", _PATCH, "01") for i in range(2, 6)],
    ]


async def test_a_put_retried_after_its_reply_was_lost_changes_nothing(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    parent = await _grow(ours, "t", 3)
    await _put(ours, parent, 4, _value(4))
    once = await _stored(db, "t")

    await _put(ours, parent, 4, _value(4))

    assert await _stored(db, "t") == once


async def test_full_copies_only_writes_rows_upstream_reads(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as saver:
        last = await _grow(saver, "t", 5)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        read = await upstream.aget_tuple(last)

    assert {t for _, t, _ in await _stored(db, "t")} == {"msgpack"}
    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == _value(5)


async def test_full_copies_only_reads_a_thread_written_with_patches(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await _grow(ours, "t", 5)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as saver:
        read = await saver.aget_tuple(last)

    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == _value(5)


async def test_upstream_reading_a_thread_we_wrote_raises(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await _grow(ours, "t", 3)

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        with pytest.raises(NotImplementedError, match="opc:zstd"):
            await upstream.aget_tuple(last)


# ── pending writes ────────────────────────────────────────────────────────────


async def _write_types(uri: str, thread: str) -> list[str]:
    """The stored type of each pending write of ``thread``, in index order."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT type FROM checkpoint_writes WHERE thread_id = %s ORDER BY task_id, idx",
            (thread,),
        )
        return [t for (t,) in await cur.fetchall()]


async def test_a_large_pending_write_is_compressed_a_small_one_is_not_and_both_read_back(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    last = await _grow(ours, "t", 1)
    await ours.aput_writes(last, [("m", messages(10)), ("small", "x")], "task")

    read = await fresh_reader.aget_tuple(last)

    assert await _write_types(db, "t") == [_FULL, "msgpack"]
    assert read is not None
    assert read.pending_writes is not None
    assert [(c, v) for _, c, v in read.pending_writes] == [
        ("m", messages(10)),
        ("small", "x"),
    ]


async def test_full_copies_only_writes_pending_writes_upstream_reads(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as saver:
        last = await _grow(saver, "t", 1)
        await saver.aput_writes(last, [("m", messages(10))], "task")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        read = await upstream.aget_tuple(last)

    assert await _write_types(db, "t") == ["msgpack"]
    assert read is not None
    assert read.pending_writes is not None
    assert [v for _, _, v in read.pending_writes] == [messages(10)]


async def test_upstream_reading_a_compressed_pending_write_raises(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as plain:
        last = await _grow(plain, "t", 1)  # upstream reads the checkpoint itself
    await ours.aput_writes(last, [("m", messages(10))], "task")

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        with pytest.raises(NotImplementedError, match="opc:zstd"):
            await upstream.aget_tuple(last)


async def test_delta_history_reads_a_compressed_pending_write(
    ours: AsyncOpenPostgresCheckpointer, fresh_reader: AsyncOpenPostgresCheckpointer
) -> None:
    last = await _grow(ours, "t", 1, delta=True)
    await ours.aput_writes(last, [("m", messages(10))], "task")
    child = await _put(ours, last, 2, None)

    history = await fresh_reader.aget_delta_channel_history(
        config=child, channels=["m"]
    )

    assert [v for _, _, v in history["m"]["writes"]] == [messages(10)]


async def test_a_pre_v4_checkpoint_reads_its_parents_compressed_pending_sends(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    parent = await _grow(ours, "t", 1)
    await ours.aput_writes(parent, [(TASKS, "send " * 200)], "ta", "~0")
    old = _checkpoint("c02", _value(2), "02")
    old["v"] = 3
    child = await ours.aput(parent, old, META, {"m": "02"})

    read = await fresh_reader.aget_tuple(child)

    assert await _write_types(db, "t") == [_FULL]
    assert read is not None
    assert read.checkpoint["channel_values"][TASKS] == ["send " * 200]


# ── every read path resolves patches (rule 6) ────────────────────────────────


async def test_a_saver_without_the_bases_reads_every_checkpoint_back(
    ours: AsyncOpenPostgresCheckpointer, fresh_reader: AsyncOpenPostgresCheckpointer
) -> None:
    await _grow(ours, "t", 10)

    listed = [t async for t in fresh_reader.alist(config("t"))]
    got = [await fresh_reader.aget_tuple(config("t", f"c{i:02}")) for i in range(1, 11)]

    assert [t.checkpoint["channel_values"]["m"] for t in listed] == [
        _value(i) for i in range(10, 0, -1)
    ]
    assert [t.checkpoint["channel_values"]["m"] for t in got if t] == [
        _value(i) for i in range(1, 11)
    ]


def _count_calls(monkeypatch: pytest.MonkeyPatch, name: str) -> list[int]:
    """A counter of calls to ``_patch.zstd.<name>``, the codec's binding."""
    calls = [0]
    real = getattr(_patch.zstd, name)

    def counting(*a: Any, **k: Any) -> Any:
        calls[0] += 1
        return real(*a, **k)

    monkeypatch.setattr(_patch.zstd, name, counting)
    return calls


async def test_a_page_decompresses_each_stored_value_once_and_builds_one_dictionary_per_base(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # "big" never changes, so all 10 checkpoints name one full copy; "m" grows to step 6
    # (a full copy, then patches on it) and stays there, so 5 checkpoints name one patch
    big = messages(30)
    last = config("t")
    for i in range(1, 11):
        m = f"{min(i, 6):02}"
        last = await ours.aput(
            last,
            new_checkpoint(
                f"c{i:02}", {"m": _value(min(i, 6)), "big": big}, {"m": m, "big": "01"}
            ),
            META,
            {"m": m, "big": "01"} if i == 1 else {"m": m} if i <= 6 else {},
        )
    assert ("06", _PATCH, "01") in await _stored(db, "t")
    decompressed = _count_calls(monkeypatch, "decompress")
    dictionaries = _count_calls(monkeypatch, "ZstdDict")

    listed = [t async for t in fresh_reader.alist(config("t"))]

    assert [t.checkpoint["channel_values"] for t in listed] == [
        {"m": _value(min(i, 6)), "big": big} for i in range(10, 0, -1)
    ]
    # 7 stored values: "big", and "m" 01 with its patches 02-06; one base, "m" 01
    assert (decompressed[0], dictionaries[0]) == (7, 1)


async def test_delta_history_resolves_a_patched_snapshot_seed(
    ours: AsyncOpenPostgresCheckpointer, fresh_reader: AsyncOpenPostgresCheckpointer
) -> None:
    last = await _grow(ours, "t", 5, delta=True)
    child = await _put(ours, last, 6, None)  # a delta step: a version, no value

    history = await fresh_reader.aget_delta_channel_history(
        config=child, channels=["m"]
    )

    assert history["m"].get("seed") == _DeltaSnapshot(_value(5))


@pytest.mark.parametrize(
    ("schema", "patched"),
    # a DeltaChannel graph stores small writes and rare snapshots: nothing to patch
    [(_Chat, True), (_DeltaChat, False)],
    ids=["plain", "delta"],
)
async def test_a_graph_reads_back_its_state_and_history_through_a_fresh_saver(
    db: str, ours: AsyncOpenPostgresCheckpointer, schema: type[Any], patched: bool
) -> None:
    config: RunnableConfig = {"configurable": {"thread_id": "g"}}
    app = _chat_graph(schema).compile(checkpointer=ours)
    for turn in range(6):
        await app.ainvoke(
            {"messages": [{"role": "user", "content": f"turn-{turn} " + "x" * 400}]},
            config,
        )
    expected = [s.values async for s in app.aget_state_history(config)]

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as fresh:
        reader = _chat_graph(schema).compile(checkpointer=fresh)
        got = [s.values async for s in reader.aget_state_history(config)]

    assert got == expected
    assert len(expected[0]["messages"]) == 12
    assert (_PATCH in {t for _, t, _ in await _stored(db, "g")}) == patched


# ── where a writer's base comes from (rule 1, step 1) ────────────────────────


async def test_the_run_input_is_never_patched_even_by_a_warm_saver(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """docs/architecture.md §10 limit 1: no read provides ``__start__``, so it has no base to patch on."""
    config: RunnableConfig = {"configurable": {"thread_id": "g"}}
    app = _chat_graph(_Chat).compile(checkpointer=ours)
    for turn in range(3):
        large_input = " ".join(str(m.content) for m in messages(4))  # ~1 KB
        await app.ainvoke(
            {"messages": [{"role": "user", "content": f"{turn} {large_input}"}]}, config
        )

    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT type FROM checkpoint_blobs WHERE thread_id = 'g' AND channel = '__start__'"
        )
        types = [t for (t,) in await cur.fetchall()]

    assert len(types) == 3
    assert _PATCH not in types


async def test_a_read_primes_the_next_put_so_it_patches_in_one_statement(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await _grow(ours, "t", 3)
    async with counted_saver(db) as (saver, statements):
        await saver.aget_tuple(last)
        statements.rowcounts.clear()

        await _put(saver, last, 4, _value(4))

    assert len(statements.rowcounts) == 1
    assert (await _stored(db, "t"))[-1] == ("04", _PATCH, "01")


async def test_a_writer_without_the_base_fetches_it_from_the_parent_checkpoint(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await _grow(ours, "t", 3)
    async with counted_saver(db) as (saver, statements):
        await _put(saver, last, 4, _value(4))

    assert len(statements.rowcounts) == 2  # the base, then the put
    assert (await _stored(db, "t"))[-1] == ("04", _PATCH, "01")


async def test_a_put_with_no_stored_value_to_write_never_waits_for_the_codec_thread(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Most puts on a DeltaChannel graph: the value lives in writes, so nothing to encode."""
    last = await _grow(ours, "t", 3)
    calls: list[Any] = []
    real = ours._on_codec_thread

    async def record(fn: Any) -> Any:
        calls.append(fn)
        return await real(fn)

    monkeypatch.setattr(ours, "_on_codec_thread", record)

    await _put(ours, last, 4, None)  # a version, but an inline value: no blob row

    assert calls == []


async def test_a_read_of_a_missing_thread_never_waits_for_the_codec_thread(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No rows came back, so there is nothing to decode."""
    calls: list[Any] = []
    real = ours._on_codec_thread

    async def record(fn: Any) -> Any:
        calls.append(fn)
        return await real(fn)

    monkeypatch.setattr(ours, "_on_codec_thread", record)

    assert await ours.aget_tuple(config("nobody")) is None
    assert [t async for t in ours.alist(config("nobody"))] == []
    assert calls == []


async def test_warm_and_new_thread_puts_use_one_codec_hop_and_cache_step_zero(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with counted_saver(db) as (saver, statements):
        hops = 0
        real = saver._on_codec_thread

        async def record(fn: Any) -> Any:
            nonlocal hops
            hops += 1
            return await real(fn)

        monkeypatch.setattr(saver, "_on_codec_thread", record)

        # Step 0 on a brand-new thread: 1 SQL statement, 1 codec hop, caches full copy.
        first = await _put(saver, config("t"), 1, _value(1))
        assert (len(statements.rowcounts), hops) == (1, 1)

        # Step 1 on the same saver: hits base cache (0 BASES_SQL), 1 codec hop, stores patch.
        statements.rowcounts.clear()
        hops = 0
        second = await _put(saver, first, 2, _value(2))
        assert (len(statements.rowcounts), hops) == (1, 1)
        assert (await _stored(db, "t"))[-1] == ("02", _PATCH, "01")

    # Cold saver missing the base: 2 SQL statements (BASES_SQL + PUT_SQL), 2 codec hops.
    async with counted_saver(db) as (cold, statements):
        hops = 0
        real = cold._on_codec_thread

        async def record_cold(fn: Any) -> Any:
            nonlocal hops
            hops += 1
            return await real(fn)

        monkeypatch.setattr(cold, "_on_codec_thread", record_cold)

        await _put(cold, second, 3, _value(3))
        assert (len(statements.rowcounts), hops) == (2, 2)
        assert (await _stored(db, "t"))[-1] == ("03", _PATCH, "01")


async def test_internal_dunder_channel_is_never_fetched_cached_or_patched(
    db: str,
) -> None:
    """Even when a parent checkpoint holds a non-empty blob for a ``__*`` channel, a put
    must never fetch it in BASES_SQL, never cache it in _base_cache, and never patch it."""
    from langgraph.checkpoint.base import empty_checkpoint

    async with counted_saver(db) as (saver, statements):
        cp1 = empty_checkpoint()
        cp1["id"] = "c01"
        cp1["channel_values"] = {"__custom__": _value(1)}
        cp1["channel_versions"] = {"__custom__": "01"}
        c1 = await saver.aput(config("dunder"), cp1, {}, {"__custom__": "01"})
        assert saver._base_cache.get(("dunder", "", "__custom__")) is None

        statements.rowcounts.clear()
        cp2 = empty_checkpoint()
        cp2["id"] = "c02"
        cp2["channel_values"] = {"__custom__": _value(2)}
        cp2["channel_versions"] = {"__custom__": "02"}
        await saver.aput(c1, cp2, {}, {"__custom__": "02"})
        # 1 SQL statement (PUT_SQL only — no BASES_SQL fetch), never cached, never patched.
        assert len(statements.rowcounts) == 1
        assert saver._base_cache.get(("dunder", "", "__custom__")) is None

    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT type FROM checkpoint_blobs WHERE thread_id = 'dunder' ORDER BY version"
        )
        types = [t for (t,) in await cur.fetchall()]
    assert types == [_FULL, _FULL]


async def test_warm_get_tuple_does_not_rebuild_zstd_dict_for_cached_base(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When _base_cache already holds the full copy's version, aget_tuple must not copy
    the base bytes into a fresh ZstdDict."""
    first = await _put(ours, config("warm"), 1, _value(1))
    assert ours._base_cache.get(("warm", "", "m")) is not None
    dict_calls = 0
    real_dict = _patch.zstd.ZstdDict

    def counting_dict(*args: Any, **kwargs: Any) -> Any:
        nonlocal dict_calls
        dict_calls += 1
        return real_dict(*args, **kwargs)

    monkeypatch.setattr(_patch.zstd, "ZstdDict", counting_dict)
    got = await ours.aget_tuple(first)
    assert got is not None
    assert got.checkpoint["channel_values"]["m"] == _value(1)
    assert dict_calls == 0


async def _base_rows_fetched(
    saver: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    parent: RunnableConfig,
    step: int,
    value: Any,
) -> list[Any]:
    """The rows the put's base fetch returned."""
    real = saver._fetch
    rows: list[Any] = []

    async def record(query: Any, params: Any) -> Any:
        got = await real(query, params)
        if query is _sql.BASES_SQL:
            rows.extend(got)
        return got

    monkeypatch.setattr(saver, "_fetch", record)
    await _put(saver, parent, step, value)
    return rows


async def test_a_writer_fetches_no_base_too_large_for_its_cache(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = await _grow(ours, "t", 3)
    # a base the cache refuses is never patched against, so fetching it is waste
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, base_cache_bytes=1_000
    ) as saver:
        rows = await _base_rows_fetched(saver, monkeypatch, last, 4, _value(4))

    assert rows == []
    assert (await _stored(db, "t"))[-1] == ("04", _FULL, None)


async def test_a_reader_whose_cache_holds_no_base_builds_none(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = await _grow(ours, "t", 3)

    def refuse(*_args: object, **_kwargs: object) -> None:
        msg = "built a base no cache can hold"
        raise AssertionError(msg)

    monkeypatch.setattr(_patch.Stored, "as_base", refuse)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, base_cache_bytes=0
    ) as saver:
        assert await saver.aget_tuple(last) is not None
        assert saver._base_cache.held == 0


async def test_a_writer_fetches_no_base_for_a_value_far_smaller_than_it(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        long = await _put(saver, config("t"), 1, messages(200))
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        rows = await _base_rows_fetched(saver, monkeypatch, long, 2, messages(3))

    assert rows == []
    assert (await _stored(db, "t"))[-1] == ("02", _FULL, None)


async def test_a_value_grown_from_a_tiny_parent_value_stores_a_full_copy(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    # An empty list serializes to one byte, too short to patch against (zstd needs eight);
    # a writer with no base held fetches the parent's value, as a Send fan-out's tasks
    # channel goes from empty to many packets.
    empty = await _put(ours, config("t"), 1, [])

    await _put(fresh_reader, empty, 2, _value(2))

    assert (await _stored(db, "t"))[-1] == ("02", _FULL, None)


async def test_a_put_whose_base_was_deleted_meanwhile_stores_a_full_copy(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    first = await _put(ours, config("t"), 1, _value(1))
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        # what a prune by another process does to the base this writer holds
        await conn.execute("DELETE FROM checkpoint_blobs WHERE version = '01'")

    second = await _put(ours, first, 2, _value(2))
    third = await _put(ours, second, 3, _value(3))

    assert await _stored(db, "t") == [("02", _FULL, None), ("03", _PATCH, "02")]
    read = await fresh_reader.aget_tuple(third)
    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == _value(3)


# ── upstream's prune, a base pruned under a writer, coinciding versions ──────


def _run_value(run: str, step: int) -> list[HumanMessage]:
    """What checkpoint ``step`` of run ``run`` holds: ``_value(step)`` plus the run's tag."""
    return [*_value(step), HumanMessage(content=f"run {run}", id=f"run-{run}")]


def _expected(t: CheckpointTuple) -> list[HumanMessage]:
    """The value ``_put`` stored in checkpoint ``t``, from its id ``c{run}{step}``."""
    checkpoint_id: str = t.config.get("configurable", {})["checkpoint_id"]
    run, step = checkpoint_id[1:-2], int(checkpoint_id[-2:])
    return _run_value(run, step) if run else _value(step)


async def _all_read_back(
    saver: AsyncOpenPostgresCheckpointer, thread: str, checkpoint_ns: str = ""
) -> int:
    """Assert every checkpoint of ``thread`` in ``checkpoint_ns`` reads back as put, by
    list and by id; returns how many there are."""
    listed = [t async for t in saver.alist(config(thread, checkpoint_ns=checkpoint_ns))]
    for t in listed:
        assert t.checkpoint["channel_values"]["m"] == _expected(t), t.config
        got = await saver.aget_tuple(t.config)
        assert got is not None
        assert got.checkpoint["channel_values"]["m"] == _expected(t), t.config
    return len(listed)


async def test_an_upstream_prune_that_would_drop_a_kept_patchs_base_fails_whole(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    await _grow(ours, "t", 6)  # the latest value is a patch on checkpoint 1's full copy
    before = await _stored(db, "t")

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        with pytest.raises(ForeignKeyViolation):
            await upstream.aprune(["t"], strategy="keep_latest")

    assert await _stored(db, "t") == before
    assert await _all_read_back(fresh_reader, "t") == 6


async def test_a_writer_whose_base_was_pruned_by_another_process_writes_a_full_copy(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    # `ours` holds checkpoint 1's full copy as its base
    last = await _grow(ours, "t", 5)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as other:
        handed = await _put(other, last, 6, _value(6))
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aprune(["t"], strategy="keep_latest")  # takes 1-5 and their rows

    await _put(ours, handed, 7, _value(7))

    assert [(v, t) for v, t, _ in await _stored(db, "t")] == [
        ("06", "msgpack"),
        ("07", _FULL),
    ]
    assert await _all_read_back(ours, "t") == 2
    assert await _all_read_back(fresh_reader, "t") == 2


async def test_threads_whose_version_strings_coincide_read_their_own_values(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    configs = {"t1": config("t1"), "t2": config("t2")}
    for step in range(1, 6):
        for thread, run in (("t1", ""), ("t2", "x")):
            # the same version strings in both threads, different contents
            value = _run_value(run, step) if run else _value(step)
            configs[thread] = await ours.aput(
                configs[thread],
                _checkpoint(f"c{run}{step:02}", value, f"{step:02}"),
                META,
                {"m": f"{step:02}"},
            )

    for reader in (ours, fresh_reader):
        for thread in ("t1", "t2"):
            assert await _all_read_back(reader, thread) == 5
    for thread in ("t1", "t2"):
        assert any(t == _PATCH for _, t, _ in await _stored(db, thread))


async def _put_coinciding(
    saver: AsyncOpenPostgresCheckpointer,
    parent: RunnableConfig,
    step: int,
    run: str,
) -> RunnableConfig:
    """Checkpoint ``c{run}{step}`` holding ``_run_value(run, step)`` (``_value(step)``
    with no run) at version ``{step}``, the same string whatever the run."""
    value = _run_value(run, step) if run else _value(step)
    return await saver.aput(
        parent,
        _checkpoint(f"c{run}{step:02}", value, f"{step:02}"),
        META,
        {"m": f"{step:02}"},
    )


async def test_a_warm_saver_reads_back_a_deleted_and_recreated_thread_with_coinciding_versions(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """Deleting a thread forgets its cached bases. Another saver recreates the thread with
    the same version strings, so a base kept from before the delete would carry the
    version of the new full copy but the deleted content: the next patch would be made
    against the wrong bytes and the database could not tell."""
    await _grow(ours, "t", 5)
    await ours.adelete_thread("t")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        last = await _put_coinciding(other, config("t"), 1, "x")

    for step in range(2, 6):
        last = await _put_coinciding(ours, last, step, "x")

    assert await _all_read_back(ours, "t") == 5
    assert await _all_read_back(fresh_reader, "t") == 5
    assert await _stored(db, "t") == [
        ("01", _FULL, None),
        *[(f"{i:02}", _PATCH, "01") for i in range(2, 6)],
    ]


async def test_root_and_subgraph_namespaces_with_coinciding_versions_read_their_own_values(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """One thread, one channel, equal versions in the root and a subgraph namespace: each
    namespace patches against, and reads, its own base (rule 5)."""
    root, sub = config("t"), config("t", checkpoint_ns="sub")
    for step in range(1, 6):
        root = await _put_coinciding(ours, root, step, "")
        sub = await _put_coinciding(ours, sub, step, "x")

    for reader in (ours, fresh_reader):
        assert await _all_read_back(reader, "t") == 5
        assert await _all_read_back(reader, "t", "sub") == 5
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            """SELECT checkpoint_ns, count(*) FROM opc_blob_patch WHERE thread_id = 't'
               GROUP BY checkpoint_ns ORDER BY checkpoint_ns"""
        )
        assert await cur.fetchall() == [("", 4), ("sub", 4)]


def _large(entries: int) -> list[str]:
    """``entries`` strings of 1 KB of random hex: ~3 MB at 3,000, and nothing in one
    entry repeats another, so only the base can make an appended value's patch small."""
    return [random.Random(i).randbytes(512).hex() for i in range(entries)]


async def test_a_multi_megabyte_value_grown_by_small_appends_is_stored_as_a_small_patch(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """Rule 3: above 1 MiB the patch's match tables reach the whole base."""
    last = config("t")
    for step in range(4):
        last = await _put(ours, last, step + 1, _large(3_000 + step))

    read = await fresh_reader.aget_tuple(last)

    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == _large(3_003)
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            """SELECT b.version, b.type, p.base_version, octet_length(b.blob)
               FROM checkpoint_blobs b
               LEFT JOIN opc_blob_patch p USING (thread_id, checkpoint_ns, channel, version)
               WHERE b.thread_id = 't' ORDER BY b.version"""
        )
        rows = await cur.fetchall()
    assert [r[:3] for r in rows] == [
        ("01", _FULL, None),
        *[(f"{i:02}", _PATCH, "01") for i in range(2, 5)],
    ]
    assert rows[0][3] > 1024 * 1024
    assert all(size < 64 * 1024 for *_, size in rows[1:]), rows


# ── thresholds through Postgres (docs/architecture.md §4 rule 2) ──────────────


def _sized(saver: AsyncOpenPostgresCheckpointer, size: int, text: str) -> list[str]:
    """A one-string list whose serialized form is exactly ``size`` bytes: a prefix of
    ``text``."""
    for k in range(max(0, size - 8), size + 1):
        value = [text[:k]]
        if len(saver.serde.dumps_typed(value)[1]) == size:
            return value
    msg = f"no prefix of the text serializes to {size} bytes"
    raise AssertionError(msg)


def _hex(seed: int, chars: int) -> str:
    """``chars`` characters of random hex: compresses to about half, never to nothing."""
    return random.Random(seed).randbytes(chars // 2 + 1).hex()[:chars]


async def _stored_by_channel(
    uri: str, thread: str
) -> dict[tuple[str, str], tuple[str, str | None]]:
    """``(channel, version) -> (type, base version)`` of each stored value of ``thread``."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            """SELECT b.channel, b.version, b.type, p.base_version FROM checkpoint_blobs b
               LEFT JOIN opc_blob_patch p USING (thread_id, checkpoint_ns, channel, version)
               WHERE b.thread_id = %s""",
            (thread,),
        )
        return {(c, v): (t, b) for c, v, t, b in await cur.fetchall()}


async def _put_channels(
    saver: AsyncOpenPostgresCheckpointer,
    parent: RunnableConfig,
    checkpoint_id: str,
    values: dict[str, Any],
    version: str,
) -> RunnableConfig:
    """Checkpoint ``checkpoint_id`` holding ``values``, every channel at ``version``."""
    versions: ChannelVersions = dict.fromkeys(values, version)
    return await saver.aput(
        parent, new_checkpoint(checkpoint_id, values, versions), META, versions
    )


async def test_a_value_one_byte_under_the_compression_floor_stays_plain_and_one_at_it_compresses(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    floor = ours.patch_config.min_compress_bytes
    values = {
        "under": _sized(ours, floor - 1, "a" * floor),
        "at": _sized(ours, floor, "a" * floor),
    }
    last = await _put_channels(ours, config("t"), "c01", values, "01")

    read = await fresh_reader.aget_tuple(last)

    assert await _stored_by_channel(db, "t") == {
        ("under", "01"): ("msgpack", None),
        ("at", "01"): (_FULL, None),
    }
    assert read is not None
    assert read.checkpoint["channel_values"] == values


async def test_a_value_one_byte_under_the_patch_floor_is_a_full_copy_and_one_at_it_patches(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """Both values are their base cut short, so each patch would be tiny: only the floor
    decides, and the warm saver holds both bases."""
    floor = ours.patch_config.min_patch_bytes
    text = {"under": _hex(1, floor + 200), "at": _hex(2, floor + 200)}
    first = await _put_channels(
        ours, config("t"), "c01", {c: [t] for c, t in text.items()}, "01"
    )
    values = {
        "under": _sized(ours, floor - 1, text["under"]),
        "at": _sized(ours, floor, text["at"]),
    }
    last = await _put_channels(ours, first, "c02", values, "02")

    read = await fresh_reader.aget_tuple(last)

    stored = await _stored_by_channel(db, "t")
    assert (stored["under", "02"], stored["at", "02"]) == (
        (_FULL, None),
        (_PATCH, "01"),
    )
    assert read is not None
    assert read.checkpoint["channel_values"] == values


async def test_a_change_whose_patch_passes_the_fraction_is_a_new_base_for_later_patches(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """A patch over ``patch_fraction`` of its base's stored size is stored as a full copy,
    which the next small change patches against."""
    start = [_hex(i, 1000) for i in range(4)]
    rewritten = [*start, *(_hex(100 + i, 1000) for i in range(4))]  # patch ~ 2 KB
    steps = [start, [*start, "small"], rewritten, [*rewritten, "small"]]
    last = config("t")
    for i, value in enumerate(steps, start=1):
        last = await _put(ours, last, i, value)

    assert await _stored(db, "t") == [
        ("01", _FULL, None),
        ("02", _PATCH, "01"),
        ("03", _FULL, None),
        ("04", _PATCH, "03"),
    ]
    got = [
        t.checkpoint["channel_values"]["m"]
        async for t in fresh_reader.alist(config("t"))
    ]
    assert got == steps[::-1]


async def test_many_channels_with_coinciding_versions_each_patch_against_their_own_base(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """Rule 5 by channel: every channel of one put at the same version string."""
    channels = [f"ch{i}" for i in range(12)]
    steps = [
        {
            c: [*(_hex(i * 10 + j, 400) for j in range(8)), *map(str, range(n))]
            for i, c in enumerate(channels)
        }
        for n in range(3)
    ]
    last = config("t")
    for n, values in enumerate(steps, start=1):
        last = await _put_channels(ours, last, f"c{n:02}", values, f"{n:02}")

    for reader in (ours, fresh_reader):
        listed = [
            t.checkpoint["channel_values"] async for t in reader.alist(config("t"))
        ]
        assert listed == steps[::-1]
    stored = await _stored_by_channel(db, "t")
    assert {stored[c, "03"] for c in channels} == {(_PATCH, "01")}


def _unusual(step: int) -> list[Any]:
    """Records the serde writes as ext types or non-ASCII text, growing by one a step."""
    return [
        {
            "text": f"ünïcødé {i} 日本語 🙂 " * 8,
            "raw": bytes(range(256)) * 2,
            "when": datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=i),
            "id": uuid.UUID(int=i),
            "amount": Decimal(f"{i}.10"),
            "pair": (i, -i),
            "tags": {f"tag-{i}", f"tag-{i + 1}"},
        }
        for i in range(10 + step)
    ]


async def test_unicode_and_ext_typed_values_read_back_through_their_patches(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    last = config("t")
    for step in range(1, 4):
        last = await _put(ours, last, step, _unusual(step))

    got = [
        t.checkpoint["channel_values"]["m"]
        async for t in fresh_reader.alist(config("t"))
    ]

    assert [t for _, t, _ in await _stored(db, "t")] == [_FULL, _PATCH, _PATCH]
    # what the serde alone returns: some types (a tuple, say) do not come back as put
    assert got == [
        ours.serde.loads_typed(ours.serde.dumps_typed(_unusual(step)))
        for step in (3, 2, 1)
    ]


# ── Send fan-out, and serdes whose type tag is not msgpack ───────────────────


class _FanOut(TypedDict):
    items: list[str]
    results: Annotated[list[str], operator.add]


def _work(packet: dict[str, str]) -> dict[str, list[str]]:
    item = packet["item"]
    answer = interrupt(f"approve {item[:8]}?") if item.startswith("ask") else "auto"
    return {"results": [f"{item[:8]}:{answer}"]}


def _fan_out_graph() -> Any:
    g: Any = StateGraph(_FanOut)
    g.add_node("work", _work)
    g.add_conditional_edges(START, _send_each_item, ["work"])
    return g


def _send_each_item(state: _FanOut) -> list[Send]:
    return [Send("work", {"item": i}) for i in state["items"]]


async def _graph_history(saver: Any, thread: str) -> list[Any]:
    """Every state of ``thread`` as a graph reads it: values, next nodes, and each task's
    name, interrupts and result."""
    app = _fan_out_graph().compile(checkpointer=saver)
    return [
        (s.values, s.next, [(t.name, t.interrupts, t.result) for t in s.tasks])
        async for s in app.aget_state_history(config(thread))
    ]


async def test_a_send_fanout_written_by_us_reads_back_everywhere(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """Each Send packet is a pending write of over 256 B, stored compressed; a run stopped
    at an interrupt mid fan-out and resumed reads back the same through every reader,
    and through upstream once rehydrated."""
    items = [
        f"{kind}-{i}-" + _hex(i, 400) for i, kind in enumerate(["a", "ask", "b", "c"])
    ]
    app = _fan_out_graph().compile(checkpointer=ours)
    await app.ainvoke({"items": items, "results": []}, config("t"))
    await app.ainvoke(Command(resume="yes"), config("t"))

    want = await _graph_history(ours, "t")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as fresh,
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=True
        ) as plain,
    ):
        assert await _graph_history(fresh, "t") == want
        assert await _graph_history(plain, "t") == want
    assert set(await _channel_write_types(db, "t", TASKS)) == {_FULL}
    await rehydrate(db)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        assert await _graph_history(upstream, "t") == want

    assert sorted(want[0][0]["results"]) == sorted(
        f"{i[:8]}:{'yes' if i.startswith('ask') else 'auto'}" for i in items
    )


async def _channel_write_types(uri: str, thread: str, channel: str) -> list[str]:
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT type FROM checkpoint_writes WHERE thread_id = %s AND channel = %s",
            (thread, channel),
        )
        return [t for (t,) in await cur.fetchall()]


class _StubCipher:
    """XOR with a SHA-256 keystream under a fresh nonce per message, as AES-EAX does: no
    two ciphertexts share bytes, so nothing compresses or patches."""

    def encrypt(self, plaintext: bytes) -> tuple[str, bytes]:
        nonce = os.urandom(16)
        return "stub", nonce + self._xor(nonce, plaintext)

    def decrypt(self, ciphername: str, ciphertext: bytes) -> bytes:
        assert ciphername == "stub"
        return self._xor(ciphertext[:16], ciphertext[16:])

    @staticmethod
    def _xor(nonce: bytes, data: bytes) -> bytes:
        stream = b"".join(
            hashlib.sha256(nonce + i.to_bytes(8, "big")).digest()
            for i in range(len(data) // 32 + 1)
        )
        return bytes(a ^ b for a, b in zip(data, stream, strict=False))


async def test_an_encrypted_serde_round_trips_and_rolls_back(db: str) -> None:
    """Ciphertext neither compresses nor patches, so every value and write is stored as
    upstream stores it, under the serde's own ``+stub`` tag, through every path out."""
    serde = EncryptedSerializer(_StubCipher())
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as saver:
        last = await _grow(saver, "t", 4)
        await saver.aput_writes(last, [("m", messages(10))], "task")
        bundle = await aexport_thread(saver, "t")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=serde
    ) as reader:
        want = [
            t.checkpoint["channel_values"]["m"] async for t in reader.alist(config("t"))
        ]
    stored = {t for _, t, _ in await _stored(db, "t")} | set(
        await _write_types(db, "t")
    )
    await rehydrate(db)
    async with AsyncPostgresSaver.from_conn_string(db, serde=serde) as upstream:
        via_upstream = [
            t.checkpoint["channel_values"]["m"]
            async for t in upstream.alist(config("t"))
        ]
    assert bundle is not None
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as dst:
        await aimport_thread(dst, bundle, target_thread_id="imported")
        imported = [
            t.checkpoint["channel_values"]["m"]
            async for t in dst.alist(config("imported"))
        ]

    assert stored == {"msgpack+stub"}
    assert want == [_value(i) for i in range(4, 0, -1)]
    assert via_upstream == want
    assert {b.type for b in bundle.blobs} == {"msgpack+stub"}
    assert imported == want


class _FixedNonceCipher(_StubCipher):
    """The stub cipher with one nonce for every message: a deterministic cipher, so a
    grown plaintext's ciphertext starts with its base's, and patches."""

    def encrypt(self, plaintext: bytes) -> tuple[str, bytes]:
        nonce = bytes(16)
        return "stub", nonce + self._xor(nonce, plaintext)


async def test_a_deterministic_custom_serde_patches_and_keeps_its_type_tag(
    db: str,
) -> None:
    serde = EncryptedSerializer(_FixedNonceCipher())
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as saver:
        await _grow(saver, "t", 4)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as fresh:
        got = [
            t.checkpoint["channel_values"]["m"] async for t in fresh.alist(config("t"))
        ]
    stored = await _stored(db, "t")
    await rehydrate(db)
    async with AsyncPostgresSaver.from_conn_string(db, serde=serde) as upstream:
        via_upstream = [
            t.checkpoint["channel_values"]["m"]
            async for t in upstream.alist(config("t"))
        ]

    # ciphertext does not compress, so the base keeps upstream's form; patches still apply
    assert stored == [
        ("01", "msgpack+stub", None),
        *[(f"{i:02}", "opc:zstd-patch:msgpack+stub", "01") for i in range(2, 5)],
    ]
    assert got == [_value(i) for i in range(4, 0, -1)]
    assert via_upstream == got


class _Opaque:
    """A value msgpack refuses (``__slots__``, no ext hook), so the serde pickles it."""

    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _Opaque) and other.text == self.text

    def __hash__(self) -> int:
        return hash(self.text)


async def test_pickle_fallback_values_patch_and_read_back(db: str) -> None:
    serde = JsonPlusSerializer(pickle_fallback=True)
    steps = [[_Opaque(m.content) for m in _value(i)] for i in range(1, 5)]  # pyright: ignore[reportArgumentType]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as saver:
        assert saver.serde.dumps_typed(steps[0])[0] == "pickle"
        last = config("t")
        for i, value in enumerate(steps, start=1):
            last = await _put(saver, last, i, value)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as fresh:
        got = [
            t.checkpoint["channel_values"]["m"] async for t in fresh.alist(config("t"))
        ]

    assert await _stored(db, "t") == [
        ("01", "opc:zstd:pickle", None),
        *[(f"{i:02}", "opc:zstd-patch:pickle", "01") for i in range(2, 5)],
    ]
    assert got == steps[::-1]


# ── failures, retries and cancellation ───────────────────────────────────────


class _Crash(Exception):
    """A connection lost before or after one statement ran."""


async def _run_failing_at(
    db: str,
    thread: str,
    k: int,
    when: Literal["before", "after"],
    recovery: Literal["retry", "restart"],
    monkeypatch: pytest.MonkeyPatch,
) -> bool:
    """Puts 4-7 on ``thread`` through a fresh saver whose ``k``-th statement fails, then
    the recovery; returns whether the failure fired."""
    fired = False
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        real = saver._fetch
        sent = 0

        async def fail_at_k(query: Any, params: Any) -> Any:
            nonlocal sent, fired
            sent += 1
            if sent - 1 == k and when == "before":
                fired = True
                raise _Crash
            rows = await real(query, params)
            if sent - 1 == k:
                fired = True
                raise _Crash
            return rows

        monkeypatch.setattr(saver, "_fetch", fail_at_k)
        parent, step = config(thread, "c03"), 4
        while step < 8:
            try:
                parent = await _put(saver, parent, step, _value(step))
                step += 1
            except _Crash:
                if recovery == "restart":
                    break  # `retry` sends the same put again
        monkeypatch.undo()
    if step < 8:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as restarted:
            latest = await restarted.aget_tuple(config(thread))
            assert latest is not None
            parent = latest.config
            step = int(parent.get("configurable", {})["checkpoint_id"][-2:]) + 1
            while step < 8:
                parent = await _put(restarted, parent, step, _value(step))
                step += 1
    return fired


@pytest.mark.parametrize("recovery", ["retry", "restart"])
@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize("k", range(5))
async def test_a_failure_at_any_statement_of_a_run_leaves_every_value_readable(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    k: int,
    when: Literal["before", "after"],
    recovery: Literal["retry", "restart"],
) -> None:
    """The crash test, at statement ``k`` of a run on a fresh saver.

    The run (puts 4-7 on a 3-checkpoint thread) sends 5 statements: put 4 fetches its
    base first. ``after`` loses the reply of a statement that committed. ``retry`` repeats
    the failed put on the same saver, as a client does after a lost reply; ``restart``
    resumes from the thread's latest checkpoint in a new saver, as a restarted process does.
    """
    await _grow(ours, "t", 3)

    fired = await _run_failing_at(db, "t", k, when, recovery, monkeypatch)

    assert fired
    assert await _all_read_back(fresh_reader, "t") == 7
    assert any(t == _PATCH for _, t, _ in await _stored(db, "t"))


async def test_a_put_cancelled_between_dump_and_execute_leaves_the_next_put_working(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    last = await _grow(ours, "t", 3)
    real = ours._fetch
    stalled = asyncio.Event()

    async def stall_the_put(query: Any, params: Any) -> Any:
        if query is _sql.PUT_SQL:
            stalled.set()
            await asyncio.Event().wait()  # values serialized and encoded, never sent
        return await real(query, params)

    monkeypatch.setattr(ours, "_fetch", stall_the_put)
    task = asyncio.create_task(_put(ours, last, 4, _value(4)))
    await stalled.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    monkeypatch.undo()

    fourth = await _put(ours, last, 4, _value(4))
    await _put(ours, fourth, 5, _value(5))

    assert await _all_read_back(fresh_reader, "t") == 5
    assert any(t == _PATCH for _, t, _ in await _stored(db, "t"))


# ── concurrency ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize("savers", ["one-saver", "two-savers"])
async def test_two_concurrent_runs_on_one_thread_both_read_back(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    savers: str,
) -> None:
    """Two runs fork one thread at the same checkpoint (docs/architecture.md §6)."""
    last = await _grow(ours, "t", 3)

    async def run(saver: AsyncOpenPostgresCheckpointer, tag: str) -> None:
        parent = last
        for step in range(4, 12):
            parent = await _put(saver, parent, step, _run_value(tag, step), run=tag)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as second:
        other = ours if savers == "one-saver" else second
        await asyncio.gather(run(ours, "a"), run(other, "b"))

    assert await _all_read_back(fresh_reader, "t") == 3 + 2 * 8


async def test_readers_on_other_savers_read_one_bases_patches_while_a_run_writes(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """Lockstep, not timing: after each put the writer waits until every reader has
    finished a pass that started after it, while readers keep reading into the next put."""
    last = await _grow(ours, "t", 2)
    puts = 0  # puts done so far
    seen = [0, 0, 0]  # per reader: puts done when its latest finished pass started
    passes = 0
    progress = asyncio.Condition()

    async def write() -> None:
        nonlocal puts, last
        for step in range(3, 15):
            last = await _put(ours, last, step, _value(step))
            async with progress:
                puts += 1
                await progress.wait_for(lambda done=puts: min(seen) >= done)
        async with progress:
            puts = -1  # done
            progress.notify_all()

    async def read(reader: AsyncOpenPostgresCheckpointer, i: int) -> None:
        nonlocal passes
        while (started := puts) >= 0:
            await _all_read_back(reader, "t")
            async with progress:
                seen[i] = started
                passes += 1
                progress.notify_all()

    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as r1,
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as r2,
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as r3,
    ):
        await asyncio.gather(write(), read(r1, 0), read(r2, 1), read(r3, 2))

    assert any(t == _PATCH for _, t, _ in await _stored(db, "t"))
    assert passes >= 3 * 12  # each reader read after every one of the 12 puts


# ── full-copies mode (ADR-0009) ───────────────────────────────────────────────


@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_upstream_reads_every_checkpoint_a_full_copies_saver_wrote(
    db: str, schema: type[Any]
) -> None:
    config: RunnableConfig = {"configurable": {"thread_id": "g"}}
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=True
        ) as saver,
        AsyncPostgresSaver.from_conn_string(db) as upstream,
    ):
        app = _chat_graph(schema).compile(checkpointer=saver)
        for turn in range(6):
            await app.ainvoke(
                {
                    "messages": [
                        {"role": "user", "content": f"turn-{turn} " + "x" * 400}
                    ]
                },
                config,
            )
        ours_listed = [without_token(t) async for t in saver.alist(None)]
        upstream_listed = [t async for t in upstream.alist(None)]
        via_upstream = _chat_graph(schema).compile(checkpointer=upstream)
        ours_states = [s.values async for s in app.aget_state_history(config)]
        upstream_states = [
            s.values async for s in via_upstream.aget_state_history(config)
        ]

    assert len(upstream_listed) >= 18
    assert upstream_listed == ours_listed
    assert upstream_states == ours_states


async def test_corrupted_patch_or_missing_side_row_raises_patch_error_across_all_reads(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """End-to-end PatchError coverage on aget_tuple, alist, and aget_delta_channel_history."""
    from langgraph.checkpoint.base import empty_checkpoint

    from open_postgres_checkpointer import PatchError

    last = await _grow(ours, "t", 3)
    # Also attach a child checkpoint whose delta-history walk reads checkpoint '02' as seed.
    child_cp = empty_checkpoint()
    child_cp["id"] = "c04"
    child_cp["channel_versions"] = {"m": "03"}
    child = await ours.aput(last, child_cp, {"source": "loop", "step": 4}, {})

    # 1. Corrupt the patch's blob bytes -> PatchError on all 3 read paths.
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT blob FROM checkpoint_blobs WHERE thread_id = 't' AND version = '03'"
        )
        orig_row = await cur.fetchone()
        assert orig_row is not None
        orig_patch = bytes(orig_row[0])
        damaged = bytearray(orig_patch)
        damaged[-1] ^= 0xFF
        await conn.execute(
            "UPDATE checkpoint_blobs SET blob = %s WHERE thread_id = 't' AND version = '03'",
            (bytes(damaged),),
        )
    with pytest.raises(PatchError, match="does not apply"):
        await fresh_reader.aget_tuple(last)
    with pytest.raises(PatchError, match="does not apply"):
        _ = [t async for t in fresh_reader.alist(config("t"))]
    with pytest.raises(PatchError, match="does not apply"):
        await fresh_reader.aget_delta_channel_history(config=child, channels=["m"])

    # 2. Restore patch and delete its opc_blob_patch side row -> PatchError naming side row.
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            "UPDATE checkpoint_blobs SET blob = %s WHERE thread_id = 't' AND version = '03'",
            (orig_patch,),
        )
        await conn.execute(
            "DELETE FROM opc_blob_patch WHERE thread_id = 't' AND version = '03'"
        )
    with pytest.raises(PatchError, match="opc_blob_patch names no base"):
        await fresh_reader.aget_tuple(last)
    with pytest.raises(PatchError, match="opc_blob_patch names no base"):
        _ = [t async for t in fresh_reader.alist(config("t"))]
    with pytest.raises(PatchError, match="opc_blob_patch names no base"):
        await fresh_reader.aget_delta_channel_history(config=child, channels=["m"])
