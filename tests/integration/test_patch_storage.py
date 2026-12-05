"""Patch storage (docs/architecture.md §4-§5) against real Postgres: what is written, and that every read
path turns it back into the values that were put.

Values here are message lists that grow by one message per checkpoint, the shape patches
exist for. Each starts at 20 messages (~6 KB): a patch is kept only below a quarter of its
base's stored size, so a base of one or two messages would be rewritten as a full copy.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Literal

import pytest
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import TASKS, _DeltaSnapshot
from psycopg import AsyncConnection
from psycopg.errors import ForeignKeyViolation

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _patch, _sql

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


async def _all_read_back(saver: AsyncOpenPostgresCheckpointer, thread: str) -> int:
    """Assert every checkpoint of ``thread`` reads back as put, by list and by id; returns
    how many there are."""
    listed = [t async for t in saver.alist(config(thread))]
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
