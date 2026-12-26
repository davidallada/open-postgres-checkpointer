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
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any, TypedDict, cast

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.checkpoint.serde.types import TASKS, _DeltaSnapshot
from langgraph.graph import START, StateGraph
from langgraph.types import Command, Send, interrupt
from psycopg import AsyncCursor

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    PatchConfig,
    PatchError,
    _patch,
    _sql,
)
from open_postgres_checkpointer.aio import _INLINE_WRITES_BYTES
from open_postgres_checkpointer.ext import aexport_thread, aimport_thread
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    FULL_TYPE,
    META,
    PATCH_TYPE,
    all_read_back,
    config,
    execute,
    fetch,
    grow,
    messages,
    new_checkpoint,
    put_step,
    step_value,
    stored_forms,
    versioned_checkpoint,
)
from .conftest import _Chat, _chat_graph, _DeltaChat, counted_saver

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import ChannelVersions

pytestmark = pytest.mark.integration


@pytest.fixture
def codec_hops(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[AsyncOpenPostgresCheckpointer], list[Any]]:
    """Spies on a saver's hops to its codec thread: returns the list each hop's job is
    appended to."""

    def spy(saver: AsyncOpenPostgresCheckpointer) -> list[Any]:
        hops: list[Any] = []
        real = saver._on_codec_thread

        async def record(fn: Any) -> Any:
            hops.append(fn)
            return await real(fn)

        monkeypatch.setattr(saver, "_on_codec_thread", record)
        return hops

    return spy


# ── what is written ──────────────────────────────────────────────────────────


async def test_a_growing_value_is_stored_as_patches_against_its_first_full_copy(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 5)

    assert await stored_forms(db, "t") == [
        ("01", FULL_TYPE, None),
        *[(f"{i:02}", PATCH_TYPE, "01") for i in range(2, 6)],
    ]


async def test_a_put_retried_after_its_reply_was_lost_changes_nothing(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    parent = await grow(ours, "t", 3)
    await put_step(ours, parent, 4, step_value(4))
    once = await stored_forms(db, "t")

    await put_step(ours, parent, 4, step_value(4))

    assert await stored_forms(db, "t") == once


async def test_full_copies_only_reads_a_thread_written_with_patches(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 5)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as saver:
        read = await saver.aget_tuple(last)

    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == step_value(5)


# ── pending writes ────────────────────────────────────────────────────────────


async def _write_types(uri: str, thread: str) -> list[str]:
    """The stored type of each pending write of ``thread``, in index order."""
    rows = await fetch(
        uri,
        "SELECT type FROM checkpoint_writes WHERE thread_id = %s ORDER BY task_id, idx",
        (thread,),
    )
    return [t for (t,) in rows]


async def test_a_large_pending_write_is_compressed_a_small_one_is_not_and_both_read_back(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    last = await grow(ours, "t", 1)
    await ours.aput_writes(last, [("m", messages(10)), ("small", "x")], "task")

    read = await fresh_reader.aget_tuple(last)

    assert await _write_types(db, "t") == [FULL_TYPE, "msgpack"]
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
        last = await grow(saver, "t", 1)
        await saver.aput_writes(last, [("m", messages(10))], "task")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        read = await upstream.aget_tuple(last)

    assert await _write_types(db, "t") == ["msgpack"]
    assert read is not None
    assert read.pending_writes is not None
    assert [v for _, _, v in read.pending_writes] == [messages(10)]


async def test_upstream_reading_a_compressed_pending_write_raises(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    ours_full: AsyncOpenPostgresCheckpointer,
) -> None:
    last = await grow(ours_full, "t", 1)  # upstream reads the checkpoint itself
    await ours.aput_writes(last, [("m", messages(10))], "task")

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        with pytest.raises(NotImplementedError, match="opc:zstd"):
            await upstream.aget_tuple(last)


async def test_delta_history_reads_a_compressed_pending_write(
    ours: AsyncOpenPostgresCheckpointer, fresh_reader: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 1, delta=True)
    await ours.aput_writes(last, [("m", messages(10))], "task")
    child = await put_step(ours, last, 2, None)

    history = await fresh_reader.aget_delta_channel_history(
        config=child, channels=["m"]
    )

    assert [v for _, _, v in history["m"]["writes"]] == [messages(10)]


async def test_a_delta_history_decompresses_small_writes_on_the_loop_and_large_ones_off_it(
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ADR-0075: many small values cost the codec thread more in lock hand-overs than in
    work. Deserializing stays off the event loop."""
    small, large = messages(10), "x" * (_INLINE_WRITES_BYTES + 1)
    last = await grow(ours, "t", 1, delta=True)
    for task, value in (("1", small), ("2", large), ("3", small)):
        await ours.aput_writes(last, [("m", value)], task)
    child = await put_step(ours, last, 2, None)
    on_the_loop: dict[str, list[bool]] = {"decompress": [], "deserialize": []}

    def recorded(step: str, real: Any) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            here = threading.current_thread() is threading.main_thread()
            on_the_loop[step].append(here)
            return real(*args, **kwargs)

        return call

    monkeypatch.setattr(
        _patch.zstd, "decompress", recorded("decompress", _patch.zstd.decompress)
    )
    monkeypatch.setattr(
        fresh_reader.serde,
        "loads_typed",
        recorded("deserialize", fresh_reader.serde.loads_typed),
    )

    history = await fresh_reader.aget_delta_channel_history(
        config=child, channels=["m"]
    )

    assert [v for _, _, v in history["m"]["writes"]] == [small, large, small]
    assert on_the_loop["decompress"][:3] == [True, True, False]
    assert not any(on_the_loop["deserialize"])


async def _delta_step_with_write_stored_as(
    db: str,
    saver: AsyncOpenPostgresCheckpointer,
    change: Callable[[bytes], bytes],
) -> RunnableConfig:
    """A delta thread whose one compressed pending write had its stored bytes changed;
    returns the config of the checkpoint after it."""
    last = await grow(saver, "t", 1, delta=True)
    await saver.aput_writes(last, [("m", messages(10))], "task")
    child = await put_step(saver, last, 2, None)
    ((stored,),) = await fetch(db, "SELECT blob FROM checkpoint_writes")
    await execute(db, "UPDATE checkpoint_writes SET blob = %s", (change(stored),))
    return child


async def test_a_delta_history_names_a_pending_write_with_a_damaged_header(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    child = await _delta_step_with_write_stored_as(db, ours, lambda frame: frame[:5])

    with pytest.raises(PatchError, match=r"pending write: .* does not decompress"):
        await fresh_reader.aget_delta_channel_history(config=child, channels=["m"])


async def test_a_delta_history_reads_a_pending_write_whose_frame_records_no_size(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    zstd = _patch.zstd
    child = await _delta_step_with_write_stored_as(
        db,
        ours,
        lambda frame: zstd.compress(
            zstd.decompress(frame),
            options={zstd.CompressionParameter.content_size_flag: 0},
        ),
    )

    history = await fresh_reader.aget_delta_channel_history(
        config=child, channels=["m"]
    )

    assert [v for _, _, v in history["m"]["writes"]] == [messages(10)]


async def test_a_pre_v4_checkpoint_reads_its_parents_compressed_pending_sends(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    parent = await grow(ours, "t", 1)
    await ours.aput_writes(parent, [(TASKS, "send " * 200)], "ta", "~0")
    old = versioned_checkpoint("c02", step_value(2), "02")
    old["v"] = 3
    child = await ours.aput(parent, old, META, {"m": "02"})

    read = await fresh_reader.aget_tuple(child)

    assert await _write_types(db, "t") == [FULL_TYPE]
    assert read is not None
    assert read.checkpoint["channel_values"][TASKS] == ["send " * 200]


# ── every read path resolves patches (rule 6) ────────────────────────────────


async def test_a_saver_without_the_bases_reads_every_checkpoint_back(
    ours: AsyncOpenPostgresCheckpointer, fresh_reader: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 10)

    listed = [t async for t in fresh_reader.alist(config("t"))]
    got = [await fresh_reader.aget_tuple(config("t", f"c{i:02}")) for i in range(1, 11)]

    assert [t.checkpoint["channel_values"]["m"] for t in listed] == [
        step_value(i) for i in range(10, 0, -1)
    ]
    assert [t.checkpoint["channel_values"]["m"] for t in got if t] == [
        step_value(i) for i in range(1, 11)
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
                f"c{i:02}",
                {"m": step_value(min(i, 6)), "big": big},
                {"m": m, "big": "01"},
            ),
            META,
            {"m": m, "big": "01"} if i == 1 else {"m": m} if i <= 6 else {},
        )
    assert ("06", PATCH_TYPE, "01") in await stored_forms(db, "t")
    decompressed = _count_calls(monkeypatch, "decompress")
    dictionaries = _count_calls(monkeypatch, "ZstdDict")

    listed = [t async for t in fresh_reader.alist(config("t"))]

    assert [t.checkpoint["channel_values"] for t in listed] == [
        {"m": step_value(min(i, 6)), "big": big} for i in range(10, 0, -1)
    ]
    # 7 stored values: "big", and "m" 01 with its patches 02-06; one base, "m" 01
    assert (decompressed[0], dictionaries[0]) == (7, 1)


async def test_a_listing_page_is_sent_each_stored_value_once(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A base is also the value of its own checkpoint and every patch on it names it:
    sent once for each, a page of a long chat is many times what is stored."""
    await grow(ours, "t", 12)
    ((stored,),) = await fetch(
        db, "SELECT sum(octet_length(blob))::int FROM checkpoint_blobs"
    )
    real = AsyncCursor.fetchall
    received: list[int] = []

    async def count(cur: Any) -> Any:
        rows = await real(cur)
        # dicts or tuples, as each cursor was made
        for row in cast("list[dict[str, Any] | tuple[Any, ...]]", rows):
            values = row.values() if isinstance(row, dict) else row
            received.extend(len(v) for v in values if isinstance(v, bytes))
        return rows

    monkeypatch.setattr(AsyncCursor, "fetchall", count)
    listed = [t async for t in fresh_reader.alist(config("t"))]

    assert len(listed) == 12
    assert sum(received) == stored


async def test_delta_history_resolves_a_patched_snapshot_seed(
    ours: AsyncOpenPostgresCheckpointer, fresh_reader: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 5, delta=True)
    child = await put_step(ours, last, 6, None)  # a delta step: a version, no value

    history = await fresh_reader.aget_delta_channel_history(
        config=child, channels=["m"]
    )

    assert history["m"].get("seed") == _DeltaSnapshot(step_value(5))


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
    assert (PATCH_TYPE in {t for _, t, _ in await stored_forms(db, "g")}) == patched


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

    rows = await fetch(
        db,
        "SELECT type FROM checkpoint_blobs WHERE thread_id = 'g' AND channel = '__start__'",
    )
    types = [t for (t,) in rows]

    assert len(types) == 3
    assert PATCH_TYPE not in types


async def test_a_read_primes_the_next_put_so_it_patches_in_one_statement(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    codec_hops: Callable[[AsyncOpenPostgresCheckpointer], list[Any]],
) -> None:
    last = await grow(ours, "t", 3)
    async with counted_saver(db) as (saver, statements):
        await saver.aget_tuple(last)
        statements.rowcounts.clear()
        hops = codec_hops(saver)

        await put_step(saver, last, 4, step_value(4))

    assert len(statements.rowcounts) == 1
    assert len(hops) == 1  # the encode: the base is already decoded
    assert (await stored_forms(db, "t"))[-1] == ("04", PATCH_TYPE, "01")


async def test_a_writer_without_the_base_fetches_it_from_the_parent_checkpoint(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    codec_hops: Callable[[AsyncOpenPostgresCheckpointer], list[Any]],
) -> None:
    last = await grow(ours, "t", 3)
    async with counted_saver(db) as (saver, statements):
        hops = codec_hops(saver)
        await put_step(saver, last, 4, step_value(4))

    assert len(statements.rowcounts) == 2  # the base, then the put
    assert len(hops) == 2  # the base's decode, then the encode
    assert (await stored_forms(db, "t"))[-1] == ("04", PATCH_TYPE, "01")


async def test_a_put_fetches_no_base_once_patching_was_turned_off_while_it_encoded(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another call of the saver met `rehydrate`'s switch during this put's codec hop."""
    last = await grow(ours, "t", 3)
    async with counted_saver(db) as (saver, statements):
        real = saver._on_codec_thread

        async def turned_off_meanwhile(fn: Any) -> Any:
            result = await real(fn)
            saver._turn_patching_off()
            return result

        monkeypatch.setattr(saver, "_on_codec_thread", turned_off_meanwhile)
        await put_step(saver, last, 4, step_value(4))

    assert len(statements.rowcounts) == 1  # the put
    assert (await stored_forms(db, "t"))[-1] == ("04", "msgpack", None)
    read = await ours.aget_tuple(config("t"))
    assert read is not None
    assert read.checkpoint["channel_values"] == {"m": step_value(4)}


async def test_a_put_with_no_stored_value_to_write_never_waits_for_the_codec_thread(
    ours: AsyncOpenPostgresCheckpointer,
    codec_hops: Callable[[AsyncOpenPostgresCheckpointer], list[Any]],
) -> None:
    """Most puts on a DeltaChannel graph: the value lives in writes, so nothing to encode."""
    last = await grow(ours, "t", 3)
    calls = codec_hops(ours)

    await put_step(ours, last, 4, None)  # a version, but an inline value: no blob row

    assert calls == []


async def test_a_read_of_a_missing_thread_never_waits_for_the_codec_thread(
    ours: AsyncOpenPostgresCheckpointer,
    codec_hops: Callable[[AsyncOpenPostgresCheckpointer], list[Any]],
) -> None:
    """No rows came back, so there is nothing to decode."""
    calls = codec_hops(ours)

    assert await ours.aget_tuple(config("nobody")) is None
    assert [t async for t in ours.alist(config("nobody"))] == []
    assert calls == []


class _SlowSerde(JsonPlusSerializer):
    """Takes longer than one step of a listing to load a value, and notes which it loaded."""

    def __init__(self) -> None:
        super().__init__()
        self.loaded: list[Any] = []

    def loads_typed(self, data: tuple[str, bytes]) -> Any:
        value = super().loads_typed(data)
        self.loaded.append(value)
        time.sleep(0.02)
        return value


class _SlowListing:
    """A saver that loads slowly, with 30 checkpoints of thread "a" and 5 of thread "b"."""

    def __init__(self, saver: AsyncOpenPostgresCheckpointer, serde: _SlowSerde) -> None:
        self.saver = saver
        self.loaded = serde.loaded

    async def count(self, thread: str) -> int:
        return len([t async for t in self.saver.alist(config(thread))])

    async def begun(self) -> None:
        while not self.loaded:
            await asyncio.sleep(0.001)


@pytest.fixture
async def slow(db: str) -> AsyncGenerator[_SlowListing]:
    serde = _SlowSerde()
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=serde, min_size=4
    ) as saver:
        for thread, steps in (("a", 30), ("b", 5)):
            last = config(thread)
            for step in range(steps):
                last = await put_step(saver, last, step, [thread])
        serde.loaded.clear()
        yield _SlowListing(saver, serde)


async def test_a_read_gets_in_between_the_checkpoints_of_a_listing(
    slow: _SlowListing,
) -> None:
    """Both decode on the saver's one codec thread, and a page holds up to 100 checkpoints."""
    listing = asyncio.create_task(slow.count("a"))
    await slow.begun()
    assert await slow.saver.aget_tuple(config("b")) is not None

    assert await listing == 30
    # the listing was at its first checkpoints when the read arrived, not at its last
    assert slow.loaded.index(["b"]) < 25


async def test_only_one_listing_at_a_time_holds_a_half_decoded_page(
    slow: _SlowListing,
) -> None:
    listing = asyncio.create_task(slow.count("a"))
    await slow.begun()
    assert await slow.count("b") == 5

    assert await listing == 30
    assert slow.loaded == [["a"]] * 30 + [["b"]] * 5


async def test_a_listing_waits_for_one_on_another_event_loop(
    slow: _SlowListing,
) -> None:
    """As when a node's worker thread calls asyncio.run() on the application's saver."""
    listing = asyncio.create_task(slow.count("a"))
    await slow.begun()
    theirs = asyncio.wait_for(slow.count("b"), 20)
    assert await asyncio.to_thread(asyncio.run, theirs) == 5

    assert await listing == 30


async def test_a_cancelled_listing_lets_the_next_one_decode(slow: _SlowListing) -> None:
    listing = asyncio.create_task(slow.count("a"))
    await slow.begun()
    listing.cancel()

    assert await slow.count("b") == 5
    assert len(slow.loaded) < 30


async def test_small_pending_writes_compress_on_the_loop_and_large_ones_hop(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    ours_full: AsyncOpenPostgresCheckpointer,
    codec_hops: Callable[[AsyncOpenPostgresCheckpointer], list[Any]],
) -> None:
    """ADR-0049: the hop costs more than compressing a small call's writes."""
    last = await grow(ours, "t", 1)
    hops = codec_hops(ours)

    await ours.aput_writes(last, [("m", messages(10))], "small")
    assert hops == []

    # A call whose individual writes each sit below the threshold still hops when their
    # combined serialized bytes exceed _INLINE_WRITES_BYTES.
    half_plus = "x" * (_INLINE_WRITES_BYTES // 2 + 1)
    await ours.aput_writes(last, [("a", half_plus), ("b", half_plus)], "combined")
    assert len(hops) == 1

    await ours.aput_writes(last, [("m", "x" * _INLINE_WRITES_BYTES)], "large")
    assert len(hops) == 2
    assert await _write_types(db, "t") == [FULL_TYPE] * 4

    # Full-copies mode compresses nothing, so even a >64 KiB write never hops.
    full_last = await grow(ours_full, "t-full", 1)
    full_hops = codec_hops(ours_full)
    await ours_full.aput_writes(
        full_last, [("m", "x" * _INLINE_WRITES_BYTES)], "large-full"
    )
    assert full_hops == []
    assert await _write_types(db, "t-full") == ["msgpack"]


async def test_compression_level_shrinks_stored_values_but_never_pending_writes(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """ADR-0053: pending writes stay at level 3, small ones being compressed on the event
    loop (ADR-0049), and any saver reads what a saver at another level wrote."""
    writes = [("m", messages(10)), ("n", messages(400))]
    assert len(ours.serde.dumps_typed(writes[1][1])[1]) > _INLINE_WRITES_BYTES
    stored: dict[str, Any] = {}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, patch_config=PatchConfig(compression_level=19)
    ) as slow:
        for thread, saver in (("default", ours), ("slow", slow)):
            last = await grow(saver, thread, 3)
            for channel, value in writes:
                await saver.aput_writes(last, [(channel, value)], f"task-{channel}")
            stored[thread] = (
                await fetch(
                    db,
                    """SELECT version, type, octet_length(blob) FROM checkpoint_blobs
                       WHERE thread_id = %s AND type = %s ORDER BY version""",
                    (thread, FULL_TYPE),
                ),
                await fetch(
                    db,
                    """SELECT channel, type, blob FROM checkpoint_writes
                       WHERE thread_id = %s ORDER BY channel""",
                    (thread,),
                ),
            )

    (default_values, default_writes), (slow_values, slow_writes) = (
        stored["default"],
        stored["slow"],
    )
    assert slow_values[0][2] < default_values[0][2]
    assert [typ for _, typ, _ in default_writes] == [FULL_TYPE, FULL_TYPE]
    assert slow_writes == default_writes

    default_read = await ours.aget_tuple(config("default"))
    slow_read = await ours.aget_tuple(config("slow"))
    assert default_read is not None
    assert slow_read is not None
    assert (
        slow_read.checkpoint["channel_values"]
        == (default_read.checkpoint["channel_values"])
    )
    assert slow_read.pending_writes == default_read.pending_writes


async def test_internal_dunder_channel_is_never_fetched_cached_or_patched(
    db: str,
) -> None:
    """Even when a parent checkpoint holds a non-empty blob for a ``__*`` channel, a put
    must never fetch it in BASES_SQL, never cache it in _base_cache, and never patch it."""
    async with counted_saver(db) as (saver, statements):
        cp1 = empty_checkpoint()
        cp1["id"] = "c01"
        cp1["channel_values"] = {"__custom__": step_value(1)}
        cp1["channel_versions"] = {"__custom__": "01"}
        c1 = await saver.aput(config("dunder"), cp1, {}, {"__custom__": "01"})
        assert saver._base_cache.get(("dunder", "", "__custom__")) is None

        statements.rowcounts.clear()
        cp2 = empty_checkpoint()
        cp2["id"] = "c02"
        cp2["channel_values"] = {"__custom__": step_value(2)}
        cp2["channel_versions"] = {"__custom__": "02"}
        await saver.aput(c1, cp2, {}, {"__custom__": "02"})
        # 1 SQL statement (PUT_SQL only — no BASES_SQL fetch), never cached, never patched.
        assert len(statements.rowcounts) == 1
        assert saver._base_cache.get(("dunder", "", "__custom__")) is None

    rows = await fetch(
        db,
        "SELECT type FROM checkpoint_blobs WHERE thread_id = 'dunder' ORDER BY version",
    )
    types = [t for (t,) in rows]
    assert types == [FULL_TYPE, FULL_TYPE]


async def test_warm_get_tuple_does_not_rebuild_zstd_dict_for_cached_base(
    ours: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    codec_hops: Callable[[AsyncOpenPostgresCheckpointer], list[Any]],
) -> None:
    """When _base_cache already holds the full copy's version, aget_tuple must not copy
    the base bytes into a fresh ZstdDict. The first put of a new thread caches its full
    copy in its one codec hop."""
    hops = codec_hops(ours)
    first = await put_step(ours, config("warm"), 1, step_value(1))
    assert len(hops) == 1
    assert ours._base_cache.get(("warm", "", "m")) is not None
    dict_calls = _count_calls(monkeypatch, "ZstdDict")
    got = await ours.aget_tuple(first)
    assert got is not None
    assert got.checkpoint["channel_values"]["m"] == step_value(1)
    assert dict_calls[0] == 0


async def test_a_warm_read_sends_no_full_copy_the_saver_holds(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whether it is a patch's base or the value itself, stored compressed or as the serde
    wrote it (ADR-0091)."""
    kept = {"docs": [_hex(1, 40_000)], "file": random.Random(2).randbytes(40_000)}
    text = [_hex(3, 9_000)]
    first = await _put_channels(ours, config("t"), "01", {**kept, "m": text}, "01")
    versions: ChannelVersions = {"docs": "01", "file": "01", "m": "02"}
    grown = {**kept, "m": [*text, "more"]}
    await ours.aput(first, new_checkpoint("02", grown, versions), META, {"m": "02"})
    blobs_sent: dict[str, list[int]] = {}
    real = ours._fetch_tuples

    async def record(query: Any, params: Any) -> Any:
        rows = await real(query, params)
        for r in rows:
            if r[0] is None:
                blobs_sent.setdefault(r[11], []).append(len(r[14] or b""))
        return rows

    monkeypatch.setattr(ours, "_fetch_tuples", record)
    got = await ours.aget_tuple(config("t"))

    assert got is not None
    assert got.checkpoint["channel_values"] == grown
    base, patch = sorted(blobs_sent.pop("m"))
    assert base == 0
    assert 0 < patch < 200
    assert blobs_sent == {"docs": [0], "file": [0]}


async def test_a_warm_read_returns_what_another_process_put_in_place_of_a_held_full_copy(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The row has the version ``ours`` holds and other bytes."""
    await _put_channels(ours, config("t"), "01", {"docs": [_hex(1, 40_000)]}, "01")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        await other.adelete_thread("t")
        await _put_channels(other, config("t"), "01", {"docs": ["another"]}, "01")

    got = await ours.aget_tuple(config("t"))

    assert got is not None
    assert got.checkpoint["channel_values"] == {"docs": ["another"]}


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
    await put_step(saver, parent, step, value)
    return rows


async def test_a_writer_fetches_no_base_too_large_for_its_cache(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = await grow(ours, "t", 3)
    # a base the cache refuses is never patched against, so fetching it is waste
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, base_cache_bytes=1_000
    ) as saver:
        rows = await _base_rows_fetched(saver, monkeypatch, last, 4, step_value(4))

    assert rows == []
    assert (await stored_forms(db, "t"))[-1] == ("04", FULL_TYPE, None)


async def test_a_reader_whose_cache_holds_no_base_builds_none(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = await grow(ours, "t", 3)

    def refuse(*_args: object, **_kwargs: object) -> None:
        msg = "built a base no cache can hold"
        raise AssertionError(msg)

    monkeypatch.setattr(_patch.Stored, "as_base", refuse)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, base_cache_bytes=0
    ) as saver:
        assert await saver.aget_tuple(last) is not None
        assert saver._base_cache.held == 0


async def test_base_cache_bytes_zero_disables_patching_while_still_compressing_and_reading(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``base_cache_bytes=0`` disables both base caching and patching: writes fetch no
    base and store zstd-compressed full copies, while reads still decode existing patches."""
    last = await grow(ours, "t", 3)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, base_cache_bytes=0
    ) as saver:
        read = await saver.aget_tuple(last)
        assert read is not None
        assert read.checkpoint["channel_values"]["m"] == step_value(3)

        rows = await _base_rows_fetched(saver, monkeypatch, last, 4, step_value(4))
        assert rows == []
        assert saver._base_cache.held == 0

    assert (await stored_forms(db, "t"))[-1] == ("04", FULL_TYPE, None)
    reread = await fresh_reader.aget_tuple(config("t"))
    assert reread is not None
    assert reread.checkpoint["channel_values"]["m"] == step_value(4)


async def test_a_writer_fetches_no_base_for_a_value_far_smaller_than_it(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        long = await put_step(saver, config("t"), 1, messages(200))
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        rows = await _base_rows_fetched(saver, monkeypatch, long, 2, messages(3))

    assert rows == []
    assert (await stored_forms(db, "t"))[-1] == ("02", FULL_TYPE, None)


async def test_a_value_grown_from_a_tiny_parent_value_stores_a_full_copy(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    # An empty list serializes to one byte, too short to patch against (zstd needs eight);
    # a writer with no base held fetches the parent's value, as a Send fan-out's tasks
    # channel goes from empty to many packets.
    empty = await put_step(ours, config("t"), 1, [])

    await put_step(fresh_reader, empty, 2, step_value(2))

    assert (await stored_forms(db, "t"))[-1] == ("02", FULL_TYPE, None)


async def test_a_put_whose_base_was_deleted_meanwhile_stores_a_full_copy(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    first = await put_step(ours, config("t"), 1, step_value(1))
    # what a prune by another process does to the base this writer holds
    await execute(db, "DELETE FROM checkpoint_blobs WHERE version = '01'")

    second = await put_step(ours, first, 2, step_value(2))
    third = await put_step(ours, second, 3, step_value(3))

    assert await stored_forms(db, "t") == [
        ("02", FULL_TYPE, None),
        ("03", PATCH_TYPE, "02"),
    ]
    read = await fresh_reader.aget_tuple(third)
    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == step_value(3)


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
        last = await put_step(ours, last, step + 1, _large(3_000 + step))

    read = await fresh_reader.aget_tuple(last)

    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == _large(3_003)
    rows = await fetch(
        db,
        """SELECT b.version, b.type, p.base_version, octet_length(b.blob)
           FROM checkpoint_blobs b
           LEFT JOIN opc_blob_patch p USING (thread_id, checkpoint_ns, channel, version)
           WHERE b.thread_id = 't' ORDER BY b.version""",
    )
    assert [r[:3] for r in rows] == [
        ("01", FULL_TYPE, None),
        *[(f"{i:02}", PATCH_TYPE, "01") for i in range(2, 5)],
    ]
    assert rows[0][3] > 1024 * 1024
    assert all(size < 64 * 1024 for *_, size in rows[1:]), rows


# ── thresholds through Postgres (docs/architecture.md §4 step 2) ──────────────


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
    rows = await fetch(
        uri,
        """SELECT b.channel, b.version, b.type, p.base_version FROM checkpoint_blobs b
           LEFT JOIN opc_blob_patch p USING (thread_id, checkpoint_ns, channel, version)
           WHERE b.thread_id = %s""",
        (thread,),
    )
    return {(c, v): (t, b) for c, v, t, b in rows}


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
        ("at", "01"): (FULL_TYPE, None),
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
        (FULL_TYPE, None),
        (PATCH_TYPE, "01"),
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
        last = await put_step(ours, last, i, value)

    assert await stored_forms(db, "t") == [
        ("01", FULL_TYPE, None),
        ("02", PATCH_TYPE, "01"),
        ("03", FULL_TYPE, None),
        ("04", PATCH_TYPE, "03"),
    ]
    got = [
        t.checkpoint["channel_values"]["m"]
        async for t in fresh_reader.alist(config("t"))
    ]
    assert got == steps[::-1]


async def test_patches_repeat_no_more_bytes_than_their_base_takes(db: str) -> None:
    """Over a chat of many turns: each reads the thread, then saves four steps (ADR-0090)."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        last = config("t")
        for step in range(1, 97):
            if step % 4 == 1 and (read := await saver.aget_tuple(last)) is not None:
                last = read.config
            last = await put_step(saver, last, step, step_value(step))
        assert await all_read_back(saver, "t") == 96

    patches: dict[tuple[str, int], list[int]] = {}
    for base_version, base_size, size in await fetch(
        db,
        """SELECT p.base_version, octet_length(base.blob), octet_length(b.blob)
           FROM opc_blob_patch p
           JOIN checkpoint_blobs b USING (thread_id, checkpoint_ns, channel, version)
           JOIN checkpoint_blobs base
             ON (base.thread_id, base.checkpoint_ns, base.channel, base.version)
              = (p.thread_id, p.checkpoint_ns, p.channel, p.base_version)
           ORDER BY b.version""",
    ):
        patches.setdefault((base_version, base_size), []).append(size)
    assert sum(map(len, patches.values())) > 80
    for (_, base_size), sizes in patches.items():
        assert sum(size - sizes[0] for size in sizes) <= base_size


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
    assert {stored[c, "03"] for c in channels} == {(PATCH_TYPE, "01")}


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
        last = await put_step(ours, last, step, _unusual(step))

    got = [
        t.checkpoint["channel_values"]["m"]
        async for t in fresh_reader.alist(config("t"))
    ]

    assert [t for _, t, _ in await stored_forms(db, "t")] == [
        FULL_TYPE,
        PATCH_TYPE,
        PATCH_TYPE,
    ]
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
    assert set(await _channel_write_types(db, "t", TASKS)) == {FULL_TYPE}
    await rehydrate(db)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        assert await _graph_history(upstream, "t") == want

    assert sorted(want[0][0]["results"]) == sorted(
        f"{i[:8]}:{'yes' if i.startswith('ask') else 'auto'}" for i in items
    )


async def _channel_write_types(uri: str, thread: str, channel: str) -> list[str]:
    rows = await fetch(
        uri,
        "SELECT type FROM checkpoint_writes WHERE thread_id = %s AND channel = %s",
        (thread, channel),
    )
    return [t for (t,) in rows]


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
        last = await grow(saver, "t", 4)
        await saver.aput_writes(last, [("m", messages(10))], "task")
        bundle = await aexport_thread(saver, "t")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=serde
    ) as reader:
        want = [
            t.checkpoint["channel_values"]["m"] async for t in reader.alist(config("t"))
        ]
    stored = {t for _, t, _ in await stored_forms(db, "t")} | set(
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
    assert want == [step_value(i) for i in range(4, 0, -1)]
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
        await grow(saver, "t", 4)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as fresh:
        got = [
            t.checkpoint["channel_values"]["m"] async for t in fresh.alist(config("t"))
        ]
    stored = await stored_forms(db, "t")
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
    assert got == [step_value(i) for i in range(4, 0, -1)]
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
    steps = [[_Opaque(m.content) for m in step_value(i)] for i in range(1, 5)]  # pyright: ignore[reportArgumentType]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as saver:
        assert saver.serde.dumps_typed(steps[0])[0] == "pickle"
        last = config("t")
        for i, value in enumerate(steps, start=1):
            last = await put_step(saver, last, i, value)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as fresh:
        got = [
            t.checkpoint["channel_values"]["m"] async for t in fresh.alist(config("t"))
        ]

    assert await stored_forms(db, "t") == [
        ("01", "opc:zstd:pickle", None),
        *[(f"{i:02}", "opc:zstd-patch:pickle", "01") for i in range(2, 5)],
    ]
    assert got == steps[::-1]


async def test_warm_aget_tuple_recovers_from_stale_wire_skipped_base(db: str) -> None:
    """If BaseCache holds stale bytes for a wire-skipped base version, aget_tuple detects
    the zstd checksum mismatch, drops the stale entry, re-fetches full blobs, and returns
    the exact stored value."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        items = [f"turn-{i:04d}-payload-{i * 7919}" for i in range(250)]
        cp1 = empty_checkpoint()
        cp1["id"] = "0001"
        cp1["channel_values"] = {"m": items}
        cp1["channel_versions"] = {"m": "01"}
        c1 = await saver.aput(
            {"configurable": {"thread_id": "t-stale", "checkpoint_ns": ""}},
            cp1,
            {},
            {"m": "01"},
        )
        items2 = [*items, "turn-0250-appended"]
        cp2 = empty_checkpoint()
        cp2["id"] = "0002"
        cp2["channel_values"] = {"m": items2}
        cp2["channel_versions"] = {"m": "02"}
        c2 = await saver.aput(c1, cp2, {}, {"m": "02"})

        # Poison BaseCache with wrong bytes under the real base version "01".
        cached = saver._base_cache.get(("t-stale", "", "m"))
        assert cached is not None
        assert cached.version == "01"
        wrong_raw = b"wrong-base-bytes-" * 400
        saver._base_cache.put(
            ("t-stale", "", "m"),
            _patch.Base.from_raw("01", wrong_raw, cached.stored_len, cached.xid),
        )

        loaded = await saver.aget_tuple(c2)
        assert loaded is not None
        assert loaded.checkpoint["channel_values"]["m"] == items2
        # dropped, not only read around: a put that patches against the wrong bytes
        # stores a value no other saver can read
        kept = saver._base_cache.get(("t-stale", "", "m"))
        assert kept is None or kept.prefix.dict_content == cached.prefix.dict_content
