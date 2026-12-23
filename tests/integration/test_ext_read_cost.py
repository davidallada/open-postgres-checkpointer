# pyright: reportPrivateUsage=false
"""What the ``ext`` reads ask the database for: a limited channel history fetches only what
its newest changes need, page by page, and a read does not transfer a base the saver
already holds."""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.graph import END, START, StateGraph

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.ext import (
    ChannelVersion,
    aget_channel_history,
    aget_channel_values,
    aget_latest_channel_values,
)

from ._lifecycle import config, grow, put_step, run_value, step_value

if TYPE_CHECKING:
    from collections.abc import Sequence

    from langchain_core.runnables import RunnableConfig
    from psycopg.rows import DictRow

pytestmark = pytest.mark.integration


def _extend(state: list[str], writes: Sequence[list[str]]) -> list[str]:
    return [*state, *(line for write in writes for line in write)]


class _Mixed(TypedDict):
    every_3: Annotated[list[str], DeltaChannel(_extend, list, snapshot_frequency=3)]
    every_1: Annotated[list[str], DeltaChannel(_extend, list, snapshot_frequency=1)]
    notes: list[str]
    turn: int


def _mixed_step(state: dict[str, Any]) -> dict[str, Any]:
    turn = state.get("turn", 0) + 1
    # past the patch floor from the start, so each later step's value patches
    notes = state.get("notes") or [" ".join(f"w{i}" for i in range(600))]
    line = [f"line-{turn}"]
    return {
        "every_3": line,
        "every_1": line,
        "notes": [*notes, f"note-{turn}"],
        "turn": turn,
    }


def _mixed_app(saver: AsyncOpenPostgresCheckpointer) -> Any:
    """A graph with one channel of each stored kind: ``DeltaChannel``s that snapshot every
    third write and every write, a large list (patched when patching is on) and an inline int."""
    g: Any = StateGraph(_Mixed)
    g.add_node("step", _mixed_step)
    g.add_edge(START, "step")
    g.add_edge("step", END)
    return g.compile(checkpointer=saver)


async def _history(
    app: Any,
    channel: str,
    *,
    checkpoint_id: str | None = None,
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> list[ChannelVersion]:
    """``channel``'s history on thread ``t`` of ``app``, replayed through its own spec."""
    spec: Any = app.channels[channel]
    return [
        e
        async for e in aget_channel_history(
            app.checkpointer,
            config("t", checkpoint_id),
            channel,
            # a plain channel needs no spec, and none is what a caller passes for it
            channel_spec=spec if channel.startswith("every") else None,
            before=before,
            limit=limit,
        )
    ]


@pytest.fixture
def sent(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> list[DictRow]:
    """Every row the database sends ``ours`` through ``_fetch`` from here on."""
    real = ours._fetch
    rows: list[DictRow] = []

    async def record(query: Any, params: Any) -> list[DictRow]:
        got = await real(query, params)
        rows.extend(got)
        return got

    monkeypatch.setattr(ours, "_fetch", record)
    return rows


# ── aget_channel_history(limit=N) ───────────────────────────────────────────────────────


@pytest.mark.parametrize("channel", ["every_3", "every_1", "notes", "turn"])
@pytest.mark.parametrize("skip", [0, 5], ids=["latest", "mid-thread"])
async def test_a_limited_history_is_the_newest_part_of_the_whole_one(
    saver: AsyncOpenPostgresCheckpointer, channel: str, skip: int
) -> None:
    app = _mixed_app(saver)
    for _ in range(8):
        await app.ainvoke({}, config("t"))
    ids = [t.checkpoint["id"] async for t in saver.alist(config("t"))]
    whole = await _history(app, channel, checkpoint_id=ids[skip])
    limits = [*range(1, len(whole) + 2), 10**30]

    got = {
        n: await _history(app, channel, checkpoint_id=ids[skip], limit=n)
        for n in limits
    }

    assert len(whole) >= 6
    assert got == {n: whole[:n] for n in limits}


async def test_a_limited_plain_history_fetches_only_the_values_it_returns(
    ours: AsyncOpenPostgresCheckpointer, sent: list[DictRow]
) -> None:
    await grow(ours, "t", 6)  # version 01 is the base of every later patch
    sent.clear()

    got = [e async for e in aget_channel_history(ours, config("t"), "m", limit=2)]

    assert [e.value for e in got] == [step_value(6), step_value(5)]
    assert sorted((r["kind"], r["version"]) for r in sent) == [
        ("b", "01"),
        ("b", "05"),
        ("b", "06"),
        ("c", "05"),
        ("c", "06"),
    ]


async def test_a_limited_delta_history_fetches_back_to_the_nearest_snapshot_only(
    ours: AsyncOpenPostgresCheckpointer, sent: list[DictRow]
) -> None:
    app = _mixed_app(ours)
    for _ in range(7):
        await app.ainvoke({}, config("t"))
    newest_first = [t async for t in ours.alist(config("t"))]
    has_snapshot = ["every_3" in t.checkpoint["channel_values"] for t in newest_first]
    needed = [t.checkpoint["id"] for t in newest_first[: has_snapshot.index(True) + 1]]
    # a step under way: its write comes after the newest value, so it is no part of it
    await ours.aput_writes(newest_first[0].config, [("every_3", ["pending"])], "task")
    sent.clear()

    (newest,) = await _history(app, "every_3", limit=1)

    assert newest.value == [f"line-{turn}" for turn in range(1, 8)]
    assert 1 < len(needed) < len(newest_first)
    assert {r["checkpoint_id"] for r in sent if r["kind"] == "c"} == set(needed)
    assert len([r for r in sent if r["kind"] == "b"]) == 1
    written = {r["checkpoint_id"] for r in sent if r["kind"] == "w"}
    assert written
    assert written <= set(needed[1:])


# ── aget_channel_history(before=...) ────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "channel",
    # the last two are cleared once a step has read them: a change with no value
    ["every_3", "every_1", "notes", "turn", "__start__", "branch:to:step"],
)
@pytest.mark.parametrize("page_size", [1, 3])
async def test_pages_of_a_history_join_into_the_whole_one(
    saver: AsyncOpenPostgresCheckpointer, channel: str, page_size: int
) -> None:
    app = _mixed_app(saver)
    for _ in range(5):
        await app.ainvoke({}, config("t"))
    whole = await _history(app, channel)

    pages = [await _history(app, channel, limit=page_size)]
    # no more pages than entries, so a page that repeats itself fails instead of hanging
    while len(pages[-1]) == page_size and len(pages) <= len(whole):
        last = pages[-1][-1].config
        pages.append(await _history(app, channel, before=last, limit=page_size))

    assert len(whole) >= 5
    assert [e for page in pages for e in page] == whole


@pytest.mark.parametrize("channel", ["every_3", "every_1", "notes", "turn"])
async def test_history_before_any_checkpoint_is_the_older_part_of_the_whole_one(
    saver: AsyncOpenPostgresCheckpointer, channel: str
) -> None:
    """``before`` need not name an entry, or a checkpoint of the thread."""
    app = _mixed_app(saver)
    for _ in range(4):
        await app.ainvoke({}, config("t"))
    whole = await _history(app, channel)
    ids = [t.checkpoint["id"] async for t in saver.alist(config("t"))]

    for before in ["g", *ids, "0"]:
        got = await _history(app, channel, before=config("t", before))
        assert got == [
            e
            for e in whole
            if e.config.get("configurable", {})["checkpoint_id"] < before
        ], before


async def test_a_run_going_on_between_two_pages_moves_no_entry(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _mixed_app(ours)
    for _ in range(4):
        await app.ainvoke({}, config("t"))
    whole = await _history(app, "every_3")
    first = await _history(app, "every_3", limit=2)

    await app.ainvoke({}, config("t"))

    rest = await _history(app, "every_3", before=first[-1].config)
    assert first + rest == whole


async def test_a_run_from_an_older_checkpoint_between_two_pages_loses_no_entry(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """A run may also go on from an older checkpoint, which makes a new branch the latest
    one; the next page still goes on from the last entry."""
    app = _mixed_app(ours)
    for _ in range(5):
        await app.ainvoke({}, config("t"))
    whole = await _history(app, "notes")
    first = await _history(app, "notes", limit=2)

    await app.ainvoke({}, whole[-1].config)

    rest = await _history(app, "notes", before=first[-1].config)
    assert [e.version for e in first + rest] == [e.version for e in whole]


async def test_history_before_a_config_with_no_checkpoint_id_is_empty_as_alists_is(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _mixed_app(ours)
    await app.ainvoke({}, config("t"))

    assert [t async for t in ours.alist(config("t"), before=config("t"))] == []
    assert await _history(app, "notes", before=config("t")) == []


async def test_a_later_page_fetches_only_the_values_it_returns(
    ours: AsyncOpenPostgresCheckpointer, sent: list[DictRow]
) -> None:
    await grow(ours, "t", 6)
    sent.clear()

    got = [
        e
        async for e in aget_channel_history(
            ours, config("t"), "m", before=config("t", "c05"), limit=1
        )
    ]

    assert [e.value for e in got] == [step_value(4)]
    assert sorted((r["kind"], r["version"]) for r in sent) == [
        ("b", "01"),
        ("b", "04"),
        ("c", "04"),
    ]


# ── bases the saver holds ───────────────────────────────────────────────────────────────


async def test_channel_values_do_not_transfer_a_base_the_saver_holds(
    ours: AsyncOpenPostgresCheckpointer, sent: list[DictRow]
) -> None:
    last = await grow(ours, "t", 3)  # a patch on version 01, which the saver holds
    sent.clear()

    got = await aget_channel_values(ours, last, ["m"])

    assert got == {"m": step_value(3)}
    assert {r["version"]: r["blob"] is None for r in sent if r["kind"] == "b"} == {
        "01": True,
        "03": False,
    }


async def test_latest_channel_values_skip_the_held_base_of_its_own_thread_only(
    db: str, ours: AsyncOpenPostgresCheckpointer, sent: list[DictRow]
) -> None:
    """Threads can share version strings, so a base is held for one thread alone."""
    await grow(ours, "held", 3)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        last = config("cold")
        for step in range(1, 4):
            last = await put_step(other, last, step, run_value("x", step))
    sent.clear()

    got = await aget_latest_channel_values(ours, ["held", "cold"], ["m"])

    assert got == {"held": {"m": step_value(3)}, "cold": {"m": run_value("x", 3)}}
    assert {
        (r["thread_id"], r["version"]): r["blob"] is None
        for r in sent
        if r["kind"] == "b"
    } == {
        ("held", "01"): True,
        ("held", "03"): False,
        ("cold", "01"): False,
        ("cold", "03"): False,
    }


async def test_channel_history_does_not_transfer_a_base_the_saver_holds(
    ours: AsyncOpenPostgresCheckpointer, sent: list[DictRow]
) -> None:
    await grow(ours, "t", 4)
    sent.clear()

    got = [e async for e in aget_channel_history(ours, config("t"), "m", limit=2)]

    assert [e.value for e in got] == [step_value(4), step_value(3)]
    assert {r["version"]: r["blob"] is None for r in sent if r["kind"] == "b"} == {
        "01": True,
        "03": False,
        "04": False,
    }


async def test_channel_history_transfers_a_held_base_that_is_itself_in_the_history(
    ours: AsyncOpenPostgresCheckpointer, sent: list[DictRow]
) -> None:
    """A value has no checksum against the cache, as a patch has, so it is always read."""
    await grow(ours, "t", 3)
    sent.clear()

    got = [e async for e in aget_channel_history(ours, config("t"), "m")]

    assert [e.value for e in got] == [step_value(i) for i in (3, 2, 1)]
    assert all(r["blob"] is not None for r in sent if r["kind"] == "b")


async def test_ext_reads_leave_the_base_cache_and_its_counters_alone(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    for thread in ("t", "newer"):
        await grow(ours, thread, 3)
    before = (list(ours._base_cache._bases.items()), ours.stats())

    await aget_channel_values(ours, config("t"), ["m"])
    await aget_latest_channel_values(ours, ["t"], ["m"])
    _ = [e async for e in aget_channel_history(ours, config("t"), "m", limit=1)]

    assert (list(ours._base_cache._bases.items()), ours.stats()) == before


async def _recreate_with_coinciding_versions(db: str) -> None:
    """Another saver deletes thread ``t`` and writes other values under the same versions."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        await other.adelete_thread("t")
        last = config("t")
        for step in range(1, 4):
            last = await put_step(other, last, step, run_value("x", step))


async def test_channel_values_read_the_database_when_the_held_base_is_stale(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 3)
    await _recreate_with_coinciding_versions(db)

    assert await aget_channel_values(ours, config("t"), ["m"]) == {
        "m": run_value("x", 3)
    }


async def test_latest_channel_values_read_the_database_when_a_held_base_is_stale(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    for thread in ("t", "fresh"):
        await grow(ours, thread, 3)
    await _recreate_with_coinciding_versions(db)

    assert await aget_latest_channel_values(ours, ["t", "fresh"], ["m"]) == {
        "t": {"m": run_value("x", 3)},
        "fresh": {"m": step_value(3)},
    }


async def test_channel_history_reads_the_database_when_the_held_base_is_stale(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 3)
    await _recreate_with_coinciding_versions(db)

    got = [e async for e in aget_channel_history(ours, config("t"), "m", limit=2)]

    assert [e.value for e in got] == [run_value("x", 3), run_value("x", 2)]
