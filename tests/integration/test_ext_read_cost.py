# pyright: reportPrivateUsage=false
"""What the ``ext`` reads ask the database for: a limited channel history fetches only what
its newest changes need, and a read does not transfer a base the saver already holds."""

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
    limits = range(1, len(whole) + 2)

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
    sent.clear()

    await _history(app, "every_3", limit=1)

    assert 1 < len(needed) < len(newest_first)
    assert {r["checkpoint_id"] for r in sent if r["kind"] == "c"} == set(needed)
    assert len([r for r in sent if r["kind"] == "b"]) == 1
    # the target's own pending writes come after it, so they are no part of its value
    assert {r["checkpoint_id"] for r in sent if r["kind"] == "w"} <= set(needed[1:])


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
