"""Text with a NUL character and floats that are not finite, as plain channel values
(ADR-0086).

A checkpoint's text and numbers are stored inside its JSON, which in Postgres can hold
neither. The saver stores these as it stores a list: in ``checkpoint_blobs``.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    PatchConfig,
)
from open_postgres_checkpointer.calibrate import calibrate
from open_postgres_checkpointer.compact import compact
from open_postgres_checkpointer.ext import (
    aexport_thread_stream,
    afork_thread,
    aget_channel_history,
    aget_channel_values,
    aget_latest_tuples,
    aimport_thread_stream,
    arewind_thread,
    athread_digest,
    averify,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    META,
    blob_rows,
    config,
    fetch,
    new_checkpoint,
    newest_root_id,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from langgraph.checkpoint.base import BaseCheckpointSaver, Checkpoint

pytestmark = pytest.mark.integration

# over 256 bytes, so stored compressed, and the second as a patch on the first
_LONG = "a line of a tool's output\0" * 40
_REFUSED: dict[str, Any] = {
    "nul": "a\0b",
    "long-nul": _LONG,
    "nan": math.nan,
    "inf": math.inf,
    "minus-inf": -math.inf,
}
_EVERY_REFUSED = pytest.mark.parametrize(
    "value", list(_REFUSED.values()), ids=list(_REFUSED)
)

# One value per turn: a NUL comes, goes and comes back, and so does a NaN.
_TURNS: list[Any] = [_LONG, "clean", _LONG + "x\0", math.nan, 1.5, "\0", "clean", _LONG]


def _latest(state: Any, writes: Sequence[Any]) -> Any:
    return writes[-1] if writes else state


class _Plain(TypedDict):
    turn: int
    x: Any


class _Delta(TypedDict):
    turn: int
    x: Annotated[list[Any], DeltaChannel(_latest, snapshot_frequency=2)]


_SCHEMAS = pytest.mark.parametrize("schema", [_Plain, _Delta], ids=["plain", "delta"])


def _set_turns_value(state: dict[str, Any]) -> dict[str, Any]:
    return {"x": _TURNS[state["turn"]]}


def _nothing(_state: dict[str, Any]) -> dict[str, Any]:
    return {}


def _turns_graph(schema: type[Any]) -> Any:
    """Each turn sets ``x`` to that turn's value, then takes a step that leaves it alone."""
    g: Any = StateGraph(schema)
    g.add_node("set", _set_turns_value)
    g.add_node("rest", _nothing)
    g.add_edge(START, "set")
    g.add_edge("set", "rest")
    g.add_edge("rest", END)
    return g


async def _run_turns(
    saver: BaseCheckpointSaver[Any], schema: type[Any] = _Plain, thread: str = "t"
) -> list[str]:
    """Run every turn; the checkpoint each ended at."""
    app = _turns_graph(schema).compile(checkpointer=saver)
    ends: list[str] = []
    for turn in range(len(_TURNS)):
        await app.ainvoke({"turn": turn}, config(thread))
        state = await app.aget_state(config(thread))
        ends.append(state.config["configurable"]["checkpoint_id"])
    return ends


async def _values_at(
    saver: BaseCheckpointSaver[Any],
    ends: Sequence[str],
    schema: type[Any] = _Plain,
    thread: str = "t",
) -> list[str]:
    """``x`` at each of ``ends``. As text, since NaN is not equal to itself."""
    app = _turns_graph(schema).compile(checkpointer=saver)
    states = [await app.aget_state(config(thread, end)) for end in ends]
    return [repr(s.values["x"]) for s in states]


_EXPECTED = [repr(v) for v in _TURNS]


# ── a run ─────────────────────────────────────────────────────────────────────


def _asking_graph(value: Any) -> Any:
    def answer(_state: _Plain) -> dict[str, Any]:
        return {"x": value}

    def ask(_state: _Plain) -> dict[str, Any]:
        return {"turn": interrupt("go on?")}

    g: Any = StateGraph(_Plain)
    g.add_node("set", answer)
    g.add_node("ask", ask)
    g.add_edge(START, "set")
    g.add_edge("set", "ask")
    g.add_edge("ask", END)
    return g


@_EVERY_REFUSED
async def test_a_run_that_returns_it_stops_at_an_interrupt_and_goes_on(
    saver: AsyncOpenPostgresCheckpointer, value: Any
) -> None:
    app = _asking_graph(value).compile(checkpointer=saver)
    await app.ainvoke({"turn": 0}, config("t"))

    resumed = await app.ainvoke(Command(resume=1), config("t"))

    assert repr(resumed) == repr({"turn": 1, "x": value})


@_EVERY_REFUSED
async def test_a_sync_run_that_returns_it_stops_at_an_interrupt_and_goes_on(
    db: str, value: Any
) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _asking_graph(value).compile(checkpointer=saver)
        app.invoke({"turn": 0}, config("t"))

        resumed = app.invoke(Command(resume=1), config("t"))

    assert repr(resumed) == repr({"turn": 1, "x": value})


@_SCHEMAS
async def test_a_channel_that_goes_in_and_out_of_it_reads_back_at_every_turn(
    db: str, saver: AsyncOpenPostgresCheckpointer, schema: type[Any]
) -> None:
    ends = await _run_turns(saver, schema)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as fresh:
        assert await _values_at(fresh, ends, schema) == _EXPECTED


async def test_a_plain_channel_that_held_it_goes_on_as_a_delta_channel(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """The DeltaChannel starts from the stored value, wherever that is."""
    plain = _turns_graph(_Plain).compile(checkpointer=ours)
    delta = _turns_graph(_Delta).compile(checkpointer=ours)
    await plain.aupdate_state(config("t"), {"turn": 0, "x": "a\0b"}, as_node="set")
    await delta.aupdate_state(config("t"), {"turn": 1}, as_node="set")

    state = await delta.aget_state(config("t"))

    assert state.values["x"] == "a\0b"


# ── the rows ──────────────────────────────────────────────────────────────────

# What a checkpoint keeps in its JSON, and one list.
_INLINE: dict[str, Any] = {
    "none": None,
    "true": True,
    "false": False,
    "int": 7,
    "big-int": 2**200,
    "float": -0.0,
    "big-float": 1.7976931348623157e308,
    "empty": "",
    "text": "word " * 200,
    "escaped": r"a\u0000b",  # the six characters, no NUL
    "control": "\x01\x1f\x7f\n",
    "unicode": "é \u4e2d \U0001f600 \uffff",
}


def _checkpoint(values: dict[str, Any]) -> Checkpoint:
    return new_checkpoint("c01", values, dict.fromkeys(values, "1"))


async def _put(
    saver: BaseCheckpointSaver[Any], thread: str, checkpoint: Checkpoint
) -> None:
    await saver.aput(config(thread), checkpoint, META, checkpoint["channel_versions"])


async def _rows(db: str, thread: str) -> tuple[list[Any], list[Any]]:
    """The thread's checkpoint and value rows, all columns but its ID."""
    checkpoints = await fetch(
        db,
        """SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id, type,
                  checkpoint::text, metadata::text
           FROM checkpoints WHERE thread_id = %s""",
        (thread,),
    )
    blobs = await fetch(
        db,
        """SELECT checkpoint_ns, channel, version, type, blob
           FROM checkpoint_blobs WHERE thread_id = %s ORDER BY channel""",
        (thread,),
    )
    return checkpoints, blobs


async def test_every_other_value_is_stored_in_the_rows_upstream_writes(
    db: str, ours_full: AsyncOpenPostgresCheckpointer
) -> None:
    checkpoint = _checkpoint({**_INLINE, "list": ["a\0b", math.nan]})
    await _put(ours_full, "ours", checkpoint)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await _put(upstream, "upstream", checkpoint)

    checkpoints, blobs = await _rows(db, "ours")

    assert (checkpoints, blobs) == await _rows(db, "upstream")
    assert [channel for _, channel, *_ in blobs] == ["list"]


async def test_only_the_refused_values_leave_the_checkpoints_json(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "with", _checkpoint({**_INLINE, **_REFUSED}))
    await _put(ours, "without", _checkpoint(_INLINE))

    rows = await fetch(
        db,
        """SELECT (checkpoint -> 'channel_values')::text FROM checkpoints
           ORDER BY thread_id""",
    )

    assert rows[0] == rows[1]
    stored = {channel for _, channel, *_ in await blob_rows(db, "with")}
    assert stored == set(_REFUSED)


async def test_an_unchanged_value_is_stored_once(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    app = _turns_graph(_Plain).compile(checkpointer=ours)

    await app.ainvoke({"turn": 0}, config("t"))  # sets it, then takes one more step

    assert [channel for _, channel, *_ in await blob_rows(db, "t")].count("x") == 1


# ── upstream ──────────────────────────────────────────────────────────────────


async def _as_upstream_reads_it(db: str) -> list[str]:
    """``x`` in every checkpoint upstream lists that has one, oldest first."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        listed = [t async for t in upstream.alist(config("t"))]
    values = [t.checkpoint["channel_values"] for t in reversed(listed)]
    return [repr(v["x"]) for v in values if "x" in v]


# Each turn's value is in the checkpoint after the step that set it and in the one after the
# step that did not; the next turn's input checkpoint has it too.
_LISTED = [r for v in _EXPECTED for r in (v, v, v, v)][:-2]


async def test_upstream_reads_what_a_full_copies_saver_stored(
    db: str, ours_full: AsyncOpenPostgresCheckpointer
) -> None:
    await _run_turns(ours_full)

    assert await _as_upstream_reads_it(db) == _LISTED


async def test_upstream_reads_it_after_rehydrate(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _run_turns(ours)

    await rehydrate(db)

    assert await _as_upstream_reads_it(db) == _LISTED


# ── reads and copies ──────────────────────────────────────────────────────────


async def test_every_read_returns_it(ours: AsyncOpenPostgresCheckpointer) -> None:
    ends = await _run_turns(ours)
    head = config("t", ends[0])

    channels = await aget_channel_values(ours, head, ["x"])
    history = [
        repr(entry.value)
        async for entry in aget_channel_history(ours, config("t"), "x")
    ]
    listed = [t async for t in ours.alist(config("t"))]
    latest = await aget_latest_tuples(ours, ["t"])

    assert channels == {"x": _LONG}
    assert history == _EXPECTED[::-1]
    assert listed[0].checkpoint["channel_values"]["x"] == _LONG
    assert latest["t"].checkpoint["channel_values"]["x"] == _LONG


async def _copy(saver: AsyncOpenPostgresCheckpointer, _db: str, _end: str) -> str:
    await saver.acopy_thread("t", "copy")
    return "copy"


async def _fork(saver: AsyncOpenPostgresCheckpointer, _db: str, end: str) -> str:
    await afork_thread(saver, "t", "fork", checkpoint_id=end)
    return "fork"


async def _export_and_import(
    saver: AsyncOpenPostgresCheckpointer, _db: str, _end: str
) -> str:
    bundle = [chunk async for chunk in aexport_thread_stream(saver, "t")]
    return await aimport_thread_stream(saver, bundle, target_thread_id="imported")


async def _rewind(saver: AsyncOpenPostgresCheckpointer, _db: str, end: str) -> str:
    await arewind_thread(saver, config("t", end))
    return "t"


async def _compact(_saver: AsyncOpenPostgresCheckpointer, db: str, _end: str) -> str:
    await compact(db, patch_config=PatchConfig(min_compress_bytes=1))
    return "t"


@pytest.mark.parametrize(
    "operation", [_copy, _fork, _export_and_import, _rewind, _compact]
)
async def test_it_reads_back_at_every_turn_after(
    db: str,
    saver: AsyncOpenPostgresCheckpointer,
    operation: Callable[[AsyncOpenPostgresCheckpointer, str, str], Awaitable[str]],
) -> None:
    ends = (await _run_turns(saver))[:-1]

    thread = await operation(saver, db, ends[-1])

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as fresh:
        assert await _values_at(fresh, ends, thread=thread) == _EXPECTED[:-1]
        assert (await averify(fresh, thread_ids=[thread])).problems == ()


async def test_a_prune_keeps_the_value_the_newest_checkpoint_reads(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _run_turns(ours)

    await ours.aprune(["t"])

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as fresh:
        kept = await _values_at(fresh, [await newest_root_id(db, "t")])
    assert kept == _EXPECTED[-1:]


async def test_a_digest_covers_it_and_does_not_change_with_its_form(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _run_turns(ours)
    before = await athread_digest(ours, "t")

    await rehydrate(db)

    assert await athread_digest(ours, "t") == before


async def test_calibrate_reads_a_database_that_holds_it(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _run_turns(ours)

    report = await calibrate(db)

    assert report.corpus.blobs_sampled == len(await blob_rows(db, "t"))
