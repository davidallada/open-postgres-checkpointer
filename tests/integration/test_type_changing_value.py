# pyright: reportPrivateUsage=false
"""A channel whose value changes type between steps across plain and DeltaChannel graphs.

The channel goes ``None`` -> list -> list -> str -> bytes -> dict -> list -> ``None``, one value
per turn of a real graph, on upstream 3.2.0 and on our saver, each with the channel plain and as a
``DeltaChannel``. Every turn's value must read back with its own type, at the head and by time
travel. Our saver patches the serde's bytes, so the bytes value is chosen to be the msgpack of
a list close to turn 2's: it is stored as a patch on a msgpack base, and must still read as
bytes. The final test verifies that a ``None`` write replays cleanly over an earlier snapshot seed.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

from ._lifecycle import config, messages
from .test_patch_storage import _stored

if TYPE_CHECKING:
    from collections.abc import Sequence

    from langgraph.checkpoint.base import BaseCheckpointSaver

pytestmark = pytest.mark.integration

# One value per turn. None, str, int, float and bool stay inline in the checkpoint and
# everything else (bytes too) is a blob, on both savers; ours compresses a blob of 256 B or
# more (MIN_COMPRESS_BYTES).
_VALUES: list[Any] = [
    None,
    messages(20),
    messages(21),  # ours: a patch on turn 1's list
    "text " * 200,
    JsonPlusSerializer().dumps_typed(messages(22))[1],  # ours: bytes on a msgpack base
    {"messages": messages(22)},
    messages(20),
    None,
]


def _latest(state: Any, writes: Sequence[Any]) -> Any:
    return writes[-1]


class _Plain(TypedDict):
    step: int
    x: Any


class _Delta(TypedDict):
    step: int
    # every second update snapshots: a read seeds on a value of another type, or on none
    x: Annotated[list[Any], DeltaChannel(_latest, snapshot_frequency=2)]


async def _set(state: dict[str, Any]) -> dict[str, Any]:
    return {"x": _VALUES[state["step"]]}


def _graph(schema: type[Any]) -> Any:
    g: Any = StateGraph(schema)
    g.add_node("set", _set)
    g.add_edge(START, "set")
    g.add_edge("set", END)
    return g


def _typed(value: object) -> tuple[type[object], object]:
    return type(value), value


_EXPECTED = [_typed(v) for v in _VALUES]


@pytest.mark.parametrize("schema", [_Plain, _Delta], ids=["plain", "delta"])
async def test_a_value_that_changes_type_reads_back_with_its_type(
    upstream_or_ours: BaseCheckpointSaver[Any], schema: type[Any]
) -> None:
    app = _graph(schema).compile(checkpointer=upstream_or_ours)
    thread = "t"
    at_head: list[tuple[type[object], object]] = []
    ends: list[str] = []
    for step in range(len(_VALUES)):
        await app.ainvoke({"step": step}, config(thread))
        state = await app.aget_state(config(thread))
        at_head.append(_typed(state.values["x"]))
        ends.append(state.config["configurable"]["checkpoint_id"])

    travelled = [
        _typed((await app.aget_state(config(thread, cid))).values["x"]) for cid in ends
    ]

    assert at_head == _EXPECTED
    assert travelled == _EXPECTED


async def test_ours_stores_the_bytes_value_as_a_patch_on_a_msgpack_base(
    fresh_db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        app = _graph(_Plain).compile(checkpointer=saver)
        for step in range(len(_VALUES)):
            await app.ainvoke({"step": step}, config("t"))
    rows = await _stored(fresh_db, "t")
    types = {version: typ for version, typ, _ in rows}

    patched_on = {(typ, types[base]) for _, typ, base in rows if base is not None}

    assert ("opc:zstd-patch:bytes", "opc:zstd:msgpack") in patched_on


async def test_a_none_a_plain_graph_left_reads_back_through_a_delta_channel(
    upstream_or_ours: BaseCheckpointSaver[Any],
) -> None:
    """A stored ``None`` does not end the history walk, so the walk seeds on the list
    before it. The ``None`` write is replayed on that seed, so the value is right."""
    plain = _graph(_Plain).compile(checkpointer=upstream_or_ours)
    delta = _graph(_Delta).compile(checkpointer=upstream_or_ours)
    await plain.ainvoke({"step": 1}, config("t"))  # a list
    await plain.aupdate_state(config("t"), {"x": None})
    await delta.aupdate_state(config("t"), {"step": 0})  # x is now rebuilt from history

    state = await delta.aget_state(config("t"))

    assert _typed(state.values["x"]) == _typed(None)
