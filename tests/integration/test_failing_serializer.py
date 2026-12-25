"""A serializer that raises ``StopIteration``, as a cipher does that looks its key up with
``next(key for key in keys if ...)`` and has none. The saver runs it on another thread, and on
Python 3.11 no future carries that error back: the call must end all the same."""

from __future__ import annotations

import asyncio
import operator
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.ext import (
    aget_channel_history,
    aget_channel_values,
    aget_latest_channel_values,
    aget_latest_tuples,
    alist_interrupted_threads,
    alist_steps,
)

from ._lifecycle import config, put_values

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Sequence

pytestmark = pytest.mark.integration


class _Keyring:
    """A cipher that loses its only key when ``keys`` is emptied."""

    def __init__(self) -> None:
        self.keys = ["k1"]

    def encrypt(self, plaintext: bytes) -> tuple[str, bytes]:
        return next(iter(self.keys)), plaintext

    def decrypt(self, ciphername: str, ciphertext: bytes) -> bytes:
        next(key for key in self.keys if key == ciphername)
        return ciphertext


def _extend(state: list[str], writes: Sequence[list[str]]) -> list[str]:
    return [*state, *(item for w in writes for item in w)]


class _State(TypedDict):
    items: Annotated[list[str], operator.add]
    log: Annotated[list[str], DeltaChannel(_extend)]


def _ask(_state: _State) -> None:
    interrupt("go on?")


async def _all(items: AsyncIterator[object]) -> list[object]:
    return [item async for item in items]


_CALLS: dict[str, Callable[[AsyncOpenPostgresCheckpointer], Awaitable[object]]] = {
    "aput": lambda s: put_values(s, "t", "02", {"items": ["new"]}),
    "aput_writes": lambda s: s.aput_writes(config("t", "01"), [("log", ["w"])], "task"),
    "aget_tuple": lambda s: s.aget_tuple(config("t")),
    "alist": lambda s: _all(s.alist(config("t"))),
    "aget_delta_channel_history": lambda s: s.aget_delta_channel_history(
        config=config("t"), channels=["log"]
    ),
    "aget_latest_tuples": lambda s: aget_latest_tuples(s, ["t"]),
    "aget_channel_values": lambda s: aget_channel_values(s, config("t"), ["items"]),
    "aget_latest_channel_values": lambda s: aget_latest_channel_values(
        s, ["t"], ["items"]
    ),
    "aget_channel_history": lambda s: _all(
        aget_channel_history(s, config("t"), "items")
    ),
    "alist_steps": lambda s: _all(alist_steps(s, config("t"))),
    "alist_interrupted_threads": lambda s: _all(alist_interrupted_threads(s)),
}


@pytest.mark.parametrize("name", _CALLS)
async def test_a_call_whose_serializer_raises_stop_iteration_ends(
    db: str, name: str
) -> None:
    keyring = _Keyring()
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=EncryptedSerializer(keyring)
    ) as ours:
        graph: Any = StateGraph(_State)
        graph.add_node("ask", _ask)
        graph.add_edge(START, "ask")
        graph.add_edge("ask", END)
        app = graph.compile(checkpointer=ours)
        await app.ainvoke({"items": ["a"], "log": ["a"]}, config("t"))

        keyring.keys = []
        with pytest.raises(RuntimeError, match="raised StopIteration"):
            async with asyncio.timeout(10):  # a hang guard, not a latency claim
                await _CALLS[name](ours)
