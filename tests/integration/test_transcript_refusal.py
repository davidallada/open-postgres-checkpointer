"""A graph with a `TranscriptChannel` is refused at its first put, whatever the serde.

Needs langgraph 1.3.3 and langgraph-checkpoint 4.4.0; skipped on older ones, which have no
such channel. ``tests/test_transcript_refusal.py`` covers the refusal on every version.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langchain_core.messages import AIMessage, AnyMessage, HumanMessage
from langgraph.graph import END, START, StateGraph, add_messages
from psycopg import AsyncConnection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
)

from ..test_transcript_refusal import PickleSerde

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration

# ImportError: a langgraph that has the module fails to import it beside an older
# langgraph-checkpoint, which lacks the types it needs
transcript: Any = pytest.importorskip(
    "langgraph.channels.transcript", exc_type=ImportError
)


class _Plain(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


class _Transcribed(TypedDict):
    messages: Annotated[list[AnyMessage], transcript.TranscriptChannel]


def _graph(schema: type[Any]) -> Any:
    def reply(state: dict[str, Any]) -> dict[str, Any]:
        return {"messages": [AIMessage(content=f"reply-{len(state['messages'])}")]}

    g: Any = StateGraph(schema)
    g.add_node("model", reply)
    g.add_edge(START, "model")
    g.add_edge("model", END)
    return g


def _turn(text: str) -> dict[str, Any]:
    return {"messages": [HumanMessage(content=text)]}


async def _message_blobs(db: str) -> int:
    async with await AsyncConnection.connect(db) as conn:
        cur = await conn.execute(
            "SELECT count(*) FROM checkpoint_blobs WHERE channel = 'messages'"
        )
        row = await cur.fetchone()
        assert row is not None
        return row[0]


@pytest.mark.parametrize("serde", [None, PickleSerde()], ids=["default", "pickle"])
async def test_a_new_thread_is_refused_and_stores_no_message_value(
    db: str, serde: Any
) -> None:
    """With the pickle serde the first turn used to succeed, and every read after it failed."""
    config: RunnableConfig = {"configurable": {"thread_id": "t"}}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as saver:
        app = _graph(_Transcribed).compile(checkpointer=saver)
        with pytest.raises(CheckpointerError, match="is a TranscriptChannel"):
            await app.ainvoke(_turn("hi"), config, durability="sync")
        await app.aget_state(config)  # the thread still reads
    with OpenPostgresCheckpointer.from_conn_string(db, serde=serde) as sync_saver:
        app = _graph(_Transcribed).compile(checkpointer=sync_saver)
        with pytest.raises(CheckpointerError, match="is a TranscriptChannel"):
            await asyncio.to_thread(app.invoke, _turn("hi"), config, durability="sync")
    assert await _message_blobs(db) == 0


async def test_a_thread_that_holds_a_plain_list_goes_on(db: str) -> None:
    """Upstream's channel keeps such a thread a plain list, so there is nothing to refuse."""
    config: RunnableConfig = {"configurable": {"thread_id": "t"}}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await _graph(_Plain).compile(checkpointer=saver).ainvoke(_turn("one"), config)
        app = _graph(_Transcribed).compile(checkpointer=saver)
        await app.ainvoke(_turn("two"), config)
        state = await app.aget_state(config)
    contents = [m.content for m in state.values["messages"]]
    assert contents == ["one", "reply-1", "two", "reply-3"]
