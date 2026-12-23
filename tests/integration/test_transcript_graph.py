"""Real graphs with a ``TranscriptChannel`` on this saver (ADR-0067).

Needs langgraph 1.3.3 with langgraph-checkpoint 4.4.0, and is skipped without them.
``test_transcripts.py`` covers the saver's side on every version.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langchain_core.messages import (
    AIMessage,
    AnyMessage,
    HumanMessage,
    RemoveMessage,
)
from langgraph.graph import END, START, StateGraph, add_messages
from langgraph.graph.message import REMOVE_ALL_MESSAGES

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    ext,
)

from ._lifecycle import fetch

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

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


def _reply(state: dict[str, Any]) -> dict[str, Any]:
    n = len(state["messages"])
    return {"messages": [AIMessage(content=f"reply-{n}", id=f"ai-{n}")]}


def _graph(schema: type[Any], *, nested: bool = False) -> Any:
    g: Any = StateGraph(schema)
    if nested:
        g.add_node("model", _graph(schema).compile(checkpointer=True))
    else:
        g.add_node("model", _reply)
    g.add_edge(START, "model")
    g.add_edge("model", END)
    return g


def _turn(*messages: Any) -> dict[str, Any]:
    return {"messages": list(messages)}


class _Async:
    """One graph on the async saver, or, in `_Sync`, on the sync one."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def run(self, state: Any, config: RunnableConfig, durability: str) -> Any:
        return await self.app.ainvoke(state, config, durability=durability)

    async def update(self, config: RunnableConfig, values: Any) -> RunnableConfig:
        return await self.app.aupdate_state(config, values, as_node="model")

    async def history(self, config: RunnableConfig) -> list[Any]:
        return [s async for s in self.app.aget_state_history(config)]

    async def rewind(self, config: RunnableConfig) -> None:
        await ext.arewind_thread(self.app.checkpointer, config)


class _Sync(_Async):
    async def run(self, state: Any, config: RunnableConfig, durability: str) -> Any:
        return await asyncio.to_thread(
            self.app.invoke, state, config, durability=durability
        )

    async def update(self, config: RunnableConfig, values: Any) -> RunnableConfig:
        return await asyncio.to_thread(
            self.app.update_state, config, values, as_node="model"
        )

    async def history(self, config: RunnableConfig) -> list[Any]:
        return await asyncio.to_thread(lambda: list(self.app.get_state_history(config)))

    async def rewind(self, config: RunnableConfig) -> None:
        await asyncio.to_thread(ext.rewind_thread, self.app.checkpointer, config)


@pytest.fixture(params=["async", "sync"])
async def compiled(db: str, request: Any) -> AsyncIterator[Any]:
    """Compiles a graph on our async saver, then on our sync one."""
    if request.param == "async":
        async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:

            def on_async(graph: Any) -> _Async:
                return _Async(graph.compile(checkpointer=saver))

            yield on_async
    else:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:

            def on_sync(graph: Any) -> _Async:
                return _Sync(graph.compile(checkpointer=saver))

            yield on_sync


def _contents(snapshot: Any) -> list[tuple[str, str]]:
    return [(m.id, m.content) for m in snapshot.values.get("messages", [])]


async def _script(app: Any, thread: str, durability: str) -> list[Any]:
    """Appends, an edit, a delete, a run from an old checkpoint, a cleared list."""
    config: RunnableConfig = {"configurable": {"thread_id": thread}}
    for i in range(3):
        await app.run(_turn(HumanMessage(f"ask-{i}", id=f"h-{i}")), config, durability)
    await app.update(config, _turn(HumanMessage("ask-1, edited", id="h-1")))
    await app.run(_turn(HumanMessage("ask-3", id="h-3")), config, durability)
    await app.update(config, _turn(RemoveMessage(id="h-0")))
    await app.run(_turn(HumanMessage("ask-4", id="h-4")), config, durability)
    old = (await app.history(config))[-1 if durability == "exit" else -4].config
    await app.run(_turn(HumanMessage("instead", id="h-5")), old, durability)
    await app.run(_turn(HumanMessage("ask-6", id="h-6")), config, durability)
    await app.update(config, _turn(RemoveMessage(id=REMOVE_ALL_MESSAGES)))
    await app.run(_turn(HumanMessage("ask-7", id="h-7")), config, durability)
    return [_contents(s) for s in await app.history(config)]


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("nested", [False, True], ids=["root", "subgraph"])
async def test_every_checkpoint_reads_as_with_add_messages(
    db: str, compiled: Any, nested: bool, durability: str
) -> None:
    plain = await _script(compiled(_graph(_Plain, nested=nested)), "plain", durability)
    got = await _script(
        compiled(_graph(_Transcribed, nested=nested)), "transcribed", durability
    )
    assert got == plain
    assert any(len(messages) > 6 for messages in got)
    # it was the transcript that held them, a fork per edit included
    assert await fetch(
        db,
        """SELECT count(*) > 0, count(parent_transcript_id) > 0 FROM opc_transcript
           WHERE thread_id = 'transcribed'""",
    ) == [(True, True)]


async def test_a_thread_that_holds_a_plain_list_goes_on_as_one(
    db: str, compiled: Any
) -> None:
    config: RunnableConfig = {"configurable": {"thread_id": "t"}}
    await compiled(_graph(_Plain)).run(_turn(HumanMessage("one")), config, "sync")
    out = await compiled(_graph(_Transcribed)).run(
        _turn(HumanMessage("two")), config, "sync"
    )
    assert [m.content for m in out["messages"]] == ["one", "reply-1", "two", "reply-3"]
    assert await fetch(db, "SELECT count(*) FROM opc_transcript") == [(0,)]


async def test_a_rewind_deletes_the_messages_of_the_undone_turn(
    db: str, compiled: Any
) -> None:
    app = compiled(_graph(_Transcribed))
    config: RunnableConfig = {"configurable": {"thread_id": "t"}}
    await app.run(_turn(HumanMessage("first")), config, "sync")
    latest = (await app.history(config))[0]
    query = "SELECT seq, message_id FROM opc_transcript_entry ORDER BY 1"
    stored = await fetch(db, query)

    await app.run(_turn(HumanMessage("undone")), config, "sync")
    await app.rewind(latest.config)
    assert await fetch(db, query) == stored
    out = await app.run(_turn(HumanMessage("next")), config, "sync")
    assert [m.content for m in out["messages"]] == [
        "first",
        "reply-1",
        "next",
        "reply-3",
    ]
