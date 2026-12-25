"""Sync graphs on the async saver, as LangGraph runs them in the worker threads of an async
application: a plain ``def`` node or tool that calls a sub-agent, and the graph's sync methods
through ``asyncio.to_thread``. That each synchronous method does what its async twin does is
checked by upstream's conformance suite (``test_conformance.py``) and the lifecycle property
(``test_lifecycle_property.py``), both also run through them. Where a call is refused is in
``tests/test_sync_calls.py``."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, cast

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode
from langgraph.types import Command, interrupt

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    ThreadConflictError,
)

from ._lifecycle import META, big_graph, config, counts

if TYPE_CHECKING:
    from langgraph.types import Durability

pytestmark = pytest.mark.integration

_TURN = {"messages": [{"role": "user", "content": "hello " + "u" * 300}]}


def _agent_with_a_sub_agent() -> Any:
    """An agent whose plain ``def`` tool runs another agent with ``invoke()``. That one asks
    the user before it answers."""

    def ask_and_answer(_: MessagesState) -> dict[str, Any]:
        return {"messages": [AIMessage(f"approved: {interrupt('may I?')}")]}

    sub: Any = StateGraph(MessagesState)
    sub.add_node("answer", ask_and_answer)
    sub.add_edge(START, "answer")
    sub_agent = sub.compile()

    @tool
    def research(question: str) -> str:
        """Ask the research agent."""
        result = sub_agent.invoke({"messages": [HumanMessage(question)]})
        return result["messages"][-1].content

    def model(state: MessagesState) -> dict[str, Any]:
        last = state["messages"][-1]
        if isinstance(last, ToolMessage):
            return {"messages": [AIMessage(f"done, {last.content}")]}
        call = {"name": "research", "args": {"question": "?"}, "id": "call"}
        return {"messages": [AIMessage("", tool_calls=[call])]}

    def route(state: MessagesState) -> str:
        last = cast("AIMessage", state["messages"][-1])
        return "tools" if last.tool_calls else END

    g: Any = StateGraph(MessagesState)
    g.add_node("model", model)
    g.add_node("tools", ToolNode([research]))
    g.add_edge(START, "model")
    g.add_conditional_edges("model", route, ["tools", END])
    g.add_edge("tools", "model")
    return g


async def test_a_plain_tool_of_an_async_agent_can_run_a_sub_agent(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """The sub-agent inherits the saver, stops at its interrupt and is resumed."""
    agent = _agent_with_a_sub_agent().compile(checkpointer=saver)

    stopped = await agent.ainvoke({"messages": [HumanMessage("hi")]}, config("t"))
    assert [i.value for i in stopped["__interrupt__"]] == ["may I?"]

    out = await agent.ainvoke(Command(resume="yes"), config("t"))
    assert out["messages"][-1].content == "done, approved: yes"


@pytest.mark.parametrize("delta", [True, False], ids=["delta", "plain"])
@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
async def test_a_sync_graph_in_a_worker_thread_stores_and_reads_as_the_async_one(
    saver: AsyncOpenPostgresCheckpointer, db: str, durability: Durability, delta: bool
) -> None:
    app = big_graph(delta=delta).compile(checkpointer=saver)
    out: Any = None
    for _ in range(4):
        await app.ainvoke(_TURN, config("async"), durability=durability)
        out = await asyncio.to_thread(
            app.invoke, _TURN, config("t"), durability=durability
        )

    state = await asyncio.to_thread(app.get_state, config("t"))
    history = await asyncio.to_thread(lambda: list(app.get_state_history(config("t"))))

    assert state.values == out
    # not the configs: each read puts a token of its own in them
    assert [(s.values, s.next, s.metadata, s.created_at) for s in history] == [
        (s.values, s.next, s.metadata, s.created_at)
        async for s in app.aget_state_history(config("t"))
    ]
    assert await counts(db, "t") == await counts(db, "async")


async def test_many_threads_and_async_runs_share_one_connection(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, max_size=1) as saver:
        app = big_graph().compile(checkpointer=saver)

        def turns(thread: str) -> int:
            for _ in range(3):
                app.invoke(_TURN, config(thread))
            return len(list(saver.list(config(thread))))

        async with asyncio.timeout(60):  # a hang guard, not a latency claim
            *stored, _ = await asyncio.gather(
                *(asyncio.to_thread(turns, f"t{i}") for i in range(12)),
                app.ainvoke(_TURN, config("async")),
            )
        assert stored == [9] * 12


async def test_a_list_stopped_early_holds_no_connection(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # one item a page, so the first next() leaves the listing unfinished
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 1)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, max_size=1) as saver:

        def stop_early() -> None:
            for i in range(5):
                saver.put(config("t"), {**empty_checkpoint(), "id": f"{i}"}, META, {})
            items = saver.list(config("t"))
            assert next(items).checkpoint["id"] == "4"
            # the only connection answers while the list is open, and after it is dropped
            assert saver.get_tuple(config("t")) is not None
            del items
            assert saver.get_tuple(config("t")) is not None

        async with asyncio.timeout(20):
            await asyncio.to_thread(stop_early)
        assert saver.pool.get_stats()["pool_available"] == 1


async def test_an_allowlist_clone_reads_from_a_worker_thread(db: str) -> None:
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=strict
    ) as saver:
        clone = saver.with_allowlist({("collections", "Counter")})
        assert clone is not saver
        await asyncio.to_thread(
            clone.put, config("t"), {**empty_checkpoint(), "id": "1"}, META, {}
        )
        assert await asyncio.to_thread(saver.get_tuple, config("t")) is not None


async def test_a_refused_put_and_a_closed_saver_raise_as_in_the_async_methods(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        put = asyncio.to_thread(
            saver.put, config("t"), {**empty_checkpoint(), "id": "1"}, META, {}
        )
        await put
        read = await saver.aget_tuple(config("t"))
        assert read is not None
        await saver.aput(config("t", "1"), {**empty_checkpoint(), "id": "2"}, META, {})
        with pytest.raises(ThreadConflictError):
            await asyncio.to_thread(
                saver.put, read.config, {**empty_checkpoint(), "id": "3"}, META, {}
            )

        await saver.aclose()
        with pytest.raises(CheckpointerError, match="is closed"):
            await asyncio.to_thread(saver.get_tuple, config("t"))
