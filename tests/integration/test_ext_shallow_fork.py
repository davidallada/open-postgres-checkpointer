# pyright: reportPrivateUsage=false
"""``afork_thread(include_history=False)``: the fork holds its fork point and what that
checkpoint reads, and a run goes on from it as it would from a full fork."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import TASKS
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.ext import afork_thread
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    PRE_V4_HEAD,
    big_graph,
    config,
    counts,
    execute,
    grow,
    head_row,
    namespaces,
    pre_v4_head,
    read_back,
    root_ids,
    run_turns,
    step_value,
    user_message,
)
from .conftest import (
    _Chat,
    _chat_graph,
    _DeltaChat,
    _interrupt_graph,
    without_token,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


def _nothing(_state: dict[str, Any]) -> dict[str, Any]:
    return {}


def _with_child(child: Any, **compile_args: Any) -> Any:
    """A parent graph that calls the subgraph ``child`` in its second step."""
    g: Any = StateGraph(_Chat)
    g.add_node("before", _nothing)
    g.add_node("child", child.compile(**compile_args))
    g.add_edge(START, "before")
    g.add_edge("before", "child")
    g.add_edge("child", END)
    return g


def _own_history_graph(schema: type[Any] = _Chat) -> Any:
    """A parent whose subgraph keeps one history per thread (``checkpointer=True``)."""
    return _with_child(_chat_graph(schema), checkpointer=True)


async def _head_id(saver: AsyncOpenPostgresCheckpointer, thread: str) -> str:
    head = await saver.aget_tuple(config(thread))
    assert head is not None
    return head.checkpoint["id"]


async def _contents(app: Any, thread: str, ns: str = "") -> list[str]:
    state = await app.aget_state(config(thread, checkpoint_ns=ns))
    return [m.content for m in state.values["messages"]]


@pytest.mark.parametrize(
    "build",
    [
        lambda: big_graph(delta=False),
        lambda: big_graph(delta=True),
        _own_history_graph,
        lambda: _own_history_graph(_DeltaChat),
    ],
    ids=["plain", "delta", "own-history-subgraph", "own-history-delta-subgraph"],
)
async def test_a_shallow_fork_is_a_full_fork_pruned_to_its_latest(
    saver: AsyncOpenPostgresCheckpointer, db: str, build: Callable[[], Any]
) -> None:
    app = build().compile(checkpointer=saver)
    await run_turns(app, "src", 8)  # past a snapshot of every DeltaChannel
    at = await _head_id(saver, "src")
    await run_turns(app, "src", 2)

    await afork_thread(saver, "src", "shallow", checkpoint_id=at, include_history=False)

    await afork_thread(saver, "src", "full", checkpoint_id=at)
    full = await counts(db, "full")
    await saver.aprune(["full"])
    assert await read_back(saver, "shallow") == await read_back(saver, "full")
    assert await counts(db, "shallow") == await counts(db, "full")
    assert (await counts(db, "shallow"))["checkpoints"] < full["checkpoints"]


@pytest.mark.parametrize("delta", [False, True], ids=["plain", "delta"])
async def test_a_run_goes_on_from_a_shallow_fork_as_from_a_full_one(
    saver: AsyncOpenPostgresCheckpointer, delta: bool
) -> None:
    app = _own_history_graph(_DeltaChat if delta else _Chat).compile(checkpointer=saver)
    await run_turns(app, "src", 3)
    at = await _head_id(saver, "src")
    await afork_thread(saver, "src", "full", checkpoint_id=at)
    await afork_thread(saver, "src", "shallow", checkpoint_id=at, include_history=False)

    for fork in ("full", "shallow"):
        await app.ainvoke(user_message("after the fork"), config(fork))

    assert "after the fork" in await _contents(app, "shallow")
    for ns in ("", "child"):
        assert await _contents(app, "shallow", ns) == await _contents(app, "full", ns)


@pytest.mark.parametrize("durability", ["async", "exit"])
async def test_a_shallow_fork_at_an_interrupted_subgraph_resumes_inside_it(
    saver: AsyncOpenPostgresCheckpointer, db: str, durability: str
) -> None:
    app = _with_child(_interrupt_graph()).compile(checkpointer=saver)
    for step in (user_message("first"), Command(resume="yes"), user_message("second")):
        await app.ainvoke(step, config("src"), durability=durability)
    at = await _head_id(saver, "src")
    paused = await app.aget_state(config("src"), subgraphs=True)

    await afork_thread(saver, "src", "dst", checkpoint_id=at, include_history=False)

    # the call the fork point started comes along; the first turn's finished call does not
    assert len(await namespaces(db, "src") - {""}) == 2
    assert await namespaces(db, "dst") == {
        "",
        paused.tasks[0].state.config["configurable"]["checkpoint_ns"],
    }
    for thread in ("src", "dst"):
        await app.ainvoke(Command(resume="later"), config(thread))
    assert await _contents(app, "dst") == await _contents(app, "src")


async def test_a_shallow_fork_without_subgraphs_copies_the_root_only(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = _own_history_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 2)

    await afork_thread(
        saver,
        "src",
        "dst",
        checkpoint_id=await _head_id(saver, "src"),
        include_subgraphs=False,
        include_history=False,
    )

    assert await namespaces(db, "dst") == {""}


async def test_a_shallow_fork_gets_a_head_of_its_own_and_no_parent(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "src", 4)
    source_head = await head_row(db, "src")

    await afork_thread(ours, "src", "dst", checkpoint_id="c03", include_history=False)

    fork = await ours.aget_tuple(config("dst"))
    assert fork is not None
    assert fork.checkpoint["channel_values"] == {"m": step_value(3)}
    assert fork.parent_config is None
    # a patch stays a patch, with the full copy it rests on
    assert await counts(db, "dst") == {
        "checkpoints": 1,
        "checkpoint_blobs": 2,
        "checkpoint_writes": 0,
        "opc_blob_patch": 1,
    }
    head = await head_row(db, "dst")
    assert head is not None
    assert source_head is not None
    assert head[0] == "c03"
    assert head[1] > source_head[1]


async def test_a_pre_v4_fork_point_keeps_its_pending_sends(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    await pre_v4_head(uri)
    # before v4 the sends were only the parent's writes, never a value of the head's
    await execute(uri, "DELETE FROM checkpoint_blobs WHERE channel = %s", (TASKS,))
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
        await ours.setup()

        await afork_thread(
            ours,
            "pregel-tasks-01",
            "dst",
            checkpoint_id=PRE_V4_HEAD,
            include_history=False,
        )

        source = await ours.aget_tuple(config("pregel-tasks-01"))
        fork = await ours.aget_tuple(config("dst"))
    assert source is not None
    assert fork is not None
    assert fork.checkpoint["channel_values"][TASKS]
    assert without_token(fork).checkpoint == without_token(source).checkpoint


async def test_a_shallow_fork_is_undone_by_rehydrate_and_then_read_by_upstream(
    fresh_db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await grow(saver, "src", 4)
        await afork_thread(
            saver, "src", "dst", checkpoint_id="c04", include_history=False
        )

    await rehydrate(fresh_db)

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        fork = await upstream.aget_tuple(config("dst"))
    assert fork is not None
    assert fork.checkpoint["channel_values"] == {"m": step_value(4)}


async def test_deleting_a_shallow_fork_removes_all_of_it_and_none_of_its_source(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "src", 4)
    source = await read_back(ours, "src")
    await afork_thread(ours, "src", "dst", checkpoint_id="c04", include_history=False)

    await ours.adelete_thread("dst")

    assert set((await counts(db, "dst")).values()) == {0}
    assert await head_row(db, "dst") is None
    assert await read_back(ours, "src") == source


async def test_a_shallow_fork_is_pruned_and_swept_as_any_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph().compile(checkpointer=ours)
    await run_turns(app, "src", 3)
    at = await _head_id(ours, "src")
    await afork_thread(ours, "src", "dst", checkpoint_id=at, include_history=False)
    await run_turns(app, "dst", 6)
    state = (await app.aget_state(config("dst"))).values
    before = await counts(db, "dst")

    await ours.aprune(["dst"])

    assert (await app.aget_state(config("dst"))).values == state
    assert (await counts(db, "dst"))["checkpoints"] < before["checkpoints"]

    await ours.asweep_expired(timedelta(0))

    assert set((await counts(db, "dst")).values()) == {0}
    assert await head_row(db, "dst") is None


async def test_a_shallow_fork_of_a_thread_whose_source_is_then_deleted_still_reads(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "src", 4)
    await afork_thread(ours, "src", "dst", checkpoint_id="c04", include_history=False)

    await ours.adelete_thread("src")

    fork = await ours.aget_tuple(config("dst"))
    assert fork is not None
    assert fork.checkpoint["channel_values"] == {"m": step_value(4)}
    assert await root_ids(db, "dst") == ["c04"]
