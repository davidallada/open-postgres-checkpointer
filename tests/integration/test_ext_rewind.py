# pyright: reportPrivateUsage=false
"""``arewind_thread``: the thread is what it was when the checkpoint was saved, a run that
read it before cannot write to it, and nothing the undone runs stored is left."""

from __future__ import annotations

import asyncio
import itertools
from datetime import timedelta
from typing import TYPE_CHECKING, Annotated, Any, LiteralString, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, Send, interrupt
from psycopg.errors import SerializationFailure

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
    ThreadConflictError,
)
from open_postgres_checkpointer.ext import (
    RewindReport,
    afork_thread,
    arewind_thread,
    rewind_thread,
)
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    all_read_back,
    barrier,
    big_graph,
    blob_rows,
    config,
    continuing_config,
    counts,
    execute,
    fetch,
    flatten_writes,
    grow,
    head_row,
    install_barrier,
    messages,
    namespaces,
    newest_root_id,
    paused_before,
    put_checkpoint,
    put_step,
    put_values,
    read_back,
    read_config,
    root_ids,
    run_turns,
    set_default_isolation,
    step_value,
    user_message,
    wait_for_lock,
)
from .conftest import (
    _MESSAGES_DELTA_REDUCER,
    _Chat,
    _chat_graph,
    _DeltaChat,
    _interrupt_graph,
    checkpoint_key,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from langchain_core.runnables import RunnableConfig

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


def _nothing(_state: dict[str, Any]) -> dict[str, Any]:
    return {}


def _with_child(
    child: Any, *, schema: type[Any] = _Chat, **compile_args: Any
) -> Callable[[], Any]:
    """A graph whose second step calls the subgraph ``child``."""

    def build() -> Any:
        g: Any = StateGraph(schema)
        g.add_node("before", _nothing)
        g.add_node("child", child.compile(**compile_args))
        g.add_edge(START, "before")
        g.add_edge("before", "child")
        g.add_edge("child", END)
        return g

    return build


def _dispatch(state: dict[str, Any]) -> list[Send]:
    said = state["messages"][-1].content
    return [Send("work", {"i": i, "said": said}) for i in range(3)]


def _work(state: dict[str, Any]) -> dict[str, Any]:
    return {"messages": [("ai", f"{state['i']} of {state['said']}")]}


def _join(state: dict[str, Any]) -> dict[str, Any]:
    return {"messages": [("ai", f"joined {len(state['messages'])}")]}


def _fan_out(schema: type[Any]) -> Callable[[], Any]:
    """A graph that sends to three tasks at once and joins them."""

    def build() -> Any:
        g: Any = StateGraph(schema)
        g.add_node("plan", _nothing)
        g.add_node("work", _work)
        g.add_node("join", _join)
        g.add_edge(START, "plan")
        g.add_conditional_edges("plan", _dispatch, ["work"])
        g.add_edge("work", "join")
        g.add_edge("join", END)
        return g

    return build


GRAPHS = {
    "plain": lambda: big_graph(delta=False),
    "delta": lambda: big_graph(delta=True),
    "fan-out": _fan_out(_Chat),
    "fan-out-delta": _fan_out(_DeltaChat),
    "subgraph-call": _with_child(_chat_graph(_Chat)),
    "own-history-subgraph": _with_child(_chat_graph(_Chat), checkpointer=True),
    "own-history-delta-subgraph": _with_child(
        _chat_graph(_DeltaChat), schema=_DeltaChat, checkpointer=True
    ),
}


async def _contents(app: Any, thread: str, ns: str = "") -> list[str]:
    state = await app.aget_state(config(thread, checkpoint_ns=ns))
    return [m.content for m in state.values.get("messages", [])]


async def _said(app: Any, thread: str) -> dict[str, list[str]]:
    """What the thread and its subgraph with a history of its own hold."""
    return {
        "": await _contents(app, thread),
        "child": await _contents(app, thread, "child"),
    }


async def _history(app: Any, thread: str) -> list[tuple[Any, ...]]:
    """Every root checkpoint as the graph rebuilds it, ids left out."""
    return [
        (
            s.metadata["step"],
            s.metadata.get("source"),  # the stub exit durability starts from has none
            s.next,
            [m.content for m in s.values.get("messages", [])],
            [(t.name, t.error, t.interrupts) for t in s.tasks],
        )
        async for s in app.aget_state_history(config(thread))
    ]


async def _stored(
    saver: AsyncOpenPostgresCheckpointer, uri: str, thread: str
) -> tuple[Any, ...]:
    """Everything the thread's tables hold but its head row."""
    return (
        await read_back(saver, thread),
        await counts(uri, thread),
        await blob_rows(uri, thread),
        await root_ids(uri, thread),
    )


async def _unread_rows(uri: str, thread: str) -> list[tuple[Any, ...]]:
    """Stored values no checkpoint reads, and writes of no checkpoint."""
    return await fetch(
        uri,
        """WITH named AS (
               SELECT c.checkpoint_ns, v.key AS channel, v.value AS version
               FROM checkpoints c,
                    jsonb_each_text(c.checkpoint -> 'channel_versions') v
               WHERE c.thread_id = %(t)s
           ), needed AS (
               TABLE named UNION
               SELECT p.checkpoint_ns, p.channel, p.base_version
               FROM named n JOIN opc_blob_patch p USING (checkpoint_ns, channel, version)
               WHERE p.thread_id = %(t)s
           )
           SELECT 'blob', checkpoint_ns, channel, version FROM checkpoint_blobs
           WHERE thread_id = %(t)s
             AND (checkpoint_ns, channel, version) NOT IN (TABLE needed)
           UNION ALL
           SELECT 'write', checkpoint_ns, checkpoint_id, channel FROM checkpoint_writes
           WHERE thread_id = %(t)s AND (checkpoint_ns, checkpoint_id) NOT IN (
               SELECT checkpoint_ns, checkpoint_id FROM checkpoints
               WHERE thread_id = %(t)s)""",
        {"t": thread},
    )


# ───────────────────────────── undoing turns of a real graph ─────────────────────────────


@pytest.mark.parametrize("durability", ["async", "sync", "exit"])
@pytest.mark.parametrize("name", GRAPHS)
async def test_an_undone_turn_leaves_nothing_and_the_next_one_runs_as_if_it_never_was(
    saver: AsyncOpenPostgresCheckpointer, db: str, name: str, durability: str
) -> None:
    app = GRAPHS[name]().compile(checkpointer=saver)

    async def say(thread: str, text: str) -> None:
        await app.ainvoke(user_message(text), config(thread), durability=durability)

    for text in ("one", "two"):
        await say("t", text)
        await say("clean", text)
    kept = await newest_root_id(db, "t")
    before = await _stored(saver, db, "t")
    for text in ("undone", "undone too"):
        await say("t", text)

    report = await arewind_thread(saver, config("t", kept))

    assert await _stored(saver, db, "t") == before
    assert await _unread_rows(db, "t") == []
    assert report.checkpoint_ids
    # exit durability stores no checkpoint of a call that finished
    calls = name == "subgraph-call" and durability != "exit"
    assert bool(report.subgraph_checkpoints) == (calls or "own-history" in name)
    for text in ("three", "four"):
        await say("t", text)
        await say("clean", text)
    assert "undone" not in str(await _said(app, "t"))
    assert await _said(app, "t") == await _said(app, "clean")
    assert await _history(app, "t") == await _history(app, "clean")
    # not how many values are patches: the size limit that decides it is so close here that
    # the random message ids can tip it
    either_form = {"opc_blob_patch": None}
    assert (await counts(db, "t")) | either_form == (
        await counts(db, "clean")
    ) | either_form


@pytest.mark.parametrize("durability", ["async", "exit"])
@pytest.mark.parametrize("name", GRAPHS)
async def test_the_first_turn_that_ran_a_subgraph_can_be_undone(
    ours: AsyncOpenPostgresCheckpointer, db: str, name: str, durability: str
) -> None:
    """Its checkpoints have no parent because they are the subgraph's first, not because a
    prune cut them."""
    app = GRAPHS[name]().compile(checkpointer=ours)
    await app.aupdate_state(config("t"), user_message("hi"), as_node="__start__")
    kept = await newest_root_id(db, "t")
    before = await _stored(ours, db, "t")
    await app.ainvoke(user_message("undone"), config("t"), durability=durability)

    await arewind_thread(ours, config("t", kept))

    assert await _stored(ours, db, "t") == before
    assert await namespaces(db, "t") == {""}


@pytest.mark.parametrize("name", GRAPHS)
async def test_rewinding_to_every_checkpoint_keeps_each_older_one_as_it_was(
    ours: AsyncOpenPostgresCheckpointer, db: str, name: str
) -> None:
    app = GRAPHS[name]().compile(checkpointer=ours)
    await run_turns(app, "t", 4)
    history = await _history(app, "t")
    read = await read_back(ours, "t")
    ids = (await root_ids(db, "t"))[::-1]

    for i, checkpoint_id in enumerate(ids):
        report = await arewind_thread(ours, config("t", checkpoint_id))

        assert report.checkpoint_ids == tuple(ids[max(i - 1, 0) : i])
        assert await root_ids(db, "t") == ids[i:][::-1]
        assert await _unread_rows(db, "t") == []
        left = await read_back(ours, "t")
        assert left == {
            key: (*read[key][:2], [], read[key][3])
            if not left[key][2]  # a tip's own writes came after it
            else read[key]
            for key in left
        }
        assert left["", checkpoint_id][2] == []
        # each older checkpoint still shows its tasks; the target's have not run
        assert [h[:4] for h in await _history(app, "t")] == [h[:4] for h in history[i:]]
        assert (await _history(app, "t"))[1:] == history[i + 1 :]


async def test_a_newer_checkpoint_on_another_branch_goes_too(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph(delta=True).compile(checkpointer=ours)
    await run_turns(app, "t", 2)
    fork_point = await newest_root_id(db, "t")
    await run_turns(app, "t", 1)
    kept = await newest_root_id(db, "t")
    before = await _stored(ours, db, "t")
    said = await _contents(app, "t")
    await app.ainvoke(user_message("a branch"), config("t", fork_point))
    assert "a branch" in await _contents(app, "t")

    await arewind_thread(ours, config("t", kept))

    assert await _contents(app, "t") == said
    assert await _stored(ours, db, "t") == before


async def test_rewinding_onto_a_branch_keeps_the_older_one_beside_it(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph(delta=True).compile(checkpointer=ours)
    await run_turns(app, "t", 2)
    fork_point = await newest_root_id(db, "t")
    await run_turns(app, "t", 2)
    await app.ainvoke(user_message("a branch"), config("t", fork_point))
    kept = await newest_root_id(db, "t")
    before = await _stored(ours, db, "t")
    await run_turns(app, "t", 2)

    await arewind_thread(ours, config("t", kept))

    assert await _stored(ours, db, "t") == before


# ─────────────────────────────── a target in mid-turn ────────────────────────────────


@pytest.mark.parametrize("durability", ["async", "exit"])
@pytest.mark.parametrize("nested", [False, True, "own-history"])
async def test_an_answered_interrupt_asks_again_and_takes_another_answer(
    ours: AsyncOpenPostgresCheckpointer, db: str, nested: Any, durability: str
) -> None:
    def ask(_: dict[str, Any]) -> dict[str, Any]:
        return {"messages": [("ai", f"answered {interrupt('approve?')}")]}

    graph: Any = StateGraph(_Chat)
    graph.add_node("ask", ask)
    graph.add_edge(START, "ask")
    graph.add_edge("ask", END)
    if nested:
        own: dict[str, Any] = {"checkpointer": True} if nested != 1 else {}
        graph = _with_child(graph, **own)()
    app = graph.compile(checkpointer=ours)
    await app.ainvoke(user_message("hi"), config("t"), durability=durability)
    asked = await newest_root_id(db, "t")
    await app.ainvoke(Command(resume="no"), config("t"), durability=durability)
    assert "answered no" in await _contents(app, "t")

    await arewind_thread(ours, config("t", asked))

    assert await _unread_rows(db, "t") == []
    state = await app.aget_state(config("t"))
    assert state.next
    assert state.interrupts == ()
    paused = await app.ainvoke(None, config("t"), durability=durability)
    assert [i.value for i in paused["__interrupt__"]] == ["approve?"]
    await app.ainvoke(Command(resume="yes"), config("t"), durability=durability)
    assert await _contents(app, "t") == ["hi", "answered yes"]


async def test_the_step_after_the_target_runs_whole_again_after_a_failed_task(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    ran: list[str] = []
    broken = [True]

    async def written() -> set[str]:
        got = await ours.aget_tuple(config("t"))
        return {w[1] for w in (got.pending_writes if got else None) or []}

    def finishes(_: dict[str, Any]) -> dict[str, Any]:
        ran.append("finishes")
        return {"messages": [("ai", f"run {len(ran)}")]}

    async def fails(_: dict[str, Any]) -> dict[str, Any]:
        if not broken:
            return {}
        async with asyncio.timeout(30):  # until the other task's result is stored
            while "messages" not in await written():
                await asyncio.sleep(0.02)
        msg = "boom"
        raise RuntimeError(msg)

    g: Any = StateGraph(_DeltaChat)
    g.add_node("finishes", finishes)
    g.add_node("fails", fails)
    g.add_edge(START, "finishes")
    g.add_edge(START, "fails")
    app = g.compile(checkpointer=ours)
    with pytest.raises(RuntimeError, match="boom"):
        await app.ainvoke(user_message("hi"), config("t"), durability="sync")
    kept = await newest_root_id(db, "t")
    assert {"messages", "__error__"} <= await written()
    broken.clear()

    report = await arewind_thread(ours, config("t", kept))

    assert report == RewindReport(checkpoint_ids=(), subgraph_checkpoints=0)
    assert await written() == set()
    await app.ainvoke(None, config("t"))
    assert await _contents(app, "t") == ["hi", "run 2"]


# ──────────────────────────────────── the fence ─────────────────────────────────────


async def _listed(
    saver: AsyncOpenPostgresCheckpointer, checkpoint_id: str
) -> RunnableConfig:
    return next(
        t.config
        for t in [t async for t in saver.alist(config("t"))]
        if t.checkpoint["id"] == checkpoint_id
    )


@pytest.mark.parametrize("read", [read_config, None], ids=["aget_tuple", "alist"])
@pytest.mark.parametrize("start", ["c01", "c02", "c03", "c04"])
async def test_a_run_that_read_before_the_rewind_writes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str, start: str, read: Any
) -> None:
    """Whichever checkpoint it read, the target included, whose child it would add."""
    await grow(ours, "t", 4)
    stale = await (read(ours, "t", start) if read else _listed(ours, start))

    await arewind_thread(ours, config("t", "c02"))

    rows = await counts(db, "t")
    head = await head_row(db, "t")
    with pytest.raises(ThreadConflictError):
        await put_step(ours, stale, 5, step_value(5))
    if read:  # a token from alist does not fence writes (ADR-0047)
        with pytest.raises(ThreadConflictError):
            await ours.aput_writes(stale, [("m", "late")], "task")
    # a later put of the run names its own last put as the parent
    with pytest.raises(ThreadConflictError):
        await put_step(ours, continuing_config(stale, "c02"), 5, step_value(5))
    assert await counts(db, "t") == rows
    assert await head_row(db, "t") == head


@pytest.mark.parametrize("read", [read_config, None], ids=["aget_tuple", "alist"])
@pytest.mark.parametrize("start", ["c01", "c02"])
async def test_a_run_that_reads_after_the_rewind_goes_on(
    ours: AsyncOpenPostgresCheckpointer, db: str, start: str, read: Any
) -> None:
    await grow(ours, "t", 4)
    old_seq = (await head_row(db, "t") or ("", 0))[1]
    await arewind_thread(ours, config("t", "c02"))
    head = await head_row(db, "t")
    assert head is not None
    assert head[0] == "c02"
    assert head[1] > old_seq

    run, other = [
        await (read(ours, "t", start) if read else _listed(ours, start))
        for _ in range(2)
    ]
    await ours.aput_writes(run, [("m", "a write")], "task")
    await put_step(ours, run, 5, step_value(5))
    with pytest.raises(ThreadConflictError):  # one of two runs, as ever
        await put_step(ours, other, 7, step_value(7))
    await put_step(ours, continuing_config(run, "c05"), 6, step_value(6))

    assert await all_read_back(ours, "t") == 4
    assert (await head_row(db, "t") or ("",))[0] == "c06"


async def test_a_run_that_wrote_before_the_rewind_cannot_go_on(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Its first write claimed the head for it; the rewind takes the claim."""
    await grow(ours, "t", 3)
    run = await read_config(ours, "t")
    await ours.aput_writes(run, [("m", "first")], "task-1")

    await arewind_thread(ours, config("t", "c03"))

    with pytest.raises(ThreadConflictError):
        await ours.aput_writes(run, [("m", "second")], "task-2")
    with pytest.raises(ThreadConflictError):
        await put_step(ours, run, 4, step_value(4))
    assert (await counts(db, "t"))["checkpoint_writes"] == 0
    assert await root_ids(db, "t") == ["c01", "c02", "c03"]


# ──────────────────────────── races, in both orders ─────────────────────────────


async def test_a_put_that_commits_first_is_deleted_by_the_rewind(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    run = await read_config(ours, "t")
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(put_step(ours, run, 4, step_value(4)))
        await held.reached()
        rewind = asyncio.create_task(arewind_thread(ours, config("t", "c02")))
        await held.reached(waiting=2)
        await held.release()
        await put
        report = await rewind

    assert report.checkpoint_ids == ("c04", "c03")
    assert await all_read_back(ours, "t") == 2
    assert await _unread_rows(db, "t") == []


async def test_a_put_to_upstreams_thread_that_comes_second_does_not_deadlock(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """On a thread without a head row, the put locks the checkpoint it goes on from and then
    adds the row, and the rewind adds the row and then deletes that checkpoint."""
    await grow(ours, "t", 3)
    await execute(db, "DELETE FROM opc_thread_head")
    run = await read_config(ours, "t")
    async with paused_before(db, _ext_sql.REWIND_HOLD_SQL) as (rewinder, arrived, go):
        rewind = asyncio.create_task(arewind_thread(rewinder, config("t", "c02")))
        await arrived.wait()
        put = asyncio.create_task(put_step(ours, run, 4, step_value(4)))
        await wait_for_lock(db, marker="opc_patching_off")  # the put
        go.set()
        await rewind

        with pytest.raises(ThreadConflictError):
            await put

    assert await root_ids(db, "t") == ["c01", "c02"]


@pytest.mark.parametrize("head", [True, False], ids=["head", "no-head"])
async def test_a_put_that_comes_second_is_refused(
    ours: AsyncOpenPostgresCheckpointer, db: str, head: bool
) -> None:
    """Also on a thread only upstream wrote, where it meets the row the rewind adds."""
    await grow(ours, "t", 3)
    if not head:
        await execute(db, "DELETE FROM opc_thread_head")
    runs = [await read_config(ours, "t", i) for i in ("c02", "c03")]
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        rewind = asyncio.create_task(arewind_thread(ours, config("t", "c02")))
        await held.reached()
        puts = [
            asyncio.create_task(put_step(ours, run, 4 + n, step_value(4 + n)))
            for n, run in enumerate(runs)
        ]
        await held.reached(waiting=3)
        await held.release()
        await rewind
        results = await asyncio.gather(*puts, return_exceptions=True)

    assert [type(r) for r in results] == [ThreadConflictError, ThreadConflictError]
    assert await root_ids(db, "t") == ["c01", "c02"]
    assert await _unread_rows(db, "t") == []


@pytest.mark.parametrize("ns", ["", "child"])
async def test_writes_that_commit_first_are_deleted_by_the_rewind(
    ours: AsyncOpenPostgresCheckpointer, db: str, ns: str
) -> None:
    """A subgraph's are not fenced, but hold the head row all the same."""
    await grow(ours, "t", 3)
    await put_values(ours, "t", "c03s", {}, ns="child")
    run = (
        await read_config(ours, "t")
        if ns == ""
        else config("t", "c03s", checkpoint_ns=ns)
    )
    await install_barrier(db, "checkpoint_writes", "t")
    async with barrier(db) as held:
        write = asyncio.create_task(ours.aput_writes(run, [("m", "late")], "task"))
        await held.reached()
        rewind = asyncio.create_task(arewind_thread(ours, config("t", "c02")))
        await held.reached(waiting=2)
        await held.release()
        await write
        await rewind

    assert (await counts(db, "t"))["checkpoint_writes"] == 0
    assert await namespaces(db, "t") == {""}


async def test_writes_that_come_second_are_refused(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    run = await read_config(ours, "t", "c02")
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        rewind = asyncio.create_task(arewind_thread(ours, config("t", "c02")))
        await held.reached()
        write = asyncio.create_task(ours.aput_writes(run, [("m", "late")], "task"))
        await held.reached(waiting=2)
        await held.release()
        await rewind
        with pytest.raises(ThreadConflictError):
            await write

    assert (await counts(db, "t"))["checkpoint_writes"] == 0


async def test_a_subgraph_put_that_commits_first_is_deleted_by_the_rewind(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(
            put_values(ours, "t", "c03s", {"m": messages(3)}, ns="child")
        )
        await held.reached()
        rewind = asyncio.create_task(arewind_thread(ours, config("t", "c02")))
        await held.reached(waiting=2)
        await held.release()
        await put
        report = await rewind

    assert report.subgraph_checkpoints == 1
    assert await namespaces(db, "t") == {""}


@pytest.mark.parametrize("dry_run", [False, True], ids=["rewind", "dry-run"])
async def test_a_rewind_on_a_repeatable_read_database_sees_what_it_waited_for(
    ours: AsyncOpenPostgresCheckpointer, db: str, dry_run: bool
) -> None:
    """It waits for the subgraph put, and needs a snapshot taken after that wait, which only
    READ COMMITTED gives; a database may default to another level."""
    await grow(ours, "t", 3)
    await set_default_isolation(db, "repeatable read")
    await install_barrier(db, "checkpoints", "t")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as rewinder,
        barrier(db) as held,
    ):
        put = asyncio.create_task(
            put_values(ours, "t", "c03s", {"m": messages(3)}, ns="child")
        )
        await held.reached()
        rewind = asyncio.create_task(
            arewind_thread(rewinder, config("t", "c02"), dry_run=dry_run)
        )
        await held.reached(waiting=2)
        await held.release()
        await put
        report = await rewind

    assert report.subgraph_checkpoints == 1
    assert await namespaces(db, "t") == ({"", "child"} if dry_run else {""})


@pytest.mark.parametrize("name", ["plain", "delta", "own-history-subgraph"])
async def test_a_prune_cannot_take_what_a_rewind_goes_back_to(
    ours: AsyncOpenPostgresCheckpointer, db: str, name: str
) -> None:
    """The prune's snapshot shows the newer checkpoints, which it keeps and the rewind
    deletes: committing both would leave the thread with neither. On the DeltaChannel graph
    the newer ones start from a snapshot, so the prune keeps none of the target's history."""
    app = GRAPHS[name]().compile(checkpointer=ours)
    await run_turns(app, "t", 4)
    kept = await newest_root_id(db, "t")
    before = await _stored(ours, db, "t")
    said = await _said(app, "t")
    await run_turns(app, "t", 4)
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        rewind = asyncio.create_task(arewind_thread(ours, config("t", kept)))
        await held.reached()
        prune = asyncio.create_task(ours.aprune(["t"]))
        await held.reached(waiting=2)
        await held.release()
        await rewind
        with pytest.raises(SerializationFailure):
            await prune

    assert await _stored(ours, db, "t") == before
    assert await _said(app, "t") == said


async def _keep_only_the_tips(
    saver: AsyncOpenPostgresCheckpointer, thread: str, *after: str
) -> int:
    """A prune whose policy keeps only the checkpoints ``after``."""
    return await saver._retain(thread, lambda _: {("", i) for i in after})


@pytest.mark.parametrize("rows", ["newer", "older"])
async def test_a_prune_that_shares_no_deleted_row_with_a_rewind_still_cannot_undo_it(
    ours: AsyncOpenPostgresCheckpointer, db: str, rows: str
) -> None:
    """A thread of the target and one newer checkpoint: the rewind deletes the one, the
    prune the other, and neither statement meets the other's rows but for the hold."""
    # "older": the prune keeps the target as well, and only cuts its ancestors off
    target, newest = ("c01", "c02") if rows == "newer" else ("c03", "c04")
    await grow(ours, "t", 2 if rows == "newer" else 4)
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        rewind = asyncio.create_task(arewind_thread(ours, config("t", target)))
        await held.reached()
        kept = (newest,) if rows == "newer" else (target, newest)
        prune = asyncio.create_task(_keep_only_the_tips(ours, "t", *kept))
        await held.reached(waiting=2)
        await held.release()
        await rewind
        with pytest.raises(SerializationFailure):
            await prune

    got = await ours.aget_tuple(config("t"))
    assert got is not None
    assert got.checkpoint["id"] == target
    assert await _unread_rows(db, "t") == []


@pytest.mark.parametrize("name", ["plain", "delta"])
async def test_a_rewind_behind_a_prune_that_took_its_target_deletes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str, name: str
) -> None:
    app = GRAPHS[name]().compile(checkpointer=ours)
    await run_turns(app, "t", 8)  # past a snapshot of every DeltaChannel
    target = (await root_ids(db, "t"))[1]
    said = await _contents(app, "t")
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        prune = asyncio.create_task(ours.aprune(["t"]))
        await held.reached()
        rewind = asyncio.create_task(arewind_thread(ours, config("t", target)))
        await held.reached(waiting=2)
        await held.release()
        await prune
        with pytest.raises(SerializationFailure, match="can be retried"):
            await rewind

    pruned = await _stored(ours, db, "t")
    with pytest.raises(LookupError):  # the retry says why it cannot go there
        await arewind_thread(ours, config("t", target))
    assert await _stored(ours, db, "t") == pruned
    assert await _contents(app, "t") == said


async def test_a_delete_that_commits_first_leaves_nothing_to_rewind(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        delete = asyncio.create_task(ours.adelete_thread("t"))
        await held.reached()
        rewind = asyncio.create_task(arewind_thread(ours, config("t", "c02")))
        await held.reached(waiting=2)
        await held.release()
        await delete
        with pytest.raises(LookupError):
            await rewind

    assert set((await counts(db, "t")).values()) == {0}
    assert await head_row(db, "t") is None


async def test_a_delete_that_comes_second_deletes_the_rewound_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        rewind = asyncio.create_task(arewind_thread(ours, config("t", "c02")))
        await held.reached()
        delete = asyncio.create_task(ours.adelete_thread("t"))
        await held.reached(waiting=2)
        await held.release()
        await asyncio.gather(rewind, delete)

    assert set((await counts(db, "t")).values()) == {0}
    assert await head_row(db, "t") is None


async def test_a_fork_copies_the_thread_from_before_or_after_the_rewind(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 4)
    await install_barrier(db, "checkpoints", "first")
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        # a fork that has read the source, and one that starts before the rewind commits
        first = asyncio.create_task(
            afork_thread(ours, "t", "first", checkpoint_id="c04")
        )
        await held.reached()
        rewind = asyncio.create_task(arewind_thread(ours, config("t", "c02")))
        await held.reached(waiting=2)
        await afork_thread(ours, "t", "during", checkpoint_id="c04")
        await held.release()
        await asyncio.gather(first, rewind)
    with pytest.raises(LookupError):
        await afork_thread(ours, "t", "after", checkpoint_id="c04")

    assert await all_read_back(ours, "t") == 2
    assert await all_read_back(ours, "first") == 4
    assert await all_read_back(ours, "during") == 4


async def test_two_rewinds_of_one_thread_run_one_after_the_other(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 4)
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        deeper = asyncio.create_task(arewind_thread(ours, config("t", "c01")))
        await held.reached()
        other = asyncio.create_task(arewind_thread(ours, config("t", "c03")))
        await held.reached(waiting=2)
        await held.release()
        await deeper
        with pytest.raises(LookupError):
            await other

    assert await all_read_back(ours, "t") == 1


# ──────────────────────────── stored values and patches ─────────────────────────────


async def test_a_patch_keeps_the_full_copy_a_deleted_checkpoint_stored(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A run on a lagging clock saves a lower id after a higher one, and its patch rests on
    the full copy that one stored."""
    await put_step(ours, config("t"), 9, step_value(9))
    await put_step(ours, config("t", "c09"), 4, step_value(4))
    assert ("", "m", "04", "09") in [
        (ns, ch, v, base) for ns, ch, v, _, base in await blob_rows(db, "t")
    ]

    await arewind_thread(ours, config("t", "c04"))

    assert await all_read_back(ours, "t") == 1
    assert [r[2] for r in await blob_rows(db, "t")] == ["04", "09"]
    assert await fetch(db, "SELECT parent_checkpoint_id FROM checkpoints") == [(None,)]


async def test_a_subgraph_checkpoint_goes_by_its_id_or_by_the_root_it_ran_from(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Ids are ordered within one process: a subgraph that ran on a lagging clock has one
    below the target's. And an update of a subgraph's state names the old root."""
    await grow(ours, "t", 3)
    for checkpoint_id, root in {
        "a1": "c01",  # before the target
        "a2": "c02",  # the target's own next step
        "a3": "c03",
        "d1": "c01",  # an update, after everything
    }.items():
        await put_values(ours, "t", checkpoint_id, {"m": messages(30)}, ns="child")
        await execute(
            db,
            """UPDATE checkpoints SET metadata = jsonb_set(metadata, '{parents}',
                                                           jsonb_build_object('', %s::text))
               WHERE checkpoint_id = %s""",
            (root, checkpoint_id),
        )
    # stays: no deleted checkpoint went on from this one, so nothing says it came after
    await ours.aput_writes(
        config("t", "a1", checkpoint_ns="child"), [("m", "kept")], "task"
    )
    # a write whose checkpoint was never stored
    await ours.aput_writes(config("t", "c04"), [("m", "late")], "task")

    report = await arewind_thread(ours, config("t", "c02"))

    assert report == RewindReport(checkpoint_ids=("c03",), subgraph_checkpoints=3)
    left = await read_back(ours, "t")
    assert set(left) == {("", "c01"), ("", "c02"), ("child", "a1")}
    assert [w[1:] for w in left["child", "a1"][2]] == [("m", "kept")]
    assert await _unread_rows(db, "t") == []


async def test_a_saver_that_holds_a_deleted_full_copy_goes_on_after_the_rewind(
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    db: str,
) -> None:
    await grow(ours, "t", 1)
    await put_values(ours, "t", "c02", {"m": messages(200)}, parent="c01")
    held = await fresh_reader.aget_tuple(config("t"))  # caches c02's full copy
    assert held is not None

    await arewind_thread(ours, config("t", "c01"))
    run = await ours.aget_tuple(config("t"))
    assert run is not None
    await put_values(
        fresh_reader,
        "t",
        "c03",
        {"m": messages(201)},
        parent="c01",
    )

    got = await ours.aget_tuple(config("t"))
    assert got is not None
    assert got.checkpoint["channel_values"]["m"] == messages(201)
    assert await _unread_rows(db, "t") == []


async def test_rehydrate_then_upstream_read_a_rewound_thread(fresh_db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await grow(saver, "t", 5)
        await arewind_thread(saver, config("t", "c03"))
        await put_step(
            saver, await read_config(saver, "t"), 4, run_step := step_value(4)
        )

    await rehydrate(fresh_db)

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        listed = [t async for t in upstream.alist(config("t"))]
    assert [t.checkpoint["id"] for t in listed] == ["c04", "c03", "c02", "c01"]
    assert listed[0].checkpoint["channel_values"] == {"m": run_step}
    # the switch is on, and a rewind writes no row of ours: it still works
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await arewind_thread(saver, config("t", "c02"))
        assert await all_read_back(saver, "t") == 2


# ───────────────────────── threads upstream wrote, or a prune cut ─────────────────────────


@pytest.mark.parametrize("head", [True, False], ids=["backfilled-head", "no-head"])
async def test_every_thread_upstream_wrote_rewinds_to_each_of_its_checkpoints(
    upstream_written_db: UpstreamWrittenDb, head: bool
) -> None:
    uri = upstream_written_db.uri
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
        await ours.setup()
        threads = {t for t, ns, _ in upstream_written_db.checkpoints if ns == ""}
        for thread in sorted(threads):
            if not head:
                await execute(
                    uri, "DELETE FROM opc_thread_head WHERE thread_id = %s", (thread,)
                )
            for checkpoint_id in (await root_ids(uri, thread))[::-1]:
                stale = await read_config(ours, thread)
                await arewind_thread(ours, config(thread, checkpoint_id))

                assert await _unread_rows(uri, thread) == []
                listed = [t async for t in ours.alist(config(thread))]
                assert listed[0].checkpoint["id"] == checkpoint_id
                for t in listed:
                    assert (
                        t.checkpoint
                        == upstream_written_db.checkpoints[checkpoint_key(t)].checkpoint
                    )
                with pytest.raises(ThreadConflictError):
                    await put_checkpoint(ours, stale, "ffff")


@pytest.mark.parametrize("durability", ["async", "exit"])
async def test_a_checkpoint_whose_delta_history_was_pruned_is_refused(
    ours: AsyncOpenPostgresCheckpointer, db: str, durability: str
) -> None:
    """A prune keeps it for a newer checkpoint, which reads less history than it does."""
    app = big_graph(delta=True).compile(checkpointer=ours)
    for turn in range(7):
        await app.ainvoke(
            user_message(f"turn {turn}"), config("t"), durability=durability
        )
    await ours.aprune(["t"])
    *older, newest = await root_ids(db, "t")
    assert older
    before = await _stored(ours, db, "t")
    said = await _contents(app, "t")

    with pytest.raises(CheckpointerError, match="was pruned"):
        await arewind_thread(ours, config("t", older[0]))

    assert await _stored(ours, db, "t") == before
    await arewind_thread(ours, config("t", newest))
    assert await _contents(app, "t") == said


class _Titled(TypedDict):
    messages: Annotated[
        list[Any], DeltaChannel(_MESSAGES_DELTA_REDUCER, snapshot_frequency=4)
    ]
    title: str


class _Logged(_Titled):
    log: Annotated[list[str], DeltaChannel(flatten_writes, snapshot_frequency=5)]


def _answer(_state: _Titled) -> dict[str, Any]:
    return {"messages": [("ai", "answer")]}


def _answer_and_log(state: _Logged) -> dict[str, Any]:
    return {**_answer(state), "log": ["answered"]}


def _title(state: _Titled) -> dict[str, Any]:
    return {"title": f"{len(state['messages'])} messages"}


def _titled_graph(schema: type[_Titled] = _Titled) -> Any:
    """Its last step leaves the messages alone. When the step before stored them whole, the
    last checkpoint names that value and still counts a step since it."""
    g: Any = StateGraph(schema)
    g.add_node("model", _answer if schema is _Titled else _answer_and_log)
    g.add_node("title", _title)
    g.add_edge(START, "model")
    g.add_edge("model", "title")
    g.add_edge("title", END)
    return g


async def test_a_turn_can_run_again_from_an_input_that_a_prune_left_whole(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The messages were stored whole in the turn before, whose last step left them alone.
    The input's checkpoint has that version, so it needs nothing the prune deleted."""
    app = _titled_graph().compile(checkpointer=ours)
    for text in ("one", "two", "three"):
        await app.ainvoke(user_message(text), config("t"))
    said = await _contents(app, "t")
    await ours.aprune(["t"])
    target, *_ = await root_ids(db, "t")
    kept = await app.aget_state(config("t", target))
    assert kept.next == (START,)
    assert [m.content for m in kept.values["messages"]] == said[:4]

    await arewind_thread(ours, config("t", target))

    assert await _contents(app, "t") == said[:4]
    await app.ainvoke(None, config("t"))
    assert await _contents(app, "t") == said


async def _going_on(app: Any, uri: str, thread: str) -> dict[str, tuple[Any, Any]]:
    """By root checkpoint: the state there, and the one a subgraph with a history of its
    own goes on from, which is its newest checkpoint before that."""
    children = await fetch(
        uri,
        """SELECT checkpoint_id FROM checkpoints
           WHERE thread_id = %s AND checkpoint_ns = 'child' ORDER BY checkpoint_id""",
        (thread,),
    )
    states: dict[str, tuple[Any, Any]] = {}
    for root in await root_ids(uri, thread):
        child = max((i for (i,) in children if i < root), default=None)
        state = await app.aget_state(config(thread, root))
        own = child and await app.aget_state(
            config(thread, child, checkpoint_ns="child")
        )
        states[root] = (state.values, own and (child, own.values))
    return states


@pytest.mark.parametrize(
    "build",
    [
        lambda: _titled_graph(_Logged),  # one can be whole where the other is cut
        _with_child(_titled_graph(), checkpointer=True),
    ],
    ids=["two-channels", "own-history-subgraph"],
)
async def test_after_a_prune_only_checkpoints_that_read_as_before_are_rewound_to(
    ours: AsyncOpenPostgresCheckpointer, db: str, build: Callable[[], Any]
) -> None:
    app = build().compile(checkpointer=ours)
    whole: list[bool] = []
    # each cuts the history at another step
    for turns, keep_last in itertools.product(range(2, 8), (1, 3, 4)):
        thread = f"t{turns}-{keep_last}"
        await run_turns(app, thread, turns)
        before = await _going_on(app, db, thread)
        await ours.aprune([thread], keep_last=keep_last)
        for root, state in (await _going_on(app, db, thread)).items():
            rewind = arewind_thread(ours, config(thread, root), dry_run=True)
            whole.append(state == before[root])
            if whole[-1]:
                await rewind
            else:
                with pytest.raises(CheckpointerError, match="was pruned"):
                    await rewind
    assert set(whole) == {True, False}


@pytest.mark.parametrize(
    "loss",
    [
        "DELETE FROM checkpoint_blobs WHERE version = '01'",  # the patch's base
        "DELETE FROM checkpoint_blobs WHERE version = '02'",
        # what older releases of upstream store for a version without a value
        "UPDATE checkpoint_blobs SET type = 'empty', blob = NULL WHERE version = '02'",
    ],
    ids=["base", "value", "empty"],
)
async def test_a_stored_value_stands_in_for_the_history_only_while_it_reads(
    ours: AsyncOpenPostgresCheckpointer, db: str, loss: LiteralString
) -> None:
    await grow(ours, "t", 3, delta=True)
    await execute(  # as if the step after a snapshot left the channel alone
        db,
        """UPDATE checkpoints SET parent_checkpoint_id = NULL, metadata = metadata ||
             '{"counters_since_delta_snapshot": {"m": [0, 1]}}'
           WHERE checkpoint_id = 'c02'""",
    )
    assert ("", "m", "02", "opc:zstd-patch:msgpack", "01") in await blob_rows(db, "t")
    await arewind_thread(ours, config("t", "c02"), dry_run=True)

    # a key keeps a patch's base from being deleted, so only damage does it
    await execute(db, f"SET session_replication_role = replica; {loss}")

    with pytest.raises(CheckpointerError, match="was pruned"):
        await arewind_thread(ours, config("t", "c02"), dry_run=True)


@pytest.mark.parametrize("durability", ["async", "exit"])
async def test_a_subgraph_whose_own_history_was_thinned_away_is_not_reset(
    ours: AsyncOpenPostgresCheckpointer, db: str, durability: str
) -> None:
    app = GRAPHS["own-history-subgraph"]().compile(checkpointer=ours)
    for text in ("one", "two", "three"):
        await app.ainvoke(user_message(text), config("t"), durability=durability)
    target = (await root_ids(db, "t"))[-2 if durability == "exit" else -5]
    # what thinning leaves when the subgraph saved more than the root since the target
    await execute(
        db,
        """DELETE FROM checkpoints WHERE thread_id = 't' AND checkpoint_ns = 'child'
           AND checkpoint_id < %s""",
        (target,),
    )
    await ours.aprune(["t"], keep_last=100)
    await execute(
        db,
        """UPDATE checkpoints c SET parent_checkpoint_id = NULL
           WHERE thread_id = 't' AND checkpoint_ns = 'child' AND NOT EXISTS (
               SELECT 1 FROM checkpoints p WHERE p.thread_id = 't'
                 AND p.checkpoint_ns = 'child'
                 AND p.checkpoint_id = c.parent_checkpoint_id)""",
    )
    rows = await counts(db, "t")

    with pytest.raises(CheckpointerError, match="was pruned"):
        await arewind_thread(ours, config("t", target))

    assert await counts(db, "t") == rows


# ───────────────────────────── arguments, report, dry run ─────────────────────────────


@pytest.mark.parametrize(
    ("target", "error"),
    [
        (config("t", "c09"), LookupError),
        (config("nope", "c01"), LookupError),
        (config("t", "s1"), LookupError),  # a subgraph's id is not a root checkpoint's
        (config("t"), ValueError),
        (config("t", "s1", checkpoint_ns="child"), ValueError),
    ],
    ids=["checkpoint", "thread", "subgraph-id", "no-id", "subgraph-config"],
)
async def test_a_config_that_names_no_root_checkpoint_changes_nothing(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    target: RunnableConfig,
    error: type[Exception],
) -> None:
    await grow(ours, "t", 3)
    await put_values(ours, "t", "s1", {}, ns="child")
    before = await _stored(ours, db, "t")
    heads = await fetch(db, "SELECT * FROM opc_thread_head")

    with pytest.raises(error):
        await arewind_thread(ours, target)

    assert await _stored(ours, db, "t") == before
    assert await fetch(db, "SELECT * FROM opc_thread_head") == heads


async def test_a_dry_run_reports_what_the_rewind_then_deletes_and_changes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = GRAPHS["own-history-delta-subgraph"]().compile(checkpointer=ours)
    await run_turns(app, "t", 1)
    kept = await newest_root_id(db, "t")
    run = await read_config(ours, "t")
    await run_turns(app, "t", 1)
    before = await _stored(ours, db, "t")
    heads = await fetch(db, "SELECT * FROM opc_thread_head")

    planned = await arewind_thread(ours, run, dry_run=True)

    assert await _stored(ours, db, "t") == before
    assert await fetch(db, "SELECT * FROM opc_thread_head") == heads
    ids = await root_ids(db, "t")
    assert planned.checkpoint_ids == tuple(ids[ids.index(kept) + 1 :][::-1])
    assert planned.subgraph_checkpoints == 3
    assert await arewind_thread(ours, run) == planned
    assert await arewind_thread(ours, run) == RewindReport((), 0)


async def test_a_rewound_thread_expires_as_any_other(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    await execute(
        db, "UPDATE opc_thread_head SET touched_at = now() - interval '1 day'"
    )

    await arewind_thread(ours, config("t", "c01"))

    assert (await ours.asweep_expired(timedelta(hours=1))).swept == 0
    assert (await ours.asweep_expired(timedelta(0))).swept == 1
    assert set((await counts(db, "t")).values()) == {0}


async def test_the_sync_rewind_does_what_the_async_one_does(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = _interrupt_graph().compile(checkpointer=ours)
    await app.ainvoke(user_message("hi"), config("t"))
    asked = await newest_root_id(db, "t")
    await app.ainvoke(Command(resume="yes"), config("t"))
    await ours.acopy_thread("t", "sync")

    report = await arewind_thread(ours, config("t", asked))

    def rewind() -> tuple[RewindReport, RewindReport]:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            planned = rewind_thread(saver, config("sync", asked), dry_run=True)
            return planned, rewind_thread(saver, config("sync", asked))

    assert await asyncio.to_thread(rewind) == (report, report)
    assert await read_back(ours, "sync") == await read_back(ours, "t")
    assert await counts(db, "sync") == await counts(db, "t")
