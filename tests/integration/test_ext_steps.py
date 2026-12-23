# pyright: reportPrivateUsage=false
"""``ext.alist_steps`` (ADR-0072) gives the tasks ``graph.aget_state_history`` gives.

The oracle is the graph's own history, read through the saver that wrote the thread, in the
root namespace and in every subgraph's. It never reads our SQL.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Annotated, Any, LiteralString, TypedDict, cast

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.func import entrypoint, task
from langgraph.graph import END, START, StateGraph
from langgraph.pregel.debug import map_task_result_writes
from langgraph.types import Command, Send, interrupt
from psycopg import AsyncConnection, sql

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    aio,
)
from open_postgres_checkpointer.ext import (
    Step,
    StepTask,
    alist_checkpoints,
    alist_steps,
    list_steps,
    steps,
)

from ._lifecycle import config, execute, rows_read
from .conftest import _subgraph_graph
from .test_ext_interrupts import _SCENARIOS, _TASK_SCENARIOS, _graph, _Log

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.types import StateSnapshot

pytestmark = pytest.mark.integration


def _join(state: list[str], writes: Sequence[list[str]]) -> list[str]:
    return [*state, *(line for w in writes for line in w)]


class _DeltaLog(TypedDict):
    log: Annotated[list[str], DeltaChannel(_join)]


@task
def _shout(text: str) -> str:
    return text + "!"


def _work(state: dict[str, str]) -> dict[str, list[str]]:
    return {"log": [state["x"]]}


def _fail(state: Any) -> None:
    msg = "boom"
    raise ValueError(msg)


def _handled(state: Any) -> dict[str, list[str]]:
    return {"log": ["handled"]}


def _plan(state: Any) -> dict[str, list[str]]:
    return {"log": ["plan"]}


def _sends(state: Any) -> list[Send]:
    return [Send("work", {"x": "1"}), Send("work", {"x": "2"})]


def _quiet(state: Any) -> None:
    return None


def _call(state: Any) -> dict[str, list[str]]:
    return {"log": [_shout("done").result()]}


def _every_kind(schema: type[Any]) -> Any:
    """One graph with every kind of task: a node that sends and one it sends to, one that
    returns nothing, one that fails and has a handler, and one that calls a `@task`. A comma
    in a name, because LangGraph joins a task's path with commas."""
    g: Any = StateGraph(schema)
    g.add_node("plan", _plan)
    g.add_node("work", _work)
    g.add_node("quiet", _quiet)
    g.add_node("fail", _fail, error_handler=_handled)
    g.add_node("call, then end", _call)
    g.add_edge(START, "plan")
    g.add_conditional_edges("plan", _sends, ["work"])
    g.add_edge("plan", "quiet")
    g.add_edge("plan", "fail")
    g.add_edge("work", "call, then end")
    g.add_edge("call, then end", END)
    return g


_INPUT = {"log": ["go"]}
# what LangGraph keeps beside a task's own writes, by its names for them
_CONTROL = {
    *("__error__", "__error_source_node__", "__interrupt__", "__resume__"),
    *("__no_writes__", "__pregel_tasks"),
}


def _question(state: Any) -> dict[str, list[str]]:
    return {"log": [interrupt("a"), interrupt("b")]}


def _asks_below(schema: type[Any]) -> Any:
    """A node, then a subgraph that does the same and asks two questions."""
    child: Any = StateGraph(schema)
    child.add_sequence([("plan", _plan), ("ask", _question)])
    child.add_edge(START, "plan")
    g: Any = StateGraph(schema)
    g.add_sequence([("plan", _plan), ("child", child.compile()), ("last", _plan)])
    g.add_edge(START, "plan")
    return g


async def _all(entries: AsyncIterator[Step]) -> list[Step]:
    return [e async for e in entries]


def _id(conf: RunnableConfig | None) -> str | None:
    return None if conf is None else conf.get("configurable", {}).get("checkpoint_id")


def _is_handler(entry: StepTask, tasks: Sequence[StepTask]) -> bool:
    return any(t.node == entry.node and t.error and t.id != entry.id for t in tasks)


def _same(app: Any, states: list[StateSnapshot], listed: list[Step]) -> int:
    """``listed`` says of every checkpoint what ``states``, the graph's own history, says.
    Returns how many tasks it compared."""
    channels = app.stream_channels_asis
    names = [channels] if isinstance(channels, str) else channels
    assert [
        (_id(s.config), _id(s.parent_config), s.metadata, s.created_at) for s in listed
    ] == [
        (_id(s.config), _id(s.parent_config), s.metadata, s.created_at) for s in states
    ]
    compared = 0
    for state, step in zip(states, listed, strict=True):
        ours = {t.id: t for t in step.tasks}
        assert len(ours) == len(step.tasks)
        for theirs in state.tasks:
            mine = ours.pop(theirs.id, None)
            if mine is None:  # nothing stored for it: it has not finished
                assert not theirs.result
                assert (theirs.error, theirs.interrupts) == (None, ())
                continue
            assert mine.node == (
                theirs.name
                if cast("tuple[Any, ...]", theirs.path)[0] == "__pregel_pull"
                else None
            )
            assert mine.error == theirs.error
            assert mine.interrupts == theirs.interrupts
            assert {c for c, _ in mine.writes}.isdisjoint(_CONTROL)
            written = map_task_result_writes(
                [(c, v) for c, v in mine.writes if c in names]
            )
            result = written.get(channels) if isinstance(channels, str) else written
            assert (result or None) == (theirs.result or None)
            compared += 1
        # what is left are the runs of error handlers, which the history does not show
        assert all(_is_handler(t, step.tasks) for t in ours.values()), ours
    return compared


async def _check(app: Any, reader: AsyncOpenPostgresCheckpointer, thread: str) -> int:
    """`_same`, in every namespace of ``thread``."""
    everywhere: RunnableConfig = {"configurable": {"thread_id": thread}}
    namespaces = {
        c.config.get("configurable", {})["checkpoint_ns"]
        async for c in alist_checkpoints(reader, everywhere)
    }
    assert "" in namespaces
    compared = 0
    for ns in namespaces:
        conf = config(thread, checkpoint_ns=ns)
        states = [s async for s in app.aget_state_history(conf)]
        # a subgraph's history is read through the subgraph, whose channels are its own
        graph = app
        for part in filter(None, ns.split("|")):
            graph = dict(graph.get_subgraphs()).get(part.partition(":")[0], graph)
        compared += _same(graph, states, await _all(alist_steps(reader, conf)))
    return compared


async def _drive(app: Any, thread: str, given: Any, durability: str) -> None:
    conf: RunnableConfig = {"configurable": {"thread_id": thread}}
    step = given(await app.aget_state(conf)) if callable(given) else given
    with contextlib.suppress(ValueError):  # only the scenarios that fail raise one
        await app.ainvoke(step, conf, durability=durability)


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("writer", ["ours", "upstream"])
async def test_the_tasks_are_those_of_the_state_history(
    db: str, writer: str, durability: str
) -> None:
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as ours,
        AsyncPostgresSaver.from_conn_string(db) as upstream,
    ):
        saver = ours if writer == "ours" else upstream
        compared: dict[str, int] = {}
        # interrupts, failures, breakpoints and subgraphs, checked after every input
        for name, (builder, options, inputs, _) in _SCENARIOS.items():
            app = builder.compile(checkpointer=saver, **options)
            for given in inputs:
                await _drive(app, name, given, durability)
                compared[name] = await _check(app, ours, name)
        for name, (function, waiting) in _TASK_SCENARIOS.items():
            for caller in ("node", "entrypoint"):
                thread = f"@task {name} from {caller}"
                app = (
                    _graph(function).compile(checkpointer=saver)
                    if caller == "node"
                    else cast("Any", entrypoint)(checkpointer=saver)(function)
                )
                step: Any = _INPUT
                for _ in waiting:
                    await _drive(app, thread, step, durability)
                    compared[thread] = await _check(app, ours, thread)
                    state = await app.aget_state(config(thread))
                    step = Command(resume={i.id: "yes" for i in state.interrupts})
        for name, builder, start in (
            ("every kind", _every_kind(_Log), _INPUT),
            ("every kind, delta", _every_kind(_DeltaLog), _INPUT),
            ("chat subgraph", _subgraph_graph(), {"messages": [("user", "hi")]}),
        ):
            app = builder.compile(checkpointer=saver)
            for _ in range(3):
                await _drive(app, name, start, durability)
            compared[name] = await _check(app, ours, name)
        for name, schema in (("asks", _Log), ("asks, delta", _DeltaLog)):
            app = _asks_below(schema).compile(checkpointer=saver)
            for given in (_INPUT, *[Command(resume="yes")] * 2) * 2:
                await _drive(app, name, given, durability)
                compared[name] = await _check(app, ours, name)

    assert compared["asks"] == compared["asks, delta"]
    if durability != "exit":
        assert all(compared.values()), compared
        assert compared["every kind"] == compared["every kind, delta"] == 3 * 7
        assert compared["chat subgraph"] == 3 * 4
    else:
        # only what stopped a run is stored
        assert compared["failed"] == compared["one"] == 1
        assert compared["beside a finished node"] == 2
        assert compared["every kind"] == compared["every kind, delta"] == 0


async def test_what_each_kind_of_task_looks_like(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """In absolute terms, so the comparison above cannot hide a shared misreading."""
    app = _every_kind(_Log).compile(checkpointer=ours)
    await app.ainvoke(_INPUT, config("t"))
    await app.aupdate_state(config("t"), {"log": ["edited"]}, as_node="call, then end")
    listed = await _all(alist_steps(ours, config("t")))

    def shape(step: Step) -> list[tuple[Any, ...]]:
        return [(t.node, t.writes, t.error, t.interrupts) for t in step.tasks]

    assert [(s.metadata.get("source"), shape(s)) for s in listed] == [
        ("update", []),
        ("loop", []),  # the end of the run, and what was edited
        ("loop", [("call, then end", (("log", ["done!"]),), None, ())]),
        (
            "loop",
            [
                ("fail", (), "ValueError('boom')", ()),
                ("fail", (("log", ["handled"]),), None, ()),
                ("quiet", (), None, ()),
                (None, (("log", ["1"]),), None, ()),
                (None, (("log", ["2"]),), None, ()),
            ],
        ),
        ("loop", [("plan", (("log", ["plan"]),), None, ())]),
        ("input", [("__start__", (("log", ["go"]),), None, ())]),
    ]


async def test_a_task_that_failed_and_then_succeeded_keeps_its_error(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    fails = [True]

    def flaky(state: _Log) -> dict[str, list[str]]:
        if fails.pop() if fails else False:
            _fail(state)
        return {"log": ["ok"]}

    app = _graph(flaky).compile(checkpointer=ours)
    await _drive(app, "t", _INPUT, "sync")
    await _drive(app, "t", None, "sync")
    assert await _check(app, ours, "t") == 2
    (_, ran, _) = await _all(alist_steps(ours, config("t")))
    ((node, writes, error),) = [(t.node, t.writes, t.error) for t in ran.tasks]
    assert (node, writes, error) == ("n0", (("log", ["ok"]),), "ValueError('boom')")


def _asks(state: Any) -> dict[str, list[str]]:
    return {"log": [interrupt("ok?")]}


def _waiting(saver: AsyncOpenPostgresCheckpointer) -> Any:
    g: Any = StateGraph(_Log)
    g.add_sequence([("plan", _plan), ("ask", _asks)])
    g.add_edge(START, "plan")
    return g.compile(checkpointer=saver)


async def test_an_edit_as_a_waiting_node_is_not_its_write(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """The one place where `aget_state_history` says something else of a stored task."""
    app = _waiting(ours)
    await app.ainvoke(_INPUT, config("t"))
    await app.aupdate_state(config("t"), {"log": ["edit"]}, as_node="ask")
    (_, theirs, *_) = [s async for s in app.aget_state_history(config("t"))]
    (edit, step, *_) = await _all(alist_steps(ours, config("t")))
    assert (edit.metadata.get("source"), edit.tasks) == ("update", ())
    ((their_task,), (task_,)) = theirs.tasks, step.tasks
    assert (task_.id, task_.node) == (their_task.id, "ask")
    assert their_task.result == {"log": ["edit"]}
    assert task_.writes == ()
    assert [i.value for i in task_.interrupts] == ["ok?"]


@pytest.mark.parametrize("how", ["resume", "goto"])
async def test_a_commands_update_is_in_no_step(
    ours: AsyncOpenPostgresCheckpointer, how: str
) -> None:
    """It is in the state. A resumed node is listed under the run that asked."""
    app = _waiting(ours)
    await app.ainvoke(_INPUT, {**config("t"), "metadata": {"run_id": "asked"}})
    command: Any = Command(update={"log": ["update"]}, **{how: "plan"})
    await app.ainvoke(command, {**config("t"), "metadata": {"run_id": "went on"}})
    assert "update" in (await app.aget_state(config("t"))).values["log"]
    listed = await _all(alist_steps(ours, config("t")))
    written = [v for s in listed for t in s.tasks for _, v in t.writes]
    assert ["update"] not in written
    assert [s.metadata.get("source") for s in listed].count("input") == 1
    if how == "resume":
        (ask,) = [(s, t) for s in listed for t in s.tasks if t.node == "ask"]
        assert ask[0].metadata.get("run_id") == "asked"
        assert ask[1].writes == (("log", ["plan"]),)
        assert [i.value for i in ask[1].interrupts] == ["ok?"]


async def test_exit_runs_leave_no_step_that_looks_like_a_real_one(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """On a `DeltaChannel` graph each files its writes under the checkpoint it started from.
    The first of them keeps its real path, also below a checkpoint `sync` wrote."""
    app = _every_kind(_DeltaLog).compile(checkpointer=ours)
    await app.ainvoke(_INPUT, config("t"), durability="sync")
    before = await _all(alist_steps(ours, config("t")))
    for _ in range(2):
        await app.ainvoke(_INPUT, config("t"), durability="exit")
    tip = await ours.aget_tuple(before[0].config)
    assert tip is not None
    assert tip.pending_writes, "the case this test is about"
    after = await _all(alist_steps(ours, config("t")))
    assert [s.tasks for s in after] == [(), ()] + [s.tasks for s in before]
    assert before[0].tasks == ()


@pytest.mark.parametrize("page_size", [2, 100])
async def test_the_arguments_and_configs_are_alist_checkpoints(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    page_size: int,
) -> None:
    for thread in ("t", "u"):
        app = _subgraph_graph().compile(checkpointer=ours)
        for turn in range(2):
            await app.ainvoke({"messages": [("user", str(turn))]}, config(thread))
    monkeypatch.setattr(aio, "_LIST_PAGE_SIZE", page_size)
    everywhere: RunnableConfig = {"configurable": {"thread_id": "t"}}
    whole = {str(s.config): s.tasks for s in await _all(alist_steps(ours, None))}
    middle = (await _all(alist_steps(ours, config("t"))))[3].config
    with OpenPostgresCheckpointer.from_conn_string(db) as sync_saver:
        for conf in (None, config("t"), everywhere, middle, config("nobody")):
            arguments: list[dict[str, Any]] = [
                {},
                {"limit": 0},
                {"limit": 3},
                {"before": middle},
                {"filter": {"source": "input"}, "limit": 1},
            ]
            for args in arguments:
                want = [c async for c in alist_checkpoints(ours, conf, **args)]
                got = await _all(alist_steps(ours, conf, **args))
                assert [
                    (s.config, s.parent_config, s.metadata, s.created_at) for s in got
                ] == [
                    (c.config, c.parent_config, c.metadata, c.created_at) for c in want
                ]
                assert [s.tasks for s in got] == [whole[str(s.config)] for s in got]
                assert list(list_steps(sync_saver, conf, **args)) == got
    assert sum(map(bool, whole.values())) == 16


def test_the_sync_saver_on_threads_it_wrote(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _every_kind(_Log).compile(checkpointer=saver)
        for _ in range(2):
            app.invoke(_INPUT, config("t"))
        states = list(app.get_state_history(config("t")))
        assert _same(app, states, list(list_steps(saver, config("t")))) == 2 * 7


async def test_no_channel_value_is_read(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = _every_kind(_Log).compile(checkpointer=ours)
    await app.ainvoke(_INPUT, config("t"))
    want = await _all(alist_steps(ours, config("t")))
    await execute(db, "DROP TABLE checkpoint_blobs, opc_blob_patch CASCADE")
    assert await _all(alist_steps(ours, config("t"))) == want


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
@pytest.mark.parametrize("analysed", ["never", "before it grew", "after"])
async def test_a_page_reads_only_its_own_writes(
    db: str, mode: str, analysed: str
) -> None:
    """A page of 100 checkpoints of a thread that has 4,000, each with 3 writes. Statistics from before
    it grew say that a thread has 3 writes in all, so any index on it looks as good."""
    statement: LiteralString = steps.STEP_WRITES_SQL
    for i, name in enumerate(("threads", "nss", "ids"), 1):
        statement = statement.replace(f"%({name})s", f"${i}")  # pyright: ignore[reportAssignmentType]
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            "ALTER TABLE checkpoint_writes SET (autovacuum_enabled = false)"
        )
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        insert = """
            INSERT INTO checkpoint_writes (thread_id, checkpoint_ns, checkpoint_id, task_id,
                                           idx, channel, type, blob, task_path)
            SELECT CASE WHEN %(long)s THEN 'long' ELSE 'short-' || i END, '',
                   lpad(i::text, 8, '0'), 'task', j, 'm', 'null', '', '~__pregel_pull, n'
            FROM generate_series(1, 4000) i, generate_series(0, 2) j
            """
        await conn.execute(insert, {"long": False})
        if analysed == "before it grew":
            await conn.execute("VACUUM ANALYZE checkpoint_writes")
        await conn.execute(insert, {"long": True})
        if analysed == "after":
            await conn.execute("VACUUM ANALYZE checkpoint_writes")
        await conn.execute(
            sql.SQL("PREPARE page (text[], text[], text[]) AS ") + sql.SQL(statement)
        )
        ids = ",".join(f"{i:08d}" for i in range(3001, 3101))
        cur = await conn.execute(
            sql.SQL(
                """EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE page (
                       array_fill('long'::text, array[100]), array_fill(''::text, array[100]),
                       string_to_array({}, ','))"""
            ).format(sql.Literal(ids))
        )
        row = await cur.fetchone()
    assert row is not None
    plan = row[0][0]["Plan"]
    assert plan["Actual Rows"] == 300
    assert rows_read(plan, "checkpoint_writes") == 300, plan
