"""``ext.alist_interrupted_threads`` and ``ext.aget_thread_statuses`` equal what the graph's
own ``aget_state`` says of each thread.

The oracle is ``aget_state(...).interrupts`` and the errors of its ``.tasks``, read through a
compiled graph; it never reads the SQL. Each scenario is driven one input at a time and
checked after every one, on threads written by upstream's saver and by ours, in every
``durability`` mode.
"""

from __future__ import annotations

import asyncio
import contextlib
import operator
from itertools import product
from typing import TYPE_CHECKING, Annotated, Any, LiteralString, TypedDict, cast

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.func import entrypoint, task
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from psycopg import AsyncConnection, sql

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    aio,
    alist_threads,
)
from open_postgres_checkpointer.ext import (
    InterruptedThread,
    ThreadStatus,
    aget_thread_statuses,
    alist_interrupted_threads,
    get_thread_statuses,
    list_interrupted_threads,
)
from open_postgres_checkpointer.ext import _sql as ext_sql

from .conftest import counted_saver

if TYPE_CHECKING:
    from collections.abc import Callable

    from langchain_core.runnables import RunnableConfig
    from langgraph.types import StateSnapshot

pytestmark = pytest.mark.integration


class _Log(TypedDict):
    log: Annotated[list[str], operator.add]


def _ask(state: _Log) -> dict[str, list[str]]:
    return {"log": [interrupt("ask")]}


def _ask_twice(state: _Log) -> dict[str, list[str]]:
    return {"log": [interrupt("first"), interrupt("second")]}


def _ask_a(state: _Log) -> dict[str, list[str]]:
    return {"log": [interrupt("a")]}


def _ask_b(state: _Log) -> dict[str, list[str]]:
    return {"log": [interrupt("b")]}


def _ask_and_return_nothing(state: _Log) -> None:
    interrupt("silent")


def _answer(state: _Log) -> dict[str, list[str]]:
    return {"log": ["ok"]}


def _fail(state: _Log) -> None:
    msg = "boom"
    raise ValueError(msg)


def _ask_then_fail(state: _Log) -> None:
    interrupt("before the error")
    _fail(state)


def _graph(*nodes: Any, error_handler: Any = None) -> Any:
    """``nodes`` side by side, each run once."""
    g: Any = StateGraph(_Log)
    for i, node in enumerate(nodes):
        g.add_node(f"n{i}", node, error_handler=error_handler)
        g.add_edge(START, f"n{i}")
        g.add_edge(f"n{i}", END)
    return g


def _answer_one(value: str) -> Callable[[StateSnapshot], Command[Any]]:
    """Resume only the interrupt that asks ``value``."""
    return lambda state: Command(
        resume={next(i.id for i in state.interrupts if i.value == value): "yes"}
    )


_START: dict[str, list[str]] = {"log": ["go"]}
_RESUME: Command[Any] = Command(resume="yes")

# name -> (graph, compile options, inputs in order, what waits after each input)
_SCENARIOS: dict[str, tuple[Any, dict[str, Any], list[Any], list[set[str]]]] = {
    "one": (_graph(_ask), {}, [_START, _RESUME], [{"ask"}, set()]),
    "two in a node": (
        _graph(_ask_twice),
        {},
        [_START, _RESUME, _RESUME],
        [{"first"}, {"second"}, set()],
    ),
    "parallel, answered one by one": (
        _graph(_ask_a, _ask_b),
        {},
        [_START, _answer_one("a"), _answer_one("b")],
        [{"a", "b"}, {"b"}, set()],
    ),
    "parallel, one returns nothing": (
        _graph(_ask_a, _ask_and_return_nothing),
        {},
        [_START, _answer_one("silent")],
        [{"a", "silent"}, {"a"}],
    ),
    "beside a finished node": (_graph(_ask, _answer), {}, [_START], [{"ask"}]),
    "beside a failed node": (
        _graph(_ask, _ask_then_fail),
        {},
        [_START, _answer_one("before the error")],
        [{"ask", "before the error"}, {"ask", "before the error"}],
    ),
    "subgraph": (
        _graph(_graph(_ask).compile()),
        {},
        [_START, _RESUME],
        [{"ask"}, set()],
    ),
    "subgraph with its own history": (
        _graph(_graph(_ask).compile(checkpointer=True)),
        {},
        [_START, _RESUME],
        [{"ask"}, set()],
    ),
    "subgraph in a subgraph": (
        _graph(_graph(_graph(_ask).compile()).compile()),
        {},
        [_START, _RESUME],
        [{"ask"}, set()],
    ),
    "parallel in a subgraph": (
        _graph(_graph(_ask_a, _ask_b).compile()),
        {},
        [_START, _answer_one("a"), _answer_one("b")],
        [{"a", "b"}, {"b"}, set()],
    ),
    "failed": (_graph(_fail), {}, [_START], [set()]),
    "failed after the answer": (
        _graph(_ask_then_fail),
        {},
        [_START, _RESUME],
        [{"before the error"}, {"before the error"}],
    ),
    "static breakpoint": (
        _graph(_answer),
        {"interrupt_before": ["n0"]},
        [_START, None],
        [set(), set()],
    ),
    "new input instead of an answer": (
        _graph(_ask),
        {},
        [_START, _START],
        [{"ask"}, {"ask"}],
    ),
}


def _config(thread: str, **metadata: str) -> RunnableConfig:
    return {"configurable": {"thread_id": thread}, "metadata": metadata}


async def _listed(
    saver: AsyncOpenPostgresCheckpointer, **kwargs: Any
) -> list[InterruptedThread]:
    return [t async for t in alist_interrupted_threads(saver, **kwargs)]


def _names(threads: list[InterruptedThread]) -> list[str]:
    return [t.config.get("configurable", {})["thread_id"] for t in threads]


async def _check(
    reader: AsyncOpenPostgresCheckpointer,
    state: StateSnapshot,
    thread: str,
) -> ThreadStatus:
    """Both functions say of ``thread`` what ``state``, the graph's own, says."""
    status = (await aget_thread_statuses(reader, [thread]))[thread]
    assert status.interrupted == bool(state.interrupts)
    assert status.errored == any(task.error is not None for task in state.tasks)
    checkpoint_id = state.config.get("configurable", {})["checkpoint_id"]
    assert status.config == {
        "configurable": {
            "thread_id": thread,
            "checkpoint_ns": "",
            "checkpoint_id": checkpoint_id,
        }
    }
    assert (status.metadata, status.created_at) == (state.metadata, state.created_at)

    # each interrupt once, although a `@task` and its caller both store it
    listed = [t for t in await _listed(reader) if _names([t]) == [thread]]
    if not state.interrupts:
        assert listed == []
        return status
    (entry,) = listed
    assert sorted(entry.interrupts, key=lambda i: i.id) == sorted(
        state.interrupts, key=lambda i: i.id
    )
    assert (entry.config, entry.metadata, entry.created_at) == (
        status.config,
        status.metadata,
        status.created_at,
    )
    return status


async def test_a_second_question_replaces_the_one_upstreams_run_stored(db: str) -> None:
    """A chat upstream left at a question goes on under our saver: the node's next
    question takes the stored place of the first, or the thread shows an answered one."""
    builder = _graph(_ask_twice)
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as ours,
        AsyncPostgresSaver.from_conn_string(db) as upstream,
    ):
        await builder.compile(checkpointer=upstream).ainvoke(_START, _config("t"))
        app = builder.compile(checkpointer=ours)

        await app.ainvoke(_RESUME, _config("t"))

        state = await app.aget_state(_config("t"))
    assert [i.value for i in state.interrupts] == ["second"]


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("writer", ["ours", "upstream"])
async def test_both_equal_aget_state_after_every_step(
    db: str, writer: str, durability: str
) -> None:
    errored: set[str] = set()
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as ours,
        AsyncPostgresSaver.from_conn_string(db) as upstream,
    ):
        for name, (builder, options, inputs, waiting) in _SCENARIOS.items():
            app = builder.compile(
                checkpointer=ours if writer == "ours" else upstream, **options
            )
            for given, values in zip(inputs, waiting, strict=True):
                step = (
                    given(await app.aget_state(_config(name)))
                    if callable(given)
                    else given
                )
                try:
                    await app.ainvoke(step, _config(name), durability=durability)
                except ValueError as e:
                    assert str(e) == "boom"  # noqa: PT017 -- only some steps fail
                state = await app.aget_state(_config(name))
                # the scenario is what its name says, so the comparison is not vacuous
                assert {i.value for i in state.interrupts} == values, name
                if (await _check(ours, state, name)).errored:
                    errored.add(name)
    assert errored == {"failed", "failed after the answer", "beside a failed node"}


@task
def _ask_in_task(question: str) -> str:
    return interrupt(question)


@task
def _ask_in_nested_task(question: str) -> str:
    return _ask_in_task(question).result()


@task
def _fail_in_task() -> None:
    msg = "boom"
    raise ValueError(msg)


def _calls_one(state: _Log) -> dict[str, list[str]]:
    return {"log": [_ask_in_task("ask").result()]}


def _calls_nested(state: _Log) -> dict[str, list[str]]:
    return {"log": [_ask_in_nested_task("ask").result()]}


def _calls_three_at_once(state: _Log) -> dict[str, list[str]]:
    calls = [_ask_in_task(question) for question in "abc"]
    return {"log": [call.result() for call in calls]}


def _catches_a_failure(state: _Log) -> dict[str, list[str]]:
    with contextlib.suppress(ValueError):
        _fail_in_task().result()
    return {"log": [interrupt("ask")]}


def _calls_a_failure(state: _Log) -> None:
    _fail_in_task().result()


# name -> (what calls the tasks, the question that waits after each input). Each input after
# the first answers that question. Parallel questions wait one at a time, as for `aget_state`.
_TASK_SCENARIOS: dict[str, tuple[Any, list[str | None]]] = {
    "one": (_calls_one, ["ask", None]),
    "nested": (_calls_nested, ["ask", None]),
    "parallel": (_calls_three_at_once, ["a", "b", "c", None]),
    "caught failure": (_catches_a_failure, ["ask", None]),
    "failure": (_calls_a_failure, [None]),
}


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("writer", ["ours", "upstream"])
@pytest.mark.parametrize("caller", ["node", "entrypoint"])
async def test_both_equal_aget_state_when_tasks_call_tasks(
    db: str, writer: str, durability: str, caller: str
) -> None:
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as ours,
        AsyncPostgresSaver.from_conn_string(db) as upstream,
    ):
        saver = ours if writer == "ours" else upstream
        for name, (function, waiting) in _TASK_SCENARIOS.items():
            app: Any = (
                _graph(function).compile(checkpointer=saver)
                if caller == "node"
                else cast("Any", entrypoint)(checkpointer=saver)(function)
            )
            step: Any = _START
            for i, question in enumerate(waiting):
                try:
                    await app.ainvoke(step, _config(name), durability=durability)
                except ValueError as e:
                    assert str(e) == "boom"  # noqa: PT017 -- only one scenario fails
                state = await app.aget_state(_config(name))
                shown = [q.value for q in state.interrupts]
                assert shown == ([question] if question else []), (name, i)
                status = await _check(ours, state, name)
                assert status.errored == (name == "failure"), (name, i)
                step = Command(resume={q.id: "yes" for q in state.interrupts})


def _stops_at_a_no(state: _Log) -> dict[str, list[str]]:
    first, second = _ask_in_task("a"), _ask_in_task("b")
    if first.result() == "no":
        return {"log": ["stopped"]}
    return {"log": [first.result(), second.result()]}


@pytest.mark.parametrize(
    ("beside", "durability"),
    [
        *product(["nothing", "a waiting node"], ["sync", "async", "exit"]),
        # its failure waits for a stored write, which `exit` stores only at the end
        *product(["a failing node"], ["sync", "async"]),
    ],
)
@pytest.mark.parametrize("writer", ["ours", "upstream"])
async def test_a_question_whose_caller_has_finished_does_not_wait(
    db: str, writer: str, beside: str, durability: str
) -> None:
    """The caller asked two at once and returned after the first answer: the second is still
    stored, and answering it would do nothing."""
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as ours,
        AsyncPostgresSaver.from_conn_string(db) as upstream,
    ):
        saver = ours if writer == "ours" else upstream

        # the questions `a` and `b` and the caller's own copy of `a`
        channel, count = "__interrupt__", 3

        async def fail_once_stored(state: _Log) -> None:
            async with asyncio.timeout(20):
                while True:
                    saved = await ours.aget_tuple(_config("t"))
                    writes = (saved and saved.pending_writes) or []
                    if [w[1] for w in writes].count(channel) == count:
                        _fail(state)
                    await asyncio.sleep(0.01)

        app: Any
        if beside == "nothing":
            app = cast("Any", entrypoint)(checkpointer=saver)(_stops_at_a_no)
        else:
            other = fail_once_stored if beside == "a failing node" else _ask
            app = _graph(_stops_at_a_no, other).compile(checkpointer=saver)

        async def run(step: Any) -> StateSnapshot:
            with (
                pytest.raises(ValueError, match="boom")
                if beside == "a failing node"
                else contextlib.nullcontext()
            ):
                await app.ainvoke(step, _config("t"), durability=durability)
            return await app.aget_state(_config("t"))

        state = await run(_START)
        (question,) = [q for q in state.interrupts if q.value == "a"]
        channel, count = "log", 1
        state = await run(Command(resume={question.id: "no"}))
        waits = ["ask"] if beside == "a waiting node" else []
        assert [q.value for q in state.interrupts] == waits
        status = await _check(ours, state, "t")
        assert status.interrupted == bool(waits)


@pytest.mark.parametrize("durability", ["sync", "async"])
async def test_an_answered_node_beside_a_failed_one_no_longer_waits(
    ours: AsyncOpenPostgresCheckpointer, durability: str
) -> None:
    """Its interrupt is still stored, on a checkpoint where nothing waits. The node beside it
    fails only once the other's write is stored, so that write is never cancelled."""
    stored = "__interrupt__"

    async def fail(state: _Log) -> None:
        async with asyncio.timeout(20):
            while True:
                saved = await ours.aget_tuple(_config("t"))
                if saved and stored in {w[1] for w in saved.pending_writes or []}:
                    _fail(state)
                await asyncio.sleep(0.01)

    app = _graph(_ask, fail).compile(checkpointer=ours)
    with pytest.raises(ValueError, match="boom"):
        await app.ainvoke(_START, _config("t"), durability=durability)
    status = await _check(ours, await app.aget_state(_config("t")), "t")
    assert (status.interrupted, status.errored) == (True, True)

    stored = "log"
    with pytest.raises(ValueError, match="boom"):
        await app.ainvoke(_RESUME, _config("t"), durability=durability)
    status = await _check(ours, await app.aget_state(_config("t")), "t")
    assert (status.interrupted, status.errored) == (False, True)


async def test_an_interrupt_in_an_error_handler_is_listed_though_aget_state_omits_it(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """The one difference from ``aget_state``, whose tasks leave out a node's error handler.
    The handler does wait: the answer lets the run finish."""

    def handler(state: _Log) -> dict[str, list[str]]:
        return {"log": [interrupt("handle?")]}

    app = _graph(_fail, error_handler=handler).compile(checkpointer=ours)
    await app.ainvoke(_START, _config("t"))
    assert (await app.aget_state(_config("t"))).interrupts == ()
    (entry,) = await _listed(ours)
    assert [i.value for i in entry.interrupts] == ["handle?"]
    status = (await aget_thread_statuses(ours, ["t"]))["t"]
    assert (status.interrupted, status.errored) == (True, True)

    done = await app.ainvoke(_RESUME, _config("t"))
    assert done == {"log": ["go", "yes"]}
    assert await _listed(ours) == []


async def test_a_failed_task_with_a_handler_has_not_finished(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """It stores `__error_source_node__` under a non-negative index, as a finished task
    stores its output, so its own interrupt still counts, as in ``aget_state``."""

    def handler(state: _Log) -> None:
        msg = "handler failed"
        raise ValueError(msg)

    app = _graph(_ask_then_fail, error_handler=handler).compile(checkpointer=ours)
    await app.ainvoke(_START, _config("t"))
    with pytest.raises(ValueError, match="handler failed"):
        await app.ainvoke(_RESUME, _config("t"))
    state = await app.aget_state(_config("t"))
    assert [i.value for i in state.interrupts] == ["before the error"]
    assert (await _check(ours, state, "t")).errored


async def test_an_answered_thread_stays_listed_until_its_node_finishes(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    answered, go = asyncio.Event(), asyncio.Event()

    async def node(state: _Log) -> dict[str, list[str]]:
        answer = interrupt("ask")
        answered.set()
        await go.wait()
        return {"log": [answer]}

    app = _graph(node).compile(checkpointer=ours)
    await app.ainvoke(_START, _config("t"))
    run = asyncio.create_task(app.ainvoke(_RESUME, _config("t")))
    await answered.wait()
    state = await app.aget_state(_config("t"))
    assert state.interrupts
    assert (await _check(ours, state, "t")).interrupted
    go.set()
    await run
    assert not (await _check(ours, await app.aget_state(_config("t")), "t")).interrupted


async def test_large_interrupts_stored_compressed_are_read_back(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    question = {"document": "word " * 20_000}

    def node(state: _Log) -> dict[str, list[str]]:
        return {"log": [interrupt(question)]}

    app = _graph(node).compile(checkpointer=ours)
    await app.ainvoke(_START, _config("t"))
    async with await AsyncConnection.connect(db) as conn:
        cur = await conn.execute(
            "SELECT type FROM checkpoint_writes WHERE channel = '__interrupt__'"
        )
        assert [r[0].startswith("opc:") for r in await cur.fetchall()] == [True]
    (entry,) = await _listed(ours)
    assert [i.value for i in entry.interrupts] == [question]


async def test_listing_pages_and_filters_as_alist_threads_does(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    asks, answers = (
        _graph(node).compile(checkpointer=ours) for node in (_ask, _answer)
    )
    for i in range(12):
        app = answers if i % 3 == 0 else asks
        await app.ainvoke(_START, _config(f"t{i}", tenant="ab"[i % 2]))
    # a copy keeps its checkpoint ids: its entry ties with its source's
    await ours.acopy_thread("t4", "t4-copy")

    statuses = await aget_thread_statuses(ours, [f"t{i}" for i in range(12)])
    waiting = {t for t, s in statuses.items() if s.interrupted} | {"t4-copy"}
    assert waiting == {f"t{i}" for i in range(12) if i % 3} | {"t4-copy"}

    monkeypatch.setattr(aio, "_LIST_PAGE_SIZE", 2)  # a call spans many statements
    for wanted in (None, {}, {"tenant": "a"}, {"tenant": "b"}, {"tenant": "c"}):
        want = [
            i.config.get("configurable", {})["thread_id"]
            async for i in alist_threads(ours, filter=wanted)
        ]
        want = [t for t in want if t in waiting]
        assert _names(await _listed(ours, filter=wanted)) == want
        for size in (1, 3):
            got: list[str] = []
            before: RunnableConfig | None = None
            while page := await _listed(ours, filter=wanted, before=before, limit=size):
                assert len(page) <= size
                got += _names(page)
                before = page[-1].config
            assert got == want, (wanted, size)


async def test_statuses_take_one_statement_and_omit_missing_threads(db: str) -> None:
    async with counted_saver(db) as (saver, statements):
        app = _graph(_ask).compile(checkpointer=saver)
        for thread in ("x", "y"):
            await app.ainvoke(_START, _config(thread))
        statements.rowcounts.clear()
        statuses = await aget_thread_statuses(saver, ["y", "gone", "x", "y"])
        assert statements.rowcounts == [2]
        assert list(statuses) == ["y", "x"]


async def test_the_sync_saver_reads_the_same(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = _graph(_ask).compile(checkpointer=ours)
    for i in range(3):
        await app.ainvoke(_START, _config(f"t{i}", tenant="ab"[i % 2]))
    listed = await _listed(ours, filter={"tenant": "a"})
    after_first = await _listed(ours, before=listed[0].config, limit=1)
    statuses = await aget_thread_statuses(ours, ["t0", "t1"])

    def read() -> tuple[Any, Any, Any]:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            return (
                list(list_interrupted_threads(saver, filter={"tenant": "a"})),
                list(list_interrupted_threads(saver, before=listed[0].config, limit=1)),
                get_thread_statuses(saver, ["t0", "t1"]),
            )

    assert len(listed) == 2
    assert await asyncio.to_thread(read) == (listed, after_first, statuses)


@pytest.mark.parametrize("analysed", [True, False], ids=["analysed", "never-analysed"])
async def test_both_find_rows_by_index_whatever_the_statistics(
    db: str, analysed: bool
) -> None:
    """10,000 threads of 5 root checkpoints, whose older ones hold 3 writes each; only the 5
    oldest threads wait. A listing reads no writes of the older checkpoints."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for table in ("checkpoints", "checkpoint_writes"):
            await conn.execute(
                sql.SQL("ALTER TABLE {} SET (autovacuum_enabled = false)").format(
                    sql.Identifier(table)
                )
            )
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
            SELECT 't' || t, '', lpad((t * 10 + i)::text, 8, '0'), '{"v": 4, "ts": "x"}'
            FROM generate_series(1, 10000) t, generate_series(1, 5) i;
            INSERT INTO checkpoint_writes (thread_id, checkpoint_ns, checkpoint_id, task_id,
                                           idx, channel, type, blob)
            SELECT 't' || t, '', lpad((t * 10 + i)::text, 8, '0'), 'task', k, 'log',
                   'msgpack', '\\x00'
            FROM generate_series(1, 10000) t, generate_series(1, 4) i,
                 generate_series(0, 2) k;
            INSERT INTO checkpoint_writes (thread_id, checkpoint_ns, checkpoint_id, task_id,
                                           idx, channel, type, blob)
            SELECT 't' || t, '', lpad((t * 10 + 5)::text, 8, '0'), 'task', -3,
                   '__interrupt__', 'msgpack', '\\x00'
            FROM generate_series(1, 5) t
            """
        )
        if analysed:
            await conn.execute("VACUUM ANALYZE checkpoints, checkpoint_writes")
        page = ext_sql.interrupted_threads_sql("TRUE").replace("%(limit)s", "$1")
        await conn.execute("PREPARE inbox (bigint) AS " + page)
        statuses = ext_sql.THREAD_STATUSES_SQL.replace("%(thread_ids)s", "$1").replace(
            "%(checkpoint_ns)s", "$2"
        )
        await conn.execute("PREPARE statuses (text[], text) AS " + statuses)
        # a page that compares rows pair by pair takes minutes: fail it instead
        await conn.execute("SET statement_timeout = '20s'")
        for mode in ("force_generic_plan", "force_custom_plan"):
            await conn.execute(
                sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
            )
            calls: tuple[tuple[LiteralString, int], ...] = (
                ("inbox (20)", 10_000),
                ("statuses (ARRAY['t1', 't2', 't9999'], '')", 3),
            )
            for call, threads in calls:
                cur = await conn.execute(
                    "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) EXECUTE " + call
                )
                lines = [str(r[0]) for r in await cur.fetchall()]
                plan = f"{mode}, {call}:\n" + "\n".join(lines)
                assert "Seq Scan" not in plan, plan
                # nested loops of key probes, never a join that compares rows pair by pair
                assert "Join Filter" not in plan, plan
                # the writes: one primary-key probe per thread
                (scan,) = [line for line in lines if "on checkpoint_writes" in line]
                assert "Index Scan using checkpoint_writes_pkey" in scan, plan
                assert f"loops={threads})" in scan, plan
                if call.startswith("inbox"):
                    # the search for a newer checkpoint: one probe per root checkpoint
                    (newer,) = [line for line in lines if "on checkpoints n" in line]
                    assert "using checkpoints_pkey" in newer, plan
                    assert f"loops={5 * threads})" in newer, plan
