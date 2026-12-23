"""``ext.alist_namespaces`` and ``ext.aget_branches`` against what ``alist`` and
``aget_tuple`` say about the same thread, on threads real graphs wrote."""

from __future__ import annotations

import operator
import re
import uuid
from collections import Counter
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Annotated, Any, LiteralString, TypedDict

import pytest
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send
from psycopg import AsyncConnection, sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    ThreadConflictError,
    aio,
)
from open_postgres_checkpointer.ext import (
    Branch,
    NamespaceInfo,
    afork_thread,
    aget_branches,
    alist_namespaces,
    get_branches,
    lineage,
    list_namespaces,
)

from ._lifecycle import config, execute, put_values, rows_read

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import BaseCheckpointSaver, CheckpointTuple

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


class _Log(TypedDict):
    log: Annotated[list[str], operator.add]


def _say(word: str) -> Any:
    def node(_state: _Log) -> dict[str, list[str]]:
        return {"log": [word]}

    return node


def _line(*nodes: tuple[str, Any]) -> Any:
    """An uncompiled graph running ``nodes`` one after the other."""
    g: Any = StateGraph(_Log)
    previous = START
    for name, node in nodes:
        g.add_node(name, node)
        g.add_edge(previous, name)
        previous = name
    g.add_edge(previous, END)
    return g


def _nested_graph() -> Any:
    """``plan`` sends three tasks to the subgraph ``child``, each of which calls the subgraph
    ``inner``; then ``children``, whose name starts like ``child``'s, and ``memory``, a
    subgraph with one history per thread."""
    inner = _line(("leaf", _say("leaf"))).compile()
    child = _line(("work", _say("work")), ("inner", inner)).compile()

    def fan_out(_state: _Log) -> list[Send]:
        return [Send("child", {"log": [f"task {i}"]}) for i in range(3)]

    g: Any = StateGraph(_Log)
    g.add_node("plan", _say("plan"))
    g.add_node("child", child)
    g.add_node("children", _line(("one", _say("one"))).compile())
    g.add_node("memory", _line(("recall", _say("recall"))).compile(checkpointer=True))
    g.add_edge(START, "plan")
    g.add_conditional_edges("plan", fan_out, ["child"])
    g.add_edge("child", "children")
    g.add_edge("children", "memory")
    g.add_edge("memory", END)
    return g


def _steps_graph() -> Any:
    return _line(("a", _say("a")), ("b", _say("b")), ("c", _say("c")))


def _conf(of: RunnableConfig | None) -> dict[str, Any]:
    assert of is not None
    return of.get("configurable", {})


def _id(of: RunnableConfig | None) -> str:
    return _conf(of)["checkpoint_id"]


async def _by_namespace(
    saver: BaseCheckpointSaver[Any], thread: str
) -> dict[str, list[CheckpointTuple]]:
    """The oracle's data: every checkpoint ``alist`` yields for ``thread``, by namespace."""
    out: dict[str, list[CheckpointTuple]] = {}
    async for t in saver.alist({"configurable": {"thread_id": thread}}):
        out.setdefault(_conf(t.config)["checkpoint_ns"], []).append(t)
    return out


def _expected_branches(
    tuples: Iterable[CheckpointTuple], latest_id: str
) -> dict[str, tuple[str | None, int, bool, Any, str]]:
    """The oracle: each tip's fork point, length, latest flag, metadata and time, from the
    set of ancestors of every tip and not by walking up to a checkpoint with two children."""
    by_id = {t.checkpoint["id"]: t for t in tuples}
    parents = {
        i: _id(t.parent_config) if t.parent_config else None for i, t in by_id.items()
    }

    def lineage_of(tip: str) -> list[str]:
        line: list[str] = []
        at: str | None = tip
        while at in by_id:
            line.append(at)
            at = parents[at]
        return line

    lines = {i: lineage_of(i) for i in by_id if i not in parents.values()}
    out: dict[str, tuple[str | None, int, bool, Any, str]] = {}
    for tip, line in lines.items():
        shared = {i for other, ids in lines.items() if other != tip for i in ids}
        own = [i for i in line if i not in shared]
        fork = next((i for i in line if i in shared), None)
        t = by_id[tip]
        out[tip] = (fork, len(own), tip == latest_id, t.metadata, t.checkpoint["ts"])
    return out


def _as_expected(
    branches: Iterable[Branch],
) -> dict[str, tuple[str | None, int, bool, Any, str]]:
    return {
        _id(b.config): (
            _id(b.forked_from) if b.forked_from else None,
            b.length,
            b.is_latest,
            b.metadata,
            b.created_at,
        )
        for b in branches
    }


async def _check_branches(
    saver: AsyncOpenPostgresCheckpointer, thread: str, ns: str = ""
) -> list[Branch]:
    """``aget_branches`` agrees with the oracle; returns the branches."""
    branches = await aget_branches(saver, config(thread, checkpoint_ns=ns))
    latest = await saver.aget_tuple(config(thread, checkpoint_ns=ns))
    assert latest is not None
    tuples = (await _by_namespace(saver, thread))[ns]
    assert _as_expected(branches) == _expected_branches(tuples, _id(latest.config))
    by_id = {t.checkpoint["id"]: t.config for t in tuples}
    listed = list(by_id)
    tips = [_id(b.config) for b in branches]
    assert tips == sorted(tips, key=listed.index)  # newest first, as alist orders ids
    for b in branches:
        for conf in filter(None, (b.config, b.forked_from)):
            assert (
                conf == by_id[_id(conf)]
            )  # with alist's fence token, on the root only
    return branches


async def _check_namespaces(
    saver: AsyncOpenPostgresCheckpointer, thread: str
) -> list[str]:
    """``alist_namespaces`` agrees with ``alist`` and ``aget_tuple``; returns the names."""
    infos = [i async for i in alist_namespaces(saver, thread)]
    names = [_conf(i.config)["checkpoint_ns"] for i in infos]
    assert len(set(names)) == len(names)
    assert set(names) == set(await _by_namespace(saver, thread))
    for info in infos:
        ns = _conf(info.config)["checkpoint_ns"]
        # alist's config, not aget_tuple's, whose token also names the read
        (latest,) = [
            t async for t in saver.alist(config(thread, checkpoint_ns=ns), limit=1)
        ]
        assert info.config == latest.config
        assert info.metadata == latest.metadata
        assert info.created_at == latest.checkpoint["ts"]
    return names


# ── namespaces ───────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("durability", ["async", "exit"])
async def test_namespaces_of_nested_and_fanned_out_subgraphs(
    ours: AsyncOpenPostgresCheckpointer, durability: Any
) -> None:
    app = _nested_graph().compile(checkpointer=ours)
    for thread in ("t", "other"):
        for _ in range(2):
            await app.ainvoke({"log": ["hi"]}, config(thread), durability=durability)

    names = await _check_namespaces(ours, "t")

    assert names[0] == ""
    assert "memory" in names
    if durability == "exit":
        return
    shapes = [re.sub(r":[0-9a-f-]{36}", ":*", n) for n in names]
    # two runs: three tasks each, and an inner call in each task
    assert Counter(shapes) == {
        "": 1,
        "child:*": 6,
        "child:*|inner:*": 6,
        "children:*": 2,
        "memory": 1,
    }


async def _names(
    saver: AsyncOpenPostgresCheckpointer, thread: str, **arguments: Any
) -> list[str]:
    return [
        _conf(i.config)["checkpoint_ns"]
        async for i in alist_namespaces(saver, thread, **arguments)
    ]


async def test_a_prefix_lists_one_call_and_what_it_called(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _nested_graph().compile(checkpointer=ours)
    await app.ainvoke({"log": ["hi"]}, config("t"))
    every = await _names(ours, "t")
    call = next(n for n in every if n.startswith("child:") and "|" not in n)

    assert len(await _names(ours, "t", prefix="child")) == 6
    assert len(await _names(ours, "t", prefix="children")) == 1
    below = await _names(ours, "t", prefix=call)
    assert below == [n for n in every if n == call or n.startswith(call + "|")]
    assert len(below) == 2


_LOCALES: dict[str, LiteralString] = {
    "C": "LOCALE 'C'",
    "en_US": "LOCALE 'en_US.utf8'",
    # punctuation is ignored until all else is equal: `child:b` sorts after `childa`
    "icu-shifted": "LOCALE 'C' LOCALE_PROVIDER icu ICU_LOCALE 'en-US-u-ka-shifted'",
}


@asynccontextmanager
async def _database_with(
    postgres_uri: str, locale: str
) -> AsyncGenerator[AsyncOpenPostgresCheckpointer]:
    name = f"collated_{uuid.uuid4().hex[:12]}"
    async with await AsyncConnection.connect(postgres_uri, autocommit=True) as admin:
        await admin.execute(
            sql.SQL("CREATE DATABASE {} TEMPLATE template0 {}").format(
                sql.Identifier(name), sql.SQL(_LOCALES[locale])
            )
        )
        try:
            async with AsyncOpenPostgresCheckpointer.from_conn_string(
                make_conninfo(postgres_uri, dbname=name)
            ) as saver:
                await saver.setup()
                yield saver
        finally:
            await admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )


_NAMES = [
    "",
    "child",
    "child:1",
    "child:1|1",
    "child:1|inner:2",
    "child:1|inner:2|leaf:3",
    "child:10",
    "child:b",
    "child|x:1",
    "childa",
    "childa:1",
    "children:1",
    "Child:1",
    "Child:b",
    "child_:1",
    "child%:1",
    "ch",
    "chïld:1",
    "z|child:1",
]


def _is_within(ns: str, prefix: str) -> bool:
    """The oracle: ``ns``, cut at some separator or not at all, is ``prefix``."""
    cuts = [m.start() for m in re.finditer(r"[|:]", ns)]
    return prefix == "" or ns == prefix or any(ns[:cut] == prefix for cut in cuts)


@pytest.mark.parametrize("locale", _LOCALES)
async def test_prefixes_and_pages_do_not_depend_on_the_collation(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch, locale: str
) -> None:
    async with _database_with(postgres_uri, locale) as saver:
        for ns in _NAMES:
            for i in range(2):
                await put_values(saver, "t", f"c{i}", {"m": i}, ns=ns)
        await put_values(saver, "u", "c0", {"m": 0}, ns="child:other-thread")

        every = await _check_namespaces(saver, "t")
        assert sorted(every) == sorted(_NAMES)
        if locale == "icu-shifted":  # else this locale tests nothing the others do not
            assert every.index("childa") < every.index("child:b")

        for prefix in [*_NAMES, "chil", "inner", "child:1|inner", "nope"]:
            expected = [n for n in every if _is_within(n, prefix)]
            assert await _names(saver, "t", prefix=prefix) == expected, prefix
            for limit in range(len(expected) + 2):
                got = await _names(saver, "t", prefix=prefix, limit=limit)
                assert got == expected[:limit], (prefix, limit)
            # the caller's pages, and the pager's own
            paged: list[str] = []
            after: RunnableConfig | None = None
            while page := await _names(saver, "t", prefix=prefix, limit=2, after=after):
                paged += page
                after = config("t", checkpoint_ns=page[-1])
            assert paged == expected, prefix
            with monkeypatch.context() as m:
                m.setattr(aio, "_LIST_PAGE_SIZE", 3)
                assert await _names(saver, "t", prefix=prefix) == expected, prefix


async def test_namespaces_deleted_between_pages_neither_skip_nor_repeat_another(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for i in range(9):
        await put_values(ours, "t", "c0", {"m": 0}, ns=f"n:{i}")
    monkeypatch.setattr(aio, "_LIST_PAGE_SIZE", 3)
    seen: list[str] = []
    async for info in alist_namespaces(ours, "t"):
        seen.append(_conf(info.config)["checkpoint_ns"])
        if len(seen) == 3:  # the cursor itself, one before it and one after it
            await execute(
                db,
                "DELETE FROM checkpoints WHERE checkpoint_ns IN ('n:1', 'n:2', 'n:4')",
            )
    assert seen == ["n:0", "n:1", "n:2", "n:3", "n:5", "n:6", "n:7", "n:8"]


# ── branches ─────────────────────────────────────────────────────────────────────────────


async def _history_ids(app: Any, thread: str) -> list[str]:
    return [_id(s.config) async for s in app.aget_state_history(config(thread))]


async def _forked_twice(app: Any, thread: str) -> None:
    """A run; a run from the middle of it; an edit in the middle of that one, run on."""
    await app.ainvoke({"log": ["first"]}, config(thread))
    middle = (await _history_ids(app, thread))[2]
    await app.ainvoke(None, config(thread, middle))
    middle_of_fork = (await _history_ids(app, thread))[1]
    edited = await app.aupdate_state(config(thread, middle_of_fork), {"log": ["edit"]})
    await app.ainvoke(None, edited)


async def test_branches_of_a_fork_of_a_fork(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _steps_graph().compile(checkpointer=saver)
    assert await aget_branches(saver, config("t")) == []
    await app.ainvoke({"log": ["first"]}, config("t"))
    (only,) = await _check_branches(saver, "t")
    assert only.forked_from is None
    assert only.is_latest

    await _forked_twice(app, "u")
    branches = await _check_branches(saver, "u")
    assert len(branches) == 3
    assert [b.is_latest for b in branches] == [True, False, False]
    assert len({_id(b.forked_from) for b in branches if b.forked_from}) == 2


async def test_a_branch_can_be_read_and_gone_on_from(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """The branch picker in docs/adoption.md."""
    app = _steps_graph().compile(checkpointer=ours)
    await app.ainvoke({"log": ["first"]}, config("t"))
    fork_at = (await _history_ids(app, "t"))[2]
    edited = await app.aupdate_state(config("t", fork_at), {"log": ["edit"]})
    await app.ainvoke(None, edited)

    branches = await aget_branches(ours, config("t"))
    logs = [(await app.aget_state(b.config)).values["log"] for b in branches]
    assert ["edit" in log for log in logs] == [True, False]

    await app.ainvoke({"log": ["again"]}, branches[1].config)
    after = await _check_branches(ours, "t")
    assert len(after) == 2
    assert after[0].is_latest
    assert _id(after[0].forked_from) == _id(branches[1].forked_from)
    assert after[0].length > branches[1].length
    values = (await app.aget_state(config("t"))).values["log"]
    assert values[: len(logs[1]) + 1] == [*logs[1], "again"]


async def test_a_run_from_a_branch_whose_tip_was_pruned_is_refused(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """As from `alist`'s config: the run must not start over with an empty state and become
    the thread's latest checkpoint, which hides the conversation the thread still holds."""
    app = _steps_graph().compile(checkpointer=ours)
    await app.ainvoke({"log": ["first"]}, config("t"))
    fork_at = (await _history_ids(app, "t"))[2]
    edited = await app.aupdate_state(config("t", fork_at), {"log": ["edit"]})
    await app.ainvoke(None, edited)
    picked = (await aget_branches(ours, config("t")))[1]
    await ours.aprune(["t"], keep_last=1)
    left = await _history_ids(app, "t")
    assert picked.config.get("configurable", {})["checkpoint_id"] not in left

    with pytest.raises(ThreadConflictError):
        await app.ainvoke({"log": ["again"]}, picked.config)
    assert await _history_ids(app, "t") == left


@pytest.mark.parametrize("gone", ["pruned", "deleted"])
async def test_a_run_from_a_listed_root_namespace_whose_checkpoint_is_gone_is_refused(
    ours: AsyncOpenPostgresCheckpointer, gone: str
) -> None:
    app = _steps_graph().compile(checkpointer=ours)
    await app.ainvoke({"log": ["first"]}, config("t"))
    (root,) = [i async for i in alist_namespaces(ours, "t")]
    if gone == "pruned":
        await app.ainvoke({"log": ["second"]}, config("t"))
        await ours.aprune(["t"], keep_last=1)
    else:
        await ours.adelete_thread("t")
    left = await _history_ids(app, "t")

    with pytest.raises(ThreadConflictError):
        await app.ainvoke({"log": ["again"]}, root.config)
    assert await _history_ids(app, "t") == left


async def test_branches_of_a_subgraph_with_its_own_history(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _nested_graph().compile(checkpointer=ours)
    for _ in range(2):
        await app.ainvoke({"log": ["hi"]}, config("t"))
    memory = [t.config async for t in ours.alist(config("t", checkpoint_ns="memory"))]
    await put_values(ours, "t", "f" * 8, {}, ns="memory", parent=_id(memory[2]))

    assert len(await _check_branches(ours, "t", "memory")) == 2
    for ns in await _check_namespaces(ours, "t"):
        await _check_branches(ours, "t", ns)


async def test_branches_of_a_pruned_thread(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _steps_graph().compile(checkpointer=ours)
    await _forked_twice(app, "t")
    whole = await _check_branches(ours, "t")
    total = len(await _history_ids(app, "t"))
    sizes: set[int] = set()
    for keep_last in range(total, 0, -1):
        await ours.aprune(["t"], keep_last=keep_last)
        sizes.add(len(await _check_branches(ours, "t")))
    (last,) = await _check_branches(ours, "t")
    assert last.config == whole[0].config
    assert (last.forked_from, last.length, last.is_latest) == (None, 1, True)
    assert len(sizes) > 1  # the prunes cut the branches on the way


async def test_branches_of_a_forked_thread_with_and_without_history(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _steps_graph().compile(checkpointer=ours)
    await _forked_twice(app, "src")
    at = _id((await aget_branches(ours, config("src")))[1].config)
    await afork_thread(ours, "src", "full", checkpoint_id=at)
    await afork_thread(ours, "src", "light", checkpoint_id=at, include_history=False)

    (full,) = await _check_branches(ours, "full")
    (light,) = await _check_branches(ours, "light")
    assert _id(full.config) == _id(light.config) == at
    assert light.length < full.length
    await _check_namespaces(ours, "full")
    await _check_namespaces(ours, "light")


async def test_threads_only_upstream_wrote(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        upstream_written_db.uri
    ) as saver:
        await saver.setup()
        for thread in {key[0] for key in upstream_written_db.checkpoints}:
            for ns in await _check_namespaces(saver, thread):
                await _check_branches(saver, thread, ns)


async def test_no_branch_is_latest_when_the_latest_checkpoint_has_a_child(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """A writer whose clock lags gives a child an id below its parent's."""
    await put_values(ours, "t", "c3", {})
    await put_values(ours, "t", "c2", {}, parent="c3")
    (branch,) = await _check_branches(ours, "t")
    assert _id(branch.config) == "c2"
    assert not branch.is_latest


async def test_a_parent_that_is_not_stored_and_a_loop_of_parents(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_values(ours, "gone", "c2", {}, parent="c1")
    (orphan,) = await _check_branches(ours, "gone")
    assert (orphan.forked_from, orphan.length) == (None, 1)

    for i, parent in ((1, None), (2, "c1"), (3, "c2"), (4, "c2")):
        await put_values(ours, "loop", f"c{i}", {}, parent=parent)
    await execute(
        db,
        """UPDATE checkpoints SET parent_checkpoint_id = 'c3'
           WHERE thread_id = 'loop' AND checkpoint_id = 'c1'""",
    )
    (branch,) = await aget_branches(ours, config("loop"))
    assert (_id(branch.config), branch.length) == ("c4", 1)
    assert _id(branch.forked_from) == "c2"


# ── both ─────────────────────────────────────────────────────────────────────────────────


async def test_the_sync_saver_and_a_dict_row_pool_read_the_same(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = _nested_graph().compile(checkpointer=ours)
    await _forked_twice(app, "t")
    infos: list[NamespaceInfo] = [i async for i in alist_namespaces(ours, "t")]
    branches = await aget_branches(ours, config("t"))
    assert len(infos) > 5
    assert len(branches) == 3

    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, kwargs={"autocommit": True, "row_factory": dict_row}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        assert [i async for i in alist_namespaces(saver, "t")] == infos
        assert await aget_branches(saver, config("t")) == branches

    with OpenPostgresCheckpointer.from_conn_string(db) as sync:
        assert list(list_namespaces(sync, "t")) == infos
        assert (
            list(list_namespaces(sync, "t", prefix="", after=infos[1].config, limit=2))
            == infos[2:4]
        )
        assert [
            _conf(i.config)["checkpoint_ns"]
            for i in list_namespaces(sync, "t", prefix="memory")
        ] == ["memory"]
        assert get_branches(sync, config("t")) == branches


def _indexes(plan: dict[str, Any]) -> set[str]:
    """How a plan reads ``checkpoints``: each scan's index, or its node type without one."""
    own: set[str] = set()
    if plan.get("Relation Name") == "checkpoints":
        own = {plan.get("Index Name", plan["Node Type"])}
    elif "Index Name" in plan and plan.get("Relation Name") != "opc_thread_head":
        # a bitmap index scan names no relation; the head row is read for the fence's token
        own = {plan["Index Name"]}
    return own.union(*(_indexes(p) for p in plan.get("Plans", [])))


@pytest.mark.parametrize("analysed", [True, False])
@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
async def test_both_reads_go_through_the_primary_key(
    db: str, mode: str, analysed: bool
) -> None:
    """Also on a table with no statistics. A namespace costs a probe or two however many
    checkpoints it holds, and only the tips' rows are read a second time."""
    namespaces, each, others = 20, 50, 3_000
    tips = each // 5 + 1  # every fifth checkpoint starts a branch, and the first one
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute("ALTER TABLE checkpoints SET (autovacuum_enabled = false)")
        await conn.execute(
            """
            INSERT INTO checkpoints
                (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint)
            SELECT 't', 'n:' || lpad(n::text, 3, '0'), lpad(i::text, 6, '0'),
                   CASE WHEN i %% 5 > 0 AND i > 1 THEN lpad((i - 1)::text, 6, '0') END, '{"ts": "x"}'::jsonb
            FROM generate_series(1, %(namespaces)s) n, generate_series(1, %(each)s) i
            UNION ALL
            SELECT 'one', '', lpad(i::text, 6, '0'),
                   CASE WHEN i %% 5 > 0 AND i > 1 THEN lpad((i - 1)::text, 6, '0') END, '{"ts": "x"}'::jsonb
            FROM generate_series(1, %(each)s) i
            UNION ALL
            SELECT 'o' || k, '', '000001', NULL, '{"ts": "x"}'::jsonb
            FROM generate_series(1, %(others)s) k
            """,
            {"namespaces": namespaces, "each": each, "others": others},
        )
        if analysed:
            await conn.execute("VACUUM ANALYZE checkpoints")
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        statements: tuple[
            tuple[LiteralString, LiteralString, LiteralString, LiteralString], ...
        ] = (
            (
                "first",
                "text, text, bigint",
                lineage.NAMESPACES_FIRST_SQL,
                "'t', '', 1000",
            ),
            (
                "after",
                "text, text, bigint, text",
                lineage.NAMESPACES_AFTER_SQL,
                "'t', '', 1000, ''",
            ),
            ("branches", "text, text", lineage.BRANCHES_SQL, "'t', 'n:007'"),
            ("branches_of_one", "text, text", lineage.BRANCHES_SQL, "'one', ''"),
        )
        dollars: tuple[tuple[LiteralString, LiteralString], ...] = (
            ("$1", "%(thread_id)s"),
            ("$2", "%(checkpoint_ns)s"),
            ("$2", "%(prefix)s"),
            ("$3", "%(limit)s"),
            ("$4", "%(after)s"),
        )
        for name, types, text, arguments in statements:
            for dollar, parameter in dollars:
                text = text.replace(parameter, dollar)
            await conn.execute("PREPARE " + name + " (" + types + ") AS " + text)
            explain: LiteralString = (
                "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE "
                + name
                + " ("
                + arguments
                + ")"
            )
            cur = await conn.execute(explain)
            row = await cur.fetchone()
            assert row is not None
            plan = row[0][0]["Plan"]
            assert _indexes(plan) == {"checkpoints_pkey"}, (name, plan)
            most = each + tips if "branches" in name else 2 * namespaces + 1
            assert rows_read(plan, "checkpoints") <= most, (name, plan)
            assert plan["Actual Rows"] == (each if "branches" in name else namespaces)
