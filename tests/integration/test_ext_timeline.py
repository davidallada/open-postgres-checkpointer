# pyright: reportPrivateUsage=false
"""``ext.alist_checkpoints`` (ADR-0061) lists what ``alist`` lists, without the values.

The oracle is ``alist``: the saver's own, configs compared with their fence tokens, and
upstream's on a database only upstream wrote.
"""

from __future__ import annotations

import itertools
from contextlib import closing
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from psycopg import AsyncConnection, sql
from psycopg.errors import InvalidRowCountInLimitClause
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    ThreadConflictError,
    aio,
)
from open_postgres_checkpointer.ext import (
    CheckpointInfo,
    afork_thread,
    alist_checkpoints,
    list_checkpoints,
)
from open_postgres_checkpointer.ext import _sql as ext_sql

from ._lifecycle import (
    big_graph,
    config,
    execute,
    put_values,
    root_ids,
    rows_read,
    run_turns,
    user_message,
)
from .conftest import (
    UpstreamWrittenDb,
    _Chat,
    _chat_graph,
    _subgraph_graph,
    without_token,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointTuple

pytestmark = pytest.mark.integration


def _from_tuple(t: CheckpointTuple) -> CheckpointInfo:
    """What the listing must give for the checkpoint ``alist`` returned as ``t``."""
    return CheckpointInfo(
        config=t.config,
        parent_config=t.parent_config,
        metadata=t.metadata,
        created_at=t.checkpoint["ts"],
    )


async def _all(entries: AsyncIterator[CheckpointInfo]) -> list[CheckpointInfo]:
    return [e async for e in entries]


def _id(entry: CheckpointInfo) -> str:
    return entry.config.get("configurable", {})["checkpoint_id"]


def _ids(entries: list[CheckpointInfo]) -> list[str]:
    return [_id(e) for e in entries]


def _any_namespace(thread: str) -> RunnableConfig:
    return {"configurable": {"thread_id": thread}}


_THREADS = ("plain", "delta", "subgraph", "branched", "fork", "copy", "pruned")


async def _write_threads(saver: AsyncOpenPostgresCheckpointer) -> None:
    """One thread per shape a history takes, named in ``_THREADS``."""
    plain = big_graph(delta=False).compile(checkpointer=saver)
    delta = big_graph().compile(checkpointer=saver)
    await run_turns(plain, "plain", 3, run_id="run")
    await run_turns(delta, "delta", 4, run_id="run")
    await run_turns(_subgraph_graph().compile(checkpointer=saver), "subgraph", 3)
    # two branches in one thread: a later run from an older checkpoint
    await run_turns(plain, "branched", 2)
    older = [t async for t in saver.alist(config("branched"))][3]
    await plain.ainvoke(user_message("other"), older.config)
    fork_point = [t async for t in saver.alist(config("plain"))][2]
    await afork_thread(
        saver,
        "plain",
        "fork",
        checkpoint_id=fork_point.config.get("configurable", {})["checkpoint_id"],
    )
    await saver.acopy_thread("subgraph", "copy")  # every id ties with its source's
    await run_turns(delta, "pruned", 4)
    await saver.aprune(["pruned"], keep_last=2)


@pytest.mark.parametrize("page_size", [2, 100])
async def test_lists_what_alist_lists(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    page_size: int,
) -> None:
    await _write_threads(ours)
    monkeypatch.setattr(aio, "_LIST_PAGE_SIZE", page_size)
    everything = [t async for t in ours.alist(None)]
    assert any(
        a.config.get("configurable", {})["checkpoint_id"]
        == b.config.get("configurable", {})["checkpoint_id"]
        for a, b in itertools.pairwise(everything)
    ), "no tie"

    configs: list[RunnableConfig | None] = [None, config("no such thread")]
    for thread in _THREADS:
        middle = (await root_ids(db, thread))[1]
        configs += [
            config(thread),
            _any_namespace(thread),
            config(thread, middle),
        ]
    child = next(
        ns
        for t in everything
        if (ns := t.config.get("configurable", {})["checkpoint_ns"])
    )
    configs.append(config("subgraph", checkpoint_ns=child))
    filters: list[dict[str, Any] | None] = [
        None,
        {},
        {"source": "input"},
        {"run_id": "run-1"},
        {"source": "loop", "step": 1},
        {"source": "nothing"},
    ]
    nonempty = 0
    for conf, filter_, limit in itertools.product(
        configs, filters, (None, 0, 1, 3, 1000)
    ):
        for before in (None, everything[len(everything) // 2].config, config("plain")):
            args: dict[str, Any] = {"filter": filter_, "before": before, "limit": limit}
            want = [_from_tuple(t) async for t in ours.alist(conf, **args)]
            assert await _all(alist_checkpoints(ours, conf, **args)) == want, (
                conf,
                args,
            )
            nonempty += bool(want)
    assert nonempty > 200


async def test_lists_upstreams_threads_as_upstreams_alist_does(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        upstream_written_db.uri
    ) as saver:
        await saver.setup()
        got = await _all(alist_checkpoints(saver, None))
    want = {
        key: _from_tuple(without_token(t))
        for key, t in upstream_written_db.checkpoints.items()
    }
    assert len(got) == len(want) > 20
    for entry in got:
        conf = entry.config.get("configurable", {})
        key = (conf["thread_id"], conf["checkpoint_ns"], conf["checkpoint_id"])
        for c in (entry.config, entry.parent_config):
            if c is not None:
                c.get("configurable", {}).pop(aio.HEAD_TOKEN_KEY, None)
        assert entry == want[key]


async def test_before_reads_the_next_page_and_a_delete_between_pages_skips_nothing_else(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids = [f"{i:02}" for i in range(9)]
    for i in ids:
        await put_values(ours, "t", i, {"m": i})
    newest_first = ids[::-1]

    first = await _all(alist_checkpoints(ours, config("t"), limit=3))
    # the cursor's own checkpoint and the next one go
    await execute(db, "DELETE FROM checkpoints WHERE checkpoint_id IN ('06', '05')")
    rest = await _all(alist_checkpoints(ours, config("t"), before=first[-1].config))
    assert _ids(first) == newest_first[:3]
    assert _ids(rest) == ["04", "03", "02", "01", "00"]

    # the same between two pages of one call, by keyset and by keys read up front
    monkeypatch.setattr(aio, "_LIST_PAGE_SIZE", 2)
    entries = alist_checkpoints(ours, config("t"))
    assert _id(await anext(entries)) == "08"
    await execute(db, "DELETE FROM checkpoints WHERE checkpoint_id IN ('07', '04')")
    assert _ids(await _all(entries)) == ["07", "03", "02", "01", "00"]
    entries = alist_checkpoints(ours, _any_namespace("t"))
    assert _id(await anext(entries)) == "08"
    await execute(db, "DELETE FROM checkpoints WHERE checkpoint_id IN ('02', '01')")
    assert _ids(await _all(entries)) == ["03", "00"]


async def test_a_negative_limit_fails_as_alists_does(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    for conf in (config("t"), None):
        with pytest.raises(InvalidRowCountInLimitClause):
            _ = [t async for t in ours.alist(conf, limit=-1)]
        with pytest.raises(InvalidRowCountInLimitClause):
            _ = await _all(alist_checkpoints(ours, conf, limit=-1))


async def test_reads_no_value_and_no_write_also_from_a_dict_row_pool(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Listed again with the tables of values and writes gone."""
    await _write_threads(ours)
    configs = [None, config("delta"), config("subgraph")]
    want = [[_from_tuple(t) async for t in ours.alist(c)] for c in configs]
    assert all(want)
    await execute(
        db, "DROP TABLE checkpoint_blobs, checkpoint_writes, opc_blob_patch CASCADE"
    )
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, kwargs={"autocommit": True, "row_factory": dict_row}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        assert [await _all(alist_checkpoints(saver, c)) for c in configs] == want


async def test_an_input_checkpoints_parent_undoes_its_turn(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """The undo menu of docs/adoption.md, on a graph with a subgraph: one entry per turn,
    and a run from an entry's parent goes on from before that turn."""
    app = _subgraph_graph().compile(checkpointer=ours)
    for text in ("one", "two", "three"):
        await app.ainvoke(user_message(text), config("t"))
    turns = await _all(
        alist_checkpoints(ours, config("t"), filter={"source": "input"}, limit=20)
    )
    assert len(turns) == 3
    assert turns[-1].parent_config is None

    before_third = turns[0].parent_config
    assert before_third is not None
    state = await app.ainvoke(user_message("instead"), before_third)
    said = [m.content for m in state["messages"] if m.type == "human"]
    assert said == ["one", "two", "instead"]


@pytest.mark.parametrize("source", ["alist", "timeline"])
async def test_a_run_from_an_entry_whose_checkpoint_is_gone_is_refused(
    ours: AsyncOpenPostgresCheckpointer, db: str, source: str
) -> None:
    """As from `alist`'s config: the token refuses the run's put, where a config without one
    would start over with an empty state (ADR-0061)."""
    app = _chat_graph(_Chat).compile(checkpointer=ours)
    await run_turns(app, "t", 3)
    if source == "alist":
        stale = [t.config async for t in ours.alist(config("t"))][-1]
    else:
        stale = (await _all(alist_checkpoints(ours, config("t"))))[-1].config
    await ours.aprune(["t"], keep_last=1)
    left = await root_ids(db, "t")

    with pytest.raises(ThreadConflictError):
        await app.ainvoke(user_message("again"), stale)
    assert await root_ids(db, "t") == left


async def test_list_checkpoints_sync_parity(db: str) -> None:
    """The sync wrapper passes every argument through."""
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = big_graph().compile(checkpointer=saver)
        for turn in range(3):
            app.invoke(user_message(f"sync-{turn}"), config("t"))
        middle = list(saver.list(config("t")))[4].config
        cases: list[tuple[RunnableConfig | None, dict[str, Any]]] = [
            (None, {}),
            (config("t"), {}),
            (middle, {}),
            (config("t"), {"limit": 2}),
            (config("t"), {"before": middle}),
            (config("t"), {"filter": {"source": "input"}}),
        ]
        for conf, args in cases:
            want = [_from_tuple(t) for t in saver.list(conf, **args)]
            assert want
            assert list(list_checkpoints(saver, conf, **args)) == want, (conf, args)


_SCOPE: LiteralString = "thread_id = $1 AND checkpoint_ns = $2"


_FILTER: LiteralString = ext_sql.TIMELINE_FILTER.replace("%(filter)s", "$5")


def _nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    return [plan, *(n for p in plan.get("Plans", []) for n in _nodes(p))]


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
@pytest.mark.parametrize("analysed", [True, False], ids=["analysed", "never-analysed"])
@pytest.mark.parametrize("thread", ["long", "t7"])
async def test_a_page_reads_the_primary_key_backwards_and_no_more_than_the_page(
    db: str, mode: str, thread: str, *, analysed: bool
) -> None:
    pages: dict[str, LiteralString] = {
        "first": _SCOPE,
        "rest": f"{_SCOPE} AND checkpoint_id < $4",
        "both": f"{_SCOPE} AND checkpoint_id < $4 AND checkpoint_id < $4",
        # every checkpoint here matches `{}`, so a page still needs no more than its own rows
        "filtered": f"{_SCOPE} AND {_FILTER}",
        "filtered_rest": f"{_SCOPE} AND {_FILTER} AND checkpoint_id < $4",
    }
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute("ALTER TABLE checkpoints SET (autovacuum_enabled = false)")
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        # cached while the table holds one row; ANALYZE drops the cached plan
        await conn.execute(
            """INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
               VALUES ('t', '', '1', '{}')"""
        )
        for name, where in pages.items():
            await conn.execute(
                sql.SQL("PREPARE {} (text, text, bigint, text, jsonb) AS ").format(
                    sql.Identifier(name)
                )
                + sql.SQL(ext_sql.timeline_sql(where).replace("%(limit)s", "$3"))
            )
            await conn.execute(
                sql.SQL("EXECUTE {} ('t', '', 10, '1', '{{}}')").format(
                    sql.Identifier(name)
                )
            )
        # one thread with half of all rows, and 200 of 20, their ids interleaved with its own
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
            SELECT t, '', lpad((i * k)::text, 8, '0'), '{"v": 4, "ts": "x"}'
            FROM (SELECT 'long' AS t, 4000 AS n, 1 AS k
                  UNION ALL SELECT 't' || j, 20, 200 FROM generate_series(1, 200) j) s,
                 LATERAL generate_series(1, s.n) i
            """
        )
        if analysed:
            await conn.execute("VACUUM ANALYZE checkpoints")
        for name in pages:
            cur = await conn.execute(
                sql.SQL(
                    "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE {} ({}, '', 10, {}, '{{}}')"
                ).format(
                    sql.Identifier(name), sql.Literal(thread), sql.Literal("00003000")
                )
            )
            row = await cur.fetchone()
            assert row is not None
            plan = row[0][0]["Plan"]
            nodes = _nodes(plan)
            (scan,) = [n for n in nodes if n.get("Relation Name") == "checkpoints"]
            assert scan["Index Name"] == "checkpoints_pkey", (name, plan)
            assert scan["Scan Direction"] == "Backward", (name, plan)
            assert not [n for n in nodes if "Sort" in n["Node Type"]], (name, plan)
            assert rows_read(plan, "checkpoints") <= 11, (name, plan)


async def test_a_sync_listing_can_be_left_early(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = big_graph().compile(checkpointer=saver)
        app.invoke(user_message("hi"), config("t"))
        entries: Any = list_checkpoints(saver, config("t"))
        with closing(entries):
            first = next(entries)
        assert saver.get_tuple(first.config) is not None
