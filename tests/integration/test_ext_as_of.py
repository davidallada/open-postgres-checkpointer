"""``ext.aget_checkpoint_at`` (ADR-0064) picks the checkpoint a scan of ``alist`` picks by ``ts``."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

import pytest
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer.ext import _sql as ext_sql
from open_postgres_checkpointer.ext import (
    aexport_thread,
    afork_thread,
    aget_checkpoint_at,
    aimport_thread,
    get_checkpoint_at,
)

from ._lifecycle import (
    META,
    big_graph,
    config,
    new_checkpoint,
    rows_read,
    run_turns,
    user_message,
)
from .conftest import UpstreamWrittenDb, _Chat, _chat_graph, _subgraph_graph

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointTuple

pytestmark = pytest.mark.integration

_TICK = timedelta(microseconds=1)


def _ts(t: CheckpointTuple) -> datetime:
    return datetime.fromisoformat(t.checkpoint["ts"])


def _oracle(newest_first: list[CheckpointTuple], at: datetime) -> RunnableConfig | None:
    return next((t.config for t in newest_first if _ts(t) <= at), None)


async def _assert_matches_a_scan(
    saver: AsyncOpenPostgresCheckpointer, conf: RunnableConfig
) -> int:
    """Asks for each checkpoint's own time, one microsecond either side, and both ends;
    configs are compared with their fence tokens. Returns how many checkpoints there are."""
    history = [t async for t in saver.alist(conf)]
    times = [_ts(t) + d for t in history for d in (-_TICK, timedelta(0), _TICK)]
    for at in (*times, datetime.min.replace(tzinfo=UTC), datetime.now(UTC)):
        got = await aget_checkpoint_at(saver, conf, at)
        assert got == _oracle(history, at), (conf, at)
    if history:
        first = min(map(_ts, history))
        assert await aget_checkpoint_at(saver, conf, first - _TICK) is None
    return len(history)


async def test_matches_a_scan_by_ts_on_every_kind_of_thread(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    plain = big_graph(delta=False).compile(checkpointer=ours)
    await run_turns(plain, "plain", 3)
    await run_turns(big_graph().compile(checkpointer=ours), "delta", 3)
    await run_turns(_subgraph_graph().compile(checkpointer=ours), "subgraph", 2)
    # a second branch from an older checkpoint, then the first branch goes on
    await run_turns(plain, "branched", 2)
    history = [t async for t in ours.alist(config("branched"))]
    await plain.ainvoke(user_message("other branch"), history[3].config)
    await plain.ainvoke(user_message("first branch"), history[0].config)
    middle = [t async for t in ours.alist(config("plain"))][4]
    await afork_thread(
        ours,
        "plain",
        "fork",
        checkpoint_id=middle.config.get("configurable", {})["checkpoint_id"],
    )
    await ours.acopy_thread("plain", "copy")
    bundle = await aexport_thread(ours, "plain")
    assert bundle is not None
    await aimport_thread(ours, bundle, target_thread_id="imported")
    await ours.acopy_thread("plain", "pruned")
    await ours.aprune(["pruned"], keep_last=2)

    sizes = {
        thread: await _assert_matches_a_scan(ours, config(thread))
        for thread in (
            *("plain", "delta", "subgraph", "branched"),
            *("fork", "copy", "imported", "pruned", "no such thread"),
        )
    }
    assert sizes["plain"] == sizes["copy"] == sizes["imported"] == 9
    assert sizes["fork"] == 5
    assert sizes["pruned"] == 2
    assert sizes["branched"] == 12
    assert sizes["no such thread"] == 0

    # a subgraph's namespace; without one in the config it is the root's
    namespaces = {
        t.config.get("configurable", {})["checkpoint_ns"]
        async for t in ours.alist({"configurable": {"thread_id": "subgraph"}})
    }
    assert len(namespaces) > 1
    for ns in namespaces:
        assert await _assert_matches_a_scan(ours, config("subgraph", checkpoint_ns=ns))
    now = datetime.now(UTC)
    assert await aget_checkpoint_at(
        ours, {"configurable": {"thread_id": "plain"}}, now
    ) == await aget_checkpoint_at(ours, config("plain"), now)


async def test_matches_a_scan_by_ts_on_upstreams_threads(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        upstream_written_db.uri
    ) as saver:
        await saver.setup()
        scopes = {(t, ns) for t, ns, _ in upstream_written_db.checkpoints}
        seen = 0
        for thread, ns in scopes:
            seen += await _assert_matches_a_scan(
                saver, config(thread, checkpoint_ns=ns)
            )
    assert seen == len(upstream_written_db.checkpoints) > 20


def _id_time(checkpoint_id: str) -> datetime:
    """The time inside a UUIDv6."""
    digits = uuid.UUID(checkpoint_id).hex
    ticks = (int(digits[:12], 16) << 12) | int(digits[13:16], 16)
    return datetime(1582, 10, 15, tzinfo=UTC) + timedelta(microseconds=ticks / 10)


async def _wait_then_ask(state: dict[str, Any]) -> None:
    await asyncio.sleep(0.3)
    interrupt("approve?")


async def test_a_run_saved_at_exit_counts_from_its_ts_not_from_its_id(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """LangGraph keeps the id it made before the node ran and stamps a new ``ts`` at exit."""
    graph: Any = StateGraph(_Chat)
    graph.add_node("ask", _wait_then_ask)
    graph.add_edge(START, "ask")
    graph.add_edge("ask", END)
    app = graph.compile(checkpointer=ours)
    await app.ainvoke(user_message("hi"), config("t"), durability="exit")

    (stored,) = [t async for t in ours.alist(config("t"))]
    id_time = _id_time(stored.checkpoint["id"])
    assert _ts(stored) - id_time > timedelta(seconds=0.2)
    during = id_time + timedelta(seconds=0.1)
    assert await aget_checkpoint_at(ours, config("t"), during) is None
    assert await aget_checkpoint_at(ours, config("t"), _ts(stored)) == stored.config


async def test_ids_that_are_not_uuids_and_a_clock_set_back(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """The highest id wins, as for "latest", also where a later id has an earlier ``ts``."""
    start = datetime(2026, 1, 1, tzinfo=UTC)
    parent: RunnableConfig = config("t")
    for checkpoint_id, minute in (("a", 0), ("b", 10), ("c", 5), ("d", 20)):
        cp = new_checkpoint(checkpoint_id, {}, {})
        cp["ts"] = (start + timedelta(minutes=minute)).isoformat()
        parent = await ours.aput(parent, cp, META, {})
    assert await _assert_matches_a_scan(ours, config("t")) == 4
    at_12 = await aget_checkpoint_at(ours, config("t"), start + timedelta(minutes=12))
    assert at_12 is not None
    assert at_12.get("configurable", {})["checkpoint_id"] == "c"


async def test_any_time_zone_also_of_the_session_and_from_a_dict_row_pool(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await run_turns(_chat_graph(_Chat).compile(checkpointer=ours), "t", 2)
    history = [t async for t in ours.alist(config("t"))]
    at = _ts(history[2])
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db,
        kwargs={
            "autocommit": True,
            "row_factory": dict_row,
            "options": "-c TimeZone=Asia/Tokyo",
        },
        open=False,
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        for zone in (
            UTC,
            timezone(timedelta(hours=-9, minutes=-30)),
            ZoneInfo("America/New_York"),
        ):
            got = await aget_checkpoint_at(saver, config("t"), at.astimezone(zone))
            assert got == history[2].config
            earlier = (at - _TICK).astimezone(zone)
            got = await aget_checkpoint_at(saver, config("t"), earlier)
            assert got == history[3].config


async def test_the_config_reads_and_forks_the_thread_as_it_was(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    app = big_graph().compile(checkpointer=ours)
    await run_turns(app, "t", 2)
    was = await app.aget_state(config("t"))
    then = datetime.now(UTC)
    await run_turns(app, "t", 2)

    found = await aget_checkpoint_at(ours, config("t"), then)
    assert found is not None
    assert (await app.aget_state(found)).values == was.values
    await afork_thread(
        ours, "t", "f", checkpoint_id=found.get("configurable", {})["checkpoint_id"]
    )
    assert (await app.aget_state(config("f"))).values == was.values


async def test_get_checkpoint_at_sync_parity(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = big_graph().compile(checkpointer=saver)
        app.invoke(user_message("hi"), config("t"))
        history = list(saver.list(config("t")))
        for t in history:
            assert get_checkpoint_at(saver, config("t"), _ts(t)) == t.config
        first = _ts(history[-1])
        assert get_checkpoint_at(saver, config("t"), first - _TICK) is None


def _nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    return [plan, *(n for p in plan.get("Plans", []) for n in _nodes(p))]


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
@pytest.mark.parametrize("analysed", [True, False], ids=["analysed", "never-analysed"])
@pytest.mark.parametrize("thread", ["long", "t7"])
async def test_reads_the_primary_key_backwards_down_to_the_match(
    db: str, mode: str, thread: str, *, analysed: bool
) -> None:
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute("ALTER TABLE checkpoints SET (autovacuum_enabled = false)")
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        # cached while the table is empty; ANALYZE drops the cached plan
        await conn.execute(
            sql.SQL("PREPARE at_time (text, text, timestamptz) AS ")
            + sql.SQL(
                ext_sql.CHECKPOINT_AT_SQL.replace("%(thread_id)s", "$1")
                .replace("%(checkpoint_ns)s", "$2")
                .replace("%(at)s", "$3")
            )
        )
        await conn.execute("EXECUTE at_time ('t', '', now())")
        # checkpoint i of a thread is made at second i; one thread has half of all rows
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
            SELECT t, '', lpad((i * k)::text, 8, '0'), jsonb_build_object('v', 4, 'ts',
                   to_char(timestamp '2026-01-01' + i * interval '1 second',
                           'YYYY-MM-DD"T"HH24:MI:SS') || '+00:00')
            FROM (SELECT 'long' AS t, 4000 AS n, 1 AS k
                  UNION ALL SELECT 't' || j, 20, 200 FROM generate_series(1, 200) j) s,
                 LATERAL generate_series(1, s.n) i
            """
        )
        if analysed:
            await conn.execute("VACUUM ANALYZE checkpoints")
        newest = 4000 if thread == "long" else 20
        at = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=newest - 9)
        cur = await conn.execute(
            sql.SQL(
                "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE at_time ({}, '', {})"
            ).format(sql.Literal(thread), sql.Literal(at))
        )
        row = await cur.fetchone()
    assert row is not None
    plan = row[0][0]["Plan"]
    nodes = _nodes(plan)
    tables = {n["Relation Name"] for n in nodes if "Relation Name" in n}
    assert tables == {"checkpoints", "opc_thread_head"}, plan
    (scan,) = [n for n in nodes if n.get("Relation Name") == "checkpoints"]
    assert scan["Index Name"] == "checkpoints_pkey", plan
    assert scan["Scan Direction"] == "Backward", plan
    assert not [n for n in nodes if "Sort" in n["Node Type"]], plan
    assert rows_read(plan, "checkpoints") == 10, (
        plan
    )  # the nine newer ones and the match
