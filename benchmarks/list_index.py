"""The write cost of thread listing's index (docs/design/thread-listing.md).

``opc_checkpoints_root_latest`` is a partial btree on ``checkpoints (checkpoint_id DESC,
thread_id DESC) WHERE checkpoint_ns = ''`` (ADR-0040, migration 8): every root put inserts
into its first leaf (DESC order). ADR-0029 admitted it only because ours ``put`` p50 with it
was at most 1.05x without it on every arm, so this runs the benchmark rule's arms
(``upstream``, ``upstream pipeline`` and ``ours`` on the plain graph; ``upstream`` and
``ours`` on the ``DeltaChannel`` graph), each with (``+root_idx``) and without it
(``_greenfield.Arm.root_index``), so the index is the only difference within a pair. Upstream's arms pay for it too:
``rehydrate`` leaves it.

Workloads:

``W-graph`` / ``W-delta``        one thread of ``--ns`` turns (default 400), ``--reps``
                                 times, the arms interleaved inside each repeat.
``*-concurrent``                 K threads on one saver (``--ks``, default 8,32),
                                 ``--conc-steps`` turns each; K=32 is the index-edge
                                 contention case.
``fanout-subgraph``              ``--fanout-steps`` turns, each ``Send``ing to ``--fanout``
                                 subgraph tasks (``fanout_graph``): their puts are
                                 in subgraph namespaces, so the index must hold only the
                                 root checkpoints (counted by ``pgstattuple``).
``list``                         the listing statement itself on synthetic rows:
                                 ``--list-threads`` threads (default 1000,20000,100000) of
                                 ``--list-per-thread`` root checkpoints, then again
                                 with one hot thread of ``--list-hot``
                                 checkpoints newer than all others. Q3 (what
                                 ``alist_threads`` sends, on the index) and Q1 (head rows,
                                 one probe per thread: ADR-0029's fallback), a page of
                                 ``PAGE`` threads; unfiltered, a filter matching 1 % of
                                 threads, and one matching only the hot thread. Each cell
                                 is one prepared statement on its generic plan, the plan
                                 a pooled saver connection reaches: shared buffers of one
                                 ``EXPLAIN (ANALYZE, BUFFERS) EXECUTE`` and p50/p95 of
                                 ``LIST_SAMPLES`` executions, on one connection.

Metrics: the benchmark rule's (``aput`` and ``aget_tuple`` p50/p95, client CPU per turn, peak RSS
growth, bytes per table and index after ``VACUUM``, raw and above the arm's empty schema)
plus the listing figures above. A ``SUMMARY`` line per arm gives ``aput`` p50 without and
with the index and their ratio against the 1.05x bar; for the concurrent workloads, the
median of the per-repetition p50s, as ``four_arm.py`` judges
its bars (one K-thread race is too noisy to judge alone).

    just bench-case listing
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import functools
import operator
import sys
import time
from typing import Annotated, Any, LiteralString

import _greenfield as gf
import _server
import _stats
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send
from psycopg import AsyncConnection, sql
from psycopg.types.json import Jsonb
from typing_extensions import TypedDict

from open_postgres_checkpointer import _sql
from open_postgres_checkpointer._migrations import ROOT_LATEST_INDEX_SQL, migrate

HARNESS = "list_index.py"
IDX = "+root_idx"
#: Threads per listing call, and calls timed per listing cell.
PAGE = 20
LIST_SAMPLES = 20
#: The bar ADR-0029 admitted the index on: ours ``put`` p50 with the index at most this
#: times without it.
BAR = 1.05
_BASE: dict[str, tuple[str, ...]] = {
    "W-graph": ("upstream", "upstream pipeline", "ours"),
    "W-delta": ("upstream", "ours"),
}
ARMS: dict[str, gf.Arm] = {
    **{
        name: dataclasses.replace(gf.ARMS[name], root_index=False)
        for arms in _BASE.values()
        for name in arms
    },
    **{
        f"{name}{IDX}": dataclasses.replace(
            gf.ARMS[name], name=f"{name}{IDX}", root_index=True
        )
        for arms in _BASE.values()
        for name in arms
    },
}
GRAPH_ARMS = {
    w: tuple(a for name in arms for a in (name, f"{name}{IDX}"))
    for w, arms in _BASE.items()
}
_cell = functools.partial(gf.cell, HARNESS)
_lat = functools.partial(gf.latency, HARNESS)
_p = gf.p50_p95


class FanState(TypedDict):
    turn: int
    done: Annotated[list[str], operator.add]


class TaskState(TypedDict):
    turn: int
    i: int
    done: Annotated[list[str], operator.add]


class DoneState(TypedDict):
    done: Annotated[list[str], operator.add]


def fanout_graph(n: int, *, subgraph: bool) -> Any:
    """Each turn ``Send``s to *n* tasks that append ``"<turn>-<i>"``; as subgraphs or nodes."""

    def work(task: Any) -> dict[str, Any]:
        return {"done": [f"{task['turn']}-{task['i']}"]}

    def fan(state: Any) -> list[Send]:
        return [Send("task", {"turn": state["turn"], "i": i}) for i in range(n)]

    target: Any = work
    if subgraph:
        # Only ``done`` goes back: n parallel writes to the parent's ``turn`` would conflict.
        sub: Any = StateGraph(TaskState, output_schema=DoneState)
        sub.add_node("work", work)
        sub.add_edge(START, "work")
        sub.add_edge("work", END)
        target = sub.compile()
    builder: Any = StateGraph(FanState)
    builder.add_node("task", target)
    builder.add_conditional_edges(START, fan, ["task"])
    builder.add_edge("task", END)
    return builder


_q = gf.q_or_nan


def summary(
    kind: str, workload: str, name: str, without: list[float], with_: list[float]
) -> str:
    """The ``SUMMARY`` line of one arm: put p50 without and with the index, and the bar."""
    ratio = _q(with_, 0.5) / _q(without, 0.5)
    verdict = "meets" if ratio <= BAR else "FAILS"
    return (
        f"SUMMARY {kind:<5} {workload:<20} {name:<18} aput p50/p95 without={_p(without)} "
        f"with={_p(with_)} with/without p50={ratio:.3f} {verdict} the {BAR}x bar "
        f"vs-without={_stats.compare(with_, without)}"
    )


async def sequential(
    base_uri: str, n: int, reps: int, empty: dict[str, gf.Measurement]
) -> None:
    gf.emit(f"\n## Sequential — one thread, N={n} turns")
    for workload, arms in GRAPH_ARMS.items():
        by_arm: dict[str, list[gf.Result]] = {}
        for rep in range(reps):
            for name in gf.rotated(arms, rep):
                r = await gf.run_cell(base_uri, workload, ARMS[name], n, rep)
                gf.report_cell(r)
                sys.stdout.flush()
                by_arm.setdefault(name, []).append(r)
                _lat(name, workload, n, f"aput_ms:rep{rep}", r.put_ms[-gf.PUT_WINDOW :])
                _lat(name, workload, n, f"aget_tuple_ms:rep{rep}", r.get_ms)
                _lat(
                    name, workload, n, f"client_cpu_ms_per_turn:rep{rep}", r.step_cpu_ms
                )
                if rep == 0:
                    gf.emit_disk_cells(
                        HARNESS, name, workload, n, r.m, empty[name], r.peak_rss_kb
                    )
        for name in _BASE[workload]:
            rs, ix = by_arm[name], by_arm[f"{name}{IDX}"]
            puts = [x for r in rs for x in r.put_ms[-gf.PUT_WINDOW :]]
            ix_puts = [x for r in ix for x in r.put_ms[-gf.PUT_WINDOW :]]
            gets = [x for r in ix for x in r.get_ms]
            cpu = [x for r in ix for x in r.step_cpu_ms]
            gf.emit(
                summary("seq", workload, name, puts, ix_puts)
                + f" bytes with/without={ix[0].m.total_bytes / rs[0].m.total_bytes:.4f}"
                f" index bytes +{ix[0].m.index_bytes - rs[0].m.index_bytes:,}"
                f" with: get p50/p95={_p(gets)} client cpu/turn p50={_q(cpu, 0.5):.2f}ms"
                f" rss growth={ix[0].peak_rss_kb / 1024:.1f}MB"
            )


async def concurrent(base_uri: str, k: int, steps: int, reps: int) -> None:
    messages = gf.build_conversation(steps)
    p50s: dict[tuple[str, str], list[float]] = {}
    for rep in range(reps):
        for workload, arms in GRAPH_ARMS.items():
            for name in gf.rotated(arms, rep):
                uri = await gf.new_db(base_uri, f"s6_conc_{workload}_{name}_{k}_{rep}")
                async with gf.open_saver(uri, ARMS[name]) as saver:
                    graph = gf.build_graph(
                        messages, delta=workload == "W-delta"
                    ).compile(checkpointer=saver)
                    t0 = time.perf_counter()
                    await asyncio.gather(
                        *(
                            gf.drive_graph(graph, messages, steps, f"t{t}")
                            for t in range(k)
                        )
                    )
                    wall = time.perf_counter() - t0
                    puts = list(saver.put_ms)
                await gf.drop_db(
                    base_uri, gf.bench_db_name(f"s6_conc_{workload}_{name}_{k}_{rep}")
                )
                wl = f"{workload}-concurrent"
                gf.emit(
                    f"CONC {workload:<8} K={k:<3} rep={rep} {name:<24} "
                    f"turns/s={k * steps / wall:8.1f} aput p50/p95={_p(puts)}"
                )
                sys.stdout.flush()
                _cell(
                    name,
                    wl,
                    k,
                    f"throughput_turns_per_s:rep{rep}",
                    k * steps / wall,
                    "turns/s",
                )
                _lat(name, wl, k, f"aput_ms:rep{rep}", puts)
                p50s.setdefault((workload, name), []).append(_q(puts, 0.5))
    for workload, arms in _BASE.items():
        for name in arms:
            without, with_ = p50s[workload, name], p50s[workload, f"{name}{IDX}"]
            ratio = _stats.quantile(with_, 0.5) / _stats.quantile(without, 0.5)
            gf.emit(
                f"SUMMARY conc  {f'{workload}-K{k}':<20} {name:<18} aput p50 median of reps "
                f"without={_stats.quantile(without, 0.5):.2f}ms "
                f"with={_stats.quantile(with_, 0.5):.2f}ms with/without p50={ratio:.3f} "
                f"{'meets' if ratio <= BAR else 'FAILS'} the {BAR}x bar"
            )


async def fanout(base_uri: str, tasks: int, steps: int, reps: int) -> None:
    """Subgraph puts never enter the partial index: it holds exactly the root
    checkpoints, however many subgraph checkpoints were written."""
    gf.emit(f"\n## Fan-out — {steps} turns of {tasks} subgraph tasks")
    graph_builder = fanout_graph(tasks, subgraph=True)
    pooled: dict[str, list[float]] = {}
    for rep in range(reps):
        for name in gf.rotated(GRAPH_ARMS["W-graph"], rep):
            uri = await gf.new_db(base_uri, f"s6_fanout_{name}_{tasks}_{rep}")
            async with gf.open_saver(uri, ARMS[name]) as saver:
                graph = graph_builder.compile(checkpointer=saver)
                for turn in range(steps):
                    await graph.ainvoke(
                        {"turn": turn}, {"configurable": {"thread_id": gf.THREAD_ID}}
                    )
                puts = list(saver.put_ms)
            async with await AsyncConnection.connect(uri, autocommit=True) as conn:
                await conn.execute("CREATE EXTENSION IF NOT EXISTS pgstattuple")
                cur = await conn.execute(
                    """SELECT count(*) FILTER (WHERE checkpoint_ns = ''),
                              count(*) FILTER (WHERE checkpoint_ns <> ''),
                              (SELECT tuple_count FROM pgstattuple(
                                   to_regclass('opc_checkpoints_root_latest')))
                       FROM checkpoints"""
                )
                row = await cur.fetchone()
            await gf.drop_db(
                base_uri, gf.bench_db_name(f"s6_fanout_{name}_{tasks}_{rep}")
            )
            assert row is not None  # noqa: S101 -- an aggregate always returns one row
            roots, subs, entries = row
            if ARMS[name].root_index and entries != roots:
                msg = f"fanout/{name}: index holds {entries} entries for {roots} root checkpoints"
                raise AssertionError(msg)
            gf.emit(
                f"FANOUT rep={rep} {name:<24} aput p50/p95={_p(puts)} root checkpoints={roots} "
                f"subgraph checkpoints={subs} index entries={entries}"
            )
            _lat(name, "fanout-subgraph", tasks, f"aput_ms:rep{rep}", puts)
            pooled.setdefault(name, []).extend(puts)
    for name in _BASE["W-graph"]:
        gf.emit(
            summary(
                "fan", "fanout-subgraph", name, pooled[name], pooled[f"{name}{IDX}"]
            )
        )


# ──────────────────────────────────────────────────────────────── listing cost

#: Threads ``t<i>`` with ``per`` root checkpoints each, ``user_id`` one of 100 values, ids
#: interleaved across threads; subgraph rows on every tenth thread; head
#: rows as ``setup()`` backfills them.
_FLEET_SQL: tuple[LiteralString, ...] = (
    """
INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint, metadata)
SELECT 't' || t, '', lpad(to_hex(i * %(threads)s::bigint + t), 12, '0'),
       jsonb_build_object('v', 4, 'ts', '2026-11-13T00:00:00+00:00'),
       jsonb_build_object('source', 'loop', 'step', i, 'user_id', 'u' || (t %% 100))
FROM generate_series(0, %(threads)s::bigint - 1) t, generate_series(0, %(per)s::bigint - 1) i""",
    """
INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint, metadata)
SELECT 't' || t, 'child:x', lpad(to_hex(%(threads)s::bigint * %(per)s::bigint + t), 12, '0'),
       '{"v": 4}', '{}'
FROM generate_series(0, %(threads)s::bigint - 1, 10) t""",
    """
INSERT INTO opc_thread_head (thread_id, head_id, seq)
SELECT thread_id, max(checkpoint_id) FILTER (WHERE checkpoint_ns = ''), 0
FROM checkpoints GROUP BY thread_id""",
)
#: One thread whose ``hot`` checkpoints are all newer than every other thread's.
_HOT_SQL: tuple[LiteralString, ...] = (
    """
INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint, metadata)
SELECT 'hot', '', lpad(to_hex(%(threads)s::bigint * (%(per)s::bigint + 1) + i), 12, '0'),
       jsonb_build_object('v', 4, 'ts', '2026-11-13T00:00:00+00:00'),
       jsonb_build_object('source', 'loop', 'step', i, 'user_id', 'u_hot')
FROM generate_series(0, %(hot)s::bigint - 1) i""",
    """
INSERT INTO opc_thread_head (thread_id, head_id, seq)
SELECT 'hot', max(checkpoint_id), 0 FROM checkpoints WHERE thread_id = 'hot'""",
)
#: ADR-0029's fallback: every head row, its thread's newest root checkpoint by a probe.
_Q1_SQL: LiteralString = """
SELECT h.thread_id, c.checkpoint_id, c.metadata, c.checkpoint ->> 'ts' AS created_at
FROM opc_thread_head h
CROSS JOIN LATERAL (SELECT checkpoint_id, metadata, checkpoint FROM checkpoints c
                    WHERE c.thread_id = h.thread_id AND c.checkpoint_ns = ''
                    ORDER BY checkpoint_id DESC LIMIT 1) c
WHERE c.metadata @> %(filter)s
ORDER BY c.checkpoint_id DESC, h.thread_id DESC
LIMIT %(limit)s
"""
_FILTERS: dict[str, dict[str, str]] = {
    "no-filter": {},
    "1pct": {"user_id": "u7"},
    "hot-only": {"user_id": "u_hot"},
}
#: Each cell's statement. Q3 is what alist_threads sends for a first page: listing.py adds
#: the metadata predicate only for a non-empty filter. The index is there, as setup() made it.
_QUERIES: dict[tuple[str, str], LiteralString] = {
    **{
        ("Q3", fname): _sql.list_threads_sql(
            "metadata @> %(filter)s" if filt else "TRUE"
        )
        for fname, filt in _FILTERS.items()
    },
    **{("Q1", fname): _Q1_SQL for fname in _FILTERS},
}


async def listing(base_uri: str, threads: int, per: int, hot: int) -> None:
    uri = await gf.new_db(base_uri, f"s6_list_{threads}")
    # prepare_threshold=None: the cells prepare their statement themselves, by name
    async with await AsyncConnection.connect(
        uri, autocommit=True, prepare_threshold=None
    ) as conn:
        await migrate(conn)
        # A saver connection prepares every statement (aio.py: prepare_threshold=0) and,
        # warm, runs its generic plan; the custom plan of a literal EXPLAIN can differ
        # (the hot-only filter), so every cell is timed and explained on the generic plan.
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        sizes = {"threads": threads, "per": per, "hot": hot}
        for statement in _FLEET_SQL:
            await conn.execute(statement, sizes)
        for with_hot in (False, True):
            if with_hot:
                for statement in _HOT_SQL:
                    await conn.execute(statement, sizes)
            await conn.execute("VACUUM ANALYZE checkpoints, opc_thread_head")
            for (arm, fname), query in _QUERIES.items():
                text = query.replace("%(limit)s", "$1").replace("%(filter)s", "$2")
                args: list[Any] = [PAGE]
                if "$2" in text:
                    args.append(Jsonb(_FILTERS[fname]))
                await conn.execute("PREPARE cell AS " + text)
                execute = sql.SQL("EXECUTE cell ({})").format(
                    sql.SQL(", ").join(map(sql.Literal, args))
                )
                cur = await conn.execute(
                    sql.SQL(
                        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY OFF, FORMAT JSON) {}"
                    ).format(execute)
                )
                explained = await cur.fetchone()
                assert explained is not None  # noqa: S101 -- EXPLAIN returns its plan
                plan: dict[str, Any] = explained[0][0]["Plan"]
                buffers = int(plan.get("Shared Hit Blocks", 0)) + int(
                    plan.get("Shared Read Blocks", 0)
                )
                ms: list[float] = []
                rows = 0
                for _ in range(LIST_SAMPLES):
                    t0 = time.perf_counter()
                    cur = await conn.execute(execute)
                    rows = len(await cur.fetchall())
                    ms.append((time.perf_counter() - t0) * 1e3)
                await conn.execute("DEALLOCATE cell")
                workload = f"list-{fname}{'-hot' if with_hot else ''}"
                gf.emit(
                    f"LIST threads={threads:<7} hot={hot if with_hot else 0:<5} "
                    f"{arm:<12} {fname:<9} rows={rows:<3} buffers={buffers:<8} "
                    f"p50/p95={_p(ms)}"
                )
                sys.stdout.flush()
                _cell(arm, workload, threads, "list_buffers", buffers, "buffers")
                _lat(arm, workload, threads, "list_ms", ms)
    await gf.drop_db(base_uri, gf.bench_db_name(f"s6_list_{threads}"))


async def run(args: Any) -> None:
    base_uri = _server.database_uri()
    gf.emit(f"server: {await gf.server_line(base_uri)}")
    gf.emit(f"pool size: {gf.POOL_SIZE} connections on every pooled arm")
    gf.emit(f"index: {ROOT_LATEST_INDEX_SQL}")
    t0 = time.perf_counter()
    empty: dict[str, gf.Measurement] = {}
    for name, arm in ARMS.items():
        empty[name] = await gf.empty_schema(base_uri, arm)
        gf.emit(
            f"EMPTY {name:<24} schema bytes after setup + VACUUM={empty[name].total_bytes:,}"
        )
        _cell(name, "empty-schema", 0, "total_bytes", empty[name].total_bytes, "bytes")
    for n in (int(x) for x in args.ns.split(",")):
        await sequential(base_uri, n, args.reps, empty)
    gf.emit(f"\n## Concurrent — K threads on one saver, {args.conc_steps} turns each")
    for k in (int(x) for x in args.ks.split(",")):
        await concurrent(base_uri, k, args.conc_steps, args.reps)
    await fanout(base_uri, args.fanout, args.fanout_steps, args.reps)
    gf.emit(f"\n## Listing — page of {PAGE}, {LIST_SAMPLES} calls per cell")
    for threads in (int(x) for x in args.list_threads.split(",")):
        await listing(
            base_uri,
            threads,
            args.list_per_thread,
            args.list_hot,
        )
    gf.emit(f"\nwall: {time.perf_counter() - t0:.0f}s")


def main() -> None:
    parser = argparse.ArgumentParser(prog=HARNESS)
    parser.add_argument("--ns", default="400", help="turns per sequential thread")
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--ks", default="8,32", help="concurrent thread counts")
    parser.add_argument("--conc-steps", type=int, default=50)
    parser.add_argument("--fanout", type=int, default=50, help="Send tasks per turn")
    parser.add_argument("--fanout-steps", type=int, default=20)
    parser.add_argument("--list-threads", default="1000,20000,100000")
    parser.add_argument("--list-per-thread", type=int, default=25)
    parser.add_argument(
        "--list-hot", type=int, default=5000, help="the hot thread's checkpoints"
    )
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
