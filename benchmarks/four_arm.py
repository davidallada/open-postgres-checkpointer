"""The four arms of the benchmark rule on the chatbot graph, sequential and concurrent.

Arms, each a saver from ``_greenfield.ARMS`` driven through ``graph.ainvoke``:

``upstream`` / ``upstream pipeline``  on the plain ``add_messages`` graph (``W-graph``)
``upstream``                          on the ``DeltaChannel`` graph (``W-delta``)
``ours``                              on both graphs: our saver with patches on
``ours-core``                         on both graphs: our saver in full-copies mode, rows
                                      written exactly as upstream writes them

Every arm runs on a pool of ``_greenfield.POOL_SIZE`` connections except ``upstream
pipeline``, which is one connection in pipeline mode: upstream refuses a pool together
with a pipeline (``aio.py:57-60``).

Sequential: one thread of N turns per arm (``--ns``, default 400), repeated ``--reps`` times with
the arms interleaved inside each repeat, the order rotated by one arm per repeat. Each cell's
database is dropped once measured, so its pages are not flushed during the next arm's run. Bytes per table after a plain ``VACUUM
(ANALYZE)``: plain rather than FULL because it is what autovacuum leaves a running
database with, and FULL would hide bloat that is a real cost of an arm.
``pg_total_relation_size`` counts heap, TOAST and indexes, of
upstream's four tables and every ``opc_*`` table (the benchmark rule: our side tables count), raw and above the
arm's empty schema (every table and index after setup and VACUUM, before a write; the disk
bars are judged on the latter). Latency: ``aput`` over the last ``PUT_WINDOW`` puts,
``aget_tuple`` of the latest checkpoint, client process CPU per turn, VmHWM growth.

Concurrent: K threads advanced at once through one saver (``asyncio.gather``), each for
``--conc-steps`` turns, ``--reps`` times with the arms interleaved and rotated as above.
Throughput in turns per second; ``aput`` and, on upstream's arms, its wait on the saver-wide
lock per put (our arms hold no lock); the bar is judged on the median
of the per-repetition ``aput`` p50s. Event-loop lag comes from one more run per arm, after the
repetitions, that reports nothing else: its 1 ms sampler costs CPU and loop turns that would
otherwise land in the measured runs' figures. ``ours-core``'s upstream tables should equal
``upstream``'s (full-copies mode writes upstream's rows); its total exceeds upstream's only by
``opc_thread_head``, which every mode writes (ADR-0022).

Shapes, sequential only, on each graph's arms: ``W-send`` / ``W-send-delta`` (the reply
``Send``s to parallel workers) and ``W-interrupt`` / ``W-interrupt-delta`` (each turn stops
at an ``interrupt`` and is resumed); see ``_greenfield``'s workloads. ``W-delta-nostats``
is ``W-delta`` on tables never analysed, beside it.

Planner statistics, in every section (the sync savers' included): each run drives its first
``_greenfield.warmup_turns`` turns untimed, runs ``ANALYZE`` (except ``W-delta-nostats``) and
times the rest; every figure but disk, RSS and a sequential cell's ``seed`` (the whole run's
wall time) covers the timed turns only.

Every arm, in both sections, also times ``aput_writes`` and ``aget_delta_channel_history``
(only a ``DeltaChannel`` graph reads the latter) while the graph ran: wall time, and per
call upstream's lock wait or our saver's split (as ``aput``'s concurrent split).

Sync savers: upstream's ``PostgresSaver`` and our ``OpenPostgresCheckpointer`` on the plain
graph through ``graph.invoke``, each on a pool of ``POOL_SIZE``: one thread of N turns
(``put`` over the last ``PUT_WINDOW`` puts, ``get_tuple``), then ``SYNC_KS`` threads at once
for ``--conc-steps`` turns each. Speed only: both write the rows their async twins write.

    just bench-case four-arm
"""

from __future__ import annotations

import argparse
import asyncio
import functools
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from typing import TYPE_CHECKING, Any

import _greenfield as gf
import _server
import _stats
from langgraph.checkpoint.postgres import PostgresSaver
from psycopg import Connection
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from open_postgres_checkpointer import OpenPostgresCheckpointer

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
    )

HARNESS = "four_arm.py"
GRAPH_ARMS: dict[str, tuple[str, ...]] = {
    "W-graph": ("upstream", "upstream pipeline", "ours", "ours-core"),
    "W-delta": ("upstream", "ours", "ours-core"),
}
#: Sequential only: each shape on its graph's arms.
SHAPE_ARMS: dict[str, tuple[str, ...]] = {
    "W-send": GRAPH_ARMS["W-graph"],
    "W-send-delta": GRAPH_ARMS["W-delta"],
    "W-interrupt": GRAPH_ARMS["W-graph"],
    "W-interrupt-delta": GRAPH_ARMS["W-delta"],
    "W-delta-nostats": GRAPH_ARMS["W-delta"],
}
SYNC_ARMS = ("upstream sync", "ours sync")
#: Threads at once on one sync saver: one, and one per pool connection.
SYNC_KS = (1, gf.POOL_SIZE)
_cell = functools.partial(gf.cell, HARNESS)
_lat = functools.partial(gf.latency, HARNESS)
_p = gf.p50_p95
_q = gf.q_or_nan


def _split(calls: Sequence[gf.Call]) -> dict[str, list[float]]:
    """Each of our saver's calls' wall time split at its choke points; "other" is the
    rest (serde dumps and event-loop scheduling)."""
    return {
        "pool_wait": [c.pool_ms for c in calls],
        "statement": [c.stmt_ms - c.pool_ms for c in calls],
        "codec_queue": [c.codec_wait_ms for c in calls],
        "codec_run": [c.codec_run_ms for c in calls],
        # the work was done; the coroutine waited for the loop to resume it
        "codec_resume": [c.codec_ms - c.codec_wait_ms - c.codec_run_ms for c in calls],
        "other": [c.wall_ms - c.stmt_ms - c.codec_ms for c in calls],
    }


def _op_cells(
    name: str,
    workload: str,
    n: int,
    rs: str,
    label: str,
    writes: Sequence[gf.Call],
    histories: Sequence[gf.Call],
) -> None:
    """``aput_writes`` and ``aget_delta_channel_history`` of one run: wall time, then
    upstream's lock wait or our split, as a line and cells."""
    core = gf.ARMS[name].core
    for op, calls in (
        ("aput_writes", writes),
        ("aget_delta_channel_history", histories),
    ):
        if not calls:
            continue  # a plain graph reads no delta history
        walls = [c.wall_ms for c in calls]
        parts = _split(calls) if core else {"lock_wait": [c.lock_ms for c in calls]}
        gf.emit(
            f"     {op} {label} {name}: calls={len(calls)} wall p50/p95={_p(walls)} "
            + " ".join(f"{p} p50/p95={_p(xs)}" for p, xs in parts.items())
        )
        _lat(name, workload, n, f"{op}_ms{rs}", walls)
        for p, xs in parts.items():
            _lat(name, workload, n, f"{op}_{p}_ms{rs}", xs)


# ──────────────────────────────────────────────────────────────── sequential


async def sequential(
    base_uri: str,
    graph_arms: dict[str, tuple[str, ...]],
    n: int,
    reps: int,
    empty: dict[str, gf.Measurement],
) -> None:
    gf.emit(f"\n## Sequential — one thread, N={n} turns through graph.ainvoke")
    for workload, arms in graph_arms.items():
        by_arm: dict[str, list[gf.Result]] = {}
        for rep in range(reps):
            for name in gf.rotated(arms, rep):
                r = await gf.run_cell(base_uri, workload, gf.ARMS[name], n, rep)
                gf.report_cell(r)
                _op_cells(
                    name,
                    workload,
                    n,
                    f":rep{rep}",
                    f"{workload} N={n} rep={rep}",
                    r.writes,
                    r.histories,
                )
                sys.stdout.flush()
                by_arm.setdefault(name, []).append(r)
                window = r.put_ms[-gf.PUT_WINDOW :]
                _lat(name, workload, n, f"aput_ms:rep{rep}", window)
                _lat(name, workload, n, f"aget_tuple_ms:rep{rep}", r.get_ms)
                _lat(
                    name, workload, n, f"client_cpu_ms_per_turn:rep{rep}", r.step_cpu_ms
                )
                if rep == 0:
                    gf.emit_disk_cells(
                        HARNESS, name, workload, n, r.m, empty[name], r.peak_rss_kb
                    )
        ref = by_arm.get("upstream")  # absent when --arms leaves it out
        ref_puts = [x for r in ref or () for x in r.put_ms[-gf.PUT_WINDOW :]]
        for name, rs in by_arm.items():
            puts = [x for r in rs for x in r.put_ms[-gf.PUT_WINDOW :]]
            gets = [x for r in rs for x in r.get_ms]
            cpu = [x for r in rs for x in r.step_cpu_ms]
            vs_upstream = (
                f"bytes/upstream={rs[0].m.total_bytes / ref[0].m.total_bytes:.3f} "
                f"above-empty/upstream={(rs[0].m.total_bytes - empty[name].total_bytes) / (ref[0].m.total_bytes - empty['upstream'].total_bytes):.3f} "
                if ref
                else ""
            )
            put_vs_upstream = (
                f"p50/upstream={_q(puts, 0.5) / _q(ref_puts, 0.5):.2f} "
                f"vs-upstream={_stats.compare(puts, ref_puts)} "
                if ref
                else ""
            )
            gf.emit(
                f"SUMMARY seq {workload:<8} {name:<18} {vs_upstream}"
                f"aput p50/p95(last{gf.PUT_WINDOW}, pooled reps)={_p(puts)} "
                f"{put_vs_upstream}"
                f"get p50/p95={_p(gets)} "
                f"client cpu/turn p50={_q(cpu, 0.5):.2f}ms "
                f"rss growth={rs[0].peak_rss_kb / 1024:.1f}MB"
            )


# ──────────────────────────────────────────────────────────────── concurrent


async def _loop_lag(out: list[float]) -> None:
    """How late a 1 ms sleep wakes, in ms, until cancelled: the event loop's backlog."""
    while True:
        t = time.perf_counter()
        await asyncio.sleep(0.001)
        out.append((time.perf_counter() - t) * 1e3 - 1)


async def concurrent(
    base_uri: str, graph_arms: dict[str, tuple[str, ...]], k: int, steps: int, reps: int
) -> None:
    messages = gf.build_conversation(steps)
    expected = gf.serialized(messages[: 2 * steps])
    warm = gf.warmup_turns(steps)
    p50s: dict[tuple[str, str], list[float]] = {}
    # the last run of each arm is the loop-lag run
    for rep in range(reps + 1):
        lag_run = rep == reps
        for workload, arms in graph_arms.items():
            for name in gf.rotated(arms, rep):
                arm = gf.ARMS[name]
                db = f"s1_conc_{workload}_{name}_{k}_{rep}"
                uri = await gf.new_db(base_uri, db)
                rss0 = gf.reset_peak_rss()
                async with gf.open_saver(uri, arm) as saver:
                    graph = gf.build_graph(
                        messages, delta=workload == "W-delta"
                    ).compile(checkpointer=saver)
                    await asyncio.gather(
                        *(
                            gf.drive_graph(graph, messages, warm, f"t{t}")
                            for t in range(k)
                        )
                    )
                    await gf.start_timing(uri, saver, analysed=True)
                    lag: list[float] = []
                    sampler = asyncio.create_task(_loop_lag(lag)) if lag_run else None
                    c0, t0 = time.process_time(), time.perf_counter()
                    await asyncio.gather(
                        *(
                            gf.drive_graph(graph, messages, steps, f"t{t}", first=warm)
                            for t in range(k)
                        )
                    )
                    wall = time.perf_counter() - t0
                    if sampler is not None:
                        sampler.cancel()
                    writes, histories = (
                        list(saver.write_calls),
                        list(saver.history_calls),
                    )
                    cpu_ms = (time.process_time() - c0) * 1e3
                    peak_kb = gf.proc_kb("VmHWM") - rss0
                    for t in range(k):
                        snap = await graph.aget_state(
                            {"configurable": {"thread_id": f"t{t}"}}
                        )
                        if gf.serialized(snap.values["messages"]) != expected:
                            msg = f"concurrent {workload}/{name}/K={k}: thread t{t} did not round-trip"
                            raise AssertionError(msg)
                    timed_puts = list(saver.puts)
                    puts = saver.put_ms
                    locks = [c.lock_ms for c in timed_puts]
                await gf.drop_db(base_uri, gf.bench_db_name(db))
                turns = k * (steps - warm)
                wl = f"{workload}-concurrent"
                if lag_run:
                    gf.emit(
                        f"LAG  {workload:<8} K={k:<3} {name:<18} "
                        f"loop lag p50/p95={_p(lag)} (a run that reports nothing else)"
                    )
                    _lat(name, wl, k, "loop_lag_ms", lag)
                    continue
                gf.emit(
                    f"CONC {workload:<8} K={k:<3} rep={rep} {name:<18} "
                    f"turns/s={turns / wall:8.1f} aput p50/p95={_p(puts)} "
                    + ("" if arm.core else f"lock wait p50/p95={_p(locks)} ")
                    + f"client cpu/turn={cpu_ms / turns:.2f}ms rss growth={peak_kb / 1024:.1f}MB "
                    f"puts={len(puts)} roundtrip=ok({k} threads)"
                )
                sys.stdout.flush()
                rs = f":rep{rep}"
                _cell(
                    name, wl, k, f"throughput_turns_per_s{rs}", turns / wall, "turns/s"
                )
                _cell(name, wl, k, f"client_cpu_ms_per_turn{rs}", cpu_ms / turns, "ms")
                _cell(name, wl, k, f"peak_rss_growth_kb{rs}", peak_kb, "KB")
                _lat(name, wl, k, f"aput_ms{rs}", puts)
                if not arm.core:  # ours has no saver-wide lock
                    _lat(name, wl, k, f"aput_lock_wait_ms{rs}", locks)
                if arm.core:
                    parts = _split(timed_puts)
                    gf.emit(
                        f"     split {workload} K={k} rep={rep} {name}: "
                        + " ".join(f"{p} p50/p95={_p(xs)}" for p, xs in parts.items())
                    )
                    for p, xs in parts.items():
                        _lat(name, wl, k, f"aput_{p}_ms{rs}", xs)
                _op_cells(
                    name, wl, k, rs, f"{workload} K={k} rep={rep}", writes, histories
                )
                p50s.setdefault((workload, name), []).append(_q(puts, 0.5))
    # The concurrency bar is judged on the median of the per-repetition p50s: one
    # K-thread race is too noisy to judge alone.
    for (workload, name), xs in p50s.items():
        median = _stats.quantile(xs, 0.5)
        gf.emit(
            f"CONC-MEDIAN {workload:<8} K={k:<3} {name:<18} aput p50 per rep="
            f"{', '.join(f'{x:.2f}' for x in xs)}ms median={median:.2f}ms"
        )
        _cell(
            name,
            f"{workload}-concurrent",
            k,
            "aput_p50_median_of_reps_ms",
            median,
            "ms",
        )


# ──────────────────────────────────────────────────────────────── sync savers


class _SyncTimed:
    """Each ``put``'s wall time, for the sync saver it is mixed into."""

    put_ms: list[float]

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        t0 = time.perf_counter()
        out = super().put(config, checkpoint, metadata, new_versions)  # pyright: ignore[reportAttributeAccessIssue] -- the saver it is mixed into
        self.put_ms.append((time.perf_counter() - t0) * 1e3)
        return out


class _UpstreamSync(_SyncTimed, PostgresSaver):
    pass


class _OursSync(_SyncTimed, OpenPostgresCheckpointer):
    pass


@contextmanager
def _sync_saver(uri: str, name: str) -> Iterator[_UpstreamSync | _OursSync]:
    """The sync saver *name*, set up, on a pool of ``POOL_SIZE`` connections."""
    with PostgresSaver.from_conn_string(uri) as plain:
        plain.setup()
    with ExitStack() as stack:
        saver: _UpstreamSync | _OursSync
        if name == "ours sync":
            saver = stack.enter_context(
                _OursSync.from_conn_string(
                    uri, min_size=gf.POOL_SIZE, max_size=gf.POOL_SIZE
                )
            )
            saver.setup()  # our own tables; upstream's are already there
            # from_conn_string opens its pool without waiting; fill it before the first
            # timed put, as the upstream arm's pool.wait() does
            saver._run(saver._saver.pool.wait())
        else:
            # The async arms' pool settings (_greenfield.open_saver).
            pool = stack.enter_context(
                ConnectionPool(
                    uri,
                    min_size=gf.POOL_SIZE,
                    max_size=gf.POOL_SIZE,
                    kwargs={
                        "autocommit": True,
                        "prepare_threshold": 0,
                        "row_factory": dict_row,
                    },
                    open=False,
                )
            )
            pool.wait()
            saver = _UpstreamSync(conn=pool)
        saver.put_ms = []
        yield saver


def _sync_run(
    uri: str, name: str, turns: int, k: int
) -> tuple[list[float], list[float], float]:
    """*k* threads of *turns* turns each through ``graph.invoke`` on one sync saver, the
    first quarter untimed and then ``ANALYZE`` (``gf.STATISTICS_LINE``): the timed turns'
    puts, then ``READ_SAMPLES`` timed ``get_tuple`` of thread t0, and the timed turns' wall."""
    messages = gf.build_conversation(turns)
    expected = gf.serialized(messages)
    warm = gf.warmup_turns(turns)
    with _sync_saver(uri, name) as saver:
        graph = gf.build_graph(messages, delta=False).compile(checkpointer=saver)

        def drive(t: int, first: int, last: int) -> None:
            config = gf.thread_config(f"t{t}")
            for i in range(first, last):
                graph.invoke({"messages": [messages[2 * i]]}, config)

        with ThreadPoolExecutor(k) as threads:
            list(threads.map(drive, range(k), [0] * k, [warm] * k))
        with Connection.connect(uri, autocommit=True) as conn:
            conn.execute("ANALYZE")
        saver.put_ms = []
        t0 = time.perf_counter()
        with ThreadPoolExecutor(k) as threads:
            list(threads.map(drive, range(k), [warm] * k, [turns] * k))
        wall = time.perf_counter() - t0
        gets: list[float] = []
        config: Any = {"configurable": {"thread_id": "t0", "checkpoint_ns": ""}}
        for _ in range(gf.READ_SAMPLES):
            t1 = time.perf_counter()
            saver.get_tuple(config)
            gets.append((time.perf_counter() - t1) * 1e3)
        for t in range(k):
            snap = graph.get_state(gf.thread_config(f"t{t}"))
            if gf.serialized(snap.values["messages"]) != expected:
                msg = f"sync {name}/K={k}: thread t{t} did not round-trip"
                raise AssertionError(msg)
        return list(saver.put_ms), gets, wall


async def sync_savers(
    base_uri: str,
    names: Sequence[str],
    ns: Sequence[int],
    steps: int,
    reps: int,
) -> None:
    gf.emit(
        "\n## Sync savers — graph.invoke on the plain graph from plain threads: one "
        f"thread of N turns, then K threads of {steps} turns each on one saver"
    )

    async def run(name: str, db: str, turns: int, k: int) -> Any:
        uri = await gf.new_db(base_uri, db)
        out = await asyncio.to_thread(_sync_run, uri, name, turns, k)
        await gf.drop_db(base_uri, gf.bench_db_name(db))
        return out

    for n in ns:
        by_arm: dict[str, tuple[list[float], list[float]]] = {}
        for rep in range(reps):
            for name in gf.rotated(names, rep):
                puts, gets, _ = await run(name, f"sync_{name}_{n}_{rep}", n, 1)
                window = puts[-gf.PUT_WINDOW :]
                gf.emit(
                    f"SYNC W-graph N={n:<5} rep={rep} {name:<14} puts={len(puts)} "
                    f"put p50/p95(last{len(window)})={_p(window)} get p50/p95={_p(gets)}"
                )
                sys.stdout.flush()
                _lat(name, "W-graph-sync", n, f"put_ms:rep{rep}", window)
                _lat(name, "W-graph-sync", n, f"get_tuple_ms:rep{rep}", gets)
                pooled = by_arm.setdefault(name, ([], []))
                pooled[0].extend(window)
                pooled[1].extend(gets)
        ref = by_arm.get("upstream sync")
        for name, (puts, gets) in by_arm.items():
            gf.emit(
                f"SUMMARY sync-seq W-graph {name:<14} "
                f"put p50/p95(last{gf.PUT_WINDOW}, pooled reps)={_p(puts)} "
                + (
                    f"p50/upstream sync={_q(puts, 0.5) / _q(ref[0], 0.5):.2f} "
                    f"vs-upstream sync={_stats.compare(puts, ref[0])} "
                    if ref
                    else ""
                )
                + f"get p50/p95={_p(gets)}"
            )
    for k in SYNC_KS:
        for rep in range(reps):
            for name in gf.rotated(names, rep):
                puts, _, wall = await run(name, f"sync_conc_{name}_{k}_{rep}", steps, k)
                turns_per_s = k * (steps - gf.warmup_turns(steps)) / wall
                gf.emit(
                    f"SYNC-CONC W-graph K={k:<3} rep={rep} {name:<14} "
                    f"turns/s={turns_per_s:8.1f} put p50/p95={_p(puts)} "
                    f"puts={len(puts)} roundtrip=ok({k} threads)"
                )
                sys.stdout.flush()
                wl = "W-graph-sync-concurrent"
                _cell(
                    name,
                    wl,
                    k,
                    f"throughput_turns_per_s:rep{rep}",
                    turns_per_s,
                    "turns/s",
                )
                _lat(name, wl, k, f"put_ms:rep{rep}", puts)


# ──────────────────────────────────────────────────────────────── driver


async def run(args: Any) -> None:
    base_uri = _server.database_uri()
    gf.emit(f"server: {await gf.server_line(base_uri)}")
    gf.emit(f"pool size: {gf.POOL_SIZE} connections on every pooled arm")
    gf.emit(gf.STATISTICS_LINE)
    t0 = time.perf_counter()
    empty: dict[str, gf.Measurement] = {}
    graph_arms, shape_arms = (
        {
            workload: kept
            for workload, arms in table.items()
            if (
                kept := tuple(
                    a
                    for a in arms
                    if gf.in_arms(args.arms, a, delta=gf.WORKLOADS[workload].delta)
                )
            )
        }
        for table in (GRAPH_ARMS, SHAPE_ARMS)
    )
    for name in dict.fromkeys(a for arms in graph_arms.values() for a in arms):
        empty[name] = await gf.empty_schema(base_uri, gf.ARMS[name])
        gf.emit(
            f"EMPTY {name:<18} schema bytes after setup + VACUUM={empty[name].total_bytes:,}"
        )
        _cell(name, "empty-schema", 0, "total_bytes", empty[name].total_bytes, "bytes")
    ns = [int(x) for x in args.ns.split(",")]
    for n in ns:
        await sequential(base_uri, graph_arms | shape_arms, n, args.reps, empty)
    gf.emit(
        f"\n## Concurrent — K threads on one saver, {args.conc_steps} turns each "
        f"({args.reps} repetitions, arms interleaved inside each)"
    )
    for k in (int(x) for x in args.ks.split(",")):
        await concurrent(base_uri, graph_arms, k, args.conc_steps, args.reps)
    if sync_arms := [a for a in SYNC_ARMS if gf.in_arms(args.arms, a, delta=False)]:
        await sync_savers(base_uri, sync_arms, ns, args.conc_steps, args.reps)
    gf.emit(f"\nwall: {time.perf_counter() - t0:.0f}s")


def main() -> None:
    parser = argparse.ArgumentParser(prog=HARNESS)
    parser.add_argument(
        "--ns", default="400", help="turns per sequential thread, comma list"
    )
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--ks", default="1,8,32", help="concurrent thread counts")
    parser.add_argument("--conc-steps", type=int, default=100)
    gf.add_arms_argument(parser)
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
