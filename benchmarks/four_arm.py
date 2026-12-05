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
database with, and FULL would hide bloat that is a real cost of an arm; dead tuples are
recorded beside it. ``pg_total_relation_size`` counts heap, TOAST and indexes, of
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

    just bench-case four-arm
"""

from __future__ import annotations

import argparse
import asyncio
import functools
import sys
import time
from typing import Any

import _greenfield as gf
import _server
import _stats

HARNESS = "four_arm.py"
GRAPH_ARMS: dict[str, tuple[str, ...]] = {
    "W-graph": ("upstream", "upstream pipeline", "ours", "ours-core"),
    "W-delta": ("upstream", "ours", "ours-core"),
}
_cell = functools.partial(gf.cell, HARNESS)
_lat = functools.partial(gf.latency, HARNESS)
_p = gf.p50_p95
_q = gf.q_or_nan


# ──────────────────────────────────────────────────────────────── sequential


async def sequential(
    base_uri: str,
    graph_arms: dict[str, tuple[str, ...]],
    n: int,
    reps: int,
    empty: dict[str, int],
) -> None:
    gf.emit(f"\n## Sequential — one thread, N={n} turns through graph.ainvoke")
    for workload, arms in graph_arms.items():
        by_arm: dict[str, list[gf.Result]] = {}
        for rep in range(reps):
            for name in gf.rotated(arms, rep):
                r = await gf.run_cell(base_uri, workload, gf.ARMS[name], n, rep)
                gf.report_cell(r)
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
                f"above-empty/upstream={(rs[0].m.total_bytes - empty[name]) / (ref[0].m.total_bytes - empty['upstream']):.3f} "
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
                    lag: list[float] = []
                    sampler = asyncio.create_task(_loop_lag(lag)) if lag_run else None
                    c0, t0 = time.process_time(), time.perf_counter()
                    await asyncio.gather(
                        *(
                            gf.drive_graph(graph, messages, steps, f"t{t}")
                            for t in range(k)
                        )
                    )
                    wall = time.perf_counter() - t0
                    if sampler is not None:
                        sampler.cancel()
                    cpu_ms = (time.process_time() - c0) * 1e3
                    peak_kb = gf.proc_kb("VmHWM") - rss0
                    for t in range(k):
                        snap = await graph.aget_state(
                            {"configurable": {"thread_id": f"t{t}"}}
                        )
                        if gf.serialized(snap.values["messages"]) != expected:
                            msg = f"concurrent {workload}/{name}/K={k}: thread t{t} did not round-trip"
                            raise AssertionError(msg)
                    puts = saver.put_ms
                    locks = [c.lock_ms for c in saver.puts]
                await gf.drop_db(base_uri, gf.bench_db_name(db))
                turns = k * steps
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
                    # Each put's wall time split at the saver's choke points;
                    # "other" is the rest (serde dumps and event-loop scheduling)
                    calls = saver.puts
                    parts = {
                        "pool_wait": [c.pool_ms for c in calls],
                        "statement": [c.stmt_ms - c.pool_ms for c in calls],
                        "codec_queue": [c.codec_wait_ms for c in calls],
                        "codec_run": [c.codec_run_ms for c in calls],
                        # the work was done; the coroutine waited for the loop to resume it
                        "codec_resume": [
                            c.codec_ms - c.codec_wait_ms - c.codec_run_ms for c in calls
                        ],
                        "other": [c.wall_ms - c.stmt_ms - c.codec_ms for c in calls],
                    }
                    gf.emit(
                        f"     split {workload} K={k} rep={rep} {name}: "
                        + " ".join(f"{p} p50/p95={_p(xs)}" for p, xs in parts.items())
                    )
                    for p, xs in parts.items():
                        _lat(name, wl, k, f"aput_{p}_ms{rs}", xs)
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


# ──────────────────────────────────────────────────────────────── driver


async def run(args: Any) -> None:
    base_uri = _server.database_uri()
    gf.emit(f"server: {await gf.server_line(base_uri)}")
    gf.emit(f"pool size: {gf.POOL_SIZE} connections on every pooled arm")
    t0 = time.perf_counter()
    empty: dict[str, int] = {}
    graph_arms = {
        workload: kept
        for workload, arms in GRAPH_ARMS.items()
        if (
            kept := tuple(
                a for a in arms if gf.in_arms(args.arms, a, delta=workload == "W-delta")
            )
        )
    }
    for name in dict.fromkeys(a for arms in graph_arms.values() for a in arms):
        empty[name] = await gf.empty_schema_bytes(base_uri, gf.ARMS[name])
        gf.emit(f"EMPTY {name:<18} schema bytes after setup + VACUUM={empty[name]:,}")
        _cell(name, "empty-schema", 0, "total_bytes", empty[name], "bytes")
    for n in (int(x) for x in args.ns.split(",")):
        await sequential(base_uri, graph_arms, n, args.reps, empty)
    gf.emit(
        f"\n## Concurrent — K threads on one saver, {args.conc_steps} turns each "
        f"({args.reps} repetitions, arms interleaved inside each)"
    )
    for k in (int(x) for x in args.ks.split(",")):
        await concurrent(base_uri, graph_arms, k, args.conc_steps, args.reps)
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
