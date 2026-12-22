# pyright: reportPrivateUsage=false
"""Where one ``DeltaChannel`` chat turn's wall time goes, per saver call (issue #47).

Arms on the ``W-delta`` graph, one thread (K=1) of ``--steps`` turns through
``graph.ainvoke``, ``--reps`` times with the arms interleaved and rotated as in
``four_arm.py``: ``upstream``, ``ours``, ``ours-core``, and ``ours plain-writes`` (patches
on, pending writes stored uncompressed: a switch local to this harness, see
:func:`_plain_writes`). Each arm runs twice per repetition: analysed after its warm-up
(``W-delta``) and never analysed (``W-delta-nostats``); see ``_greenfield``'s planner
statistics. Only the turns after the warm-up are timed and profiled; the ``history plans``
line reads the connections' plan counters, which also count the warm-up's executions.

Per turn, every saver call (``aget_tuple``, ``aget_delta_channel_history``, ``aput``,
``aput_writes``, ``alist``) is timed start to end. A turn's wall time is attributed by
sweeping it: each instant goes in equal shares to the calls in flight then, or to "no saver
call" when none is, so the attributed parts add up to the turn. Beside it: calls per turn,
mean ms per call, client CPU per turn, and each history read's statement time (ours: the
saver's ``_fetch``; upstream: its cursor's ``execute`` plus ``fetchall``).

After each run, on its database: ``pg_prepared_statements``' generic and custom plan counts
for the history statements on every pool connection, and ``EXPLAIN (ANALYZE)`` planning and
execution time of our history statement (ours arms) and of upstream's first stage-1 page
(every arm) at ``EXPLAIN_TARGETS`` checkpoints spread along the thread.

Disk, sequential: ``upstream``, ``ours`` and ``ours plain-writes`` on a ``--disk-n``-turn
``W-delta`` thread, bytes after ``VACUUM`` as ``four_arm.py`` measures them; ADR-0005's bar
for this graph is 1.05x upstream.

    just bench-case turn-profile
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import functools
import itertools
import sys
import time
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import _greenfield as gf
import _server

# upstream's own stage-1 SQL, EXPLAINed beside ours
from langgraph.checkpoint.postgres.base import _build_delta_stage1_sql
from psycopg import AsyncConnection

from open_postgres_checkpointer import _patch, _sql

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator, Sequence

HARNESS = "turn_profile.py"
WORKLOAD = "W-delta"
OPS = (
    "aget_tuple",
    "aget_delta_channel_history",
    "aput",
    "aput_writes",
    "alist",
)
NONE = "no saver call"
#: Checkpoints of the thread, evenly spread from its first to its latest, that EXPLAIN runs at.
EXPLAIN_TARGETS = 10
PLAIN_WRITES = gf.Arm("ours plain-writes", core=True, patches=True)
ARMS = (gf.ARMS["upstream"], gf.ARMS["ours"], gf.ARMS["ours-core"], PLAIN_WRITES)
DISK_ARMS = (gf.ARMS["upstream"], gf.ARMS["ours"], PLAIN_WRITES)
_cell = functools.partial(gf.cell, HARNESS)
_lat = functools.partial(gf.latency, HARNESS)
_p = gf.p50_p95


@contextlib.contextmanager
def _plain_writes(arm: gf.Arm) -> Generator[None]:
    """For ``ours plain-writes``, store pending writes as upstream does: ``aput_writes`` is
    ``_patch.encode``'s only caller with ``version=""`` (``aio.py``), so blobs stay as they are."""
    if arm is not PLAIN_WRITES:
        yield
        return
    encode = _patch.encode

    def plain(typ: str, raw: bytes, base: Any, version: str, **kw: Any) -> Any:
        if version == "":
            return _patch.Encoded(typ, raw, None)
        return encode(typ, raw, base, version, **kw)

    _patch.encode = plain  # benchmark-local switch
    try:
        yield
    finally:
        _patch.encode = encode


@dataclass
class Span:
    op: str
    start: float
    end: float = 0.0
    stmt_ms: float = 0.0  # upstream's history read: its cursor's statements


_SPAN: ContextVar[Span | None] = ContextVar("tp_span", default=None)


@dataclass
class Run:
    turns: list[tuple[float, float, float]] = field(
        default_factory=list
    )  # start, end, cpu ms
    spans: list[Span] = field(default_factory=list)


def _instrument(saver: Any, run: Run, *, core: bool) -> None:
    """Record a :class:`Span` per saver call, by wrapping the instance's methods."""
    for op in OPS:
        inner = getattr(saver, op)
        if op == "alist":

            def wrapped_gen(*a: Any, _inner: Any = inner, **kw: Any) -> Any:
                async def gen() -> Any:
                    span = Span("alist", time.perf_counter())
                    try:
                        async for x in _inner(*a, **kw):
                            yield x
                    finally:
                        span.end = time.perf_counter()
                        run.spans.append(span)

                return gen()

            setattr(saver, op, wrapped_gen)
            continue

        async def wrapped(
            *a: Any, _inner: Any = inner, _op: str = op, **kw: Any
        ) -> Any:
            span = Span(_op, time.perf_counter())
            reset = _SPAN.set(span)
            try:
                return await _inner(*a, **kw)
            finally:
                _SPAN.reset(reset)
                span.end = time.perf_counter()
                run.spans.append(span)

        setattr(saver, op, wrapped)
    if core:
        return
    cursor_cm = saver._cursor

    @contextlib.asynccontextmanager
    async def timed_cursor(*a: Any, **kw: Any) -> AsyncGenerator[Any]:
        async with cursor_cm(*a, **kw) as cur:
            span = _SPAN.get()
            if span is None or span.op != "aget_delta_channel_history":
                yield cur
                return
            yield _TimedCursor(cur, span)

    saver._cursor = timed_cursor


class _TimedCursor:
    """Upstream's cursor, with ``execute`` and ``fetchall`` time added to the span."""

    def __init__(self, cur: Any, span: Span) -> None:
        self._cur, self._span = cur, span

    async def execute(self, *a: Any, **kw: Any) -> Any:
        t = time.perf_counter()
        try:
            return await self._cur.execute(*a, **kw)
        finally:
            self._span.stmt_ms += (time.perf_counter() - t) * 1e3

    async def fetchall(self) -> Any:
        t = time.perf_counter()
        try:
            return await self._cur.fetchall()
        finally:
            self._span.stmt_ms += (time.perf_counter() - t) * 1e3


def _attribute(run: Run) -> list[dict[str, float]]:
    """Each turn's wall time in ms, split over the calls in flight (equal shares)."""
    out: list[dict[str, float]] = []
    spans = sorted(run.spans, key=lambda s: s.start)
    for t0, t1, _ in run.turns:
        inside = [s for s in spans if s.end > t0 and s.start < t1]
        edges = sorted(
            {t0, t1, *(min(max(x, t0), t1) for s in inside for x in (s.start, s.end))}
        )
        parts: dict[str, float] = dict.fromkeys((*OPS, NONE), 0.0)
        for a, b in itertools.pairwise(edges):
            live = [s.op for s in inside if s.start <= a and s.end >= b]
            if not live:
                parts[NONE] += (b - a) * 1e3
            for op in live:
                parts[op] += (b - a) * 1e3 / len(live)
        out.append(parts)
    return out


async def _plan_counts(saver: Any, *, core: bool) -> str:
    """Generic and custom plans of the history statements, summed over the pool's connections."""
    pool = saver.pool if core else saver.conn
    marker = "WITH RECURSIVE walk" if core else "AS ver_0"
    conns = [await pool.getconn() for _ in range(gf.POOL_SIZE)]
    generic = custom = names = 0
    try:
        for conn in conns:
            cur = await conn.execute(
                "SELECT generic_plans, custom_plans FROM pg_prepared_statements"
                " WHERE strpos(statement, %s) > 0",
                (marker,),
            )
            for row in await cur.fetchall():
                names += 1
                generic += row["generic_plans"]
                custom += row["custom_plans"]
    finally:
        for conn in conns:
            await pool.putconn(conn)
    return f"prepared names={names} generic_plans={generic} custom_plans={custom}"


async def _explain(uri: str, *, core: bool) -> dict[str, list[float]]:
    """Planning and execution ms of the history statements at EXPLAIN_TARGETS checkpoints."""
    out: dict[str, list[float]] = {}
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT checkpoint_id FROM checkpoints WHERE thread_id = 't0'"
            " AND checkpoint_ns = '' ORDER BY checkpoint_id"
        )
        ids: list[str] = [r[0] for r in await cur.fetchall()]
        step = max(1, (len(ids) - 1) // (EXPLAIN_TARGETS - 1))
        targets = [*ids[::step][: EXPLAIN_TARGETS - 1], ids[-1]]
        stage1 = _build_delta_stage1_sql(["messages"], paged=True, include_cursor=True)
        for target in targets:
            runs: list[tuple[str, Any, Any]] = [
                (
                    "upstream stage-1 page",
                    stage1,
                    ["messages"] * 4 + ["t0", "", target, 1024],
                )
            ]
            if core:
                runs.append(
                    (
                        "ours history",
                        _sql.DELTA_HISTORY_BY_ID_SQL,
                        {
                            "thread_id": "t0",
                            "checkpoint_ns": "",
                            "checkpoint_id": target,
                            "channels": ["messages"],
                        },
                    )
                )
            for label, sql, params in runs:
                cur = await conn.execute(
                    "EXPLAIN (ANALYZE, FORMAT JSON) " + sql, params, prepare=False
                )
                row = await cur.fetchone()
                if row is None:
                    raise RuntimeError(label)
                plan: dict[str, Any] = row[0][0]
                out.setdefault(f"{label} planning", []).append(plan["Planning Time"])
                out.setdefault(f"{label} execution", []).append(plan["Execution Time"])
    return out


async def _one_run(
    base_uri: str, arm: gf.Arm, workload: str, steps: int, rep: int
) -> tuple[Run, list[gf.Call], str, dict[str, list[float]]]:
    db = f"tp_{workload}_{arm.name}_{rep}"
    uri = await gf.new_db(base_uri, db)
    run = Run()
    messages = gf.build_conversation(steps)
    statistics = gf.WORKLOADS[workload].statistics
    with _plain_writes(arm):
        async with gf.open_saver(uri, arm) as saver:
            if not statistics:
                await gf.autovacuum_off(uri)
            _instrument(saver, run, core=arm.core)
            graph = gf.build_graph(messages, delta=True).compile(checkpointer=saver)
            config: Any = {"configurable": {"thread_id": "t0"}}
            warm = gf.warmup_turns(steps)
            await gf.drive_graph(graph, messages, warm, "t0")
            await gf.start_timing(uri, saver, analysed=statistics)
            run.spans.clear()
            for t in range(warm, steps):
                c0, t0 = time.process_time(), time.perf_counter()
                await graph.ainvoke({"messages": [messages[2 * t]]}, config)
                run.turns.append(
                    (t0, time.perf_counter(), (time.process_time() - c0) * 1e3)
                )
            histories = list(saver.history_calls)
            plans = await _plan_counts(saver, core=arm.core)
    explain = await _explain(uri, core=arm.core)
    await gf.drop_db(base_uri, gf.bench_db_name(db))
    return run, histories, plans, explain


def _mean(xs: Sequence[float]) -> float:
    return sum(xs) / len(xs) if xs else float("nan")


def _report(
    name: str,
    workload: str,
    rep: int,
    run: Run,
    histories: list[gf.Call],
    plans: str,
    explain: dict[str, list[float]],
) -> None:
    rs, label = f":rep{rep}", f"{workload} {name} rep={rep}"
    walls = [(t1 - t0) * 1e3 for t0, t1, _ in run.turns]
    cpu = [c for _, _, c in run.turns]
    turns = len(run.turns)
    gf.emit(
        f"TURN {label}: turns={turns} turns/s={turns / (sum(walls) / 1e3):.1f} "
        f"wall/turn mean={_mean(walls):.2f}ms client cpu/turn mean={_mean(cpu):.2f}ms "
        f"off-cpu/turn mean={_mean(walls) - _mean(cpu):.2f}ms"
    )
    _cell(
        name,
        workload,
        turns,
        f"throughput_turns_per_s{rs}",
        turns / (sum(walls) / 1e3),
        "turns/s",
    )
    _lat(name, workload, turns, f"turn_wall_ms{rs}", walls)
    _lat(name, workload, turns, f"client_cpu_ms_per_turn{rs}", cpu)
    attributed = _attribute(run)
    for op in (*OPS, NONE):
        per_turn = [a[op] for a in attributed]
        calls = [s for s in run.spans if s.op == op]
        call_ms = [(s.end - s.start) * 1e3 for s in calls]
        line = f"     {op:<27} attributed/turn mean={_mean(per_turn):6.2f}ms"
        if op != NONE:
            line += (
                f" calls/turn={len(calls) / turns:.2f} ms/call mean={_mean(call_ms):.2f}"
                f" p50/p95={_p(call_ms)}"
            )
            _cell(
                name,
                workload,
                turns,
                f"{op}_calls_per_turn{rs}",
                len(calls) / turns,
                "count",
            )
            if call_ms:
                _lat(name, workload, turns, f"{op}_ms{rs}", call_ms)
        gf.emit(line)
        metric = "idle" if op == NONE else op
        _cell(
            name,
            workload,
            turns,
            f"{metric}_attributed_ms_per_turn{rs}",
            _mean(per_turn),
            "ms",
        )
    hist = [s for s in run.spans if s.op == "aget_delta_channel_history"]
    stmt = (
        [c.stmt_ms for c in histories]
        if histories and histories[0].stmt_ms
        else [s.stmt_ms for s in hist]
    )
    line = f"     history statement ms mean={_mean(stmt):.2f} p50/p95={_p(stmt)}"
    if histories and any(c.codec_run_ms for c in histories):
        codec = [c.codec_run_ms for c in histories]
        line += f" codec_run mean={_mean(codec):.2f} p50/p95={_p(codec)}"
        _lat(name, workload, turns, f"history_codec_run_ms{rs}", codec)
    gf.emit(line)
    _lat(name, workload, turns, f"history_statement_ms{rs}", stmt)
    gf.emit(f"     history plans: {plans}")
    for what, xs in explain.items():
        gf.emit(
            f"     EXPLAIN {what} ms mean={_mean(xs):.2f} min/max={min(xs):.2f}/{max(xs):.2f}"
        )
        _lat(name, workload, turns, f"explain_{what.replace(' ', '_')}_ms{rs}", xs)


async def _disk(base_uri: str, n: int) -> None:
    gf.emit(f"\n## Disk — one W-delta thread of N={n} turns, bytes after VACUUM")
    totals: dict[str, int] = {}
    for arm in DISK_ARMS:
        empty = await gf.empty_schema(base_uri, arm)
        with _plain_writes(arm):
            r = await gf.run_cell(base_uri, WORKLOAD, arm, n, 0)
        gf.report_cell(r)
        gf.emit_disk_cells(HARNESS, arm.name, WORKLOAD, n, r.m, empty, r.peak_rss_kb)
        totals[arm.name] = r.m.total_bytes - empty.total_bytes
        writes = dict(r.m.per_table).get("checkpoint_writes", 0)
        gf.emit(
            f"DISK {arm.name:<18} above-empty={totals[arm.name]:,} checkpoint_writes={writes:,}"
            f" above-empty/upstream={totals[arm.name] / totals['upstream']:.3f} (ADR-0005 bar 1.05)"
        )


async def run(args: Any) -> None:
    base_uri = _server.database_uri()
    gf.emit(f"server: {await gf.server_line(base_uri)}")
    gf.emit(f"pool size: {gf.POOL_SIZE} connections on every arm")
    gf.emit(gf.STATISTICS_LINE)
    t0 = time.perf_counter()
    gf.emit(
        f"\n## One W-delta thread (K=1), {args.steps} turns, {args.reps} repetitions"
    )
    for rep in range(args.reps):
        for workload in (WORKLOAD, "W-delta-nostats"):
            for arm in gf.rotated(ARMS, rep):
                _report(
                    arm.name,
                    workload,
                    rep,
                    *await _one_run(base_uri, arm, workload, args.steps, rep),
                )
                sys.stdout.flush()
    if args.disk_n:
        await _disk(base_uri, args.disk_n)
    gf.emit(f"\nwall: {time.perf_counter() - t0:.0f}s")


def main() -> None:
    parser = argparse.ArgumentParser(prog=HARNESS)
    parser.add_argument("--steps", type=int, default=100, help="turns per thread")
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument(
        "--disk-n", type=int, default=400, help="turns of the disk thread (0: skip)"
    )
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
