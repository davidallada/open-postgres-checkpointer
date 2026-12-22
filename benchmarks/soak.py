"""Soak: one agent graph on one saver for minutes to hours, sampled as it runs (#55).

Workload: a tool-calling agent on the plain ``add_messages`` graph, on our saver
(``ours``, :func:`_greenfield.open_saver`, a pool of :data:`_greenfield.POOL_SIZE`).
A turn is a user message of 0.1-2 KB, a planner subgraph appending two notes, then a
fake model (seeded, no LLM) that makes 0-3 tool rounds of 1-3 parallel calls, ``Send``
one task per call, each returning a 1-20 KB JSON or HTML-like result
(``large_threads._tool_result``), and answers in 0.5-3 KB of prose. Every model call
(the planner's two and the agent's) waits 0.5-2 s, as a real model would. A ``write_file``
call (1 in 10) stops at an ``interrupt`` that the turn resumes. ``--threads`` workers
each run threads of 10-40 turns, then start a new thread, until ``--minutes`` pass.

Every ``--sample-s`` the harness prints one ``SAMPLE`` JSON line: process RSS and CPU,
``saver.stats()``, database bytes, turn, ``aput`` and ``aget_tuple`` p50/p95 over the
window, and one timed call of each ``ext`` read on recent threads (``aget_latest_tuples``
checked against ``aget_tuple``, ``aget_channel_values``, ``aget_channel_history`` with
``limit=10``; every :data:`EXPORT_EVERY` samples ``aexport_thread`` and its
``to_bytes``). At the end: bytes per table after
``VACUUM``, then ``opc-calibrate`` on the database, timed.

    just bench-case soak                     # 3 hours
    just bench-case soak -- --minutes 5      # a smoke run
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import functools
import json
import os
import random
import subprocess
import sys
import time
from typing import Any

import _greenfield as gf
import _server
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, Send, interrupt
from large_threads import KB, _tool_result
from psycopg import AsyncConnection
from psycopg.conninfo import conninfo_to_dict

from open_postgres_checkpointer import ext

HARNESS = "soak.py"
_cell = functools.partial(gf.cell, HARNESS)
_lat = functools.partial(gf.latency, HARNESS)
ARM = "ours"
#: Tool names and their weights; ``write_file`` waits for a human's approval.
TOOLS, TOOL_WEIGHTS = ("search", "fetch", "write_file"), (6, 3, 1)
#: Finished threads ``aget_latest_tuples`` reads each sample, beside the live ones.
RECENT = 20
#: Samples between exports: a whole-thread export is an occasional admin call, not a
#: per-minute one, and its decode competes with the workload for the GIL.
EXPORT_EVERY = 10
#: Seconds ``opc-calibrate`` may take. It reads a 128 MiB sample at most and took 1.7 s after
#: the committed 3-hour soak; this is far past a healthy run and well inside the hour the
#: ``soak`` case's time limit leaves after its 3 hours.
CALIBRATE_TIMEOUT_S = 600


#: What each channel stores, root namespace against subgraph ones: which one grows.
BY_CHANNEL_SQL = """
SELECT 'blobs', checkpoint_ns = '', channel, count(*), sum(pg_column_size(blob))
  FROM checkpoint_blobs GROUP BY 1, 2, 3
UNION ALL
SELECT 'writes', checkpoint_ns = '', channel, count(*), sum(pg_column_size(blob))
  FROM checkpoint_writes GROUP BY 1, 2, 3
ORDER BY 5 DESC
"""


def _rng(*key: object) -> random.Random:
    """A generator seeded by *key*: a node re-run on resume draws the same values."""
    return random.Random(":".join(map(str, key)))  # noqa: S311 — a reproducible fake model


def _turn_head(msgs: list[Any]) -> str:
    """The id of the turn's user message: every id in the turn derives from it."""
    return next(m.id for m in reversed(msgs) if isinstance(m, HumanMessage))


async def _think(rng: random.Random) -> None:
    """A model call's latency: a real one takes seconds, and paces the writes."""
    await asyncio.sleep(rng.uniform(0.5, 2.0))


def _prose(rng: random.Random, lo: int, hi: int) -> str:
    return gf.prose(rng.randrange(1 << 30), rng.randint(lo, hi))


def build_graph() -> Any:
    def note(kind: str) -> Any:
        async def node(state: Any) -> dict[str, Any]:
            head = _turn_head(state["messages"])
            rng = _rng(head, kind)
            await _think(rng)
            text = _prose(rng, 200, 600)
            return {"messages": [AIMessage(content=text, id=f"{head}-{kind}")]}

        return node

    planner: Any = StateGraph(gf.PlainState)
    planner.add_node("plan", note("plan"))
    planner.add_node("critique", note("critique"))
    planner.add_edge(START, "plan")
    planner.add_edge("plan", "critique")
    planner.add_edge("critique", END)

    async def agent(state: Any) -> dict[str, Any]:
        msgs = state["messages"]
        head = _turn_head(msgs)
        at = len(msgs)
        rounds = sum(
            1
            for m in msgs
            if isinstance(m, AIMessage) and m.tool_calls and m.id.startswith(f"{head}-")
        )
        rng = _rng(head, at)
        await _think(rng)
        text = _prose(rng, KB // 2, 3 * KB)
        if rounds < _rng(head, "rounds").randint(0, 3):
            calls = [
                {
                    "name": rng.choices(TOOLS, TOOL_WEIGHTS)[0],
                    "args": {"q": text[:60]},
                    "id": f"{head}-c{at}-{i}",
                }
                for i in range(rng.randint(1, 3))
            ]
            return {
                "messages": [
                    AIMessage(content=text[:300], id=f"{head}-a{at}", tool_calls=calls)
                ]
            }
        return {"messages": [AIMessage(content=text, id=f"{head}-a{at}")]}

    def fan(state: Any) -> list[Send]:
        return [Send("tool", {"call": c}) for c in state["messages"][-1].tool_calls]

    def after_agent(state: Any) -> Any:
        calls = state["messages"][-1].tool_calls
        if not calls:
            return END
        return "review" if any(c["name"] == "write_file" for c in calls) else fan(state)

    def review(state: Any) -> dict[str, Any]:
        interrupt({"approve": [c["id"] for c in state["messages"][-1].tool_calls]})
        return {"messages": []}

    def tool(task: Any) -> dict[str, Any]:
        call = task["call"]
        rng = _rng(call["id"])
        result = _tool_result(rng, rng.randint(KB, 20 * KB))
        return {
            "messages": [
                ToolMessage(
                    content=result, tool_call_id=call["id"], id=f"{call['id']}-r"
                )
            ]
        }

    builder: Any = StateGraph(gf.PlainState)
    builder.add_node("planner", planner.compile())
    builder.add_node("agent", agent)
    builder.add_node("review", review)
    builder.add_node("tool", tool)
    builder.add_edge(START, "planner")
    builder.add_edge("planner", "agent")
    builder.add_conditional_edges("agent", after_agent, ["review", "tool", END])
    builder.add_conditional_edges("review", fan, ["tool"])
    builder.add_edge("tool", "agent")
    return builder


@dataclasses.dataclass
class Run:
    deadline: float
    live: list[str]
    done: list[str] = dataclasses.field(default_factory=list[str])
    turn_ms: list[float] = dataclasses.field(default_factory=list[float])
    turns: int = 0
    resumes: int = 0
    #: every ext call's wall time and every export's bytes, for the end-of-run cells
    ext_ms: dict[str, list[float]] = dataclasses.field(
        default_factory=dict[str, list[float]]
    )
    export_bytes: list[int] = dataclasses.field(default_factory=list[int])


async def worker(w: int, graph: Any, run: Run) -> None:
    rng = _rng("worker", w)
    n = 0
    while time.monotonic() < run.deadline:
        tid = f"soak-{w}-{n}"
        n += 1
        run.live[w] = tid
        config: Any = {"configurable": {"thread_id": tid}}
        for t in range(rng.randint(10, 40)):
            if time.monotonic() >= run.deadline:
                break
            human = HumanMessage(content=_prose(rng, 100, 2 * KB), id=f"{tid}-h{t}")
            t0 = time.perf_counter()
            out = await graph.ainvoke({"messages": [human]}, config)
            while "__interrupt__" in out:
                run.resumes += 1
                out = await graph.ainvoke(Command(resume=True), config)
            run.turn_ms.append((time.perf_counter() - t0) * 1e3)
            run.turns += 1
        run.done.append(tid)


async def _timed(run: Run, point: dict[str, Any], name: str, op: Any) -> Any:
    t0 = time.perf_counter()
    out = await op
    ms = (time.perf_counter() - t0) * 1e3
    run.ext_ms.setdefault(name, []).append(ms)
    point[f"{name}_ms"] = round(ms, 2)
    return out


async def _history(saver: Any, config: Any) -> list[Any]:
    # Collected whole before anything else awaits the saver (.wiki/upstream-alist-holds-lock-while-yielding.md).
    return [
        v async for v in ext.aget_channel_history(saver, config, "messages", limit=10)
    ]


def _messages(tup: Any) -> bytes:
    return gf.serialized(tup.checkpoint["channel_values"]["messages"])


async def sample(i: int, t0: float, saver: Any, uri: str, run: Run) -> dict[str, Any]:
    """One time-series point; its windows (puts, turns) start empty again after it."""
    get_ms: list[float] = []
    for tid in run.live:
        g0 = time.perf_counter()
        await saver.aget_tuple(gf.thread_config(tid))
        get_ms.append((time.perf_counter() - g0) * 1e3)
    point: dict[str, Any] = {"i": i}
    if run.done:
        # Finished before the read: a thread finishing during it was read mid-turn.
        finished = run.done[-5:]
        ids = [*run.live, *run.done[-RECENT:]]
        latest = await _timed(
            run, point, "aget_latest_tuples", ext.aget_latest_tuples(saver, ids)
        )
        for tid in finished:
            base = await saver.aget_tuple(gf.thread_config(tid))
            if _messages(latest[tid]) != _messages(base):
                got, want = latest[tid].checkpoint, base.checkpoint
                msg = (
                    f"aget_latest_tuples and aget_tuple disagree on {tid}: "
                    f"{got['id']} ({len(got['channel_values']['messages'])} messages) "
                    f"against {want['id']} ({len(want['channel_values']['messages'])})"
                )
                raise AssertionError(msg)
        last = gf.thread_config(run.done[-1])
        await _timed(
            run,
            point,
            "aget_channel_values",
            ext.aget_channel_values(saver, last, ["messages"]),
        )
        await _timed(run, point, "aget_channel_history", _history(saver, last))
        del latest, base
        if i % EXPORT_EVERY == 0:
            tid = run.done[-1]
            export = await _timed(
                run, point, "aexport_thread", ext.aexport_thread(saver, tid)
            )
            data = await _timed(
                run, point, "to_bytes", asyncio.to_thread(export.to_bytes)
            )
            run.export_bytes.append(len(data))
            point |= {"export_thread": tid, "export_bytes": len(data)}
            # Freed before RSS is read: a sample measures what the run keeps, not the bundle.
            del export, data
    async with await AsyncConnection.connect(uri) as conn:
        cur = await conn.execute("SELECT pg_database_size(current_database())")
        db_bytes = (await cur.fetchone() or (0,))[0]
    # Counters, windows, memory and stats in one snapshot, after the ext reads, so a
    # slow export cannot skew one half of a per-minute rate.
    # Drained in place: an in-flight call appends to the list it got when it started, so
    # swapping in a new list would drop it from both windows.
    puts = saver.put_ms
    for calls in (saver.puts, saver.write_calls, saver.history_calls):
        calls.clear()
    turn_ms, run.turn_ms = run.turn_ms, []
    point |= {
        "t_s": round(time.monotonic() - t0, 1),
        "turns": run.turns,
        "resumes": run.resumes,
        "threads_done": len(run.done),
        "turn_ms": gf.p50_p95(turn_ms),
        "turns_in_window": len(turn_ms),
        "put_ms": gf.p50_p95(puts),
        "puts_in_window": len(puts),
        "get_ms": gf.p50_p95(get_ms),
        "rss_kb": gf.proc_kb("VmRSS"),
        "hwm_kb": gf.proc_kb("VmHWM"),
        "cpu_s": round(time.process_time(), 1),
        "db_bytes": db_bytes,
        "stats": dataclasses.asdict(saver.stats()),
    }
    # n stays 0: the runner prints one table per (workload, n)
    _lat(ARM, "soak", 0, "put_ms", puts, sample=i)
    _lat(ARM, "soak", 0, "get_tuple_ms", get_ms, sample=i)
    _lat(ARM, "soak", 0, "turn_ms", turn_ms, sample=i)
    _cell(ARM, "soak", 0, "rss_kb", point["rss_kb"], "KB", sample=i)
    _cell(ARM, "soak", 0, "db_bytes", db_bytes, "bytes", sample=i)
    gf.emit("SAMPLE " + json.dumps(point, sort_keys=True))
    return point


async def sampler(t0: float, saver: Any, uri: str, run: Run, every: float) -> int:
    i = 0
    while time.monotonic() < run.deadline:
        await asyncio.sleep(min(every, max(0.0, run.deadline - time.monotonic())))
        await sample(i, t0, saver, uri, run)
        i += 1
    return i


def calibrate(uri: str, threads: int) -> None:
    """``opc-calibrate`` as an adopter runs it, credentials in PG* variables, not argv."""
    params = conninfo_to_dict(uri)
    keys = {
        "host": "PGHOST",
        "port": "PGPORT",
        "user": "PGUSER",
        "password": "PGPASSWORD",
        "dbname": "PGDATABASE",
    }
    env = os.environ | {keys[k]: str(v) for k, v in params.items() if k in keys}
    cmd = [
        sys.executable,
        "-m",
        "open_postgres_checkpointer.calibrate",
        "--active-threads",
        str(threads),
    ]
    t0 = time.perf_counter()
    # sys.executable and fixed arguments: nothing here comes from outside the harness.
    try:
        out = subprocess.run(  # noqa: S603
            cmd,
            env=env,
            capture_output=True,
            text=True,
            check=True,
            timeout=CALIBRATE_TIMEOUT_S,
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as err:
        # Neither exception's message shows it; a timeout holds bytes even with text=True.
        said = err.stderr or ""
        sys.stderr.write(
            said.decode(errors="replace") if isinstance(said, bytes) else said
        )
        raise
    took = time.perf_counter() - t0
    gf.emit(
        f"\n## opc-calibrate --active-threads {threads}: {took:.1f}s\n{out.stdout}{out.stderr}"
    )
    _cell(ARM, "soak", 0, "calibrate_ms", took * 1e3, "ms")


async def main_async(args: argparse.Namespace) -> None:
    base_uri = _server.database_uri()
    gf.emit(f"server: {await gf.server_line(base_uri)}")
    gf.emit(
        f"soak: {args.minutes} min, {args.threads} threads at once, a sample every {args.sample_s}s"
    )
    uri = await gf.new_db(base_uri, "soak")
    graph_builder = build_graph()
    t0 = time.monotonic()
    run = Run(deadline=t0 + args.minutes * 60, live=[""] * args.threads)
    async with gf.open_saver(uri, gf.ARMS[ARM]) as saver:
        graph = graph_builder.compile(checkpointer=saver)
        # A worker or the sampler that fails cancels the rest: the soak ends with its error.
        async with asyncio.TaskGroup() as tasks:
            for w in range(args.threads):
                tasks.create_task(worker(w, graph, run))
            # Every worker names its first thread before a sample reads it.
            await asyncio.sleep(0)
            sampling = tasks.create_task(sampler(t0, saver, uri, run, args.sample_s))
        await sample(sampling.result(), t0, saver, uri, run)
        gf.emit(
            f"\nfinal stats: {json.dumps(dataclasses.asdict(saver.stats()), sort_keys=True)}"
        )
    gf.emit(
        f"wall: {time.monotonic() - t0:.0f}s, {run.turns} turns, {run.resumes} resumes, {len(run.done)} threads"
    )
    gf.emit("\n## ext calls over the run (ms)")
    for name, xs in run.ext_ms.items():
        gf.emit(
            f"  {name:<22} n={len(xs):<5} p50/p95 {gf.p50_p95(xs)}  max {max(xs):.1f}"
        )
        _lat(ARM, "soak", 0, f"{name}_ms", xs)
    if run.export_bytes:
        gf.emit(f"  export bundle bytes: max {max(run.export_bytes):,}")
    m = await gf.measure(
        uri, ARM, run.turns, gf.PAYLOAD_SQL_UPSTREAM, gf.COMPRESSION_SQL_UPSTREAM
    )
    gf.emit(f"\n## bytes after VACUUM: total {m.total_bytes:,}, used {m.used_bytes:,}")
    for table, size in m.per_table:
        gf.emit(f"  {table:<28} {size:>15,}")
        _cell(ARM, "soak", run.turns, f"table_bytes:{table}", size, "bytes")
    gf.emit("\n## stored bytes by table, namespace and channel")
    async with await AsyncConnection.connect(uri) as conn:
        cur = await conn.execute(BY_CHANNEL_SQL)
        for table, root, channel, rows, size in await cur.fetchall():
            where = "root" if root else "subgraph"
            gf.emit(
                f"  {table:<7} {where:<8} {channel:<28} {rows:>9,} rows {size:>15,}"
            )
    calibrate(uri, args.threads)
    await gf.drop_db(base_uri, gf.bench_db_name("soak"))


def main() -> None:
    parser = argparse.ArgumentParser(prog=HARNESS)
    parser.add_argument("--minutes", type=float, default=10.0)
    parser.add_argument("--threads", type=int, default=16, help="threads run at once")
    parser.add_argument("--sample-s", type=float, default=60.0)
    asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    main()
