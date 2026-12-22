"""Large realistic message threads (1-10 MB) and the read-then-write pattern.

Workload: an agent -> tools loop. One run is one ``graph.ainvoke`` on the thread: a user
message, zero to two tool rounds (an AI message with a tool call, then the tool result),
and a final answer: 2, 4 or 6 messages and 3, 5 or 7 checkpoints. Chat messages are
0.5-2 KB of prose; tool results 10-200 KB of JSON or HTML-like text; every 20-50 runs
the user message carries a 0.5-2 MB base64 attachment of random bytes (an image or a
PDF does not compress). Every thread is seeded, so a rerun writes the same bytes.

Growth (``--sizes``, MB of serialized ``messages``): each arm on each graph grows one
thread to the size with a FRESH saver per run (``--warm``: one saver for every run), an
empty base memory as on a worker that has not seen the thread, so every run opens with
the read that should prime the writer. Then bytes after a
plain VACUUM, raw and above the arm's empty schema (as in ``four_arm.py``), ``aput``
and ``aget_tuple`` p50/p95, client CPU per run, VmHWM growth.

Memory bound (``--k`` threads, each grown to the smallest of ``--sizes``): the threads
advance in interleaved rounds through ONE long-lived saver whose base memory is bounded
at 16, 64 and 256 MB; VmHWM growth and ``aput`` p50/p95.
Upstream runs the same workload as the memory reference, ``ours-core`` (no base cache)
beside it.

    just bench-case large
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import functools
import json
import random
import sys
import time
from contextlib import AsyncExitStack, nullcontext
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import _greenfield as gf
import _server
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph

if TYPE_CHECKING:
    from collections.abc import Sequence

    from langchain_core.messages import BaseMessage

HARNESS = "large_threads.py"
KB, MB = 1 << 10, 1 << 20
BOUNDS_MB = (16, 64, 256)
SERDE = JsonPlusSerializer()
ARMS = tuple(
    (name, delta)
    for name in ("upstream", "ours", "ours-core")
    for delta in (False, True)
)
_cell = functools.partial(gf.cell, HARNESS)
_lat = functools.partial(gf.latency, HARNESS)
_p = gf.p50_p95


# ──────────────────────────────────────────────────────────────── the conversation


def _tool_result(rng: random.Random, size: int) -> str:
    """JSON search results or an HTML-like page, about *size* bytes."""
    parts: list[str] = []
    n = 0
    as_json = rng.random() < 0.5
    while n < size:
        title = gf.prose(rng.randrange(1 << 30), 60)
        body = gf.prose(rng.randrange(1 << 30), 400)
        if as_json:
            part = json.dumps(
                {
                    "id": rng.randrange(10**9),
                    "title": title,
                    "url": f"https://example.com/doc/{rng.randrange(10**6)}",
                    "snippet": body,
                    "score": round(rng.random(), 4),
                }
            )
        else:
            part = f'<div class="result"><h2>{title}</h2><p>{body}</p></div>'
        parts.append(part)
        n += len(part)
    if as_json:
        return '{"results": [' + ", ".join(parts) + "]}"
    return "<html><body>" + "".join(parts) + "</body></html>"


def conversation(seed: int, target: int) -> tuple[list[BaseMessage], list[int]]:
    """Messages until their serialized size reaches *target*; and where each run starts."""
    rng = random.Random(seed)  # noqa: S311 — a reproducible conversation
    prose = gf.prose
    msgs: list[BaseMessage] = []
    starts: list[int] = []
    size = 0
    attach_at = rng.randint(20, 50)
    while size < target:
        run = len(starts)
        starts.append(len(msgs))
        text = prose(rng.randrange(1 << 30), rng.randint(KB // 2, 2 * KB))
        content: Any = text
        if run == attach_at:
            data = rng.randbytes(rng.randint(MB // 2, 2 * MB) * 3 // 4)
            content = [
                {"type": "text", "text": text},
                {
                    "type": "file",
                    "source_type": "base64",
                    "mime_type": "application/pdf",
                    "data": base64.b64encode(data).decode(),
                },
            ]
            attach_at += rng.randint(20, 50)
        new: list[BaseMessage] = [HumanMessage(content=content, id=f"u{run}")]
        for call in range(rng.randint(0, 2)):
            cid = f"call-{run}-{call}"
            new.append(
                AIMessage(
                    content=prose(rng.randrange(1 << 30), rng.randint(KB // 2, 2 * KB)),
                    id=f"t{run}-{call}",
                    tool_calls=[
                        {"name": "search", "args": {"q": text[:40]}, "id": cid}
                    ],
                )
            )
            new.append(
                ToolMessage(
                    content=_tool_result(rng, rng.randint(10 * KB, 200 * KB)),
                    tool_call_id=cid,
                    id=f"r{run}-{call}",
                )
            )
        new.append(
            AIMessage(
                content=prose(rng.randrange(1 << 30), rng.randint(KB // 2, 2 * KB)),
                id=f"a{run}",
            )
        )
        msgs.extend(new)
        size += sum(len(SERDE.dumps_typed(m)[1]) for m in new)
    return msgs, starts


def agent_graph(msgs: Sequence[BaseMessage], *, delta: bool) -> Any:
    """Both nodes emit the thread's next scripted message; tools run while asked for."""

    def step(state: Any) -> dict[str, Any]:
        return {"messages": [msgs[len(state["messages"])]]}

    def route(state: Any) -> str:
        return "tools" if state["messages"][-1].tool_calls else END

    builder: Any = StateGraph(gf.DeltaState if delta else gf.PlainState)
    builder.add_node("agent", step)
    builder.add_node("tools", step)
    builder.add_edge(START, "agent")
    builder.add_conditional_edges("agent", route, ["tools", END])
    builder.add_edge("tools", "agent")
    return builder


_config = gf.thread_config


# ──────────────────────────────────────────────────────────────── growth


async def grow(
    base_uri: str,
    name: str,
    delta: bool,
    mb: float,
    conv: Any,
    empty: gf.Measurement,
    *,
    warm: bool,
) -> None:
    msgs, starts = conv
    arm = gf.ARMS[name]
    wl = f"agent-{'delta' if delta else 'plain'}-{mb:g}MB{'-warm' if warm else ''}"
    uri = await gf.new_db(base_uri, f"s1_large_{wl}_{name}")
    builder = agent_graph(msgs, delta=delta)
    puts: list[float] = []
    run_cpu: list[float] = []
    rss0 = gf.reset_peak_rss()
    t0 = time.perf_counter()
    # --warm: one saver and pool for every run, as a long-lived worker holds them, so
    # prepared statements and (ours) the base cache stay warm between runs
    async with AsyncExitStack() as stack:
        shared = (
            await stack.enter_async_context(gf.open_saver(uri, arm)) if warm else None
        )
        for start in starts:
            async with (
                nullcontext(shared) if shared else gf.open_saver(uri, arm)
            ) as saver:
                seen = len(saver.put_ms)
                graph = builder.compile(checkpointer=saver)
                c0 = time.process_time()
                await graph.ainvoke({"messages": [msgs[start]]}, _config(gf.THREAD_ID))
                run_cpu.append((time.process_time() - c0) * 1e3)
                puts += saver.put_ms[seen:]
    seed_s = time.perf_counter() - t0
    peak_kb = gf.proc_kb("VmHWM") - rss0
    async with gf.open_saver(uri, arm) as saver:
        snap = await builder.compile(checkpointer=saver).aget_state(
            _config(gf.THREAD_ID)
        )
        if gf.serialized(snap.values["messages"]) != gf.serialized(msgs):
            msg = f"{wl}/{name}: latest value did not round-trip"
            raise AssertionError(msg)
        get_ms = await gf.timed_reads(saver)
    m = await gf.measure(
        uri,
        name,
        len(starts),
        gf.PAYLOAD_SQL_UPSTREAM,
        gf.COMPRESSION_SQL_UPSTREAM,
    )
    await gf.drop_db(base_uri, gf.bench_db_name(f"s1_large_{wl}_{name}"))
    gf.emit(
        f"LARGE {wl:<20} {name:<9} runs={len(starts)} total={m.total_bytes:>14,} "
        f"above-empty={m.total_bytes - empty.total_bytes:>14,} "
        f"per-table={dict(m.per_table)} "
        f"aput p50/p95={_p(puts)} get p50/p95={_p(get_ms)} "
        f"client cpu/run p50/p95={_p(run_cpu)} rss growth={peak_kb / 1024:.1f}MB "
        f"seed={seed_s:.0f}s roundtrip=ok"
    )
    sys.stdout.flush()
    n = len(starts)
    gf.emit_disk_cells(HARNESS, name, wl, n, m, empty, peak_kb)
    _lat(name, wl, n, "aput_ms", puts)
    _lat(name, wl, n, "aget_tuple_ms", get_ms)
    _lat(name, wl, n, "client_cpu_ms_per_run", run_cpu)


# ──────────────────────────────────────────────────────────────── memory bound


async def memory_bound(
    base_uri: str, k: int, mb: float, selected: frozenset[str]
) -> None:
    arms = [
        arm
        for arm in (
            gf.ARMS["upstream"],
            gf.ARMS["ours-core"],
            *(
                replace(gf.ARMS["ours"], name=f"ours {b}MB", cache_bytes=b * MB)
                for b in BOUNDS_MB
            ),
        )
        if gf.in_arms(selected, arm.name, delta=False)
    ]
    if not arms:  # every arm here is on the plain graph
        return
    gf.emit(
        f"\n## Memory bound — {k} threads of ~{mb:g} MB in interleaved rounds, one saver"
    )
    convs = [conversation(1000 + t, int(mb * MB)) for t in range(k)]
    rounds = max(len(starts) for _, starts in convs)
    wl = f"memory-bound-{mb:g}MB"
    for arm in arms:
        uri = await gf.new_db(base_uri, f"s1_mem_{k}_{arm.name}")
        rss0 = gf.reset_peak_rss()
        async with gf.open_saver(uri, arm) as saver:
            graphs = [
                agent_graph(msgs, delta=False).compile(checkpointer=saver)
                for msgs, _ in convs
            ]
            for r in range(rounds):
                order = [t for t in range(k) if r < len(convs[t][1])]
                random.Random(r).shuffle(order)  # noqa: S311 — a reproducible order
                for t in order:
                    msgs, starts = convs[t]
                    await graphs[t].ainvoke(
                        {"messages": [msgs[starts[r]]]}, _config(f"t{t}")
                    )
            peak_kb = gf.proc_kb("VmHWM") - rss0
            for t, (msgs, _) in enumerate(convs):
                snap = await graphs[t].aget_state(_config(f"t{t}"))
                if gf.serialized(snap.values["messages"]) != gf.serialized(msgs):
                    msg = f"{wl}/{arm.name}: thread t{t} did not round-trip"
                    raise AssertionError(msg)
            puts = saver.put_ms
        await gf.drop_db(base_uri, gf.bench_db_name(f"s1_mem_{k}_{arm.name}"))
        gf.emit(
            f"MEM {arm.name:<12} K={k} rss growth={peak_kb / 1024:.1f}MB "
            f"aput p50/p95={_p(puts)} roundtrip=ok({k} threads)"
        )
        sys.stdout.flush()
        _cell(arm.name, wl, k, "peak_rss_growth_kb", peak_kb, "KB")
        _lat(arm.name, wl, k, "aput_ms", puts)


# ──────────────────────────────────────────────────────────────── driver


async def run(args: Any) -> None:
    base_uri = _server.database_uri()
    gf.emit(f"server: {await gf.server_line(base_uri)}")
    t0 = time.perf_counter()
    sizes = [float(x) for x in args.sizes.split(",")]
    arms = [(name, d) for name, d in ARMS if gf.in_arms(args.arms, name, delta=d)]
    empty: dict[str, gf.Measurement] = {}
    for name in dict.fromkeys(name for name, _ in arms):
        empty[name] = await gf.empty_schema(base_uri, gf.ARMS[name])
        gf.emit(
            f"EMPTY {name:<9} schema bytes after setup + VACUUM={empty[name].total_bytes:,}"
        )
        _cell(name, "empty-schema", 0, "total_bytes", empty[name].total_bytes, "bytes")
    for mb in sizes:
        per_run = "one saver for every run" if args.warm else "a fresh saver per run"
        gf.emit(f"\n## Growth to ~{mb:g} MB, {per_run}")
        conv = conversation(int(mb * 1000), int(mb * MB))
        gf.emit(f"conversation: {len(conv[1])} runs, {len(conv[0])} messages")
        for name, delta in arms:
            await grow(base_uri, name, delta, mb, conv, empty[name], warm=args.warm)
    await memory_bound(base_uri, args.k, min(sizes), args.arms)
    gf.emit(f"\nwall: {time.perf_counter() - t0:.0f}s")


def main() -> None:
    parser = argparse.ArgumentParser(prog=HARNESS)
    parser.add_argument("--sizes", default="1,3,10", help="thread sizes in MB")
    parser.add_argument("--k", type=int, default=50, help="threads in the memory bound")
    parser.add_argument(
        "--warm",
        action="store_true",
        help="grow each thread through one saver, as a long-lived worker does",
    )
    gf.add_arms_argument(parser)
    args = parser.parse_args()
    if args.k < 1:
        parser.error("--k must be at least 1")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
