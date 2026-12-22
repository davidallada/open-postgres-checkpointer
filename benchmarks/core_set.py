"""Core-set benchmarks 1-9: chat, change modes, history, fleet, concurrency, supervisor, retention, and small values.

Every benchmark runs the benchmark rule's arms: ``upstream`` and ``ours`` (``_greenfield.ARMS``), each
on a graph whose ``messages`` channel is plain ``add_messages`` (``plain``) and on the same
graph with a ``DeltaChannel`` (``delta``); every arm on a pool of ``POOL_SIZE`` connections
per saver. In 1-4 and 7-9, one thread per arm, one saver held for the whole thread; only 6
and 8's ``racing`` variant are concurrent. Each step is one ``ainvoke`` whose node applies
that step's update to ``messages`` through the channel's reducer (in 7 and 9, the graph's own
channels), so a channel is written once per step; the input
is only the step number. Recorded at each measurement point: bytes per table and index after
``VACUUM (ANALYZE)`` (our side tables included), raw and above the arm's empty schema;
``aput`` p50/p95 over the puts since the previous point; ``aget_tuple`` and ``aget_state``
p50/p95 of the latest checkpoint; client CPU per step; and, for ``ours``, how many stored
values of each channel are patches, saver-compressed full copies or the serde's own bytes
(their type tags). VmHWM growth per thread.

1. Big appends: each step appends one message of ``--big-mb`` MB of prose, for
   ``--big-steps`` steps; measured at the end, with ``aput`` per step and, for ``ours``, the
   stored kind of each ``messages`` value in version order (where patching stops).
2. Change modes (``--modes``, ``--change-steps`` steps): ``append``; ``summarise`` (every
   ``--change-k``-th step replaces the list with one short summary, then it regrows);
   ``rewrite`` (each step replaces the list with as many unrelated messages as ``append``
   would hold); ``scattered`` (each step appends one message and edits up to 16 existing
   ones in place); ``oscillate`` (alternates between two lists of ``--change-k`` messages);
   ``encrypted`` (``append`` through langgraph's ``EncryptedSerializer``; skipped, and said
   so, when pycryptodome, the only cipher it ships, is not installed). Every mode is an
   ``add_messages`` update (a replacement removes all messages first), so the
   ``DeltaChannel`` arms run every mode.
3. Long thread: ``--long-steps`` steps of one ~300 B message, measured every
   ``--long-every`` steps (the growth curve), on ``plain``, ``delta`` and ``mixed`` (a
   ``DeltaChannel`` ``messages`` beside a plain ``notes`` channel that receives the same
   messages), each its own thread (``--long-kinds`` picks them). At the end, the whole
   thread through ``alist`` and through ``aget_state_history``, paged by ``HISTORY_PAGE``:
   upstream's ``alist`` fetches every matching row at once (``fetchall`` in ``aio.py`` of
   ``langgraph-checkpoint-postgres`` 3.2.0), and an unpaged list of a long plain thread
   holds every checkpoint's value.
   Each whole-thread read records its time per page (p50/p95), client CPU and VmHWM growth.
4. Deep history: ``--deep-steps`` steps of one ~300 B message (three checkpoints a step),
   built as in 3 on ``plain``, ``delta`` (a snapshot every 100 updates, the default) and
   ``delta`` with a snapshot every ``SNAP_FREQUENT`` or ``SNAP_RARE`` updates (the rare one
   never fires within the default thread). Then a new saver, with
   nothing of the writer's in memory, reads old checkpoints by id: ``aget_tuple`` and
   ``aget_state`` p50/p95 at ``DEPTHS`` checkpoints behind the head and at the oldest
   (past 1,024), at a snapshot and the checkpoint just before it (the longest
   replay back to the previous one), at random old checkpoints, and at the end of a
   fork from the oldest step (one ``ainvoke`` from that checkpoint, then reads of the
   new branch). Every ``aget_state`` is checked against the value written there.
5. Large-thread fleet: ``--fleet-threads`` threads whose first message is ``--fleet-mb`` MB
   (cycled per thread), then ``--fleet-rounds`` round-robin rounds of one ~400 B message per
   thread, so ``ours``'s base cache (64 MiB by default) cannot hold the fleet's bases
   (each thread idles for a round between writes). Variants (``FLEET_VARIANTS``): ``one-saver``;
   ``two-savers`` without affinity, each thread alternating between them; ``branches``,
   each thread alternating between two branches from its first checkpoint; ``restart``,
   new saver instances halfway through, with cold caches. Recorded at the end:
   disk, ``aput`` per put and per step, client CPU per step, VmHWM growth and, for ``ours``
   on ``plain`` (on ``delta`` no value is stored, so there is no base), per round, its
   cache misses (steps that start with no base held for the thread) and its
   base fetches (``BASES_SQL`` round trips, counted by wrapping each saver's ``_fetch``
   here: the saver has no counter). A graph's step first reads the thread, and our read
   holds the base it decoded, so a miss need not cause a fetch. Every thread's value (each
   branch's) is checked.
6. Elephant and mice, on one saver: ``--mice`` threads of ``--mouse-steps`` steps of one
   ~``TINY_BYTES`` B message, all at once (``mice``); the same plus one thread
   whose first message is ``--elephant-mb`` MB, then ``ELEPHANT_STEPS - 1`` tiny appends
   (``elephant``: upstream's saver-wide lock, our single codec thread); ``--burst``
   threads of one step each, all at once (``burst``). Recorded: wall, each mouse step's
   ``ainvoke`` time (and those overlapping the elephant's steps), ``aput`` and, upstream,
   its lock wait; client CPU and VmHWM growth over the whole run, disk. Every thread checked.
7. Supervisor: each step a subgraph sharing ``messages`` appends one tiny message (a new
   checkpoint namespace per call), then ``Send`` fans out to ``--fanout``
   workers that each append a ``--result-kb`` KB message (their results are pending
   writes first), for ``--sup-steps`` steps. Measured as 1-4, with ``ours``'s stored
   kinds split into the root namespace and the subgraph's (``@sub``). For ``ours`` on
   ``plain``, the subgraph's saver-compressed full copies are also patched (by the saver's
   codec, here) against the root's latest full copy of ``messages`` before each call: the
   bytes a cross-namespace base would store instead (``XNS_SQL``).
8. Retention under writes: ``--retain-steps`` steps of one ``RETAIN_MSG_BYTES`` B message;
   variants (``RETAIN_VARIANTS``): ``never`` pruned; ``prune-each`` run (keep_latest); ``keep-last-3`` after each run
   (``ours`` only, upstream has no ``keep_last``);
   ``racing``, a loop pruning while the writer runs, counting the retryable errors
   our ``aprune`` documents. Upstream refuses to prune a ``DeltaChannel`` thread;
   that is recorded and its thread left whole. Recorded: disk, checkpoints left, ``aput``,
   ``aprune`` p50/p95; the head's value is checked.
9. Small-value floor, ``--small-steps`` steps: ``tiny-append``, one ~``TINY_BYTES`` B
   message a step; ``scratch<N>``, one dict channel of N serialized bytes
   (``--small-bytes``) with 7 characters rewritten a step; ``edge``, the same at 255
   and 256 bytes in turn, either side of ``MIN_COMPRESS_BYTES``; ``wide200``, 200
   channels of 64 B, 20 edited a step; ``wide50``, 50 channels of 300 B, all edited
   every step. Only ``tiny-append`` has a list to put in a ``DeltaChannel``; the rest
   run on the plain arms only. Measured as 1-4; the ``w<i>`` channels' kinds are summed.

``--cache-mb`` sets ``ours``'s base cache bound for every benchmark of the run.

    just bench-case core
    just bench-case core -- --benches 6,7,8,9
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import functools
import importlib.util
import random
import sys
import time
from collections import Counter
from contextlib import AsyncExitStack
from typing import TYPE_CHECKING, Annotated, Any, TypedDict, cast

import _greenfield as gf
import _server
from langchain_core.messages import AnyMessage, HumanMessage, RemoveMessage
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import REMOVE_ALL_MESSAGES, add_messages
from langgraph.types import Send
from psycopg import AsyncConnection
from psycopg.errors import ForeignKeyViolation, SerializationFailure

from open_postgres_checkpointer import _patch, _sql

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from langchain_core.messages import BaseMessage

HARNESS = "core_set.py"
MB = 1 << 20
ARMS = ("upstream", "ours")
MODES = ("append", "summarise", "rewrite", "scattered", "oscillate", "encrypted")
MSG_BYTES = 400  # benchmark 2's messages and summaries
LONG_MSG_BYTES = 300
LONG_KINDS = ("plain", "delta", "mixed")  # benchmark 3's graphs
SCATTER = 16  # existing messages edited per scattered step
HISTORY_PAGE = 100
TINY_BYTES = 100  # benchmarks 6, 7 and 9's tiny messages
ELEPHANT_STEPS = 3  # the elephant's 50 MB message, then tiny appends patched against it
RETAIN_MSG_BYTES = 1024
RETAIN_VARIANTS = ("never", "prune-each", "keep-last-3", "racing")
#: Benchmark 9's wide variants: (channels, serialized bytes each, channels edited a step).
WIDE = {"wide200": (200, 64, 20), "wide50": (50, 300, 50)}
CONFIG: Any = {"configurable": {"thread_id": gf.THREAD_ID}}
#: Benchmark 9's ``w<i>`` channels are summed as ``w*``; a value outside the root namespace
#: (benchmark 7's subgraph) is labelled ``@sub``.
KINDS_SQL = """SELECT CASE WHEN channel ~ '^w[0-9]+$' THEN 'w*' ELSE channel END
         || CASE WHEN checkpoint_ns = '' THEN '' ELSE '@sub' END,
       CASE WHEN type LIKE 'opc:zstd-patch:%' THEN 'P'
            WHEN type LIKE 'opc:zstd:%' THEN 'F' ELSE 'U' END AS k
  FROM checkpoint_blobs ORDER BY channel, version"""
#: Benchmark 7: each subgraph namespace's saver-compressed full copies, beside the root
#: namespace's latest full copy of ``messages`` before the call (what a cross-namespace
#: base would be: the base cache holds the latest full copy, never a patch).
XNS_SQL = """SELECT b.type, b.blob, base.type AS base_type, base.blob AS base_blob
  FROM (SELECT thread_id, checkpoint_ns, min(checkpoint_id) AS first_id
          FROM checkpoints WHERE checkpoint_ns <> '' GROUP BY 1, 2) s
  JOIN checkpoint_blobs b
    ON b.thread_id = s.thread_id AND b.checkpoint_ns = s.checkpoint_ns
   AND b.type LIKE 'opc:zstd:%'
  LEFT JOIN LATERAL (
        SELECT r.checkpoint -> 'channel_versions' ->> 'messages' AS v FROM checkpoints r
         WHERE r.thread_id = s.thread_id AND r.checkpoint_ns = ''
           AND r.checkpoint_id < s.first_id
         ORDER BY r.checkpoint_id DESC LIMIT 1) root ON true
  LEFT JOIN LATERAL (
        SELECT f.type, f.blob FROM checkpoint_blobs f
         WHERE f.thread_id = s.thread_id AND f.checkpoint_ns = '' AND f.channel = 'messages'
           AND f.type LIKE 'opc:zstd:%' AND f.version <= root.v
         ORDER BY f.version DESC LIMIT 1) base ON true"""
CHECKPOINT_COUNT_SQL = "SELECT count(*) FROM checkpoints WHERE thread_id = %s"
KIND_NAMES = {"P": "patch", "F": "zstd_full", "U": "serde_bytes"}
#: Benchmark 4's read targets, in checkpoints behind the head; 1,100 and 2,000 lie past
#: upstream's 1,024-row history page.
DEPTHS = (0, 100, 500, 1000, 1100, 2000)
SNAP_FREQUENT = 5
SNAP_RARE = 1000
#: Benchmark 4's thread, newest first. A checkpoint without a ``messages`` counter is one
#: where the ``DeltaChannel`` wrote a snapshot (langgraph drops a counter reset to zero).
CHECKPOINTS_SQL = """SELECT checkpoint_id, (metadata ->> 'step')::int,
       coalesce((metadata -> 'counters_since_delta_snapshot') ? 'messages', false)
  FROM checkpoints WHERE thread_id = %s AND checkpoint_ns = ''
 ORDER BY checkpoint_id DESC"""
HEAD_SQL = """SELECT checkpoint_id FROM checkpoints
 WHERE thread_id = %s AND checkpoint_ns = '' ORDER BY checkpoint_id DESC LIMIT 1"""
FLEET_VARIANTS = ("one-saver", "two-savers", "branches", "restart")
_cell = functools.partial(gf.cell, HARNESS)
_lat = functools.partial(gf.latency, HARNESS)
_p = gf.p50_p95
#: ``--arms``, set once by :func:`run`.
_SELECTED: frozenset[str] = frozenset(gf.FOUR_ARMS)


def _arms(kind: str) -> list[str]:
    """The selected savers for a graph *kind*: ``mixed`` and ``delta*`` hold a DeltaChannel."""
    delta = kind == "mixed" or kind.startswith("delta")
    return [name for name in ARMS if gf.in_arms(_SELECTED, name, delta=delta)]


class _Plain(gf.PlainState):
    turn: int


class _Delta(gf.DeltaState):
    turn: int


class _Mixed(gf.DeltaState):
    turn: int
    notes: Annotated[list[AnyMessage], add_messages]


class _DeltaFrequent(TypedDict):
    turn: int
    messages: Annotated[
        list[AnyMessage],
        DeltaChannel(gf.delta_add_messages, snapshot_frequency=SNAP_FREQUENT),
    ]


class _DeltaRare(TypedDict):
    turn: int
    messages: Annotated[
        list[AnyMessage],
        DeltaChannel(gf.delta_add_messages, snapshot_frequency=SNAP_RARE),
    ]


_typed_dict: Any = TypedDict  # benchmark 9's schemas have computed keys
STATES: dict[str, Any] = {
    "plain": _Plain,
    "delta": _Delta,
    "mixed": _Mixed,
    f"delta-snap{SNAP_FREQUENT}": _DeltaFrequent,
    f"delta-snap{SNAP_RARE}": _DeltaRare,
    "scratch": _typed_dict("_Scratch", {"turn": int, "scratch": dict[str, str]}),
    **{
        name: _typed_dict(
            name, {"turn": int, **{f"w{i}": dict[str, str] for i in range(n)}}
        )
        for name, (n, _, _) in WIDE.items()
    },
}


def _graph(kind: str, updates: Sequence[Any]) -> Any:
    """One node applying ``updates[turn]``: a dict of channel updates, or a ``messages`` update."""

    def step(state: Any) -> dict[str, Any]:
        u = updates[state["turn"]]
        if isinstance(u, dict):
            return cast("dict[str, Any]", u)
        return {"messages": u, "notes": u} if kind == "mixed" else {"messages": u}

    builder: Any = StateGraph(STATES[kind])
    builder.add_node("step", step)
    builder.add_edge(START, "step")
    builder.add_edge("step", END)
    return builder


def _msg(tag: str, seed: int, size: int) -> BaseMessage:
    return HumanMessage(content=gf.prose(seed, size), id=f"{tag}{seed}")


def _replace(msgs: Sequence[BaseMessage]) -> list[Any]:
    return [RemoveMessage(id=REMOVE_ALL_MESSAGES), *msgs]


def change_updates(mode: str, steps: int, k: int) -> list[list[Any]]:
    """Benchmark 2's per-step ``add_messages`` updates for *mode*."""
    if mode in ("append", "encrypted"):
        return [[_msg("a", t, MSG_BYTES)] for t in range(steps)]
    if mode == "summarise":
        return [
            _replace([_msg("s", t, MSG_BYTES)])
            if t % k == k - 1
            else [_msg("a", t, MSG_BYTES)]
            for t in range(steps)
        ]
    if mode == "rewrite":
        return [
            _replace([_msg(f"r{t}-", i, MSG_BYTES) for i in range(t + 1)])
            for t in range(steps)
        ]
    if mode == "oscillate":
        a = [_msg("A", i, MSG_BYTES) for i in range(k)]
        b = [_msg("B", i, MSG_BYTES) for i in range(k)]
        return [_replace(b if t % 2 else a) for t in range(steps)]
    if mode != "scattered":
        msg = f"unknown mode {mode!r}"
        raise ValueError(msg)
    rng = random.Random(steps)  # noqa: S311 — reproducible edits
    out: list[list[Any]] = []
    cur: list[BaseMessage] = []
    for t in range(steps):
        edits: list[Any] = []
        for i in rng.sample(range(len(cur)), min(SCATTER, len(cur))):
            text = str(cur[i].content)
            p = rng.randrange(len(text) - 8)
            edits.append(
                cur[i].model_copy(
                    update={"content": f"{text[:p]}<{t:05d}>{text[p + 7 :]}"}
                )
            )
        update = [_msg("a", t, MSG_BYTES), *edits]
        cur = gf.delta_add_messages(cur, [update])  # pyright: ignore[reportAssignmentType]
        out.append(update)
    return out


async def _disk(uri: str, name: str, wl: str, n: int, empty: int) -> str:
    """Bytes per table and index after ``VACUUM``, as cells; returns the report's disk part."""
    m = await gf.measure(
        uri,
        name,
        n,
        gf.PAYLOAD_SQL_UPSTREAM,
        gf.COMPRESSION_SQL_UPSTREAM,
    )
    _cell(name, wl, n, "total_bytes", m.total_bytes, "bytes")
    _cell(
        name,
        wl,
        n,
        "bytes_above_empty_schema",
        m.total_bytes - empty.total_bytes,
        "bytes",
    )
    _cell(
        name,
        wl,
        n,
        "used_bytes_above_empty_schema",
        m.used_bytes - empty.used_bytes,
        "bytes",
    )
    for table, free in m.free_per_table:
        _cell(name, wl, n, f"table_free_bytes:{table}", free, "bytes")
    _cell(name, wl, n, "index_bytes", m.index_bytes, "bytes")
    for table, size in m.per_table:
        _cell(name, wl, n, f"table_bytes:{table}", size, "bytes")
    return (
        f"total={m.total_bytes:>14,} above-empty={m.total_bytes - empty.total_bytes:>14,} "
        f"used-above-empty={m.used_bytes - empty.used_bytes:>14,} "
        f"per-table={dict(m.per_table)}"
    )


def _at(checkpoint_id: str, thread_id: str = gf.THREAD_ID) -> Any:
    return {
        "configurable": {
            "thread_id": thread_id,
            "checkpoint_ns": "",
            "checkpoint_id": checkpoint_id,
        }
    }


async def _head(conn: AsyncConnection[Any], thread_id: str) -> Any:
    """The thread's newest checkpoint, from SQL rather than through a saver."""
    row = await (await conn.execute(HEAD_SQL, (thread_id,))).fetchone()
    if row is None:
        msg = f"{thread_id}: no checkpoint"
        raise AssertionError(msg)
    return _at(row[0], thread_id)


def _check(values: dict[str, Any], expected: Sequence[BaseMessage], what: str) -> None:
    if gf.serialized(values.get("messages", [])) != gf.serialized(expected):
        msg = f"{what}: messages read back wrong"
        raise AssertionError(msg)


_SERDE = JsonPlusSerializer()


def _sized(seed: int, n: int) -> str:
    """Prose that, as ``{"text": prose}``, serializes to *n* bytes (what
    ``MIN_COMPRESS_BYTES`` is compared with)."""
    s = gf.prose(seed, n)
    while (over := len(_SERDE.dumps_typed({"text": s})[1]) - n) != 0:
        s = s[:-over] if over > 0 else s + "x" * -over
    return s


def _edit(text: str, t: int, rng: random.Random) -> str:
    """*text* with 7 characters rewritten: the same length, so the same serialized size."""
    p = rng.randrange(len(text) - 7)
    return f"{text[:p]}{t:07d}{text[p + 7 :]}"


async def thread(
    base_uri: str,
    wl: str,
    name: str,
    builder: Any,
    steps: int,
    expected: Mapping[str, Any],
    points: set[int],
    empty: gf.Measurement,
    *,
    encrypted: bool = False,
    history: bool = False,
) -> tuple[list[float], dict[str, str], str]:
    """One arm's thread of *steps* steps of *builder*'s graph, measured after each step in
    *points*; at the end each channel in *expected* is checked against its value there.

    Returns ``aput`` ms per step, for ``ours`` each channel's stored kinds (one letter of
    ``KIND_NAMES`` per value, in version order) at the last point, and the database's URI.
    """
    arm = dataclasses.replace(gf.ARMS[name], encrypted=encrypted)
    uri = await gf.new_db(base_uri, f"core_{wl}_{name}")
    turn_put: list[float] = []
    cpu: list[float] = []
    seg_put: list[float] = []
    kinds: dict[str, str] = {}
    rss0 = gf.reset_peak_rss()
    async with gf.open_saver(uri, arm) as saver:
        graph = builder.compile(checkpointer=saver)
        for t in range(steps):
            n0 = len(saver.puts)
            c0 = time.process_time()
            await graph.ainvoke({"turn": t}, CONFIG)
            cpu.append((time.process_time() - c0) * 1e3)
            puts = [c.wall_ms for c in saver.puts[n0:]]
            turn_put.append(sum(puts))
            seg_put += puts
            n = t + 1
            if n not in points:
                continue
            disk = await _disk(uri, name, wl, n, empty)
            get_ms = await gf.timed_reads(saver)
            # Untimed, as in timed_reads: a DeltaChannel state read also plans its history
            # read, on every pool connection, so take each one past its custom plans first.
            for _ in range(gf.POOL_SIZE * (gf.CUSTOM_PLANS + 1)):
                await graph.aget_state(CONFIG)
            state_ms: list[float] = []
            for _ in range(gf.READ_SAMPLES):
                t1 = time.perf_counter()
                await graph.aget_state(CONFIG)
                state_ms.append((time.perf_counter() - t1) * 1e3)
            kinds = {}
            if arm.core:
                async with await AsyncConnection.connect(uri, autocommit=True) as conn:
                    for channel, k in await (await conn.execute(KINDS_SQL)).fetchall():
                        kinds[channel] = kinds.get(channel, "") + k
            counts = {
                f"stored:{ch}:{KIND_NAMES[k]}": c
                for ch, seq in kinds.items()
                for k, c in Counter(seq).items()
            }
            gf.emit(
                f"{wl:<24} {name:<8} steps={n:<5} {disk} "
                f"aput p50/p95={_p(seg_put)} get p50/p95={_p(get_ms)} "
                f"state p50/p95={_p(state_ms)} client cpu/step p50/p95={_p(cpu)}"
                + (f" {counts}" if counts else "")
            )
            sys.stdout.flush()
            for key, c in counts.items():
                _cell(name, wl, n, key, c, "count")
            # aput and client CPU cover the steps since the previous point.
            _lat(name, wl, n, "aput_ms", seg_put)
            _lat(name, wl, n, "client_cpu_ms_per_step", cpu)
            _lat(name, wl, n, "aget_tuple_ms", get_ms)
            _lat(name, wl, n, "aget_state_ms", state_ms)
            seg_put, cpu = [], []
        peak_kb = gf.proc_kb("VmHWM") - rss0
        snap = await graph.aget_state(CONFIG)
        for channel, value in expected.items():
            if gf.serialized([snap.values.get(channel)]) != gf.serialized([value]):
                msg = f"{wl}/{name}: {channel} did not round-trip"
                raise AssertionError(msg)
        # The whole thread, in pages: upstream's alist fetches every matching row at once.
        for label, pages in (
            (
                ("alist", saver.alist),
                ("aget_state_history", graph.aget_state_history),
            )
            if history
            else ()
        ):
            count, before = 0, None
            page_ms: list[float] = []
            rss_h = gf.reset_peak_rss()
            c0 = time.process_time()
            while True:
                t1 = time.perf_counter()
                page = [
                    x async for x in pages(CONFIG, limit=HISTORY_PAGE, before=before)
                ]
                page_ms.append((time.perf_counter() - t1) * 1e3)
                count += len(page)
                if len(page) < HISTORY_PAGE:
                    break
                before = page[-1].config
            ms = sum(page_ms)
            cpu_ms = (time.process_time() - c0) * 1e3
            hist_kb = gf.proc_kb("VmHWM") - rss_h
            gf.emit(
                f"    {wl} {name}: {label} whole thread {count} checkpoints {ms:,.0f}ms "
                f"page p50/p95={_p(page_ms)} client cpu={cpu_ms:,.0f}ms "
                f"rss growth={hist_kb / 1024:.1f}MB"
            )
            _cell(name, wl, steps, f"{label}_whole_thread_ms", ms, "ms")
            _cell(name, wl, steps, f"{label}_checkpoints", count, "count")
            _lat(name, wl, steps, f"{label}_page_ms", page_ms)
            _cell(name, wl, steps, f"{label}_client_cpu_ms", cpu_ms, "ms")
            _cell(name, wl, steps, f"{label}_peak_rss_growth_kb", hist_kb, "KB")
    gf.emit(f"    {wl} {name}: rss growth={peak_kb / 1024:.1f}MB roundtrip=ok")
    _cell(name, wl, steps, "peak_rss_growth_kb", peak_kb, "KB")
    return turn_put, kinds, uri


def _fold(updates: Sequence[list[Any]]) -> list[BaseMessage]:
    return gf.delta_add_messages([], updates)  # pyright: ignore[reportReturnType]


# ──────────────────────────────────────────────────────────────── benchmarks


async def big_appends(
    base_uri: str, mbs: Sequence[float], steps: int, empty: dict[str, gf.Measurement]
) -> None:
    for mb in mbs:
        gf.emit(f"\n## 1. Big appends — +{mb:g} MB per step, {steps} steps")
        updates = [[_msg("b", t, int(mb * MB))] for t in range(steps)]
        expected = _fold(updates)
        for kind in ("plain", "delta"):
            for name in _arms(kind):
                wl = f"b1-{kind}-{mb:g}MB"
                turn_put, kinds, _ = await thread(
                    base_uri,
                    wl,
                    name,
                    _graph(kind, updates),
                    steps,
                    {"messages": expected},
                    {steps},
                    empty[name],
                )
                await gf.drop_db(base_uri, gf.bench_db_name(f"core_{wl}_{name}"))
                gf.emit(
                    "    aput ms per step: " + " ".join(f"{x:.0f}" for x in turn_put)
                )
                for channel, seq in kinds.items():
                    gf.emit(f"    stored kinds of {channel} by version: {seq}")


async def change_modes(
    base_uri: str,
    modes: Sequence[str],
    steps: int,
    k: int,
    empty: dict[str, gf.Measurement],
) -> None:
    for mode in modes:
        gf.emit(f"\n## 2. Change mode {mode} — {steps} steps, k={k}")
        if mode == "encrypted" and importlib.util.find_spec("Crypto") is None:
            gf.emit(
                "SKIPPED: pycryptodome is not installed; EncryptedSerializer's only"
                " cipher needs it (run with `uv run --with pycryptodome`)"
            )
            continue
        updates = change_updates(mode, steps, k)
        expected = _fold(updates)
        for kind in ("plain", "delta"):
            for name in _arms(kind):
                await thread(
                    base_uri,
                    f"b2-{kind}-{mode}",
                    name,
                    _graph(kind, updates),
                    steps,
                    {"messages": expected},
                    {steps},
                    empty[name],
                    encrypted=mode == "encrypted",
                )
                await gf.drop_db(
                    base_uri, gf.bench_db_name(f"core_b2-{kind}-{mode}_{name}")
                )


async def long_thread(
    base_uri: str,
    steps: int,
    every: int,
    kinds: Sequence[str],
    empty: dict[str, gf.Measurement],
) -> None:
    gf.emit(
        f"\n## 3. Long thread — {steps} steps of ~{LONG_MSG_BYTES} B, every {every}"
    )
    updates = [[_msg("l", t, LONG_MSG_BYTES)] for t in range(steps)]
    expected = _fold(updates)
    points = {*range(every, steps + 1, every), steps}
    for kind in kinds:
        for name in _arms(kind):
            await thread(
                base_uri,
                f"b3-{kind}",
                name,
                _graph(kind, updates),
                steps,
                {"messages": expected, "notes": expected}
                if kind == "mixed"
                else {"messages": expected},
                points,
                empty[name],
                history=True,
            )
            await gf.drop_db(base_uri, gf.bench_db_name(f"core_b3-{kind}_{name}"))


async def deep_history(
    base_uri: str, steps: int, empty: dict[str, gf.Measurement]
) -> None:
    gf.emit(
        f"\n## 4. Deep history — {steps} steps of ~{LONG_MSG_BYTES} B, "
        f"read at depths {DEPTHS} and the oldest"
    )
    updates = [[_msg("d", t, LONG_MSG_BYTES)] for t in range(steps)]
    expected = _fold(updates)
    for kind in (
        "plain",
        "delta",
        f"delta-snap{SNAP_FREQUENT}",
        f"delta-snap{SNAP_RARE}",
    ):
        for name in _arms(kind):
            wl = f"b4-{kind}"
            _, _, uri = await thread(
                base_uri,
                wl,
                name,
                _graph(kind, updates),
                steps,
                {"messages": expected},
                {steps},
                empty[name],
            )
            async with await AsyncConnection.connect(uri, autocommit=True) as conn:
                rows = await (
                    await conn.execute(CHECKPOINTS_SQL, (gf.THREAD_ID,))
                ).fetchall()
            # Each run writes three checkpoints, its input, after __start__ and after the
            # node, at steps 3t-1, 3t and 3t+1: (id, messages held there, is a run's end,
            # replays writes since a snapshot), newest first.
            cps = [
                (cid, (s + 1) // 3 + ((s + 1) % 3 == 2), (s + 1) % 3 == 2, replays)
                for cid, s, replays in rows
            ]
            targets = [
                ("depth", d)
                for d in sorted({*(d for d in DEPTHS if d < len(cps)), len(cps) - 1})
            ]
            if kind != "plain":
                snaps = [
                    i
                    for i, (_, held, _, replays) in enumerate(cps[:-1])
                    if held and not replays
                ]
                if snaps:
                    i = snaps[len(snaps) // 2]
                    targets += [("at_snapshot", i), ("before_snapshot", i + 1)]
                else:
                    gf.emit(
                        f"    {wl} {name}: no snapshot in the thread, so no snapshot pair"
                    )
            # A new saver, as a time-travelling reader would be: nothing of the writer's in memory.
            async with gf.open_saver(uri, gf.ARMS[name]) as saver:
                graph = _graph(kind, updates).compile(checkpointer=saver)
                for label, d in targets:
                    cid, held, _, _ = cps[d]
                    tuple_ms: list[float] = []
                    state_ms: list[float] = []
                    for _ in range(gf.READ_SAMPLES):
                        t0 = time.perf_counter()
                        await saver.aget_tuple(_at(cid))
                        tuple_ms.append((time.perf_counter() - t0) * 1e3)
                        t0 = time.perf_counter()
                        snap = await graph.aget_state(_at(cid))
                        state_ms.append((time.perf_counter() - t0) * 1e3)
                        _check(snap.values, expected[:held], f"{wl}/{name} depth {d}")
                    gf.emit(
                        f"    {wl} {name}: {label} depth={d} messages={held} "
                        f"get p50/p95={_p(tuple_ms)} state p50/p95={_p(state_ms)} ok"
                    )
                    _lat(name, wl, d, f"aget_tuple_ms:{label}", tuple_ms)
                    _lat(name, wl, d, f"aget_state_ms:{label}", state_ms)
                rng = random.Random(steps)  # noqa: S311 — the same targets on every arm
                state_ms = []
                for d in [rng.randrange(len(cps)) for _ in range(gf.READ_SAMPLES)]:
                    cid, held, _, _ = cps[d]
                    t0 = time.perf_counter()
                    snap = await graph.aget_state(_at(cid))
                    state_ms.append((time.perf_counter() - t0) * 1e3)
                    _check(
                        snap.values, expected[:held], f"{wl}/{name} random depth {d}"
                    )
                gf.emit(f"    {wl} {name}: random state p50/p95={_p(state_ms)} ok")
                _lat(name, wl, len(cps), "aget_state_ms:random", state_ms)
                # Fork from the oldest run's end: the next step's update on a new branch.
                d = max(i for i, (_, _, end, _) in enumerate(cps) if end)
                cid, held, _, _ = cps[d]
                t0 = time.perf_counter()
                await graph.ainvoke({"turn": held}, _at(cid))
                fork_ms = (time.perf_counter() - t0) * 1e3
                head = await saver.aget_tuple(
                    CONFIG
                )  # the newest checkpoint: the fork's end
                if head is None:
                    msg = f"{wl}/{name}: no checkpoint after the fork"
                    raise AssertionError(msg)
                state_ms = []
                for _ in range(gf.READ_SAMPLES):
                    t0 = time.perf_counter()
                    snap = await graph.aget_state(head.config)
                    state_ms.append((time.perf_counter() - t0) * 1e3)
                    _check(snap.values, expected[: held + 1], f"{wl}/{name} fork")
                gf.emit(
                    f"    {wl} {name}: fork from depth={d} ainvoke={fork_ms:.0f}ms "
                    f"fork-head state p50/p95={_p(state_ms)} ok"
                )
                _cell(name, wl, d, "fork_ainvoke_ms", fork_ms, "ms")
                _lat(name, wl, d, "aget_state_ms:fork_head", state_ms)
            await gf.drop_db(base_uri, gf.bench_db_name(f"core_{wl}_{name}"))


async def fleet(
    base_uri: str,
    threads: int,
    mbs: Sequence[float],
    rounds: int,
    empty: dict[str, gf.Measurement],
) -> None:
    gf.emit(
        f"\n## 5. Large-thread fleet — {threads} threads, first message "
        f"{'/'.join(f'{mb:g}' for mb in mbs)} MB, {rounds} round-robin rounds"
    )
    # Thread i's updates start at i * width: its large first message, then one per round.
    width = rounds + 1
    updates = [
        [_msg(f"f{i}-", i * width + r, MSG_BYTES if r else int(mbs[i % len(mbs)] * MB))]
        for i in range(threads)
        for r in range(width)
    ]
    configs: list[Any] = [
        {"configurable": {"thread_id": f"t{i}"}} for i in range(threads)
    ]
    n = threads * rounds
    for variant in FLEET_VARIANTS:
        # restart: new saver instances, with cold caches, halfway through the rounds
        generations = (
            [range(rounds // 2), range(rounds // 2, rounds)]
            if variant == "restart"
            else [range(rounds)]
        )
        for kind in ("plain", "delta"):
            for name in _arms(kind):
                wl = f"b5-{kind}-{variant}"
                arm = gf.ARMS[name]
                uri = await gf.new_db(base_uri, f"core_{wl}_{name}")
                fetched = [0]
                round_fetches: list[int] = []
                round_misses: list[int] = []
                put_ms: list[float] = []
                step_put: list[float] = []
                after_restart: list[float] = []
                cpu: list[float] = []
                # branches: each thread's two branch heads, both its first checkpoint at first
                heads: list[list[Any]] = []
                # Only ours on the plain graph stores the messages value, so only it has bases.
                counts = arm.core and kind == "plain"
                rss0 = gf.reset_peak_rss()
                for gen, gen_rounds in enumerate(generations):
                    async with AsyncExitStack() as stack:
                        # Branch heads come from SQL: a read through our saver would
                        # hold the thread's base and hide the next step's miss.
                        conn = await stack.enter_async_context(
                            await AsyncConnection.connect(uri, autocommit=True)
                        )
                        pairs: list[tuple[Any, Any]] = []
                        for _ in range(2 if variant == "two-savers" else 1):
                            saver = await stack.enter_async_context(
                                gf.open_saver(uri, arm)
                            )
                            if counts and isinstance(saver, gf.CoreSaver):

                                async def counted(
                                    query: Any,
                                    params: Mapping[str, Any],
                                    fetch: Any = saver._fetch,  # pyright: ignore[reportPrivateUsage]
                                    count: list[int] = fetched,
                                ) -> Any:
                                    count[0] += query == _sql.BASES_SQL
                                    return await fetch(query, params)

                                saver._fetch = counted  # pyright: ignore[reportPrivateUsage]
                            graph = _graph(kind, updates).compile(checkpointer=saver)
                            pairs.append((saver, graph))
                        if gen == 0:
                            for i in range(threads):
                                await pairs[0][1].ainvoke(
                                    {"turn": i * width}, configs[i]
                                )
                                if variant == "branches":
                                    seed = await _head(conn, f"t{i}")
                                    heads.append([seed, seed])
                        for r in gen_rounds:
                            f0, s0, misses = fetched[0], len(step_put), 0
                            for i in range(threads):
                                # two-savers: thread i alternates between them, round by round
                                saver, graph = pairs[(i + r) % len(pairs)]
                                if counts and isinstance(saver, gf.CoreSaver):
                                    # a miss: no base held as the step starts (`in` keeps LRU order)
                                    key = (f"t{i}", "", "messages")
                                    misses += key not in saver._base_cache._bases  # pyright: ignore[reportPrivateUsage]
                                n0 = len(saver.puts)
                                c0 = time.process_time()
                                await graph.ainvoke(
                                    {"turn": i * width + 1 + r},
                                    heads[i][r % 2] if heads else configs[i],
                                )
                                cpu.append((time.process_time() - c0) * 1e3)
                                puts = [c.wall_ms for c in saver.puts[n0:]]
                                put_ms += puts
                                step_put.append(sum(puts))
                                if heads:
                                    heads[i][r % 2] = await _head(conn, f"t{i}")
                            round_fetches.append(fetched[0] - f0)
                            round_misses.append(misses)
                            if gen and r == gen_rounds[0]:
                                after_restart = step_put[s0:]
                        if gen < len(generations) - 1:
                            continue
                        # before the checks: their reads and folds are not the arm's memory
                        peak_kb = gf.proc_kb("VmHWM") - rss0
                        for i in range(threads):
                            for b, config in enumerate(
                                heads[i] if heads else [configs[i]]
                            ):
                                mine = [
                                    updates[i * width + 1 + r]
                                    for r in range(rounds)
                                    if not heads or r % 2 == b
                                ]
                                snap = await pairs[0][1].aget_state(config)
                                _check(
                                    snap.values,
                                    _fold([updates[i * width], *mine]),
                                    f"{wl}/{name} thread {i} branch {b}",
                                )
                disk = await _disk(uri, name, wl, n, empty[name])
                gf.emit(
                    f"{wl:<24} {name:<8} steps={n:<5} {disk} "
                    f"aput p50/p95={_p(put_ms)} aput/step p50/p95={_p(step_put)} "
                    f"client cpu/step p50/p95={_p(cpu)} rss growth={peak_kb / 1024:.1f}MB"
                    + (
                        f" after-restart aput/step p50/p95={_p(after_restart)}"
                        if after_restart
                        else ""
                    )
                    + (
                        f" per round: base fetches={round_fetches}"
                        f" cache misses={round_misses}"
                        if counts
                        else ""
                    )
                    + " values=ok"
                )
                sys.stdout.flush()
                _lat(name, wl, n, "aput_ms", put_ms)
                _lat(name, wl, n, "aput_ms_per_step", step_put)
                _lat(name, wl, n, "client_cpu_ms_per_step", cpu)
                if after_restart:
                    _lat(name, wl, n, "aput_ms_per_step:after_restart", after_restart)
                _cell(name, wl, n, "peak_rss_growth_kb", peak_kb, "KB")
                if counts:
                    _cell(name, wl, n, "base_fetches", sum(round_fetches), "count")
                    _cell(name, wl, n, "base_cache_misses", sum(round_misses), "count")
                await gf.drop_db(base_uri, gf.bench_db_name(f"core_{wl}_{name}"))


async def elephant_and_mice(
    base_uri: str,
    mice: int,
    mouse_steps: int,
    elephant_mb: float,
    burst: int,
    empty: dict[str, gf.Measurement],
) -> None:
    gf.emit(
        f"\n## 6. Elephant and mice — {mice} threads of {mouse_steps} steps of "
        f"~{TINY_BYTES} B, with and without one {elephant_mb:g} MB put; "
        f"a burst of {burst} threads"
    )
    mouse = [
        [_msg(f"m{i}-", i * mouse_steps + r, TINY_BYTES)]
        for i in range(mice)
        for r in range(mouse_steps)
    ]
    big = [[_msg("e", 0, int(elephant_mb * MB))]] + [
        [_msg("e", s, TINY_BYTES)] for s in range(1, ELEPHANT_STEPS)
    ]
    updates = [*mouse, *big, *([_msg("u", i, TINY_BYTES)] for i in range(burst))]
    e0 = len(mouse)
    b0 = e0 + ELEPHANT_STEPS
    elephant = ("e", list(range(e0, b0)))
    for variant in ("mice", "elephant", "burst"):
        # (thread id, its turns), every thread run at once
        plan = (
            [(f"u{i}", [b0 + i]) for i in range(burst)]
            if variant == "burst"
            else [
                (f"m{i}", list(range(i * mouse_steps, (i + 1) * mouse_steps)))
                for i in range(mice)
            ]
        )
        n = sum(len(turns) for _, turns in plan)
        for kind in ("plain", "delta"):
            for name in _arms(kind):
                wl = f"b6-{kind}-{variant}"
                arm = gf.ARMS[name]
                uri = await gf.new_db(base_uri, f"core_{wl}_{name}")
                spans: list[tuple[float, float]] = []  # each mouse step's ainvoke
                big_spans: list[tuple[float, float]] = []
                rss0 = gf.reset_peak_rss()
                async with gf.open_saver(uri, arm) as saver:
                    graph = _graph(kind, updates).compile(checkpointer=saver)

                    async def run(
                        tid: str,
                        turns: Sequence[int],
                        out: list[tuple[float, float]],
                        graph: Any = graph,
                    ) -> None:
                        config: Any = {"configurable": {"thread_id": tid}}
                        for t in turns:
                            t0 = time.perf_counter()
                            await graph.ainvoke({"turn": t}, config)
                            out.append((t0, time.perf_counter()))

                    jobs = [run(tid, turns, spans) for tid, turns in plan]
                    if variant == "elephant":
                        jobs.append(run(*elephant, big_spans))
                    c0, w0 = time.process_time(), time.perf_counter()
                    await asyncio.gather(*jobs)
                    wall_ms = (time.perf_counter() - w0) * 1e3
                    cpu_ms = (time.process_time() - c0) * 1e3
                    peak_kb = gf.proc_kb("VmHWM") - rss0
                    put_ms = [c.wall_ms for c in saver.puts]
                    lock_ms = [c.lock_ms for c in saver.puts]
                    for tid, turns in plan + ([elephant] if big_spans else []):
                        snap = await graph.aget_state(
                            {"configurable": {"thread_id": tid}}
                        )
                        _check(
                            snap.values,
                            _fold([updates[t] for t in turns]),
                            f"{wl}/{name} {tid}",
                        )
                disk = await _disk(uri, name, wl, n, empty[name])
                step_ms = [(b - a) * 1e3 for a, b in spans]
                line = (
                    f"{wl:<24} {name:<8} steps={n:<5} {disk} wall={wall_ms:,.0f}ms "
                    f"mouse step p50/p95={_p(step_ms)} max={max(step_ms):.0f} "
                    f"aput p50/p95={_p(put_ms)} client cpu={cpu_ms:,.0f}ms "
                    f"rss growth={peak_kb / 1024:.1f}MB"
                )
                _lat(name, wl, n, "mouse_step_ms", step_ms)
                _lat(name, wl, n, "aput_ms", put_ms)
                if not arm.core:  # ours has no saver-wide lock
                    line += f" lock wait p50/p95={_p(lock_ms)}"
                    _lat(name, wl, n, "lock_wait_ms", lock_ms)
                if big_spans:
                    lo, hi = big_spans[0][0], big_spans[-1][1]
                    during = [(b - a) * 1e3 for a, b in spans if a < hi and b > lo]
                    big_ms = [(b - a) * 1e3 for a, b in big_spans]
                    # One ``name=value`` per number, so ``bench-ab`` reads every one.
                    for s, ms in enumerate(big_ms):
                        line += f" elephant step{s}={ms:.0f}ms"
                    line += f" during n={len(during)}"
                    if during:
                        line += (
                            f" during p50/p95={_p(during)} during max={max(during):.0f}"
                        )
                    for s, ms in enumerate(big_ms):
                        _cell(name, wl, n, f"elephant_step_ms:{s}", ms, "ms")
                    _cell(
                        name, wl, n, "mouse_steps_during_elephant", len(during), "count"
                    )
                    if during:
                        _lat(name, wl, n, "mouse_step_ms:during_elephant", during)
                gf.emit(line + " values=ok")
                sys.stdout.flush()
                _cell(name, wl, n, "wall_ms", wall_ms, "ms")
                _cell(name, wl, n, "client_cpu_ms", cpu_ms, "ms")
                _cell(name, wl, n, "peak_rss_growth_kb", peak_kb, "KB")
                await gf.drop_db(base_uri, gf.bench_db_name(f"core_{wl}_{name}"))


async def supervisor(
    base_uri: str,
    steps: int,
    fanout: int,
    result_kb: float,
    empty: dict[str, gf.Measurement],
) -> None:
    size = int(result_kb * 1024)
    gf.emit(
        f"\n## 7. Supervisor — {steps} steps: a subgraph call, then {fanout} Send "
        f"workers of {result_kb:g} KB each"
    )
    # Per step: the subgraph's message, then the workers' in Send order.
    expected = _fold(
        [
            [
                _msg("s", t, TINY_BYTES),
                *(_msg("w", t * fanout + i, size) for i in range(fanout)),
            ]
            for t in range(steps)
        ]
    )

    def work(state: Any) -> dict[str, Any]:
        return {"messages": [_msg("s", state["turn"], TINY_BYTES)]}

    def fan(state: Any) -> list[Send]:
        return [Send("worker", {"turn": state["turn"], "i": i}) for i in range(fanout)]

    def worker(task: Any) -> dict[str, Any]:
        return {"messages": [_msg("w", task["turn"] * fanout + task["i"], size)]}

    for kind in ("plain", "delta"):
        # The subgraph shares the parent's schema, so it is passed the whole conversation.
        sub: Any = StateGraph(STATES[kind])
        sub.add_node("work", work)
        sub.add_edge(START, "work")
        sub.add_edge("work", END)
        builder: Any = StateGraph(STATES[kind])
        builder.add_node("sub", sub.compile())
        builder.add_node("worker", worker)
        builder.add_edge(START, "sub")
        builder.add_conditional_edges("sub", fan, ["worker"])
        builder.add_edge("worker", END)
        for name in _arms(kind):
            _, _, uri = await thread(
                base_uri,
                f"b7-{kind}",
                name,
                builder,
                steps,
                {"messages": expected},
                {steps},
                empty[name],
            )
            if name != "ours" or kind != "plain":
                await gf.drop_db(base_uri, gf.bench_db_name(f"core_b7-{kind}_{name}"))
                continue  # a DeltaChannel root stores no messages copy to patch against
            # What the subgraph's full copies would take as patches against
            # the root's copy; a patch is kept by encode's own rule (patch_fraction).
            async with await AsyncConnection.connect(uri, autocommit=True) as conn:
                rows = await (await conn.execute(XNS_SQL)).fetchall()
            full = estimate = patched = 0
            cfg = _patch.DEFAULT_PATCH_CONFIG  # what open_saver's saver writes with
            for typ, blob, base_typ, base_blob in rows:
                full += len(blob)
                stored = len(blob)
                if base_blob is not None:
                    raw = _patch.decode(typ, blob, None, "a subgraph value")[1]
                    base_raw = _patch.decode(base_typ, base_blob, None, "a root base")[
                        1
                    ]
                    # encode's own gates: no patch of a small value or against a huge base
                    patch = (
                        _patch.make_patch(base_raw, raw)
                        if len(raw) >= cfg.min_patch_bytes
                        and len(base_raw)
                        <= _patch.max_base_len(len(raw), cfg.patch_fraction)
                        else None
                    )
                    if patch is not None and len(patch) <= cfg.patch_fraction * len(
                        base_blob
                    ):
                        stored, patched = len(patch), patched + 1
                estimate += stored
            wl = f"b7-{kind}"
            gf.emit(
                f"    {wl} ours: subgraph full copies {len(rows)} = {full:,} B; "
                f"against the root's copy {patched} would patch, {estimate:,} B"
            )
            _cell(name, wl, steps, "xns_full_copies", len(rows), "count")
            _cell(name, wl, steps, "xns_full_bytes", full, "bytes")
            _cell(name, wl, steps, "xns_would_patch", patched, "count")
            _cell(name, wl, steps, "xns_estimate_bytes", estimate, "bytes")
            await gf.drop_db(base_uri, gf.bench_db_name(f"core_{wl}_{name}"))


async def retention(
    base_uri: str, steps: int, empty: dict[str, gf.Measurement]
) -> None:
    gf.emit(f"\n## 8. Retention under writes — {steps} steps of {RETAIN_MSG_BYTES} B")
    updates = [[_msg("k", t, RETAIN_MSG_BYTES)] for t in range(steps)]
    expected = _fold(updates)
    for variant in RETAIN_VARIANTS:
        for kind in ("plain", "delta"):
            for name in _arms(kind):
                wl = f"b8-{kind}-{variant}"
                if variant == "keep-last-3" and name == "upstream":
                    gf.emit(
                        f"{wl:<24} {name:<8} SKIPPED: upstream's aprune has no keep_last"
                    )
                    continue
                uri = await gf.new_db(base_uri, f"core_{wl}_{name}")
                prune_ms: list[float] = []
                refused: list[str] = []
                retried: Counter[str] = Counter()
                cpu: list[float] = []
                async with gf.open_saver(uri, gf.ARMS[name]) as saver:
                    graph = _graph(kind, updates).compile(checkpointer=saver)
                    kw: Any = {"keep_last": 3} if variant == "keep-last-3" else {}

                    async def prune(
                        saver: Any = saver,
                        kw: Any = kw,
                        refused: list[str] = refused,
                        retried: Counter[str] = retried,
                        prune_ms: list[float] = prune_ms,
                    ) -> None:
                        if refused:
                            return
                        t0 = time.perf_counter()
                        try:
                            await saver.aprune([gf.THREAD_ID], **kw)
                        # upstream on a DeltaChannel thread
                        except NotImplementedError as e:
                            refused.append(str(e))
                            return
                        # our aprune documents both as retryable
                        except (ForeignKeyViolation, SerializationFailure) as e:
                            retried[type(e).__name__] += 1
                            return
                        prune_ms.append((time.perf_counter() - t0) * 1e3)

                    done = asyncio.Event()

                    # once refused, prune() returns at once: looping on would spin the loop
                    async def pruner(
                        done: asyncio.Event = done, refused: list[str] = refused
                    ) -> None:
                        while not done.is_set() and not refused:
                            await prune()
                            await asyncio.sleep(0)

                    racer = (
                        asyncio.create_task(pruner()) if variant == "racing" else None
                    )
                    for t in range(steps):
                        c0 = time.process_time()
                        await graph.ainvoke({"turn": t}, CONFIG)
                        cpu.append((time.process_time() - c0) * 1e3)
                        if variant in ("prune-each", "keep-last-3"):
                            await prune()
                    if racer is not None:
                        done.set()
                        await racer
                        await prune()  # the tip, pruned once with no writer
                    snap = await graph.aget_state(CONFIG)
                    _check(snap.values, expected, f"{wl}/{name}")
                    put_ms = [c.wall_ms for c in saver.puts]
                async with await AsyncConnection.connect(uri, autocommit=True) as conn:
                    row = await (
                        await conn.execute(CHECKPOINT_COUNT_SQL, (gf.THREAD_ID,))
                    ).fetchone()
                left = row[0] if row else 0
                disk = await _disk(uri, name, wl, steps, empty[name])
                gf.emit(
                    f"{wl:<24} {name:<8} steps={steps:<5} {disk} checkpoints left={left} "
                    f"aput p50/p95={_p(put_ms)} client cpu/step p50/p95={_p(cpu)} "
                    + (
                        f"aprune p50/p95={_p(prune_ms)} n={len(prune_ms)} "
                        if prune_ms
                        else ""
                    )
                    + (f"retried={dict(retried)} " if retried else "")
                    + (f"REFUSED: {refused[0]} " if refused else "")
                    + "value=ok"
                )
                sys.stdout.flush()
                _cell(name, wl, steps, "checkpoints_left", left, "count")
                _lat(name, wl, steps, "aput_ms", put_ms)
                _lat(name, wl, steps, "client_cpu_ms_per_step", cpu)
                if prune_ms:
                    _lat(name, wl, steps, "aprune_ms", prune_ms)
                for err, c in retried.items():
                    _cell(name, wl, steps, f"aprune_retryable:{err}", c, "count")
                _cell(name, wl, steps, "aprune_refused", len(refused), "count")
                await gf.drop_db(base_uri, gf.bench_db_name(f"core_{wl}_{name}"))


def small_updates(variant: str, steps: int) -> tuple[str, list[Any]]:
    """Benchmark 9's graph kind and per-step updates for *variant*. Values are
    ``{"text": ...}`` dicts: a str would stay inline in the checkpoint row, as every
    primitive does on both savers, and never reach ``checkpoint_blobs``."""
    rng = random.Random(steps)  # noqa: S311 — reproducible edits
    if variant == "tiny-append":
        return "plain", [[_msg("t", t, TINY_BYTES)] for t in range(steps)]
    if variant in WIDE:
        n, size, k = WIDE[variant]
        cur = {f"w{i}": _sized(i, size) for i in range(n)}
        out: list[Any] = [{key: {"text": v} for key, v in cur.items()}]
        for t in range(1, steps):
            edited = rng.sample(sorted(cur), k)
            for key in edited:
                cur[key] = _edit(cur[key], t, rng)
            out.append({key: {"text": cur[key]} for key in edited})
        return variant, out
    edge = _patch.MIN_COMPRESS_BYTES - 1
    size = edge if variant == "edge" else int(variant.removeprefix("scratch"))
    text = _sized(0, size)
    out = []
    for t in range(steps):
        text = _edit(text, t, rng)
        # edge: one byte under the threshold, then at it (one more character), in turn
        out.append(
            {"scratch": {"text": text + ("x" if variant == "edge" and t % 2 else "")}}
        )
    return "scratch", out


async def small_floor(
    base_uri: str, steps: int, sizes: Sequence[int], empty: dict[str, gf.Measurement]
) -> None:
    gf.emit(f"\n## 9. Small-value floor — {steps} steps")
    for variant in ("tiny-append", *(f"scratch{n}" for n in sizes), "edge", *WIDE):
        kind, updates = small_updates(variant, steps)
        if isinstance(updates[0], dict):
            final: dict[str, Any] = {}
            for u in updates:
                final.update(u)
            kinds_run = (kind,)
        else:
            final = {"messages": _fold(updates)}
            kinds_run = ("plain", "delta")
        for k in kinds_run:
            for name in _arms(k):
                wl = f"b9-{'delta' if k == 'delta' else 'plain'}-{variant}"
                await thread(
                    base_uri,
                    wl,
                    name,
                    _graph(k, updates),
                    steps,
                    final,
                    {steps},
                    empty[name],
                )
                await gf.drop_db(base_uri, gf.bench_db_name(f"core_{wl}_{name}"))


# ──────────────────────────────────────────────────────────────── driver


async def run(args: Any) -> None:
    global _SELECTED
    _SELECTED = args.arms
    base_uri = _server.database_uri()
    gf.emit(f"server: {await gf.server_line(base_uri)}")
    gf.emit(f"pool size: {gf.POOL_SIZE} connections on every arm")
    if args.cache_mb is not None:
        gf.ARMS["ours"] = dataclasses.replace(
            gf.ARMS["ours"], cache_bytes=int(args.cache_mb * MB)
        )
    cache_bytes = gf.ARMS["ours"].cache_bytes or gf.DEFAULT_BASE_CACHE_BYTES
    gf.emit(f"ours base cache: {cache_bytes:,} bytes")
    t0 = time.perf_counter()
    empty: dict[str, gf.Measurement] = {}
    for name in [n for n in ARMS if n in _arms("plain") or n in _arms("delta")]:
        empty[name] = await gf.empty_schema(base_uri, gf.ARMS[name])
        gf.emit(
            f"EMPTY {name:<8} schema bytes after setup + VACUUM={empty[name].total_bytes:,}"
        )
        _cell(name, "empty-schema", 0, "total_bytes", empty[name].total_bytes, "bytes")
    benches = {int(b) for b in args.benches.split(",")}
    if 1 in benches:
        mbs = [float(x) for x in args.big_mb.split(",")]
        await big_appends(base_uri, mbs, args.big_steps, empty)
    if 2 in benches:
        modes = args.modes.split(",")
        await change_modes(base_uri, modes, args.change_steps, args.change_k, empty)
    if 3 in benches:
        kinds = args.long_kinds.split(",")
        await long_thread(base_uri, args.long_steps, args.long_every, kinds, empty)
    if 4 in benches:
        await deep_history(base_uri, args.deep_steps, empty)
    if 5 in benches:
        fleet_mbs = [float(x) for x in args.fleet_mb.split(",")]
        await fleet(base_uri, args.fleet_threads, fleet_mbs, args.fleet_rounds, empty)
    if 6 in benches:
        await elephant_and_mice(
            base_uri, args.mice, args.mouse_steps, args.elephant_mb, args.burst, empty
        )
    if 7 in benches:
        await supervisor(base_uri, args.sup_steps, args.fanout, args.result_kb, empty)
    if 8 in benches:
        await retention(base_uri, args.retain_steps, empty)
    if 9 in benches:
        sizes = [int(x) for x in args.small_bytes.split(",")]
        await small_floor(base_uri, args.small_steps, sizes, empty)
    gf.emit(f"\nwall: {time.perf_counter() - t0:.0f}s")


def main() -> None:
    parser = argparse.ArgumentParser(prog=HARNESS)
    parser.add_argument("--benches", default="1,2,3", help="which of 1-9 to run")
    parser.add_argument(
        "--cache-mb",
        type=float,
        default=None,
        help="ours: base cache bound in MiB (default: the saver's)",
    )
    parser.add_argument("--big-mb", default="1,10", help="1: MB appended per step")
    parser.add_argument("--big-steps", type=int, default=30, help="1: steps")
    parser.add_argument("--modes", default=",".join(MODES), help="2: change modes")
    parser.add_argument("--change-steps", type=int, default=200, help="2: steps")
    parser.add_argument(
        "--change-k",
        type=int,
        default=20,
        help="2: steps between summaries; messages in each oscillating value",
    )
    parser.add_argument("--long-steps", type=int, default=5000, help="3: steps")
    parser.add_argument(
        "--long-every", type=int, default=500, help="3: steps between measurements"
    )
    parser.add_argument(
        "--long-kinds",
        default=",".join(LONG_KINDS),
        help="3: graphs, each its own thread",
    )
    parser.add_argument("--deep-steps", type=int, default=700, help="4: steps")
    parser.add_argument("--fleet-threads", type=int, default=60, help="5: threads")
    parser.add_argument(
        "--fleet-mb",
        default="1,2,3",
        help="5: MB of each thread's first message, cycled",
    )
    parser.add_argument("--fleet-rounds", type=int, default=6, help="5: rounds")
    parser.add_argument("--mice", type=int, default=100, help="6: concurrent threads")
    parser.add_argument("--mouse-steps", type=int, default=10, help="6: steps each")
    parser.add_argument(
        "--elephant-mb", type=float, default=50, help="6: the elephant's first message"
    )
    parser.add_argument("--burst", type=int, default=1000, help="6: burst threads")
    parser.add_argument("--sup-steps", type=int, default=20, help="7: steps")
    parser.add_argument("--fanout", type=int, default=50, help="7: Send workers a step")
    parser.add_argument(
        "--result-kb", type=float, default=10, help="7: each worker's message"
    )
    parser.add_argument("--retain-steps", type=int, default=300, help="8: steps")
    parser.add_argument("--small-steps", type=int, default=400, help="9: steps")
    parser.add_argument(
        "--small-bytes",
        default="200,256,512,1024,2048",
        help="9: serialized bytes of each scratch variant's value",
    )
    gf.add_arms_argument(parser)
    args = parser.parse_args()
    if set(args.benches.split(",")) - set("123456789"):
        parser.error("--benches must each be one of 1-9")
    if set(args.long_kinds.split(",")) - set(LONG_KINDS):
        parser.error(f"--long-kinds must each be one of {', '.join(LONG_KINDS)}")
    if set(args.modes.split(",")) - set(MODES):
        parser.error(f"--modes must each be one of {', '.join(MODES)}")
    # 0 would read as no cache but run the saver's default bound
    if args.cache_mb is not None and args.cache_mb <= 0:
        parser.error("--cache-mb must be above 0")
    if args.change_k < 1:
        parser.error("--change-k must be at least 1")
    if args.long_every < 1:
        parser.error("--long-every must be at least 1")
    if min(args.mice, args.burst) < 1:
        parser.error("--mice and --burst must be at least 1")
    # {"text": ""} alone serializes to 7 bytes and _edit rewrites 7 characters: below
    # this _sized never ends or _edit has no room
    small = [int(x) for x in args.small_bytes.split(",")]
    if min(small) < 32:
        parser.error("--small-bytes must each be at least 32")
    # msgpack's string header grows at these lengths, so the serialized size skips
    # these and _sized never ends
    if skipped := sorted({39, 264, 65545, 65546} & set(small)):
        parser.error(f"--small-bytes: no value serializes to exactly {skipped} bytes")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
