"""Shared machinery for every harness and the four-arm savers.

Shared machinery: the synthetic conversation (:func:`build_conversation`), the byte
measurement after ``VACUUM`` (:func:`measure`), ledger cells (:func:`cell`,
:func:`latency`), one database per cell (:func:`new_db`, :func:`drop_db`), the savers
(:func:`open_saver`, on a pool of :data:`POOL_SIZE`), and the workloads below.

The benchmark rule's arms (:data:`ARMS`, :data:`FOUR_ARMS`) are timed savers:

``upstream`` / ``upstream pipeline``
    :class:`TimedSaver`, upstream's ``AsyncPostgresSaver`` unchanged, its saver-wide
    lock's waits recorded.
``ours`` / ``ours-core``
    :class:`CoreSaver`, this package's ``AsyncOpenPostgresCheckpointer`` from ``src/``, with
    patches on (``ours``) or writing full copies only (``ours-core``); each ``put`` is
    split at the saver's pool, statement and codec-thread choke points.

Every saver runs on an ``AsyncConnectionPool`` of :data:`POOL_SIZE` connections, except
an arm with ``pipeline=True``: upstream refuses a pool together with a pipeline
(``aio.py:57-60`` in ``langgraph-checkpoint-postgres`` 3.3.0), so that arm is one
connection in pipeline mode. Upstream takes its saver-wide lock around every cursor on
a single connection only (``aio.py:430-433``); up to 3.2.0 it took it on a pool too, and
used one connection at a time whatever the pool size.

Workloads, all built on the synthetic conversation below (the four-arm harnesses drive
the graphs):

``W-delta`` A real ``StateGraph`` (START -> chatbot -> END) whose ``messages`` channel
            is a ``DeltaChannel`` with default settings; one ``ainvoke`` per turn.
``W-graph`` The same graph with a plain ``add_messages`` channel: the non-delta
            control for ``W-delta`` (a real graph writes three checkpoints per turn).
``W-send`` / ``W-send-delta``
            Either graph, the reply then ``Send``s to :data:`SEND_WORKERS` tasks that
            each append a message in parallel, so their ``aput_writes`` overlap.
``W-interrupt`` / ``W-interrupt-delta``
            Either graph, the reply node stopping at an ``interrupt`` each turn; the turn
            is a second ``ainvoke`` with ``Command(resume=...)``.
``W-delta-nostats``
            ``W-delta`` on tables that are never analysed: a new adopter's database.

Planner statistics are a fixed condition of every timed run: it drives
:func:`warmup_turns` untimed, then :func:`start_timing` runs ``ANALYZE`` on its database and
forgets the saver's recorded calls, and the rest is timed. A workload with ``statistics=False`` turns autovacuum off on its tables before
the first turn (:func:`autovacuum_off`) and is never analysed. Otherwise autovacuum's
arrival part-way through a run decides the plan each pool connection caches.
"""

from __future__ import annotations

import argparse
import asyncio
import ctypes
import gc
import os
import statistics
import sys
import time
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Final,
    Literal,
    LiteralString,
    NamedTuple,
    TypeVar,
    cast,
)

import _stats
from langchain_core.messages import AIMessage, AnyMessage, HumanMessage
from langgraph.channels import DeltaChannel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import Command, Send, interrupt
from psycopg import AsyncConnection, sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool
from typing_extensions import TypedDict, override

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer._migrations import ROOT_LATEST_INDEX_SQL
from open_postgres_checkpointer.aio import DEFAULT_BASE_CACHE_BYTES

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Callable,
        Iterable,
        Iterator,
        Mapping,
        Sequence,
    )

    from langchain_core.messages import BaseMessage
    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
        DeltaChannelHistory,
    )

_T = TypeVar("_T")

# ──────────────────────────────────────── synthetic conversation and measurement

# Payload size band for one message's text.
MIN_TEXT_BYTES = 200
MAX_TEXT_BYTES = 600

UPSTREAM_TABLES = (
    "checkpoint_migrations",
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
)

# Compressible-like-English-prose filler. A weighted draw over a closed vocabulary with
# sentence punctuation: repeated words and repeated shapes, which is what a conversation
# actually looks like to pglz/lz4 -- unlike random bytes (incompressible) or one repeated
# character (absurdly compressible). Both of those would distort exactly the comparison
# this benchmark exists to make.
_VOCABULARY_TEXT = (
    "the of and to a in that it is was for on with as by at from but not are this have "
    "you they be or an we can will their has more when there which one all would about "
    "if some what time people other than into only over also new could very your work "
    "just like now think know because these two first year make way well most see him "
    "how our then them she after use any our day even want said back through good many "
    "should where much before right little through same another while last should might "
    "great never those under always still every large often together important during "
    "without again around number system point program question answer example problem "
    "process result state value change model service request response data record field"
)
VOCABULARY: tuple[str, ...] = tuple(_VOCABULARY_TEXT.split(" "))


def _lcg(seed: int) -> Iterator[int]:
    """Deterministic pseudo-random stream (Numerical Recipes LCG).

    Hand-rolled rather than ``random``: ruff's S311 flags the stdlib module.
    """
    state = seed & 0xFFFFFFFF
    while True:
        state = (1664525 * state + 1013904223) & 0xFFFFFFFF
        yield state


def prose(seed: int, target_bytes: int) -> str:
    """Return deterministic English-shaped prose of roughly ``target_bytes`` bytes."""
    rng = _lcg(seed)
    words: list[str] = []
    size = 0
    sentence_len = 0
    while size < target_bytes:
        # Square the draw so common words repeat: a flat draw over the vocabulary is far
        # less compressible than real text.
        r = next(rng) / 0x1_0000_0000
        word = VOCABULARY[int(r * r * len(VOCABULARY))]
        if sentence_len == 0:
            word = word.capitalize()
        sentence_len += 1
        if sentence_len >= 8 + next(rng) % 10:
            word += "."
            sentence_len = 0
        words.append(word)
        size += len(word) + 1
    return " ".join(words)


def build_conversation(n_turns: int, workers: int = 0) -> list[BaseMessage]:
    """Return ``(2 + workers) * n_turns`` messages: per turn one human and one AI
    message, then one AI message per ``Send`` worker."""
    messages: list[BaseMessage] = []
    for turn in range(n_turns):
        span = MAX_TEXT_BYTES - MIN_TEXT_BYTES
        human_len = MIN_TEXT_BYTES + (next(_lcg(turn * 2 + 1)) % span)
        ai_len = MIN_TEXT_BYTES + (next(_lcg(turn * 2 + 2)) % span)
        messages.append(
            HumanMessage(
                content=prose(turn * 2 + 1, human_len),
                id=f"human-{turn:05d}",
            )
        )
        messages.append(
            AIMessage(
                content=prose(turn * 2 + 2, ai_len),
                id=f"ai-{turn:05d}",
            )
        )
        for i in range(workers):
            seed = (1 << 31) + turn * workers + i  # apart from the seeds above
            messages.append(
                AIMessage(
                    content=prose(seed, MIN_TEXT_BYTES + next(_lcg(seed)) % span),
                    id=f"worker-{turn:05d}-{i}",
                )
            )
    return messages


SIZE_SQL = """
SELECT c.relname                                        AS table_name,
       pg_total_relation_size(c.oid)                    AS total_bytes,
       pg_relation_size(c.oid, 'main')                  AS heap_main,
       COALESCE(pg_relation_size(c.reltoastrelid, 'main'), 0) AS toast_main,
       pg_indexes_size(c.oid)                           AS index_bytes,
       COALESCE(s.n_live_tup, 0)                        AS live_tuples,
       COALESCE((SELECT sum(avail) FROM pg_freespace(c.oid)), 0)
     + CASE WHEN c.reltoastrelid <> 0
            THEN COALESCE((SELECT sum(avail) FROM pg_freespace(c.reltoastrelid)), 0)
            ELSE 0 END                                  AS free_bytes
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
 WHERE n.nspname = 'public' AND c.relkind = 'r'
   AND (c.relname = ANY(%s) OR c.relname LIKE 'opc\\_%%')
"""

# Sum of the stored (post-TOAST, post-compression) size of every payload column, which
# is immune to 8 kB page granularity and to dead-tuple bloat.
#
# ``blob_raw`` / ``blob_stored`` isolate the serialized channel payload alone, before
# and after TOAST compression, so the ratio between them is the compression the schema
# actually achieved on the serialized channel payload.
PAYLOAD_SQL_UPSTREAM = """
SELECT (SELECT COALESCE(sum(pg_column_size(blob)), 0) FROM checkpoint_blobs)
     + (SELECT COALESCE(sum(pg_column_size(blob)), 0) FROM checkpoint_writes)
     + (SELECT COALESCE(sum(pg_column_size(checkpoint) + pg_column_size(metadata)), 0)
          FROM checkpoints)                                     AS payload_bytes,
       (SELECT COALESCE(sum(octet_length(blob)), 0) FROM checkpoint_blobs)
     + (SELECT COALESCE(sum(octet_length(blob)), 0) FROM checkpoint_writes)
                                                                AS blob_raw,
       (SELECT COALESCE(sum(pg_column_size(blob)), 0) FROM checkpoint_blobs)
     + (SELECT COALESCE(sum(pg_column_size(blob)), 0) FROM checkpoint_writes)
                                                                AS blob_stored
"""


@dataclass(frozen=True, slots=True)
class Measurement:
    """On-disk figures for one seeded configuration."""

    label: str
    n_turns: int
    total_bytes: int
    data_bytes: int
    index_bytes: int
    payload_bytes: int
    blob_raw: int
    blob_stored: int
    compression: str
    per_table: tuple[tuple[str, int], ...]
    #: Heap and TOAST free space per table (pg_freespacemap, after VACUUM). A table's bytes
    #: minus this is what it stores; concurrent writers on separate connections each fill
    #: their own insertion page, so free space is a pool artefact, not stored data.
    free_per_table: tuple[tuple[str, int], ...]

    @property
    def free_bytes(self) -> int:
        return sum(free for _, free in self.free_per_table)

    @property
    def used_bytes(self) -> int:
        """``total_bytes`` less heap and TOAST free space: what the tables store. A run on
        a busy server leaves more free pages than one on a quiet server, by up to 17 % of
        the total, for the same stored rows."""
        return self.total_bytes - self.free_bytes


async def measure(
    uri: str,
    label: str,
    n_turns: int,
    payload_sql: str,
    compression_sql: str,
) -> Measurement:
    """Upstream's tables and every ``opc_*`` table, after ``VACUUM (ANALYZE)``.

    A table counts with its indexes, so ``checkpoints`` includes our listing index on it.
    """
    conn = cast(
        "AsyncConnection[DictRow]",
        await AsyncConnection.connect(
            uri,
            autocommit=True,
            row_factory=dict_row,  # pyright: ignore[reportArgumentType]
        ),
    )
    async with conn:
        await conn.execute(sql.SQL("VACUUM (ANALYZE)"))
        await conn.execute(sql.SQL("CREATE EXTENSION IF NOT EXISTS pg_freespacemap"))
        cur = await conn.execute(SIZE_SQL, (list(UPSTREAM_TABLES),))
        rows = await cur.fetchall()
        cur = await conn.execute(payload_sql)
        payload = await cur.fetchone()
        cur = await conn.execute(compression_sql)
        compression = await cur.fetchall()

    total = sum(int(cast("int", r["total_bytes"])) for r in rows)
    data = sum(
        int(cast("int", r["heap_main"])) + int(cast("int", r["toast_main"]))
        for r in rows
    )
    indexes = sum(int(cast("int", r["index_bytes"])) for r in rows)
    methods = sorted(
        {str(r["method"]) for r in compression if r["method"] is not None}
    ) or ["(none: stored inline, uncompressed)"]
    row = payload or {"payload_bytes": 0, "blob_raw": 0, "blob_stored": 0}
    return Measurement(
        label=label,
        n_turns=n_turns,
        total_bytes=total,
        data_bytes=data,
        index_bytes=indexes,
        payload_bytes=int(cast("int", row["payload_bytes"])),
        blob_raw=int(cast("int", row["blob_raw"])),
        blob_stored=int(cast("int", row["blob_stored"])),
        compression=", ".join(methods),
        per_table=tuple(
            (str(r["table_name"]), int(cast("int", r["total_bytes"]))) for r in rows
        ),
        free_per_table=tuple(
            (str(r["table_name"]), int(cast("int", r["free_bytes"]))) for r in rows
        ),
    )


COMPRESSION_SQL_UPSTREAM = """
SELECT DISTINCT pg_column_compression(blob) AS method FROM checkpoint_blobs
"""


def emit(line: str = "") -> None:
    """Write one report line to stdout."""
    sys.stdout.write(line + "\n")


#: Latency samples kept in one cell (quantile-preserving ranks), so one cells file stays small.
CELL_SAMPLES = 200
_CONTEXT = _stats.load_context()


def cell(
    harness: str,
    arm: str,
    workload: str,
    n: int,
    metric: str,
    value: float,
    unit: str,
    *,
    sample: int | None = None,
) -> None:
    """A one-value ledger cell (an exact count, or one observation of a time or a rate,
    told apart by *unit*); nothing outside run_all."""
    if _CONTEXT is not None:
        cell = _stats.value_cell(
            harness=harness,
            arm=arm,
            workload=workload,
            n=n,
            metric=metric,
            value=value,
            unit=unit,
            context=_CONTEXT,
        )
        if sample is not None:
            cell["sample"] = sample
        _stats.emit(cell)


def latency(
    harness: str,
    arm: str,
    workload: str,
    n: int,
    metric: str,
    samples: Sequence[float],
    *,
    sample: int | None = None,
) -> None:
    """A latency cell in ms: its value and spread from every sample, of which it stores
    :data:`CELL_SAMPLES`; or a line saying why not."""
    if len(samples) < _stats.MIN_LATENCY_SAMPLES:
        emit(f"    no cell {arm}/{workload}/{metric}: {len(samples)} samples")
        return
    if _CONTEXT is not None:
        ordered = sorted(round(s, 4) for s in samples)
        cell = _stats.latency_cell(
            harness=harness,
            arm=arm,
            workload=workload,
            n=n,
            metric=metric,
            unit="ms",
            samples=ordered,
            context=_CONTEXT,
        )
        last = len(ordered) - 1
        if last >= CELL_SAMPLES:
            # evenly spaced ranks keep the stored samples' quantiles the timing's; a
            # stride can line up with a fixed put order and keep only the fast puts
            cell["samples"] = [
                ordered[round(i * last / (CELL_SAMPLES - 1))]
                for i in range(CELL_SAMPLES)
            ]
        if sample is not None:
            cell["sample"] = sample
        _stats.emit(cell)


def emit_disk_cells(
    harness: str,
    arm: str,
    workload: str,
    n: int,
    m: Measurement,
    empty: Measurement,
    peak_rss_kb: int | None = None,
) -> None:
    """The disk and memory cells of one measured cell: *empty* is the arm's empty schema."""
    cell(harness, arm, workload, n, "total_bytes", m.total_bytes, "bytes")
    cell(
        harness,
        arm,
        workload,
        n,
        "bytes_above_empty_schema",
        m.total_bytes - empty.total_bytes,
        "bytes",
    )
    cell(
        harness,
        arm,
        workload,
        n,
        "used_bytes_above_empty_schema",
        m.used_bytes - empty.used_bytes,
        "bytes",
    )
    cell(harness, arm, workload, n, "index_bytes", m.index_bytes, "bytes")
    for table, size in m.per_table:
        cell(harness, arm, workload, n, f"table_bytes:{table}", size, "bytes")
    if peak_rss_kb is not None:
        cell(harness, arm, workload, n, "peak_rss_growth_kb", peak_rss_kb, "KB")


def p50_p95(xs: Sequence[float]) -> str:
    if not xs:
        return "n/a"
    return f"{_stats.quantile(xs, 0.5):.2f}/{_stats.quantile(xs, 0.95):.2f}ms"


def proc_kb(name: str) -> int:
    with open("/proc/self/status", encoding="ascii") as f:  # noqa: PTH123
        for line in f:
            if line.startswith(name + ":"):
                return int(line.split()[1])
    msg = f"{name} not in /proc/self/status"
    raise LookupError(msg)


def reset_peak_rss() -> int:
    """Hand freed heap back to the OS, reset VmHWM to the current RSS; return RSS in KB.

    Without the trim, glibc keeps an earlier cell's freed pages resident and a later
    cell's allocations reuse them, so its peak would read as near zero growth.
    """
    if sys.platform != "linux":
        msg = (
            "peak-RSS measurement needs Linux with glibc (/proc/self/clear_refs, "
            "malloc_trim); run the benchmarks inside the dev container (.devcontainer/)"
        )
        raise RuntimeError(msg)
    gc.collect()
    ctypes.CDLL("libc.so.6").malloc_trim(0)
    with open("/proc/self/clear_refs", "w", encoding="ascii") as f:  # noqa: PTH123
        f.write("5")
    return proc_kb("VmRSS")


def db_uri(base_uri: str, database: str) -> str:
    """*base_uri* pointed at *database*: libpq's own parser handles every conninfo form
    (socket URIs, a ``?dbname=`` that would override the path, key=value DSNs)."""
    return make_conninfo(base_uri, dbname=database)


#: Every database a benchmark creates, and so every one it drops, carries this prefix, so a
#: run against your own server (DATABASE_URI) can only replace its own databases. Under
#: ``run_all.py --jobs`` it also carries the harness's own tag (``_stats.DB_TAG_ENV``).
DB_PREFIX: Final = (
    "opc_bench_"
    + "".join(
        c if c.isalnum() else "_" for c in os.environ.get(_stats.DB_TAG_ENV, "")
    ).lower()
)


def bench_db_name(name: str) -> str:
    """*name* as a prefixed database name; Postgres would silently truncate one past 63
    bytes, and the URI would then name a database that does not exist."""
    slug = DB_PREFIX + "".join(c if c.isalnum() else "_" for c in name).lower()
    if len(slug.encode()) > 63:
        msg = f"benchmark database name {slug!r} is longer than Postgres's 63 bytes"
        raise ValueError(msg)
    return slug


async def _create_database(admin_uri: str, name: str) -> None:
    if not name.startswith(DB_PREFIX):
        msg = f"refusing to drop and create {name!r}: not a benchmark database"
        raise ValueError(msg)
    conn = await AsyncConnection.connect(admin_uri, autocommit=True)
    async with conn:
        await conn.execute(
            sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name))
        )
        await conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))


async def drop_db(admin_uri: str, name: str) -> None:
    """Drop the benchmark database *name* (a :func:`bench_db_name`); its pages go unwritten."""
    if not name.startswith(DB_PREFIX):
        msg = f"refusing to drop {name!r}: not a benchmark database"
        raise ValueError(msg)
    conn = await AsyncConnection.connect(admin_uri, autocommit=True)
    async with conn:
        await conn.execute(
            sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name))
        )


def rotated(arms: Sequence[_T], rep: int) -> list[_T]:
    """*arms* starting at the *rep*-th: no arm always runs right after the same one."""
    k = rep % len(arms) if arms else 0
    return [*arms[k:], *arms[:k]]


async def new_db(base_uri: str, name: str) -> str:
    """A fresh database named after *name*; returns its URI."""
    slug = bench_db_name(name)
    await _create_database(base_uri, slug)
    return db_uri(base_uri, slug)


async def empty_schema(base_uri: str, arm: Arm) -> Measurement:
    """Every table and index *arm* creates, after its setup and VACUUM, before a write.

    Disk bars are judged on an arm's bytes above this, so a fixed schema cost, ours or
    upstream's, is not charged to the thread.
    """
    uri = await new_db(base_uri, f"empty_{arm.name}")
    async with open_saver(uri, arm):
        pass
    m = await measure(uri, arm.name, 0, PAYLOAD_SQL_UPSTREAM, COMPRESSION_SQL_UPSTREAM)
    await drop_db(base_uri, bench_db_name(f"empty_{arm.name}"))
    return m


async def empty_schemas(
    harness: str, base_uri: str, arms: Iterable[Arm]
) -> dict[str, Measurement]:
    """Each arm's :func:`empty_schema` by name, printed and as a cell."""
    empty: dict[str, Measurement] = {}
    for arm in arms:
        m = empty[arm.name] = await empty_schema(base_uri, arm)
        emit(
            f"EMPTY {arm.name:<24} schema bytes after setup + VACUUM={m.total_bytes:,}"
        )
        cell(
            harness, arm.name, "empty-schema", 0, "total_bytes", m.total_bytes, "bytes"
        )
    return empty


async def server_line(base_uri: str) -> str:
    conn = cast(
        "AsyncConnection[DictRow]",
        await AsyncConnection.connect(
            base_uri,
            autocommit=True,
            row_factory=dict_row,  # pyright: ignore[reportArgumentType]
        ),
    )
    async with conn:
        cur = await conn.execute(
            "SELECT version() AS v, current_setting('default_toast_compression') AS c"
        )
        row = await cur.fetchone()
    if row is None:  # pragma: no cover - a SELECT of constants always returns a row
        return "unknown"
    return f"{row['v']} | default_toast_compression={row['c']}"


THREAD_ID = "gf-thread"
#: Latency samples per read cell, and the trailing window of puts a put cell keeps.
READ_SAMPLES = 20
PUT_WINDOW = 50
#: Connections in every arm's pool (the benchmark rule: the same pool size on every arm).
POOL_SIZE = 8
#: Executions Postgres plans custom before it weighs a prepared statement's generic plan
#: (``choose_custom_plan`` in ``plancache.c``).
CUSTOM_PLANS = 5


# ──────────────────────────────────────────────────────────────── call timing


@dataclass
class Call:
    """One timed call's own costs, so concurrent calls on one saver never share a counter."""

    wall_ms: float = 0.0
    lock_ms: float = 0.0
    # CoreSaver only: where one call's wall time goes
    pool_ms: float = 0.0  # waiting for a pool connection
    stmt_ms: float = 0.0  # statements, the pool wait included
    codec_ms: float = 0.0  # awaiting the codec thread, start to resume
    codec_wait_ms: float = 0.0  # submitted until the codec thread started the work
    codec_run_ms: float = 0.0  # the codec thread running this put's work


#: The timed call in progress in this task.
_CALL: ContextVar[Call | None] = ContextVar("gf_call", default=None)


class TimedLock(asyncio.Lock):
    """Upstream's saver-wide lock (``aio.py:433``), with each timed call's wait on it recorded."""

    async def acquire(self) -> Literal[True]:
        t0 = time.perf_counter()
        await super().acquire()
        call = _CALL.get()
        if call is not None:
            call.lock_ms += (time.perf_counter() - t0) * 1e3
        return True


# ──────────────────────────────────────────────────────────────── savers


class _Timed:
    """One :class:`Call` recorded per ``aput``, ``aput_writes`` and
    ``aget_delta_channel_history``, for any saver it is mixed into.

    ``puts``, ``write_calls`` and ``history_calls`` are in completion order. A call's wall time
    includes any wait on a saver-wide lock, which ``lock_ms`` reports on its own.
    """

    puts: list[Call]
    write_calls: list[Call]
    history_calls: list[Call]

    def instrument(self) -> None:
        self.puts, self.write_calls, self.history_calls = [], [], []

    @property
    def put_ms(self) -> list[float]:
        return [c.wall_ms for c in self.puts]

    async def _timed(self, calls: list[Call], op: Awaitable[_T]) -> _T:
        """Await *op* with a fresh :class:`Call` as this task's, then record it."""
        call = Call()
        reset = _CALL.set(call)
        t0 = time.perf_counter()
        try:
            out = await op
        finally:
            _CALL.reset(reset)
        call.wall_ms = (time.perf_counter() - t0) * 1e3
        calls.append(call)
        return out

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        return await self._timed(
            self.puts,
            super().aput(config, checkpoint, metadata, new_versions),  # pyright: ignore[reportAttributeAccessIssue] -- the saver it is mixed into
        )

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        await self._timed(
            self.write_calls,
            super().aput_writes(config, writes, task_id, task_path),  # pyright: ignore[reportAttributeAccessIssue] -- the saver it is mixed into
        )

    async def aget_delta_channel_history(
        self, *, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        return await self._timed(
            self.history_calls,
            super().aget_delta_channel_history(config=config, channels=channels),  # pyright: ignore[reportAttributeAccessIssue] -- the saver it is mixed into
        )


class TimedSaver(_Timed, AsyncPostgresSaver):
    """Upstream's saver, unchanged, timed; its saver-wide lock's waits are recorded."""

    def instrument(self) -> None:
        super().instrument()
        self.lock = TimedLock()


class CoreSaver(_Timed, AsyncOpenPostgresCheckpointer):
    """Our saver (``src/``, no lock), timed: patches on, or full copies only.

    Each ``aput``'s pool wait, statement time and codec-thread time are added to its
    :class:`Call`, by wrapping the saver's own three choke points.
    """

    # Each override mirrors aio.py's signature; test_core_saver_overrides_name_methods_its_base_still_has
    # guards against renames in aio.py silently leaving a timer reading zero.
    @override
    @asynccontextmanager
    async def _connection(self) -> AsyncGenerator[AsyncConnection[Any]]:
        call, t0 = _CALL.get(), time.perf_counter()
        async with super()._connection() as conn:
            if call is not None:
                call.pool_ms += (time.perf_counter() - t0) * 1e3
            yield conn

    @override
    async def _fetch(
        self, query: LiteralString, params: Mapping[str, Any]
    ) -> list[DictRow]:
        call, t0 = _CALL.get(), time.perf_counter()
        try:
            return await super()._fetch(query, params)
        finally:
            if call is not None:
                call.stmt_ms += (time.perf_counter() - t0) * 1e3

    @override
    async def _fetch_tuples(
        self, query: LiteralString, params: Mapping[str, Any]
    ) -> list[tuple[Any, ...]]:
        call, t0 = _CALL.get(), time.perf_counter()
        try:
            return await super()._fetch_tuples(query, params)
        finally:
            if call is not None:
                call.stmt_ms += (time.perf_counter() - t0) * 1e3

    @override
    async def _on_codec_thread(self, fn: Callable[[], _T]) -> _T:
        call = _CALL.get()
        if call is None:
            return await super()._on_codec_thread(fn)
        started, ran = [0.0], [0.0]

        def timed() -> _T:
            started[0] = t = time.perf_counter()
            try:
                return fn()
            finally:
                ran[0] = (time.perf_counter() - t) * 1e3

        t0 = time.perf_counter()
        try:
            return await super()._on_codec_thread(timed)
        finally:
            call.codec_ms += (time.perf_counter() - t0) * 1e3
            call.codec_wait_ms += (started[0] - t0) * 1e3
            call.codec_run_ms += ran[0]


# ──────────────────────────────────────────────────────────────── arms


@dataclass(frozen=True)
class Arm:
    name: str
    cache_bytes: int | None = None
    #: One connection in upstream's pipeline mode instead of the pool (module docstring).
    pipeline: bool = False
    #: Our saver (:class:`CoreSaver`) instead of upstream's; ``patches`` turns patches on,
    #: with ``cache_bytes`` (if set) as its base cache bound.
    core: bool = False
    patches: bool = False
    #: The listing index (``ROOT_LATEST_INDEX_SQL``, list_index.py measures its write
    #: cost): True adds it, False drops the one our ``setup()`` made, None leaves the
    #: schema as setup made it.
    root_index: bool | None = None
    #: The saver gets langgraph's ``EncryptedSerializer`` (AES via pycryptodome, which is
    #: not a project dependency: core_set.py skips its encrypted mode without it).
    encrypted: bool = False


ARMS: dict[str, Arm] = {
    # The benchmark rule's arms.
    "upstream": Arm("upstream"),
    "upstream pipeline": Arm("upstream pipeline", pipeline=True),
    # Our saver with patches on, its default.
    "ours": Arm("ours", core=True, patches=True),
    # Our saver writing full copies exactly as upstream does, without its lock.
    "ours-core": Arm("ours-core", core=True),
}


#: The four arms of the benchmark rule (benchmarks/README.md), as ``--arms`` names them: a saver, and
#: whether its graph's ``messages`` channel is a ``DeltaChannel``. A saver's variants
#: (``upstream pipeline``; ``ours-core`` and a bounded ``ours``) go with its arm.
FOUR_ARMS = ("upstream", "upstream-delta", "ours", "ours-delta")


def add_arms_argument(parser: argparse.ArgumentParser) -> None:
    def arm_set(text: str) -> frozenset[str]:
        arms = frozenset(text.split(","))
        if unknown := arms - set(FOUR_ARMS):
            msg = (
                f"unknown arm(s) {sorted(unknown)}; choose from {', '.join(FOUR_ARMS)}"
            )
            raise argparse.ArgumentTypeError(msg)
        return arms

    parser.add_argument(
        "--arms",
        type=arm_set,
        default=frozenset(FOUR_ARMS),
        help=f"comma list of the arms to run (default: all of {','.join(FOUR_ARMS)})",
    )


def in_arms(arms: frozenset[str], name: str, *, delta: bool) -> bool:
    """Whether the saver arm *name* on a plain or ``DeltaChannel`` graph is selected."""
    saver = "upstream" if name.startswith("upstream") else "ours"
    return (f"{saver}-delta" if delta else saver) in arms


@asynccontextmanager
async def open_saver(uri: str, arm: Arm) -> AsyncIterator[TimedSaver | CoreSaver]:
    """One saver instance for *arm*, set up and instrumented, with its own memory."""
    # A fixed key: the bytes, not the secrecy, are what the benchmark measures.
    serde = (
        EncryptedSerializer.from_pycryptodome_aes(key=b"0" * 32)
        if arm.encrypted
        else None
    )
    # Migrations on a plain connection: setup()'s CREATE INDEX CONCURRENTLY cannot run
    # inside a pipeline.
    async with AsyncPostgresSaver.from_conn_string(uri) as plain:
        await plain.setup()
    async with AsyncExitStack() as stack:
        saver: TimedSaver | CoreSaver
        if arm.pipeline:
            saver = cast(
                "TimedSaver",
                await stack.enter_async_context(
                    TimedSaver.from_conn_string(uri, pipeline=True, serde=serde)
                ),
            )
        else:
            # Upstream's documented pool settings for AsyncPostgresSaver.
            pool = await stack.enter_async_context(
                AsyncConnectionPool(
                    uri,
                    min_size=POOL_SIZE,
                    max_size=POOL_SIZE,
                    kwargs={
                        "autocommit": True,
                        "prepare_threshold": 0,
                        "row_factory": dict_row,
                    },
                    open=False,
                )
            )
            # Entering opens without waiting; connect now, not inside the first timed put.
            await pool.wait()
            # The database upstream's setup() migrated is adopted in place.
            if arm.core:
                core = await stack.enter_async_context(
                    CoreSaver(
                        pool,
                        serde=serde,
                        full_copies_only=not arm.patches,
                        base_cache_bytes=arm.cache_bytes or DEFAULT_BASE_CACHE_BYTES,
                    )
                )
                await core.setup()  # our own tables; upstream's are already there
                saver = core
            else:
                saver = TimedSaver(conn=pool, serde=serde)
        if arm.root_index is not None:
            async with await AsyncConnection.connect(uri, autocommit=True) as conn:
                await conn.execute(
                    ROOT_LATEST_INDEX_SQL
                    if arm.root_index
                    else "DROP INDEX IF EXISTS opc_checkpoints_root_latest"
                )
        saver.instrument()
        yield saver


# ──────────────────────────────────────────────────────────────── workloads


def delta_add_messages(
    state: list[AnyMessage], writes: Sequence[Any]
) -> list[AnyMessage]:
    """``add_messages`` folded over a batch: batching-invariant, as DeltaChannel requires."""
    for w in writes:
        state = cast("list[AnyMessage]", add_messages(state, w))
    return state


class PlainState(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


class DeltaState(TypedDict):
    messages: Annotated[list[AnyMessage], DeltaChannel(delta_add_messages)]


class Workload(NamedTuple):
    """A graph workload (module docstring): its channel, and what a turn does."""

    delta: bool
    #: ``Send`` tasks after the reply, each appending one message
    workers: int = 0
    #: the reply node stops at an ``interrupt`` that the turn then resumes
    interrupts: bool = False
    #: analysed after the warm-up; False: never analysed, autovacuum off (module docstring)
    statistics: bool = True

    @property
    def stride(self) -> int:
        """Messages per turn in :func:`build_conversation`."""
        return 2 + self.workers


SEND_WORKERS = 4
WORKLOADS: dict[str, Workload] = {
    "W-graph": Workload(delta=False),
    "W-delta": Workload(delta=True),
    "W-send": Workload(delta=False, workers=SEND_WORKERS),
    "W-send-delta": Workload(delta=True, workers=SEND_WORKERS),
    "W-interrupt": Workload(delta=False, interrupts=True),
    "W-interrupt-delta": Workload(delta=True, interrupts=True),
    "W-delta-nostats": Workload(delta=True, statistics=False),
}


#: The condition as a harness's output states it.
STATISTICS_LINE = (
    "planner statistics: ANALYZE after each run's first quarter of turns, which are not"
    " timed; W-delta-nostats is never analysed (autovacuum off on its tables)"
)


def warmup_turns(n: int) -> int:
    """Turns of an *n*-turn run driven before its tables are analysed and timing starts."""
    return n // 4


async def start_timing(uri: str, saver: Any, *, analysed: bool) -> None:
    """After the untimed warm-up: ``ANALYZE`` the cell's database unless it is never analysed,
    then forget the warm-up's recorded calls."""
    if analysed:
        async with await AsyncConnection.connect(uri, autocommit=True) as conn:
            await conn.execute("ANALYZE")
    saver.instrument()


async def autovacuum_off(uri: str) -> None:
    """No automatic ``ANALYZE`` (or ``VACUUM``) on any table of the cell's database."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = current_schema()"
        )
        for (table,) in await cur.fetchall():
            await conn.execute(
                sql.SQL("ALTER TABLE {} SET (autovacuum_enabled = off)").format(
                    sql.Identifier(table)
                )
            )


def build_graph(
    messages: Sequence[BaseMessage],
    *,
    delta: bool,
    workers: int = 0,
    interrupts: bool = False,
) -> Any:
    def chatbot(state: Any) -> dict[str, Any]:
        if interrupts:
            interrupt("reply?")  # returns the resume value on the turn's second invoke
        # The reply follows the thread's own history, so one graph drives many threads.
        return {"messages": [messages[len(state["messages"])]]}

    def fan(state: Any) -> list[Send]:
        at = len(state["messages"])
        return [Send("worker", {"at": at + i}) for i in range(workers)]

    def worker(task: Any) -> dict[str, Any]:
        return {"messages": [messages[task["at"]]]}

    builder: Any = StateGraph(DeltaState if delta else PlainState)
    builder.add_node("chatbot", chatbot)
    builder.add_edge(START, "chatbot")
    if workers:
        builder.add_node("worker", worker)
        builder.add_conditional_edges("chatbot", fan, ["worker"])
        builder.add_edge("worker", END)
    else:
        builder.add_edge("chatbot", END)
    return builder


async def drive_graph(
    graph: Any,
    messages: Sequence[BaseMessage],
    n: int,
    thread_id: str,
    stride: int = 2,
    *,
    first: int = 0,
) -> list[float]:
    """Turns *first* to *n* of one thread, each resumed if it stopped at an interrupt;
    returns the client process CPU of each turn, in ms."""
    config: dict[str, Any] = {"configurable": {"thread_id": thread_id}}
    cpu: list[float] = []
    for t in range(first, n):
        c0 = time.process_time()
        out = await graph.ainvoke({"messages": [messages[stride * t]]}, config)
        if "__interrupt__" in out:
            await graph.ainvoke(Command(resume=True), config)
        cpu.append((time.process_time() - c0) * 1e3)
    return cpu


# ──────────────────────────────────────────────────────────────── one cell


@dataclass
class Result:
    workload: str
    arm: str
    n: int
    rep: int
    m: Measurement
    seed_s: float
    put_ms: list[float]
    get_ms: list[float]
    state_ms: list[float]
    blob_types: dict[str, int]
    #: Client process CPU per graph turn (graph workloads only), and VmHWM growth
    #: over the seeding, in KB.
    step_cpu_ms: list[float] = field(default_factory=list[float])
    peak_rss_kb: int = 0
    #: ``aput_writes`` and ``aget_delta_channel_history`` while the graph ran
    writes: list[Call] = field(default_factory=list[Call])
    histories: list[Call] = field(default_factory=list[Call])


def serialized(msgs: Sequence[Any]) -> bytes:
    return JsonPlusSerializer().dumps_typed(list(msgs))[1]


async def timed_reads(saver: TimedSaver | CoreSaver) -> list[float]:
    wall: list[float] = []
    config: Any = {"configurable": {"thread_id": THREAD_ID, "checkpoint_ns": ""}}
    # Untimed: the pool hands out its connections in turn, and after an ANALYZE each plans
    # its reads again; this takes every one past its custom plans to a warm, generic plan.
    for _ in range(POOL_SIZE * (CUSTOM_PLANS + 1)):
        await saver.aget_tuple(config)
    for _ in range(READ_SAMPLES):
        t0 = time.perf_counter()
        await saver.aget_tuple(config)
        wall.append((time.perf_counter() - t0) * 1e3)
    return wall


async def run_cell(
    base_uri: str,
    workload: str,
    arm: Arm,
    n: int,
    rep: int,
) -> Result:
    """One arm on one workload in a fresh database."""
    slug = bench_db_name(f"gf_{workload}_{arm.name}_{n}_{rep}")
    await _create_database(base_uri, slug)
    uri = db_uri(base_uri, slug)

    state_ms: list[float] = []
    rss0 = reset_peak_rss()
    shape = WORKLOADS[workload]
    async with open_saver(uri, arm) as saver:
        if not shape.statistics:
            await autovacuum_off(uri)
        t0 = time.perf_counter()
        messages = build_conversation(n, shape.workers)
        graph = build_graph(
            messages,
            delta=shape.delta,
            workers=shape.workers,
            interrupts=shape.interrupts,
        ).compile(checkpointer=saver)
        warm = warmup_turns(n)
        await drive_graph(graph, messages, warm, THREAD_ID, shape.stride)
        await start_timing(uri, saver, analysed=shape.statistics)
        step_cpu = await drive_graph(
            graph, messages, n, THREAD_ID, shape.stride, first=warm
        )
        writes, histories = list(saver.write_calls), list(saver.history_calls)
        expected = list(messages[: shape.stride * n])
        seed_s = time.perf_counter() - t0
        peak_rss_kb = proc_kb("VmHWM") - rss0

        get_ms = await timed_reads(saver)

        # Round-trip check: the latest value must come back byte-identical.
        config = {"configurable": {"thread_id": THREAD_ID}}
        for _ in range(READ_SAMPLES):
            t1 = time.perf_counter()
            snap = await graph.aget_state(config)
            state_ms.append((time.perf_counter() - t1) * 1e3)
        got = snap.values["messages"]
        if got is None or serialized(got) != serialized(expected):
            msg = f"{workload}/{arm.name}/N={n}: latest value did not round-trip"
            raise AssertionError(msg)

        async with await AsyncConnection.connect(
            uri, autocommit=True, row_factory=dict_row
        ) as conn:
            cur = await conn.execute(
                "SELECT split_part(type, '|', 1) AS t, count(*) AS c"
                " FROM checkpoint_blobs GROUP BY 1"
            )
            blob_types = {str(r["t"]): int(r["c"]) for r in await cur.fetchall()}
        put_ms = saver.put_ms

    m = await measure(uri, arm.name, n, PAYLOAD_SQL_UPSTREAM, COMPRESSION_SQL_UPSTREAM)
    # Dropped, not left for the next arm's timed run to flush its dirty pages.
    await drop_db(base_uri, slug)
    return Result(
        workload=workload,
        arm=arm.name,
        n=n,
        rep=rep,
        m=m,
        seed_s=seed_s,
        put_ms=put_ms,
        get_ms=get_ms,
        state_ms=state_ms,
        blob_types=blob_types,
        step_cpu_ms=step_cpu,
        peak_rss_kb=peak_rss_kb,
        writes=writes,
        histories=histories,
    )


# ──────────────────────────────────────────────────────────────── reporting


def q_or_nan(xs: Sequence[float], q: float) -> float:
    """:func:`_stats.quantile`, or NaN for no samples (a report line, not a cell)."""
    return _stats.quantile(xs, q) if xs else float("nan")


def thread_config(thread_id: str) -> Any:
    return {"configurable": {"thread_id": thread_id}}


def _table_bytes(m: Measurement, name: str) -> int:
    return dict(m.per_table).get(name, 0)


def report_cell(r: Result) -> None:
    window = r.put_ms[-PUT_WINDOW:]
    emit(
        f"{r.workload:<8} N={r.n:<5} rep={r.rep} {r.arm:<9} "
        f"total={r.m.total_bytes:>13,} blobs={_table_bytes(r.m, 'checkpoint_blobs'):>13,} "
        f"writes={_table_bytes(r.m, 'checkpoint_writes'):>11,} "
        f"ckpts={_table_bytes(r.m, 'checkpoints'):>10,} payload={r.m.payload_bytes:>13,} "
        f"toast={r.m.compression!r} "
        f"seed={r.seed_s:7.1f}s puts={len(r.put_ms)} "
        f"put_mean={statistics.fmean(r.put_ms):.2f}ms "
        f"put_p50/p95(last{len(window)})={q_or_nan(window, 0.5):.2f}/{q_or_nan(window, 0.95):.2f}ms "
        f"get_p50/p95={q_or_nan(r.get_ms, 0.5):.2f}/{q_or_nan(r.get_ms, 0.95):.2f}ms"
        + (
            f" state_p50/p95={q_or_nan(r.state_ms, 0.5):.2f}/{q_or_nan(r.state_ms, 0.95):.2f}ms"
            if r.state_ms
            else ""
        )
        + f" blob_types={r.blob_types}"
    )
