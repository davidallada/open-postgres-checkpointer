"""Check that every value stored in this saver's own encoding can still be read."""

from __future__ import annotations

import asyncio
import sys
from contextlib import aclosing
from dataclasses import dataclass
from itertools import groupby
from typing import TYPE_CHECKING, Any, Final, Literal, LiteralString, NamedTuple

from psycopg.rows import dict_row, tuple_row

from open_postgres_checkpointer import _connection, _migrations, _patch
from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer._errors import PatchError
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext import portability
from open_postgres_checkpointer.ext._arguments import at_least_one, distinct

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from psycopg import AsyncConnection
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

ProblemKind = Literal[
    "damaged",
    "damaged-base",
    "missing-base",
    "base-is-patch",
    "no-side-row",
    "side-row-not-patch",
    "side-row-no-value",
    "not-found-by-key",
    "duplicate-key",
]


@dataclass(frozen=True, slots=True)
class VerifyProblem:
    """One thing [`averify`][open_postgres_checkpointer.ext.averify] found wrong with a
    stored value or a pending write."""

    kind: ProblemKind
    """What is wrong:

    - `damaged`: the stored bytes do not decode, or a patch does not fit its base's bytes.
    - `damaged-base`: a patch whose base does not decode.
    - `missing-base`: a patch whose base is not found: it has no row, or a damaged index
      hides it.
    - `base-is-patch`: a patch whose base is itself a patch.
    - `no-side-row`: a patch for which `opc_blob_patch` names no base.
    - `side-row-not-patch`: an `opc_blob_patch` row for a value that is not a patch.
    - `side-row-no-value`: an `opc_blob_patch` row for a value that has no row.
    - `not-found-by-key`: a row seen in its thread but not found by its key, so its bytes
      were not checked: an index of its table is damaged, which `REINDEX` repairs.
    - `duplicate-key`: two or more rows have this key, and only one was checked: the primary
      key is damaged. Delete all but one, then `REINDEX` the table."""
    thread_id: str
    checkpoint_ns: str
    channel: str
    version: str | None = None
    """The stored value's version; `None` for a pending write."""
    checkpoint_id: str | None = None
    """The pending write's checkpoint, and below its task and place among the task's
    writes; all `None` for a stored value."""
    task_id: str | None = None
    idx: int | None = None


@dataclass(frozen=True, slots=True)
class VerifyReport:
    """What one [`averify`][open_postgres_checkpointer.ext.averify] call checked."""

    threads: int
    """Threads looked at."""
    values: int
    """Stored values in this saver's encoding that were checked. The rest are upstream's
    plain rows, which carry no checksum to check."""
    writes: int
    """Pending writes in this saver's encoding that were checked."""
    problems: tuple[VerifyProblem, ...]
    """Everything found wrong; empty when all is well."""
    more: bool
    """Whether more threads follow the call's `max_threads`."""
    last_thread_id: str | None
    """The last thread checked; pass it as `after_thread` to go on while `more` is true.
    `None` when there was none, or with `thread_ids`."""


class _Table(NamedTuple):
    """A table to check, read as a streamed export reads its tables."""

    keys_sql: LiteralString
    rows_sql: LiteralString
    key: tuple[str, ...]
    check: Callable[
        [str, Sequence[DictRow], Mapping[tuple[Any, ...], DictRow]],
        list[VerifyProblem],
    ]
    """The problems of a batch's rows that were found: from the thread, their key rows, and
    each fetched row by key."""


def _problem(kind: ProblemKind, thread_id: str, row: DictRow) -> VerifyProblem:
    """``kind`` at ``row``, a stored value's or a pending write's."""
    return VerifyProblem(
        kind,
        thread_id,
        row["checkpoint_ns"],
        row["channel"],
        version=row.get("version"),
        checkpoint_id=row.get("checkpoint_id"),
        task_id=row.get("task_id"),
        idx=row.get("idx"),
    )


def _is_patch(typ: str | None) -> bool:
    return typ is not None and typ.startswith(_patch.PATCH_PREFIX)


def _decodes(typ: str, blob: bytes | None, base: zstd.ZstdDict | None) -> bool:
    try:
        _patch.decode(typ, blob or b"", base, "")
    except PatchError:
        return False
    return True


def _base_dict(base: DictRow) -> zstd.ZstdDict | None:
    """A full copy's bytes for its patches to decode against; ``None`` if damaged."""
    try:
        _, raw = _patch.decode(base["type"], base["blob"] or b"", None, "")
        return zstd.ZstdDict(raw, is_raw=True)
    except (
        PatchError,
        ValueError,
    ):  # ValueError: under 8 bytes, so never a base of ours
        return None


def _check_values(
    thread_id: str,
    batch: Sequence[DictRow],
    rows: Mapping[tuple[Any, ...], DictRow],
) -> list[VerifyProblem]:
    problems: list[VerifyProblem] = []

    def report(kind: ProblemKind, key: DictRow) -> None:
        problems.append(_problem(kind, thread_id, key))

    # values that follow each other on one base share its decoded bytes, one base at a time
    for (ns, channel, base_version), group in groupby(
        batch, key=lambda r: (r["checkpoint_ns"], r["channel"], r["base_version"])
    ):
        base_row = rows.get((ns, channel, base_version))
        base: zstd.ZstdDict | None = None
        base_built = False
        for key in group:
            typ: str | None = key["type"]
            if typ is None:
                report("side-row-no-value", key)
                continue
            if not _is_patch(typ):
                if base_version is not None:
                    report("side-row-not-patch", key)
            elif base_version is None:
                report("no-side-row", key)
                continue
            elif base_row is None:
                report("missing-base", key)
                continue
            elif _is_patch(base_row["type"]):
                report("base-is-patch", key)
                continue
            elif not base_built:
                base = _base_dict(base_row)
                base_built = True
            if _is_patch(typ) and base is None:
                report("damaged-base", key)
            elif not _decodes(typ, rows[ns, channel, key["version"]]["blob"], base):
                report("damaged", key)
    return problems


def _check_writes(
    thread_id: str,
    _batch: Sequence[DictRow],
    rows: Mapping[tuple[Any, ...], DictRow],
) -> list[VerifyProblem]:
    return [
        _problem("damaged", thread_id, row)
        for row in rows.values()
        if not _decodes(row["type"], row["blob"], None)
    ]


_WRITES: Final = _Table(
    _ext_sql.VERIFY_WRITE_KEYS_SQL,
    _ext_sql.STREAM_WRITES_SQL,
    ("checkpoint_ns", "checkpoint_id", "task_id", "idx"),
    _check_writes,
)


async def _patches_source(conn: AsyncConnection[Any]) -> LiteralString:
    """What the statements read side rows from: the table, or no rows if it is missing."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(_ext_sql.VERIFY_HAS_PATCHES_SQL)
        return (
            "opc_blob_patch"
            if await cur.fetchone() == (True,)
            else _ext_sql.VERIFY_NO_PATCHES
        )


async def _next_threads(
    conn: AsyncConnection[Any],
    sql: LiteralString,
    after_thread: str | None,
    limit: int,
) -> list[str]:
    """The first ``limit`` threads of ``sql``, a `_THREADS_SQL`, after ``after_thread``."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            sql.replace(
                "{after}",
                "TRUE" if after_thread is None else _ext_sql.VERIFY_THREADS_AFTER,
            ),
            {"after_thread": after_thread, "limit": limit},
        )
        return [thread_id for (thread_id,) in await cur.fetchall()]


async def _check_table(
    conn: AsyncConnection[Any], table: _Table, thread_id: str
) -> tuple[int, list[VerifyProblem]]:
    """How many of the thread's rows were checked, and their problems, a batch at a time."""
    checked = 0
    problems: list[VerifyProblem] = []
    async with (
        conn.cursor(binary=True, row_factory=dict_row) as cur,
        aclosing(portability._key_batches(conn, table, thread_id)) as batches,  # pyright: ignore[reportPrivateUsage]
    ):
        async for batch in batches:
            rows = await portability._fetch_batch(cur, table, thread_id, batch)  # pyright: ignore[reportPrivateUsage]
            found: list[DictRow] = []
            for key in batch:
                if key["copies"] > 1:
                    problems.append(_problem("duplicate-key", thread_id, key))
                # a side row without its value has no row to find, and a kind of its own
                if key["copies"] == 0 or portability._key(table, key) in rows:  # pyright: ignore[reportPrivateUsage]
                    found.append(key)
                else:
                    problems.append(_problem("not-found-by-key", thread_id, key))
            # a worker thread, as in aexport_thread
            problems += await asyncio.to_thread(table.check, thread_id, found, rows)
            # a side row alone, or a plain value's, is a problem but no value of ours
            checked += sum(
                1
                for key in batch
                if "type" not in key
                or (key["type"] or "").startswith(_patch.OUR_PREFIX)
            )
    return checked, problems


async def averify(
    saver: AsyncOpenPostgresCheckpointer,
    *,
    thread_ids: Sequence[str] | None = None,
    after_thread: str | None = None,
    max_threads: int = 100,
) -> VerifyReport:
    """Check that every stored value and pending write in this saver's encoding decodes.

    Use it after a restore, a failover or a manual change of the tables: damage otherwise
    shows only as a [`PatchError`][open_postgres_checkpointer.PatchError] when a run reads
    the value. Each compressed value is decompressed, which checks the checksum stored with
    it, each patch against its base, and each `opc_blob_patch` row against the values it
    names. Not checked:

    - Upstream's plain rows, which carry no checksum.
    - The serializer's side: nothing is passed to it, so a type tag it does not know
      passes here and fails the read.
    - A value whose row is missing altogether. LangGraph itself writes checkpoints that
      name a version with no stored value, so this cannot be told from a lost row; a run
      then goes on silently with that channel missing.
    - A row or a whole thread that a damaged index hides from the scan too, not only from
      the read by key. An operating system upgrade, or a failover to a host with another C
      library, can change how text sorts, which damages indexes on it: `REINDEX` the
      tables first, then check.

    It only reads, so it also runs on a hot standby, and beside live savers: each thread is
    read in one `REPEATABLE READ, READ ONLY` snapshot of its own. It needs no `setup()` of
    ours on a database upstream's saver made. Memory holds about 8 MiB of rows and the
    largest value with its patch base, whatever a thread's length. A row Postgres itself
    cannot read raises its `psycopg.Error`.

    One call checks at most `max_threads` threads, in `thread_id` order. To cover them all:

    ```python
    report = await averify(saver)
    problems = [*report.problems]
    while report.more:
        report = await averify(saver, after_thread=report.last_thread_id)
        problems += report.problems
    ```

    Args:
        saver: Checkpointer whose database to check.
        thread_ids: Check exactly these threads; `max_threads` does not apply. One that has
            no rows has no problems.
        after_thread: Start after this thread: the last call's `last_thread_id`.
        max_threads: Most threads to check in this call.

    Raises:
        TypeError: `thread_ids` is a single string.
        ValueError: `max_threads` is below 1, or `after_thread` is given with `thread_ids`.
        MigrationError: there are no checkpoint tables, or a newer version made them.
    """
    named = (
        None if thread_ids is None else distinct(thread_ids, "thread_ids", "thread IDs")
    )
    if after_thread is not None and named is not None:
        msg = "after_thread cannot be combined with thread_ids"
        raise ValueError(msg)
    at_least_one("max_threads", max_threads)
    saver._check_open()  # pyright: ignore[reportPrivateUsage]
    # 1. The schema, and the threads. Not saver._connection: it refuses a database our
    #    setup() has not run on.
    async with saver.pool.connection() as conn:
        _connection.require_autocommit(conn)
        await _migrations.check_calibrate_schema(conn)
        more = False
        if named is not None:
            picked = named
        else:
            patches = await _patches_source(conn)
            # one extra tells whether more wait
            found = await _next_threads(
                conn,
                _ext_sql.VERIFY_THREADS_SQL.replace("{patches}", patches),
                after_thread,
                _core_sql.one_more(max_threads),
            )
            picked, more = found[:max_threads], len(found) > max_threads
    # 2. Each thread in its own transaction, on a connection given back between two.
    values = writes = 0
    problems: list[VerifyProblem] = []
    for thread_id in picked:
        async with saver.pool.connection() as conn, conn.transaction():
            await conn.execute(_ext_sql.VERIFY_SNAPSHOT_SQL)
            # asked again in each snapshot: setup() may make the table during the call
            patches = await _patches_source(conn)
            values_table = _Table(
                _ext_sql.VERIFY_BLOB_KEYS_SQL.replace("{patches}", patches),
                _ext_sql.STREAM_BLOBS_SQL,
                ("checkpoint_ns", "channel", "version"),
                _check_values,
            )
            checked, bad = await _check_table(conn, values_table, thread_id)
            values += checked
            problems += bad
            checked, bad = await _check_table(conn, _WRITES, thread_id)
            writes += checked
            problems += bad
    return VerifyReport(
        threads=len(picked),
        values=values,
        writes=writes,
        problems=tuple(problems),
        more=more,
        last_thread_id=picked[-1] if picked and named is None else None,
    )


def verify(
    saver: OpenPostgresCheckpointer,
    *,
    thread_ids: Sequence[str] | None = None,
    after_thread: str | None = None,
    max_threads: int = 100,
) -> VerifyReport:
    """[`averify`][open_postgres_checkpointer.ext.averify] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        averify(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            thread_ids=thread_ids,
            after_thread=after_thread,
            max_threads=max_threads,
        )
    )
