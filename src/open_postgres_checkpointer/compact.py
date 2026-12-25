"""``compact``: compress existing upstream history in place (ADR-0050).

Adopting an existing ``langgraph-checkpoint-postgres`` database leaves historical rows in
``checkpoint_blobs`` and ``checkpoint_writes`` in upstream's plain format. ``compact``
rewrites those plain, non-internal rows per thread as compressed full copies
(``opc:zstd:*``) with the same ``_patch.encode`` a live write uses, in bounded, resumable,
per-thread-locked batches. It never writes a patch: a patch needs a base that no running
saver can still hold an older copy of, and only the saver's own write path knows that.

Every invariant of the base saver holds throughout:

- refuses immediately (and re-checks inside every write transaction) when
  ``opc_patching_off`` is set;
- skips locked threads without waiting (``FOR UPDATE SKIP LOCKED`` on ``opc_thread_head``);
- never touches internal ``__*`` channels or already-``opc:`` rows;
- leaves ``opc_blob_patch``, the head row's ``seq`` and its claim untouched, so a running
  saver's patches, fence and cache stay valid;
- every rewritten row is reversible by ``rehydrate``.

On the command line:

```bash
opc compact [--dry-run] [--batch-bytes N] [--max-threads N] [--after-thread ID]
            [--thread-id ID ...] [--min-compress-bytes N] [--json] [CONNINFO]
# or: python -m open_postgres_checkpointer.compact [OPTIONS] [CONNINFO]
```
"""

from __future__ import annotations

import asyncio
import json
import logging
import shlex
import sys
from dataclasses import asdict, dataclass, field, replace
from typing import TYPE_CHECKING, Any, Final, Literal, LiteralString, NamedTuple, cast

import psycopg
from psycopg import AsyncConnection
from psycopg.errors import LockNotAvailable
from psycopg.rows import dict_row, tuple_row

from open_postgres_checkpointer import _connection, _console, _patch, _sql
from open_postgres_checkpointer._errors import CONFLICTS, CheckpointerError, timed_out
from open_postgres_checkpointer._migrations import check_head

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from psycopg.rows import DictRow

_log = logging.getLogger(__name__)

DEFAULT_BATCH_BYTES: Final = 64 * 1024 * 1024
"""Default bound on payload bytes fetched and encoded per batch (64 MiB)."""
#: Metadata rows fetched per keyset scan page inside a thread.
_SCAN_ROWS: Final = 500
#: Candidate threads fetched per keyset page when ``max_threads`` is None.
_THREAD_PAGE_SIZE: Final = 500
#: Short lock wait when seeding an upstream-only thread's head row so a concurrent insert
#: never stalls compaction.
_SEED_LOCK_TIMEOUT: Final = "50ms"

_PATCHING_OFF_MSG: Final = (
    "Cannot compact: opc_patching_off is set (this database has been or is being "
    + "rehydrated; patching cannot be re-enabled)."
)


def _format_bytes(n: int) -> str:
    """Compact human-readable byte formatting."""
    if n < 1024:
        return f"{n} B"
    value = float(n)
    for unit in ("KiB", "MiB"):
        value /= 1024.0
        if value < 1024.0:
            return f"{value:.2f} {unit}" if value < 10.0 else f"{value:.1f} {unit}"
    value /= 1024.0
    return f"{value:.2f} GiB" if value < 10.0 else f"{value:.1f} GiB"


@dataclass(frozen=True, slots=True)
class CompactReport:
    """Summary of one ``compact`` run.

    ``bytes_before`` and ``bytes_after`` count stored payload bytes (``octet_length(blob)``)
    of the inspected plain, non-internal blobs and pending writes before and after encoding
    (excluding PostgreSQL heap, index and TOAST overhead).
    """

    threads_scanned: int = 0
    """Candidate or requested threads examined in this run."""
    threads_compacted: int = 0
    """Threads with at least one blob or pending write rewritten (or to rewrite on dry run)."""
    threads_skipped_locked: int = 0
    """Threads skipped without waiting because another transaction held their head lock."""
    threads_failed: int = 0
    """Threads left with rows to compact because a batch deadlocked with another transaction or
    ran into the server's ``statement_timeout`` or ``lock_timeout``; each is also logged. One
    whose earlier batches committed counts in ``threads_compacted`` too. A run without
    ``after_thread`` tries them again."""
    blobs_compressed: int = 0
    """Plain blobs rewritten as ``opc:zstd:*`` compressed full copies."""
    blobs_unchanged: int = 0
    """Plain non-internal blobs left unchanged (below threshold or incompressible)."""
    writes_compressed: int = 0
    """Plain non-internal pending writes rewritten as ``opc:zstd:*``."""
    writes_unchanged: int = 0
    """Plain non-internal pending writes left unchanged (below threshold or incompressible)."""
    bytes_before: int = 0
    """Total payload bytes of inspected plain blobs and writes before compaction."""
    bytes_after: int = 0
    """Total payload bytes of inspected plain blobs and writes after compaction."""
    has_more: bool = False
    """Whether additional candidate threads remain beyond ``max_threads``."""
    last_thread_id: str | None = None
    """Last thread ID processed in this run; pass as ``after_thread`` to resume. A thread
    found locked after some of its batches committed is counted as compacted and passed;
    a run without ``after_thread`` finishes it."""
    dry_run: bool = False
    """Whether this run executed read-only without modifying the database."""

    @property
    def bytes_saved(self) -> int:
        """Net payload bytes saved (``bytes_before - bytes_after``)."""
        return self.bytes_before - self.bytes_after

    def to_dict(self) -> dict[str, Any]:
        """Serialize the compaction report to a JSON-friendly dictionary."""
        return {**asdict(self), "bytes_saved": self.bytes_saved}

    def format_text(self) -> str:
        """Render a human-readable compaction summary for terminal display."""
        mode = "dry run (read-only, no changes written)" if self.dry_run else "applied"
        if self.bytes_before > 0:
            pct = (self.bytes_saved / self.bytes_before) * 100.0
            ratio = (
                f"{self.bytes_before / self.bytes_after:.2f}x smaller"
                if self.bytes_after > 0
                else "n/a"
            )
            savings = f"saved {_format_bytes(self.bytes_saved)} ({pct:.1f}%, {ratio})"
        else:
            savings = "saved 0 B"
        lines = [
            "Open Postgres Checkpointer — Compaction Report",
            "=" * 46,
            f"Mode:     {mode}",
            f"Threads:  scanned={self.threads_scanned}, "
            + f"compacted={self.threads_compacted}, "
            + f"skipped_locked={self.threads_skipped_locked}, "
            + f"failed={self.threads_failed}",
            f"Blobs:    compressed={self.blobs_compressed}, "
            + f"unchanged={self.blobs_unchanged}",
            f"Writes:   compressed={self.writes_compressed}, "
            + f"unchanged={self.writes_unchanged}",
            f"Payload:  {_format_bytes(self.bytes_before)} -> "
            + f"{_format_bytes(self.bytes_after)} ({savings})",
        ]
        if self.has_more:
            if self.last_thread_id is not None:
                lines.append(
                    f"More threads remain (has_more=true); pass --after-thread={shlex.quote(self.last_thread_id)} to continue."
                )
            else:
                lines.append(
                    "More threads remain (has_more=true); raise --max-threads or pass the remaining thread IDs to continue."
                )
        if not self.dry_run and (self.blobs_compressed or self.writes_compressed):
            lines.append(
                "Note: run VACUUM (or pg_repack) on checkpoint_blobs and "
                + "checkpoint_writes to reclaim freed heap/TOAST space."
            )
        return "\n".join(lines)


@dataclass(slots=True)
class _Counts:
    """Mutable report accumulators committed only after each batch succeeds."""

    threads_scanned: int = 0
    threads_compacted: int = 0
    threads_skipped_locked: int = 0
    threads_failed: int = 0
    blobs_compressed: int = 0
    blobs_unchanged: int = 0
    writes_compressed: int = 0
    writes_unchanged: int = 0
    bytes_before: int = 0
    bytes_after: int = 0

    def add(self, blobs: _Tally, writes: _Tally) -> None:
        """Add one committed batch."""
        self.blobs_compressed += blobs.compressed
        self.blobs_unchanged += blobs.unchanged
        self.writes_compressed += writes.compressed
        self.writes_unchanged += writes.unchanged
        self.bytes_before += blobs.bytes_before + writes.bytes_before
        self.bytes_after += blobs.bytes_after + writes.bytes_after

    def to_report(
        self, *, has_more: bool, last_thread_id: str | None, dry_run: bool
    ) -> CompactReport:
        return CompactReport(
            **asdict(self),
            has_more=has_more,
            last_thread_id=last_thread_id,
            dry_run=dry_run,
        )


@dataclass(frozen=True, slots=True)
class _Table:
    """One table ``compact`` rewrites: its key after ``thread_id`` and its statements.

    The statements name their key arrays and keyset cursor after ``key``'s columns
    (``%(channel)s``, ``%(after_channel)s``), so one code path serves both tables."""

    key: tuple[str, ...]
    scan_sql: LiteralString
    after_sql: LiteralString
    fetch_sql: LiteralString
    update_sql: LiteralString


_BLOBS: Final = _Table(
    ("checkpoint_ns", "channel", "version"),
    _sql.COMPACT_SCAN_BLOBS_SQL,
    _sql.COMPACT_BLOBS_AFTER,
    _sql.COMPACT_FETCH_BLOBS_SQL,
    _sql.COMPACT_UPDATE_BLOBS_SQL,
)
_WRITES: Final = _Table(
    ("checkpoint_ns", "checkpoint_id", "task_id", "idx"),
    _sql.COMPACT_SCAN_WRITES_SQL,
    _sql.COMPACT_WRITES_AFTER,
    _sql.COMPACT_FETCH_WRITES_SQL,
    _sql.COMPACT_UPDATE_WRITES_SQL,
)


class _Update(NamedTuple):
    key: tuple[Any, ...]
    old_type: str
    new_type: str
    new_blob: bytes
    old_len: int


@dataclass(slots=True)
class _Tally:
    """One batch of one table: rows compressed and left alone, payload bytes before and after."""

    compressed: int = 0
    unchanged: int = 0
    bytes_before: int = 0
    bytes_after: int = 0

    def keep(self, n: int, stored: int) -> None:
        self.unchanged += n
        self.bytes_before += stored
        self.bytes_after += stored


@dataclass(slots=True)
class _Scan:
    """Keyset-scan state of one table within one thread, carried across batches.

    ``meta`` is the unconsumed rest of the last page; a row in it that changes or goes
    before its batch is skipped by ``_encode_batch`` or the update's ``type`` guard."""

    after: tuple[Any, ...] | None = None
    meta: list[DictRow] = field(default_factory=list)
    exhausted: bool = False

    @property
    def done(self) -> bool:
        return self.exhausted and not self.meta


_LockStatus = Literal["locked", "seeded", "busy", "missing"]


async def _check_patching_off(conn: AsyncConnection[Any]) -> None:
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(_sql.COMPACT_PATCHING_OFF_SQL)
        row = await cur.fetchone()
    if row is not None and bool(row[0]):
        raise CheckpointerError(_PATCHING_OFF_MSG)


async def _try_lock_existing(
    cur: psycopg.AsyncCursor[tuple[Any, ...]], params: Mapping[str, Any]
) -> Literal["locked", "busy", "missing"]:
    await cur.execute(_sql.COMPACT_LOCK_HEAD_SQL, params)
    if await cur.fetchone() is not None:
        return "locked"
    await cur.execute(_sql.COMPACT_HEAD_EXISTS_SQL, params)
    exists_row = await cur.fetchone()
    if exists_row is not None and bool(exists_row[0]):
        return "busy"
    return "missing"


async def _lock_thread(conn: AsyncConnection[Any], thread_id: str) -> _LockStatus:
    """Inside an open transaction, check ``opc_patching_off`` and acquire ``FOR UPDATE``
    on ``thread_id``'s head row without blocking busy threads.

    For an upstream-only thread created after ``setup()`` with no head row yet, seeds
    ``(thread_id, max_root_checkpoint_id, seq=0)`` matching migration 6.
    """
    await _check_patching_off(conn)
    params = {"thread_id": thread_id}
    async with conn.cursor(row_factory=tuple_row) as cur:
        status = await _try_lock_existing(cur, params)
        if status != "missing":
            return status
        # No head row yet: seed one only if the thread still holds rows, with a short
        # lock timeout so a concurrent insert of the exact same thread_id never stalls us.
        await cur.execute("SELECT current_setting('lock_timeout')")
        prev_row = await cur.fetchone()
        prev_timeout = "0" if prev_row is None else str(prev_row[0])
        try:
            async with conn.transaction():
                await cur.execute(
                    "SELECT set_config('lock_timeout', %s, true)",
                    (_SEED_LOCK_TIMEOUT,),
                )
                await cur.execute(_sql.COMPACT_SEED_HEAD_SQL, params)
                inserted = await cur.fetchone() is not None
        except LockNotAvailable:
            return "busy"
        finally:
            await cur.execute(
                "SELECT set_config('lock_timeout', %s, true)", (prev_timeout,)
            )
        if inserted:
            return "seeded"
        # Either the thread has no rows left, or a racing transaction inserted the head row.
        return await _try_lock_existing(cur, params)


def _key(table: _Table, row: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(row[c] for c in table.key)


def _key_arrays(table: _Table, keys: Sequence[tuple[Any, ...]]) -> dict[str, list[Any]]:
    return {c: [k[i] for k in keys] for i, c in enumerate(table.key)}


async def _scan_meta(
    conn: AsyncConnection[Any],
    table: _Table,
    thread_id: str,
    after: tuple[Any, ...] | None,
) -> list[DictRow]:
    """The next page of the thread's plain, non-internal rows: keys, types and lengths."""
    params: dict[str, Any] = {"thread_id": thread_id, "limit": _SCAN_ROWS}
    if after is not None:
        params.update({f"after_{c}": v for c, v in zip(table.key, after, strict=True)})
    query = table.scan_sql.format(after="TRUE" if after is None else table.after_sql)
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall()


def _take_batch(
    table: _Table,
    meta_rows: list[DictRow],
    *,
    budget: int,
    config: _patch.PatchConfig,
    tally: _Tally,
) -> tuple[list[DictRow], tuple[Any, ...] | None]:
    """Consume a memory-bounded prefix of ``meta_rows``: the rows to fetch and encode,
    and the keyset cursor after it. Rows under ``min_compress_bytes`` are tallied as
    unchanged without fetching them."""
    taken: list[DictRow] = []
    held_bytes = 0
    consumed = 0
    last_key: tuple[Any, ...] | None = None
    for r in meta_rows:
        stored_len = int(r["stored_len"])
        if stored_len >= config.min_compress_bytes:
            if taken and held_bytes + stored_len > budget:
                break
            taken.append(r)
            held_bytes += stored_len
        else:
            tally.keep(1, stored_len)
        consumed += 1
        last_key = _key(table, r)
    del meta_rows[:consumed]
    return taken, last_key


async def _fetch_rows(
    conn: AsyncConnection[Any],
    table: _Table,
    thread_id: str,
    keys: Sequence[tuple[Any, ...]],
) -> dict[tuple[Any, ...], tuple[str, bytes]]:
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(
            table.fetch_sql, {"thread_id": thread_id, **_key_arrays(table, keys)}
        )
        rows = await cur.fetchall()
    return {
        _key(table, r): (str(r["type"]), bytes(r["blob"]))
        for r in rows
        if r["blob"] is not None
    }


def _encode_batch(
    table: _Table,
    rows: Sequence[DictRow],
    fetched: Mapping[tuple[Any, ...], tuple[str, bytes]],
    *,
    config: _patch.PatchConfig,
    tally: _Tally,
) -> list[_Update]:
    """Compress one bounded batch off the event loop: each row becomes a compressed full
    copy when that is smaller, as a live write would; never a patch."""
    updates: list[_Update] = []
    for r in rows:
        key = _key(table, r)
        entry = fetched.get(key)
        if entry is None:
            continue  # deleted since the scan
        typ, raw = entry
        if typ == "empty" or typ.startswith(_patch.OUR_PREFIX):
            continue  # rewritten since the scan
        enc = _patch.encode(typ, raw, None, version="", config=config)
        if enc.typ.startswith(_patch.FULL_PREFIX):
            updates.append(_Update(key, typ, enc.typ, enc.blob, len(raw)))
        else:
            tally.keep(1, len(raw))
    return updates


async def _apply_updates(
    conn: AsyncConnection[Any],
    table: _Table,
    thread_id: str,
    updates: Sequence[_Update],
    tally: _Tally,
) -> None:
    """Write one batch; refuse with ``CheckpointerError`` if ``opc_patching_off`` is set.
    A row whose type changed since it was read is left alone and not counted."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            table.update_sql,
            {
                "thread_id": thread_id,
                **_key_arrays(table, [u.key for u in updates]),
                "old_types": [u.old_type for u in updates],
                "new_types": [u.new_type for u in updates],
                "new_blobs": [u.new_blob for u in updates],
                "old_lens": [u.old_len for u in updates],
            },
        )
        refused, compressed, b_before, b_after = cast(
            "tuple[bool, int, int, int]", await cur.fetchone()
        )
    if refused:
        raise CheckpointerError(_PATCHING_OFF_MSG)
    tally.compressed += int(compressed)
    tally.bytes_before += int(b_before)
    tally.bytes_after += int(b_after)


async def _compact_step(
    conn: AsyncConnection[Any],
    table: _Table,
    thread_id: str,
    scan: _Scan,
    *,
    budget: int,
    config: _patch.PatchConfig,
    dry_run: bool,
) -> tuple[_Tally, int]:
    """Process one memory-bounded batch of one table; return its tally and the payload
    bytes it fetched."""
    tally = _Tally()
    if not scan.meta and not scan.exhausted:
        scan.meta = await _scan_meta(conn, table, thread_id, scan.after)
        scan.exhausted = len(scan.meta) < _SCAN_ROWS
    if not scan.meta:
        return tally, 0

    rows, next_key = _take_batch(
        table, scan.meta, budget=budget, config=config, tally=tally
    )
    if next_key is not None:
        scan.after = next_key
    used = 0
    if rows:
        fetched = await _fetch_rows(
            conn, table, thread_id, [_key(table, r) for r in rows]
        )
        updates = await asyncio.to_thread(
            _encode_batch, table, rows, fetched, config=config, tally=tally
        )
        del fetched
        if updates:
            if dry_run:
                tally.compressed += len(updates)
                tally.bytes_before += sum(u.old_len for u in updates)
                tally.bytes_after += sum(len(u.new_blob) for u in updates)
            else:
                await _apply_updates(conn, table, thread_id, updates, tally)
        used = sum(int(r["stored_len"]) for r in rows)
    return tally, used


async def _compact_thread(
    conn: AsyncConnection[Any],
    thread_id: str,
    *,
    config: _patch.PatchConfig,
    batch_bytes: int,
    dry_run: bool,
    counts: _Counts,
) -> None:
    """Compact one thread's plain blobs, then its plain pending writes, in memory-bounded
    batches, one transaction per batch under the thread's head-row lock. A conflict or a
    timeout ends the thread and not the run."""
    counts.threads_scanned += 1
    thread_modified = False
    blobs = _Scan()
    writes = _Scan()

    try:
        while not (blobs.done and writes.done):
            blob_tally, write_tally = _Tally(), _Tally()
            async with conn.transaction() as tx:
                lock_status: _LockStatus = "locked"
                if dry_run:
                    await conn.execute("SET TRANSACTION READ ONLY")
                else:
                    lock_status = await _lock_thread(conn, thread_id)
                    if lock_status == "busy":
                        if not thread_modified:
                            counts.threads_skipped_locked += 1
                        return
                    if lock_status == "missing":
                        return

                await conn.execute(_sql.COMPACT_KEY_ORDER_SQL)
                remaining = batch_bytes
                if not blobs.done:
                    blob_tally, used = await _compact_step(
                        conn,
                        _BLOBS,
                        thread_id,
                        blobs,
                        budget=remaining,
                        config=config,
                        dry_run=dry_run,
                    )
                    remaining -= used

                # If blobs are finished and budget remains, compact writes in the
                # same transaction (keeps normal threads to 1 transaction total).
                if blobs.done and not writes.done and remaining > 0:
                    write_tally, _ = await _compact_step(
                        conn,
                        _WRITES,
                        thread_id,
                        writes,
                        budget=remaining,
                        config=config,
                        dry_run=dry_run,
                    )

                modified = bool(blob_tally.compressed or write_tally.compressed)
                # Avoid persisting a newly seeded head row if this batch changed nothing.
                if lock_status == "seeded" and not modified:
                    tx.force_rollback = True

            counts.add(blob_tally, write_tally)
            thread_modified = thread_modified or modified
    except psycopg.Error as e:
        if not (isinstance(e, CONFLICTS) or timed_out(e)):
            raise
        counts.threads_failed += 1
        _log.warning("thread %r was not fully compacted: %s", thread_id, e)
    finally:
        if thread_modified:
            counts.threads_compacted += 1


async def _fetch_candidate_threads(
    conn: AsyncConnection[Any],
    *,
    min_compress_bytes: int,
    after_thread: str | None,
    limit: int,
) -> list[str]:
    after_sql = "TRUE" if after_thread is None else _sql.COMPACT_CANDIDATE_THREADS_AFTER
    params: dict[str, Any] = {
        "min_compress_bytes": min_compress_bytes,
        "limit": limit,
    }
    if after_thread is not None:
        params["after_thread"] = after_thread
    async with conn.transaction(), conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(_sql.COMPACT_KEY_ORDER_SQL)
        await cur.execute(
            _sql.COMPACT_CANDIDATE_THREADS_SQL.format(after=after_sql), params
        )
        return [str(r[0]) for r in await cur.fetchall()]


async def compact(
    conn_string: str = "",
    *,
    patch_config: _patch.PatchConfig | None = None,
    batch_bytes: int = DEFAULT_BATCH_BYTES,
    max_threads: int | None = None,
    after_thread: str | None = None,
    thread_ids: Sequence[str] | None = None,
    dry_run: bool = False,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> CompactReport:
    """Compress existing upstream history in place on ``conn_string``.

    Resumable and idempotent: already-``opc:`` rows and internal ``__*`` channels are left
    untouched, busy threads are skipped without waiting, and every rewritten row stays 100%
    reversible via ``rehydrate``. A thread whose batch deadlocks or runs into the server's
    ``statement_timeout`` or ``lock_timeout`` is counted in ``threads_failed`` and logged, and
    the call goes on; ``pg_cancel_backend`` ends it.

    Args:
        conn_string: libpq connection string or URI (default ``""``, using ``PG*``
            environment variables or ``.pgpass``).
        patch_config: Compression threshold (a
            [`PatchConfig`][open_postgres_checkpointer.PatchConfig]; defaults to
            ``DEFAULT_PATCH_CONFIG``).
        batch_bytes: Maximum payload bytes fetched and encoded per batch (default 64 MiB).
            More than 512 MiB counts as 512 MiB: Postgres refuses a statement of 1 GiB.
        max_threads: Optional cap on candidate threads scanned in this call; when more
            candidate threads exist, ``report.has_more`` is ``True``. ``None`` (default)
            pages through all candidate threads.
        after_thread: Optional exclusive keyset cursor (pass the prior call's
            ``report.last_thread_id``) so bounded ``max_threads`` loops advance past
            locked or incompressible threads instead of re-scanning them. Cannot be
            combined with ``thread_ids``.
        thread_ids: Optional explicit sequence of thread IDs to compact instead of scanning
            all candidate threads.
        dry_run: When ``True``, compute the exact encoding decisions and report expected
            savings inside ``SET TRANSACTION READ ONLY`` without locking or modifying rows.
            It also reports them where ``opc_patching_off`` is set and a real run is refused.
        conn_kwargs: Extra keyword arguments passed to ``psycopg.AsyncConnection.connect``
            (for example ``{"prepare_threshold": None}`` behind an older PgBouncer).
            ``autocommit=False`` is refused with ``PoolConfigError``.

    Returns:
        A [`CompactReport`][open_postgres_checkpointer.compact.CompactReport] summarizing
        threads, blobs, pending writes, payload bytes, and resume cursor.

    Raises:
        TypeError: ``thread_ids`` is a single string instead of a sequence.
        ValueError: ``batch_bytes`` or ``max_threads`` is less than 1, or ``after_thread``
            is combined with ``thread_ids``.
        PoolConfigError: ``conn_kwargs`` sets ``autocommit=False``.
        MigrationError: ``setup()`` has not brought the schema to this saver's heads.
        CheckpointerError: ``opc_patching_off`` is set (database has been or is being
            rehydrated).
    """
    if isinstance(thread_ids, str):
        msg = "thread_ids must be a sequence of thread IDs, not a str"
        raise TypeError(msg)
    if after_thread is not None and thread_ids is not None:
        msg = "after_thread cannot be combined with thread_ids"
        raise ValueError(msg)
    if type(batch_bytes) is not int or batch_bytes < 1:
        msg = f"batch_bytes must be at least 1; got {batch_bytes!r}"
        raise ValueError(msg)
    if max_threads is not None and (type(max_threads) is not int or max_threads < 1):
        msg = f"max_threads must be at least 1; got {max_threads!r}"
        raise ValueError(msg)

    budget = min(batch_bytes, _sql.MAX_BATCH_BYTES)
    cfg = _patch.DEFAULT_PATCH_CONFIG if patch_config is None else patch_config
    merged_conn_kwargs = _connection.merge_conn_kwargs(conn_string, conn_kwargs or {})
    counts = _Counts()
    has_more = False
    last_thread_id: str | None = None

    async with await AsyncConnection.connect(conn_string, **merged_conn_kwargs) as conn:
        await check_head(conn)
        if not dry_run:
            await _check_patching_off(conn)

        async def run_threads(tids: Sequence[str]) -> str | None:
            for tid in tids:
                await _compact_thread(
                    conn,
                    tid,
                    config=cfg,
                    batch_bytes=budget,
                    dry_run=dry_run,
                    counts=counts,
                )
            return tids[-1] if tids else last_thread_id

        if thread_ids is not None:
            # last_thread_id stays None: after_thread resumes a candidate scan only.
            unique_ids = list(dict.fromkeys(str(t) for t in thread_ids))
            if max_threads is not None:
                has_more = len(unique_ids) > max_threads
                unique_ids = unique_ids[:max_threads]
            await run_threads(unique_ids)
        elif max_threads is not None:
            candidates = await _fetch_candidate_threads(
                conn,
                min_compress_bytes=cfg.min_compress_bytes,
                after_thread=after_thread,
                limit=_sql.one_more(max_threads),
            )
            has_more = len(candidates) > max_threads
            last_thread_id = await run_threads(candidates[:max_threads])
        else:
            cursor: str | None = after_thread
            while True:
                page = await _fetch_candidate_threads(
                    conn,
                    min_compress_bytes=cfg.min_compress_bytes,
                    after_thread=cursor,
                    limit=_THREAD_PAGE_SIZE,
                )
                if not page:
                    break
                last_thread_id = await run_threads(page)
                if len(page) < _THREAD_PAGE_SIZE:
                    break
                cursor = page[-1]

    return counts.to_report(
        has_more=has_more, last_thread_id=last_thread_id, dry_run=dry_run
    )


def compact_sync(
    conn_string: str = "",
    *,
    patch_config: _patch.PatchConfig | None = None,
    batch_bytes: int = DEFAULT_BATCH_BYTES,
    max_threads: int | None = None,
    after_thread: str | None = None,
    thread_ids: Sequence[str] | None = None,
    dry_run: bool = False,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> CompactReport:
    """Synchronous wrapper for [`compact`][open_postgres_checkpointer.compact.compact].

    Runs [`compact`][open_postgres_checkpointer.compact.compact] on a fresh event loop
    built with the selector loop factory psycopg requires on Windows. Call from synchronous
    code with no running event loop; inside an async context, await ``compact`` directly.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        msg = (
            "compact_sync() cannot be called from a running event loop; "
            + "await compact() instead"
        )
        raise RuntimeError(msg)
    with asyncio.Runner(loop_factory=_connection.new_event_loop) as runner:
        return runner.run(
            compact(
                conn_string,
                patch_config=patch_config,
                batch_bytes=batch_bytes,
                max_threads=max_threads,
                after_thread=after_thread,
                thread_ids=thread_ids,
                dry_run=dry_run,
                conn_kwargs=conn_kwargs,
            )
        )


@_console.quiet_on_closed_pipe()
def main(argv: Sequence[str] | None = None) -> None:
    """The command line: ``opc-compact`` or ``python -m open_postgres_checkpointer.compact``."""
    prog = (
        "python -m open_postgres_checkpointer.compact"
        if sys.argv[0].endswith("compact.py")
        else None
    )
    parser = _console.ArgumentParser(
        prog=prog,
        description=(
            "Compress existing upstream checkpoint_blobs and checkpoint_writes "
            + "history in place."
        ),
    )
    parser.add_argument(
        "conninfo",
        nargs="?",
        default="",
        help=(
            "a libpq connection string or URI; omit to use PG* environment variables "
            + "or .pgpass (avoids putting credentials in process arguments)"
        ),
    )
    _console.add_prepare_threshold(parser)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="compute compaction plan in a read-only transaction; change nothing",
    )
    parser.add_argument(
        "--batch-bytes",
        type=int,
        default=DEFAULT_BATCH_BYTES,
        help="maximum payload bytes fetched per batch (default: %(default)s, "
        + f"{_format_bytes(DEFAULT_BATCH_BYTES)}; at most "
        + f"{_format_bytes(_sql.MAX_BATCH_BYTES)})",
    )
    parser.add_argument(
        "--max-threads",
        type=int,
        default=None,
        help="maximum candidate threads to scan in this run (default: all)",
    )
    parser.add_argument(
        "--after-thread",
        default=None,
        metavar="ID",
        help="resume candidate scan strictly after this thread_id (pass prior last_thread_id)",
    )
    parser.add_argument(
        "--thread-id",
        action="append",
        dest="thread_ids",
        help="compact specific thread ID(s) instead of scanning all threads (repeatable)",
    )
    parser.add_argument(
        "--min-compress-bytes",
        type=int,
        default=None,
        help="compress only rows at least this long (default: "
        + f"{_patch.DEFAULT_PATCH_CONFIG.min_compress_bytes})",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="emit the compaction report as JSON",
    )
    args = parser.parse_args(argv)
    conn_kwargs = _console.conn_kwargs_from_args(args, parser)
    if args.batch_bytes < 1:
        parser.error("--batch-bytes must be at least 1")
    if args.max_threads is not None and args.max_threads < 1:
        parser.error("--max-threads must be at least 1")
    if args.after_thread is not None and args.thread_ids is not None:
        parser.error("--after-thread cannot be combined with --thread-id")

    patch_config: _patch.PatchConfig | None = None
    if args.min_compress_bytes is not None:
        # compact never patches, so min_patch_bytes only has to stay valid beside it.
        default = _patch.DEFAULT_PATCH_CONFIG
        try:
            patch_config = replace(
                default,
                min_compress_bytes=args.min_compress_bytes,
                min_patch_bytes=max(args.min_compress_bytes, default.min_patch_bytes),
            )
        except ValueError as e:
            parser.error(str(e))

    _console.escape_stdout()
    try:
        _console.check_conninfo(args.conninfo)
        with _console.warnings_on_stderr("compact", __name__):
            report = compact_sync(
                args.conninfo,
                patch_config=patch_config,
                batch_bytes=args.batch_bytes,
                max_threads=args.max_threads,
                after_thread=args.after_thread,
                thread_ids=args.thread_ids,
                dry_run=args.dry_run,
                conn_kwargs=conn_kwargs,
            )
    except (CheckpointerError, psycopg.Error, ValueError) as e:
        sys.stderr.write(f"compact: {e}\n")
        sys.exit(1)
    except KeyboardInterrupt:
        sys.stderr.write(
            "compact: interrupted; every committed batch stays readable, "
            + "and running compact again continues where it stopped\n"
        )
        sys.exit(130)

    if args.as_json:
        sys.stdout.write(json.dumps(report.to_dict(), indent=2) + "\n")
    else:
        sys.stdout.write(report.format_text() + "\n")


if __name__ == "__main__":
    main()
