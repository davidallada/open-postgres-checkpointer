"""``rehydrate``: roll a database back to rows upstream's saver reads.

Every patch, every full copy and every pending write this saver compressed is rewritten in
place as the serde's own bytes under the serde's own type, which is the row upstream would
have written, and each patch's side row is deleted with it. The steps:

1. Turn patching off (a row in ``opc_patching_off``). From then on every put writes only
   upstream's rows; a running saver sees the switch on its next put. While a thread holds a
   ``TranscriptChannel``, whose messages it cannot rewrite, it raises here and sets no switch.
2. Wait until every transaction in this database that started before the switch has
   ended: those are the only puts that can still write a row of ours. A session left idle in
   a transaction holds rehydrate here until it ends; a warning names the sessions it waits for.
3. Rewrite patches, then full copies, then compressed pending writes, in batches bounded by
   the bytes a batch holds in memory.
   Each batch is one statement, so an interrupted run leaves every row readable and a rerun
   continues where it stopped.
4. Check that no row of ours is left. Our tables stay: the side table empty, the
   ledger, the switch's row, which nothing removes, and the thread head rows, which
   upstream never reads. So does the listing index
   ``opc_checkpoints_root_latest`` on upstream's ``checkpoints``, which upstream's saver
   never uses but maintains on each root put until it is dropped by hand.

A dry run does none of that: it reports how many rows would be rewritten and how many bytes
they take now and as plain rows, read from each zstd frame's header (a rewrite can need
several times the disk the patches took). On the command line:

```bash
opc-rehydrate [--dry-run] [--batch-bytes N] [CONNINFO]
# or: python -m open_postgres_checkpointer.rehydrate [--dry-run] [--batch-bytes N] [CONNINFO]
```

The switch stays on afterwards: patches cannot be turned back on for a rehydrated database.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Literal, LiteralString, NamedTuple, cast

import psycopg
from psycopg import AsyncConnection
from psycopg.rows import dict_row, tuple_row

from open_postgres_checkpointer import _connection, _console, _patch, _sql
from open_postgres_checkpointer._errors import CheckpointerError
from open_postgres_checkpointer._migrations import check_head

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from psycopg.rows import DictRow

DEFAULT_BATCH_BYTES: Final = 64 * 1024 * 1024
"""Default bound on the bytes one batch holds decoded: the rewritten values and the bases
their patches need."""
#: Rows read per scan of frame headers; a batch takes the prefix that fits its bytes.
_SCAN_ROWS: Final = 500
_POLL_S: Final = 0.1
#: Seconds between log lines naming the sessions the wait for older transactions is on.
_WARN_EVERY_S: Final = 10.0

_log = logging.getLogger(__name__)


@dataclass(slots=True)
class RehydrateReport:
    """What one run of ``rehydrate`` found: the rows of ours, by kind, and their bytes.

    A row is counted when the scan finds it. A row deleted before its batch is rewritten
    stays counted but is skipped. A dry run fills every field but ``batches``.
    """

    patches: int = 0
    """Patches found."""
    full_copies: int = 0
    """Full copies this saver compressed, found."""
    writes: int = 0
    """Pending writes this saver compressed, found."""
    stored_bytes: int = 0
    """Bytes those rows' stored values take as ours."""
    rewritten_bytes: int = 0
    """Bytes the same rows take as upstream's plain rows, from each zstd frame header: the
    figure to check against free disk."""
    batches: int = 0
    """Batches rewritten, one statement each; 0 for a dry run. A batch whose rows were all
    deleted meanwhile is counted too, though it sends no statement."""


def _key(r: DictRow) -> _patch.Key:
    """A stored value's key, from a row that has its four key columns."""
    return (r["thread_id"], r["checkpoint_ns"], r["channel"], r["version"])


def _columns(keys: Sequence[tuple[Any, ...]]) -> list[list[Any]]:
    """``keys`` as one list per key column: the rehydrate statements' unnest takes the
    keys that way, not as one array of keys."""
    return [list(column) for column in zip(*keys, strict=True)]


def _write_key(r: DictRow) -> tuple[str, str, str, str, int]:
    """A pending write's key, from a row that has its five key columns."""
    return (
        r["thread_id"],
        r["checkpoint_ns"],
        r["checkpoint_id"],
        r["task_id"],
        r["idx"],
    )


async def _scan(
    conn: AsyncConnection[Any],
    query: LiteralString,
    after_sql: LiteralString,
    last_key: tuple[Any, ...] | None,
) -> list[DictRow]:
    """The next ``_SCAN_ROWS`` rows of ``query``, in key order, after ``last_key``.

    ``after_sql`` fills the query's ``{after}`` slot: it keeps only keys greater than
    ``last_key``. With ``last_key`` None, the scan starts at the first row.
    """
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(
            query.format(after="TRUE" if last_key is None else after_sql),
            (*(last_key or ()), _SCAN_ROWS),
        )
        return await cur.fetchall()


def _batch(rows: Sequence[DictRow], budget: int) -> tuple[list[DictRow], int]:
    """The longest prefix of ``rows`` whose decoded values and bases fit ``budget`` (and
    the sum of the taken rows' decoded byte lengths); at least one row, so a value larger
    than the budget is still rewritten alone."""
    taken: list[DictRow] = []
    # a base many patches share is held once (_rewrite fetches it once), so counted once
    counted_bases: set[_patch.Key] = set()
    held_bytes = 0
    rewritten_bytes = 0
    for r in rows:
        row_len = _patch.frame_len(r["head"])
        cost = row_len
        # only a patch has a base (and only a stored value's row has a channel)
        base: _patch.Key | None = None
        if r["base_version"] is not None:
            base = (r["thread_id"], r["checkpoint_ns"], r["channel"], r["base_version"])
        if base is not None and base not in counted_bases:
            # A base is a full copy. A compressed one's header records its decoded size;
            # a plain one's stored bytes are its decoded bytes.
            if r["base_type"].startswith(_patch.FULL_PREFIX):
                cost += _patch.frame_len(r["base_head"])
            else:
                cost += r["base_stored"]
        if taken and held_bytes + cost > budget:
            break
        taken.append(r)
        held_bytes += cost
        rewritten_bytes += row_len
        if base is not None:
            counted_bases.add(base)
    return taken, rewritten_bytes


async def _rewrite(conn: AsyncConnection[Any], batch: Sequence[DictRow]) -> None:
    """Rewrite ``batch`` (patches or full copies) as upstream's rows, in one statement."""
    # 1. Fetch each value's current row, and each base a patch names.
    keys = [_key(r) for r in batch]
    # a set: a base many patches share is fetched once, not once per patch
    bases = {
        (*key[:3], r["base_version"])
        for key, r in zip(keys, batch, strict=True)
        if r["base_version"] is not None
    }
    to_fetch = keys + list(bases)
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(_sql.REHYDRATE_FETCH_SQL, _columns(to_fetch))
        fetched = {_key(r): (r["type"], r["blob"]) for r in await cur.fetchall()}
    rows = {
        key: _patch.Encoded(*fetched[key], r["base_version"])
        for key, r in zip(keys, batch, strict=True)
        if key in fetched
    }
    rows |= {
        base: _patch.Encoded(*fetched[base], None) for base in bases if base in fetched
    }

    # 2. Decode, off the event loop. A value deleted since the scan is skipped; one
    #    whose base is gone raises PatchError.
    stored = _patch.Stored(rows)
    to_rewrite = [key for key in keys if key in fetched]
    if not to_rewrite:
        return
    decoded = await asyncio.to_thread(list, map(stored.raw, to_rewrite))

    # 3. Write each decoded value back. The row is updated only if it still holds the
    #    type it was decoded from.
    params = (
        *_columns(to_rewrite),
        [rows[key].typ for key in to_rewrite],  # old_type
        [typ for typ, _ in decoded],
        [raw for _, raw in decoded],
    )
    # the stored blobs and decoded bases need not stay alive while the values are sent
    del fetched, rows, stored, decoded
    await conn.execute(_sql.REHYDRATE_REWRITE_SQL, params)


async def _rewrite_writes(conn: AsyncConnection[Any], batch: Sequence[DictRow]) -> None:
    """Rewrite ``batch`` (compressed pending writes) as upstream's rows, in one statement."""
    keys = [_write_key(r) for r in batch]
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(_sql.REHYDRATE_FETCH_WRITES_SQL, _columns(keys))
        fetched = {_write_key(r): (r["type"], r["blob"]) for r in await cur.fetchall()}
    # a write deleted since the scan is skipped
    done = [k for k in keys if k in fetched]
    if not done:
        return
    # The update skips a row whose type is no longer the one decoded here.
    old_types = [fetched[k][0] for k in done]
    blobs = [fetched[k][1] for k in done]
    wheres = [
        f"pending write (thread_id={k[0]!r}, checkpoint_ns={k[1]!r}, "
        + f"checkpoint_id={k[2]!r}, task_id={k[3]!r}, idx={k[4]})"
        for k in done
    ]
    plain = await asyncio.to_thread(
        list, map(_patch.decode, old_types, blobs, [None] * len(done), wheres)
    )
    params = (
        *_columns(done),
        old_types,
        [typ for typ, _ in plain],
        [raw for _, raw in plain],
    )
    # the stored blobs and decoded values need not stay alive while the values are sent
    del fetched, blobs, plain
    await conn.execute(_sql.REHYDRATE_REWRITE_WRITES_SQL, params)


async def _wait_for_older_transactions(conn: AsyncConnection[Any]) -> None:
    """Wait until every client transaction running in this database now has ended.

    Each running transaction holds a lock on its own virtual transaction id. The first
    poll records those ids. Each later poll looks only for the ids still running, so a
    transaction that starts after the first poll does not make the wait longer. The
    lock row names no database, so the statement reads it from the holder's session.
    Every ``_WARN_EVERY_S`` of waiting, log the sessions still holding it up.
    """
    # None on the first poll: every transaction running now
    older: list[str] | None = None
    warn_at = time.monotonic() + _WARN_EVERY_S
    while True:
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(_sql.OLDER_TRANSACTIONS_SQL, {"older": older})
            rows = await cur.fetchall()
        if not rows:
            return
        older = [vxid for vxid, _, _ in rows]
        if time.monotonic() >= warn_at:
            _log.warning(
                "rehydrate is waiting for transactions older than its switch: %s",
                ", ".join(f"pid {pid} ({app})" for _, pid, app in rows),
            )
            warn_at = time.monotonic() + _WARN_EVERY_S
        await asyncio.sleep(_POLL_S)


class _Pass(NamedTuple):
    """One kind of row ``rehydrate`` rewrites: how to scan it and how to rewrite a batch."""

    counter: Literal["patches", "full_copies", "writes"]
    """The ``RehydrateReport`` field that counts these rows."""
    query: LiteralString
    """The scan, in key order, with an ``{after}`` slot."""
    after_sql: LiteralString
    """What fills ``{after}`` to continue past a key."""
    key: Callable[[DictRow], tuple[Any, ...]]
    """A scanned row's key: the next scan continues past the batch's last one."""
    rewrite: Callable[[AsyncConnection[Any], Sequence[DictRow]], Awaitable[None]]
    """Rewrites one batch as upstream's rows, in one statement."""


async def _refuse_transcripts(conn: AsyncConnection[Any]) -> None:
    """Raise when any thread holds a `TranscriptChannel`: this module cannot write its
    messages as a row upstream's saver reads yet (ADR-0067)."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT count(DISTINCT thread_id), min(thread_id) FROM opc_transcript"
        )
        threads, first = cast("tuple[int, str | None]", await cur.fetchone())
    if threads:
        msg = (
            f"{threads} threads hold a TranscriptChannel (the first is {first!r}), whose "
            "messages rehydrate cannot yet rewrite as rows langgraph-checkpoint-postgres "
            "reads; nothing was changed. Delete those threads with adelete_thread first"
        )
        raise CheckpointerError(msg)


async def _turn_patching_off(conn: AsyncConnection[Any]) -> None:
    """Set the switch, or raise as `_refuse_transcripts` does and change nothing.

    One transaction, under a lock every put with a transcript waits for: one already under
    way commits first and is seen, and a later one sees the switch and is refused.
    """
    async with conn.transaction():
        await conn.execute(_sql.TRANSCRIPTS_LOCK_SQL)
        await _refuse_transcripts(conn)
        await conn.execute(_sql.PATCHING_OFF_SQL)


async def rehydrate(
    conn_string: str = "",
    *,
    batch_bytes: int = DEFAULT_BATCH_BYTES,
    dry_run: bool = False,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> RehydrateReport:
    """Rewrite every row of this saver's format on `conn_string` as plain
    `langgraph-checkpoint-postgres` rows (see module docstring for the four steps).

    Resumable: safe to re-run after an interruption.

    Args:
        conn_string: libpq connection string or URI (default `""`, using `PG*`
            environment variables or `.pgpass`).
        batch_bytes: Maximum decoded bytes rewritten per batch (default 64 MiB).
        dry_run: When True, report rows and bytes to rewrite without modifying the database.
        conn_kwargs: Extra keyword arguments passed to `psycopg.AsyncConnection.connect`
            (for example `{"prepare_threshold": None}` behind an older PgBouncer).
            `autocommit=False` is refused with `PoolConfigError`.

    Returns:
        A [`RehydrateReport`][open_postgres_checkpointer.rehydrate.RehydrateReport]
        summarizing rows and bytes rewritten (or to be rewritten on a dry run).

    Raises:
        ValueError: `batch_bytes` is less than 1.
        PoolConfigError: `conn_kwargs` sets `autocommit=False`.
        CheckpointerError: rows in this saver's format remain after all passes finish, or
            a thread holds a `TranscriptChannel`, which it cannot rewrite yet; that is
            found before anything is changed, the patching-off switch included.
    """
    if batch_bytes < 1:
        msg = f"batch_bytes must be at least 1; got {batch_bytes!r}"
        raise ValueError(msg)
    merged_conn_kwargs = _connection.merge_conn_kwargs(conn_string, conn_kwargs or {})
    report = RehydrateReport()
    async with await AsyncConnection.connect(conn_string, **merged_conn_kwargs) as conn:
        await check_head(conn)
        await _refuse_transcripts(conn)

        # 1. Turn patching off. 2. Wait out the transactions that started before.
        if not dry_run:
            await _turn_patching_off(conn)
            await _wait_for_older_transactions(conn)

        # 3. Rewrite patches, then full copies, then pending writes, a batch at a time.
        passes: tuple[_Pass, ...] = (
            _Pass(
                "patches",
                _sql.REHYDRATE_PATCHES_SQL,
                _sql.REHYDRATE_AFTER,
                _key,
                _rewrite,
            ),
            _Pass(
                "full_copies",
                _sql.REHYDRATE_FULL_COPIES_SQL,
                _sql.REHYDRATE_AFTER,
                _key,
                _rewrite,
            ),
            _Pass(
                "writes",
                _sql.REHYDRATE_WRITES_SQL,
                _sql.REHYDRATE_WRITES_AFTER,
                _write_key,
                _rewrite_writes,
            ),
        )
        for counter, query, after_sql, key, rewrite in passes:
            last_key: tuple[Any, ...] | None = None
            pending: list[DictRow] = []
            while True:
                if not pending:
                    pending = await _scan(conn, query, after_sql, last_key)
                    if not pending:
                        break
                if dry_run:
                    # a dry run decodes nothing, so it needs no bound on bytes held
                    batch = pending
                    pending = []
                    batch_rewritten = sum(_patch.frame_len(r["head"]) for r in batch)
                else:
                    batch, batch_rewritten = _batch(pending, batch_bytes)
                    del pending[: len(batch)]
                report.stored_bytes += sum(r["stored"] for r in batch)
                report.rewritten_bytes += batch_rewritten
                if counter == "patches":
                    report.patches += len(batch)
                elif counter == "full_copies":
                    report.full_copies += len(batch)
                else:
                    report.writes += len(batch)
                if not dry_run:
                    await rewrite(conn, batch)
                    report.batches += 1
                last_key = key(batch[-1])
        if dry_run:
            return report

        # 4. Check that no row of ours is left.
        async with conn.cursor(row_factory=tuple_row) as left:
            await left.execute(_sql.REHYDRATE_LEFT_SQL)
            side_rows, ours_left = cast("tuple[int, int]", await left.fetchone())
        if (side_rows, ours_left) != (0, 0):
            msg = (
                f"{side_rows} patch side rows and {ours_left} values or pending writes "
                "are still in this saver's format; re-run rehydrate to catch up with "
                "concurrent writers, and if counts do not fall inspect opc_blob_patch "
                "and checkpoint_blobs/checkpoint_writes for orphaned opc:% rows"
            )
            raise CheckpointerError(msg)
    return report


def rehydrate_sync(
    conn_string: str = "",
    *,
    batch_bytes: int = DEFAULT_BATCH_BYTES,
    dry_run: bool = False,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> RehydrateReport:
    """Synchronous wrapper for [`rehydrate`][open_postgres_checkpointer.rehydrate.rehydrate].

    Runs [`rehydrate`][open_postgres_checkpointer.rehydrate.rehydrate] on a fresh event loop
    built with the selector loop factory psycopg requires on Windows. Call from synchronous
    code with no running event loop; inside an async context, await `rehydrate` directly.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        msg = (
            "rehydrate_sync() cannot be called from a running event loop; "
            + "await rehydrate() instead"
        )
        raise RuntimeError(msg)
    with asyncio.Runner(loop_factory=_connection.new_event_loop) as runner:
        return runner.run(
            rehydrate(
                conn_string,
                batch_bytes=batch_bytes,
                dry_run=dry_run,
                conn_kwargs=conn_kwargs,
            )
        )


def main(argv: Sequence[str] | None = None) -> None:
    """The command line: ``opc-rehydrate`` or ``python -m open_postgres_checkpointer.rehydrate``."""
    prog = (
        "python -m open_postgres_checkpointer.rehydrate"
        if sys.argv[0].endswith("rehydrate.py")
        else None
    )
    parser = argparse.ArgumentParser(
        prog=prog,
        description=(
            "Rewrite every patch, compressed copy and compressed pending write as a row "
            "upstream's saver reads."
        ),
    )
    parser.add_argument(
        "conninfo",
        nargs="?",
        default="",
        help=(
            "a libpq connection string or URI; omit to use PG* environment variables "
            "or .pgpass (avoids putting credentials in process arguments)"
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="report the rows and bytes a rewrite needs; change nothing",
    )
    parser.add_argument(
        "--batch-bytes",
        type=int,
        default=DEFAULT_BATCH_BYTES,
        help=(
            "bound on the decoded bytes one batch rewrites (default: %(default)s, "
            "64 MiB); peak memory is several times this, about 3x"
        ),
    )
    args = parser.parse_args(argv)
    if args.batch_bytes < 1:
        parser.error("--batch-bytes must be at least 1")
    # The package installs a NullHandler, so attach a stderr handler for CLI runs
    # so wait warnings reach the operator.
    handler = logging.StreamHandler(sys.stderr)
    handler.setLevel(logging.WARNING)
    handler.setFormatter(logging.Formatter("rehydrate: %(message)s"))
    _log.addHandler(handler)
    try:
        _console.check_conninfo(args.conninfo)
        report = rehydrate_sync(
            args.conninfo, batch_bytes=args.batch_bytes, dry_run=args.dry_run
        )
    except (CheckpointerError, psycopg.Error, ValueError) as e:
        sys.stderr.write(f"rehydrate: {e}\n")
        sys.exit(1)
    except KeyboardInterrupt:
        sys.stderr.write(
            "rehydrate: interrupted; every batch already rewritten stays readable, "
            "and running rehydrate again continues where it stopped\n"
        )
        sys.exit(130)
    finally:
        _log.removeHandler(handler)
    sys.stdout.write(f"{report}\n")


if __name__ == "__main__":
    main()
