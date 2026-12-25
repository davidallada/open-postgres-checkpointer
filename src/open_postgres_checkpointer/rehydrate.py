"""``rehydrate``: roll a database back to rows upstream's saver reads.

Every patch, every full copy and every pending write this saver compressed is rewritten in
place as the serde's own bytes under the serde's own type, which is the row upstream would
have written, and each patch's side row is deleted with it. The steps:

1. Turn patching off (a row in ``opc_patching_off``). From then on every put writes only
   upstream's rows; a running saver sees the switch on its next put.
2. Wait until every transaction in this database that started before the switch has
   ended: those are the only puts that can still write a row of ours. A session left idle in
   a transaction holds rehydrate here until it ends; a warning names the sessions it waits for.
3. Rewrite patches, then full copies, then compressed pending writes, in batches bounded by
   the bytes a batch holds in memory.
   Each batch is one statement, and a row another transaction has locked then goes alone, so
   an interrupted run leaves every row readable and a rerun continues where it stopped.
   A row that does not decode stays as it is, and the run goes on (ADR-0093).
4. Check that no row of ours is left, and raise if one is, naming those that do not decode.
   Our tables stay: the side table empty, the ledger, the switch's row, which nothing
   removes, and the thread head rows, which upstream never reads. So does the listing index
   ``opc_checkpoints_root_latest`` on upstream's ``checkpoints``, which upstream's saver
   never uses but maintains on each root put until it is dropped by hand.

A dry run does none of that: it reports how many rows would be rewritten and how many bytes
they take now and as plain rows, read from each zstd frame's header (a rewrite can need
several times the disk the patches took). It logs the rows whose header is damaged or whose
base is missing, which a run would leave as they are; only a run, or ``opc verify``, finds
damage behind the header.
On the command line:

```bash
opc-rehydrate [--dry-run] [--batch-bytes N] [CONNINFO]
# or: python -m open_postgres_checkpointer.rehydrate [--dry-run] [--batch-bytes N] [CONNINFO]
```

The switch stays on afterwards: patches cannot be turned back on for a rehydrated database.
"""

from __future__ import annotations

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
from open_postgres_checkpointer._errors import CheckpointerError, PatchError
from open_postgres_checkpointer._migrations import check_head

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from psycopg.rows import DictRow

DEFAULT_BATCH_BYTES: Final = 64 * 1024 * 1024
"""Default bound on the bytes one batch holds decoded: the rewritten values and the bases
their patches need."""
#: Blocks read per scan of frame headers (2 MiB); a batch takes the prefix that fits its bytes.
_SCAN_BLOCKS: Final = 256
#: Rows in a batch at most, however small: its statement holds their locks until it ends.
_BATCH_ROWS: Final = 500
#: Rows that do not decode that a message names; it counts the rest.
_NAMED_ROWS: Final = 20
_POLL_S: Final = 0.1
#: Seconds between log lines naming the sessions the wait for older transactions is on.
_WARN_EVERY_S: Final = 10.0

_log = logging.getLogger(__name__)


@dataclass(slots=True)
class RehydrateReport:
    """What one run of ``rehydrate`` found: the rows of ours, by kind, and their bytes.

    A row is counted when the scan finds it, unless its frame header, or its base's, is
    damaged or its base is missing. A row deleted before its batch is rewritten stays
    counted but is skipped. A dry run fills every field but ``batches``.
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
    """Batches rewritten; 0 for a dry run. A batch whose rows were all deleted meanwhile is
    counted too, though it sends no statement."""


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


def _where(r: DictRow) -> str:
    """How a message names ``r``: a stored value or, with a task, a pending write."""
    if "task_id" not in r:
        return _patch._where(_key(r))  # pyright: ignore[reportPrivateUsage]
    thread_id, checkpoint_ns, checkpoint_id, task_id, idx = _write_key(r)
    return (
        f"pending write (thread_id={thread_id!r}, checkpoint_ns={checkpoint_ns!r}, "
        f"checkpoint_id={checkpoint_id!r}, task_id={task_id!r}, idx={idx})"
    )


async def _blocks(conn: AsyncConnection[Any], table: str) -> range:
    """The first block of each scan of ``table``, which reads ``step`` blocks from there on:
    ``_SCAN_BLOCKS`` in all, shared among the partitions of a partitioned table."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(_sql.REHYDRATE_BLOCKS_SQL, {"table": table})
        blocks, tables = cast("tuple[int, int]", await cur.fetchone())
    return range(0, blocks, max(1, _SCAN_BLOCKS // tables))


async def _scan(
    conn: AsyncConnection[Any], query: LiteralString, first_block: int, end_block: int
) -> list[DictRow]:
    """The rows ``query`` finds from ``first_block`` up to and without ``end_block``."""
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(query, (f"({first_block},0)", f"({end_block},0)"))
        return await cur.fetchall()


def _sized(r: DictRow) -> bool:
    """Set ``r``'s ``size`` and ``base_size``: the bytes its value, and the base of a patch,
    hold decoded, from their frame headers. False, with the reason in ``damage``, when a
    header does not tell or the base is missing: such a value does not decode."""
    of = ""
    try:
        r["size"] = _patch.frame_len(r["head"] or b"")
        if r["base_version"] is not None:
            of = "its base: "
            if r["base_stored"] is None:
                r["damage"] = (
                    f"{_where(r)}: its base has no row, or a row with no value"
                )
            # A base is a full copy. A compressed one's header records its decoded size;
            # a plain one's stored bytes are its decoded bytes.
            elif r["base_type"].startswith(_patch.FULL_PREFIX):
                r["base_size"] = _patch.frame_len(r["base_head"])
            else:
                r["base_size"] = r["base_stored"]
    except PatchError as e:
        r["damage"] = f"{_where(r)}: {of}{e}"
    return "damage" not in r


def _batch(rows: Sequence[DictRow], budget: int) -> list[DictRow]:
    """The longest prefix of ``rows`` whose decoded values and bases fit ``budget``; at
    least one row, so a value larger than the budget is still rewritten alone."""
    taken: list[DictRow] = []
    # a base many patches share is held once (_rewrite fetches it once), so counted once
    counted_bases: set[_patch.Key] = set()
    held_bytes = 0
    for r in rows:
        cost = r["size"]
        # only a patch has a base (and only a stored value's row has a channel)
        base: _patch.Key | None = None
        if r["base_version"] is not None:
            base = (r["thread_id"], r["checkpoint_ns"], r["channel"], r["base_version"])
        if base is not None and base not in counted_bases:
            cost += r["base_size"]
        if taken and held_bytes + cost > budget:
            break
        taken.append(r)
        held_bytes += cost
        if base is not None:
            counted_bases.add(base)
    return taken


def _decode_each(
    decode: Callable[[Any], tuple[str, bytes]], rows: Mapping[tuple[Any, ...], DictRow]
) -> dict[tuple[Any, ...], tuple[str, bytes]]:
    """What ``decode`` gives for each key of ``rows``. A row that does not decode is left
    out and gets the reason in ``damage``."""
    decoded: dict[tuple[Any, ...], tuple[str, bytes]] = {}
    for key, r in rows.items():
        try:
            decoded[key] = decode(key)
        except (PatchError, ValueError) as e:
            # ValueError: a base under 8 bytes, so never one of ours. An error that does
            # not name the row is its base's.
            where, why = _where(r), str(e)
            r["damage"] = why if why.startswith(where) else f"{where}: its base: {why}"
    return decoded


async def _write_back(
    conn: AsyncConnection[Any],
    statement: LiteralString,
    keys: Sequence[tuple[Any, ...]],
    columns: Sequence[Sequence[Any]],
) -> None:
    """Send the decoded rows at ``keys`` to ``statement``, whose parameters are ``columns``:
    all in one statement, then each row it did not rewrite alone, which waits for the
    transaction that had it locked. A row deleted or replaced meanwhile stays as it is."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(statement.format(locked="SKIP LOCKED"), columns)
        rewritten = set(await cur.fetchall())
        for key, row in zip(keys, zip(*columns, strict=True), strict=True):
            if key not in rewritten:
                await cur.execute(statement.format(locked=""), [[v] for v in row])


async def _rewrite(conn: AsyncConnection[Any], batch: Sequence[DictRow]) -> None:
    """Rewrite ``batch`` (patches or full copies) as upstream's rows. A row that does not
    decode stays as it is and gets the reason in ``damage``."""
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
    # a value deleted since the scan is skipped
    found = {key: r for key, r in zip(keys, batch, strict=True) if key in fetched}
    rows = {
        base: _patch.Encoded(*fetched[base], None) for base in bases if base in fetched
    }
    # second, so a patch that another one wrongly names as its base keeps its own base
    rows |= {
        key: _patch.Encoded(*fetched[key], r["base_version"])
        for key, r in found.items()
    }

    # 2. Decode, off the event loop.
    stored = _patch.Stored(rows)
    decoded = await asyncio.to_thread(_decode_each, stored.raw, found)
    if not decoded:
        return

    # 3. Write each decoded value back. The row is updated only if it still holds the
    #    type it was decoded from.
    to_rewrite = list(decoded)
    params = (
        *_columns(to_rewrite),
        [rows[key].typ for key in to_rewrite],  # old_type
        [typ for typ, _ in decoded.values()],
        [raw for _, raw in decoded.values()],
    )
    # the stored blobs and decoded bases need not stay alive while the values are sent
    del fetched, rows, stored, decoded
    await _write_back(conn, _sql.REHYDRATE_REWRITE_SQL, to_rewrite, params)


async def _rewrite_writes(conn: AsyncConnection[Any], batch: Sequence[DictRow]) -> None:
    """Rewrite ``batch`` (compressed pending writes) as upstream's rows. A write that does
    not decode stays as it is and gets the reason in ``damage``."""
    keys = [_write_key(r) for r in batch]
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(_sql.REHYDRATE_FETCH_WRITES_SQL, _columns(keys))
        fetched = {_write_key(r): (r["type"], r["blob"]) for r in await cur.fetchall()}
    # a write deleted since the scan is skipped
    found = {key: r for key, r in zip(keys, batch, strict=True) if key in fetched}
    plain = await asyncio.to_thread(
        _decode_each,
        lambda key: _patch.decode(*fetched[key], None, _where(found[key])),
        found,
    )
    if not plain:
        return
    # The update skips a row whose type is no longer the one decoded here.
    done = list(plain)
    params = (
        *_columns(done),
        [fetched[key][0] for key in done],  # old_type
        [typ for typ, _ in plain.values()],
        [raw for _, raw in plain.values()],
    )
    # the stored blobs and decoded values need not stay alive while the values are sent
    fetched.clear()
    del plain
    await _write_back(conn, _sql.REHYDRATE_REWRITE_WRITES_SQL, done, params)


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
    table: str
    """The table whose blocks are scanned."""
    query: LiteralString
    """The scan of a range of blocks."""
    rewrite: Callable[[AsyncConnection[Any], Sequence[DictRow]], Awaitable[None]]
    """Rewrites one batch as upstream's rows, and sets ``damage`` on a row it leaves because
    the row does not decode."""


def _damaged_message(count: int, reasons: Sequence[str]) -> str:
    """Names the rows that do not decode, ``reasons`` of the ``count``, a line for each."""
    lines = [
        f"{count} row(s) do not decode, so rehydrate leaves them as they are:",
        *(f"  {reason}" for reason in reasons),
    ]
    if count > len(reasons):
        lines.append(f"  and {count - len(reasons)} more")
    lines.append(
        "Restore each from a backup or delete its thread, then run rehydrate again; "
        "`opc verify` lists them all. See docs/rollback.md, 'Rows that do not decode'."
    )
    return "\n".join(lines)


async def rehydrate(
    conn_string: str = "",
    *,
    batch_bytes: int = DEFAULT_BATCH_BYTES,
    dry_run: bool = False,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> RehydrateReport:
    """Rewrite every row of this saver's format on `conn_string` as plain
    `langgraph-checkpoint-postgres` rows (see module docstring for the four steps).

    Resumable: safe to re-run after an interruption. A row that does not decode stays as it
    is; the call rewrites every other row and then raises.

    Args:
        conn_string: libpq connection string or URI (default `""`, using `PG*`
            environment variables or `.pgpass`).
        batch_bytes: Maximum decoded bytes rewritten per batch (default 64 MiB). More than
            512 MiB counts as 512 MiB: Postgres refuses a statement of 1 GiB.
        dry_run: When True, report rows and bytes to rewrite without modifying the database.
            Rows whose frame header is damaged, or whose base is missing, are not in the
            report but in a logged warning.
        conn_kwargs: Extra keyword arguments passed to `psycopg.AsyncConnection.connect`
            (for example `{"prepare_threshold": None}` behind an older PgBouncer).
            `autocommit=False` is refused with `PoolConfigError`.

    Returns:
        A [`RehydrateReport`][open_postgres_checkpointer.rehydrate.RehydrateReport]
        summarizing rows and bytes rewritten (or to be rewritten on a dry run).

    Raises:
        ValueError: `batch_bytes` is less than 1.
        PoolConfigError: `conn_kwargs` sets `autocommit=False`.
        PatchError: rows that do not decode remain after all passes finish. The message
            names up to 20 of them and counts every row of this saver's that remains.
        CheckpointerError: only other rows in this saver's format remain then.
    """
    if batch_bytes < 1:
        msg = f"batch_bytes must be at least 1; got {batch_bytes!r}"
        raise ValueError(msg)
    budget = min(batch_bytes, _sql.MAX_BATCH_BYTES)
    merged_conn_kwargs = _connection.merge_conn_kwargs(conn_string, conn_kwargs or {})
    report = RehydrateReport()
    # the rows that do not decode: how many, and the first ones' reasons
    damaged = 0
    reasons: list[str] = []
    async with await AsyncConnection.connect(conn_string, **merged_conn_kwargs) as conn:
        await check_head(conn)

        # 1. Turn patching off. 2. Wait out the transactions that started before.
        if not dry_run:
            await conn.execute(_sql.PATCHING_OFF_SQL)
            await _wait_for_older_transactions(conn)

        # 3. Rewrite patches, then full copies, then pending writes, a batch at a time.
        passes: tuple[_Pass, ...] = (
            _Pass("patches", "opc_blob_patch", _sql.REHYDRATE_PATCHES_SQL, _rewrite),
            _Pass(
                "full_copies",
                "checkpoint_blobs",
                _sql.REHYDRATE_FULL_COPIES_SQL,
                _rewrite,
            ),
            _Pass(
                "writes",
                "checkpoint_writes",
                _sql.REHYDRATE_WRITES_SQL,
                _rewrite_writes,
            ),
        )
        for counter, table, query, rewrite in passes:
            # After step 2 no row of ours is added, so these blocks hold them all, unless the
            # whole table is rewritten meanwhile (VACUUM FULL): step 4 finds what that moved.
            blocks = await _blocks(conn, table)
            for first_block in blocks:
                scanned = await _scan(
                    conn, query, first_block, first_block + blocks.step
                )
                pending = [r for r in scanned if _sized(r)]
                while pending:
                    if dry_run:
                        # a dry run decodes nothing, so it needs no bound on bytes held
                        batch = pending
                        pending = []
                    else:
                        batch = _batch(pending[:_BATCH_ROWS], budget)
                        del pending[: len(batch)]
                    report.stored_bytes += sum(r["stored"] for r in batch)
                    report.rewritten_bytes += sum(r["size"] for r in batch)
                    if counter == "patches":
                        report.patches += len(batch)
                    elif counter == "full_copies":
                        report.full_copies += len(batch)
                    else:
                        report.writes += len(batch)
                    if not dry_run:
                        await rewrite(conn, batch)
                        report.batches += 1
                left = [r["damage"] for r in scanned if "damage" in r]
                damaged += len(left)
                reasons += left[: _NAMED_ROWS - len(reasons)]
        if dry_run:
            if reasons:
                _log.warning("%s", _damaged_message(damaged, reasons))
            return report

        # 4. Check that no row of ours is left.
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(_sql.REHYDRATE_LEFT_SQL)
            side_rows, ours_left = cast("tuple[int, int]", await cur.fetchone())
        if (side_rows, ours_left) != (0, 0):
            msg = (
                f"{side_rows} patch side rows and {ours_left} values or pending writes "
                "are still in this saver's format"
            )
            if reasons:
                # not less the damaged rows: some can be gone by now, with their thread
                raise PatchError(
                    f"{_damaged_message(damaged, reasons)}\n"
                    f"In all, {msg}, counting any row that is not named here."
                )
            msg += (
                "; re-run rehydrate to catch up with "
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


@_console.quiet_on_closed_pipe()
def main(argv: Sequence[str] | None = None) -> None:
    """The command line: ``opc-rehydrate`` or ``python -m open_postgres_checkpointer.rehydrate``."""
    prog = (
        "python -m open_postgres_checkpointer.rehydrate"
        if sys.argv[0].endswith("rehydrate.py")
        else None
    )
    parser = _console.ArgumentParser(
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
    _console.add_prepare_threshold(parser)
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
            f"64 MiB; at most {_sql.MAX_BATCH_BYTES // 1024**2} MiB); "
            "peak memory is 4x to 6x this"
        ),
    )
    args = parser.parse_args(argv)
    conn_kwargs = _console.conn_kwargs_from_args(args, parser)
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
            args.conninfo,
            batch_bytes=args.batch_bytes,
            dry_run=args.dry_run,
            conn_kwargs=conn_kwargs,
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
