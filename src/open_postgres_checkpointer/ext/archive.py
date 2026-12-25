"""Archive idle threads: write each one's bundle, then delete it if nothing changed."""

from __future__ import annotations

import asyncio
import logging
from contextlib import aclosing, closing, contextmanager, suppress
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import psycopg
from psycopg.rows import DictRow, tuple_row
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import _connection
from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer._errors import (
    CONFLICTS,
    REFERENCED,
    CheckpointerError,
    PatchError,
    timed_out,
)
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext.portability import (
    _StreamReader,  # pyright: ignore[reportPrivateUsage]
    aexport_thread_stream,
)

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Callable,
        Generator,
        Iterator,
    )
    from typing import Protocol

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

    class _Write(Protocol):
        async def __call__(
            self, thread_id: str, chunks: AsyncIterator[bytes], /
        ) -> None: ...

    class _Discard(Protocol):
        async def __call__(self, thread_id: str, /) -> None: ...


_log = logging.getLogger(__name__)


class _UnimportableError(CheckpointerError):
    """An import would refuse the bundle, so it must not become the thread's only copy."""


class _ExportError(PatchError):
    """The export's `PatchError`. A type of its own, since `write` may raise a `PatchError`
    too, which ends the call."""


class _ThreadTimeoutError(CheckpointerError):
    """A statement about one thread ran into the server's timeout. A type of its own, since
    `write` may raise the same `psycopg` error for its own database, which ends the call."""


@contextmanager
def _thread_timeouts() -> Generator[None]:
    """Raise a server timeout in the block as ``_ThreadTimeoutError``."""
    try:
        yield
    except psycopg.Error as e:
        if timed_out(e):
            raise _ThreadTimeoutError(str(e)) from e
        raise


class _ExitError(Exception):
    """Carries a `SystemExit` or `KeyboardInterrupt` that the sync saver's `write` or
    `discard` raised, its only argument, to the caller. Raised on the saver's loop, either
    would end the loop's thread, and the caller would wait forever."""


@dataclass(frozen=True, slots=True)
class ArchiveReport:
    """What one [`aarchive_expired`][open_postgres_checkpointer.ext.aarchive_expired] call did."""

    thread_ids: tuple[str, ...]
    """Threads whose bundle was written and which were then deleted, longest idle first."""
    kept: tuple[str, ...]
    """Threads not archived: a write was running, something changed since the export began
    (the thread was deleted, for example), or a root checkpoint is newer than the head
    (`langgraph-checkpoint-postgres` wrote it)."""
    failed: tuple[str, ...]
    """Threads left whole because a stored value could not be read or the bundle lacks a
    stored row, as with a damaged index (`PatchError`), an import
    would refuse the bundle (a value of 1 GiB), the delete failed with
    `ForeignKeyViolation`, `RestrictViolation`, `SerializationFailure` or `DeadlockDetected`,
    or the export or the delete ran into the server's `statement_timeout` or
    `lock_timeout`."""
    more: bool
    """Whether idle threads are left that this call did not try."""


async def aarchive_expired(
    saver: AsyncOpenPostgresCheckpointer,
    idle_for: timedelta,
    write: _Write,
    *,
    discard: _Discard,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    max_threads: int = 100,
) -> ArchiveReport:
    """Archive each thread that `asweep_expired` counts as idle for `idle_for`, then delete
    it, if nothing was written to it since its export began.

    For each thread, longest idle first, it awaits `write(thread_id, chunks)` with the
    thread's version 2 bundle, as
    [`aexport_thread_stream`][open_postgres_checkpointer.ext.aexport_thread_stream] yields
    it. **`write` must return only once the bundle is durable**, since the thread is
    deleted next. It must read `chunks` to the end, and must raise if it could not store
    them all. `chunks` raises when the bundle cannot be finished; let that error through.
    The bundle is read back as an import reads it on its way to `write`, so one that an
    import would refuse is not archived.

    The delete is one transaction that compares every row it deleted with the rows present
    before the export began. On any difference (a put, a subgraph's put, a pending write, a
    prune, a write by `langgraph-checkpoint-postgres`) it rolls back, the thread stays
    whole, and `discard(thread_id)` is awaited to remove the bundle `write` just stored.

    A crash, a cancelled call or a connection lost during the delete can leave a bundle
    whose thread still exists; a later call writes that thread another one. Store each
    bundle under a name of its own, and do not replace an earlier one: a thread id can be
    used again after its thread was archived.

    An error from `write` or `discard` ends the call. The thread it was called for is not
    deleted; threads archived before it are. A statement cancelled on the server
    (`pg_cancel_backend`) ends the call too.

    Import a bundle with
    [`aimport_thread_stream`][open_postgres_checkpointer.ext.aimport_thread_stream]. A head
    row with no rows left, as `langgraph-checkpoint-postgres`'s own delete leaves, is
    removed without a bundle and not reported. As with `asweep_expired`, `idle_for` should
    exceed the longest run.

    Args:
        saver: Checkpointer whose database to archive from.
        idle_for: How long a thread must have gone without a put.
        write: Stores one bundle durably.
        discard: Removes the bundle `write` stored for a thread that was then kept.
        filter: Only threads whose latest root checkpoint's metadata contains it (`@>`),
            as `asweep_expired` matches.
        max_threads: Most threads to archive in this call. One that is kept or fails does not
            count: it can stay the longest idle, and would take the place of another thread in
            every call. One call can thus write and discard more bundles than this, and the
            bundle of every idle thread while every delete times out, as under a lock on a
            whole table.

    Raises:
        ValueError: `idle_for` is negative, `max_threads` is below 1, or `write` returned
            before it had read the whole bundle (that thread is not deleted).
    """
    archived: tuple[str, ...] = ()
    kept: tuple[str, ...] = ()
    failed: tuple[str, ...] = ()
    left_alone: set[str] = set()
    while True:
        report = await _archive_expired(
            saver,
            idle_for,
            write,
            discard=discard,
            filter=filter,
            max_threads=max_threads - len(archived),
            left_alone=left_alone,
        )
        archived += report.thread_ids
        kept += report.kept
        failed += report.failed
        # one kept or failed stays the longest idle: counted, it would take a place each call
        if len(archived) == max_threads or not report.more:
            return ArchiveReport(archived, kept, failed, report.more)


async def _archive_expired(
    saver: AsyncOpenPostgresCheckpointer,
    idle_for: timedelta,
    write: _Write,
    *,
    discard: _Discard,
    filter: dict[str, Any] | None,  # noqa: A002 -- alist's name
    max_threads: int,
    left_alone: set[str],
) -> ArchiveReport:
    """One ``aarchive_expired`` pass over the idle threads not in ``left_alone``, to which
    it adds those it keeps or fails on, as the saver's ``_sweep_expired`` does. It tries at
    most ``max_threads``; each is then gone or left out of the next pass, so a caller that
    goes on while ``more`` is true ends."""
    if idle_for < timedelta(0):
        msg = f"idle_for must be non-negative; got {idle_for!r}"
        raise ValueError(msg)
    if max_threads < 1:
        msg = f"max_threads must be at least 1; got {max_threads!r}"
        raise ValueError(msg)
    candidates = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
        _core_sql.SWEEP_CANDIDATES_MATCHING_SQL
        if filter
        else _core_sql.SWEEP_CANDIDATES_SQL,
        {
            "idle_for": idle_for,
            "limit": _core_sql.one_more(max_threads),
            "dry_run": True,  # only for `has_newer_root`, which saves a useless export
            "filter": Jsonb(filter),
            "left_alone": list(left_alone),
        },
    )
    archived: list[str] = []
    kept: list[str] = []
    failed: list[str] = []
    for candidate in candidates[:max_threads]:
        thread_id: str = candidate["thread_id"]
        # 1. The rows as they are before the export: its snapshot is later, so a row
        # written in between is in the bundle but not here, and the thread is kept.
        rows: str | None = ""  # no thread's: only refreshes the head row
        exported = 0
        try:
            if not candidate["has_newer_root"]:
                with _thread_timeouts():
                    ((rows,),) = await saver._fetch_tuples(  # pyright: ignore[reportPrivateUsage]
                        _ext_sql.ARCHIVE_ROWS_SQL, {"thread_id": thread_id}
                    )
            # 2. The bundle.
            if rows:
                exported = await _write_bundle(saver, thread_id, write)
                if not exported:
                    rows = None  # deleted since: at most its head row is left
        except (_ExportError, _UnimportableError, _ThreadTimeoutError) as e:
            _log_failed(thread_id, e)
            failed.append(thread_id)
            continue
        # 3. The delete. Only these errors say it surely did not commit; after any other
        # the bundle may be the last copy, so it stays.
        try:
            with _thread_timeouts():
                deleted = await _delete_unchanged(
                    saver, candidate, idle_for, rows, exported
                )
        except (*CONFLICTS, *REFERENCED, _ThreadTimeoutError, PatchError) as e:
            deleted = False
            _log_failed(thread_id, e)
            failed.append(thread_id)
        else:
            if not deleted:
                kept.append(thread_id)
            elif rows:
                archived.append(thread_id)
        if rows and not deleted:
            await discard(thread_id)
    left_alone.update(kept, failed)
    return ArchiveReport(
        thread_ids=tuple(archived),
        kept=tuple(kept),
        failed=tuple(failed),
        more=len(candidates) > max_threads,
    )


def _log_failed(thread_id: str, error: Exception) -> None:
    # it can fail on every call, and the report names only the thread
    _log.warning("thread %r was not archived: %s", thread_id, error)


async def _write_bundle(
    saver: AsyncOpenPostgresCheckpointer, thread_id: str, write: _Write
) -> int:
    """Pass the thread's bundle to ``write``; raise unless it read all of it. Returns how many
    rows the bundle holds: 0, and no call to ``write``, when the thread has none."""
    exported = 0
    source = aexport_thread_stream(saver, thread_id)

    async def read() -> bytes | None:
        try:
            with _thread_timeouts():
                return await anext(source, None)
        except PatchError as e:
            raise _ExportError(str(e)) from e

    async def bundle(first: bytes) -> AsyncGenerator[bytes]:
        nonlocal exported
        reader = _StreamReader()
        async with aclosing(source):
            chunk: bytes | None = first
            while chunk is not None:
                await _read_back(reader, chunk)
                yield chunk
                chunk = await read()
        await _read_back(reader, None)
        exported = reader.row_count

    async with aclosing(source):
        first = await read()
        if first is None:
            return 0
        async with aclosing(bundle(first)) as chunks:
            await write(thread_id, chunks)
    if not exported:
        raise _not_whole(thread_id)
    return exported


async def _read_back(reader: _StreamReader, chunk: bytes | None) -> None:
    """Read ``chunk``, or with None the bundle's end, as an import does, and drop the rows."""
    try:
        if chunk is None:
            reader.finish()
            return
        rest, more = chunk, True
        while more:
            _, more = await asyncio.to_thread(reader.read, rest)
            rest = b""
    except ValueError as e:
        raise _UnimportableError(str(e)) from e


def _not_whole(thread_id: str) -> ValueError:
    msg = (
        f"write returned before it read the whole bundle of thread {thread_id!r}; "
        + "the thread was not deleted"
    )
    return ValueError(msg)


async def _delete_unchanged(
    saver: AsyncOpenPostgresCheckpointer,
    candidate: DictRow,
    idle_for: timedelta,
    rows: str | None,
    exported: int,
) -> bool:
    """Delete the thread if its rows are still ``rows``; whether it was deleted. Raises
    ``PatchError`` when these are not the ``exported`` rows its bundle holds."""
    params = {
        "thread_id": candidate["thread_id"],
        "seq": candidate["seq"],
        "touched_at": candidate["touched_at"],
        "idle_for": idle_for,
    }
    deleted = False
    # the transaction lets Rollback out when the connection is lost before the ROLLBACK
    # ends; the server then rolls back by itself
    with suppress(psycopg.Rollback):
        async with (
            saver._connection() as conn,  # pyright: ignore[reportPrivateUsage]
            _connection.read_committed(conn),
            conn.cursor(row_factory=tuple_row) as cur,
        ):
            await cur.execute(_core_sql.SWEEP_LOCK_SQL, params)
            if await cur.fetchone() is None:
                return False  # a writer holds the head row, or moved it since the pick
            await cur.execute(_ext_sql.ARCHIVE_DELETE_SQL, params)
            gone, deleted_rows = cast("tuple[bool, str | None]", await cur.fetchone())
            if gone:
                if deleted_rows != rows:
                    raise psycopg.Rollback
                stored = deleted_rows.count(",") + 1 if deleted_rows else 0
                if stored != exported:
                    msg = (
                        f"its bundle holds {exported} of {stored} stored rows: an index of a "
                        + "table is damaged and hides the others. REINDEX the tables"
                    )
                    raise PatchError(msg)
            deleted = gone
    if deleted:
        saver._base_cache.drop_threads({candidate["thread_id"]})  # pyright: ignore[reportPrivateUsage]
    return deleted


def archive_expired(
    saver: OpenPostgresCheckpointer,
    idle_for: timedelta,
    write: Callable[[str, Iterator[bytes]], None],
    *,
    discard: Callable[[str], None],
    filter: dict[str, Any] | None = None,  # noqa: A002 -- list's name
    max_threads: int = 100,
) -> ArchiveReport:
    """[`aarchive_expired`][open_postgres_checkpointer.ext.aarchive_expired] for the sync saver.

    `write` and `discard` are plain functions, called from a worker thread, one at a time.
    After Ctrl-C a running `write` goes on in its thread, and its `chunks` then raises.
    """

    async def awrite(thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        # The saver's iterator reads ahead, so the bundle's own end says nothing about what
        # `write` took: only `read` coming to its end does.
        whole = over = False

        def read() -> Generator[bytes]:
            nonlocal whole
            for chunk in saver._iterate(chunks):  # pyright: ignore[reportPrivateUsage]
                if over:
                    break
                yield chunk
            if over:  # the call was interrupted, which can look like the bundle's end
                msg = f"the bundle of thread {thread_id!r} was cut: its call has ended"
                raise CheckpointerError(msg)
            whole = True

        def call() -> None:
            with closing(read()) as taken:
                write(thread_id, taken)

        try:
            await _in_thread(call)
        finally:
            over = True
        if not whole:
            raise _not_whole(thread_id)

    async def adiscard(thread_id: str, /) -> None:
        await _in_thread(lambda: discard(thread_id))

    try:
        return saver._run(  # pyright: ignore[reportPrivateUsage]
            aarchive_expired(
                saver._saver,  # pyright: ignore[reportPrivateUsage]
                idle_for,
                awrite,
                discard=adiscard,
                filter=filter,
                max_threads=max_threads,
            )
        )
    except _ExitError as e:
        raise e.args[0] from None


async def _in_thread(callback: Callable[[], None]) -> None:
    """Run ``callback`` on a worker thread, and raise what it raises in a form the way back
    to the caller can carry."""

    def call() -> None:
        try:
            callback()
        except StopIteration as e:  # a future refuses it, and on Python 3.11 never ends
            msg = "write or discard raised StopIteration"
            raise RuntimeError(msg) from e
        except (SystemExit, KeyboardInterrupt) as e:
            raise _ExitError(e) from None

    await asyncio.to_thread(call)
