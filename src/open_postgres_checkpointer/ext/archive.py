"""Archive idle threads: write each one's bundle, then delete it if nothing changed."""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import psycopg
from psycopg.errors import DeadlockDetected, ForeignKeyViolation, SerializationFailure
from psycopg.rows import DictRow, tuple_row
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import _connection
from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer._errors import PatchError
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext.portability import aexport_thread_stream

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator
    from typing import Protocol

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

    class _Write(Protocol):
        async def __call__(
            self, thread_id: str, chunks: AsyncIterator[bytes], /
        ) -> None: ...

    class _Discard(Protocol):
        async def __call__(self, thread_id: str, /) -> None: ...


@dataclass(frozen=True, slots=True)
class ArchiveReport:
    """What one [`aarchive_expired`][open_postgres_checkpointer.ext.aarchive_expired] call did."""

    thread_ids: tuple[str, ...]
    """Threads whose bundle was written and which were then deleted, longest idle first."""
    kept: tuple[str, ...]
    """Threads left whole: a write was running, something changed since the export began,
    or a root checkpoint is newer than the head (`langgraph-checkpoint-postgres` wrote it)."""
    failed: tuple[str, ...]
    """Threads left whole because a stored value could not be read (`PatchError`) or the
    delete failed with `ForeignKeyViolation`, `SerializationFailure` or `DeadlockDetected`."""
    more: bool
    """Whether more idle threads were found than the call's `max_threads`."""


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
    them all.

    The delete is one transaction that compares every row it deleted with the rows present
    before the export began. On any difference (a put, a subgraph's put, a pending write, a
    prune, a write by `langgraph-checkpoint-postgres`) it rolls back, the thread stays
    whole, and `discard(thread_id)` is awaited to remove the bundle `write` just stored.

    A crash, a cancelled call or a connection lost during the delete can leave a bundle
    whose thread still exists; a later call writes that thread another one. Store each
    bundle under a name of its own, and do not replace an earlier one: a thread id can be
    used again after its thread was archived.

    An error from `write` or `discard` ends the call. The thread it was called for is not
    deleted; threads archived before it are.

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
        max_threads: Most threads to try in this call.

    Raises:
        ValueError: `idle_for` is negative, `max_threads` is below 1, or `write` returned
            before it had read the whole bundle (that thread is not deleted).
    """
    return await _archive_expired(
        saver,
        idle_for,
        write,
        discard=discard,
        filter=filter,
        max_threads=max_threads,
        left_alone=set(),
    )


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
    it adds those it keeps or fails on, as the saver's ``_sweep_expired`` does."""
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
        if not candidate["has_newer_root"]:
            ((rows,),) = await saver._fetch_tuples(  # pyright: ignore[reportPrivateUsage]
                _ext_sql.ARCHIVE_ROWS_SQL, {"thread_id": thread_id}
            )
        # 2. The bundle.
        if rows:
            try:
                await _write_bundle(saver, thread_id, write)
            except PatchError:
                failed.append(thread_id)
                continue
        # 3. The delete. Only these errors say it surely did not commit; after any other
        # the bundle may be the last copy, so it stays.
        try:
            deleted = await _delete_unchanged(saver, candidate, idle_for, rows)
        except (ForeignKeyViolation, SerializationFailure, DeadlockDetected):
            deleted = False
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


async def _write_bundle(
    saver: AsyncOpenPostgresCheckpointer, thread_id: str, write: _Write
) -> None:
    """Pass the thread's bundle to ``write``; raise unless it read all of it."""
    whole = False

    async def bundle() -> AsyncGenerator[bytes]:
        nonlocal whole
        async with aclosing(aexport_thread_stream(saver, thread_id)) as chunks:
            async for chunk in chunks:
                yield chunk
        whole = True

    async with aclosing(bundle()) as chunks:
        await write(thread_id, chunks)
    if not whole:
        msg = (
            f"write returned before it read the whole bundle of thread {thread_id!r}; "
            + "the thread was not deleted"
        )
        raise ValueError(msg)


async def _delete_unchanged(
    saver: AsyncOpenPostgresCheckpointer,
    candidate: DictRow,
    idle_for: timedelta,
    rows: str | None,
) -> bool:
    """Delete the thread if its rows are still ``rows``; whether it was deleted."""
    params = {
        "thread_id": candidate["thread_id"],
        "seq": candidate["seq"],
        "touched_at": candidate["touched_at"],
        "idle_for": idle_for,
    }
    deleted = False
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
        if gone and deleted_rows != rows:
            raise psycopg.Rollback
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
    """

    async def awrite(thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        await asyncio.to_thread(write, thread_id, saver._iterate(chunks))  # pyright: ignore[reportPrivateUsage]

    async def adiscard(thread_id: str, /) -> None:
        await asyncio.to_thread(discard, thread_id)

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
