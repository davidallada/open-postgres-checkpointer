"""Delete every thread that has a checkpoint with given metadata, for account deletion."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from psycopg import DataError
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext.retention import prune_each

if TYPE_CHECKING:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class DeleteReport:
    """What one
    [`adelete_threads_matching`][open_postgres_checkpointer.ext.adelete_threads_matching]
    call did."""

    thread_ids: tuple[str, ...]
    """Threads deleted, or with `dry_run=True` the threads a call would delete, in
    `thread_id` order."""
    failed: tuple[str, ...]
    """Threads left whole because their delete failed. They still match: a new pass from the
    start tries them again. Either another transaction got in the way (`SerializationFailure`
    or `DeadlockDetected`), or the delete can fail on every pass, and the thread is also
    logged with the reason: a foreign key of a table of your own refers to it, or the delete
    ran into the server's `statement_timeout` or `lock_timeout`."""
    more: bool
    """Whether more matching threads were found than the call's `max_threads`."""
    last_thread_id: str | None
    """The last thread this call reached, deleted or failed; pass it as `after_thread` to go
    on while `more` is true. `None` when nothing matched."""


async def adelete_threads_matching(
    saver: AsyncOpenPostgresCheckpointer,
    filter: dict[str, Any],  # noqa: A002 -- alist's name
    *,
    dry_run: bool = False,
    max_threads: int = 100,
    after_thread: str | None = None,
) -> DeleteReport:
    """Delete every thread of which any checkpoint's metadata contains `filter` (`@>`), in
    any namespace: when an account is closed, say.

    `alist_threads(filter=...)` matches only a thread's latest root checkpoint, so it misses
    a thread whose last run left the key out. **Run with `dry_run=True` first** and look at
    the threads it names. The match can be wider than expected:

    - One matching checkpoint is enough, so a thread two users wrote to matches both.
    - A copy keeps its source's metadata, whether `acopy_thread`, `afork_thread` or an
      import made it. A thread copied from user A to user B matches A too, and is deleted
      with A's. The report names threads only, so a dry run does not show that a thread
      is shared: check the ids against your own records.
    - An empty object or list inside `filter` matches any object or list there, and `None`
      matches a stored null.

    **It finds only what the stored checkpoints still say.** When a thread's first run
    passed the key and its last did not, pruning (`aprune`, `asweep_thin`,
    `aprune_older_than`) or a fork with `include_history=False` can leave no checkpoint
    that names the user. The thread is then not found, by a dry run either, and stays readable.
    Pass the key in the config `metadata` of every run, from before the first prune, or
    keep your own list of each user's thread ids: if history was ever pruned while some
    runs left the key out, only that list is complete.

    Nor is a thread found whose runs never passed the key, or that holds only pending
    writes. Values match by type: `{"user_id": 42}` does not match a stored `"42"`.

    Each thread goes as `saver.adelete_thread` deletes it, in its own transaction, idle or
    not. One call deletes at most `max_threads` threads, in `thread_id` order. To cover them
    all:

    ```python
    report = await adelete_threads_matching(saver, {"user_id": "u1"})
    while report.more:
        report = await adelete_threads_matching(
            saver, {"user_id": "u1"}, after_thread=report.last_thread_id
        )
    ```

    The threads are picked before the first is deleted. One that starts to match only after
    that may be missed, and one that stops matching is deleted all the same. A run that is
    still going can also write to a thread after its delete. So stop the runs that write
    this metadata first, and end with a dry run that names no thread.

    An error other than those `failed` lists, a lost connection or a cancel with
    `pg_cancel_backend` say, ends the call without a report of the threads it had already
    deleted. It is safe to call again: those no longer match.

    No index serves the match: each call reads the `checkpoints` table, at most once. On a
    large table, raise `max_threads` to make fewer calls.

    Args:
        saver: Checkpointer whose database to delete from.
        filter: Metadata to match; must not be empty, as every thread contains `{}`.
        dry_run: Name the threads and delete nothing.
        max_threads: Most threads to delete, or to name, in this call.
        after_thread: Start after this thread: the last call's `last_thread_id`.

    Raises:
        ValueError: `filter` is empty or holds a value Postgres cannot store in JSON (a NUL
            character, a lone surrogate, NaN or an infinity), or `max_threads` is below 1.
            Nothing is deleted.
    """
    if not filter:
        msg = "filter must not be empty: every thread would match it"
        raise ValueError(msg)
    if max_threads < 1:
        msg = f"max_threads must be at least 1; got {max_threads!r}"
        raise ValueError(msg)
    # 1. Pick the threads. One extra tells whether more wait.
    try:
        rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
            _ext_sql.MATCHING_THREADS_SQL,
            {
                "filter": Jsonb(filter),
                "after_thread": after_thread,
                "limit": _core_sql.one_more(max_threads),
            },
        )
    except DataError as e:
        msg = f"filter or after_thread holds a value Postgres cannot store: {e}"
        raise ValueError(msg) from e
    picked: list[str] = [row["thread_id"] for row in rows[:max_threads]]
    # 2. Delete each on its own, so one that fails does not keep the others.
    deleted = picked
    if not dry_run:
        deleted = await prune_each(
            picked,
            saver.adelete_thread,
            lambda thread_id, e: _log.warning(
                "thread %r was not deleted: %s", thread_id, e
            ),
        )
    gone = set(deleted)
    return DeleteReport(
        thread_ids=tuple(deleted),
        failed=tuple(t for t in picked if t not in gone),
        more=len(rows) > max_threads,
        last_thread_id=picked[-1] if picked else None,
    )


def delete_threads_matching(
    saver: OpenPostgresCheckpointer,
    filter: dict[str, Any],  # noqa: A002 -- list's name
    *,
    dry_run: bool = False,
    max_threads: int = 100,
    after_thread: str | None = None,
) -> DeleteReport:
    """[`adelete_threads_matching`][open_postgres_checkpointer.ext.adelete_threads_matching]
    for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        adelete_threads_matching(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            filter,
            dry_run=dry_run,
            max_threads=max_threads,
            after_thread=after_thread,
        )
    )
