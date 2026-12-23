"""Delete the checkpoints that are older than an age, of given threads (ADR-0068) or of every
thread (ADR-0070)."""

from __future__ import annotations

import logging
from bisect import bisect_left
from dataclasses import dataclass, replace
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING, Any

from psycopg import DataError, Error
from psycopg.errors import LockNotAvailable, QueryCanceled
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext.retention import CONFLICTS, prune_each

if TYPE_CHECKING:
    from collections.abc import Sequence

    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

_log = logging.getLogger(__name__)


class _StatementTimeout(Error):
    """A `QueryCanceled` that was a timeout, not someone cancelling the statement."""


#: What can fail one thread's prune on every pass, unlike a conflict: a ``ts`` that is not a
#: time, and a statement or lock timeout that a long history or a held row runs into.
_LASTING = (DataError, _StatementTimeout, LockNotAvailable)


@dataclass(frozen=True, slots=True)
class AgeSweepReport:
    """What one [`asweep_older_than`][open_postgres_checkpointer.ext.asweep_older_than] call
    did."""

    threads: int
    """Threads pruned, also those that had nothing to delete."""
    deleted: int
    """Checkpoints deleted from them."""
    failed: int
    """Threads left as they were: a writer changed the thread or a delete of it ran meanwhile
    (see `aprune_older_than`), the prune ran into the server's `statement_timeout` or
    `lock_timeout`, or a checkpoint's `ts` is not a time Postgres can read. The last three are
    also logged as a warning, since they can fail on every pass. The next pass tries them all
    again. A prune cancelled on the server (`pg_cancel_backend`) is not counted: it ends the
    pass."""
    more: bool
    """Whether more threads were found than the call's `max_threads`."""
    last_thread_id: str | None
    """The last thread this call reached, pruned or failed; pass it as `after_thread` to go
    on while `more` is true. `None` when it found none."""


def _check(age: timedelta, keep_last: int) -> None:
    if age < timedelta(0):
        msg = f"age must be non-negative; got {age!r}"
        raise ValueError(msg)
    if keep_last < 1:
        msg = f"keep_last must be at least 1; got {keep_last!r}"
        raise ValueError(msg)


def _keep(
    rows: Sequence[DictRow], *, old: set[tuple[str, str]], keep_last: int
) -> set[tuple[str, str]]:
    """The policy for ``saver._retain``: which ``(checkpoint_ns, checkpoint_id)`` to keep.

    ``rows`` are the thread's checkpoints, newest first per namespace. ``old`` was read before
    them, so a checkpoint stored in between is not in it and is kept."""
    ids_by_ns: dict[str, list[str]] = {}
    started_from: dict[str, str | None] = {}  # as `_retain`: by a call's newest row
    for r in rows:
        ids_by_ns.setdefault(r["checkpoint_ns"], []).append(r["checkpoint_id"])
        started_from.setdefault(r["checkpoint_ns"], r["root"])

    # 1. The newest of each namespace, and everything not old.
    kept = {(ns, i) for ns, ids in ids_by_ns.items() for i in ids[:keep_last]}
    recent = {
        (ns, i) for ns, ids in ids_by_ns.items() for i in ids if (ns, i) not in old
    }
    kept |= recent

    # 2. `_retain` drops a subgraph call with the root checkpoint it started from. Keep that
    # one while the call has a recent checkpoint: a call can be resumed long after it began.
    roots = ids_by_ns.get("", [])
    in_use = {started_from[ns] for ns, _ in recent if ":" in ns}
    kept |= {("", i) for i in roots if i in in_use}

    # 3. A run from a kept root checkpoint loads, for a subgraph with a history of its own,
    # the newest checkpoint older than that root one (langgraph/_internal/_replay.py).
    kept_roots = [i for i in roots if ("", i) in kept]
    for ns, ids in ids_by_ns.items():
        if ns and ":" not in ns:
            oldest_first = sorted(ids)
            before = (bisect_left(oldest_first, root) for root in kept_roots)
            kept |= {(ns, oldest_first[n - 1]) for n in before if n}
    return kept


async def aprune_older_than(
    saver: AsyncOpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    age: timedelta,
    *,
    keep_last: int = 1,
) -> int:
    """Delete the checkpoints of `thread_ids` older than `age`, also in threads in daily use,
    and return how many were deleted.

    A checkpoint's age is its `ts`, which `graph.aget_state` shows as `created_at`, against
    the database's clock, as elapsed time: a day is 24 hours in every time zone. `ts` comes
    from the clock of the process that ran the graph, so a checkpoint whose client clock ran
    behind is deleted early by as much, and a copied thread keeps the original times.

    No checkpoint younger than `age` by that measure is deleted. An older one is kept when it is:

    - one of the latest `keep_last` of its namespace, so a thread never loses its state;
    - the root checkpoint a subgraph call started from, while the call has a younger one;
    - in a subgraph with a history of its own (`checkpointer=True`), what a run from a kept
      root checkpoint starts that subgraph from;
    - on a `DeltaChannel` thread, an ancestor that a kept checkpoint's history walks through,
      or the parent holding a kept pre-v4 checkpoint's pending sends.

    Unlike `aprune(keep_last=N)`, it does not keep the latest checkpoint of each run: that
    would keep one checkpoint per run for good. As with `aprune`, a subgraph call goes with
    the root checkpoint it started from, the values a kept checkpoint reads stay, a kept
    checkpoint whose parent is deleted is left with no parent, and the head row is not
    touched. A subgraph call whose root checkpoint is not stored keeps its latest `keep_last`
    checkpoints.

    Each thread is pruned in its own transaction. It is safe beside a run that appends to the
    thread, but not beside one that forks or replays from a checkpoint being deleted. It
    raises what `aprune` raises when another transaction changes the thread meanwhile
    (`SerializationFailure`, `ForeignKeyViolation` or `DeadlockDetected` from
    `psycopg.errors`): that thread is left as it was, those before it stay pruned, and
    calling again is safe.

    Args:
        saver: Checkpointer whose database to prune.
        thread_ids: Threads to prune.
        age: Delete checkpoints older than this.
        keep_last: Checkpoints to keep per namespace whatever their age, at least 1.

    Raises:
        TypeError: `thread_ids` is a single string.
        ValueError: `age` is negative, or `keep_last` is below 1.
    """
    if isinstance(thread_ids, str):
        msg = "thread_ids must be a sequence of thread IDs, not a str"
        raise TypeError(msg)
    _check(age, keep_last)
    deleted = 0
    for thread_id in dict.fromkeys(str(t) for t in thread_ids):
        rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
            _ext_sql.OLD_CHECKPOINTS_SQL, {"thread_id": thread_id, "age": age}
        )
        if not rows:
            continue
        old = {(r["checkpoint_ns"], r["checkpoint_id"]) for r in rows}
        saver._base_cache.drop_threads({thread_id})  # pyright: ignore[reportPrivateUsage]
        deleted += await saver._retain(  # pyright: ignore[reportPrivateUsage]
            thread_id, partial(_keep, old=old, keep_last=keep_last)
        )
    return deleted


def prune_older_than(
    saver: OpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    age: timedelta,
    *,
    keep_last: int = 1,
) -> int:
    """[`aprune_older_than`][open_postgres_checkpointer.ext.aprune_older_than] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aprune_older_than(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            thread_ids,
            age,
            keep_last=keep_last,
        )
    )


async def sweep_threads(
    saver: AsyncOpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    age: timedelta,
    *,
    keep_last: int,
) -> AgeSweepReport:
    """`aprune_older_than` for each of ``thread_ids``, counting one that fails and going on."""
    deleted = 0

    async def prune(thread_id: str) -> None:
        nonlocal deleted
        try:
            try:
                deleted += await aprune_older_than(
                    saver, [thread_id], age, keep_last=keep_last
                )
            except QueryCanceled as e:
                # pg_cancel_backend raises it too; only the message tells them apart
                if (
                    e.diag.message_primary
                    != "canceling statement due to statement timeout"
                ):
                    raise
                raise _StatementTimeout(*e.args) from e
        except _LASTING as e:
            _log.warning("thread %r was not pruned by age: %s", thread_id, e)
            raise

    pruned = await prune_each(thread_ids, prune, failures=(*CONFLICTS, *_LASTING))
    return AgeSweepReport(
        threads=len(pruned),
        deleted=deleted,
        failed=len(thread_ids) - len(pruned),
        more=False,
        last_thread_id=thread_ids[-1] if thread_ids else None,
    )


async def asweep_older_than(
    saver: AsyncOpenPostgresCheckpointer,
    age: timedelta,
    *,
    keep_last: int = 1,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    max_threads: int = 100,
    after_thread: str | None = None,
) -> AgeSweepReport:
    """Delete the checkpoints older than `age` of every thread, idle or in use, as
    [`aprune_older_than`][open_postgres_checkpointer.ext.aprune_older_than] does for the threads
    it is given: see there for what is kept and for runs beside it.

    Unlike `asweep_expired` and `asweep_thin`, it does not look at when a thread was last
    written, so it also bounds the history of a thread in daily use. It never deletes a whole
    thread: the latest `keep_last` root checkpoints stay whatever their age.

    A thread whose prune fails is counted and the call goes on. A lost connection, an error
    outside a thread's prune and a statement cancelled with `pg_cancel_backend` are raised:
    what was pruned stays pruned, and calling again is safe. Only the server's message tells
    such a cancel from a `statement_timeout`, so where `lc_messages` translates it, a
    `statement_timeout` is raised as well.

    One call visits at most `max_threads` threads, in `thread_id` order, whether or not they
    have anything to delete. To cover them all:

    ```python
    report = await asweep_older_than(saver, age)
    while report.more:
        report = await asweep_older_than(saver, age, after_thread=report.last_thread_id)
    ```

    Not visited: a thread `langgraph-checkpoint-postgres` created after `setup()` ran and this
    saver never wrote to, until `aseed_thread_heads` has run; and a thread with no root
    checkpoint.

    Args:
        saver: Checkpointer whose database to prune.
        age: Delete checkpoints older than this.
        keep_last: Checkpoints to keep per namespace whatever their age, at least 1.
        filter: Only threads whose latest root checkpoint's metadata contains it (`@>`),
            as `alist_threads` matches.
        max_threads: Most threads to visit in this call.
        after_thread: Start after this thread: the last call's `last_thread_id`.

    Raises:
        ValueError: `age` is negative, or `keep_last` or `max_threads` is below 1.
    """
    _check(age, keep_last)
    if max_threads < 1:
        msg = f"max_threads must be at least 1; got {max_threads!r}"
        raise ValueError(msg)
    # One extra tells whether more wait.
    rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
        _ext_sql.AGE_SWEEP_THREADS_SQL,
        {
            "after_thread": after_thread,
            "filter": Jsonb(filter or {}),  # every metadata object contains {}
            "limit": _core_sql.one_more(max_threads),
        },
    )
    picked = [row["thread_id"] for row in rows[:max_threads]]
    report = await sweep_threads(saver, picked, age, keep_last=keep_last)
    return replace(report, more=len(rows) > max_threads)


def sweep_older_than(
    saver: OpenPostgresCheckpointer,
    age: timedelta,
    *,
    keep_last: int = 1,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- list's name
    max_threads: int = 100,
    after_thread: str | None = None,
) -> AgeSweepReport:
    """[`asweep_older_than`][open_postgres_checkpointer.ext.asweep_older_than] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        asweep_older_than(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            age,
            keep_last=keep_last,
            filter=filter,
            max_threads=max_threads,
            after_thread=after_thread,
        )
    )
