"""Thin the history of idle threads, keeping each thread's latest checkpoints."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from psycopg import DataError, Error
from psycopg.errors import (
    DeadlockDetected,
    ForeignKeyViolation,
    RestrictViolation,
    SerializationFailure,
)
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer._errors import timed_out
from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

_log = logging.getLogger(__name__)


async def prune_each(
    thread_ids: Sequence[str],
    prune: Callable[[str], Awaitable[object]],
    warn: Callable[[str, Error], None],
) -> list[str]:
    """``prune`` (or delete) each thread, going on past one that fails for a reason of its own.
    Returns the threads that did not. One per call: a prune of several stops at the first that
    fails.

    ``warn`` is called for one that can fail on every pass, unlike one that another
    transaction changed meanwhile: a stored value Postgres cannot read, a statement or lock
    timeout that a long history or a held row runs into, and a foreign key. That is a key of
    the application's own table, or now and then ours, when a put meanwhile stored a patch
    against a value the prune deletes: the error names the constraint."""
    pruned: list[str] = []
    for thread_id in thread_ids:
        try:
            await prune(thread_id)
        except (SerializationFailure, DeadlockDetected):
            continue
        except Error as e:
            # Postgres 18 raises RestrictViolation for a key with ON DELETE RESTRICT
            lasting = (DataError, ForeignKeyViolation, RestrictViolation)
            if not (isinstance(e, lasting) or timed_out(e)):
                raise
            warn(thread_id, e)
            continue
        pruned.append(thread_id)
    return pruned


@dataclass(frozen=True, slots=True)
class ThinReport:
    """What one [`asweep_thin`][open_postgres_checkpointer.ext.asweep_thin] call did."""

    thread_ids: tuple[str, ...]
    """Threads pruned, in `thread_id` order. One whose every checkpoint is the latest of a
    run lost nothing and is named all the same."""
    failed: int
    """Threads left as they were: a writer changed the thread or a delete of it ran meanwhile
    (see `aprune`), a foreign key of a table of your own refers to a checkpoint the prune
    deletes, the prune ran into the server's `statement_timeout` or `lock_timeout`, or a
    checkpoint's `v` is not a number. The last four are also logged as a warning, since they
    can fail on every pass. The next pass tries them all again. A prune cancelled on the
    server (`pg_cancel_backend`) is not counted: it ends the pass."""
    more: bool
    """Whether more threads were found than the call's `max_threads`."""
    last_thread_id: str | None
    """The last thread this call reached, pruned or failed; pass it as `after_thread` to go
    on while `more` is true. `None` when it found none."""


async def asweep_thin(
    saver: AsyncOpenPostgresCheckpointer,
    idle_for: timedelta,
    *,
    keep_last: int,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    max_threads: int = 100,
    after_thread: str | None = None,
) -> ThinReport:
    """Prune each thread that `asweep_expired` counts as idle for `idle_for`, on the
    database's clock, down to its latest `keep_last` checkpoints.

    Each thread goes as `saver.aprune([thread_id], keep_last=keep_last)` does, in its own
    transaction: per namespace it keeps the latest `keep_last` checkpoints, the latest of
    each run, and what those read. The latest state stays whole, so the thread can go on.
    Thinning is not activity: `asweep_expired` still deletes the thread when it would have.

    A thread with at most `keep_last` checkpoints in every namespace is not picked, so a
    pass costs little once the idle threads are thinned. A thinned thread that keeps more,
    for its runs or its `DeltaChannel` history, is pruned again by every pass and loses
    nothing. Left alone, as `asweep_expired` leaves it: a thread with a root checkpoint
    newer than its head, which `langgraph-checkpoint-postgres` wrote.

    A thread a run resumes after this call picked it is thinned all the same, which is
    safe for a run appending to it, but not for one forking or replaying from an old
    checkpoint (see `aprune`).

    A thread whose prune fails is counted and the call goes on, as in
    [`asweep_older_than`][open_postgres_checkpointer.ext.asweep_older_than]: see there for the
    errors that are raised instead.

    One call prunes at most `max_threads` threads, in `thread_id` order. To cover them all:

    ```python
    report = await asweep_thin(saver, idle_for, keep_last=5)
    while report.more:
        report = await asweep_thin(
            saver, idle_for, keep_last=5, after_thread=report.last_thread_id
        )
    ```

    Args:
        saver: Checkpointer whose database to thin.
        idle_for: How long a thread must have gone without a put.
        keep_last: Checkpoints to keep per namespace, at least 1.
        filter: Only threads whose latest root checkpoint's metadata contains it (`@>`),
            as `alist_threads` matches.
        max_threads: Most threads to prune in this call.
        after_thread: Start after this thread: the last call's `last_thread_id`.

    Raises:
        ValueError: `idle_for` is negative, or `keep_last` or `max_threads` is below 1.
    """
    if idle_for < timedelta(0):
        msg = f"idle_for must be non-negative; got {idle_for!r}"
        raise ValueError(msg)
    for name, value in (("keep_last", keep_last), ("max_threads", max_threads)):
        if value < 1:
            msg = f"{name} must be at least 1; got {value!r}"
            raise ValueError(msg)
    # 1. Pick the threads. One extra tells whether more wait.
    rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
        _ext_sql.THIN_CANDIDATES_FIRST_SQL
        if after_thread is None
        else _ext_sql.THIN_CANDIDATES_SQL,
        {
            "idle_for": idle_for,
            "keep_last": keep_last,
            "filter": Jsonb(filter or {}),  # every metadata object contains {}
            "after_thread": after_thread,
            "limit": _core_sql.one_more(max_threads),
        },
    )
    picked = [row["thread_id"] for row in rows[:max_threads]]
    # 2. Prune them.
    pruned = await prune_each(
        picked,
        lambda thread_id: saver.aprune([thread_id], keep_last=keep_last),
        lambda thread_id, e: _log.warning(
            "thread %r was not thinned: %s", thread_id, e
        ),
    )
    return ThinReport(
        thread_ids=tuple(pruned),
        failed=len(picked) - len(pruned),
        more=len(rows) > max_threads,
        last_thread_id=picked[-1] if picked else None,
    )


def sweep_thin(
    saver: OpenPostgresCheckpointer,
    idle_for: timedelta,
    *,
    keep_last: int,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- list's name
    max_threads: int = 100,
    after_thread: str | None = None,
) -> ThinReport:
    """[`asweep_thin`][open_postgres_checkpointer.ext.asweep_thin] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        asweep_thin(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            idle_for,
            keep_last=keep_last,
            filter=filter,
            max_threads=max_threads,
            after_thread=after_thread,
        )
    )
