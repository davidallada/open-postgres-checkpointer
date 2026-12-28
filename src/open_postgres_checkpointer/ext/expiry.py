"""Give single threads an expiry period of their own (ADR-0106)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from open_postgres_checkpointer._twins import run_twin
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext._arguments import distinct, non_negative

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import timedelta

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


async def aset_expiry(
    saver: AsyncOpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    idle_for: timedelta | None,
) -> list[str]:
    """Give each of `thread_ids` an expiry period of its own, and return the threads that now
    have it, in the order given.

    `asweep_expired` and `aarchive_expired` then judge such a thread by this period instead of
    the `idle_for` they are called with, whether it is shorter or longer. `timedelta.max` keeps
    a thread for good, and `None` takes its period away again. Nothing is deleted before one of
    the two is called, and a call with a `filter` still takes only threads that match it.

    The period counts from where `asweep_expired` counts, on the database's clock. Setting it
    is not a write: a thread that has been idle for two days and gets a period of one day goes
    with the next sweep. As there, it should exceed the longest run.

    **Call it after the thread's first save.** The period is stored in the thread's head row,
    so a thread without one is not reached and is missing from the returned list: one that does
    not exist yet or was deleted, or one that `langgraph-checkpoint-postgres` created after
    `setup()` and this saver never wrote to
    ([`aseed_thread_heads`][open_postgres_checkpointer.ext.aseed_thread_heads] gives those a
    head row).

    The period goes with the thread when this saver deletes it. A copy, a fork and an import
    start without one, and a bundle does not hold it. `delete_thread` of
    `langgraph-checkpoint-postgres` leaves the head row, and with it the period, to a thread
    created later under the same ID. Only `asweep_expired` and `aarchive_expired` go by it:
    `asweep_thin`, `asweep_older_than` and every delete or prune that names its threads take no
    notice.

    It is safe beside a run: no token becomes stale, and a put waits at most for one small
    update. A sweep that has picked the thread checks the period again before it deletes. The
    call itself waits for a put, a delete or `compact` that is working on the thread. Each
    thread is updated on its own, so after an error or a cancelled call the threads before it
    have the period; call it again. In a transaction of yours (`saver.on_connection`) it is
    part of that, and puts to these threads wait until it ends.

    Args:
        saver: Checkpointer whose database holds the threads.
        thread_ids: Threads to set it for.
        idle_for: How long each may go without a put, `timedelta.max` for ever, or `None` for
            the period the sweep is called with.

    Raises:
        TypeError: `thread_ids` is a single string.
        ValueError: `idle_for` is negative.
    """
    unique = distinct(thread_ids, "thread_ids", "thread IDs")
    if idle_for is not None:
        non_negative("idle_for", idle_for)
    # One statement each: an update that waits for a put then holds no other thread's row,
    # which a put on that thread would have to wait for.
    return [
        thread_id
        for thread_id in unique
        if await saver._fetch(  # pyright: ignore[reportPrivateUsage]
            _ext_sql.SET_EXPIRY_SQL, {"thread_id": thread_id, "idle_for": idle_for}
        )
    ]


def set_expiry(
    saver: OpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    idle_for: timedelta | None,
) -> list[str]:
    """[`aset_expiry`][open_postgres_checkpointer.ext.aset_expiry] for the sync saver."""
    return run_twin(saver, aset_expiry, thread_ids, idle_for)
