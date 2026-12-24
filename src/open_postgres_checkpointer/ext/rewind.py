"""Rewind a thread to an earlier root checkpoint, deleting everything saved after it."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from langgraph.checkpoint.base import get_checkpoint_id
from psycopg.errors import SerializationFailure
from psycopg.rows import tuple_row

from open_postgres_checkpointer import _connection
from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer._errors import CheckpointerError
from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


@dataclass(frozen=True, slots=True)
class RewindReport:
    """What one [`arewind_thread`][open_postgres_checkpointer.ext.arewind_thread] call
    deleted, or with `dry_run=True` would delete."""

    checkpoint_ids: tuple[str, ...]
    """The root checkpoints deleted, newest first."""
    subgraph_checkpoints: int
    """How many subgraph checkpoints were deleted."""


async def arewind_thread(
    saver: AsyncOpenPostgresCheckpointer,
    config: RunnableConfig,
    *,
    dry_run: bool = False,
) -> RewindReport:
    """Make the root checkpoint `config` names its thread's latest again, by deleting
    everything saved after it: undo the last turn, or edit a message and send it again.

    `config` is a checkpoint's own config, such as one from `aget_state_history`. The thread
    goes back to the moment that checkpoint was saved. In one transaction this deletes:

    - every root checkpoint with a newer id, on any branch: a thread's latest checkpoint is
      the one with the highest id, so a newer one left on another branch would be the latest;
    - every subgraph checkpoint saved after it, or started from it or a newer root
      checkpoint. A subgraph that keeps its own history (`checkpointer=True`) goes on from
      the latest checkpoint it had then;
    - their pending writes, and every stored value and patch no checkpoint left reads;
    - the pending writes of the checkpoint itself, and of a checkpoint such a subgraph goes
      on from when a deleted one followed it. They came after: a later run's input, the
      results, errors, interrupts and resume answers of the step that followed.

    So no task of the step after the checkpoint counts as run. On a checkpoint a turn ended
    at, the next message starts a new turn. On one with a step to run,
    `ainvoke(None, config)` runs that step's tasks again, and a node that asked with
    `interrupt()` asks again.

    A run that read the thread before the rewind is refused at its next root put or write
    with [`ThreadConflictError`][open_postgres_checkpointer.ThreadConflictError], whichever
    checkpoint it read. The fence does not cover a subgraph's puts and writes, nor a put
    without a token, so stop the thread's runs first; if one left something, rewind again.

    The thread's idle time for `asweep_expired` starts again. Rewinding to the latest
    checkpoint deletes only what came after it, its pending writes included.

    Args:
        saver: Checkpointer whose thread to rewind.
        config: Names the thread and the root checkpoint to rewind to (`thread_id` and
            `checkpoint_id`).
        dry_run: Report what a rewind would delete, and change nothing. It does the work and
            rolls it back, so a put to the thread waits for it as for a rewind.

    Raises:
        ValueError: `config` names no checkpoint, or a subgraph's.
        LookupError: the thread has no such root checkpoint.
        CheckpointerError: the thread was pruned, and the checkpoint's `DeltaChannel` values
            or a subgraph's own history can no longer be read as they were.
        psycopg.errors.SerializationFailure: a prune of the thread (`aprune`,
            `adelete_for_runs`) changed what the checkpoint reads meanwhile. A prune can fail
            with it too, when the rewind was first.
        psycopg.errors.DeadlockDetected: a prune of the thread ran at the same moment, or,
            rarely, this saver's first run on a thread only `langgraph-checkpoint-postgres`
            wrote.

    Whatever it raises, nothing was deleted, and a retry is safe.
    """
    configurable = config.get("configurable", {})
    thread_id = str(configurable["thread_id"])
    checkpoint_id = get_checkpoint_id(config)
    if configurable.get("checkpoint_ns"):
        msg = f"only a root checkpoint can be rewound to; got {configurable['checkpoint_ns']!r}"
        raise ValueError(msg)
    if not checkpoint_id:
        msg = "config names no checkpoint_id to rewind to"
        raise ValueError(msg)
    params: dict[str, Any] = {"thread_id": thread_id, "checkpoint_id": checkpoint_id}
    async with (
        saver._connection() as conn,  # pyright: ignore[reportPrivateUsage]
        _connection.read_committed(conn, force_rollback=dry_run),
        conn.cursor(row_factory=tuple_row) as cur,
    ):
        # 1. Lock the head row, as a delete does: every writer of ours needs it, so each has
        # committed before the next statement's snapshot, or waits for this transaction. A
        # thread with none is locked by its root checkpoints until it has one.
        async with _connection.one_round_trip(conn):
            await conn.execute(_ext_sql.REWIND_ROOTS_SQL, params)
            await conn.execute(_ext_sql.REWIND_HEAD_SQL, params)
            await cur.execute(_core_sql.DELETE_LOCK_SQL, {"thread_ids": [thread_id]})
        locked = await cur.fetchone() is not None
        # 2. Check the checkpoint, and hold what it reads against a prune.
        await cur.execute(_ext_sql.REWIND_HOLD_SQL, params)
        found, changed, incomplete = await cur.fetchone() or (False, False, False)
        if not (locked and found):
            msg = (
                f"checkpoint {checkpoint_id!r} was not found in root namespace of "
                + f"thread {thread_id!r}; rewind_thread deleted nothing"
            )
            raise LookupError(msg)
        if changed:
            msg = (
                f"a prune of thread {thread_id!r} ran meanwhile; rewind_thread deleted "
                + "nothing, and can be retried"
            )
            raise SerializationFailure(msg)
        if incomplete:
            msg = (
                f"thread {thread_id!r} was pruned: a DeltaChannel's values or a subgraph's "
                + f"own history at checkpoint {checkpoint_id!r} can no longer be read; "
                + "rewind_thread deleted nothing"
            )
            raise CheckpointerError(msg)
        # 3. Delete what was saved after it, and move the head to it.
        await cur.execute(_ext_sql.REWIND_DELETE_SQL, params)
        rows = await cur.fetchall()
        # 4. Delete the stored values no checkpoint left reads, by the rule a prune uses.
        kept = [(ns, i) for ns, i, deleted in rows if not deleted]
        await cur.execute(
            _core_sql.RETAIN_DELETE_SQL,
            {
                "thread_id": thread_id,
                "kept_ns": [ns for ns, _ in kept],
                "kept_ids": [i for _, i in kept],
                "calls": [],
            },
            prepare=False,
        )
    saver._base_cache.drop_threads({thread_id})  # pyright: ignore[reportPrivateUsage]
    gone = [(ns, i) for ns, i, deleted in rows if deleted]
    root = tuple(i for ns, i in gone if ns == "")
    return RewindReport(checkpoint_ids=root, subgraph_checkpoints=len(gone) - len(root))


def rewind_thread(
    saver: OpenPostgresCheckpointer,
    config: RunnableConfig,
    *,
    dry_run: bool = False,
) -> RewindReport:
    """[`arewind_thread`][open_postgres_checkpointer.ext.arewind_thread] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        arewind_thread(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            config,
            dry_run=dry_run,
        )
    )
