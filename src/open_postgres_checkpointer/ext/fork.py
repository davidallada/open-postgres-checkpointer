"""Fork a thread from a specific root checkpoint into a new thread."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from psycopg.errors import UniqueViolation
from psycopg.rows import tuple_row

from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer._errors import CheckpointerError
from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


async def afork_thread(
    saver: AsyncOpenPostgresCheckpointer,
    source_thread_id: str,
    target_thread_id: str,
    *,
    checkpoint_id: str,
    include_subgraphs: bool = True,
) -> None:
    """Create a new thread branched from `checkpoint_id` of `source_thread_id`.

    Copies the root parent chain from `checkpoint_id` back to the root checkpoint in one
    snapshot statement, dropping any checkpoints newer than `checkpoint_id` and any
    sibling branches. Copies patches as patches (with their base rows) and carries full
    `DeltaChannel` ancestor chains. When `include_subgraphs=True` (default), also copies
    each subgraph checkpoint that a copied root checkpoint started, in every namespace
    and at every depth, with that checkpoint's own ancestors in its namespace. A
    subgraph checkpoint names the root checkpoint its task ran from; when that one was
    never stored (`durability="exit"`), it belongs to the first stored root checkpoint
    after it, which is its run's. Gives `target_thread_id` a fresh head row at
    `checkpoint_id` under a new generation. Under `durability="exit"`, a later run
    stores its `DeltaChannel` writes on the checkpoint it started from, so forking at
    that checkpoint copies them as pending writes; LangGraph re-snapshots the channel on
    resume, so the forked graph state is unaffected.

    Args:
        saver: Checkpointer whose database to fork within.
        source_thread_id: Existing thread ID to branch from.
        target_thread_id: New, unoccupied thread ID to create.
        checkpoint_id: Root-namespace checkpoint ID in `source_thread_id` to fork at.
        include_subgraphs: Whether to include subgraph checkpoints started from copied
            root checkpoints (default `True`).

    Raises:
        ValueError: `target_thread_id` already has rows (including from a racing fork or put).
        LookupError: `checkpoint_id` does not exist in `source_thread_id`'s root namespace.
        CheckpointerError: `rehydrate` has turned patching off while rows in the forked
            lineage still use this saver's format.
    """
    params = {
        "source": str(source_thread_id),
        "target": str(target_thread_id),
        "checkpoint_id": str(checkpoint_id),
        "include_subgraphs": include_subgraphs,
    }
    target_exists_msg = (
        f"thread {target_thread_id!r} already exists; fork_thread wrote nothing"
    )
    async with saver._connection() as conn:  # pyright: ignore[reportPrivateUsage]
        try:
            async with conn.transaction(), conn.cursor(row_factory=tuple_row) as cur:
                await cur.execute(_core_sql.COPY_LOCK_SQL, params)
                await cur.execute(_ext_sql.FORK_THREAD_SQL, params)
                occupied, missing, refused, copied = cast(
                    "tuple[bool, bool, bool, int]", await cur.fetchone()
                )
                if not (occupied or missing or refused):
                    await cur.execute(_core_sql.COPY_TARGET_ROWS_SQL, params)
                    (target_rows,) = cast("tuple[int]", await cur.fetchone())
                    if target_rows != copied:
                        raise ValueError(target_exists_msg)
        except UniqueViolation as e:
            raise ValueError(target_exists_msg) from e
    if occupied:
        raise ValueError(target_exists_msg)
    if missing:
        msg = (
            f"checkpoint {checkpoint_id!r} was not found in root namespace of "
            + f"thread {source_thread_id!r}; fork_thread wrote nothing"
        )
        raise LookupError(msg)
    if refused:
        saver._turn_patching_off()  # pyright: ignore[reportPrivateUsage]
        msg = (
            f"thread {source_thread_id!r} still holds rows in this saver's format "
            + "(patches, compressed values or compressed pending writes), but "
            + "rehydrate has turned patching off; fork_thread wrote nothing. Run "
            + "rehydrate to the end first."
        )
        raise CheckpointerError(msg)


def fork_thread(
    saver: OpenPostgresCheckpointer,
    source_thread_id: str,
    target_thread_id: str,
    *,
    checkpoint_id: str,
    include_subgraphs: bool = True,
) -> None:
    """[`afork_thread`][open_postgres_checkpointer.ext.afork_thread] for the sync saver."""
    saver._run(  # pyright: ignore[reportPrivateUsage]
        afork_thread(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            source_thread_id,
            target_thread_id,
            checkpoint_id=checkpoint_id,
            include_subgraphs=include_subgraphs,
        )
    )
