"""Fork a thread from a specific root checkpoint into a new thread."""

from __future__ import annotations

from typing import TYPE_CHECKING

from open_postgres_checkpointer._twins import run_twin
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
    include_history: bool = True,
) -> None:
    """Create a new thread branched from `checkpoint_id` of `source_thread_id`.

    Copies the root parent chain from `checkpoint_id` back to the root checkpoint in one
    snapshot statement, dropping any checkpoints newer than `checkpoint_id` and any
    sibling branches. Copies patches as patches (with their base rows) and carries full
    `DeltaChannel` ancestor chains, with one exception: the chain ends at a parent whose ID is
    higher than `checkpoint_id`, as a host whose clock is behind leaves one, because the fork
    would go on from that parent. A `DeltaChannel` then holds only the updates since. When `include_subgraphs=True` (default), also copies
    each subgraph checkpoint that a copied root checkpoint started, in every namespace
    and at every depth, with that checkpoint's own ancestors in its namespace. A
    subgraph checkpoint names the root checkpoint its task ran from; when that one was
    never stored (`durability="exit"`), it belongs to the first stored root checkpoint
    after it, which is its run's. Gives `target_thread_id` a fresh head row at
    `checkpoint_id` under a new generation. Under `durability="exit"`, a later run
    stores its `DeltaChannel` writes on the checkpoint it started from, so forking at
    that checkpoint copies them as pending writes; LangGraph re-snapshots the channel on
    resume, so the forked graph state is unaffected.

    With `include_history=False` the fork starts at `checkpoint_id` and holds no older
    checkpoint than a run needs to go on from there: `checkpoint_id` with its values and
    pending writes, the latest checkpoint of each subgraph with a history of its own, those
    of the subgraph calls `checkpoint_id` itself started (an interrupted one resumes), and
    the ancestors each of these replays a `DeltaChannel` from. A copied checkpoint whose
    parent is not copied has no parent, as after
    [`aprune`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aprune].

    A fork at a checkpoint whose interrupt was already answered copies the old answer, so
    ``Command(resume=...)`` on the fork returns that one. To be asked again, call
    ``await graph.ainvoke(None, config)`` first, with the fork's ``thread_id`` and the
    ``checkpoint_id`` in ``config``.

    Args:
        saver: Checkpointer whose database to fork within.
        source_thread_id: Existing thread ID to branch from.
        target_thread_id: New, unoccupied thread ID to create.
        checkpoint_id: Root-namespace checkpoint ID in `source_thread_id` to fork at.
        include_subgraphs: Whether to include subgraph checkpoints started from copied
            root checkpoints (default `True`).
        include_history: Whether to copy the checkpoints before `checkpoint_id` (default
            `True`), or only what continuing from it needs.

    Raises:
        ValueError: `target_thread_id` already has rows (including from a racing fork or put).
        LookupError: `checkpoint_id` does not exist in `source_thread_id`'s root namespace.
        CheckpointerError: `rehydrate` has turned patching off while rows in the forked
            lineage still use this saver's format.
    """
    (missing,) = await saver._copy_rows(  # pyright: ignore[reportPrivateUsage]
        _ext_sql.FORK_THREAD_SQL
        if include_history
        else _ext_sql.FORK_THREAD_SHALLOW_SQL,
        source_thread_id,
        target_thread_id,
        "fork_thread",
        checkpoint_id=str(checkpoint_id),
        include_subgraphs=include_subgraphs,
        thread_id=str(source_thread_id),
    )
    if missing:
        msg = (
            f"checkpoint {checkpoint_id!r} was not found in root namespace of "
            + f"thread {source_thread_id!r}; fork_thread wrote nothing"
        )
        raise LookupError(msg)


def fork_thread(
    saver: OpenPostgresCheckpointer,
    source_thread_id: str,
    target_thread_id: str,
    *,
    checkpoint_id: str,
    include_subgraphs: bool = True,
    include_history: bool = True,
) -> None:
    """[`afork_thread`][open_postgres_checkpointer.ext.afork_thread] for the sync saver."""
    run_twin(
        saver,
        afork_thread,
        source_thread_id,
        target_thread_id,
        checkpoint_id=checkpoint_id,
        include_subgraphs=include_subgraphs,
        include_history=include_history,
    )
