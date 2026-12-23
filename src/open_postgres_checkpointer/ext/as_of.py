"""The checkpoint a thread had at a given time (ADR-0064)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from open_postgres_checkpointer import aio
from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from datetime import datetime

    from langchain_core.runnables import RunnableConfig

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


async def aget_checkpoint_at(
    saver: AsyncOpenPostgresCheckpointer,
    config: RunnableConfig,
    at: datetime,
) -> RunnableConfig | None:
    """The config of the newest checkpoint a thread had at the time `at`, or None when its
    first one is later. Pass it to `graph.aget_state` or `aget_tuple` to see the thread as
    it was, or its `checkpoint_id` to
    [`afork_thread`][open_postgres_checkpointer.ext.afork_thread].

    A checkpoint's time is its `ts`, which `graph.aget_state` shows as `created_at`: the
    clock of the process that ran the graph, to the microsecond. One created exactly at `at`
    counts. "Newest" is the highest `checkpoint_id`, as LangGraph reads "latest", so in a
    thread with several branches it is the branch written last before `at`.

    Only checkpoints still stored are considered: after a prune the answer can be an older
    checkpoint than the thread had, or None. A copied, forked or imported thread keeps its
    source's ids and times, so it also answers for times before it was made.

    It reads the row of every checkpoint newer than `at`, but not the tables of channel
    values and pending writes, so a time far back in a
    long thread costs more than a recent one.

    Args:
        saver: Checkpointer whose database to query.
        config: Config naming `configurable.thread_id` and optionally `checkpoint_ns` (by
            default `""`, the graph's own checkpoints). A `checkpoint_id` is ignored.
        at: The time, with a time zone.

    Raises:
        ValueError: `at` has no time zone.
    """
    if at.utcoffset() is None:
        msg = f"at must have a time zone; got {at!r}"
        raise ValueError(msg)
    configurable = config.get("configurable", {})
    thread_id: str = configurable["thread_id"]
    checkpoint_ns: str = configurable.get("checkpoint_ns", "")
    rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
        _ext_sql.CHECKPOINT_AT_SQL,
        {"thread_id": thread_id, "checkpoint_ns": checkpoint_ns, "at": at},
    )
    if not rows:
        return None
    checkpoint_id: str = rows[0]["checkpoint_id"]
    found = {
        "thread_id": thread_id,
        "checkpoint_ns": checkpoint_ns,
        "checkpoint_id": checkpoint_id,
    }
    if checkpoint_ns == "":  # as alist: only root checkpoints are fenced
        found[aio.HEAD_TOKEN_KEY] = aio._mint_head_token(  # pyright: ignore[reportPrivateUsage]
            thread_id, rows[0]["head_seq"] or 0, checkpoint_id
        )
    return {"configurable": found}


def get_checkpoint_at(
    saver: OpenPostgresCheckpointer,
    config: RunnableConfig,
    at: datetime,
) -> RunnableConfig | None:
    """[`aget_checkpoint_at`][open_postgres_checkpointer.ext.aget_checkpoint_at] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aget_checkpoint_at(saver._saver, config, at)  # pyright: ignore[reportPrivateUsage]
    )
