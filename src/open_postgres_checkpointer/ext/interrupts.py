"""Which threads wait on an interrupt, and the status of threads the caller names."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, LiteralString, cast

from psycopg.types.json import Jsonb

from open_postgres_checkpointer import _patch
from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext.reads import (
    _unique,  # pyright: ignore[reportPrivateUsage]
)
from open_postgres_checkpointer.listing import ThreadInfo

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from langchain_core.runnables import RunnableConfig
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


@dataclass(frozen=True, slots=True)
class InterruptedThread(ThreadInfo):
    """A thread waiting on an interrupt, as
    [`alist_interrupted_threads`][open_postgres_checkpointer.ext.alist_interrupted_threads]
    lists it."""

    interrupts: tuple[Any, ...]
    """The `langgraph.types.Interrupt` objects waiting for an answer, in no particular order:
    those of `graph.aget_state(thread).interrupts`, and two kinds that `aget_state` leaves
    out though each can be answered by its `id`: one raised in a node's error handler, and
    those of parallel `@task` calls beyond the one their caller waits for."""


@dataclass(frozen=True, slots=True)
class ThreadStatus(ThreadInfo):
    """What a thread's latest root checkpoint says about it, as
    [`aget_thread_statuses`][open_postgres_checkpointer.ext.aget_thread_statuses] reads it."""

    interrupted: bool
    """Whether an interrupt waits for an answer, as
    [`alist_interrupted_threads`][open_postgres_checkpointer.ext.alist_interrupted_threads]
    decides it. It stays true after the answer was sent until the node that asked finishes."""
    errored: bool
    """Whether a task of that checkpoint recorded an error: some task of
    `graph.aget_state(thread).tasks` has an `error`. A failed `@task` whose caller caught the
    error does not count. It stays true while the task is retried, until the thread's next
    checkpoint. Can be true together with `interrupted`."""


def _thread_fields(row: DictRow) -> dict[str, Any]:
    """The `ThreadInfo` fields of ``row``."""
    return {
        "config": {
            "configurable": {
                "thread_id": row["thread_id"],
                "checkpoint_ns": "",
                "checkpoint_id": row["checkpoint_id"],
            }
        },
        "metadata": row["metadata"],
        "created_at": row["created_at"],
    }


def _cursor(config: RunnableConfig) -> dict[str, Any]:
    """The `_core_sql.LIST_THREADS_AFTER` parameters that continue after ``config``."""
    configurable: Mapping[str, Any] = config.get("configurable", {})
    thread_id = configurable.get("thread_id")
    checkpoint_id = configurable.get("checkpoint_id")
    if (
        not isinstance(thread_id, str)
        or not isinstance(checkpoint_id, str)
        or not checkpoint_id
    ):
        msg = (
            "before must be a listed thread's config, with a string configurable.thread_id "
            f"and a non-empty configurable.checkpoint_id (configurable keys: {sorted(configurable)!r})"
        )
        raise ValueError(msg)
    return {"after_id": checkpoint_id, "after_thread": thread_id}


async def alist_interrupted_threads(
    saver: AsyncOpenPostgresCheckpointer,
    *,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> AsyncIterator[InterruptedThread]:
    """Yield the threads waiting on an `interrupt()`, newest first, with their interrupts.

    A thread is listed when a task of its latest root checkpoint raised an interrupt and has
    not finished since: when `graph.aget_state(thread).interrupts` is not empty, also for an
    interrupt raised in a subgraph or a `@task`. An interrupt raised in a node's error handler
    counts too, though `aget_state` leaves it out. Order, `filter`, `before` and paging are those of
    [`alist_threads`][open_postgres_checkpointer.alist_threads].

    What the tables cannot tell:

    - A thread stopped by a static breakpoint (`interrupt_before`, `interrupt_after`) stores
      nothing that says so and is not listed.
    - A thread whose interrupt was answered stays listed until the node that asked finishes,
      so a run may be resuming it already.

    Cost: no index finds waiting threads, so a page looks at every root checkpoint from its
    start down to its last entry, and one that finds fewer than `limit` looks at all the
    older ones. To bound the work instead of the entries, read a page of `alist_threads`
    and pass its thread IDs to
    [`aget_thread_statuses`][open_postgres_checkpointer.ext.aget_thread_statuses].

    Args:
        saver: Checkpointer whose database to query.
        filter: JSONB containment filter (`@>`) applied to each thread's latest root
            checkpoint metadata.
        before: The `config` of an entry from an earlier call; listing continues after it.
        limit: Maximum number of threads to yield.

    Raises:
        ValueError: `before` lacks a valid `configurable.thread_id` or
            `configurable.checkpoint_id`.
    """
    wheres: list[LiteralString] = []
    params: dict[str, Any] = {}
    if filter:
        wheres.append("c.metadata @> %(filter)s")
        params["filter"] = Jsonb(filter)
    rest = _ext_sql.interrupted_threads_sql(
        " AND ".join([*wheres, _core_sql.LIST_THREADS_AFTER])
    )
    if before is None:
        first = _ext_sql.interrupted_threads_sql(" AND ".join(wheres) or "TRUE")
    else:
        first = rest
        params |= _cursor(before)

    def decode(rows: list[DictRow]) -> list[InterruptedThread]:
        threads: list[InterruptedThread] = []
        for row in rows:
            interrupts: list[Any] = []
            for typ, blob, called in row["interrupts"]:
                value: Any = saver.serde.loads_typed(
                    _patch.decode(typ.decode(), blob, None, "interrupt")
                )
                asked = (
                    cast("Sequence[Any]", value)
                    if isinstance(value, Sequence)
                    else [value]
                )
                if called == b"true":  # its caller usually asks the same
                    listed = {i.id for i in interrupts}
                    asked = [i for i in asked if i.id not in listed]
                interrupts.extend(asked)
            threads.append(
                InterruptedThread(**_thread_fields(row), interrupts=tuple(interrupts))
            )
        return threads

    async def load(rows: list[DictRow]) -> list[InterruptedThread]:
        # Not the codec thread, as in `aget_latest_tuples`.
        return await asyncio.to_thread(decode, rows)

    async for thread in saver._paged(  # pyright: ignore[reportPrivateUsage] -- alist's pager
        first,
        rest,
        params,
        limit,
        load,
        lambda thread: _cursor(thread.config),
        fetch=saver._fetch,  # pyright: ignore[reportPrivateUsage]
    ):
        yield thread


def list_interrupted_threads(
    saver: OpenPostgresCheckpointer,
    *,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> Iterator[InterruptedThread]:
    """[`alist_interrupted_threads`][open_postgres_checkpointer.ext.alist_interrupted_threads]
    for the sync saver."""
    return saver._iterate(  # pyright: ignore[reportPrivateUsage] -- runs on the saver's loop
        alist_interrupted_threads(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            filter=filter,
            before=before,
            limit=limit,
        )
    )


async def aget_thread_statuses(
    saver: AsyncOpenPostgresCheckpointer, thread_ids: Sequence[str]
) -> dict[str, ThreadStatus]:
    """Read whether each thread in `thread_ids` waits on an interrupt or recorded an error,
    in one round trip and without decoding a stored value.

    Threads with no root checkpoint are omitted from the returned mapping. The tables do not
    record whether a run is active, whether a thread is done, or that it stopped at a static
    breakpoint (`interrupt_before`, `interrupt_after`): a thread with neither flag may be any
    of these. `graph.aget_state(thread).next` tells a stopped thread from a finished one.

    Args:
        saver: Checkpointer whose database to query.
        thread_ids: Thread IDs to read.

    Raises:
        TypeError: `thread_ids` is a bare string.
    """
    unique = _unique(thread_ids, "thread_ids", "thread IDs")
    if not unique:
        return {}
    rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
        _ext_sql.THREAD_STATUSES_SQL, {"thread_ids": unique, "checkpoint_ns": ""}
    )
    by_thread = {
        row["thread_id"]: ThreadStatus(
            **_thread_fields(row),
            interrupted=row["interrupted"],
            errored=row["errored"],
        )
        for row in rows
    }
    return {tid: by_thread[tid] for tid in unique if tid in by_thread}


def get_thread_statuses(
    saver: OpenPostgresCheckpointer, thread_ids: Sequence[str]
) -> dict[str, ThreadStatus]:
    """[`aget_thread_statuses`][open_postgres_checkpointer.ext.aget_thread_statuses] for the
    sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aget_thread_statuses(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            thread_ids,
        )
    )
