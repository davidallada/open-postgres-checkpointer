"""List threads newest first by their latest root checkpoint, filtered by metadata containment.

Reads no stored channel values, so it requires neither a serde nor a compiled graph.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, LiteralString

from psycopg.types.json import Jsonb

from open_postgres_checkpointer import _sql
from open_postgres_checkpointer._twins import iterate_twin

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable, Iterator

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointMetadata
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


@dataclass(frozen=True, slots=True)
class ThreadInfo:
    """A thread as [`alist_threads`][open_postgres_checkpointer.alist_threads] lists it: its
    latest root checkpoint."""

    config: RunnableConfig
    """`thread_id`, `checkpoint_ns` (`""`) and `checkpoint_id` of that checkpoint;
    carries no optimistic-concurrency token, so passing it to a graph will not trigger
    [`ThreadConflictError`][open_postgres_checkpointer.ThreadConflictError]."""
    metadata: CheckpointMetadata
    """That checkpoint's metadata, as `graph.aget_state(thread).metadata` shows it."""
    created_at: str
    """That checkpoint's `ts`."""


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


def _cursor(before: RunnableConfig) -> dict[str, Any]:
    """The `_sql.LIST_THREADS_AFTER` parameters that continue after ``before``."""
    cursor = before.get("configurable")
    if (
        not isinstance(cursor, Mapping)
        or not isinstance(cursor.get("thread_id"), str)
        or not isinstance(cursor.get("checkpoint_id"), str)
        or not cursor["checkpoint_id"]
    ):
        keys = sorted(cursor.keys()) if isinstance(cursor, Mapping) else None
        msg = (
            "before must be a ThreadInfo.config with string configurable.thread_id "
            f"and non-empty configurable.checkpoint_id (configurable keys: {keys!r})"
        )
        raise ValueError(msg)
    return {"after_id": cursor["checkpoint_id"], "after_thread": cursor["thread_id"]}


async def alist_threads(
    saver: AsyncOpenPostgresCheckpointer,
    *,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> AsyncIterator[ThreadInfo]:
    """Yield threads newest first by their latest root checkpoint, in one-statement pages.

    A thread is listed when it has a root-namespace checkpoint; subgraph namespaces are
    never listed and never change a thread's place. Its entry is its latest root
    checkpoint (the highest `checkpoint_id`, as LangGraph reads "latest"), listed only
    when that checkpoint's metadata contains `filter` (`@>`, matching `alist`).
    Checkpoint metadata holds the keys a run passed in config `metadata` and
    `configurable`, so a key the application filters on must be passed on every run: a
    thread whose latest checkpoint lacks it is not listed. Threads written by
    `langgraph-checkpoint-postgres` list the same way. Ties on `checkpoint_id`
    (`acopy_thread` preserves ids, so a copy lists beside its source) are ordered by
    `thread_id` descending.

    Each page is its own statement, so pages are not one snapshot: a thread written while
    the caller pages moves above the cursor and is not listed again in that pass (or, if
    not yet listed, is missed). A thread whose newest root checkpoint is deleted while
    the caller pages (`adelete_for_runs`, or a delete by other tooling) can be listed
    again under an older checkpoint; callers that need each thread once should dedupe by
    `thread_id`. A thread with many root checkpoints newer than the page's last entry
    costs one probe each, so an unfiltered page behind a busy thread reads more than its
    own rows.

    Args:
        saver: Checkpointer whose database to query.
        filter: JSONB containment filter (`@>`) applied to each thread's latest root
            checkpoint metadata.
        before: A [`ThreadInfo.config`][open_postgres_checkpointer.ThreadInfo.config]
            from an earlier call; listing continues after it.
        limit: Maximum number of threads to yield.

    Raises:
        ValueError: `before` lacks a valid `configurable.thread_id` or
            `configurable.checkpoint_id`.
    """
    # 1. Build the statements. Every page after the first starts after a cursor: the
    # last listed thread's (checkpoint_id, thread_id).
    wheres: list[LiteralString] = []
    params: dict[str, Any] = {}
    if filter:
        wheres.append("metadata @> %(filter)s")
        params["filter"] = Jsonb(filter)
    rest = _sql.list_threads_sql(" AND ".join([*wheres, _sql.LIST_THREADS_AFTER]))

    # 2. With ``before``, the first page also starts after a cursor: ``before``'s.
    if before is None:
        first = _sql.list_threads_sql(" AND ".join(wheres) or "TRUE")
    else:
        first = rest
        params |= _cursor(before)

    # 3. Read page by page. ``load`` is async only because the pager awaits it: alist's
    # load decodes values on the codec thread, but a thread's entry holds no value.
    async def load(rows: Iterable[DictRow]) -> list[ThreadInfo]:
        return [ThreadInfo(**_thread_fields(row)) for row in rows]

    def after(info: ThreadInfo) -> dict[str, Any]:
        """The next page's cursor: the page's last thread."""
        last = info.config.get("configurable", {})
        return {"after_id": last["checkpoint_id"], "after_thread": last["thread_id"]}

    async for info in saver._paged(  # pyright: ignore[reportPrivateUsage] -- alist's pager
        first,
        rest,
        params,
        limit,
        load,
        after,
        fetch=saver._fetch,  # pyright: ignore[reportPrivateUsage]
    ):
        yield info


def list_threads(
    saver: OpenPostgresCheckpointer,
    *,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> Iterator[ThreadInfo]:
    """[`alist_threads`][open_postgres_checkpointer.alist_threads] for the sync saver."""
    return iterate_twin(saver, alist_threads, filter=filter, before=before, limit=limit)
