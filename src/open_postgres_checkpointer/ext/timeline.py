"""A thread's checkpoints without their values: ids, parents and metadata (ADR-0061)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, LiteralString

from langgraph.checkpoint.base import get_checkpoint_id
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import _sql, aio
from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointMetadata
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


@dataclass(frozen=True, slots=True)
class CheckpointInfo:
    """A checkpoint as [`alist_checkpoints`][open_postgres_checkpointer.ext.alist_checkpoints]
    lists it: everything `alist` returns for it except its values and pending writes."""

    config: RunnableConfig
    """The config `alist` returns for this checkpoint, with the optimistic-concurrency token
    of a root checkpoint. Pass it to a graph to run from this checkpoint."""
    parent_config: RunnableConfig | None
    """The parent checkpoint's config, or None when it has no parent."""
    metadata: CheckpointMetadata
    """This checkpoint's metadata."""
    created_at: str
    """This checkpoint's `ts`."""


def alist_config(
    thread_id: str, checkpoint_ns: str, checkpoint_id: str, head_seq: int | None
) -> RunnableConfig:
    """The config `alist` returns for a checkpoint. ``head_seq`` is the generation of the
    thread's head row, None when it has no such row."""
    found = {
        "thread_id": thread_id,
        "checkpoint_ns": checkpoint_ns,
        "checkpoint_id": checkpoint_id,
    }
    if checkpoint_ns == "":  # as alist: only root checkpoints are fenced
        found[aio.HEAD_TOKEN_KEY] = aio._mint_head_token(  # pyright: ignore[reportPrivateUsage]
            thread_id, head_seq or 0, checkpoint_id
        )
    return {"configurable": found}


def _entry(row: DictRow) -> CheckpointInfo:
    thread_id, checkpoint_ns = row["thread_id"], row["checkpoint_ns"]
    head_seq = row["head_seq"]
    parent_id: str | None = row["parent_checkpoint_id"]
    return CheckpointInfo(
        config=alist_config(thread_id, checkpoint_ns, row["checkpoint_id"], head_seq),
        parent_config=alist_config(thread_id, checkpoint_ns, parent_id, head_seq)
        if parent_id
        else None,
        metadata=row["metadata"],
        created_at=row["created_at"],
    )


async def alist_checkpoints(
    saver: AsyncOpenPostgresCheckpointer,
    config: RunnableConfig | None,
    *,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> AsyncIterator[CheckpointInfo]:
    """Yield checkpoints newest first without reading their values, for a history panel, an
    undo menu or a branch picker.

    The arguments select the checkpoints `alist` selects, in the same order. The tables of
    channel values and pending writes are not read, and nothing is decoded.

    Name the namespace: `checkpoint_ns` is `""` for the graph's own checkpoints. Without it
    the checkpoints of every subgraph are listed too, and the keys of all matching
    checkpoints are read first and held while the caller iterates.

    `filter={"source": "input"}` lists one checkpoint per user turn, the one stored before
    the turn ran; its `parent_config` is the state before that turn. A run with
    `durability="exit"` stores no such checkpoint. `filter={"run_id": ...}` lists one run's
    checkpoints. A filter is checked against each checkpoint's metadata, newest first, until
    `limit` have matched, so one that matches few checkpoints can read the whole thread.

    Pages are separate statements, not one snapshot: a checkpoint deleted while the caller
    iterates may be left out, and a newer one written meanwhile is not listed.

    Args:
        saver: Checkpointer whose database to query.
        config: Config naming `configurable.thread_id`, and optionally `checkpoint_ns` and
            `checkpoint_id` (that checkpoint only). None lists every thread.
        filter: JSONB containment filter (`@>`) on each checkpoint's metadata.
        before: List only checkpoints older than this config's `checkpoint_id`, such as the
            last entry's `config` to get the next page.
        limit: Maximum number of checkpoints to yield.
    """
    if limit == 0:
        return
    # 1. The predicates `alist` builds from the same arguments.
    wheres: list[LiteralString] = []
    params: dict[str, Any] = {}
    if config:
        configurable = config.get("configurable", {})
        wheres.append("thread_id = %(thread_id)s")
        params["thread_id"] = configurable["thread_id"]
        if (checkpoint_ns := configurable.get("checkpoint_ns")) is not None:
            wheres.append("checkpoint_ns = %(checkpoint_ns)s")
            params["checkpoint_ns"] = checkpoint_ns
        if checkpoint_id := get_checkpoint_id(config):
            wheres.append("checkpoint_id = %(checkpoint_id)s")
            params["checkpoint_id"] = checkpoint_id
    if filter:
        wheres.append(_ext_sql.TIMELINE_FILTER)
        params["filter"] = Jsonb(filter)
    if before is not None:
        wheres.append("checkpoint_id < %(before)s")
        params["before"] = get_checkpoint_id(before)
    where: LiteralString = " AND ".join(wheres) or "TRUE"

    # 2a. Across namespaces, as `alist`: no index has this order, so a keyset page would
    # read every row below its cursor. Read the keys once, then a page of entries at a time.
    if "checkpoint_ns" not in params:
        keys = await saver._fetch_tuples(  # pyright: ignore[reportPrivateUsage]
            _sql.list_keys_sql(where), {**params, "limit": limit}
        )
        size = aio._LIST_PAGE_SIZE  # pyright: ignore[reportPrivateUsage]
        for start in range(0, len(keys), size):
            threads, nss, ids = zip(*keys[start : start + size], strict=True)
            for row in await saver._fetch(  # pyright: ignore[reportPrivateUsage]
                _ext_sql.TIMELINE_BY_KEYS_SQL,
                {"threads": list(threads), "nss": list(nss), "ids": list(ids)},
            ):
                yield _entry(row)
        return

    # 2b. In one namespace, where an id is unique: keyset pages.
    async def load(rows: list[DictRow]) -> list[CheckpointInfo]:
        return [_entry(row) for row in rows]

    def after(info: CheckpointInfo) -> dict[str, Any]:
        """The next page's cursor: the page's last checkpoint."""
        return {"after_id": info.config.get("configurable", {})["checkpoint_id"]}

    async for info in saver._paged(  # pyright: ignore[reportPrivateUsage] -- alist's pager
        _ext_sql.timeline_sql(where),
        _ext_sql.timeline_sql(" AND ".join([*wheres, "checkpoint_id < %(after_id)s"])),
        params,
        limit,
        load,
        after,
        fetch=saver._fetch,  # pyright: ignore[reportPrivateUsage]
    ):
        yield info


def list_checkpoints(
    saver: OpenPostgresCheckpointer,
    config: RunnableConfig | None,
    *,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> Iterator[CheckpointInfo]:
    """[`alist_checkpoints`][open_postgres_checkpointer.ext.alist_checkpoints] for the sync saver."""
    return saver._iterate(  # pyright: ignore[reportPrivateUsage] -- runs on the saver's loop
        alist_checkpoints(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            config,
            filter=filter,
            before=before,
            limit=limit,
        )
    )
