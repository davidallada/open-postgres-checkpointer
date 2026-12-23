"""What a thread is made of: its checkpoint namespaces, and the branches time travel left in
one of them (ADR-0063). Reads checkpoint keys and metadata only, never a stored value."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, LiteralString

from open_postgres_checkpointer import aio

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointMetadata
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


def _within(ns: LiteralString) -> LiteralString:
    """Whether ``ns`` is ``%(prefix)s`` or lies below it. ``starts_with`` compares bytes, so
    the answer is the same in every collation; a range on the key would not be."""
    return f"""(starts_with({ns}, %(prefix)s::text)
        AND (right(%(prefix)s::text, 1) IN ('', '|', ':')
             OR substr({ns}, length(%(prefix)s::text) + 1, 1) IN ('', '|', ':')))"""


def _namespaces_sql(after: LiteralString) -> LiteralString:
    """One page of a thread's namespaces, in the key's order, each with its latest checkpoint.

    The walk steps from one namespace to the next with one primary-key probe, so a namespace
    costs the same however many checkpoints it holds. ``found`` counts the namespaces the
    prefix keeps and ends the walk at ``%(limit)s`` of them.
    """
    return f"""
WITH RECURSIVE walk(checkpoint_ns, found) AS (
    SELECT f.checkpoint_ns, {_within("f.checkpoint_ns")}::int
    FROM (
        SELECT checkpoint_ns FROM checkpoints
        WHERE thread_id = %(thread_id)s {after}
        ORDER BY checkpoint_ns LIMIT 1
    ) f
    UNION ALL
    SELECT n.checkpoint_ns, w.found + {_within("n.checkpoint_ns")}::int
    FROM walk w
    CROSS JOIN LATERAL (
        SELECT c.checkpoint_ns FROM checkpoints c
        WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns > w.checkpoint_ns
        ORDER BY c.checkpoint_ns LIMIT 1
    ) n
    WHERE w.found < %(limit)s
)
SELECT w.checkpoint_ns, l.checkpoint_id, l.metadata, l.created_at
FROM walk w
CROSS JOIN LATERAL (
    SELECT c.checkpoint_id, c.metadata, c.checkpoint ->> 'ts' AS created_at
    FROM checkpoints c
    WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = w.checkpoint_ns
    ORDER BY c.checkpoint_id DESC LIMIT 1
) l
WHERE {_within("w.checkpoint_ns")}
ORDER BY w.checkpoint_ns
"""  # noqa: S608 -- interpolates only this module's fixed predicates


NAMESPACES_FIRST_SQL: LiteralString = _namespaces_sql("")
NAMESPACES_AFTER_SQL: LiteralString = _namespaces_sql("AND checkpoint_ns > %(after)s")

# Every checkpoint of one namespace, newest first, with its parent and how many children it
# has; metadata and time only for those with none, the tips. Children are counted by grouping
# the keys with the parent ids they name: a self-join could be planned as a nested loop over
# the whole namespace when the table has no statistics.
#
# Both reads of ``checkpoints`` must use the primary key. Compared with the arguments directly
# and unordered, they could read the thread's rows of every namespace, once per tip, or walk the
# listing index. So ``key`` hides the arguments' values from the planner, and each read asks for
# the primary key's order: the tip is the first checkpoint not below its own id.
#
# ``head_seq`` is for the fence's token, as in core's ``_read_sql``.
BRANCHES_SQL: LiteralString = """
WITH key AS MATERIALIZED (
    SELECT %(thread_id)s::text AS thread_id, %(checkpoint_ns)s::text AS checkpoint_ns,
           (SELECT h.seq FROM opc_thread_head h WHERE h.thread_id = %(thread_id)s) AS head_seq
),
own AS MATERIALIZED (
    SELECT o.checkpoint_id, o.parent_checkpoint_id
    FROM key k
    CROSS JOIN LATERAL (
        SELECT c.checkpoint_id, c.parent_checkpoint_id FROM checkpoints c
        WHERE c.thread_id = k.thread_id AND c.checkpoint_ns = k.checkpoint_ns
        ORDER BY c.checkpoint_id DESC OFFSET 0
    ) o
),
nodes AS (
    SELECT u.checkpoint_id, max(u.parent_id) AS parent_id,
           count(*) FILTER (WHERE NOT u.stored) AS children
    FROM (
        SELECT checkpoint_id, parent_checkpoint_id AS parent_id, TRUE AS stored FROM own
        UNION ALL
        SELECT parent_checkpoint_id, NULL, FALSE FROM own
        WHERE parent_checkpoint_id IS NOT NULL
    ) u
    GROUP BY u.checkpoint_id
    HAVING bool_or(u.stored)
)
SELECT n.checkpoint_id, n.parent_id, n.children, t.metadata, t.created_at, k.head_seq
FROM nodes n
CROSS JOIN key k
LEFT JOIN LATERAL (
    SELECT c.metadata, c.checkpoint ->> 'ts' AS created_at
    FROM checkpoints c
    WHERE n.children = 0 AND c.thread_id = k.thread_id
      AND c.checkpoint_ns = k.checkpoint_ns AND c.checkpoint_id >= n.checkpoint_id
    ORDER BY c.checkpoint_id LIMIT 1
) t ON TRUE
ORDER BY n.checkpoint_id DESC
"""


def _config(thread_id: str, checkpoint_ns: str, checkpoint_id: str) -> RunnableConfig:
    """A checkpoint's config, with no fence token, as `alist_threads` gives it."""
    return {
        "configurable": {
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
            "checkpoint_id": checkpoint_id,
        }
    }


@dataclass(frozen=True, slots=True)
class NamespaceInfo:
    """One checkpoint namespace of a thread, by its latest checkpoint."""

    config: RunnableConfig
    """`thread_id`, `checkpoint_ns`, and `checkpoint_id` of that checkpoint (no fence token)."""
    metadata: CheckpointMetadata
    """The metadata of that checkpoint. For a subgraph's, `parents` maps each enclosing
    namespace to the checkpoint that called it; under `durability="exit"` that checkpoint may
    never have been stored."""
    created_at: str
    """When that checkpoint was created: its own `ts`, an ISO 8601 string."""


@dataclass(frozen=True, slots=True)
class Branch:
    """One line of checkpoints in a namespace, by its tip: a checkpoint with no child."""

    config: RunnableConfig
    """The config `alist` returns for the tip, with the optimistic-concurrency token of a root
    checkpoint. Pass it to a graph to go on from this branch."""
    forked_from: RunnableConfig | None
    """The nearest ancestor that other branches share, or `None` when the branch shares none:
    the thread never forked, or `aprune` deleted the fork point. A config like `config`."""
    length: int
    """How many checkpoints the branch holds of its own: from the tip back to, and not
    counting, `forked_from`."""
    metadata: CheckpointMetadata
    """The tip's metadata."""
    created_at: str
    """When the tip was created: its own `ts`, an ISO 8601 string."""
    is_latest: bool
    """Whether the tip is the namespace's latest checkpoint, the one `aget_tuple` returns and a
    run given only the `thread_id` goes on from. No branch's is when that checkpoint has a
    child, which only a writer whose clock lags gives it."""


async def alist_namespaces(
    saver: AsyncOpenPostgresCheckpointer,
    thread_id: str,
    *,
    prefix: str = "",
    after: RunnableConfig | None = None,
    limit: int | None = None,
) -> AsyncIterator[NamespaceInfo]:
    """Yield a thread's checkpoint namespaces, each with its latest checkpoint.

    The root graph's namespace is `""`. A subgraph's is the path of the calls that led to it,
    joined by `|`: `node:task_id` for each call, or `node` alone for a subgraph compiled with
    `checkpointer=True`. Calls that have finished are listed too. A subgraph that saved no
    checkpoint has no namespace.

    Namespaces come in the database's own text order, not by time; the root is first. Each
    page is its own statement. A namespace deleted between two pages does not make the next
    one skip or repeat another; one created meanwhile is listed only if it sorts after the
    last one yielded.

    Args:
        saver: Checkpointer whose database to query.
        thread_id: Thread whose namespaces to list.
        prefix: List only this namespace and those below it. It matches whole names:
            `"child"` matches `child`, `child:<task_id>` and all they contain, not
            `children:<task_id>`. The default, the root, matches every namespace.
        after: A `NamespaceInfo.config` from an earlier call; listing continues after it.
        limit: Maximum number of namespaces to yield.

    Raises:
        ValueError: `limit` is negative, or `after` has no string
            `configurable.checkpoint_ns`.
    """
    if limit is not None and limit < 0:
        msg = f"limit must be non-negative; got {limit!r}"
        raise ValueError(msg)
    params: dict[str, Any] = {"thread_id": thread_id, "prefix": prefix}
    first = NAMESPACES_FIRST_SQL
    if after is not None:
        cursor = after.get("configurable")
        if not isinstance(cursor, Mapping) or not isinstance(
            cursor.get("checkpoint_ns"), str
        ):
            msg = "after must be a NamespaceInfo.config with a string configurable.checkpoint_ns"
            raise ValueError(msg)
        first = NAMESPACES_AFTER_SQL
        params["after"] = cursor["checkpoint_ns"]

    async def load(rows: list[DictRow]) -> list[NamespaceInfo]:
        return [
            NamespaceInfo(
                config=_config(thread_id, row["checkpoint_ns"], row["checkpoint_id"]),
                metadata=row["metadata"],
                created_at=row["created_at"],
            )
            for row in rows
        ]

    def last(info: NamespaceInfo) -> dict[str, Any]:
        """The next page's cursor: the page's last namespace."""
        return {"after": info.config.get("configurable", {})["checkpoint_ns"]}

    async for info in saver._paged(  # pyright: ignore[reportPrivateUsage] -- alist's pager
        first,
        NAMESPACES_AFTER_SQL,
        params,
        limit,
        load,
        last,
        fetch=saver._fetch,  # pyright: ignore[reportPrivateUsage]
    ):
        yield info


def list_namespaces(
    saver: OpenPostgresCheckpointer,
    thread_id: str,
    *,
    prefix: str = "",
    after: RunnableConfig | None = None,
    limit: int | None = None,
) -> Iterator[NamespaceInfo]:
    """[`alist_namespaces`][open_postgres_checkpointer.ext.alist_namespaces] for the sync saver."""
    return saver._iterate(  # pyright: ignore[reportPrivateUsage]
        alist_namespaces(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            thread_id,
            prefix=prefix,
            after=after,
            limit=limit,
        )
    )


def _branches(
    thread_id: str, checkpoint_ns: str, rows: Sequence[DictRow]
) -> list[Branch]:
    """The branches `BRANCHES_SQL`'s rows form, newest tip first.

    A walk up from a tip ends at the first ancestor with two children or more, at a
    checkpoint with no parent, or at one whose parent is not stored. So no checkpoint is
    walked twice, and a loop of parent ids ends the walk too: a branch enters it at a
    checkpoint with two children."""

    def config(row: DictRow) -> RunnableConfig:
        checkpoint_id: str = row["checkpoint_id"]
        found = {
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
            "checkpoint_id": checkpoint_id,
        }
        if checkpoint_ns == "":  # as alist: only root checkpoints are fenced
            found[aio.HEAD_TOKEN_KEY] = aio._mint_head_token(  # pyright: ignore[reportPrivateUsage]
                thread_id, row["head_seq"] or 0, checkpoint_id
            )
        return {"configurable": found}

    by_id = {row["checkpoint_id"]: row for row in rows}
    branches: list[Branch] = []
    for index, tip in enumerate(rows):
        if tip["children"]:
            continue
        length = 1
        above = by_id.get(tip["parent_id"])
        while above is not None and above["children"] == 1:
            length += 1
            above = by_id.get(above["parent_id"])
        branches.append(
            Branch(
                config=config(tip),
                forked_from=None if above is None else config(above),
                length=length,
                metadata=tip["metadata"],
                created_at=tip["created_at"],
                is_latest=index == 0,
            )
        )
    return branches


async def aget_branches(
    saver: AsyncOpenPostgresCheckpointer, config: RunnableConfig
) -> list[Branch]:
    """The branches of one namespace of a thread, newest tip first.

    Running a graph from an older checkpoint, or updating its state there, starts a branch
    beside the checkpoints that followed it. `aget_state_history` lists the checkpoints of
    every branch together, by time; this tells them apart. A thread that never forked has one
    branch, and one with no checkpoint has none.

    `aprune` and `adelete_for_runs` delete checkpoints out of a branch, and a kept checkpoint
    whose parent is gone has no parent. Each piece left is then a branch of its own, with no
    `forked_from`.

    It reads the ids of every checkpoint in the namespace, in one statement, so its cost
    grows with the thread.

    Args:
        saver: Checkpointer whose database to query.
        config: Config naming `configurable.thread_id` and optionally `checkpoint_ns` (the
            root graph's by default). A `checkpoint_id` in it is ignored.
    """
    configurable = config.get("configurable", {})
    thread_id: str = configurable["thread_id"]
    checkpoint_ns: str = configurable.get("checkpoint_ns", "")
    rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
        BRANCHES_SQL, {"thread_id": thread_id, "checkpoint_ns": checkpoint_ns}
    )
    return _branches(thread_id, checkpoint_ns, rows)


def get_branches(
    saver: OpenPostgresCheckpointer, config: RunnableConfig
) -> list[Branch]:
    """[`aget_branches`][open_postgres_checkpointer.ext.aget_branches] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aget_branches(saver._saver, config)  # pyright: ignore[reportPrivateUsage]
    )
