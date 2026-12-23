"""How many rows and stored bytes threads and their channels hold."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any, Final, LiteralString

from open_postgres_checkpointer.ext.reads import (
    _unique,  # pyright: ignore[reportPrivateUsage]
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

# pg_column_size, not octet_length: that is the length before Postgres's own compression.
# Neither fetches a value from TOAST, given a column; given a whole row (`t.*`),
# pg_column_size fetches them all.
#
# One lateral per thread and table: its GROUP BY keeps the planner from joining the tables
# whole, so each thread is found by index, with or without planner statistics.
_USAGE_SQL: Final[LiteralString] = """
SELECT t.thread_id, u.*
FROM unnest(%(thread_ids)s::text[]) AS t(thread_id)
CROSS JOIN LATERAL (
    SELECT 'checkpoints' AS part, NULL::text AS channel, 'plain' AS kind, count(*) AS rows,
           coalesce(sum(pg_column_size(c.checkpoint) + pg_column_size(c.metadata)), 0)::bigint
               AS bytes
    FROM checkpoints c WHERE c.thread_id = t.thread_id
    UNION ALL
    SELECT 'blobs', b.channel, k.kind, count(*),
           coalesce(sum(pg_column_size(b.blob)), 0)::bigint
    FROM checkpoint_blobs b
    CROSS JOIN LATERAL (
        SELECT CASE WHEN b.type LIKE 'opc:zstd-patch:%%' THEN 'patch'
                    WHEN b.type LIKE 'opc:zstd:%%' THEN 'full_copy' ELSE 'plain' END AS kind
    ) k
    WHERE b.thread_id = t.thread_id
    GROUP BY b.channel, k.kind
    UNION ALL
    SELECT 'writes', w.channel, k.kind, count(*), sum(pg_column_size(w.blob))::bigint
    FROM checkpoint_writes w
    CROSS JOIN LATERAL (
        SELECT CASE WHEN w.type LIKE 'opc:zstd:%%' THEN 'full_copy' ELSE 'plain' END AS kind
    ) k
    WHERE w.thread_id = t.thread_id
    GROUP BY w.channel, k.kind
) u
"""

# Reads every row of the three tables, but no TOAST.
_TOP_THREADS_SQL: Final[LiteralString] = """
SELECT u.thread_id
FROM (
    SELECT thread_id, sum(pg_column_size(checkpoint) + pg_column_size(metadata)) AS bytes
    FROM checkpoints GROUP BY thread_id
    UNION ALL
    SELECT thread_id, sum(pg_column_size(blob)) FROM checkpoint_blobs GROUP BY thread_id
    UNION ALL
    SELECT thread_id, sum(pg_column_size(blob)) FROM checkpoint_writes GROUP BY thread_id
) u
GROUP BY u.thread_id
ORDER BY coalesce(sum(u.bytes), 0) DESC, u.thread_id
LIMIT %(top)s
"""


@dataclass(frozen=True, slots=True)
class StoredSize:
    """A number of rows, and the bytes their values take."""

    rows: int = 0
    bytes: int = 0
    """The values as Postgres stores them, in the row or in TOAST, after its own
    compression. Keys, row headers, indexes, dead rows and free space are not counted, so
    the tables on disk are larger than the sum over all threads."""


@dataclass(frozen=True, slots=True)
class ValueUsage:
    """Stored values by the way they are stored."""

    plain: StoredSize = StoredSize()
    """As `langgraph-checkpoint-postgres` stores them."""
    full_copy: StoredSize = StoredSize()
    """Whole values this package compressed (type `opc:zstd:*`)."""
    patch: StoredSize = StoredSize()
    """Values stored as a patch on a full copy (type `opc:zstd-patch:*`). Pending writes
    are never patches."""

    @property
    def bytes(self) -> int:
        """The bytes of all three."""
        return self.plain.bytes + self.full_copy.bytes + self.patch.bytes


@dataclass(frozen=True, slots=True)
class ChannelUsage:
    """What one channel of a thread holds, over all its checkpoint namespaces."""

    channel: str
    blobs: ValueUsage
    """Its values (`checkpoint_blobs`)."""
    writes: ValueUsage
    """Its pending writes (`checkpoint_writes`)."""

    @property
    def bytes(self) -> int:
        """The bytes of its values and pending writes."""
        return self.blobs.bytes + self.writes.bytes


@dataclass(frozen=True, slots=True)
class ThreadUsage:
    """What one thread holds, over all its checkpoint namespaces."""

    thread_id: str
    checkpoints: StoredSize
    """Its checkpoint rows, with their metadata. Numbers, strings and other small values
    LangGraph keeps inside the checkpoint count here, under no channel."""
    channels: tuple[ChannelUsage, ...]
    """Its channels, the one with the most bytes first."""

    @property
    def bytes(self) -> int:
        """The bytes of its checkpoints and channels."""
        return self.checkpoints.bytes + sum(c.bytes for c in self.channels)

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary, with the total `bytes`."""
        return {**asdict(self), "bytes": self.bytes}


def _thread_usage(thread_id: str, rows: Sequence[DictRow]) -> ThreadUsage:
    checkpoints = StoredSize()
    values: dict[str, dict[str, dict[str, StoredSize]]] = {}
    for row in rows:
        size = StoredSize(row["rows"], row["bytes"])
        if row["part"] == "checkpoints":
            checkpoints = size
        else:
            parts = values.setdefault(row["channel"], {"blobs": {}, "writes": {}})
            parts[row["part"]][row["kind"]] = size
    channels = [
        ChannelUsage(
            channel, ValueUsage(**parts["blobs"]), ValueUsage(**parts["writes"])
        )
        for channel, parts in values.items()
    ]
    channels.sort(key=lambda c: (-c.bytes, c.channel))
    return ThreadUsage(thread_id, checkpoints, tuple(channels))


async def aget_thread_usage(
    saver: AsyncOpenPostgresCheckpointer, thread_ids: Sequence[str]
) -> list[ThreadUsage]:
    """Count the rows and stored bytes of each thread in `thread_ids`, split by channel and
    by the way each value is stored, in one round trip.

    The list has one entry per ID given, in that order. A thread that does not exist has no
    rows, so its entry has zero rows and no channels.

    It reads each row of these threads, without the values Postgres moved to TOAST, and
    decodes nothing ([ADR-0058](adr/0058-thread-usage.md)).

    Args:
        saver: Checkpointer whose database to query.
        thread_ids: Thread IDs to measure.

    Raises:
        TypeError: `thread_ids` is a bare string.
    """
    unique = _unique(thread_ids, "thread_ids", "thread IDs")
    if not unique:
        return []
    by_thread: dict[str, list[DictRow]] = {thread_id: [] for thread_id in unique}
    for row in await saver._fetch(_USAGE_SQL, {"thread_ids": unique}):  # pyright: ignore[reportPrivateUsage]
        by_thread[row["thread_id"]].append(row)
    usage = {
        thread_id: _thread_usage(thread_id, r) for thread_id, r in by_thread.items()
    }
    return [usage[str(thread_id)] for thread_id in thread_ids]


def get_thread_usage(
    saver: OpenPostgresCheckpointer, thread_ids: Sequence[str]
) -> list[ThreadUsage]:
    """[`aget_thread_usage`][open_postgres_checkpointer.ext.aget_thread_usage] for the sync
    saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aget_thread_usage(saver._saver, thread_ids)  # pyright: ignore[reportPrivateUsage]
    )


async def top_threads(saver: AsyncOpenPostgresCheckpointer, top: int) -> list[str]:
    """The ``top`` threads with the most stored bytes, for ``opc usage --top``. Not
    exported from ``ext``: it scans all three tables."""
    rows = await saver._fetch(_TOP_THREADS_SQL, {"top": top})  # pyright: ignore[reportPrivateUsage]
    return [row["thread_id"] for row in rows]
