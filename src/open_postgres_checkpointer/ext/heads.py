"""Give threads `langgraph-checkpoint-postgres` created after `setup()` the head row a sweep
finds them by (ADR-0066)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, LiteralString

if TYPE_CHECKING:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


def _missing_heads_sql(after: LiteralString) -> LiteralString:
    """The first ``%(limit)s`` threads, by id, with a checkpoint and no head row.

    The walk steps from one thread to the next with one index probe and looks for its head row
    with another, so a thread costs the same however many checkpoints it holds. ``found``
    counts the threads with none and ends the walk. ``count(*)`` and not ``NOT EXISTS``, which
    the planner copies into each place that reads it, one probe apiece.
    """
    return f"""
WITH RECURSIVE walk(thread_id, missing, found) AS (
    SELECT f.thread_id, h.missing, h.missing::int
    FROM (
        SELECT c.thread_id FROM checkpoints c
        WHERE {after} ORDER BY c.thread_id LIMIT 1
    ) f
    CROSS JOIN LATERAL (
        SELECT count(*) = 0 AS missing FROM opc_thread_head o
        WHERE o.thread_id = f.thread_id
    ) h
    UNION ALL
    SELECT n.thread_id, h.missing, w.found + h.missing::int
    FROM walk w
    CROSS JOIN LATERAL (
        SELECT c.thread_id FROM checkpoints c
        WHERE c.thread_id > w.thread_id ORDER BY c.thread_id LIMIT 1
    ) n
    CROSS JOIN LATERAL (
        SELECT count(*) = 0 AS missing FROM opc_thread_head o
        WHERE o.thread_id = n.thread_id
    ) h
    WHERE w.found < %(limit)s
)
SELECT thread_id FROM walk WHERE missing ORDER BY thread_id
"""  # noqa: S608 -- interpolates only this module's fixed predicates


MISSING_HEADS_FIRST_SQL: LiteralString = _missing_heads_sql("TRUE")
MISSING_HEADS_AFTER_SQL: LiteralString = _missing_heads_sql(
    "c.thread_id > %(after_thread)s"
)

# The row migration 6 gives a thread: its newest root checkpoint, or NULL for a thread with
# only subgraph checkpoints, at generation 0. A read finds generation 0 with or without this
# row, and the fence admits the same puts and writes on it as on no row (ADR-0066). Not
# compact's COMPACT_SEED_HEAD_SQL, which passes over a thread with no stored value or write.
SEED_HEAD_SQL: LiteralString = """
INSERT INTO opc_thread_head (thread_id, head_id, seq)
SELECT %(thread_id)s,
       (SELECT max(c.checkpoint_id) FROM checkpoints c
        WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = ''),
       0
WHERE EXISTS (SELECT 1 FROM checkpoints WHERE thread_id = %(thread_id)s)
ON CONFLICT (thread_id) DO NOTHING
RETURNING thread_id
"""


@dataclass(frozen=True, slots=True)
class SeedReport:
    """What one [`aseed_thread_heads`][open_postgres_checkpointer.ext.aseed_thread_heads] call
    did."""

    thread_ids: tuple[str, ...]
    """Threads given a head row, in the database's `thread_id` order; with `dry_run=True`,
    the threads that would be given one."""
    more: bool
    """Whether more threads were found than the call's `max_threads`."""
    last_thread_id: str | None
    """The last thread this call reached; pass it as `after_thread` to go on while `more` is
    true. `None` when it found none."""


async def aseed_thread_heads(
    saver: AsyncOpenPostgresCheckpointer,
    *,
    max_threads: int = 1000,
    after_thread: str | None = None,
    dry_run: bool = False,
) -> SeedReport:
    """Let `asweep_expired` find the threads that have checkpoints but no head row, by giving
    each the row `setup()` gives the threads it finds.

    Those are the threads `langgraph-checkpoint-postgres` created after `setup()` ran, for
    example during a rolling deploy, and that this saver never wrote to. No sweep sees them,
    so they never expire. Run this once when the last replica on that saver is gone.

    A seeded thread counts as idle from this call, not from its last write, so a sweep deletes
    it `idle_for` later at the earliest. If `langgraph-checkpoint-postgres` saves another root
    checkpoint to it, the next sweep that finds it idle counts it idle from then instead.
    A run on the thread is not affected: the row refuses and admits what no row did.

    Each thread goes in its own short transaction. A thread a put is creating, or `compact` is
    working on, is waited for. A thread deleted at that very moment can be left with a head
    row and nothing else; it does no harm, and a sweep without `filter` deletes it.

    One call seeds at most `max_threads` threads, in `thread_id` order. To cover them all:

    ```python
    report = await aseed_thread_heads(saver)
    while report.more:
        report = await aseed_thread_heads(saver, after_thread=report.last_thread_id)
    ```

    Finding them takes two index probes for every thread it passes, seeded or not. A call that
    fails or is cancelled keeps the rows it wrote; call it again.

    Args:
        saver: Checkpointer whose database to seed.
        max_threads: Most threads to seed in this call.
        after_thread: Start after this thread: the last call's `last_thread_id`.
        dry_run: Report the threads and write nothing.

    Raises:
        ValueError: `max_threads` is below 1.
    """
    if max_threads < 1:
        msg = f"max_threads must be at least 1; got {max_threads!r}"
        raise ValueError(msg)
    # 1. Find the threads. One extra tells whether more wait.
    rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
        MISSING_HEADS_FIRST_SQL if after_thread is None else MISSING_HEADS_AFTER_SQL,
        {"after_thread": after_thread, "limit": max_threads + 1},
    )
    found = [row["thread_id"] for row in rows[:max_threads]]
    # 2. Seed one per statement: a seed that waits for a put then holds no other thread's
    # row, which a put on that thread would have to wait for.
    seeded = found if dry_run else []
    if not dry_run:
        for thread_id in found:
            if await saver._fetch(  # pyright: ignore[reportPrivateUsage]
                SEED_HEAD_SQL, {"thread_id": thread_id}
            ):
                seeded.append(thread_id)
    return SeedReport(
        thread_ids=tuple(seeded),
        more=len(rows) > max_threads,
        last_thread_id=found[-1] if found else None,
    )


def seed_thread_heads(
    saver: OpenPostgresCheckpointer,
    *,
    max_threads: int = 1000,
    after_thread: str | None = None,
    dry_run: bool = False,
) -> SeedReport:
    """[`aseed_thread_heads`][open_postgres_checkpointer.ext.aseed_thread_heads] for the sync
    saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aseed_thread_heads(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            max_threads=max_threads,
            after_thread=after_thread,
            dry_run=dry_run,
        )
    )
