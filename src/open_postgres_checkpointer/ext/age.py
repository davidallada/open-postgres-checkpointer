"""Delete the checkpoints of a thread that are older than an age (ADR-0068)."""

from __future__ import annotations

from bisect import bisect_left
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING

from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from collections.abc import Sequence

    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


def _keep(
    rows: Sequence[DictRow], *, old: set[tuple[str, str]], keep_last: int
) -> set[tuple[str, str]]:
    """The policy for ``saver._retain``: which ``(checkpoint_ns, checkpoint_id)`` to keep.

    ``rows`` are the thread's checkpoints, newest first per namespace. ``old`` was read before
    them, so a checkpoint stored in between is not in it and is kept."""
    ids_by_ns: dict[str, list[str]] = {}
    started_from: dict[str, str | None] = {}  # as `_retain`: by a call's newest row
    for r in rows:
        ids_by_ns.setdefault(r["checkpoint_ns"], []).append(r["checkpoint_id"])
        started_from.setdefault(r["checkpoint_ns"], r["root"])

    # 1. The newest of each namespace, and everything not old.
    kept = {(ns, i) for ns, ids in ids_by_ns.items() for i in ids[:keep_last]}
    recent = {
        (ns, i) for ns, ids in ids_by_ns.items() for i in ids if (ns, i) not in old
    }
    kept |= recent

    # 2. `_retain` drops a subgraph call with the root checkpoint it started from. Keep that
    # one while the call has a recent checkpoint: a call can be resumed long after it began.
    roots = ids_by_ns.get("", [])
    in_use = {started_from[ns] for ns, _ in recent if ":" in ns}
    kept |= {("", i) for i in roots if i in in_use}

    # 3. A run from a kept root checkpoint loads, for a subgraph with a history of its own,
    # the newest checkpoint older than that root one (langgraph/_internal/_replay.py).
    kept_roots = [i for i in roots if ("", i) in kept]
    for ns, ids in ids_by_ns.items():
        if ns and ":" not in ns:
            oldest_first = sorted(ids)
            before = (bisect_left(oldest_first, root) for root in kept_roots)
            kept |= {(ns, oldest_first[n - 1]) for n in before if n}
    return kept


async def aprune_older_than(
    saver: AsyncOpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    age: timedelta,
    *,
    keep_last: int = 1,
) -> int:
    """Delete the checkpoints of `thread_ids` older than `age`, also in threads in daily use,
    and return how many were deleted.

    A checkpoint's age is its `ts`, which `graph.aget_state` shows as `created_at`, against
    the database's clock, as elapsed time: a day is 24 hours in every time zone. `ts` comes
    from the clock of the process that ran the graph, so a checkpoint whose client clock ran
    behind is deleted early by as much, and a copied thread keeps the original times.

    No checkpoint younger than `age` by that measure is deleted. An older one is kept when it is:

    - one of the latest `keep_last` of its namespace, so a thread never loses its state;
    - the root checkpoint a subgraph call started from, while the call has a younger one;
    - in a subgraph with a history of its own (`checkpointer=True`), what a run from a kept
      root checkpoint starts that subgraph from;
    - on a `DeltaChannel` thread, an ancestor that a kept checkpoint's history walks through,
      or the parent holding a kept pre-v4 checkpoint's pending sends.

    Unlike `aprune(keep_last=N)`, it does not keep the latest checkpoint of each run: that
    would keep one checkpoint per run for good. As with `aprune`, a subgraph call goes with
    the root checkpoint it started from, the values a kept checkpoint reads stay, a kept
    checkpoint whose parent is deleted is left with no parent, and the head row is not
    touched. A subgraph call whose root checkpoint is not stored keeps its latest `keep_last`
    checkpoints.

    Each thread is pruned in its own transaction. It is safe beside a run that appends to the
    thread, but not beside one that forks or replays from a checkpoint being deleted. It
    raises what `aprune` raises when another transaction changes the thread meanwhile
    (`SerializationFailure`, `ForeignKeyViolation` or `DeadlockDetected` from
    `psycopg.errors`): that thread is left as it was, those before it stay pruned, and
    calling again is safe.

    Args:
        saver: Checkpointer whose database to prune.
        thread_ids: Threads to prune.
        age: Delete checkpoints older than this.
        keep_last: Checkpoints to keep per namespace whatever their age, at least 1.

    Raises:
        TypeError: `thread_ids` is a single string.
        ValueError: `age` is negative, or `keep_last` is below 1.
    """
    if isinstance(thread_ids, str):
        msg = "thread_ids must be a sequence of thread IDs, not a str"
        raise TypeError(msg)
    if age < timedelta(0):
        msg = f"age must be non-negative; got {age!r}"
        raise ValueError(msg)
    if keep_last < 1:
        msg = f"keep_last must be at least 1; got {keep_last!r}"
        raise ValueError(msg)
    deleted = 0
    for thread_id in dict.fromkeys(str(t) for t in thread_ids):
        rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
            _ext_sql.OLD_CHECKPOINTS_SQL, {"thread_id": thread_id, "age": age}
        )
        if not rows:
            continue
        old = {(r["checkpoint_ns"], r["checkpoint_id"]) for r in rows}
        saver._base_cache.drop_threads({thread_id})  # pyright: ignore[reportPrivateUsage]
        deleted += await saver._retain(  # pyright: ignore[reportPrivateUsage]
            thread_id, partial(_keep, old=old, keep_last=keep_last)
        )
    return deleted


def prune_older_than(
    saver: OpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    age: timedelta,
    *,
    keep_last: int = 1,
) -> int:
    """[`aprune_older_than`][open_postgres_checkpointer.ext.aprune_older_than] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aprune_older_than(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            thread_ids,
            age,
            keep_last=keep_last,
        )
    )
