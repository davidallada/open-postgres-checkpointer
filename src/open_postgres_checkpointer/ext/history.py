"""History of one channel along a thread's parent chain (ADR-0034)."""

from __future__ import annotations

import asyncio
import copy
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from langgraph.checkpoint.base import get_checkpoint_id, writes_sort_key
from langgraph.checkpoint.serde.types import (
    _DeltaSnapshot,  # pyright: ignore[reportPrivateUsage]
)

from open_postgres_checkpointer import _patch
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext.reads import read_with_held_bases, stored_values

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator, Mapping, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointMetadata, PendingWrite
    from langgraph.checkpoint.serde.types import ChannelProtocol
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


@dataclass(frozen=True, slots=True)
class ChannelVersion:
    """One committed change to a channel along a thread's parent chain."""

    config: RunnableConfig
    """`thread_id`, `checkpoint_ns`, and `checkpoint_id` of this checkpoint (no fence token)."""
    version: str
    """The channel's version string at this checkpoint."""
    value: Any
    """The channel's value at this checkpoint."""
    metadata: CheckpointMetadata
    """That checkpoint's metadata."""
    created_at: str
    """That checkpoint's `ts`."""


def _make_entry(
    thread_id: str,
    checkpoint_ns: str,
    row: DictRow,
    value: Any,
) -> ChannelVersion:
    return ChannelVersion(
        config={
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": row["checkpoint_id"],
            }
        },
        version=row["version"],
        value=value,
        metadata=row["metadata"],
        created_at=row["created_at"],
    )


def _decode_channel_history(
    saver: AsyncOpenPostgresCheckpointer,
    thread_id: str,
    checkpoint_ns: str,
    channel: str,
    rows: Sequence[DictRow],
    held: Mapping[_patch.Key, _patch.Base],
    channel_spec: ChannelProtocol[Any, Any, Any] | None,
    limit: int | None,
) -> list[ChannelVersion]:
    """Build newest-first `ChannelVersion` entries from `_ext_sql.CHANNEL_HISTORY_*_SQL` rows.

    The rows start at the newest wanted entry. With a ``limit`` they stop at the hop the
    oldest one is read from, which then counts as a change of its own; the newest ``limit``
    entries are the same."""
    chain_rows: list[DictRow] = []
    value_rows: list[tuple[_patch.Key, DictRow]] = []
    writes_by_cp: dict[str, list[DictRow]] = {}
    for row in rows:
        kind = row["kind"]
        if kind == "c":
            chain_rows.append(row)
        elif kind == "b":
            value_rows.append(
                ((thread_id, checkpoint_ns, channel, row["version"]), row)
            )
        else:
            writes_by_cp.setdefault(row["checkpoint_id"], []).append(row)

    if not chain_rows:
        return []

    # Oldest checkpoint first (depth decreases down to 0 at target).
    chain_rows.sort(key=lambda r: -r["depth"])
    stored = stored_values(value_rows, held)

    # Identify checkpoints where this channel's version appeared or changed from its parent.
    changed_indices: list[int] = []
    prev_version: str | None = None
    for idx, row in enumerate(chain_rows):
        ver: str | None = row["version"]
        if ver is not None and ver != prev_version:
            changed_indices.append(idx)
        prev_version = ver

    if not changed_indices:
        return []

    has_delta = any(row["is_delta"] for row in chain_rows)

    # Check if any stored blob on the chain is a _DeltaSnapshot (handles snapshot_frequency=1
    # where `counters_since_delta_snapshot` is empty).
    decoded_blobs: dict[str, Any] = {}

    def _load_blob(version: str) -> tuple[bool, Any]:
        if version in decoded_blobs:
            return True, decoded_blobs[version]
        key = (thread_id, checkpoint_ns, channel, version)
        vrow = stored.rows.get(key)
        if vrow is None or vrow.typ == "empty":
            return False, None
        val = saver.serde.loads_typed(stored.raw(key))
        decoded_blobs[version] = val
        return True, val

    # Inspect the newest changed checkpoint's blob first so plain channels with `limit`
    # only decode the requested suffix.
    newest_ver: str = chain_rows[changed_indices[-1]]["version"]
    has_newest_blob, newest_blob_val = _load_blob(newest_ver)
    is_delta_channel = has_delta or (
        has_newest_blob and isinstance(newest_blob_val, _DeltaSnapshot)
    )

    if not is_delta_channel:
        out: list[ChannelVersion] = []
        for idx in reversed(changed_indices):
            if len(out) == limit:
                break
            row = chain_rows[idx]
            changed_ver: str = row["version"]
            found_blob, val = _load_blob(changed_ver)
            if found_blob:
                if isinstance(val, _DeltaSnapshot):
                    is_delta_channel = True
                    break
                out.append(_make_entry(thread_id, checkpoint_ns, row, val))
            elif row["has_inline"]:
                out.append(_make_entry(thread_id, checkpoint_ns, row, row["inline"]))
        if not is_delta_channel:
            return out

    # DeltaChannel forward replay path: replay once from the latest seed at or before the
    # earliest requested changed checkpoint so cost is O(N) instead of O(N^2).
    if channel_spec is None:
        msg = (
            f"channel {channel!r} is a DeltaChannel; pass channel_spec "
            + "(e.g. graph.channels[channel]) to replay its history"
        )
        raise ValueError(msg)

    target_indices = changed_indices[-limit:] if limit is not None else changed_indices
    wanted_set = set(target_indices)
    earliest_needed = target_indices[0]

    def _seed_for(row: DictRow) -> tuple[bool, Any]:
        ver: str | None = row["version"]
        if ver is None:
            return False, None
        found_blob, blob_val = _load_blob(ver)
        if found_blob:
            return True, blob_val
        if row["has_inline"] and row["inline"] is not None:
            return True, row["inline"]
        return False, None

    # Walk backwards from earliest_needed to find the nearest checkpoint holding a stored seed.
    start_idx = 0
    for idx in range(earliest_needed, -1, -1):
        if _seed_for(chain_rows[idx])[0]:
            start_idx = idx
            break

    ch = channel_spec.from_checkpoint(None)
    replayed: list[ChannelVersion] = []
    for idx in range(start_idx, len(chain_rows)):
        row = chain_rows[idx]
        seeded, seed_val = _seed_for(row)
        if seeded:
            ch = channel_spec.from_checkpoint(seed_val)
        elif idx > start_idx:
            # Writes that produced `chain_rows[idx]` live on its parent `chain_rows[idx - 1]`.
            parent_cp_id: str = chain_rows[idx - 1]["checkpoint_id"]
            raw_writes = writes_by_cp.get(parent_cp_id)
            if raw_writes:
                sorted_writes = sorted(
                    raw_writes,
                    key=lambda w: writes_sort_key(
                        task_path=w["task_path"],
                        task_id=w["task_id"],
                        idx=w["idx"],
                    ),
                )
                decoded_writes: list[PendingWrite] = [
                    (
                        w["task_id"],
                        channel,
                        saver.serde.loads_typed(
                            _patch.decode(w["type"], w["blob"], None, "pending write")
                        ),
                    )
                    for w in sorted_writes
                ]
                replay_fn = getattr(ch, "replay_writes", None)
                if callable(replay_fn):
                    replay_fn(decoded_writes)
                else:
                    ch.update([v for _, _, v in decoded_writes])
        if idx in wanted_set:
            # Deep-copy so reducers that mutate nested state in place cannot alter earlier entries.
            replayed.append(
                _make_entry(thread_id, checkpoint_ns, row, copy.deepcopy(ch.get()))
            )

    replayed.reverse()
    return replayed


async def aget_channel_history(
    saver: AsyncOpenPostgresCheckpointer,
    config: RunnableConfig,
    channel: str,
    *,
    channel_spec: ChannelProtocol[Any, Any, Any] | None = None,
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> AsyncIterator[ChannelVersion]:
    """Yield committed changes to one channel along a thread's parent chain, newest first.

    Walks `parent_checkpoint_id` starting at `config`'s `configurable.checkpoint_id` (or
    the latest checkpoint in `configurable.thread_id` / `configurable.checkpoint_ns`),
    fetching each distinct blob version (and patch base) once in a single query. With
    `limit`, it fetches only the values and writes those entries are built from. A patch
    base the saver already holds is not transferred again.

    To read a history in pages, pass `limit` and, from the second page on, the last entry's
    `config` as `before`, with the same `config` each time. A page shorter than `limit` is
    the last one. The pages join into the history read at once, also when a run adds
    checkpoints to the thread in between.

    For a plain channel, only checkpoints where `channel`'s version changed are yielded.
    For a `DeltaChannel`, pass `channel_spec` (such as `graph.channels[channel]`); the
    chain is replayed forward once from the nearest snapshot instead of re-replaying per
    checkpoint as `graph.aget_state_history` does ([ADR-0034](adr/0034-channel-history-to-build.md)).

    Read a long history in pages: without `limit`, every version is built, each a copy of the
    value at that point, before the first one is yielded, so for a `DeltaChannel` memory
    grows with the square of the number of versions.

    Args:
        saver: Checkpointer whose database to query.
        config: Checkpoint config naming `configurable.thread_id` (and optionally
            `checkpoint_ns` and `checkpoint_id`).
        channel: Name of the channel whose history to read.
        channel_spec: Optional channel prototype (`ChannelProtocol`, e.g.
            `graph.channels[channel]`), required when `channel` is a `DeltaChannel`.
        before: Yield only entries whose checkpoint is older than this config's
            `checkpoint_id`, as `alist`'s `before` does.
        limit: Maximum number of versions to yield (newest first).

    Raises:
        ValueError: `limit` is negative, or `channel` is a `DeltaChannel` and
            `channel_spec` was not provided.
    """
    if limit is not None and limit < 0:
        msg = f"limit must be non-negative; got {limit!r}"
        raise ValueError(msg)
    if limit == 0:
        return
    configurable = config.get("configurable", {})
    thread_id: str = configurable["thread_id"]
    checkpoint_ns: str = configurable.get("checkpoint_ns", "")
    checkpoint_id = get_checkpoint_id(config)
    before_id = None if before is None else get_checkpoint_id(before)
    if before is not None and before_id is None:
        return  # as `alist`'s: no checkpoint is older than one with no id

    async def read(held: Mapping[_patch.Key, _patch.Base]) -> list[ChannelVersion]:
        rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
            _ext_sql.CHANNEL_HISTORY_BY_ID_SQL
            if checkpoint_id
            else _ext_sql.CHANNEL_HISTORY_LATEST_SQL,
            {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
                "channel": channel,
                "before": before_id,
                "limit": limit,
                "held_version": next((key[3] for key in held), None),
            },
        )
        # Not the saver's single codec thread: a long replay (and the caller's reducer)
        # would hold up every concurrent put and read on this saver.
        return await asyncio.to_thread(
            _decode_channel_history,
            saver,
            thread_id,
            checkpoint_ns,
            channel,
            rows,
            held,
            channel_spec,
            limit,
        )

    for entry in await read_with_held_bases(
        saver, [thread_id], checkpoint_ns, [channel], read
    ):
        yield entry


def get_channel_history(
    saver: OpenPostgresCheckpointer,
    config: RunnableConfig,
    channel: str,
    *,
    channel_spec: ChannelProtocol[Any, Any, Any] | None = None,
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> Iterator[ChannelVersion]:
    """[`aget_channel_history`][open_postgres_checkpointer.ext.aget_channel_history] for the sync saver."""
    return saver._iterate(  # pyright: ignore[reportPrivateUsage]
        aget_channel_history(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            config,
            channel,
            channel_spec=channel_spec,
            before=before,
            limit=limit,
        )
    )
