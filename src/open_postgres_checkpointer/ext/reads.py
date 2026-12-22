"""Targeted read helpers: batch latest checkpoints and named-channel reads."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, TypeVar

from langgraph.checkpoint.base import get_checkpoint_id
from langgraph.checkpoint.serde.types import (
    _DeltaSnapshot,  # pyright: ignore[reportPrivateUsage]
)

from open_postgres_checkpointer import _patch
from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointTuple
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer


_T = TypeVar("_T")


async def read_with_held_bases(
    saver: AsyncOpenPostgresCheckpointer,
    thread_id: str,
    checkpoint_ns: str,
    channels: Iterable[str],
    read: Callable[[Mapping[_patch.Key, _patch.Base]], Awaitable[_T]],
) -> _T:
    """``read``, given the bases ``saver`` holds for ``channels`` so that the database need
    not send them; given none, once more, when a held one turns out not to be the stored one.

    It leaves the base cache's order and counters, which serve the saver's own puts and
    reads, as they are."""
    bases = saver._base_cache.scope_bases(  # pyright: ignore[reportPrivateUsage]
        thread_id, checkpoint_ns
    )
    held = {
        (thread_id, checkpoint_ns, channel, bases[channel].version): bases[channel]
        for channel in channels
        if channel in bases
    }
    try:
        return await read(held)
    except _patch.StaleCachedBaseError:
        return await read({})


def stored_values(
    rows: Iterable[tuple[_patch.Key, DictRow]], held: Mapping[_patch.Key, _patch.Base]
) -> _patch.Stored:
    """The value rows of one ext read, ready to decode. ``held`` is the bases the read's
    statement was told the saver holds: it sends such a base's row without its bytes, so a
    patch on it raises `StaleCachedBaseError` when the held bytes are not the row's."""
    encoded: dict[_patch.Key, _patch.Encoded] = {}
    skipped: set[_patch.Key] = set()
    for key, row in rows:
        typ: str = row["type"]
        blob: bytes | None = row["blob"]
        # "empty" is upstream's type for a channel with no value, which has no bytes either
        if blob is None and typ != "empty":
            skipped.add(key)
        encoded[key] = _patch.Encoded(typ, blob or b"", row["base_version"])
    return _patch.Stored(encoded, cached_bases=held, skipped_bases=skipped)


async def aget_latest_tuples(
    saver: AsyncOpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    *,
    checkpoint_ns: str = "",
) -> dict[str, CheckpointTuple]:
    """Fetch the latest `CheckpointTuple` for each thread in `thread_ids` in one round trip.

    Missing threads are omitted from the returned mapping. Each returned tuple matches
    [`aget_tuple`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aget_tuple]
    (including resolved patches, pending writes, and fence tokens on the root namespace),
    without priming the saver's base cache.

    Args:
        saver: Checkpointer whose database to query.
        thread_ids: Thread IDs to fetch.
        checkpoint_ns: Checkpoint namespace to read (default `""`, the root namespace).

    Raises:
        TypeError: `thread_ids` is a bare string.
    """
    if isinstance(thread_ids, str):
        msg = "thread_ids must be a sequence of thread IDs, not a str"
        raise TypeError(msg)
    unique = list(dict.fromkeys(str(t) for t in thread_ids))
    if not unique:
        return {}
    rows = await saver._fetch_tuples(  # pyright: ignore[reportPrivateUsage]
        _ext_sql.LATEST_TUPLES_SQL,
        {"thread_ids": unique, "checkpoint_ns": checkpoint_ns},
    )
    if not rows:
        return {}
    # Not the saver's single codec thread: decoding many threads would hold up every
    # concurrent put and read; unprimed, _load_page touches no saver state.
    tuples, _ = await asyncio.to_thread(
        lambda: saver._load_page(rows, mint_claim=True)  # pyright: ignore[reportPrivateUsage]
    )
    by_thread = {t.config.get("configurable", {})["thread_id"]: t for t in tuples}
    return {tid: by_thread[tid] for tid in unique if tid in by_thread}


def get_latest_tuples(
    saver: OpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    *,
    checkpoint_ns: str = "",
) -> dict[str, CheckpointTuple]:
    """[`aget_latest_tuples`][open_postgres_checkpointer.ext.aget_latest_tuples] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aget_latest_tuples(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            thread_ids,
            checkpoint_ns=checkpoint_ns,
        )
    )


def _delta_channel_error(channel: str) -> ValueError:
    msg = (
        f"channel {channel!r} is a DeltaChannel; aget_channel_values reads "
        + "committed blobs only and cannot replay pending writes (use "
        + "graph.aget_state or aget_delta_channel_history instead)"
    )
    return ValueError(msg)


def _decode_channel_values(
    saver: AsyncOpenPostgresCheckpointer,
    thread_id: str,
    checkpoint_ns: str,
    rows: Sequence[DictRow],
    held: Mapping[_patch.Key, _patch.Base],
) -> dict[str, Any]:
    """Decode requested channels from `_ext_sql.CHANNEL_VALUES_*_SQL` rows."""
    stored = stored_values(
        (
            ((thread_id, checkpoint_ns, row["channel"], row["version"]), row)
            for row in rows
            if row["kind"] == "b"
        ),
        held,
    )
    values: dict[str, Any] = {}
    for row in rows:
        if row["kind"] != "c":
            continue
        channel: str = row["channel"]
        if row["is_delta"]:
            raise _delta_channel_error(channel)
        version: str | None = row["version"]
        if version is not None:
            key = (thread_id, checkpoint_ns, channel, version)
            vrow = stored.rows.get(key)
            if vrow is not None and vrow.typ != "empty":
                decoded = saver.serde.loads_typed(stored.raw(key))
                if isinstance(decoded, _DeltaSnapshot):
                    raise _delta_channel_error(channel)
                values[channel] = decoded
                continue
        if row["has_inline"]:
            values[channel] = row["inline"]
    return values


async def aget_channel_values(
    saver: AsyncOpenPostgresCheckpointer,
    config: RunnableConfig,
    channels: Sequence[str],
) -> dict[str, Any]:
    """Read only the requested committed channels of one checkpoint without decoding others.

    Reads the checkpoint named by `config` (`configurable.checkpoint_id`, or the latest
    checkpoint in `configurable.thread_id` / `configurable.checkpoint_ns`) and fetches
    only the blobs and patch bases belonging to `channels`; a patch base the saver already
    holds is not transferred again. Pending writes are not read or overlaid. Returns `{}`
    when `channels` is empty or the checkpoint does not exist; requested channels absent
    from the checkpoint are omitted.

    Args:
        saver: Checkpointer whose database to query.
        config: Checkpoint config naming `configurable.thread_id` (and optionally
            `checkpoint_ns` and `checkpoint_id`).
        channels: Channel names to load.

    Raises:
        TypeError: `channels` is a bare string.
        ValueError: A requested channel is a `DeltaChannel`, whose state requires
            replaying pending writes through its reducer.
    """
    if isinstance(channels, str):
        msg = "channels must be a sequence of channel names, not a str"
        raise TypeError(msg)
    unique = list(dict.fromkeys(channels))
    if not unique:
        return {}
    configurable = config.get("configurable", {})
    thread_id: str = configurable["thread_id"]
    checkpoint_ns: str = configurable.get("checkpoint_ns", "")
    checkpoint_id = get_checkpoint_id(config)

    async def read(held: Mapping[_patch.Key, _patch.Base]) -> dict[str, Any]:
        rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
            _ext_sql.CHANNEL_VALUES_BY_ID_SQL
            if checkpoint_id
            else _ext_sql.CHANNEL_VALUES_LATEST_SQL,
            {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
                "channels": unique,
                "held_channels": [key[2] for key in held],
                "held_versions": [key[3] for key in held],
            },
        )
        if not rows:
            return {}
        return await saver._on_codec_thread(  # pyright: ignore[reportPrivateUsage]
            lambda: _decode_channel_values(saver, thread_id, checkpoint_ns, rows, held)
        )

    return await read_with_held_bases(saver, thread_id, checkpoint_ns, unique, read)


def get_channel_values(
    saver: OpenPostgresCheckpointer,
    config: RunnableConfig,
    channels: Sequence[str],
) -> dict[str, Any]:
    """[`aget_channel_values`][open_postgres_checkpointer.ext.aget_channel_values] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aget_channel_values(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            config,
            channels,
        )
    )
