"""Targeted read helpers: batch latest checkpoints and named-channel reads."""

from __future__ import annotations

import asyncio
from functools import partial
from typing import TYPE_CHECKING, Any, LiteralString, TypeVar

from langgraph.checkpoint.base import get_checkpoint_id, writes_sort_key
from langgraph.checkpoint.serde.types import (
    _DeltaSnapshot,  # pyright: ignore[reportPrivateUsage]
)

from open_postgres_checkpointer import PatchError, _patch, aio
from open_postgres_checkpointer._errors import without_stop_iteration
from open_postgres_checkpointer._twins import run_twin
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext._arguments import distinct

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
    thread_ids: Iterable[str],
    checkpoint_ns: str,
    channels: Iterable[str],
    read: Callable[[Mapping[_patch.Key, _patch.Base]], Awaitable[_T]],
) -> _T:
    """``read``, given the bases ``saver`` holds for ``channels`` of ``thread_ids`` so that
    the database need not send them; given none, once more, when a held one turns out not to
    be the stored one. The saver then forgets those bases, as ``aget_tuple`` does: a put that
    patched against a stale one would store a value no other saver can read.

    Otherwise it leaves the base cache, its order and counters included, as it is: they serve
    the saver's own puts and reads."""
    wanted = set(channels)
    held = {
        (thread_id, checkpoint_ns, channel, base.version): base
        for thread_id in thread_ids
        for channel, base in saver._base_cache.scope_bases(  # pyright: ignore[reportPrivateUsage]
            thread_id, checkpoint_ns
        ).items()
        if channel in wanted
    }
    try:
        return await read(held)
    except _patch.StaleCachedBaseError:
        for thread_id, ns, channel, _ in held:
            saver._base_cache.drop((thread_id, ns, channel))  # pyright: ignore[reportPrivateUsage]
        return await read({})


def stored_values(
    rows: Iterable[tuple[_patch.Key, DictRow]], held: Mapping[_patch.Key, _patch.Base]
) -> _patch.Stored:
    """The value rows of one ext read, ready to decode. ``held`` is the bases the read's
    statement was told the saver holds: it sends such a base's row without its bytes, so a
    patch on it raises `StaleCachedBaseError` when the held bytes are not the row's. A held
    base that is itself a wanted value comes with its bytes, and other bytes than the held
    ones raise it here. Call it off the event loop: it decodes those values."""
    encoded: dict[_patch.Key, _patch.Encoded] = {}
    skipped: set[_patch.Key] = set()
    for key, row in rows:
        typ: str = row["type"]
        blob: bytes | None = row["blob"]
        # "empty" is upstream's type for a channel with no value, which has no bytes either
        if blob is None and typ != "empty":
            skipped.add(key)
        encoded[key] = _patch.Encoded(typ, blob or b"", row["base_version"])
    stored = _patch.Stored(encoded, keep=held, cached_bases=held, skipped_bases=skipped)
    for key in held.keys() & (encoded.keys() - skipped):
        try:
            _, raw = stored.raw(key)
        except PatchError:
            continue  # unreadable, which the caller learns when it comes to that value
        if raw != held[key].prefix.dict_content:
            raise _patch.StaleCachedBaseError(key)
    return stored


def write_order(row: DictRow) -> Any:
    """The sort key of a pending write: LangGraph applies a step's writes in this order."""
    return writes_sort_key(
        task_path=row["task_path"], task_id=row["task_id"], idx=row["idx"]
    )


def load_write(saver: AsyncOpenPostgresCheckpointer, row: DictRow) -> Any:
    """The value of a pending write."""
    return saver.serde.loads_typed(
        _patch.decode(row["type"], row["blob"], None, "pending write")
    )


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
    unique = distinct(thread_ids, "thread_ids", "thread IDs")
    if not unique:
        return {}
    rows = await saver._fetch_tuples(  # pyright: ignore[reportPrivateUsage]
        _ext_sql.LATEST_TUPLES_SQL,
        {"thread_ids": unique, "checkpoint_ns": checkpoint_ns},
    )
    if not rows:
        return {}
    # Not a codec thread of the saver: decoding many threads would hold up the puts and
    # reads that share it; unprimed, _load_page touches no saver state.
    tuples, _ = await asyncio.to_thread(
        without_stop_iteration,
        lambda: saver._load_page(rows),  # pyright: ignore[reportPrivateUsage]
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
    return run_twin(saver, aget_latest_tuples, thread_ids, checkpoint_ns=checkpoint_ns)


def _delta_channel_error(thread_id: str, channel: str) -> ValueError:
    msg = (
        f"channel {channel!r} of thread {thread_id!r} is a DeltaChannel; a channel-value "
        + "read returns committed values only and cannot replay pending writes (use "
        + "graph.aget_state or aget_delta_channel_history instead)"
    )
    return ValueError(msg)


def _decode_channel_values(
    saver: AsyncOpenPostgresCheckpointer,
    checkpoint_ns: str,
    rows: Sequence[DictRow],
    held: Mapping[_patch.Key, _patch.Base],
) -> dict[str, dict[str, Any]]:
    """Decode each thread's requested channels from `_ext_sql.CHANNEL_VALUES_*_SQL` rows."""
    stored = stored_values(
        (
            ((row["thread_id"], checkpoint_ns, row["channel"], row["version"]), row)
            for row in rows
            if row["kind"] == "b"
        ),
        held,
    )
    by_thread: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row["kind"] != "c":
            continue
        thread_id: str = row["thread_id"]
        channel: str = row["channel"]
        values = by_thread.setdefault(thread_id, {})
        if row["is_delta"]:
            raise _delta_channel_error(thread_id, channel)
        version: str | None = row["version"]
        if version is not None:
            key = (thread_id, checkpoint_ns, channel, version)
            vrow = stored.rows.get(key)
            if vrow is not None and vrow.typ != "empty":
                decoded = saver.serde.loads_typed(stored.raw(key))
                if isinstance(decoded, _DeltaSnapshot):
                    raise _delta_channel_error(thread_id, channel)
                # as in core's `_load_tuple`
                if not (
                    row["has_inline"] and saver._inline_wins(decoded, row["inline"])  # pyright: ignore[reportPrivateUsage]
                ):
                    values[channel] = decoded
                    continue
        if row["has_inline"]:
            values[channel] = row["inline"]
    return by_thread


async def _read_channel_values(
    saver: AsyncOpenPostgresCheckpointer,
    statement: LiteralString,
    params: Mapping[str, object],
    thread_ids: Sequence[str],
    checkpoint_ns: str,
    channels: Sequence[str],
    on_thread: Callable[
        [Callable[[], dict[str, dict[str, Any]]]],
        Awaitable[dict[str, dict[str, Any]]],
    ]
    | None = None,
) -> dict[str, dict[str, Any]]:
    """Run ``statement``, one of `_ext_sql.CHANNEL_VALUES_*_SQL`, and decode its rows
    through ``on_thread``, or on the saver's codec thread for a conversation of their size.
    ``params`` are its parameters that pick the checkpoints."""

    async def read(
        held: Mapping[_patch.Key, _patch.Base],
    ) -> dict[str, dict[str, Any]]:
        rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
            statement,
            {
                **params,
                "checkpoint_ns": checkpoint_ns,
                "channels": channels,
                "held_threads": [key[0] for key in held],
                "held_channels": [key[2] for key in held],
                "held_versions": [key[3] for key in held],
            },
        )
        if not rows:
            return {}
        decode = partial(_decode_channel_values, saver, checkpoint_ns, rows, held)
        if on_thread is not None:
            return await on_thread(decode)
        size = sum(base.raw_len for base in held.values()) + sum(
            _patch.raw_len(r["type"], r["blob"]) for r in rows if r["blob"] is not None
        )
        return await saver._on_codec_thread(  # pyright: ignore[reportPrivateUsage]
            decode,
            large=size >= aio._LARGE_BYTES,  # pyright: ignore[reportPrivateUsage]
        )

    return await read_with_held_bases(saver, thread_ids, checkpoint_ns, channels, read)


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
    unique = distinct(channels, "channels", "channel names")
    if not unique:
        return {}
    configurable = config.get("configurable", {})
    thread_id: str = configurable["thread_id"]
    checkpoint_id = get_checkpoint_id(config)
    by_thread = await _read_channel_values(
        saver,
        _ext_sql.CHANNEL_VALUES_BY_ID_SQL
        if checkpoint_id
        else _ext_sql.CHANNEL_VALUES_LATEST_SQL,
        {"thread_id": thread_id, "checkpoint_id": checkpoint_id},
        [thread_id],
        configurable.get("checkpoint_ns", ""),
        unique,
    )
    return by_thread.get(thread_id, {})


def get_channel_values(
    saver: OpenPostgresCheckpointer,
    config: RunnableConfig,
    channels: Sequence[str],
) -> dict[str, Any]:
    """[`aget_channel_values`][open_postgres_checkpointer.ext.aget_channel_values] for the sync saver."""
    return run_twin(saver, aget_channel_values, config, channels)


async def aget_latest_channel_values(
    saver: AsyncOpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    channels: Sequence[str],
    *,
    checkpoint_ns: str = "",
) -> dict[str, dict[str, Any]]:
    """Read only the requested committed channels of each thread's latest checkpoint, in one
    round trip.

    Each thread's values are what
    [`aget_channel_values`][open_postgres_checkpointer.ext.aget_channel_values] returns for
    it: requested channels absent from its checkpoint are omitted, and pending writes are
    not read or overlaid. Threads with no checkpoint in `checkpoint_ns` are omitted, so a
    thread that holds none of `channels` maps to `{}`. Returns `{}` when `thread_ids` or
    `channels` is empty.

    Args:
        saver: Checkpointer whose database to query.
        thread_ids: Thread IDs to read.
        channels: Channel names to load.
        checkpoint_ns: Checkpoint namespace to read (default `""`, the root namespace).

    Raises:
        TypeError: `thread_ids` or `channels` is a bare string.
        ValueError: A requested channel is a `DeltaChannel` in one of the threads, whose
            state requires replaying pending writes through its reducer.
    """
    unique_threads = distinct(thread_ids, "thread_ids", "thread IDs")
    unique_channels = distinct(channels, "channels", "channel names")
    if not unique_threads or not unique_channels:
        return {}
    by_thread = await _read_channel_values(
        saver,
        _ext_sql.CHANNEL_VALUES_LATEST_OF_THREADS_SQL,
        {"thread_ids": unique_threads},
        unique_threads,
        checkpoint_ns,
        unique_channels,
        # Not the codec thread, as in `aget_latest_tuples`.
        partial(asyncio.to_thread, without_stop_iteration),
    )
    return {tid: by_thread[tid] for tid in unique_threads if tid in by_thread}


def get_latest_channel_values(
    saver: OpenPostgresCheckpointer,
    thread_ids: Sequence[str],
    channels: Sequence[str],
    *,
    checkpoint_ns: str = "",
) -> dict[str, dict[str, Any]]:
    """[`aget_latest_channel_values`][open_postgres_checkpointer.ext.aget_latest_channel_values]
    for the sync saver."""
    return run_twin(
        saver,
        aget_latest_channel_values,
        thread_ids,
        channels,
        checkpoint_ns=checkpoint_ns,
    )
