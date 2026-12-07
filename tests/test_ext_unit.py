"""Unit tests for ``open_postgres_checkpointer.ext`` exports and input validation."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest

import open_postgres_checkpointer
from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, ext
from open_postgres_checkpointer.ext import (
    aget_channel_history,
    aget_channel_values,
    aget_latest_tuples,
)

if TYPE_CHECKING:
    from psycopg import AsyncConnection
    from psycopg_pool import AsyncConnectionPool


class _ClosedTrapPool:
    closed = False
    name = "trap"

    def connection(self) -> Any:
        msg = "pool should not be touched for empty inputs"
        raise AssertionError(msg)


def test_ext_exports_are_lazy_and_isolated_from_top_level() -> None:
    expected = {
        "ChannelVersion",
        "afork_thread",
        "aget_channel_history",
        "aget_channel_values",
        "aget_latest_tuples",
        "fork_thread",
        "get_channel_history",
        "get_channel_values",
        "get_latest_tuples",
    }
    assert set(ext.__all__) == expected
    assert expected <= set(dir(ext))
    for name in expected:
        assert not hasattr(open_postgres_checkpointer, name)
    with pytest.raises(AttributeError, match="no attribute"):
        _ = ext.nonexistent_helper


async def test_aget_latest_tuples_validates_and_short_circuits_empty() -> None:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", _ClosedTrapPool())
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(TypeError, match="not a str"):
            await aget_latest_tuples(saver, "thread-1")
        assert await aget_latest_tuples(saver, []) == {}


async def test_aget_channel_values_validates_and_short_circuits_empty() -> None:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", _ClosedTrapPool())
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(TypeError, match="not a str"):
            await aget_channel_values(
                saver, {"configurable": {"thread_id": "t"}}, "messages"
            )
        assert (
            await aget_channel_values(saver, {"configurable": {"thread_id": "t"}}, [])
            == {}
        )


async def test_aget_channel_history_validates_limit() -> None:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", _ClosedTrapPool())
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(ValueError, match="limit must be non-negative"):
            _ = [
                x
                async for x in aget_channel_history(
                    saver, {"configurable": {"thread_id": "t"}}, "messages", limit=-1
                )
            ]
        assert [
            x
            async for x in aget_channel_history(
                saver, {"configurable": {"thread_id": "t"}}, "messages", limit=0
            )
        ] == []
