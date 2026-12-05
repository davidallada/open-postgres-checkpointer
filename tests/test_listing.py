"""Thread listing's argument checks, which run before any statement."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, alist_threads

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig
    from psycopg import AsyncConnection


@pytest.mark.parametrize(
    "before",
    [
        {"configurable": {"thread_id": "t"}},  # the run config a caller gives the graph
        {"configurable": {"checkpoint_id": "c"}},
        {"configurable": {"thread_id": "t", "checkpoint_id": None}},
        {"configurable": {"thread_id": "t", "checkpoint_id": ""}},
        {"configurable": {"thread_id": None, "checkpoint_id": "c"}},
        {"configurable": {"thread_id": 123, "checkpoint_id": "c"}},
        {"configurable": {"thread_id": "t", "checkpoint_id": 123}},
        {"configurable": None},
        {},
    ],
)
async def test_a_before_that_is_no_thread_info_config_is_refused_by_name(
    before: RunnableConfig,
) -> None:
    # never opened: a check that let the cursor through would fail on the pool instead
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        "", open=False
    )
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(ValueError, match=r"before must be a ThreadInfo\.config"):
            await anext(alist_threads(saver, before=before))
        # Even with limit=0, bad `before` validation still runs before short-circuiting.
        with pytest.raises(ValueError, match=r"before must be a ThreadInfo\.config"):
            await anext(alist_threads(saver, before=before, limit=0))


async def test_before_accepts_empty_string_thread_id_and_limit_zero_short_circuits() -> (
    None
):
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        "", open=False
    )
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        # Empty thread_id is valid TEXT NOT NULL; limit=0 returns without touching the pool.
        before: RunnableConfig = {
            "configurable": {"thread_id": "", "checkpoint_id": "c"}
        }
        assert [t async for t in alist_threads(saver, before=before, limit=0)] == []


async def test_bad_before_error_does_not_leak_configurable_values() -> None:
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        "", open=False
    )
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        before: RunnableConfig = {
            "configurable": {"thread_id": "t", "api_token": "super-secret-value"}
        }
        with pytest.raises(
            ValueError, match=r"before must be a ThreadInfo\.config"
        ) as exc:
            await anext(alist_threads(saver, before=before))
        assert "super-secret-value" not in str(exc.value)
