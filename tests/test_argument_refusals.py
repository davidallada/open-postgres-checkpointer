"""Arguments the saver's prune and sweep refuse before they send a statement: each saver
here sits on a pool with no connections. And the sync saver's constructor, called as
upstream's is."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer.ext import aseed_thread_heads

from .conftest import OpenPool

if TYPE_CHECKING:
    from psycopg import AsyncConnection
    from psycopg_pool import AsyncConnectionPool


@pytest.mark.parametrize("kwargs", [{}, {"serde": None}])
def test_the_sync_saver_built_from_a_pool_names_from_conn_string(
    kwargs: dict[str, Any],
) -> None:
    with pytest.raises(TypeError, match=r"from_conn_string.*not from OpenPool"):
        OpenPostgresCheckpointer(cast("Any", OpenPool()), **kwargs)


async def test_asweep_expired_rejects_negative_idle_for() -> None:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(ValueError, match="idle_for must be non-negative"):
            await saver.asweep_expired(timedelta(seconds=-1))


@pytest.mark.parametrize("max_threads", [0, -1, -2])
async def test_a_sweep_refuses_max_threads_below_one(max_threads: int) -> None:
    """Below 1 a sweep could never make progress, so a `while report.more` loop would spin."""
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(ValueError, match="max_threads must be at least 1"):
            await saver.asweep_expired(timedelta(0), max_threads=max_threads)


@pytest.mark.parametrize("full_copies", [False, True], ids=["patches", "full-copies"])
async def test_prune_rejects_keep_last_below_one_or_with_delete(
    full_copies: bool,
) -> None:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    async with AsyncOpenPostgresCheckpointer(
        pool, full_copies_only=full_copies
    ) as saver:
        with pytest.raises(ValueError, match="keep_last"):
            await saver.aprune(["t"], keep_last=0)
        with pytest.raises(ValueError, match="keep_last"):
            await saver.aprune(["t"], strategy="delete", keep_last=2)


@pytest.mark.parametrize("full_copies", [False, True], ids=["patches", "full-copies"])
async def test_prune_and_delete_for_runs_refuse_a_str_or_an_unknown_strategy(
    full_copies: bool,
) -> None:
    """A str is refused, not taken one character per thread or run: ``"t"`` would prune
    thread ``t``; an unknown strategy is refused, not run as keep_latest. The pool has no
    connections, so each is refused before it sends a statement."""
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    async with AsyncOpenPostgresCheckpointer(
        pool, full_copies_only=full_copies
    ) as saver:
        with pytest.raises(TypeError, match="not a str"):
            await saver.aprune("t")
        with pytest.raises(TypeError, match="not a str"):
            await saver.adelete_for_runs("r-0")
        with pytest.raises(ValueError, match="Unknown prune strategy"):
            await saver.aprune(["t"], strategy="keep_last")


@pytest.mark.parametrize("max_threads", [0, -1])
async def test_seeding_heads_refuses_max_threads_below_one(max_threads: int) -> None:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(ValueError, match="max_threads must be at least 1"):
            await aseed_thread_heads(saver, max_threads=max_threads)
