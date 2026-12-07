"""Edges of the saver that answer without the database, and its channel versions.

Each saver here sits on a pool that fails any checkout: a call that sent a statement would
raise from the pool, not return.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.postgres.base import BasePostgresSaver

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.ext import (
    EXPORT_FORMAT_VERSION,
    ThreadExport,
    aimport_thread,
)

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig
    from psycopg import AsyncConnection
    from psycopg_pool import AsyncConnectionPool


class _TrapPool:
    """A pool whose every checkout fails the test."""

    closed = False
    name = "trap"

    def connection(self) -> Any:
        msg = "no statement may be sent"
        raise AssertionError(msg)


def _trapped() -> AsyncOpenPostgresCheckpointer:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", _TrapPool())
    return AsyncOpenPostgresCheckpointer(pool)


@pytest.mark.parametrize(
    "target",
    [
        {"configurable": {"thread_id": "t", "checkpoint_ns": ""}},  # the latest
        {"configurable": {"thread_id": "t", "checkpoint_id": "01"}},
    ],
    ids=["latest", "by-id"],
)
async def test_delta_history_of_no_channels_is_empty_and_sends_no_statement(
    target: RunnableConfig,
) -> None:
    async with _trapped() as saver:
        assert await saver.aget_delta_channel_history(config=target, channels=[]) == {}


@pytest.mark.parametrize("target", [None, "elsewhere", ""])
async def test_importing_an_empty_bundle_writes_nothing_and_names_its_thread(
    target: str | None,
) -> None:
    bundle = ThreadExport(
        format_version=EXPORT_FORMAT_VERSION,
        thread_id="source",
        checkpoints=(),
        blobs=(),
        writes=(),
    )
    async with _trapped() as saver:
        dest = await aimport_thread(saver, bundle, target_thread_id=target)

    assert dest == ("source" if target is None else target)


# upstream's get_next_version reads nothing from its instance
_UPSTREAM: Any = None


@pytest.mark.parametrize(
    "current",
    [
        None,
        0,
        1,
        41,
        2**40,
        "00000000000000000000000000000007.0.5",
        f"{2**70:032}.0.25",
    ],
)
async def test_next_version_matches_upstreams_for_none_int_and_str(
    current: Any,
) -> None:
    async with _trapped() as saver:
        ours = saver.get_next_version(current, None)
    theirs = BasePostgresSaver.get_next_version(_UPSTREAM, current, None)

    # the part before the first dot is the version; after it, a random tie-breaker
    assert ours.split(".")[0] == theirs.split(".")[0]
