"""A database only upstream wrote reads back through our saver as through upstream's.

``upstream_written_db`` holds real graph threads (plain, ``DeltaChannel``, subgraph,
interrupted) and the committed corpus, and records upstream's own reads of them. Adopting
a database in place (docs/compatibility.md) means our saver returns exactly those reads.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

from .conftest import checkpoint_key, without_token

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


@pytest.fixture
async def savers(
    upstream_written_db: UpstreamWrittenDb,
) -> AsyncIterator[tuple[AsyncOpenPostgresCheckpointer, AsyncPostgresSaver]]:
    """Ours, set up, and upstream's saver on ``upstream_written_db``."""
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(upstream_written_db.uri) as ours,
        AsyncPostgresSaver.from_conn_string(upstream_written_db.uri) as upstream,
    ):
        # adds only our own tables; upstream's rows are read as they are
        await ours.setup()
        yield ours, upstream


async def test_listing_returns_upstreams_tuples_in_upstreams_order(
    savers: tuple[AsyncOpenPostgresCheckpointer, AsyncPostgresSaver],
) -> None:
    ours, upstream = savers

    mine = [without_token(t) async for t in ours.alist(None)]
    theirs = [t async for t in upstream.alist(None)]

    assert len(theirs) > 100  # the corpus plus four graph threads
    assert mine == theirs  # a list: the order is part of the contract


async def test_each_checkpoint_reads_as_upstreams_get_tuple_reads_it(
    upstream_written_db: UpstreamWrittenDb,
    savers: tuple[AsyncOpenPostgresCheckpointer, AsyncPostgresSaver],
) -> None:
    ours, upstream = savers
    configs = [t.config for t in upstream_written_db.checkpoints.values()]

    mine = [await ours.aget_tuple(c) for c in configs]
    theirs = [await upstream.aget_tuple(c) for c in configs]

    assert len(configs) > 100
    assert [t and without_token(t) for t in mine] == theirs


async def test_each_graph_thread_has_upstreams_state_and_history(
    upstream_written_db: UpstreamWrittenDb,
    savers: tuple[AsyncOpenPostgresCheckpointer, AsyncPostgresSaver],
) -> None:
    ours, upstream = savers
    for thread, (builder, expected) in upstream_written_db.states.items():
        config = {"configurable": {"thread_id": thread}}
        mine = builder.compile(checkpointer=ours)
        theirs = builder.compile(checkpointer=upstream)

        assert without_token(await mine.aget_state(config)) == expected, thread
        assert [without_token(s) async for s in mine.aget_state_history(config)] == [
            s async for s in theirs.aget_state_history(config)
        ], thread


async def test_delta_history_of_every_delta_checkpoint_matches_upstreams(
    upstream_written_db: UpstreamWrittenDb,
    savers: tuple[AsyncOpenPostgresCheckpointer, AsyncPostgresSaver],
) -> None:
    ours, upstream = savers
    db = upstream_written_db
    delta = [t for (thread, _, _), t in db.checkpoints.items() if "delta" in thread]

    for t in delta:
        assert await ours.aget_delta_channel_history(
            config=t.config, channels=["messages"]
        ) == await upstream.aget_delta_channel_history(
            config=t.config, channels=["messages"]
        ), t.config

    # seed-delta (graph), delta-01 (no snapshot) and delta-02 (snapshot blobs)
    assert {checkpoint_key(t)[0] for t in delta} >= {
        "seed-delta",
        "delta-01",
        "delta-02",
    }
