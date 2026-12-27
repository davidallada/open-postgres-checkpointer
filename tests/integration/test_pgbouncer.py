# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The saver behind PgBouncer in transaction pooling mode, set up as docs/adoption.md
("Behind a connection pooler") recommends: ``setup()`` on a direct connection, every other
call through the pooler, where each transaction can land on another server connection.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import pytest
from psycopg import AsyncConnection, capabilities
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool, AsyncNullConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    ThreadConflictError,
)

from ._lifecycle import (
    all_read_back,
    config,
    counts,
    grow,
    put_checkpoint,
    read_config,
    root_ids,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Iterator

    from testcontainers.community.postgres import PostgresContainer
    from testcontainers.core.container import DockerContainer

pytestmark = pytest.mark.integration

# Bumped by hand: tag and digest together.
PGBOUNCER_IMAGE = "edoburu/pgbouncer:v1.26.1-p0@sha256:488422e38cff912895d0d65d8963fcd306e6ac589a724398b6eb8e294e94d624"


@pytest.fixture(scope="module")
def pgbouncer(postgres_container: PostgresContainer) -> Iterator[DockerContainer]:
    """PgBouncer in transaction mode in front of the session's Postgres, every database
    name routed to it, prepared statements tracked."""
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy

    pg = postgres_container
    pg_id = pg.get_wrapped_container().id
    assert pg_id is not None
    pg_ip = pg.get_docker_client().bridge_ip(pg_id)
    container = (
        DockerContainer(PGBOUNCER_IMAGE)
        .with_envs(
            # no database name: the image writes the `*` fallback entry
            DATABASE_URL=f"postgres://{pg.username}:{pg.password}@{pg_ip}:{pg.port}/",
            AUTH_TYPE="scram-sha-256",
            POOL_MODE="transaction",
            MAX_PREPARED_STATEMENTS="200",
        )
        .with_exposed_ports(5432)
        .waiting_for(LogMessageWaitStrategy("process up"))
    )
    with container:
        yield container


def _through(pgbouncer: DockerContainer, uri: str) -> str:
    return make_conninfo(
        uri,
        host=pgbouncer.get_container_host_ip(),
        port=str(pgbouncer.get_exposed_port(5432)),
    )


@asynccontextmanager
async def _null_pool_unprepared(
    uri: str,
) -> AsyncGenerator[AsyncOpenPostgresCheckpointer]:
    """The setup docs/adoption.md recommends behind a pooler."""
    pool: AsyncNullConnectionPool[AsyncConnection[Any]] = AsyncNullConnectionPool(
        uri, kwargs={"autocommit": True, "prepare_threshold": None}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        yield saver


@pytest.fixture(params=["null-pool-unprepared", "from-conn-string-prepared"])
async def pooled(
    request: Any, db: str, pgbouncer: DockerContainer
) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    """Our saver on ``db`` (set up directly) through PgBouncer: the recommended null pool
    without prepared statements, then ``from_conn_string``'s defaults (prepared on first use)."""
    uri = _through(pgbouncer, db)
    if request.param == "null-pool-unprepared":
        async with _null_pool_unprepared(uri) as saver:
            yield saver
        return
    if not capabilities.has_send_close_prepared():
        pytest.skip("psycopg needs libpq 17+ to prepare statements through PgBouncer")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        yield saver


async def test_puts_writes_and_reads_round_trip_through_pgbouncer(
    pooled: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    last = await grow(pooled, "t", 5)
    await pooled.aput_writes(last, [("m", "pending")], "task-1")

    assert await all_read_back(pooled, "t") == 5
    tip = await pooled.aget_tuple(config("t"))
    assert tip is not None
    assert [(c, v) for _, c, v in tip.pending_writes or []] == [("m", "pending")]
    assert (await counts(db, "t"))["opc_blob_patch"] > 0  # the patch path ran


async def test_delete_thread_through_pgbouncer_removes_every_row(
    pooled: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(pooled, "t", 3)

    await pooled.adelete_thread("t")

    assert set((await counts(db, "t")).values()) == {0}


async def test_copy_and_prune_through_pgbouncer_keep_what_they_promise(
    pooled: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Both send their opening statements in one pipeline inside their transaction."""
    await grow(pooled, "t", 5)

    await pooled.acopy_thread("t", "copy")
    await pooled.aprune(["t"], keep_last=2)

    assert await all_read_back(pooled, "copy") == 5
    assert await all_read_back(pooled, "t") == 2
    assert (await counts(db, "t"))["checkpoints"] == 2


async def test_the_fence_refuses_the_losing_run_through_pgbouncer(
    pooled: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Each call is its own transaction, so the two runs' calls can reach different server
    connections; the head row still refuses the run that did not claim it first."""
    await put_checkpoint(pooled, config("t"), "01")
    read_a = await read_config(pooled, "t")
    read_b = await read_config(pooled, "t")
    await pooled.aput_writes(read_a, [("__resume__", ["a"])], "t-a")

    with pytest.raises(ThreadConflictError):
        await pooled.aput_writes(read_b, [("__resume__", ["b"])], "t-b")
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(pooled, read_b, "b1")
    await put_checkpoint(pooled, read_a, "a1")
    assert await root_ids(db, "t") == ["01", "a1"]


@pytest.mark.parametrize("prepare_threshold", [None, 0])
async def test_savers_for_two_schemas_share_a_pool_through_pgbouncer(
    db: str, pgbouncer: DockerContainer, prepare_threshold: int | None
) -> None:
    """Where a ``search_path`` would be reset, or be another client's, between two calls."""
    if prepare_threshold is not None and not capabilities.has_send_close_prepared():
        pytest.skip("psycopg needs libpq 17+ to prepare statements through PgBouncer")
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        _through(pgbouncer, db),
        kwargs={"autocommit": True, "prepare_threshold": prepare_threshold},
        max_size=4,
        open=False,
    )
    schemas = ("tenant_a", "Tenant B")
    for schema in schemas:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(
            db, schema=schema
        ) as direct:
            await direct.setup()
    async with pool:
        savers = [AsyncOpenPostgresCheckpointer(pool, schema=s) for s in schemas]
        await asyncio.gather(*(grow(s, "t", 3 + i) for i, s in enumerate(savers)))
        await savers[0].acopy_thread("t", "copy")
        await savers[1].adelete_thread("copy")

        assert [await all_read_back(s, "t") for s in savers] == [3, 4]
        assert await all_read_back(savers[0], "copy") == 3
        for saver in savers:
            await saver.aclose()
    assert set((await counts(db, "t")).values()) == {0}
