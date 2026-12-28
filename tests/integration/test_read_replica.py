# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A second saver on a pool to a hot standby, as docs/adoption.md ("Reading from a replica")
describes: it serves reads, its writes fail, and a read taken while the standby lags is safe
to hand to the primary's saver but not to a graph run there.
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, NamedTuple

import pytest
from psycopg.conninfo import make_conninfo
from psycopg.errors import ReadOnlySqlTransaction

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    ThreadConflictError,
    alist_threads,
)
from open_postgres_checkpointer.ext import (
    aget_channel_values,
    aget_latest_tuples,
    aget_status,
    athread_digest,
    averify,
)

from . import _schema_mode
from ._lifecycle import (
    META,
    all_read_back,
    big_graph,
    config,
    counts,
    execute,
    fetch,
    grow,
    new_checkpoint,
    read_config,
    run_turns,
    step_value,
    user_message,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Iterator

pytestmark = pytest.mark.integration


class _Servers(NamedTuple):
    primary: str
    standby: str


@pytest.fixture(scope="module")
def servers() -> Iterator[_Servers]:
    """A primary of its own, not the session's, and a hot standby streaming from it."""
    from testcontainers.community.postgres import PostgresContainer
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy

    image = f"postgres:{os.environ.get('OPC_POSTGRES_VERSION', '16')}"
    with PostgresContainer(image) as pg:
        code, output = pg.exec(
            [
                "bash",
                "-c",
                'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
                + ' && gosu postgres pg_ctl reload -D "$PGDATA"',
            ]
        )
        assert code == 0, output
        pg_id = pg.get_wrapped_container().id
        assert pg_id is not None
        standby = (
            DockerContainer(image)
            .with_envs(
                PGHOST=pg.get_docker_client().bridge_ip(pg_id),
                PGUSER=pg.username,
                PGPASSWORD=pg.password,
            )
            # -R writes the standby settings; the entrypoint skips initdb on a data
            # directory that is already there. As postgres: on 18 it creates $PGDATA's
            # parent too, which the server must be able to enter.
            .with_command(
                [
                    "bash",
                    "-c",
                    'gosu postgres pg_basebackup -D "$PGDATA" -R -X stream -c fast'
                    + " && exec docker-entrypoint.sh postgres",
                ]
            )
            .with_exposed_ports(5432)
            .waiting_for(LogMessageWaitStrategy("ready to accept read-only"))
        )
        primary_uri = pg.get_connection_url(driver=None)
        asyncio.run(_schema_mode.prepare(primary_uri))
        with standby:
            yield _Servers(
                primary_uri,
                make_conninfo(
                    primary_uri,
                    host=standby.get_container_host_ip(),
                    port=str(standby.get_exposed_port(5432)),
                ),
            )


async def _until(uri: str, condition: str) -> None:
    for _ in range(300):
        if await fetch(uri, f"SELECT {condition}") == [(True,)]:  # pyright: ignore[reportArgumentType]
            return
        await asyncio.sleep(0.05)
    pytest.fail(f"never true: {condition}")


async def _replayed(servers: _Servers) -> None:
    """Wait until the standby has replayed everything the primary has written."""
    ((lsn,),) = await fetch(servers.primary, "SELECT pg_current_wal_lsn()::text")
    await _until(servers.standby, f"pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn")


@asynccontextmanager
async def _lagging(servers: _Servers) -> AsyncGenerator[None]:
    """The standby caught up, then replaying nothing until the block ends."""
    await _replayed(servers)
    await execute(servers.standby, "SELECT pg_wal_replay_pause()")
    try:
        await _until(servers.standby, "pg_get_wal_replay_pause_state() = 'paused'")
        yield
    finally:
        await execute(servers.standby, "SELECT pg_wal_replay_resume()")


@pytest.fixture
async def primary(
    servers: _Servers,
) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(servers.primary) as saver:
        await saver.setup()
        yield saver


@pytest.fixture
async def replica(
    servers: _Servers, primary: AsyncOpenPostgresCheckpointer
) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    await _replayed(servers)
    assert await fetch(servers.standby, "SELECT pg_is_in_recovery()") == [(True,)]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(servers.standby) as saver:
        yield saver


async def test_a_saver_on_a_hot_standby_serves_every_read(
    servers: _Servers,
    primary: AsyncOpenPostgresCheckpointer,
    replica: AsyncOpenPostgresCheckpointer,
) -> None:
    last = await grow(primary, "reads", 12)
    await primary.aput_writes(last, [("m", "pending")], "task-1")
    delta = big_graph().compile(checkpointer=primary)
    await run_turns(delta, "reads-delta", 4)
    assert (await counts(servers.primary, "reads"))["opc_blob_patch"] > 0
    await _replayed(servers)

    await replica.setup()  # both ledgers are current: it only reads them

    assert await all_read_back(replica, "reads") == 12
    tip = await replica.aget_tuple(config("reads"))
    assert tip is not None
    assert [(c, v) for _, c, v in tip.pending_writes or []] == [("m", "pending")]
    # rebuilds the DeltaChannels, through aget_delta_channel_history
    state = await delta.aget_state(config("reads-delta"))
    on_replica = big_graph().compile(checkpointer=replica)
    assert (await on_replica.aget_state(config("reads-delta"))).values == state.values
    threads = {
        t.config.get("configurable", {})["thread_id"]
        async for t in alist_threads(replica)
    }
    assert {"reads", "reads-delta"} <= threads
    latest = await aget_latest_tuples(replica, ["reads"])
    assert latest["reads"].checkpoint["channel_values"]["m"] == step_value(12)
    assert await aget_channel_values(replica, config("reads"), ["m"]) == {
        "m": step_value(12)
    }
    verified = await averify(replica, thread_ids=["reads", "reads-delta"])
    assert verified.problems == ()
    assert verified.values >= 12
    assert (await averify(replica)).threads >= 2
    digest = await athread_digest(replica, "reads-delta")
    assert digest == await athread_digest(primary, "reads-delta") is not None


async def test_a_hot_standbys_status(
    servers: _Servers,
    primary: AsyncOpenPostgresCheckpointer,
    replica: AsyncOpenPostgresCheckpointer,
) -> None:
    await grow(primary, "status", 3)
    await execute(servers.primary, "ANALYZE")
    await _replayed(servers)
    status = await aget_status(replica)
    assert status.in_recovery
    assert status.failures == status.notes == ()
    # the standby's own counters say nothing about the primary's rows
    assert {t.dead_rows for t in status.tables} == {None}
    assert {t.name: t.has_statistics for t in status.tables}["opc_blob_patch"] is True


async def test_every_write_on_a_hot_standby_fails(
    servers: _Servers,
    primary: AsyncOpenPostgresCheckpointer,
    replica: AsyncOpenPostgresCheckpointer,
) -> None:
    await grow(primary, "writes", 2)
    await _replayed(servers)
    read = await read_config(replica, "writes")
    before = await counts(servers.primary, "writes")

    app = big_graph().compile(checkpointer=replica)
    for write in (
        replica.aput(read, new_checkpoint("c03", {}, {}), META, {}),
        replica.aput_writes(read, [("m", "x")], "task-1"),
        replica.adelete_thread("writes"),
        replica.aprune(["writes"]),
        replica.acopy_thread("writes", "copy"),
        app.ainvoke(user_message("a run on the replica"), config("writes-run")),
    ):
        with pytest.raises(ReadOnlySqlTransaction):
            await write

    assert await counts(servers.primary, "writes") == before


async def test_the_primarys_saver_refuses_a_lagging_reads_config(
    servers: _Servers,
    primary: AsyncOpenPostgresCheckpointer,
    replica: AsyncOpenPostgresCheckpointer,
) -> None:
    last = await grow(primary, "stale", 2)
    async with _lagging(servers):
        await primary.aput(last, new_checkpoint("c03", {}, {}), META, {})
        stale = await read_config(replica, "stale")
    assert stale.get("configurable", {})["checkpoint_id"] == "c02"

    with pytest.raises(ThreadConflictError):
        await primary.aput(stale, new_checkpoint("c04", {}, {}), META, {})
    with pytest.raises(ThreadConflictError):
        await primary.aput_writes(stale, [("m", "x")], "task-1")


async def test_a_run_on_the_primary_from_a_lagging_states_config_forks_the_thread(
    servers: _Servers,
    primary: AsyncOpenPostgresCheckpointer,
    replica: AsyncOpenPostgresCheckpointer,
) -> None:
    """Not refused: LangGraph reads the ``checkpoint_id`` it is given again, on the primary,
    and the fence sees that fresh read. Time travel, as with any old config."""
    app = big_graph().compile(checkpointer=primary)
    await app.ainvoke(user_message("first"), config("fork"))
    async with _lagging(servers):
        await app.ainvoke(user_message("second"), config("fork"))
        lagging = (
            await big_graph().compile(checkpointer=replica).aget_state(config("fork"))
        )

    async def texts() -> list[Any]:
        state = await app.aget_state(config("fork"))
        return [m.content for m in state.values["messages"] if m.type == "human"]

    await app.ainvoke(user_message("third"), config("fork"))  # the thread id alone
    assert await texts() == ["first", "second", "third"]
    await app.ainvoke(user_message("from the lagging state"), lagging.config)
    assert await texts() == ["first", "from the lagging state"]
