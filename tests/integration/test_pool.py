"""Pool handling against real Postgres: the pools the saver refuses, closed, null and
single-connection pools, ``from_conn_string`` options, backend restarts and checkout
checks, prepared statements, ``aclose``, statement timeouts and a non-public schema.
"""

from __future__ import annotations

import asyncio
import gc
import os
import weakref
from contextlib import nullcontext
from datetime import timedelta
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from langgraph._internal import _serde
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from psycopg import AsyncConnection, OperationalError, capabilities
from psycopg.errors import LockNotAvailable, QueryCanceled
from psycopg_pool import AsyncConnectionPool, AsyncNullConnectionPool, PoolClosed

from open_postgres_checkpointer import (
    OpenPostgresCheckpointer,
    _connection,
    _migrations,
    open_pool,
)
from open_postgres_checkpointer._errors import (
    CheckpointerError,
    MigrationError,
    PoolConfigError,
)
from open_postgres_checkpointer.aio import (
    AsyncOpenPostgresCheckpointer,
    SweepReport,
)

from ._lifecycle import (
    INSERT_BLOB,
    META,
    T_CONFIG,
    barrier,
    big_graph,
    config,
    counts,
    execute,
    exit_code_in_fork,
    fetch,
    grow,
    install_barrier,
    listing_index_valid,
    messages,
    new_checkpoint,
    opc_ledger,
    put_checkpoint,
    put_on_empty,
    run_turns,
    wait_for_lock,
)
from ._schema_mode import PREFIX, skip_if_on
from .conftest import _Chat, _chat_graph

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


async def test_a_pool_without_autocommit_is_refused(fresh_db: str) -> None:
    """Refused before any query: on a database with no tables, a query would raise
    MigrationError instead."""
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        fresh_db, kwargs={"autocommit": False}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(PoolConfigError):
            await saver.adelete_thread("t")
        with pytest.raises(PoolConfigError):
            await saver.setup()


async def test_a_graph_returned_by_a_helper_that_built_its_saver_still_runs(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under LANGGRAPH_STRICT_MSGPACK, ``compile()`` keeps only an allowlist clone."""
    monkeypatch.setattr(_serde, "STRICT_MSGPACK_ENABLED", True)
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, kwargs={"autocommit": True}, open=False
    )
    async with pool:

        def build() -> tuple[Any, weakref.ref[AsyncOpenPostgresCheckpointer]]:
            saver = AsyncOpenPostgresCheckpointer(pool, serde=strict)
            graph = _chat_graph(_Chat).compile(checkpointer=saver)
            assert graph.checkpointer is not saver
            return graph, weakref.ref(saver)

        graph, owner = build()
        gc.collect()
        state = await graph.ainvoke(
            {"messages": [{"role": "user", "content": "hi"}]}, config("t")
        )
        assert len(state["messages"]) == 2
        saver = owner()
        assert saver is not None
        await saver.aclose()


async def test_writes_after_from_conn_string_exits_raise_pool_closed(db: str) -> None:
    """Writes after ``from_conn_string`` exits must raise ``PoolClosed``, as reads do."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        pass
    config: Any = {"configurable": {**T_CONFIG["configurable"], "checkpoint_id": "c"}}

    with pytest.raises(PoolClosed):
        await saver.aput_writes(config, [("channel", 1)], "task")


async def test_a_put_on_a_pool_nobody_opened_does_not_call_it_closed(db: str) -> None:
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, kwargs={"autocommit": True}, open=False
    )
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(PoolClosed, match="or never opened"):
            await put_checkpoint(saver, config("t"), "01", [1])


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
@pytest.mark.parametrize(
    "parent",
    [
        "builds the saver",
        "builds it on a loop",
        "ran setup() on a null pool",
        "ran setup() on a null pool, and its loop runs",
    ],
)
def test_a_forked_child_can_use_a_saver_that_shares_no_connection(
    db: str, parent: str
) -> None:
    """``gunicorn --preload`` makes the saver and its pool once, and each worker opens the
    pool on its own loop. A null pool keeps no connection, so it can be open already."""
    null = "null pool" in parent
    pool: AsyncConnectionPool[AsyncConnection[Any]] = (
        AsyncNullConnectionPool if null else AsyncConnectionPool
    )(db, kwargs={"autocommit": True}, open=False)

    async def build() -> AsyncOpenPostgresCheckpointer:
        saver = AsyncOpenPostgresCheckpointer(pool)
        if null:
            await pool.open()
            await saver.setup()
        return saver

    async def in_worker() -> None:
        if not null:
            await pool.open()
        await put_checkpoint(saver, config("t"), "01", ["x" * 5000])
        read = await asyncio.to_thread(saver.get_tuple, config("t"))  # on this loop
        assert read is not None
        assert read.checkpoint["channel_values"] == {"m": ["x" * 5000]}
        if not null:  # the null pool's worker tasks are on the parent's loop
            await pool.close()

    async def fork() -> int:
        return exit_code_in_fork(lambda: asyncio.run(in_worker()))

    with asyncio.Runner() as parents:
        if parent == "builds the saver":
            saver = AsyncOpenPostgresCheckpointer(pool)
        else:
            saver = parents.run(build())

        try:
            if parent.endswith("its loop runs"):
                assert parents.run(fork()) == 0
            else:
                assert exit_code_in_fork(lambda: asyncio.run(in_worker())) == 0
        finally:
            parents.run(saver.aclose())
            parents.run(pool.close())


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
@pytest.mark.parametrize(
    ("parent", "connections"),
    [
        ("codec thread runs", 0),
        ("codec thread for large ones runs", 0),
        ("pool is open and empty", 0),
        ("null pool runs a statement", 1),
    ],
)
async def test_a_forked_child_is_refused_a_saver_it_cannot_use(
    db: str, parent: str, connections: int
) -> None:
    """Without a connection to share, the codec thread, and the tasks with which a pool
    opens connections, are still only in the parent."""
    pool: AsyncConnectionPool[AsyncConnection[Any]] = (
        AsyncConnectionPool(
            db, min_size=0, max_size=1, kwargs={"autocommit": True}, open=False
        )
        if parent == "pool is open and empty"
        else AsyncNullConnectionPool(db, kwargs={"autocommit": True}, open=False)
    )

    async def in_child() -> None:
        with pytest.raises(CheckpointerError, match="before a fork"):
            await put_checkpoint(saver, config("t"), "02", ["y" * 5000])

    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        if parent == "codec thread runs":
            await put_checkpoint(saver, config("t"), "01", ["x" * 5000])
        elif parent == "codec thread for large ones runs":
            await saver._on_codec_thread(int, large=True)
        async with pool.connection() if connections else nullcontext():
            assert pool.get_stats()["pool_size"] == connections
            assert exit_code_in_fork(lambda: asyncio.run(in_child())) == 0


async def test_async_context_manager_on_external_pool_shuts_down_codec_and_keeps_pool_open(
    db: str,
) -> None:
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, kwargs={"autocommit": True}, open=False
    )
    async with pool:
        async with AsyncOpenPostgresCheckpointer(pool) as saver:
            await saver.aput(T_CONFIG, empty_checkpoint(), {}, {})
            assert await saver.aget_tuple(T_CONFIG) is not None

        assert not pool.closed
        with pytest.raises(CheckpointerError, match="closed"):
            await saver.aget_tuple(T_CONFIG)
        with pytest.raises(CheckpointerError, match="closed"):
            await saver.adelete_thread("t")
        with pytest.raises(CheckpointerError, match="closed"):
            await saver.setup()
        write_cfg: Any = {
            "configurable": {**T_CONFIG["configurable"], "checkpoint_id": "c"}
        }
        with pytest.raises(CheckpointerError, match="closed"):
            await saver.aput_writes(write_cfg, [("channel", 1)], "task")
        # The external pool remains healthy and usable by another saver.
        async with AsyncOpenPostgresCheckpointer(pool) as second:
            assert await second.aget_tuple(T_CONFIG) is not None


async def test_a_null_pool_runs_setup_and_a_round_trip(fresh_db: str) -> None:
    """The pool for a deployment behind an external pooler: it keeps no connection."""
    pool: AsyncNullConnectionPool[AsyncConnection[Any]] = AsyncNullConnectionPool(
        fresh_db, kwargs={"autocommit": True}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        await saver.setup()
        await saver.aput(T_CONFIG, empty_checkpoint(), {}, {})

        assert await saver.aget_tuple(T_CONFIG) is not None


async def test_open_pool_outlives_the_saver_it_was_passed_to(db: str) -> None:
    async with open_pool(db) as pool:
        async with AsyncOpenPostgresCheckpointer(pool) as saver:
            await saver.aput(T_CONFIG, empty_checkpoint(), {}, {})

        assert not pool.closed
        async with AsyncOpenPostgresCheckpointer(pool) as second:
            assert await second.aget_tuple(T_CONFIG) is not None
    assert pool.closed


async def test_from_conn_string_forwards_pool_and_conn_options(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PGAPPNAME", raising=False)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db,
        min_size=1,
        max_size=6,
        pool_kwargs={"timeout": 15.0},
        conn_kwargs={"application_name": "opc-pool-test"},
    ) as saver:
        assert saver.pool.min_size == 1
        assert saver.pool.max_size == 6
        assert saver.pool.timeout == 15.0
        async with saver.pool.connection() as conn:
            cur = await conn.execute("SHOW application_name")
            assert await cur.fetchone() == ("opc-pool-test",)

    # max_size < 4 without min_size auto-caps min_size instead of raising ValueError,
    # and default application_name applies when unset by URI/conn_kwargs/PGAPPNAME.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, max_size=2
    ) as small_saver:
        assert small_saver.pool.min_size == 2
        assert small_saver.pool.max_size == 2
        async with small_saver.pool.connection() as conn:
            cur = await conn.execute("SHOW application_name")
            assert await cur.fetchone() == ("open-postgres-checkpointer",)


async def _terminate_app_backends(db: str, app_name: str) -> int:
    """Terminate every Postgres backend tagged with ``app_name`` (simulates a restart)."""
    # The timeout makes Postgres wait until each backend has exited. Without it the call
    # returns once the signal is sent, up to a millisecond before the client socket shows
    # it, and a checkout inside that gap passes the socket check.
    ((terminated,),) = await fetch(
        db,
        """SELECT count(*) FROM (
               SELECT pg_terminate_backend(pid, 10000)
               FROM pg_stat_activity
               WHERE datname = current_database()
                 AND application_name = %s
                 AND pid <> pg_backend_pid()
           ) t""",
        (app_name,),
    )
    return int(terminated)


def _count_failed_checkouts(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Count the pool's checkout checks that found a dead connection; the background
    sweep's own checks go through ``AsyncConnectionPool.check_connection``, not this."""
    failed = [0]
    real = _connection.check_connection_fast

    async def counting(conn: AsyncConnection[Any]) -> None:
        try:
            await real(conn)
        except Exception:
            failed[0] += 1
            raise

    monkeypatch.setattr(_connection, "check_connection_fast", counting)
    return failed


async def test_from_conn_string_recovers_after_all_pooled_backends_terminated(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Killing every idle pooled backend (as a Postgres restart does) never fails the
    next turn. The first failed checkout starts a background pool.check() that drains
    the other dead connections, so fewer checkouts fail than backends died: without the
    sweep psycopg_pool pops and backs off on each of the four in turn (1+2+4+8 s). On
    psycopg-pool's floor version one more checkout can win the race with the sweep."""
    failed = _count_failed_checkouts(monkeypatch)
    app_name = "opc-restart-test-async"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db,
        min_size=4,
        max_size=4,
        conn_kwargs={"application_name": app_name},
    ) as saver:
        await saver.pool.wait()
        await saver.aput(T_CONFIG, empty_checkpoint(), {}, {})
        assert await _terminate_app_backends(db, app_name) == 4

        loaded = await saver.aget_tuple(T_CONFIG)

        assert loaded is not None
        assert 1 <= failed[0] < 4
        await saver.aput(loaded.config, empty_checkpoint(), {}, {})


def test_sync_from_conn_string_recovers_after_all_pooled_backends_terminated(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sync saver's pool is the async saver's, so it has the same default check."""
    failed = _count_failed_checkouts(monkeypatch)
    app_name = "opc-restart-test-sync"
    with OpenPostgresCheckpointer.from_conn_string(
        db,
        min_size=4,
        max_size=4,
        conn_kwargs={"application_name": app_name},
    ) as saver:
        saver._run(saver._saver.pool.wait())
        saver.put(T_CONFIG, empty_checkpoint(), {}, {})
        assert asyncio.run(_terminate_app_backends(db, app_name)) == 4

        assert saver.get_tuple(T_CONFIG) is not None
        assert 1 <= failed[0] < 4


class _FrozenServer:
    """Connection checks that never return, as when Postgres stops answering, once
    :meth:`start_sweep` has made a pool sweep its idle connections. Each ends after
    ``cancels`` cancellations: psycopg spends one on asking the server to cancel."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, cancels: float) -> None:
        self.sweeping = asyncio.Event()
        self.thawed = asyncio.Event()
        self.cancelled = 0
        self._fail_next = False
        real = _connection.check_connection_fast

        async def checkout_check(conn: AsyncConnection[Any]) -> None:
            if self._fail_next:
                self._fail_next = False
                raise OperationalError("a dropped idle connection")
            await real(conn)

        async def frozen(_conn: AsyncConnection[Any]) -> None:
            self.sweeping.set()
            left = cancels
            while not self.thawed.is_set():
                try:
                    await self.thawed.wait()
                except asyncio.CancelledError:
                    self.cancelled += 1
                    left -= 1
                    if left <= 0:
                        raise

        monkeypatch.setattr(_connection, "check_connection_fast", checkout_check)
        monkeypatch.setattr(
            AsyncConnectionPool, "check_connection", staticmethod(frozen)
        )

    async def start_sweep(self, pool: AsyncConnectionPool[Any]) -> None:
        await pool.wait()
        self._fail_next = True
        checkout = asyncio.create_task(pool.getconn())
        await self.sweeping.wait()
        checkout.cancel()  # it waits for a connection the sweep holds
        await asyncio.wait([checkout])


async def _leave_open_pool(
    db: str, server: _FrozenServer, *, caller_cancels: bool
) -> asyncio.Task[None]:
    """The finished task that left an ``open_pool`` block during a sweep, cancelled by its
    caller once it was waiting for the sweep if ``caller_cancels``."""
    leaving = asyncio.Event()

    async def use_pool() -> None:
        async with open_pool(db, min_size=4, max_size=4) as pool:
            await server.start_sweep(pool)
            leaving.set()

    use = asyncio.create_task(use_pool())
    await leaving.wait()
    if caller_cancels:
        use.cancel()
    await asyncio.wait([use], timeout=15)  # a hang guard, not a latency claim
    assert use.done()
    return use


@pytest.mark.parametrize("caller_cancels", [False, True])
async def test_leaving_open_pool_stops_a_sweep_stuck_on_a_frozen_server(
    db: str, monkeypatch: pytest.MonkeyPatch, *, caller_cancels: bool
) -> None:
    """psycopg_pool's check() catches a cancellation for the connection it is checking and
    goes on to the next one, so cancelling the sweep once left the exit waiting for as
    long as the server stayed frozen. A sweep left running holds up asyncio.run()
    instead, so a caller's cancellation gets through only once the sweep has ended."""
    server = _FrozenServer(monkeypatch, cancels=2)
    before = asyncio.all_tasks()
    try:
        use = await _leave_open_pool(db, server, caller_cancels=caller_cancels)
        assert use.cancelled() is caller_cancels
        assert asyncio.all_tasks() == before
    finally:
        server.thawed.set()


@pytest.mark.parametrize("caller_cancels", [False, True])
async def test_a_sweep_that_does_not_stop_holds_neither_the_exit_nor_a_cancellation(
    db: str, monkeypatch: pytest.MonkeyPatch, *, caller_cancels: bool
) -> None:
    """The exit gives up on such a sweep after ``_SWEEP_STOP_S``."""
    monkeypatch.setattr(_connection, "_SWEEP_STOP_S", 0.2)
    server = _FrozenServer(monkeypatch, cancels=float("inf"))
    try:
        use = await _leave_open_pool(db, server, caller_cancels=caller_cancels)
        assert use.cancelled() is caller_cancels
    finally:
        server.thawed.set()


async def test_an_old_libpq_is_asked_to_cancel_the_sweep_only_once(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Before libpq 17 psycopg cancels in a thread that waits for the server, so repeating
    it would block one of asyncio.to_thread()'s threads for every idle connection."""
    monkeypatch.setattr(_connection, "_SWEEP_STOP_S", 0.2)
    monkeypatch.setattr(capabilities, "has_cancel_safe", lambda: False)
    server = _FrozenServer(monkeypatch, cancels=float("inf"))
    try:
        await _leave_open_pool(db, server, caller_cancels=False)
        assert server.cancelled == 1
    finally:
        server.thawed.set()


async def test_from_conn_string_healthy_checkouts_skip_ping_and_check_none_disables(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Healthy idle sockets pay 0 network pings on checkout; passing check=None disables
    the default check so a terminated backend fails the next operation as psycopg_pool
    does by default."""
    pings = 0
    real_check = AsyncConnectionPool.check_connection

    async def spy_check(conn: AsyncConnection[Any]) -> None:
        nonlocal pings
        pings += 1
        await real_check(conn)

    monkeypatch.setattr(
        AsyncConnectionPool, "check_connection", staticmethod(spy_check)
    )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, min_size=1, max_size=1
    ) as saver:
        await saver.pool.wait()
        await saver.aput(T_CONFIG, empty_checkpoint(), {}, {})
        pings = 0
        for _ in range(5):
            assert await saver.aget_tuple(T_CONFIG) is not None
        assert pings == 0

    app_name = "opc-nocheck-test"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db,
        min_size=1,
        max_size=1,
        pool_kwargs={"check": None},
        conn_kwargs={"application_name": app_name},
    ) as saver:
        await saver.pool.wait()
        await saver.aput(T_CONFIG, empty_checkpoint(), {}, {})
        assert await _terminate_app_backends(db, app_name) == 1
        with pytest.raises(OperationalError):
            await saver.aget_tuple(T_CONFIG)


async def test_a_single_connection_pool_runs_a_graph_and_iterates_history_while_writing(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """max_size=1 is the configuration the constructor's TypeError recommends for one
    connection: a listing takes the connection a page at a time, so a write between two
    pages gets it. One item a page, so every item is a page."""
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 1)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, max_size=1, pool_kwargs={"timeout": 5.0}
    ) as saver:
        app = big_graph().compile(checkpointer=saver)
        await run_turns(app, "t", 3)
        checkpoints = len([t async for t in saver.alist(config("t"))])

        listed = 0
        async for _ in app.aget_state_history(
            config("t")
        ):  # one namespace, keyset pages
            await app.aupdate_state(config("t"), {"notes": [f"history-{listed}"]})
            listed += 1
        across = 0
        async for _ in saver.alist(
            {"configurable": {"thread_id": "t"}}
        ):  # keys, then pages
            await app.aupdate_state(config("t"), {"notes": [f"keys-{across}"]})
            across += 1

    assert listed == checkpoints
    assert across == checkpoints + listed


async def test_aclose_ends_started_operations_without_cancelling_them(db: str) -> None:
    """aclose() drains the codec thread's queued jobs instead of cancelling them, which
    would surface as a bare CancelledError. Each started operation either finishes or
    raises CheckpointerError having written nothing (seen 2026-12-07: all of them raise,
    refused at their next step), and every later call is refused."""
    async with open_pool(db) as pool:
        saver = AsyncOpenPostgresCheckpointer(pool)
        await saver.aput(config("r"), new_checkpoint("00", {}, {}), META, {})
        puts: list[asyncio.Task[Any]] = [
            asyncio.create_task(
                saver.aput(
                    config(f"t{i}"),
                    new_checkpoint(f"0{i}", {"v": messages(30)}, {"v": "1"}),
                    META,
                    {"v": "1"},
                )
            )
            for i in range(5)
        ]
        read = asyncio.create_task(saver.aget_tuple(config("r")))
        await asyncio.sleep(0)  # each has started and queued its codec job
        await saver.aclose()
        outcomes: list[Any] = await asyncio.gather(*puts, read, return_exceptions=True)

        assert {type(o) for o in outcomes if isinstance(o, BaseException)} <= {
            CheckpointerError
        }, outcomes
        async with AsyncOpenPostgresCheckpointer(pool) as reader:
            stored = [await reader.aget_tuple(config(f"t{i}")) for i in range(5)]
        assert [t is not None for t in stored] == [
            not isinstance(o, BaseException) for o in outcomes[:5]
        ]
        with pytest.raises(CheckpointerError, match="closed"):
            await saver.aget_tuple(config("r"))


@skip_if_on
async def test_setup_and_ops_on_a_non_public_schema(fresh_db: str) -> None:
    """Two savers in one database, each on its own schema through search_path: each
    sets up its own tables there and sees only its own threads."""
    await execute(fresh_db, "CREATE SCHEMA s1; CREATE SCHEMA s2")

    def on(schema: str) -> Any:
        return AsyncOpenPostgresCheckpointer.from_conn_string(
            fresh_db, conn_kwargs={"options": f"-c search_path={schema}"}
        )

    async with on("s1") as one, on("s2") as two:
        for saver, thread in ((one, "a"), (two, "b")):
            await saver.setup()
            await saver.setup()
            await saver.aput(config(thread), new_checkpoint("01", {}, {}), META, {})
        listed = {
            schema: [
                t.config["configurable"]["thread_id"] async for t in saver.alist(None)
            ]
            for schema, saver in (("s1", one), ("s2", two))
        }
        swept = await one.asweep_expired(timedelta(0))

    assert listed == {"s1": ["a"], "s2": ["b"]}
    assert swept == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await fetch(
        fresh_db,
        """SELECT table_schema, count(*) FROM information_schema.tables
           WHERE table_name IN ('checkpoints', 'checkpoint_blobs', 'checkpoint_writes',
                                'checkpoint_migrations', 'opc_blob_patch',
                                'opc_thread_head', 'opc_migrations', 'opc_patching_off')
           GROUP BY table_schema ORDER BY table_schema""",
    ) == [("s1", 8), ("s2", 8)]
    assert await fetch(fresh_db, "SELECT thread_id FROM s2.checkpoints") == [("b",)]


def _timing_out(uri: str) -> Any:
    """Our saver whose sessions cancel any statement running past 200 ms."""
    return AsyncOpenPostgresCheckpointer.from_conn_string(
        uri, conn_kwargs={"options": "-c statement_timeout=200"}
    )


async def _copy(saver: AsyncOpenPostgresCheckpointer) -> None:
    await saver.acopy_thread("t", "dst")


async def _prune(saver: AsyncOpenPostgresCheckpointer) -> None:
    await saver.aprune(["t"])


async def _sweep(saver: AsyncOpenPostgresCheckpointer) -> None:
    await saver.asweep_expired(timedelta(0))


@pytest.mark.parametrize(
    ("operation", "table", "event"),
    [
        (_copy, "checkpoints", "INSERT"),
        (_prune, "checkpoints", "DELETE"),
        (_sweep, "checkpoints", "DELETE"),
    ],
    ids=["copy", "prune", "sweep"],
)
async def test_a_statement_timeout_fails_an_operation_atomically(
    db: str,
    operation: Callable[[AsyncOpenPostgresCheckpointer], Awaitable[None]],
    table: str,
    event: LiteralString,
) -> None:
    """Held inside its statement past the session's statement_timeout, the operation
    raises QueryCanceled and changes nothing; with the barrier gone, and no timeout for a
    slow host to run into, it succeeds."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await run_turns(big_graph(delta=False).compile(checkpointer=saver), "t", 3)
    before = {thread: await counts(db, thread) for thread in ("t", "dst")}
    await install_barrier(db, table, "dst" if event == "INSERT" else "t", event)

    async with _timing_out(db) as saver:
        async with barrier(db):
            with pytest.raises(QueryCanceled):
                await operation(saver)
        assert {thread: await counts(db, thread) for thread in ("t", "dst")} == before

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await operation(saver)

    assert {thread: await counts(db, thread) for thread in ("t", "dst")} != before


async def test_a_lock_timeout_fails_a_save_and_the_saver_goes_on(db: str) -> None:
    """As docs/adoption.md says under "Limiting how long a call can take"."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, max_size=1, conn_kwargs={"options": "-c lock_timeout=200"}
    ) as saver:
        async with await AsyncConnection.connect(db) as holder:
            await holder.execute("LOCK TABLE checkpoint_blobs")
            with pytest.raises(LockNotAvailable):
                await grow(saver, "t", 1)
        assert not any((await counts(db, "t")).values())
        await grow(saver, "t", 1)
    assert (await counts(db, "t"))["checkpoints"] == 1


async def test_setup_clears_and_restores_short_statement_timeout_across_lock_wait(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """A session statement_timeout below setup()'s 1 s DDL lock wait is cleared for the
    migration pass (so ADR-0043's lock_timeout retry loop runs instead of raising
    QueryCanceled) and restored on the pooled connection afterwards (ADR-0046)."""
    uri = upstream_written_db.uri
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        uri,
        min_size=1,
        max_size=1,
        conn_kwargs={"options": "-c statement_timeout=200"},
    ) as saver:
        async with await AsyncConnection.connect(uri) as open_writer:
            await open_writer.execute(INSERT_BLOB, ("open",))
            setup = asyncio.create_task(saver.setup())
            await wait_for_lock(uri, table="checkpoint_blobs")
            await asyncio.sleep(0.4)  # past the caller's 200 ms statement_timeout
            assert not setup.done()
            await open_writer.rollback()
            await setup

        assert await opc_ledger(uri) == list(range(_migrations.OPC_HEAD + 1))
        async with saver.pool.connection() as conn:
            cur = await conn.execute("SHOW statement_timeout")
            assert await cur.fetchone() == ("200ms",)
            with pytest.raises(QueryCanceled):
                await conn.execute("SELECT pg_sleep(0.4)")


@pytest.mark.parametrize("setting", ["lock_timeout", "transaction_timeout"])
async def test_an_inherited_timeout_does_not_cancel_setups_concurrent_index_build(
    db: str, monkeypatch: pytest.MonkeyPatch, setting: str
) -> None:
    """CREATE INDEX CONCURRENTLY outwaits older writers with no limit (ADR-0043), also
    when the role or the pool sets one, and the pooled connection gets its own back."""
    ((supported,),) = await fetch(
        db, "SELECT current_setting(%s, true) IS NOT NULL", (setting,)
    )
    if not supported:
        pytest.skip(f"this server has no {setting}")
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 0.5)
    monkeypatch.setattr(_migrations, "_LOCK_BUSY_PAUSE_S", 0.05)
    # as a database set up before version 8, which builds the listing index
    await execute(db, "DROP INDEX opc_checkpoints_root_latest")
    await execute(db, "DELETE FROM opc_migrations WHERE v >= 8")

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, min_size=1, max_size=1, conn_kwargs={"options": f"-c {setting}=200"}
    ) as saver:
        async with await AsyncConnection.connect(db) as open_writer:
            await open_writer.execute(
                """INSERT INTO checkpoints (thread_id, checkpoint_id, checkpoint, metadata)
                   VALUES ('open', '1', '{}', '{}')"""
            )
            setup = asyncio.create_task(saver.setup())
            await asyncio.wait([setup], timeout=1.5)  # past both limits set above
            assert not setup.done()
            await open_writer.rollback()
            await setup

        assert await listing_index_valid(db) is True
        async with saver.pool.connection() as conn:
            cur = await conn.execute("SELECT current_setting(%s)", (setting,))
            assert await cur.fetchone() == ("200ms",)


async def test_setup_restores_configure_callback_statement_timeout(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """A timeout installed by a pool's ``configure`` callback (which bare ``RESET``
    would wipe back to the server default) is preserved by ``set_config``."""
    uri = upstream_written_db.uri

    async def configure(conn: AsyncConnection[Any]) -> None:
        await conn.execute("SET statement_timeout = '250ms'")

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        uri, min_size=1, max_size=1, pool_kwargs={"configure": configure}
    ) as saver:
        await saver.setup()
        async with saver.pool.connection() as conn:
            cur = await conn.execute("SHOW statement_timeout")
            assert await cur.fetchone() == ("250ms",)


async def test_setup_restores_statement_timeout_when_migration_deadline_expires(
    upstream_written_db: UpstreamWrittenDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Even when setup() gives up with MigrationError under a short statement_timeout,
    the pooled connection still gets its original statement_timeout back."""
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 0.3)
    uri = upstream_written_db.uri
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        uri,
        min_size=1,
        max_size=1,
        conn_kwargs={"options": "-c statement_timeout=200"},
    ) as saver:
        async with await AsyncConnection.connect(uri) as open_writer:
            await open_writer.execute(INSERT_BLOB, ("open",))
            with pytest.raises(MigrationError, match="open transaction"):
                await saver.setup()
        async with saver.pool.connection() as conn:
            cur = await conn.execute("SHOW statement_timeout")
            assert await cur.fetchone() == ("200ms",)


async def test_hot_write_statements_prepare_once_per_connection(db: str) -> None:
    """PUT_SQL, BASES_SQL and writes statements must not split across multiple prepared
    names as nullable tokens, empty/non-empty blobs or integer magnitudes vary."""
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db,
        min_size=1,
        max_size=1,
        kwargs={"autocommit": True, "prepare_threshold": 0},
        open=False,
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        # 1. Tokenless put with empty blobs (no changed blob values).
        c0 = await put_on_empty(saver, T_CONFIG, "0001")
        # 2. Tokenless put with non-empty blobs.
        await put_on_empty(saver, c0, "0002", {"m": ["a" * 2000]}, "01")

        # 3. Fenced put (small seq < 32768) with patch blob.
        read = await saver.aget_tuple(T_CONFIG)
        assert read is not None
        await put_on_empty(saver, read.config, "0003", {"m": ["a" * 2000, "b"]}, "02")

        # 4. Move the sequence past 2^31, write a checkpoint to store seq > 2^31 in
        # opc_thread_head, then read that token and put again with it (exercising int8).
        async with pool.connection() as conn:
            await conn.execute("SELECT setval('opc_head_seq', 5000000000)")
        read2 = await saver.aget_tuple(T_CONFIG)
        assert read2 is not None
        await put_on_empty(saver, read2.config, "0004")
        read_high = await saver.aget_tuple(T_CONFIG)
        assert read_high is not None
        token_raw = read_high.config.get("configurable", {})["__opc_head"]
        assert '"t"' in token_raw
        assert "5000000001" in token_raw
        c3 = await put_on_empty(saver, read_high.config, "0004b")

        # 5. Cold BASES_SQL lookups at two different value sizes (int2 vs int4 limit range).
        saver._base_cache.clear()
        c4 = await put_on_empty(saver, c3, "0005", {"m": ["a" * 2000, "c" * 10]}, "03")

        saver._base_cache.clear()
        await put_on_empty(saver, c4, "0006", {"m": ["a" * 2000, "d" * 15000]}, "04")

        # 6. Pending writes (insert and upsert).
        await saver.aput_writes(c4, [("m", ["w1"])], "task1")
        await saver.aput_writes(c4, [("__error__", "boom")], "task1")

        async with pool.connection() as conn:
            cur = await conn.execute(
                "SELECT replace(statement, %s, '') FROM pg_prepared_statements ORDER BY name",
                (PREFIX,),
            )
            prepared = [str(r[0]) for r in await cur.fetchall()]

    put_stmts = [s for s in prepared if "INSERT INTO checkpoints" in s]
    bases_stmts = [s for s in prepared if "<= w.max_len" in s]
    writes_stmts = [s for s in prepared if "INSERT INTO checkpoint_writes" in s]
    assert len(put_stmts) == 1, f"PUT_SQL split into {len(put_stmts)} prepared plans"
    assert len(bases_stmts) == 1, f"BASES_SQL split into {len(bases_stmts)} plans"
    assert len(writes_stmts) == 2, (
        f"expected 1 INSERT + 1 UPSERT writes plan, got {len(writes_stmts)}"
    )
