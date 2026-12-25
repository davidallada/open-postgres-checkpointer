"""A database or role whose ``default_transaction_isolation`` is not ``read committed``
(ADR-0085).

There a statement that waited for a row another transaction changed fails, and a run's own
parallel puts and writes all change the thread's head row. The saver sends such a statement
once more, at READ COMMITTED.
"""

from __future__ import annotations

import asyncio
import operator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send
from psycopg import AsyncConnection, AsyncCursor, IsolationLevel, OperationalError
from psycopg.errors import SerializationFailure
from psycopg.pq import TransactionStatus
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    ThreadConflictError,
    _sql,
)
from open_postgres_checkpointer.ext import aexport_thread, aimport_thread

from ._lifecycle import (
    all_read_back,
    barrier,
    config,
    execute,
    fetch,
    grow,
    install_barrier,
    put_step,
    read_config,
    root_ids,
    set_default_isolation,
    step_value,
    wait_for_lock,
)
from .conftest import saver_with_cursor

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

pytestmark = pytest.mark.integration

_OTHER_LEVELS = pytest.mark.parametrize("level", ["repeatable read", "serializable"])

# How a statement was sent: whether in a transaction the saver opened, and the level the
# saver gave that transaction.
_AS_EVER = (TransactionStatus.IDLE, None)
_AGAIN = (TransactionStatus.INTRANS, IsolationLevel.READ_COMMITTED)


@asynccontextmanager
async def _recorded(
    db: str, *, pool_size: int = 4
) -> AsyncGenerator[tuple[AsyncOpenPostgresCheckpointer, list[Any]]]:
    """A saver, and how it sent each statement from here on."""
    sent: list[Any] = []

    class Recording(AsyncCursor[Any]):
        async def execute(self, *args: Any, **kwargs: Any) -> Any:
            conn = self.connection
            sent.append((conn.info.transaction_status, conn.isolation_level))
            return await super().execute(*args, **kwargs)

    async with saver_with_cursor(db, Recording, pool_size=pool_size) as saver:
        await saver.aget_tuple(config("warm-up"))  # pays the one-time head check
        sent.clear()
        yield saver, sent


async def _lose(db: str, *, always: bool = False) -> None:
    """Make every put to thread ``t`` fail as one that lost to another transaction does: at
    any level but READ COMMITTED, or ``always``."""
    await execute(
        db,
        """CREATE FUNCTION test_lose() RETURNS trigger AS $$
           BEGIN
               IF TG_ARGV[0]::boolean
                  OR current_setting('transaction_isolation') <> 'read committed' THEN
                   RAISE EXCEPTION 'injected' USING ERRCODE = '40001';
               END IF;
               RETURN NULL;
           END $$ LANGUAGE plpgsql""",
    )
    # its name sorts before the barrier's, so it fires first
    await execute(
        db,
        f"""CREATE TRIGGER a_test_lose AFTER INSERT ON checkpoints FOR EACH ROW
            WHEN (NEW.thread_id = 't') EXECUTE FUNCTION test_lose({str(always).lower()})""",  # pyright: ignore[reportArgumentType]
    )


@asynccontextmanager
async def _head_row_changed(db: str) -> AsyncGenerator[None]:
    """Another transaction has changed thread ``t``'s head row, and commits at the end."""
    async with (
        await AsyncConnection.connect(db, autocommit=True) as conn,
        conn.transaction(),
    ):
        await conn.execute(
            "UPDATE opc_thread_head SET touched_at = now() WHERE thread_id = 't'"
        )
        yield


async def _put(saver: AsyncOpenPostgresCheckpointer, conf: Any) -> None:
    await put_step(saver, conf, 2, step_value(2))


async def _write(saver: AsyncOpenPostgresCheckpointer, conf: Any) -> None:
    await saver.aput_writes(conf, [("m", "v")], "task")


# ── one statement ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize("send", [_put, _write], ids=["put", "writes"])
@pytest.mark.parametrize(
    ("level", "expected"),
    [
        ("read committed", [_AS_EVER]),
        ("repeatable read", [_AS_EVER, _AGAIN]),
        ("serializable", [_AS_EVER, _AGAIN]),
    ],
)
async def test_a_statement_that_waited_for_a_changed_head_row_is_stored(
    db: str, level: str, expected: list[Any], send: Any
) -> None:
    """At the usual level the one statement does it, with nothing sent before or after."""
    await set_default_isolation(db, level)
    async with _recorded(db) as (saver, sent):
        await grow(saver, "t", 1)
        run = await read_config(saver, "t")
        sent.clear()
        async with _head_row_changed(db):
            sending = asyncio.create_task(send(saver, run))
            await wait_for_lock(db, marker="opc_thread_head")
        await sending

    assert sent == expected
    stored = await fetch(
        db,
        """SELECT checkpoint_id FROM checkpoints WHERE checkpoint_id = 'c02'
           UNION ALL SELECT task_id FROM checkpoint_writes""",
    )
    assert len(stored) == 1


async def test_a_statement_that_fails_again_raises_its_own_error(db: str) -> None:
    await _lose(db, always=True)
    async with _recorded(db) as (saver, sent):
        with pytest.raises(SerializationFailure, match="injected"):
            await grow(saver, "t", 1)

    assert sent == [_AS_EVER, _AGAIN]
    assert await root_ids(db, "t") == []


async def test_a_connection_gets_its_own_level_back(db: str) -> None:
    """The pool can be the application's, whose own transactions rely on its level."""
    await set_default_isolation(db, "repeatable read")
    await _lose(db)

    async def configure(conn: AsyncConnection[Any]) -> None:
        await conn.set_isolation_level(IsolationLevel.SERIALIZABLE)

    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, min_size=1, kwargs={"autocommit": True}, configure=configure, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        await grow(saver, "t", 1)
        async with pool.connection() as conn:
            level = conn.isolation_level

    assert level == IsolationLevel.SERIALIZABLE


# ── what the second statement can meet ────────────────────────────────────────


async def test_a_put_sent_again_meets_the_fence_as_one_that_came_later(db: str) -> None:
    """The put it lost to is another run's, which moved the head."""
    await set_default_isolation(db, "repeatable read")
    async with _recorded(db) as (saver, sent):
        await grow(saver, "t", 1)
        winner, loser = [await read_config(saver, "t") for _ in range(2)]
        await install_barrier(db, "checkpoints", "t")
        async with barrier(db) as held:
            won = asyncio.create_task(put_step(saver, winner, 2, step_value(2)))
            await held.reached()
            sent.clear()
            lost = asyncio.create_task(put_step(saver, loser, 3, step_value(3)))
            await held.reached(waiting=2)
            await held.release()
            await won
            with pytest.raises(ThreadConflictError):
                await lost

    assert sent[:2] == [_AS_EVER, _AGAIN]
    assert await root_ids(db, "t") == ["c01", "c02"]


async def test_a_put_sent_again_whose_base_is_gone_is_stored_as_a_full_copy(
    db: str,
) -> None:
    """The base's foreign key is deferred, so the second transaction fails at its commit."""
    await set_default_isolation(db, "repeatable read")
    async with _recorded(db) as (saver, sent):
        last = await grow(saver, "t", 1)
        await _lose(db)
        await install_barrier(db, "checkpoints", "t")
        sent.clear()
        async with barrier(db) as held:
            put = asyncio.create_task(put_step(saver, last, 2, step_value(2)))
            await held.reached()  # in the second statement: the first fails before it
            assert sent == [_AS_EVER, _AGAIN]
            # the base the saver holds, which that statement has found in its place
            await execute(db, "DELETE FROM checkpoint_blobs")
            await held.release()
            await put
        put_sent = list(sent)
        retries = saver.stats().fk_retries
        got = await saver.aget_tuple(config("t"))

    assert retries == 1
    # the patch, a look for the base, then the full copy
    assert put_sent == [_AS_EVER, _AGAIN, _AS_EVER, _AS_EVER, _AGAIN]
    assert got is not None
    assert got.checkpoint["channel_values"]["m"] == step_value(2)


async def _cancel(_db: str, put: asyncio.Task[Any]) -> None:
    put.cancel()


async def _lose_the_connection(db: str, _put: asyncio.Task[Any]) -> None:
    await execute(
        db,
        """SELECT pg_terminate_backend(pid) FROM pg_stat_activity
           WHERE wait_event_type = 'Lock' AND datname = current_database()""",
    )


@pytest.mark.parametrize(
    ("end", "error"),
    [
        (_cancel, asyncio.CancelledError),
        (_lose_the_connection, OperationalError),
    ],
    ids=["cancelled", "connection-lost"],
)
async def test_a_put_that_ends_while_it_is_sent_again_leaves_the_pool_whole(
    db: str, end: Any, error: type[BaseException]
) -> None:
    await set_default_isolation(db, "repeatable read")
    await _lose(db)
    await install_barrier(db, "checkpoints", "t")
    async with _recorded(db, pool_size=1) as (saver, sent):
        async with barrier(db) as held:
            put = asyncio.create_task(grow(saver, "t", 1))
            await held.reached()  # in the second statement: the first fails before it
            assert sent == [_AS_EVER, _AGAIN]
            await end(db, put)
            with pytest.raises(error):
                await put

        # the pool's only connection serves the next calls as before
        sent.clear()
        await grow(saver, "next", 2)
        read = await all_read_back(saver, "next")
        async with saver.pool.connection() as conn:
            level = conn.isolation_level

    assert await root_ids(db, "t") == []
    assert read == 2
    assert set(sent) == {_AS_EVER}
    assert level is None


# ── whole graphs ──────────────────────────────────────────────────────────────


class _State(TypedDict):
    log: Annotated[list[str], operator.add]


_WIDTH, _DEPTH, _TURNS, _THREADS = 24, 4, 2, 4


def _work(state: dict[str, Any]) -> dict[str, list[str]]:
    return {"log": [f"task {state['i']} " + "x" * 80]}


def _say(state: _State) -> dict[str, list[str]]:
    return {"log": [f"line {len(state['log'])}"]}


def _dispatch(_state: _State) -> list[Send]:
    return [Send("work", {"i": i}) for i in range(_WIDTH)]


def _fan_out_then_chain() -> Any:
    """Parallel tasks, whose writes all meet at the head row, then a chain of steps, whose
    writes meet the put of the step before under ``durability="async"``."""
    g: Any = StateGraph(_State)
    g.add_node("work", _work)
    g.add_conditional_edges(START, _dispatch, ["work"])
    before = "work"
    for i in range(_DEPTH):
        g.add_node(f"say{i}", _say)
        g.add_edge(before, f"say{i}")
        before = f"say{i}"
    g.add_edge(before, END)
    return g


# each turn's input, tasks and steps
_LINES = _TURNS * (1 + _WIDTH + _DEPTH)


@pytest.mark.parametrize("durability", ["async", "sync"])
@_OTHER_LEVELS
async def test_a_graph_runs_to_its_end_and_keeps_every_write(
    db: str, level: str, durability: str
) -> None:
    await set_default_isolation(db, level)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, max_size=8) as saver:
        app = _fan_out_then_chain().compile(checkpointer=saver)
        for _ in range(_TURNS):
            for t in range(_THREADS):
                await app.ainvoke(
                    {"log": ["in"]}, config(str(t)), durability=durability
                )
        states = [await app.aget_state(config(str(t))) for t in range(_THREADS)]

    assert [len(s.values["log"]) for s in states] == [_LINES] * _THREADS


@pytest.mark.parametrize("durability", ["async", "sync"])
@_OTHER_LEVELS
async def test_a_sync_graph_runs_to_its_end_and_keeps_every_write(
    db: str, level: str, durability: str
) -> None:
    await set_default_isolation(db, level)
    with OpenPostgresCheckpointer.from_conn_string(db, max_size=8) as saver:
        app = _fan_out_then_chain().compile(checkpointer=saver)
        for _ in range(_TURNS):
            for t in range(_THREADS):
                app.invoke({"log": ["in"]}, config(str(t)), durability=durability)
        states = [app.get_state(config(str(t))) for t in range(_THREADS)]

    assert [len(s.values["log"]) for s in states] == [_LINES] * _THREADS


# ── copies and imports ────────────────────────────────────────────────────────


_WAITING = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"


async def _copied(saver: AsyncOpenPostgresCheckpointer, source: str) -> None:
    await saver.acopy_thread(source, "t")


async def _imported(saver: AsyncOpenPostgresCheckpointer, source: str) -> None:
    bundle = await aexport_thread(saver, source)
    assert bundle is not None
    await aimport_thread(saver, bundle, target_thread_id="t")


@_OTHER_LEVELS
@pytest.mark.parametrize("bring", [_copied, _imported])
async def test_the_second_of_two_threads_brought_to_one_id_gets_the_documented_error(
    db: str,
    level: str,
    bring: Callable[[AsyncOpenPostgresCheckpointer, str], Awaitable[None]],
) -> None:
    """It waits for the first. At these levels it kept the snapshot it had before that, and
    failed to serialize; so did a copy of an idle thread while others were saved."""
    await set_default_isolation(db, level)
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver,
        await AsyncConnection.connect(db, autocommit=True) as conn,
    ):
        # other checkpoint ids: the primary key does not refuse the second thread
        for source, step in (("a", 1), ("b", 2)):
            await put_step(saver, config(source), step, step_value(step))
        async with conn.transaction():
            await conn.execute(_sql.COPY_LOCK_SQL, {"target": "t"})
            both = asyncio.gather(
                bring(saver, "a"), bring(saver, "b"), return_exceptions=True
            )
            async with asyncio.timeout(30):  # a hang guard
                while await fetch(db, _WAITING) != [(2,)]:
                    await asyncio.sleep(0.02)
        done = await both

    assert {type(e) for e in done} == {type(None), ValueError}
