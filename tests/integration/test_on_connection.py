# pyright: reportPrivateUsage=false
"""``on_connection()``: a saver on a connection the caller holds (ADR-0102)."""

from __future__ import annotations

import asyncio
import random
import threading
from contextlib import asynccontextmanager, nullcontext
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from psycopg import AsyncConnection, Connection, IsolationLevel, OperationalError
from psycopg.errors import (
    DivisionByZero,
    InFailedSqlTransaction,
    SerializationFailure,
)
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row, tuple_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    ThreadConflictError,
    aio,
    ext,
)

from ._lifecycle import (
    barrier,
    big_graph,
    collect,
    config,
    counts,
    execute,
    exit_code_in_fork,
    fetch,
    grow,
    install_barrier,
    put_step,
    put_values,
    run_turns,
    step_value,
    stored_forms,
)
from .conftest import assert_conformance
from .test_encrypted_values import _Cipher

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Coroutine

pytestmark = pytest.mark.integration

#: Long enough to be a stored value of its own (ADR-0096)
_LONG = random.Random(7).randbytes(1_500).hex()
_VALUES: dict[str, Any] = {
    "text": _LONG,
    "short": "a short text",
    "number": 41,
    "items": ["an item " * 300],
}


@asynccontextmanager
async def _connect(
    uri: str, *, autocommit: bool = True, row_factory: Any = tuple_row
) -> AsyncGenerator[AsyncConnection[Any]]:
    """A connection of the application's own."""
    async with await AsyncConnection.connect(
        uri, autocommit=autocommit, row_factory=row_factory
    ) as conn:
        yield conn


@asynccontextmanager
async def _lent(
    saver: AsyncOpenPostgresCheckpointer, uri: str, **kwargs: Any
) -> AsyncGenerator[tuple[AsyncConnection[Any], AsyncOpenPostgresCheckpointer]]:
    async with _connect(uri, **kwargs) as conn, saver.on_connection(conn) as lent:
        yield conn, lent


async def _values(saver: AsyncOpenPostgresCheckpointer, thread: str) -> Any:
    read = await saver.aget_tuple(config(thread))
    return None if read is None else read.checkpoint["channel_values"]


# ───────────────────────── outside a transaction ─────────────────────────


async def test_it_passes_conformance(db: str, full_copies: bool) -> None:
    async def on_connection():
        async with (
            AsyncOpenPostgresCheckpointer.from_conn_string(
                db, full_copies_only=full_copies
            ) as saver,
            _lent(saver, db) as (_, lent),
        ):
            yield lent

    await assert_conformance(
        "AsyncOpenPostgresCheckpointer on a held conn", on_connection
    )


async def test_a_graph_runs_on_it_as_on_the_pool(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    async with _lent(ours, db) as (_, lent):
        await run_turns(big_graph(delta=False).compile(checkpointer=lent), "held", 4)
    await run_turns(big_graph(delta=False).compile(checkpointer=ours), "pool", 4)

    # the same rows, patches included, although its calls overlap on one connection
    held, pool = [
        sorted((typ, base is None) for _, typ, base in await stored_forms(db, thread))
        for thread in ("held", "pool")
    ]
    assert held == pool
    assert any(not whole for _, whole in held)
    assert await _values(ours, "held") is not None


async def test_it_shares_the_cache_and_the_codec_thread(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 2)
    async with _lent(ours, db) as (_, lent):
        misses = ours.stats().base_cache_misses
        last = await put_step(lent, last, 3, step_value(3))
        assert ours.stats().base_cache_misses == misses
        assert lent._codec_state is ours._codec_state
        assert lent.stats() == ours.stats()
    await put_step(ours, last, 4, step_value(4))
    assert [base for _, _, base in await stored_forms(db, "t")].count(None) == 1


async def test_the_saver_it_comes_from_needs_no_open_pool(db: str) -> None:
    """An application that lends each run a connection has no use for the saver's own."""
    unopened: AsyncConnectionPool[Any] = AsyncConnectionPool(
        db, open=False, kwargs={"autocommit": True}
    )
    async with (
        AsyncOpenPostgresCheckpointer(unopened) as saver,
        _lent(saver, db) as (_, lent),
    ):
        await grow(lent, "t", 2)
        assert len(await collect(lent.alist(config("t")))) == 2


async def test_its_synchronous_methods_run_on_the_connection(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 1)
    async with _lent(ours, db) as (conn, lent), conn.transaction(force_rollback=True):
        await asyncio.to_thread(lent.delete_thread, "t")
        assert await asyncio.to_thread(lent.get_tuple, config("t")) is None
    assert await _values(ours, "t")


# ───────────────────────── in the caller's transaction ─────────────────────────


@pytest.fixture(
    params=[
        {},
        {"full_copies_only": True},
        {"base_cache_bytes": 0},
        {"serde": EncryptedSerializer(_Cipher())},
    ],
    ids=["patches", "full-copies", "no-cache", "encrypted"],
)
async def any_saver(
    db: str, request: pytest.FixtureRequest
) -> AsyncGenerator[AsyncOpenPostgresCheckpointer]:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, **request.param
    ) as saver:
        yield saver


@pytest.mark.parametrize("autocommit", [True, False])
async def test_what_it_stores_is_there_after_the_commit(
    db: str, any_saver: AsyncOpenPostgresCheckpointer, autocommit: bool
) -> None:
    async with _lent(any_saver, db, autocommit=autocommit) as (conn, lent):
        if autocommit:
            await conn.execute("BEGIN")
        last = await put_values(lent, "t", "c1", _VALUES)
        await lent.aput_writes(last, [("items", ["written"])], "task")
        read = await lent.aget_tuple(config("t"))
        assert read is not None
        assert read.checkpoint["channel_values"] == _VALUES
        assert [w[1:] for w in read.pending_writes or ()] == [("items", ["written"])]
        assert len(await collect(lent.alist(config("t")))) == 1
        assert await _values(any_saver, "t") is None
        assert conn.info.transaction_status == TransactionStatus.INTRANS
        await conn.commit()

    assert await _values(any_saver, "t") == _VALUES
    # and the thread goes on from there on the pool
    later = {**_VALUES, "number": 42}
    versions = {k: f"v-c1-{k}" for k in _VALUES} | {"number": "v-c2-number"}
    await put_values(
        any_saver,
        "t",
        "c2",
        later,
        versions=cast("Any", versions),
        new_versions={"number": "v-c2-number"},
        parent="c1",
    )
    assert await _values(any_saver, "t") == later


async def test_after_a_rollback_nothing_is_taken_for_stored(
    db: str, any_saver: AsyncOpenPostgresCheckpointer
) -> None:
    """The same save again, as an application repeats its transaction, on the connection and
    on the pool: a value the saver took for stored would be missing for good."""
    async with _lent(any_saver, db) as (conn, lent):
        for saver, thread in ((lent, "held"), (any_saver, "pool")):
            await put_values(saver, thread, "c0", {"items": ["first " * 300]})
            async with conn.transaction(force_rollback=True):
                await lent.aget_tuple(config(thread))
                await put_values(lent, thread, "c1", _VALUES, parent="c0")
                assert await _values(lent, thread) == _VALUES
            assert (await counts(db, thread))["checkpoints"] == 1

            # as a script may, it names only one of the values as new
            await put_values(
                saver,
                thread,
                "c1",
                _VALUES,
                new_versions={"items": "v-c1-items"},
                parent="c0",
            )
            assert await _values(saver, thread) == _VALUES
            # its values named by the next one, which does not send them again
            versions: Any = {k: f"v-c1-{k}" for k in _VALUES}
            await put_values(
                saver,
                thread,
                "c2",
                _VALUES,
                versions=versions,
                new_versions={},
                parent="c1",
            )
            async with AsyncOpenPostgresCheckpointer.from_conn_string(
                db, serde=any_saver.serde
            ) as fresh:
                assert await _values(fresh, thread) == _VALUES


async def test_a_pipeline_counts_as_a_transaction(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """Its statements commit together, at its next sync. Until then the connection shows no
    transaction, and a later statement that fails takes a stored checkpoint with it."""
    values = {"text": _LONG, "items": ["kept"]}
    versions: Any = {"text": "1", "items": "1"}

    async def fails_after_a_save(conn: AsyncConnection[Any]) -> None:
        async with conn.pipeline(), ours.on_connection(conn) as lent:
            await put_values(lent, "t", "01", values, versions=versions)
            with pytest.raises(CheckpointerError, match="transactions of its own"):
                await lent.setup()
            await conn.execute("SELECT 1 / 0")

    async with _connect(db) as conn:
        with pytest.raises(DivisionByZero):
            await fails_after_a_save(conn)
    assert await _values(ours, "t") is None

    # saved again on the pool, naming only one value as new: the text is sent all the same
    await put_values(
        ours, "t", "01", values, versions=versions, new_versions={"items": "1"}
    )
    assert await _values(ours, "t") == values


@pytest.mark.parametrize("late", ["read", "save"])
async def test_a_call_that_ends_after_the_rollback_remembers_nothing(
    db: str, late: str
) -> None:
    """A cancelled run can leave one behind: a read that decodes its value on the codec
    thread, or a checkpoint saved again, which reads what is stored."""
    go_on = threading.Event()

    class Held(EncryptedSerializer):
        waits = False

        def loads_typed(self, data: tuple[str, bytes]) -> Any:
            if self.waits:
                assert go_on.wait(20)
            return super().loads_typed(data)

    serde = Held(_Cipher())
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as saver,
        _lent(saver, db) as (conn, lent),
    ):
        await put_values(saver, "t", "01", {"n": 1})
        async with conn.transaction(force_rollback=True):
            await put_values(lent, "t", "02", {"n": 2}, parent="01")
            serde.waits = True
            call = asyncio.create_task(
                lent.aget_tuple(config("t"))
                if late == "read"
                else put_values(lent, "t", "02", {"n": 2}, parent="01")
            )
            await asyncio.sleep(0.2)
            assert not call.done()
        go_on.set()
        assert await call
        assert saver._base_cache.scalars(("t", "", "01"))
        assert not saver._base_cache.scalars(("t", "", "02"))


@pytest.mark.parametrize("encrypts", [False, True])
async def test_calls_that_a_transaction_begins_under_remember_nothing(
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    encrypts: bool,
) -> None:
    """A graph saves in the background while a node of its own uses the connection. The
    rollback takes that save along, and a later one must store the values again. (In a
    subgraph; at the root the fence refuses it.)"""
    sub = config("t", checkpoint_ns="sub:1")
    values = {"text": _LONG, "number": 41}
    versions: Any = {"text": "1", "number": "1"}
    serde = EncryptedSerializer(_Cipher()) if encrypts else None
    has_the_connection, go_on = asyncio.Event(), asyncio.Event()

    async def held(_: Any) -> None:  # what a saver's first call sends before its own
        has_the_connection.set()
        await go_on.wait()

    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as saver,
        _lent(saver, db) as (conn, lent),
    ):
        monkeypatch.setattr(aio, "check_head", held)
        save = asyncio.create_task(
            put_values(lent, "t", "01", values, versions=versions, ns="sub:1")
        )
        await has_the_connection.wait()
        read = asyncio.create_task(lent.aget_tuple(sub))
        await asyncio.sleep(0)  # it waits behind the save
        async with conn.transaction(force_rollback=True):
            go_on.set()
            await save
            found = await read
            assert found is not None
            assert found.checkpoint["id"] == "01"

        # as the run's next save, which names nothing as new
        await put_values(
            saver,
            "t",
            "02",
            values,
            versions=versions,
            new_versions={},
            parent="01",
            ns="sub:1",
        )
        found = await saver.aget_tuple(sub)
        assert found is not None
        assert found.checkpoint["channel_values"] == values


async def test_it_stores_no_patch_in_a_transaction(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 2)
    async with _lent(ours, db) as (conn, lent):
        async with conn.transaction():
            last = await put_step(lent, last, 3, step_value(3))
        await put_step(lent, last, 4, step_value(4))
    forms = {version: (typ, base) for version, typ, base in await stored_forms(db, "t")}
    assert forms["02"][1] == "01"
    assert forms["03"][1] is None
    assert forms["03"][0].startswith("opc:")  # compressed all the same
    assert forms["04"][1] is not None


async def test_the_commit_survives_a_prune_of_the_old_copies(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """Why it stores no patch: the full copy it rests on can go before the commit, and only
    the commit would say so."""
    last = await grow(ours, "t", 2)
    async with _lent(ours, db) as (conn, lent), conn.transaction():
        await put_step(lent, last, 3, step_value(3))
        await execute(db, "DELETE FROM opc_blob_patch WHERE version = '02'")
        await execute(db, "DELETE FROM checkpoint_blobs WHERE version = '01'")
    assert await _values(ours, "t") == {"m": step_value(3)}


async def test_a_thread_is_deleted_with_the_applications_own_row(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await execute(db, "CREATE TABLE chats (id text PRIMARY KEY)")
    await execute(db, "INSERT INTO chats VALUES ('t')")
    last = await grow(ours, "t", 3)
    read = await ours.aget_tuple(config("t"))
    assert read is not None
    before = await counts(db, "t")
    async with _lent(ours, db) as (conn, lent):
        for rollback in (True, False):
            async with conn.transaction(force_rollback=rollback):
                await conn.execute("DELETE FROM chats")
                await lent.adelete_thread("t")
                assert await _values(lent, "t") is None
            if rollback:
                assert await counts(db, "t") == before
                assert await fetch(db, "SELECT id FROM chats") == [("t",)]
                await put_step(ours, last, 4, step_value(4))
    assert set((await counts(db, "t")).values()) == {0}
    assert await fetch(db, "SELECT * FROM opc_thread_head") == []
    with pytest.raises(ThreadConflictError):  # a run that read the thread before
        await put_step(ours, read.config, 5, step_value(5))


async def test_a_copy_and_a_fork_commit_with_the_transaction(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 3)
    async with (
        _lent(ours, db, row_factory=dict_row) as (conn, lent),
        conn.transaction(),
    ):
        await lent.acopy_thread("t", "copy")
        await ext.afork_thread(lent, "t", "fork", checkpoint_id="c03")
        with pytest.raises(ValueError, match="already exists"):
            await lent.acopy_thread("t", "copy")
        assert await _values(ours, "copy") is None
    for thread in ("copy", "fork"):
        assert await _values(ours, thread) == {"m": step_value(3)}


@pytest.mark.parametrize("level", ["REPEATABLE_READ", "SERIALIZABLE"])
async def test_what_writes_is_refused_at_another_isolation_level(
    db: str, ours: AsyncOpenPostgresCheckpointer, level: str
) -> None:
    """The snapshot still shows a checkpoint that was deleted since, for instance: a save
    that goes on from it would lack the values it did not change."""
    first = await grow(ours, "t", 1)
    async with _lent(ours, db) as (conn, lent):
        await conn.set_isolation_level(IsolationLevel[level])
        async with conn.transaction():
            for call in (
                put_step(lent, first, 2, step_value(2)),
                lent.aput_writes(first, [("m", "write")], "task"),
                lent.adelete_thread("t"),
                lent.acopy_thread("t", "copy"),
            ):
                with pytest.raises(CheckpointerError, match="READ COMMITTED"):
                    await call
            assert await _values(lent, "t")  # the transaction goes on
        # outside a transaction it works as on a pool, in a pipeline too
        async with conn.pipeline():
            await lent.acopy_thread("t", "copy")
            await lent.adelete_thread("copy")
        last = await put_step(lent, first, 2, step_value(2))
        await lent.aput_writes(last, [("m", "write")], "task")
        await lent.adelete_thread("t")
        assert conn.isolation_level is IsolationLevel[level]
    assert await _values(ours, "t") is None


async def _import(
    saver: AsyncOpenPostgresCheckpointer, other: AsyncOpenPostgresCheckpointer
) -> None:
    bundle = await ext.aexport_thread(other, "t")
    assert bundle is not None
    await ext.aimport_thread(saver, bundle, target_thread_id="imported")


async def _rewind(
    saver: AsyncOpenPostgresCheckpointer, other: AsyncOpenPostgresCheckpointer
) -> None:
    before = await collect(other.alist(config("t")))
    report = await ext.arewind_thread(saver, before[1].config)
    assert len(report.checkpoint_ids) == 1


#: Each takes the saver on the connection, and one on a pool
_OWN_TRANSACTIONS: dict[str, Callable[[Any, Any], Coroutine[Any, Any, Any]]] = {
    "setup": lambda s, _: s.setup(),
    "prune": lambda s, _: s.aprune(["t"]),
    "thin": lambda s, _: s.aprune(["t"], keep_last=1),
    "delete_for_runs": lambda s, _: s.adelete_for_runs(["run-0"]),
    "sweep": lambda s, _: s.asweep_expired(timedelta(0)),
    "sweep_thin": lambda s, _: ext.asweep_thin(s, timedelta(0), keep_last=1),
    "export": lambda s, _: ext.aexport_thread(s, "t"),
    "import": _import,
    "rewind": _rewind,
    "digest": lambda s, _: ext.athread_digest(s, "t"),
    "verify": lambda s, _: ext.averify(s, thread_ids=["t"]),
    "status": lambda s, _: ext.aget_status(s),
}


@pytest.mark.parametrize("name", _OWN_TRANSACTIONS)
async def test_what_needs_its_own_transactions_is_refused(
    db: str, ours: AsyncOpenPostgresCheckpointer, name: str
) -> None:
    await run_turns(
        big_graph(delta=False).compile(checkpointer=ours), "t", 2, run_id="run"
    )
    before = await counts(db, "t")
    async with _lent(ours, db) as (conn, lent), conn.transaction():
        with pytest.raises(CheckpointerError, match="transactions of its own"):
            await _OWN_TRANSACTIONS[name](lent, ours)
        assert await _values(lent, "t")  # the transaction goes on
    assert await counts(db, "t") == before


@pytest.mark.parametrize("name", _OWN_TRANSACTIONS)
async def test_it_does_all_of_that_outside_a_transaction(
    db: str, ours: AsyncOpenPostgresCheckpointer, name: str
) -> None:
    await run_turns(
        big_graph(delta=False).compile(checkpointer=ours), "t", 2, run_id="run"
    )
    async with asyncio.timeout(30), _lent(ours, db) as (conn, lent):
        await _OWN_TRANSACTIONS[name](lent, ours)
        assert conn.info.transaction_status == TransactionStatus.IDLE


@pytest.mark.parametrize("in_transaction", [False, True])
async def test_an_export_in_pieces_is_refused(
    db: str, ours: AsyncOpenPostgresCheckpointer, in_transaction: bool
) -> None:
    """It has the connection until its reader is done or closes it. With a reader that left
    early, the end of the block would wait for ever."""

    async def unused(*_: Any) -> None:
        pytest.fail("nothing is archived")

    await grow(ours, "t", 1)
    async with (
        _lent(ours, db) as (conn, lent),
        conn.transaction() if in_transaction else nullcontext(),
    ):
        with pytest.raises(CheckpointerError, match="saver with a pool"):
            await collect(ext.aexport_thread_stream(lent, "t"))
        with pytest.raises(CheckpointerError, match="saver with a pool"):
            await ext.aarchive_expired(lent, timedelta(0), unused, discard=unused)
        assert await _values(lent, "t")


async def test_a_call_waits_for_the_connection_as_long_as_for_the_pools(
    db: str,
) -> None:
    await install_barrier(db, "checkpoints", "t")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, pool_kwargs={"timeout": 0.5}
        ) as saver,
        _lent(saver, db) as (_, lent),
        barrier(db) as held,
    ):
        running = asyncio.create_task(grow(lent, "t", 1))
        await held.reached()
        with pytest.raises(PoolTimeout, match="take turns"):
            await lent.aget_tuple(config("t"))
        await held.release()
        await running
        assert await _values(lent, "t")


async def test_a_sweep_lets_a_waiting_call_go_first(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As on a pool of one connection: it gives the connection back between two threads."""
    for i in range(12):
        await grow(ours, f"t{i}", 1)
    began = asyncio.Event()
    order: list[str] = []

    async with _lent(ours, db) as (_, lent):
        sweep_thread = lent._sweep_thread

        async def note(*args: Any) -> bool:
            began.set()
            await asyncio.sleep(0)  # the read comes to wait
            order.append("thread")
            return await sweep_thread(*args)

        async def read() -> None:
            await began.wait()
            await lent.aget_tuple(config("other"))
            order.append("read")

        monkeypatch.setattr(lent, "_sweep_thread", note)
        await asyncio.gather(lent.asweep_expired(timedelta(0)), read())
    assert order == ["thread", "read", *["thread"] * 11]


@pytest.mark.parametrize("ends", ["connection", "block"])
async def test_a_sweep_that_stops_early_forgets_what_it_deleted(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    ends: str,
) -> None:
    for i in range(3):
        await grow(ours, f"t{i}", 1)
    async with _lent(ours, db) as (conn, lent):
        sweep_thread = lent._sweep_thread

        async def then_end(*args: Any) -> bool:
            deleted = await sweep_thread(*args)
            if ends == "connection":
                await conn.close()
            else:
                assert lent._held is not None
                lent._held.closed = True
            return deleted

        monkeypatch.setattr(lent, "_sweep_thread", then_end)
        with (
            nullcontext() if ends == "connection" else pytest.raises(CheckpointerError)
        ):
            await lent.asweep_expired(timedelta(0))

    assert await _values(ours, "t0") is None
    assert not ours._shared_cache.scope_bases("t0", "")
    assert ours._shared_cache.scope_bases("t1", "")


async def test_a_lost_connection_is_told_as_psycopg_does(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    async with _lent(ours, db) as (conn, lent):
        await execute(db, "SELECT pg_terminate_backend(%s)", [conn.info.backend_pid])
        for call in (
            lambda: lent.aget_tuple(config("t")),
            lent.setup,
            lambda: lent.aprune(["t"]),
        ):
            with pytest.raises(OperationalError):
                await call()


async def test_a_refused_save_leaves_the_transaction_usable(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 1)
    async with _lent(ours, db) as (conn, lent):
        read = await lent.aget_tuple(config("t"))
        assert read is not None
        await put_step(ours, read.config, 2, step_value(2))
        async with conn.transaction():
            with pytest.raises(ThreadConflictError):
                await put_step(lent, read.config, 3, step_value(3), run="b")
            await grow(lent, "u", 1)
    assert await _values(ours, "u") == {"m": step_value(1)}


async def test_a_serialization_failure_is_the_callers(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """On its own the saver sends the statement again; here only the whole transaction can
    be repeated, and a second try would hide why."""
    await grow(ours, "t", 1)
    await execute(db, "DELETE FROM opc_thread_head")
    async with _lent(ours, db) as (conn, lent):
        await conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        await conn.execute("SELECT FROM checkpoints")  # its snapshot
        assert (await ext.aseed_thread_heads(ours)).thread_ids == ("t",)
        with pytest.raises(SerializationFailure):
            await ext.aseed_thread_heads(lent)
        with pytest.raises(InFailedSqlTransaction):
            await lent.aget_tuple(config("t"))
        await conn.rollback()
        assert await _values(lent, "t") == {"m": step_value(1)}


# ───────────────────────── the end of the block ─────────────────────────


async def test_the_end_waits_for_a_call_and_refuses_the_next(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await install_barrier(db, "checkpoints", "t")
    async with _connect(db) as conn, barrier(db) as held:

        async def release() -> None:
            await asyncio.sleep(0.2)  # the block is being left meanwhile
            assert not left
            await held.release()

        left = False
        async with ours.on_connection(conn) as lent:
            clone = cast(
                "AsyncOpenPostgresCheckpointer", lent.with_allowlist([("a", "b")])
            )
            running = asyncio.create_task(grow(lent, "t", 1))
            await held.reached()
            queued = asyncio.create_task(lent.aget_tuple(config("t")))
            await asyncio.sleep(0)
            releasing = asyncio.create_task(release())
        left = True
        assert conn.info.transaction_status == TransactionStatus.IDLE
        await releasing
        await running
        with pytest.raises(CheckpointerError, match="has gone back to its owner"):
            await queued
        for saver in (lent, clone):
            with pytest.raises(CheckpointerError, match="has gone back to its owner"):
                await saver.aget_tuple(config("t"))
            with pytest.raises(CheckpointerError, match="has gone back to its owner"):
                await grow(saver, "t", 1)
    assert await _values(ours, "t")  # what ran at the end is stored


async def test_leaving_the_block_leaves_the_saver_and_the_connection_open(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    async with _connect(db) as conn:
        async with ours.on_connection(conn) as lent:
            await (
                lent.aclose()
            )  # as on a `with_allowlist()` clone: not its own to close
            await grow(lent, "t", 1)
        assert not conn.closed
        assert await _values(ours, "t")
        await ours.aclose()
        with pytest.raises(CheckpointerError, match="is closed"):
            async with ours.on_connection(conn):
                pass


async def test_it_is_refused_in_a_forked_child(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    async with _lent(ours, db) as (_, lent):
        await grow(lent, "t", 1)

        async def in_child() -> None:
            with pytest.raises(CheckpointerError, match="before a fork"):
                await lent.aget_tuple(config("t"))

        assert exit_code_in_fork(lambda: asyncio.run(in_child())) == 0
        assert await _values(lent, "t")


async def test_only_an_async_connection_is_lent(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    with Connection.connect(db) as sync_conn:
        for given in (ours.pool, sync_conn, db):
            with pytest.raises(TypeError, match="AsyncConnection"):
                async with ours.on_connection(cast("Any", given)):
                    pass
