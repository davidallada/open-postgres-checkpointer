"""``schema=``: savers for several schemas in one database, on one pool or connection. The
rest of the suite runs with it too, with ``OPC_TEST_SCHEMA=1`` (``_schema_mode.py``)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    MigrationError,
    OpenPostgresCheckpointer,
    PatchError,
    PoolConfigError,
)
from open_postgres_checkpointer.calibrate import calibrate
from open_postgres_checkpointer.compact import compact
from open_postgres_checkpointer.ext import (
    aexport_thread,
    afork_thread,
    aget_status,
    aimport_thread,
    athread_digest,
    averify,
)
from open_postgres_checkpointer.listing import alist_threads
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    all_read_back,
    collect,
    config,
    execute,
    fetch,
    grow,
    login_role,
    run_opc,
)
from ._schema_mode import skip_if_on

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

pytestmark = pytest.mark.integration

_A = "tenant_a"
_B = 'Tenant "B"\'s 100%s; --'
_THREADS_TABLES = (
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
    "opc_blob_patch",
    "opc_thread_head",
)


def _pool(
    uri: str, *, size: int = 1, **kwargs: Any
) -> AsyncConnectionPool[AsyncConnection[Any]]:
    kwargs = {"autocommit": True, **kwargs}
    return AsyncConnectionPool(
        uri, min_size=size, max_size=size, kwargs=kwargs, open=False
    )


@pytest.fixture
async def tenants(
    db: str,
) -> AsyncIterator[tuple[AsyncOpenPostgresCheckpointer, AsyncOpenPostgresCheckpointer]]:
    """A saver for each of two schemas, set up, on one pool of one connection. The tables
    that the ``search_path`` finds are there as well."""
    pool = _pool(db)
    async with (
        pool,
        AsyncOpenPostgresCheckpointer(pool, schema=_A) as a,
        AsyncOpenPostgresCheckpointer(pool, schema=_B) as b,
    ):
        await a.setup()
        await b.setup()
        yield a, b


async def _rows(uri: str, schema: str | None = None) -> dict[str, list[Any]]:
    """Every row of the tables in ``schema``, or of those the ``search_path`` finds."""
    found: dict[str, list[Any]] = {}
    for table in _THREADS_TABLES:
        name = sql.Identifier(*filter(None, (schema, table)))
        rows = await fetch(uri, sql.SQL("SELECT t::text FROM {} t").format(name))
        found[table] = sorted(rows)
    return found


async def _tables(uri: str, schema: str) -> set[str]:
    rows = await fetch(
        uri, "SELECT tablename FROM pg_tables WHERE schemaname = %s", (schema,)
    )
    return {name for (name,) in rows}


async def _no_threads(uri: str, schema: str | None = None) -> bool:
    return not any((await _rows(uri, schema)).values())


async def test_every_operation_stays_in_the_schema_of_its_saver(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    a, b = tenants
    last = await grow(b, "t", 6)
    await b.aput_writes(last, [("m", "b's")], "task")
    untouched = await _rows(db, _B)
    assert untouched["opc_blob_patch"]
    assert await a.aget_tuple(config("t")) is None

    last = await grow(a, "t", 4)
    await a.aput_writes(last, [("m", "a's")], "task")
    assert await all_read_back(a, "t") == 4
    tip = await a.aget_tuple(config("t"))
    assert tip is not None
    assert [value for *_, value in tip.pending_writes or []] == ["a's"]
    await a.acopy_thread("t", "copy")
    await afork_thread(a, "t", "fork", checkpoint_id="c02")
    bundle = await aexport_thread(a, "t")
    assert bundle is not None
    await aimport_thread(a, bundle, target_thread_id="imported")
    assert await athread_digest(a, "t") not in (None, await athread_digest(b, "t"))
    assert len(await collect(alist_threads(b))) == 1
    await a.aprune(["copy"], strategy="keep_latest")
    assert await all_read_back(a, "copy") == 1
    assert await all_read_back(a, "fork") == 2
    checked = await averify(a)
    assert (checked.threads, checked.problems) == (4, ())
    assert checked.values > 0
    await a.adelete_thread("t")
    assert (await a.asweep_expired(timedelta(0))).swept == 3

    assert await _no_threads(db, _A)
    assert await _no_threads(db)
    assert await _rows(db, _B) == untouched
    assert await all_read_back(b, "t") == 6


async def test_the_connection_is_left_as_it_was(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    a, b = tenants
    async with a.pool.connection() as conn:
        factories = conn.cursor_factory, conn.server_cursor_factory
        ((path,),) = await (await conn.execute("SHOW search_path")).fetchall()

    for saver in tenants:
        await grow(saver, "t", 2)
        await grow(saver, "damaged", 2)
        damage = (
            "UPDATE {}.checkpoint_blobs SET blob = '\\x00' WHERE thread_id = 'damaged'"
        )
        await execute(db, sql.SQL(damage).format(sql.Identifier(saver.schema or "")))
        with pytest.raises(PatchError):  # inside a transaction of its own
            await aexport_thread(saver, "damaged")

    async with b.pool.connection() as conn:
        assert (conn.cursor_factory, conn.server_cursor_factory) == factories
        assert await (await conn.execute("SHOW search_path")).fetchall() == [(path,)]


async def test_two_savers_can_share_a_connection_lent_to_both(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    """Their calls overlap: neither may leave the other's statements without its schema."""
    a, b = tenants
    async with (
        await AsyncConnection.connect(db, autocommit=True) as conn,
        a.on_connection(conn) as on_a,
        b.on_connection(conn) as on_b,
    ):
        await asyncio.gather(grow(on_a, "t", 5), grow(on_b, "t", 3))

        assert await asyncio.gather(
            all_read_back(on_a, "t"), all_read_back(on_b, "t")
        ) == [5, 3]
    assert await _no_threads(db)


@skip_if_on
async def test_without_a_schema_the_pools_own_connection_sends_the_statements(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    async with ours.pool.connection() as conn:
        its_type = type(conn)
    async with ours._connection() as conn:
        assert type(conn) is its_type
        assert type(conn.cursor()) is AsyncCursor


@pytest.mark.parametrize("subscripted", [False, True])
async def test_the_cursor_class_of_an_application_sees_every_statement(
    db: str, subscripted: bool
) -> None:
    sent: list[str] = []

    class Tracing(AsyncCursor[Any]):
        async def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
            sent.append(str(query))
            return await super().execute(query, *args, **kwargs)

    factory: Any = AsyncCursor[Any] if subscripted else Tracing
    pool = _pool(db, cursor_factory=factory)
    async with pool, AsyncOpenPostgresCheckpointer(pool, schema=_A) as saver:
        await saver.setup()
        await grow(saver, "t", 1)
        assert await all_read_back(saver, "t") == 1

    assert any("INSERT INTO" in s and "checkpoints" in s for s in sent) != subscripted


async def test_a_connection_class_that_makes_its_own_cursors_is_refused(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """Its cursors would send the statements as they are, to the tables of the path."""

    class Own(AsyncCursor[Any]):
        """Takes attributes, which psycopg's own class does not."""

    class OwnCursors(AsyncConnection[Any]):
        def cursor(self, *_args: Any, **options: Any) -> Any:
            return Own(self, row_factory=options.get("row_factory") or self.row_factory)

    await grow(ours, "t", 2)
    before = await _rows(db)
    async with AsyncOpenPostgresCheckpointer(ours.pool, schema=_A) as tenant:
        await tenant.setup()
    pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
        db, connection_class=OwnCursors, kwargs={"autocommit": True}, open=False
    )

    async with pool, AsyncOpenPostgresCheckpointer(pool, schema=_A) as saver:
        with pytest.raises(PoolConfigError, match="OwnCursors"):
            await saver.aget_tuple(config("t"))
        with pytest.raises(PoolConfigError, match="OwnCursors"):
            await saver.adelete_thread("t")

    assert await _rows(db) == before


async def test_a_connection_class_can_take_the_options_of_its_cursors_by_name(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    class ByName(AsyncConnection[Any]):
        def cursor(self, **options: Any) -> Any:  # pyright: ignore[reportIncompatibleMethodOverride]
            return super().cursor(**options)

    pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
        db, connection_class=ByName, kwargs={"autocommit": True}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool, schema=_A) as saver:
        await grow(saver, "t", 2)

    assert await all_read_back(tenants[0], "t") == 2


async def test_an_attribute_of_an_applications_cursor_class_changes_no_schema(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    class Labelled(AsyncCursor[Any]):
        async def execute(self, *args: Any, **kwargs: Any) -> Any:
            self.schema = "public"
            return await super().execute(*args, **kwargs)

    await grow(ours, "t", 3)
    before = await _rows(db)
    pool = _pool(db, cursor_factory=Labelled)
    async with pool, AsyncOpenPostgresCheckpointer(pool, schema=_A) as saver:
        await saver.setup()
        await grow(saver, "t", 3)
        await saver.aprune(["t"])

    assert await _rows(db) == before
    assert len((await _rows(db, _A))["checkpoints"]) == 1


async def test_values_go_in_the_same_form_as_without_a_schema(db: str) -> None:
    """As binary, where the statement asks for that: twice the bytes otherwise."""
    forms: dict[str | None, list[Any]] = {None: [], _A: []}
    for schema, sent in forms.items():

        class Recording(AsyncCursor[Any]):
            def _convert_query(
                self,
                query: Any,
                params: Any = None,
                sent: list[Any] = sent,
            ) -> Any:
                converted = super()._convert_query(query, params)
                sent.append(
                    (converted.types, sorted(map(int, converted.formats or ())))
                )
                return converted

        pool = _pool(db, cursor_factory=Recording)
        async with pool, AsyncOpenPostgresCheckpointer(pool, schema=schema) as saver:
            await saver.setup()
            sent.clear()
            last = await grow(saver, "t", 4)
            await saver.aput_writes(last, [("m", "w")], "task")

    assert forms[_A] == forms[None]
    assert any(1 in formats for _, formats in forms[_A])


# ───────────────────────── setup() ─────────────────────────


async def test_setup_creates_a_missing_schema_and_migrates_only_there(
    fresh_db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        fresh_db, schema=_B
    ) as saver:
        await saver.setup()
        await saver.setup()
        await grow(saver, "t", 3)
        status = await aget_status(saver)

    assert await _tables(fresh_db, _B) == {
        *_THREADS_TABLES,
        "checkpoint_migrations",
        "opc_migrations",
        "opc_patching_off",
    }
    assert await _tables(fresh_db, "public") == set()
    assert status.failures == ()
    assert {t.schema for t in status.tables} == {_B}


async def test_setup_finishes_one_schema_beside_another_that_is_current(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    """A database stopped before its last index: only that schema's ledger counts, and only
    its index is looked at."""
    index = "opc_checkpoints_root_latest"
    a = sql.Identifier(_A)
    await execute(db, sql.SQL("DROP INDEX {}.{}").format(a, sql.Identifier(index)))
    await execute(
        db,
        sql.SQL("DELETE FROM {}.opc_migrations WHERE v >= 8").format(a),
    )
    where = "SELECT schemaname FROM pg_indexes WHERE indexname = %s ORDER BY 1"
    before = await fetch(db, where, (index,))

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, schema=_A) as saver:
        with pytest.raises(MigrationError, match=r"Call the saver's setup\(\)"):
            await saver.aget_tuple(config("t"))
        await saver.setup()
        assert (await aget_status(saver)).ok

    assert set(await fetch(db, where, (index,))) == {*before, (_A,)}
    assert (await aget_status(tenants[1])).ok


async def test_setup_leaves_an_unfinished_index_of_another_schema_alone(
    db: str,
) -> None:
    """It may be one that another ``setup()`` is building now."""
    await execute(
        db,
        """UPDATE pg_index SET indisvalid = false
           WHERE indexrelid = 'checkpoints_thread_id_idx'::regclass""",
    )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, schema=_A) as saver:
        await saver.setup()

    assert await fetch(
        db, "SELECT to_regclass('checkpoints_thread_id_idx') IS NULL"
    ) == [(False,)]


async def test_a_role_that_may_not_create_schemas_sets_up_one_that_is_there(
    fresh_db: str,
) -> None:
    async with login_role(fresh_db, "app") as role:
        uri = make_conninfo(fresh_db, user=role, password="pw")
        async with AsyncOpenPostgresCheckpointer.from_conn_string(
            uri, schema=_B
        ) as saver:
            with pytest.raises(MigrationError, match="may not create it"):
                await saver.setup()
            await execute(
                fresh_db,
                sql.SQL("CREATE SCHEMA {} AUTHORIZATION {}").format(
                    sql.Identifier(_B), sql.Identifier(role)
                ),
            )

            await saver.setup()
            await grow(saver, "t", 1)
            assert await all_read_back(saver, "t") == 1


async def test_a_call_before_setup_names_the_schema_that_has_no_tables(db: str) -> None:
    """The tables that the ``search_path`` finds are no answer."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, schema="typo") as s:
        with pytest.raises(MigrationError, match="the schema 'typo' was never set up"):
            await s.aget_tuple(config("t"))
        (first, *_) = (await aget_status(s)).failures

    assert first.message.startswith(
        "checkpoint_migrations does not exist in the schema 'typo'"
    )


# ───────────────────────── commands, and the sync saver ─────────────────────────


@asynccontextmanager
async def _one_command_leaves_the_rest(
    db: str,
    tenants: tuple[AsyncOpenPostgresCheckpointer, ...],
    *,
    full_copies: bool = False,
) -> AsyncGenerator[None]:
    for tenant in tenants:
        saver = AsyncOpenPostgresCheckpointer(
            tenant.pool, schema=tenant.schema, full_copies_only=full_copies
        )
        async with saver:
            await grow(saver, "t", 6)
    before = await _rows(db, _B), await _rows(db)
    yield
    assert (await _rows(db, _B), await _rows(db)) == before
    assert await all_read_back(tenants[0], "t") == 6


async def test_compact_works_in_the_schema_it_is_given(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    async with _one_command_leaves_the_rest(db, tenants, full_copies=True):
        assert (await compact(db, schema=_A)).blobs_compressed > 0


async def test_rehydrate_works_in_the_schema_it_is_given(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    async with _one_command_leaves_the_rest(db, tenants):
        assert (await rehydrate(db, schema=_A)).patches > 0
        assert (await _rows(db, _A))["opc_blob_patch"] == []
    ((off,),) = await fetch(
        db,
        sql.SQL("SELECT count(*) FROM {}.opc_patching_off").format(sql.Identifier(_B)),
    )
    assert off == 0


async def test_calibrate_reads_the_schema_it_is_given(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    await grow(tenants[1], "t", 6)

    report = await calibrate(db, schema=_B)
    chosen = await calibrate(
        db, schema=_B, thread_query="SELECT DISTINCT thread_id FROM Checkpoints"
    )
    other = await calibrate(db, schema=_A)

    sampled = [r.corpus.threads_sampled for r in (report, chosen, other)]
    assert sampled == [1, 1, 0]


async def test_opc_works_in_the_schema_it_is_given(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    async with _one_command_leaves_the_rest(db, tenants):
        listed = run_opc("threads", db, "--schema", _A, "--json")
        assert listed.returncode == 0, listed.stderr
        assert '"thread_id": "t"' in listed.stdout
        done = run_opc("rehydrate", db, "--schema", _A)
        assert done.returncode == 0, done.stderr
        assert (await _rows(db, _A))["opc_blob_patch"] == []

    refused = run_opc("status", db, "--schema", "")
    assert refused.returncode == 1
    assert "schema must be a name of 1 to 63 bytes" in refused.stderr


async def test_the_sync_saver_takes_a_schema(
    db: str, tenants: tuple[AsyncOpenPostgresCheckpointer, ...]
) -> None:
    await grow(tenants[0], "t", 2)

    with OpenPostgresCheckpointer.from_conn_string(db, schema=_A) as sync_saver:
        assert len(list(sync_saver.list(config("t")))) == 2
    with OpenPostgresCheckpointer.from_conn_string(db, schema=_B) as sync_saver:
        assert list(sync_saver.list(config("t"))) == []
