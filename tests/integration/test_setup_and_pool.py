"""Migrations, the head check, pool handling and ``adelete_thread`` against real Postgres."""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import InternalError_, UniqueViolation
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, AsyncNullConnectionPool, PoolClosed

from open_postgres_checkpointer import _migrations, open_pool
from open_postgres_checkpointer._errors import (
    CheckpointerError,
    MigrationError,
    PoolConfigError,
)
from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer

from ._lifecycle import big_graph, run_turns
from .conftest import _new_database

if TYPE_CHECKING:
    from psycopg.abc import Query

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration

_TABLES = (
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
    "opc_blob_patch",
    "opc_thread_head",
)


async def _schema(uri: str) -> dict[str, list[tuple[Any, ...]]]:
    """Columns, indexes and recorded migrations: everything a migration can change."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        columns = await conn.execute(
            """SELECT table_name, column_name, ordinal_position, data_type,
                      is_nullable, column_default
               FROM information_schema.columns WHERE table_schema = 'public'
               ORDER BY 1, 3"""
        )
        # indisvalid: a CREATE INDEX CONCURRENTLY that loses a race can leave its index
        # behind invalid, which pg_indexes alone does not show
        indexes = await conn.execute(
            """SELECT x.indexname, x.indexdef, i.indisvalid
               FROM pg_indexes x
               JOIN pg_index i ON i.indexrelid = format('%I.%I', x.schemaname, x.indexname)::regclass
               WHERE x.schemaname = 'public' ORDER BY 1"""
        )
        ledger = await conn.execute("SELECT v FROM checkpoint_migrations ORDER BY v")
        return {
            "columns": await columns.fetchall(),
            "indexes": await indexes.fetchall(),
            "ledger": await ledger.fetchall(),
        }


def _upstreams(
    schema: dict[str, list[tuple[Any, ...]]],
) -> dict[str, list[tuple[Any, ...]]]:
    """``schema`` without our own tables and indexes, all named ``opc_*``."""
    return {
        part: [r for r in rows if not str(r[0]).startswith("opc_")]
        for part, rows in schema.items()
    }


_CONFIG: Any = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
_OURS = {"opc_blob_patch", "opc_migrations", "opc_patching_off", "opc_thread_head"}


async def _execute(uri: str, query: LiteralString) -> None:
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(query)


async def _rows_per_thread(uri: str) -> dict[tuple[str, str], int]:
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        counts: dict[tuple[str, str], int] = {}
        for table in _TABLES:
            cur = await conn.execute(
                f"SELECT thread_id, count(*) FROM {table} GROUP BY thread_id"  # noqa: S608
            )
            counts.update({(table, t): n for t, n in await cur.fetchall()})
        return counts


async def test_setup_builds_upstreams_schema_plus_our_own_tables(
    fresh_db: str, upstream_written_db: UpstreamWrittenDb
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
    schema = await _schema(fresh_db)

    assert _upstreams(schema) == await _schema(upstream_written_db.uri)
    assert {r[0] for r in schema["columns"]} - {
        r[0] for r in _upstreams(schema)["columns"]
    } == _OURS


async def test_setup_on_an_upstream_database_adds_only_our_own_tables(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    before = await _schema(uri)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.setup()
    after = await _schema(uri)

    assert _upstreams(after) == before
    assert {r[0] for r in after["columns"]} - {r[0] for r in before["columns"]} == _OURS


_INSERT_BLOB: LiteralString = """INSERT INTO checkpoint_blobs
    (thread_id, checkpoint_ns, channel, version, type) VALUES (%s, '', 'c', '1', 'empty')"""


async def test_setup_waiting_on_an_open_writer_lets_later_writers_through(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """Adopting in place, setup() adds foreign keys to checkpoint_blobs: that waits for
    every open transaction that wrote to it, and later writers queue behind the wait."""
    uri = upstream_written_db.uri
    async with (
        await AsyncConnection.connect(uri) as open_writer,
        await AsyncConnection.connect(uri, autocommit=True) as later_writer,
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
    ):
        await open_writer.execute(_INSERT_BLOB, ("open",))
        setup = asyncio.create_task(saver.setup())
        await asyncio.sleep(0.5)  # setup() reaches the foreign keys and waits

        await later_writer.execute("SET lock_timeout = '3s'")
        await later_writer.execute(_INSERT_BLOB, ("later",))

        await open_writer.rollback()
        await setup


async def test_setup_gives_up_on_a_writer_that_never_ends(
    upstream_written_db: UpstreamWrittenDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 0.3)
    uri = upstream_written_db.uri
    async with (
        await AsyncConnection.connect(uri) as open_writer,
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
    ):
        await open_writer.execute(_INSERT_BLOB, ("open",))

        with pytest.raises(MigrationError, match="open transaction"):
            await saver.setup()


async def test_upstreams_setup_after_ours_changes_nothing_and_upstream_still_works(
    db: str,
) -> None:
    before = await _schema(db)

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.setup()
        written = await upstream.aput(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}},
            empty_checkpoint(),
            {},
            {},
        )
        read = await upstream.aget_tuple(written)

    assert await _schema(db) == before
    assert read is not None


async def test_setup_gives_up_on_a_migration_lock_another_session_holds(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 0.3)
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as holder:
        await holder.execute("SELECT pg_advisory_lock(%s)", (_migrations._LOCK_KEY,))
        async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
            with pytest.raises(MigrationError, match="migration lock"):
                await saver.setup()


class _CancelledAfterLockTry(AsyncCursor[Any]):
    """Raises CancelledError once the server has answered ``pg_try_advisory_lock``: a
    cancellation landing in the round trip that took the lock."""

    async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
        result = await super().execute(query, *args, **kwargs)
        if "pg_try_advisory_lock" in str(query):
            raise asyncio.CancelledError
        return result


async def test_a_setup_cancelled_as_it_takes_the_lock_releases_it(
    fresh_db: str,
) -> None:
    async with await AsyncConnection.connect(
        fresh_db, autocommit=True, cursor_factory=_CancelledAfterLockTry
    ) as cancelled:
        with pytest.raises(asyncio.CancelledError):
            await _migrations.migrate(cancelled)
        # still open, as a pooled connection would be: a lock it leaked would still be held
        async with await AsyncConnection.connect(fresh_db, autocommit=True) as other:
            cur = await other.execute(
                "SELECT pg_try_advisory_lock(%s)", (_migrations._LOCK_KEY,)
            )
            assert await cur.fetchone() == (True,)


async def test_setup_on_a_current_database_needs_no_create_privilege(db: str) -> None:
    """An app role with only USAGE and DML grants calls setup() at boot, as LangGraph's
    examples do: on a current database that must change nothing, so it needs no DDL."""
    role = f"app_{uuid.uuid4().hex[:12]}"
    async with await AsyncConnection.connect(db, autocommit=True) as owner:
        await owner.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD 'pw'").format(sql.Identifier(role))
        )
        try:
            # PG 15+ withholds it from PUBLIC already; revoked so the test holds on any server
            await owner.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            for grant in (
                "GRANT USAGE ON SCHEMA public TO {}",
                "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {}",
                "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {}",
            ):
                await owner.execute(sql.SQL(grant).format(sql.Identifier(role)))
            cur = await owner.execute(
                "SELECT has_schema_privilege(%s, 'public', 'CREATE')", (role,)
            )
            assert await cur.fetchone() == (False,)
            before = await _schema(db)

            app_uri = make_conninfo(db, user=role, password="pw")
            async with AsyncOpenPostgresCheckpointer.from_conn_string(app_uri) as saver:
                await saver.setup()
                await saver.aput(_CONFIG, empty_checkpoint(), {}, {})

            assert await _schema(db) == before
        finally:
            await owner.execute(
                sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role))
            )
            await owner.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


# Two rows of one thread in each of upstream's tables, so a unique index on thread_id fails.
_DUPLICATE_THREAD_ROWS: tuple[LiteralString, ...] = (
    """INSERT INTO checkpoints (thread_id, checkpoint_id, checkpoint)
       VALUES ('t', '1', '{}'), ('t', '2', '{}')""",
    """INSERT INTO checkpoint_blobs (thread_id, channel, version, type)
       VALUES ('t', 'c', '1', 'empty'), ('t', 'c', '2', 'empty')""",
    """INSERT INTO checkpoint_writes (thread_id, checkpoint_id, task_id, idx, channel, blob)
       VALUES ('t', '1', 'k', 0, 'c', ''), ('t', '1', 'k', 1, 'c', '')""",
)


async def _leave_invalid(uri: str, version: int, table: str, index: str) -> None:
    """A database upstream migrated up to ``version``, whose build of ``index`` stopped
    after its catalog entry committed."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        for v in range(version):
            await conn.execute(_migrations.MIGRATIONS[v])
            await conn.execute(
                "INSERT INTO checkpoint_migrations (v) VALUES (%s)", (v,)
            )
        for rows in _DUPLICATE_THREAD_ROWS:
            await conn.execute(rows)
        with pytest.raises(UniqueViolation):
            await conn.execute(
                sql.SQL("CREATE UNIQUE INDEX CONCURRENTLY {} ON {} (thread_id)").format(
                    sql.Identifier(index), sql.Identifier(table)
                )
            )


@pytest.mark.parametrize(
    ("version", "table", "index"),
    [
        (6, "checkpoints", "checkpoints_thread_id_idx"),
        (7, "checkpoint_blobs", "checkpoint_blobs_thread_id_idx"),
        (8, "checkpoint_writes", "checkpoint_writes_thread_id_idx"),
    ],
)
async def test_setup_rebuilds_an_upstream_index_an_interrupted_build_left_invalid(
    fresh_db: str, postgres_uri: str, version: int, table: str, index: str
) -> None:
    await _leave_invalid(fresh_db, version, table, index)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()

    async with _new_database(postgres_uri, "reference") as reference:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(reference) as saver:
            await saver.setup()
        assert await _schema(fresh_db) == await _schema(reference)


async def test_setup_on_a_dict_row_pool_rebuilds_an_index_left_invalid(
    fresh_db: str,
) -> None:
    """A pool built as upstream's saver builds its own, with ``dict_row``: the repair's
    validity check must not depend on the pool's row factory."""
    index = "checkpoints_thread_id_idx"
    await _leave_invalid(fresh_db, 6, "checkpoints", index)
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        fresh_db, kwargs={"autocommit": True, "row_factory": dict_row}, open=False
    )

    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        await saver.setup()

    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT indisvalid FROM pg_index WHERE indexrelid = %s::regclass", (index,)
        )
        assert await cur.fetchone() == (True,)


class _DropMeetsABuild(AsyncCursor[Any]):
    """Fails the first ``DROP INDEX CONCURRENTLY`` as Postgres does when the index is
    invalid only because upstream's setup() is still building it."""

    raised = 0

    async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
        if "DROP INDEX CONCURRENTLY" in str(query) and not _DropMeetsABuild.raised:
            _DropMeetsABuild.raised += 1
            raise InternalError_("tuple concurrently updated")
        return await super().execute(query, *args, **kwargs)


async def test_setup_retries_when_its_index_repair_meets_upstreams_build_in_flight(
    fresh_db: str,
) -> None:
    """Seen 2026-11-18 in the race with upstream's setup() (test_setup_race.py), about
    once in 40 races: our drop of an index still being built raised straight out of
    setup()."""
    await _leave_invalid(fresh_db, 6, "checkpoints", "checkpoints_thread_id_idx")
    _DropMeetsABuild.raised = 0

    async with await AsyncConnection.connect(
        fresh_db, autocommit=True, cursor_factory=_DropMeetsABuild
    ) as conn:
        await _migrations.migrate(conn)
        await _migrations.check_head(conn)
        cur = await conn.execute(
            """SELECT indisvalid FROM pg_index
               WHERE indexrelid = 'checkpoints_thread_id_idx'::regclass"""
        )
        assert await cur.fetchone() == (True,)
    assert _DropMeetsABuild.raised == 1


class _FailUnlockAndBody(AsyncCursor[Any]):
    """Fails the first migration statement after taking the lock, then fails unlock too."""

    async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
        text = str(query)
        if "CREATE TABLE" in text:
            raise RuntimeError("boom-in-migration")
        if "pg_advisory_unlock" in text:
            raise RuntimeError("boom-in-unlock")
        return await super().execute(query, *args, **kwargs)


async def test_setup_terminates_connection_if_unlock_fails_without_masking_error(
    fresh_db: str,
) -> None:
    async with await AsyncConnection.connect(
        fresh_db, autocommit=True, cursor_factory=_FailUnlockAndBody
    ) as conn:
        with pytest.raises(RuntimeError, match="boom-in-migration"):
            await _migrations.migrate(conn)
        assert conn.closed

    # The terminated session released the advisory lock immediately.
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as check:
        cur = await check.execute(
            "SELECT pg_try_advisory_lock(%s)", (_migrations._LOCK_KEY,)
        )
        assert await cur.fetchone() == (True,)


async def test_setup_retry_keeps_already_valid_listing_index(db: str) -> None:
    """If version 8's index already succeeded before its ledger row was written, retrying
    setup() keeps the valid index instead of dropping and rebuilding it."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT oid FROM pg_class WHERE relname = 'opc_checkpoints_root_latest'"
        )
        before_oid = await cur.fetchone()
        assert before_oid is not None
        await conn.execute("DELETE FROM opc_migrations WHERE v = 8")

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await saver.setup()

    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT oid FROM pg_class WHERE relname = 'opc_checkpoints_root_latest'"
        )
        assert await cur.fetchone() == before_oid


async def test_setup_upgrades_v7_one_column_listing_index_to_v8_two_column(
    fresh_db: str,
) -> None:
    """A database already at OPC migration 7 (1-column listing index) upgrades cleanly
    through migration 8 to the 2-column ``(checkpoint_id DESC, thread_id DESC)`` index."""
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        for v, stmt in enumerate(_migrations.MIGRATIONS):
            await conn.execute(stmt)
            await conn.execute(
                "INSERT INTO checkpoint_migrations (v) VALUES (%s)", (v,)
            )
        for v, stmt in enumerate(_migrations.OPC_MIGRATIONS[:8]):
            await conn.execute(stmt)
            await conn.execute("INSERT INTO opc_migrations (v) VALUES (%s)", (v,))
        # what version 7 built before it became a no-op (ADR-0029)
        await conn.execute(
            """CREATE INDEX opc_checkpoints_root_latest ON checkpoints (checkpoint_id)
               WHERE checkpoint_ns = ''"""
        )
        cur = await conn.execute(
            "SELECT pg_get_indexdef('opc_checkpoints_root_latest'::regclass)"
        )
        before_def = str((await cur.fetchone() or ("",))[0])
        assert "(checkpoint_id DESC, thread_id DESC)" not in before_def

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()

    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT pg_get_indexdef('opc_checkpoints_root_latest'::regclass)"
        )
        after_def = str((await cur.fetchone() or ("",))[0])
        assert "(checkpoint_id DESC, thread_id DESC)" in after_def
    assert await _opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))


async def test_concurrent_setups_on_a_fresh_database_all_succeed(fresh_db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await asyncio.gather(*(saver.setup() for _ in range(4)))

    assert [v for (v,) in (await _schema(fresh_db))["ledger"]] == list(
        range(_migrations.HEAD + 1)
    )


async def _opc_ledger(uri: str) -> list[int]:
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute("SELECT v FROM opc_migrations ORDER BY v")
        return [v for (v,) in await cur.fetchall()]


async def _interrupted_at(uri: str, version: int) -> None:
    """What a setup() stopped after our ``version``'s statements, before its ledger row,
    leaves committed: each statement autocommits."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        for v, statement in enumerate(_migrations.MIGRATIONS):
            await conn.execute(statement)
            await conn.execute(
                "INSERT INTO checkpoint_migrations (v) VALUES (%s)", (v,)
            )
        for v, statement in enumerate(_migrations.OPC_MIGRATIONS[: version + 1]):
            await conn.execute(statement)
            if v < version:
                await conn.execute("INSERT INTO opc_migrations (v) VALUES (%s)", (v,))


@pytest.mark.parametrize("version", range(1, _migrations.OPC_HEAD + 1))
async def test_setup_completes_after_one_stopped_before_a_version_was_recorded(
    fresh_db: str, version: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """setup() finishes a migration a previous setup() applied but never recorded, and
    the put's head check then admits the database."""
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 3.0)
    await _interrupted_at(fresh_db, version)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await saver.aput(_CONFIG, empty_checkpoint(), {}, {})

    assert await _opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))


async def test_first_operation_refuses_a_database_never_set_up(fresh_db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(MigrationError, match="never set up"):
            await saver.adelete_thread("t")


async def test_first_operation_refuses_a_head_behind_ours(db: str) -> None:
    await _execute(
        db,
        "DELETE FROM checkpoint_migrations WHERE v = (SELECT max(v) FROM checkpoint_migrations)",
    )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(MigrationError, match="behind"):
            await saver.adelete_thread("t")


async def test_first_operation_and_setup_refuse_a_head_newer_than_ours(
    db: str,
) -> None:
    await _execute(
        db,
        "INSERT INTO checkpoint_migrations (v) SELECT max(v) + 1 FROM checkpoint_migrations",
    )
    before = await _schema(db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(MigrationError, match="newer"):
            await saver.adelete_thread("t")
        with pytest.raises(MigrationError, match="newer"):
            await saver.setup()

    assert await _schema(db) == before


async def test_setup_refuses_a_newer_upstream_head_before_creating_our_ledger(
    fresh_db: str,
) -> None:
    await _execute(
        fresh_db, "CREATE TABLE checkpoint_migrations (v INTEGER PRIMARY KEY)"
    )
    await _execute(fresh_db, "INSERT INTO checkpoint_migrations (v) VALUES (1000000)")
    before = await _schema(fresh_db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(MigrationError, match="newer"):
            await saver.setup()

    assert await _schema(fresh_db) == before


async def test_first_operation_refuses_our_own_ledger_behind_ours(
    db: str,
) -> None:
    await _execute(
        db,
        "DELETE FROM opc_migrations WHERE v = (SELECT max(v) FROM opc_migrations)",
    )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(MigrationError, match="behind"):
            await saver.adelete_thread("t")


async def test_first_operation_and_setup_refuse_our_own_ledger_newer_than_ours(
    db: str,
) -> None:
    await _execute(
        db, "INSERT INTO opc_migrations (v) SELECT max(v) + 1 FROM opc_migrations"
    )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(MigrationError, match="newer open-postgres-checkpointer"):
            await saver.adelete_thread("t")
        with pytest.raises(MigrationError, match="newer open-postgres-checkpointer"):
            await saver.setup()


async def test_first_operation_refuses_an_upstream_database_we_never_set_up(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        upstream_written_db.uri
    ) as saver:
        with pytest.raises(MigrationError, match="opc_migrations does not exist"):
            await saver.adelete_thread("t")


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


async def test_a_bare_connection_is_refused_at_construction(db: str) -> None:
    """Upstream's saver takes one; a swapped class name must not fail later, obscurely."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        with pytest.raises(TypeError, match="AsyncConnectionPool"):
            AsyncOpenPostgresCheckpointer(conn)  # pyright: ignore[reportArgumentType]


async def test_writes_after_from_conn_string_exits_raise_pool_closed(db: str) -> None:
    """Writes run the codec thread, which leaves with the pool, before they take a
    connection; they must still say the saver is closed, as reads do."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        pass
    config: Any = {"configurable": {**_CONFIG["configurable"], "checkpoint_id": "c"}}

    with pytest.raises(PoolClosed):
        await saver.aput_writes(config, [("channel", 1)], "task")


async def test_async_context_manager_on_external_pool_shuts_down_codec_and_keeps_pool_open(
    db: str,
) -> None:
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, kwargs={"autocommit": True}, open=False
    )
    async with pool:
        async with AsyncOpenPostgresCheckpointer(pool) as saver:
            await saver.aput(_CONFIG, empty_checkpoint(), {}, {})
            assert await saver.aget_tuple(_CONFIG) is not None

        assert not pool.closed
        with pytest.raises(CheckpointerError, match="closed"):
            await saver.aget_tuple(_CONFIG)
        with pytest.raises(CheckpointerError, match="closed"):
            await saver.adelete_thread("t")
        with pytest.raises(CheckpointerError, match="closed"):
            await saver.setup()
        # The external pool remains healthy and usable by another saver.
        async with AsyncOpenPostgresCheckpointer(pool) as second:
            assert await second.aget_tuple(_CONFIG) is not None


async def test_a_null_pool_runs_setup_and_a_round_trip(fresh_db: str) -> None:
    """The pool for a deployment behind an external pooler: it keeps no connection."""
    pool: AsyncNullConnectionPool[AsyncConnection[Any]] = AsyncNullConnectionPool(
        fresh_db, kwargs={"autocommit": True}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        await saver.setup()
        await saver.aput(_CONFIG, empty_checkpoint(), {}, {})

        assert await saver.aget_tuple(_CONFIG) is not None


async def test_open_pool_outlives_the_saver_it_was_passed_to(db: str) -> None:
    async with open_pool(db) as pool:
        async with AsyncOpenPostgresCheckpointer(pool) as saver:
            await saver.aput(_CONFIG, empty_checkpoint(), {}, {})

        assert not pool.closed
        async with AsyncOpenPostgresCheckpointer(pool) as second:
            assert await second.aget_tuple(_CONFIG) is not None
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


async def test_delete_thread_removes_that_thread_from_every_table_and_nothing_else(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.setup()
        # threads we write have rows in our own tables too: a head, and patches
        for thread in ("ours-gone", "ours-kept"):
            await run_turns(
                big_graph(delta=False).compile(checkpointer=saver), thread, 3
            )
    before = await _rows_per_thread(uri)
    assert all(before.get((table, "ours-gone"), 0) > 0 for table in _TABLES)
    assert all(before.get((table, "seed-plain"), 0) > 0 for table in _TABLES[:3])

    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.adelete_thread("seed-plain")
        await saver.adelete_thread("ours-gone")

    gone = {"seed-plain", "ours-gone"}
    expected = {k: n for k, n in before.items() if k[1] not in gone}
    assert await _rows_per_thread(uri) == expected


async def _terminate_app_backends(db: str, app_name: str) -> int:
    """Terminate every Postgres backend tagged with ``app_name`` (simulates a restart)."""
    async with await AsyncConnection.connect(db, autocommit=True) as admin:
        # The timeout makes Postgres wait until each backend has exited. Without it the
        # call returns once the signal is sent, up to a millisecond before the client
        # socket shows it, and a checkout inside that gap passes the socket check.
        cur = await admin.execute(
            """SELECT count(*) FROM (
                   SELECT pg_terminate_backend(pid, 10000)
                   FROM pg_stat_activity
                   WHERE datname = current_database()
                     AND application_name = %s
                     AND pid <> pg_backend_pid()
               ) t""",
            (app_name,),
        )
        row = await cur.fetchone()
    return 0 if row is None else int(row[0])


async def test_from_conn_string_recovers_after_all_pooled_backends_terminated(
    db: str,
) -> None:
    """Killing every idle pooled backend (as a Postgres restart does) never fails the
    next turn, and background sweeping keeps recovery fast even on a multi-conn pool."""
    import time

    from open_postgres_checkpointer import OpenPostgresCheckpointer

    app_name = "opc-restart-test-async"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db,
        min_size=4,
        max_size=4,
        conn_kwargs={"application_name": app_name},
    ) as saver:
        await saver.pool.wait()
        await saver.aput(_CONFIG, empty_checkpoint(), {}, {})
        killed = await _terminate_app_backends(db, app_name)
        assert killed == 4

        t0 = time.monotonic()
        loaded = await saver.aget_tuple(_CONFIG)
        elapsed = time.monotonic() - t0
        assert loaded is not None
        # Without the background pool.check() sweep, draining 4 dead connections sleeps
        # 1 + 2 + 4 + 8 ≈ 15s; with it, recovery finishes on the first ~1s wakeup.
        assert elapsed < 5.0
        await saver.aput(loaded.config, empty_checkpoint(), {}, {})

    # Sync saver inherits the same default check via AsyncOpenPostgresCheckpointer.
    sync_app = "opc-restart-test-sync"
    with OpenPostgresCheckpointer.from_conn_string(
        db,
        min_size=2,
        max_size=2,
        conn_kwargs={"application_name": sync_app},
    ) as sync_saver:
        sync_saver.put(_CONFIG, empty_checkpoint(), {}, {})
        assert await _terminate_app_backends(db, sync_app) == 2
        assert sync_saver.get_tuple(_CONFIG) is not None


async def test_from_conn_string_healthy_checkouts_skip_ping_and_check_none_disables(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Healthy idle sockets pay 0 network pings on checkout; passing check=None disables
    the default check so a terminated backend fails the next operation as psycopg_pool
    does by default."""
    from psycopg import OperationalError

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
        await saver.aput(_CONFIG, empty_checkpoint(), {}, {})
        pings = 0
        for _ in range(5):
            assert await saver.aget_tuple(_CONFIG) is not None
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
        await saver.aput(_CONFIG, empty_checkpoint(), {}, {})
        assert await _terminate_app_backends(db, app_name) == 1
        with pytest.raises(OperationalError):
            await saver.aget_tuple(_CONFIG)
