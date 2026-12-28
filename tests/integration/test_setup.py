# pyright: reportPrivateUsage=false
"""Migrations, ``setup()``, the migration ledgers and their locks, and the head check
against real Postgres.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.postgres.shallow import AsyncShallowPostgresSaver
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import (
    DeadlockDetected,
    FeatureNotSupported,
    InternalError_,
    UniqueViolation,
)
from psycopg.rows import dict_row, tuple_row
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import _migrations
from open_postgres_checkpointer._errors import MigrationError
from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.ext import aset_expiry

from ._lifecycle import (
    INSERT_BLOB,
    T_CONFIG,
    all_read_back,
    config,
    execute,
    fetch,
    grow,
    listing_index_valid,
    login_role,
    opc_ledger,
    partition,
    put_step,
    read_config,
    schema_of,
    step_value,
    wait_for_lock,
)
from ._schema_mode import HOME
from .conftest import _new_database

if TYPE_CHECKING:
    from psycopg.abc import Query

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


def _upstreams(
    schema: dict[str, list[tuple[Any, ...]]],
) -> dict[str, list[tuple[Any, ...]]]:
    """``schema`` without our own tables and indexes, all named ``opc_*``."""
    return {
        part: [r for r in rows if not str(r[0]).startswith("opc_")]
        for part, rows in schema.items()
    }


_OURS = {"opc_blob_patch", "opc_migrations", "opc_patching_off", "opc_thread_head"}


@pytest.fixture
async def db(fresh_db: str) -> str:
    """These tests are about setup(), so theirs runs it, not the session's copy."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
    return fresh_db


async def test_setup_builds_upstreams_schema_plus_our_own_tables(
    fresh_db: str, upstream_written_db: UpstreamWrittenDb
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
    schema = await schema_of(fresh_db)

    assert _upstreams(schema) == await schema_of(upstream_written_db.uri)
    assert {r[0] for r in schema["columns"]} - {
        r[0] for r in _upstreams(schema)["columns"]
    } == _OURS


async def test_setup_on_an_upstream_database_adds_only_our_own_tables(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    before = await schema_of(uri)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.setup()
    after = await schema_of(uri)

    assert _upstreams(after) == before
    assert {r[0] for r in after["columns"]} - {r[0] for r in before["columns"]} == _OURS


async def test_setup_waiting_on_an_open_writer_lets_later_writers_through(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """Adopting in place, setup() adds foreign keys to checkpoint_blobs: that waits for
    every open transaction that wrote to it, and later writers queue behind the wait. Its
    wait is bounded (``_SET_DDL_LOCK_TIMEOUT``), so a later writer gets through while the
    open writer still blocks setup()."""
    uri = upstream_written_db.uri
    async with (
        await AsyncConnection.connect(uri) as open_writer,
        await AsyncConnection.connect(uri, autocommit=True) as later_writer,
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
    ):
        await open_writer.execute(INSERT_BLOB, ("open",))
        setup = asyncio.create_task(saver.setup())
        # setup() is queued there
        await wait_for_lock(uri, table="checkpoint_blobs")

        await later_writer.execute("SET lock_timeout = '3s'")
        await later_writer.execute(INSERT_BLOB, ("later",))
        assert not setup.done()

        await open_writer.rollback()
        await setup


async def test_a_setup_cancelled_while_queued_on_a_table_lock_releases_the_migration_lock(
    upstream_written_db: UpstreamWrittenDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its pooled connection stays open in its pool: a lock it leaked would block every
    later setup() until the deadline."""
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 2.0)
    uri = upstream_written_db.uri
    async with (
        await AsyncConnection.connect(uri) as open_writer,
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
    ):
        await open_writer.execute(INSERT_BLOB, ("open",))
        setup = asyncio.create_task(saver.setup())
        await wait_for_lock(uri, table="checkpoint_blobs")
        setup.cancel()
        with pytest.raises(asyncio.CancelledError):
            await setup
        await open_writer.rollback()

        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as other:
            await other.setup()

    assert await opc_ledger(uri) == list(range(_migrations.OPC_HEAD + 1))


async def test_setup_gives_up_on_a_writer_that_never_ends(
    upstream_written_db: UpstreamWrittenDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 0.3)
    uri = upstream_written_db.uri
    async with (
        await AsyncConnection.connect(uri) as open_writer,
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
    ):
        await open_writer.execute(INSERT_BLOB, ("open",))

        with pytest.raises(MigrationError, match="open transaction"):
            await saver.setup()


@pytest.mark.parametrize(
    ("migrated", "blocker"),
    [
        (False, _migrations.MIGRATIONS[0]),
        (True, "LOCK TABLE opc_migrations IN SHARE ROW EXCLUSIVE MODE"),
    ],
    ids=["creating-a-ledger", "recording-a-version"],
)
async def test_setup_gives_up_on_a_ledger_another_transaction_holds(
    fresh_db: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    migrated: bool,
    blocker: LiteralString,
) -> None:
    """The ledgers' own statements wait for table locks too, so setup() ends within its
    deadline only if they are bounded like the migrations they record."""
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 0.3)
    async with (
        await AsyncConnection.connect(fresh_db) as other,
        AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver,
    ):
        if migrated:
            await saver.setup()
            last = (_migrations.OPC_HEAD,)
            await execute(fresh_db, "DELETE FROM opc_migrations WHERE v = %s", last)
        await other.execute(blocker)

        setup = asyncio.create_task(saver.setup())
        await asyncio.wait([setup], timeout=10)
        setup.cancel()  # one that never gives up fails the test instead of hanging it
        with pytest.raises(MigrationError, match="open transaction"):
            await setup


async def test_upstreams_setup_after_ours_changes_nothing_and_upstream_still_works(
    db: str,
) -> None:
    before = await schema_of(db)

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.setup()
        written = await upstream.aput(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}},
            empty_checkpoint(),
            {},
            {},
        )
        read = await upstream.aget_tuple(written)

    assert await schema_of(db) == before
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
        assert await fetch(
            fresh_db, "SELECT pg_try_advisory_lock(%s)", (_migrations._LOCK_KEY,)
        ) == [(True,)]


def _unlock_on(other: AsyncConnection[Any]) -> type[AsyncCursor[Any]]:
    """A cursor that sends ``pg_advisory_unlock`` to ``other``, as a transaction-mode
    pooler may route it to a server connection other than the one that took the lock."""

    class _Pooled(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            if "pg_advisory_unlock" in str(query):
                elsewhere = await other.execute(query, *args, **kwargs)
                row = await elsewhere.fetchone()
                assert row is not None
                return await super().execute("SELECT %s::bool", (row[0],))
            return await super().execute(query, *args, **kwargs)

    return _Pooled


@pytest.mark.parametrize("row_factory", [tuple_row, dict_row], ids=["tuple", "dict"])
async def test_setup_warns_when_a_pooler_leaks_the_migration_lock(
    fresh_db: str, caplog: pytest.LogCaptureFixture, row_factory: Any
) -> None:
    async with (
        await AsyncConnection.connect(fresh_db, autocommit=True) as other,
        await AsyncConnection.connect(
            fresh_db,
            autocommit=True,
            cursor_factory=_unlock_on(other),
            row_factory=row_factory,
        ) as pooled,
    ):
        await _migrations.migrate(pooled)

        # the lock is still held on the connection that took it
        assert await fetch(
            fresh_db, "SELECT pg_try_advisory_lock(%s)", (_migrations._LOCK_KEY,)
        ) == [(False,)]
    assert "the unlock reached a server connection that does not hold it" in caplog.text


def _after_another(uri: str, sent: list[str]) -> type[AsyncCursor[Any]]:
    """A cursor whose first try for the migration lock comes after another setup() took it
    and finished. ``sent`` gets every statement."""

    class AfterAnother(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            if "pg_try_advisory_lock" in str(query):
                async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as first:
                    await first.setup()
            sent.append(str(query))
            return await super().execute(query, *args, **kwargs)

    return AfterAnother


async def test_a_setup_that_waited_for_another_builds_no_index_again(
    fresh_db: str,
) -> None:
    """The other may have run as the tables' owner, and only an owner may build an index,
    even one that exists."""
    sent: list[str] = []

    async with await AsyncConnection.connect(
        fresh_db, autocommit=True, cursor_factory=_after_another(fresh_db, sent)
    ) as conn:
        await _migrations.migrate(conn)

    assert [s for s in sent if "INDEX CONCURRENTLY" in s] == []


async def test_setup_on_a_current_database_needs_no_create_privilege(db: str) -> None:
    """An app role with only USAGE and DML grants calls setup() at boot, as LangGraph's
    examples do: on a current database that must change nothing, so it needs no DDL."""
    async with (
        login_role(db, "app") as role,
        await AsyncConnection.connect(db, autocommit=True) as owner,
    ):
        # PG 15+ withholds it from PUBLIC already; revoked so the test holds on any server
        await owner.execute(
            sql.SQL("REVOKE CREATE ON SCHEMA {} FROM PUBLIC").format(
                sql.Identifier(HOME)
            )
        )
        for grant in (
            "GRANT USAGE ON SCHEMA {} TO {}",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {} TO {}",
            "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA {} TO {}",
        ):
            await owner.execute(
                sql.SQL(grant).format(sql.Identifier(HOME), sql.Identifier(role))
            )
        cur = await owner.execute(
            "SELECT has_schema_privilege(%s, current_schema(), 'CREATE')", (role,)
        )
        assert await cur.fetchone() == (False,)
        before = await schema_of(db)

        app_uri = make_conninfo(db, user=role, password="pw")
        async with AsyncOpenPostgresCheckpointer.from_conn_string(app_uri) as saver:
            await saver.setup()
            await saver.aput(T_CONFIG, empty_checkpoint(), {}, {})

        assert await schema_of(db) == before


# Two rows of one thread in each of upstream's tables, so a unique index on thread_id fails.
_DUPLICATE_THREAD_ROWS: tuple[LiteralString, ...] = (
    """INSERT INTO checkpoints (thread_id, checkpoint_id, checkpoint)
       VALUES ('t', '1', '{}'), ('t', '2', '{}')""",
    """INSERT INTO checkpoint_blobs (thread_id, channel, version, type)
       VALUES ('t', 'c', '1', 'empty'), ('t', 'c', '2', 'empty')""",
    """INSERT INTO checkpoint_writes (thread_id, checkpoint_id, task_id, idx, channel, blob)
       VALUES ('t', '1', 'k', 0, 'c', ''), ('t', '1', 'k', 1, 'c', '')""",
)


async def _migrate_to(uri: str, upstream_v: int, opc_v: int) -> None:
    """Upstream's first ``upstream_v`` migrations and our first ``opc_v``, each recorded,
    as a setup() of a version that had only those left them."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        for v, statement in enumerate(_migrations.MIGRATIONS[:upstream_v]):
            await conn.execute(statement)
            await conn.execute(
                "INSERT INTO checkpoint_migrations (v) VALUES (%s)", (v,)
            )
        for v, statement in enumerate(_migrations.OPC_MIGRATIONS[:opc_v]):
            await conn.execute(statement)
            await conn.execute("INSERT INTO opc_migrations (v) VALUES (%s)", (v,))


async def _leave_invalid(uri: str, version: int, table: str, index: str) -> None:
    """A database upstream migrated up to ``version``, whose build of ``index`` stopped
    after its catalog entry committed."""
    await _migrate_to(uri, version, 0)
    await _build_dies(uri, table, index)


async def _build_dies(uri: str, table: str, index: str) -> None:
    """Start to build ``index`` and fail, which leaves it invalid."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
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
        assert await schema_of(fresh_db) == await schema_of(reference)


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

    assert await fetch(
        fresh_db,
        "SELECT indisvalid FROM pg_index WHERE indexrelid = %s::regclass",
        (index,),
    ) == [(True,)]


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


class _Raced(AsyncCursor[Any]):
    #: whether our build has met upstream's
    met = False


def _raced(uri: str, victim: str) -> type[_Raced]:
    """Our first build of version 7's index meets upstream's, and Postgres ends the
    ``victim``'s to resolve a deadlock. That leaves the index invalid. The other side's
    ``IF NOT EXISTS`` keeps it and records the version."""

    class Raced(_Raced):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            index = "checkpoint_blobs_thread_id_idx"
            if not Raced.met and f"IF NOT EXISTS {index}" in str(query):
                Raced.met = True
                await _build_dies(uri, "checkpoint_blobs", index)
                if victim == "ours":
                    async with await AsyncConnection.connect(uri) as upstream:
                        await upstream.execute(
                            "INSERT INTO checkpoint_migrations (v) VALUES (7)"
                        )
                    raise DeadlockDetected("deadlock detected")
            return await super().execute(query, *args, **kwargs)

    return Raced


@pytest.mark.parametrize("victim", ["ours", "upstream"])
async def test_setup_rebuilds_an_index_whose_build_died_in_a_race_with_upstream(
    fresh_db: str, postgres_uri: str, victim: str
) -> None:
    """Seen 2026-12-25 in test_setup_race.py, with neither setup() raising: the index
    stayed invalid for good, since a recorded version is never applied again."""
    cursor = _raced(fresh_db, victim)

    async with await AsyncConnection.connect(
        fresh_db, autocommit=True, cursor_factory=cursor
    ) as conn:
        await _migrations.migrate(conn)

    assert cursor.met
    async with _new_database(postgres_uri, "reference") as reference:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(reference) as saver:
            await saver.setup()
        assert await schema_of(fresh_db) == await schema_of(reference)


def _failing(errors: dict[str, str]) -> type[AsyncCursor[Any]]:
    """Raises a ``RuntimeError`` instead of sending a statement that contains a key of
    ``errors``, with that key's message."""

    class Failing(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            for text, message in errors.items():
                if text in str(query):
                    raise RuntimeError(message)
            return await super().execute(query, *args, **kwargs)

    return Failing


async def test_setup_terminates_connection_if_unlock_fails_without_masking_error(
    fresh_db: str,
) -> None:
    cursor = _failing(
        {"CREATE TABLE": "boom-in-migration", "pg_advisory_unlock": "boom-in-unlock"}
    )
    async with await AsyncConnection.connect(
        fresh_db, autocommit=True, cursor_factory=cursor
    ) as conn:
        with pytest.raises(RuntimeError, match="boom-in-migration"):
            await _migrations.migrate(conn)
        assert conn.closed

    # The terminated session's end releases the advisory lock, once the server sees it.
    await execute(
        make_conninfo(fresh_db, options="-c lock_timeout=10s"),
        "SELECT pg_advisory_lock(%s)",
        (_migrations._LOCK_KEY,),
    )


async def test_setup_kills_the_session_when_unlock_fails_after_migrating(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The migrations succeed and only the unlock fails: setup() raises the unlock's error
    and ends the session, so the next setup() finds the lock free while the failed
    connection object is still open, as a pooled one would be."""
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 2.0)
    cursor = _failing({"pg_advisory_unlock": "boom-in-unlock"})
    async with await AsyncConnection.connect(
        fresh_db, autocommit=True, cursor_factory=cursor
    ) as conn:
        with pytest.raises(RuntimeError, match="boom-in-unlock"):
            await _migrations.migrate(conn)
        assert conn.closed
        assert await opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))

        # a ledger behind, so the next setup() must take the lock to catch up
        await execute(
            fresh_db,
            "DELETE FROM opc_migrations WHERE v = (SELECT max(v) FROM opc_migrations)",
        )
        async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
            await saver.setup()

    assert await opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))


async def test_setup_kills_the_session_when_statement_timeout_restore_fails(
    fresh_db: str,
) -> None:
    """If restoring statement_timeout fails after migrating, migrate() closes the libpq
    session so a pooled connection never returns with statement_timeout = 0."""
    # the set_config that restores it in migrate()'s finally
    cursor = _failing({"set_config(%s, %s": "boom-in-restore-timeout"})
    async with await AsyncConnection.connect(
        fresh_db,
        autocommit=True,
        options="-c statement_timeout=200",
        cursor_factory=cursor,
    ) as conn:
        with pytest.raises(RuntimeError, match="boom-in-restore-timeout"):
            await _migrations.migrate(conn)
        assert conn.closed
    assert await opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))


async def test_setup_retry_keeps_already_valid_listing_index(db: str) -> None:
    """If version 8's index already succeeded before its ledger row was written, retrying
    setup() keeps the valid index instead of dropping and rebuilding it."""
    listing_index_oid = (
        "SELECT oid FROM pg_class WHERE relname = 'opc_checkpoints_root_latest'"
    )
    before_oid = await fetch(db, listing_index_oid)
    assert before_oid
    await execute(db, "DELETE FROM opc_migrations WHERE v >= 8")

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await saver.setup()

    assert await fetch(db, listing_index_oid) == before_oid


async def test_setup_upgrades_v7_one_column_listing_index_to_v8_two_column(
    fresh_db: str,
) -> None:
    """A database already at OPC migration 7 (1-column listing index) upgrades cleanly
    through migration 8 to the 2-column ``(checkpoint_id DESC, thread_id DESC)`` index."""
    await _migrate_to(fresh_db, len(_migrations.MIGRATIONS), 8)
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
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

    ((after_def,),) = await fetch(
        fresh_db, "SELECT pg_get_indexdef('opc_checkpoints_root_latest'::regclass)"
    )
    assert "(checkpoint_id DESC, thread_id DESC)" in str(after_def)
    assert await opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))


@pytest.mark.parametrize("old_index", [False, True])
async def test_setup_on_a_partitioned_table_says_which_index_to_build(
    fresh_db: str, *, old_index: bool
) -> None:
    """Postgres has no ``CREATE INDEX CONCURRENTLY`` for one, not even ``IF NOT EXISTS``
    with the index there."""
    await _migrate_to(fresh_db, len(_migrations.MIGRATIONS), 0)
    await partition(fresh_db, "checkpoints")
    if old_index:
        await execute(
            fresh_db,
            """CREATE INDEX opc_checkpoints_root_latest ON checkpoints (checkpoint_id)
               WHERE checkpoint_ns = ''""",
        )
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(
            MigrationError, match="checkpoints is partitioned"
        ) as refused:
            await saver.setup()
        await execute(fresh_db, str(refused.value).partition("setup() again: ")[2])  # pyright: ignore[reportArgumentType]
        await saver.setup()
        await grow(saver, "t", 3)

    assert await opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))


async def test_setup_on_a_partitioned_table_does_not_take_the_index_of_another_table(
    fresh_db: str,
) -> None:
    await _migrate_to(fresh_db, len(_migrations.MIGRATIONS), 0)
    await partition(fresh_db, "checkpoints")
    await execute(
        fresh_db,
        """CREATE TABLE before (LIKE checkpoints);
           CREATE INDEX opc_checkpoints_root_latest
           ON before (checkpoint_id DESC, thread_id DESC) WHERE checkpoint_ns = ''""",
    )
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(MigrationError, match="checkpoints is partitioned"):
            await saver.setup()


async def test_setup_does_not_call_an_ordinary_table_partitioned(fresh_db: str) -> None:
    """The kept table is the partitioned one here, with our index half built on it."""
    await _migrate_to(fresh_db, len(_migrations.MIGRATIONS), 0)
    await execute(
        fresh_db,
        """CREATE TABLE before (LIKE checkpoints) PARTITION BY HASH (thread_id);
           CREATE TABLE before_0 PARTITION OF before
           FOR VALUES WITH (MODULUS 1, REMAINDER 0);
           CREATE INDEX opc_checkpoints_root_latest
           ON ONLY before (checkpoint_id DESC, thread_id DESC)""",
    )
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(FeatureNotSupported, match="partitioned index"):
            await saver.setup()


async def test_setup_refuses_the_shallow_savers_tables_and_changes_nothing(
    fresh_db: str,
) -> None:
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        with pytest.warns(DeprecationWarning, match="ShallowPostgresSaver"):
            shallow = AsyncShallowPostgresSaver(conn)  # pyright: ignore[reportArgumentType]
        await shallow.setup()
    before = await schema_of(fresh_db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(MigrationError, match="ShallowPostgresSaver made these"):
            await saver.setup()

    assert await schema_of(fresh_db) == before


async def test_concurrent_setups_on_a_fresh_database_all_succeed(fresh_db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await asyncio.gather(*(saver.setup() for _ in range(4)))

    assert [v for (v,) in (await schema_of(fresh_db))["ledger"]] == list(
        range(_migrations.HEAD + 1)
    )


async def _interrupted_at(uri: str, version: int) -> None:
    """What a setup() stopped after our ``version``'s statements, before its ledger row,
    leaves committed: each statement autocommits."""
    await _migrate_to(uri, len(_migrations.MIGRATIONS), version)
    await execute(uri, _migrations.OPC_MIGRATIONS[version])


@pytest.mark.parametrize("version", range(_migrations.OPC_HEAD + 1))
async def test_setup_completes_after_one_stopped_before_a_version_was_recorded(
    fresh_db: str, version: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """setup() finishes a migration a previous setup() applied but never recorded, and
    the put's head check then admits the database."""
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 3.0)
    await _interrupted_at(fresh_db, version)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await saver.aput(T_CONFIG, empty_checkpoint(), {}, {})

    assert await opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))


def _at_version_9(monkeypatch: pytest.MonkeyPatch) -> None:
    """Until undone, this saver knows its migrations as the releases before version 10 did."""
    monkeypatch.setattr(_migrations, "OPC_MIGRATIONS", _migrations.OPC_MIGRATIONS[:10])
    monkeypatch.setattr(_migrations, "OPC_HEAD", 9)


_HEAD_TABLE: LiteralString = """SELECT pg_relation_filenode('opc_thread_head'),
    array_agg((thread_id, head_id, seq, touched_at, claim_id, claim_seq)::text)
    FROM opc_thread_head"""


async def test_setup_adds_the_expiry_period_to_a_version_9_database_in_place(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The table is not rewritten, so the change takes as long with a million threads."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with monkeypatch.context() as earlier:
            _at_version_9(earlier)
            await saver.setup()
            await grow(saver, "t", 3)
        assert await opc_ledger(fresh_db) == list(range(10))
        before = await fetch(fresh_db, _HEAD_TABLE)

        await saver.setup()

        assert await fetch(fresh_db, _HEAD_TABLE) == before
        assert await aset_expiry(saver, ["t"], timedelta.max) == ["t"]
        assert await all_read_back(saver, "t") == 3


async def test_periods_outlast_going_back_to_version_9_as_documented(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/rollback.md: once version 10 is taken out of the ledger, an earlier release works
    on the database, and the next upgrade finds the periods."""
    connect = AsyncOpenPostgresCheckpointer.from_conn_string
    async with connect(db) as saver:
        await grow(saver, "t", 3)
        await aset_expiry(saver, ["t"], timedelta.max)
    with monkeypatch.context() as earlier:
        _at_version_9(earlier)
        async with connect(db) as saver:
            with pytest.raises(MigrationError, match="Upgrade before using it here"):
                await saver.setup()
            await execute(db, "DELETE FROM opc_migrations WHERE v = 10")
            await saver.setup()
            await put_step(saver, await read_config(saver, "t"), 4, step_value(4))

    async with connect(db) as saver:
        await saver.setup()

        assert await all_read_back(saver, "t") == 4
        assert await fetch(db, "SELECT idle_for FROM opc_thread_head") == [
            (timedelta.max,)
        ]


async def test_first_operation_refuses_a_database_never_set_up(fresh_db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(MigrationError, match="never set up"):
            await saver.adelete_thread("t")


@pytest.mark.parametrize("ledger", ["checkpoint_migrations", "opc_migrations"])
async def test_first_operation_refuses_a_ledger_behind_ours(
    db: str, ledger: LiteralString
) -> None:
    await execute(
        db,
        f"DELETE FROM {ledger} WHERE v = (SELECT max(v) FROM {ledger})",  # noqa: S608
    )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(MigrationError, match="behind"):
            await saver.adelete_thread("t")


async def test_first_operation_and_setup_refuse_a_head_newer_than_ours(
    db: str,
) -> None:
    await execute(
        db,
        "INSERT INTO checkpoint_migrations (v) SELECT max(v) + 1 FROM checkpoint_migrations",
    )
    before = await schema_of(db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(MigrationError, match="newer"):
            await saver.adelete_thread("t")
        with pytest.raises(MigrationError, match="newer"):
            await saver.setup()

    assert await schema_of(db) == before


async def test_setup_refuses_a_newer_upstream_head_before_creating_our_ledger(
    fresh_db: str,
) -> None:
    await execute(
        fresh_db, "CREATE TABLE checkpoint_migrations (v INTEGER PRIMARY KEY)"
    )
    await execute(fresh_db, "INSERT INTO checkpoint_migrations (v) VALUES (1000000)")
    before = await schema_of(fresh_db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(MigrationError, match="newer"):
            await saver.setup()

    assert await schema_of(fresh_db) == before


async def test_first_operation_and_setup_refuse_our_own_ledger_newer_than_ours(
    db: str,
) -> None:
    await execute(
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


# ── the ledger migration ────────────────────────────────────────────────────────────────


async def test_setup_on_a_database_upstream_wrote_gives_each_thread_a_head_row_at_its_newest_root(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    threads = [
        r[0]
        for r in await fetch(
            uri,
            """SELECT thread_id FROM checkpoints UNION SELECT thread_id FROM checkpoint_blobs
               UNION SELECT thread_id FROM checkpoint_writes""",
        )
    ]
    expected: dict[str, tuple[str | None, int]] = {}
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        for thread in threads:
            # upstream's own "latest"
            latest = await upstream.aget_tuple(config(thread))
            expected[thread] = (
                latest.config.get("configurable", {})["checkpoint_id"]
                if latest
                else None,
                0,
            )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
        await ours.setup()
    heads = await fetch(uri, "SELECT thread_id, head_id, seq FROM opc_thread_head")

    assert len(threads) >= 4  # the four graph threads, and the corpus's
    assert {r[0]: (r[1], r[2]) for r in heads} == expected


async def test_setup_rebuilds_a_listing_index_an_interrupted_build_left_invalid(
    db: str,
) -> None:
    """An interrupted ``CREATE INDEX CONCURRENTLY`` leaves an invalid index and no ledger
    row; ``IF NOT EXISTS`` alone would keep it (design §5 item 5)."""
    assert await listing_index_valid(db) is True
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            """UPDATE pg_index SET indisvalid = false
               WHERE indexrelid = 'opc_checkpoints_root_latest'::regclass"""
        )
        await conn.execute("DELETE FROM opc_migrations WHERE v >= 8")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await saver.setup()

    assert await listing_index_valid(db) is True


async def test_setup_on_a_sql_ascii_database_names_the_encoding_and_the_remedy(
    postgres_uri: str,
) -> None:
    name = f"ascii_{uuid.uuid4().hex[:12]}"
    async with await AsyncConnection.connect(postgres_uri, autocommit=True) as admin:
        await admin.execute(
            sql.SQL(
                "CREATE DATABASE {} ENCODING 'SQL_ASCII' LOCALE 'C' TEMPLATE template0"
            ).format(sql.Identifier(name))
        )
        try:
            uri = make_conninfo(postgres_uri, dbname=name)
            async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
                with pytest.raises(MigrationError, match="client_encoding=utf8"):
                    await saver.setup()
            remedied = make_conninfo(uri, client_encoding="utf8")
            async with AsyncOpenPostgresCheckpointer.from_conn_string(
                remedied
            ) as saver:
                await saver.setup()
                await grow(saver, "t", 3)
                assert await all_read_back(saver, "t") == 3
        finally:
            await admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )
