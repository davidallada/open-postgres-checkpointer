# pyright: reportPrivateUsage=false
"""``ext.aget_status`` and ``opc status``: whether a database is ready for this version."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.serde.types import ERROR
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import (
    DuplicateTable,
    ForeignKeyViolation,
    InsufficientPrivilege,
    LockNotAvailable,
)
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    _migrations,
)
from open_postgres_checkpointer._errors import PoolConfigError
from open_postgres_checkpointer.ext import (
    DatabaseStatus,
    aget_status,
    averify,
    get_status,
)
from open_postgres_checkpointer.ext.status import (
    _MISSING_PRIVILEGES_SQL,
    _NEEDED_PRIVILEGES,
)

from ._lifecycle import (
    LEFTOVER_SIDE_ROWS,
    all_read_back,
    execute,
    fetch,
    grow,
    is_statement,
    partition,
    restore_blobs_table,
    run_opc,
)
from ._schema_mode import HOME, SHOWN, skip_if_on
from .test_setup import _migrate_to

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable
    from typing import LiteralString

    from open_postgres_checkpointer.ext import StatusFinding

pytestmark = pytest.mark.integration

_LEDGERS = {"checkpoint_migrations", "opc_migrations"}
_ALL_TABLES = {
    *_LEDGERS,
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
    "opc_blob_patch",
    "opc_patching_off",
    "opc_thread_head",
}


async def _status(uri: str) -> DatabaseStatus:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        return await aget_status(saver)


def _found(findings: Iterable[StatusFinding]) -> list[tuple[str, str]]:
    return sorted((f.code, f.name) for f in findings)


async def test_a_migrated_database_is_ready(db: str) -> None:
    status = await _status(db)
    assert status.ok
    assert status.failures == status.notes == ()
    assert (status.checkpoint_migrations, status.opc_migrations) == (
        _migrations.HEAD,
        _migrations.OPC_HEAD,
    )
    assert not status.in_recovery
    assert status.patching_off_since is None
    assert {t.name for t in status.tables} == _ALL_TABLES
    assert {t.schema for t in status.tables} == {HOME}


async def test_an_empty_database_only_lacks_its_ledgers(fresh_db: str) -> None:
    status = await _status(fresh_db)
    assert _found(status.failures) == [("ledger_missing", n) for n in sorted(_LEDGERS)]
    assert (status.checkpoint_migrations, status.opc_migrations) == (None, None)
    assert status.tables == status.notes == ()
    assert await fetch(fresh_db, "SELECT to_regclass('checkpoint_migrations')") == [
        (None,)
    ]


async def test_a_database_only_upstream_set_up(fresh_db: str) -> None:
    await _migrate_to(fresh_db, len(_migrations.MIGRATIONS), 0)
    status = await _status(fresh_db)
    assert _found(status.failures) == [("ledger_missing", "opc_migrations")]
    assert status.notes == ()
    assert {t.name for t in status.tables} == {
        n for n in _ALL_TABLES if not n.startswith("opc_")
    }


async def test_a_half_migrated_database_is_behind_and_nothing_else(
    fresh_db: str,
) -> None:
    """What the versions still to come make is not reported missing, nor an index that
    setup() will rebuild reported invalid."""
    await _migrate_to(fresh_db, len(_migrations.MIGRATIONS), 4)
    await execute(
        fresh_db,
        "CREATE INDEX opc_checkpoints_root_latest ON checkpoints (checkpoint_id)",
    )
    await _invalidate(fresh_db, "opc_checkpoints_root_latest")
    status = await _status(fresh_db)
    assert _found(status.failures) == [("ledger_behind", "opc_migrations")]
    assert status.notes == ()
    assert status.opc_migrations == 3


async def test_an_empty_ledger_is_behind(fresh_db: str) -> None:
    await execute(fresh_db, _migrations.MIGRATIONS[0])
    status = await _status(fresh_db)
    assert status.checkpoint_migrations == -1
    assert ("ledger_behind", "checkpoint_migrations") in _found(status.failures)


async def test_a_newer_ledger_is_the_only_failure(db: str) -> None:
    await execute(db, "INSERT INTO opc_migrations VALUES (999)")
    await execute(db, "DROP INDEX opc_blob_patch_base")  # as a newer release might
    status = await _status(db)
    assert _found(status.failures) == [("ledger_ahead", "opc_migrations")]


async def _invalidate(uri: str, index: str) -> None:
    """Mark ``index`` as an interrupted concurrent build leaves it."""
    await execute(
        uri,
        "UPDATE pg_index SET indisvalid = false WHERE indexrelid = %s::regclass",
        (index,),
    )


async def test_missing_objects_and_the_statement_that_makes_an_index_again(
    db: str,
) -> None:
    for statement in (
        "DROP INDEX opc_blob_patch_base",
        "DROP INDEX opc_checkpoints_root_latest",
        "DROP INDEX checkpoints_thread_id_idx",
        "DROP SEQUENCE opc_head_seq",
        "DROP TABLE opc_patching_off",
        "ALTER TABLE checkpoint_writes DROP CONSTRAINT checkpoint_writes_pkey",
    ):
        await execute(db, statement)
    status = await _status(db)
    assert _found(status.failures) == [
        ("index_missing", "checkpoint_writes"),
        ("index_missing", "opc_blob_patch_base"),
        ("index_missing", "opc_checkpoints_root_latest"),
        ("relation_missing", "opc_head_seq"),
        ("relation_missing", "opc_patching_off"),
    ]
    # its table's primary key serves every lookup it does
    assert _found(status.notes) == [("index_missing", "checkpoints_thread_id_idx")]

    for finding in (*status.failures, *status.notes):
        _, found, statement = finding.message.partition(": run ")
        if found:
            assert statement.startswith("CREATE INDEX CONCURRENTLY IF NOT EXISTS")
            assert f" ON {SHOWN}." in statement
            await execute(db, statement)  # pyright: ignore[reportArgumentType]
    status = await _status(db)
    assert {code for code, _ in _found(status.failures)} == {
        "index_missing",
        "relation_missing",
    }
    assert ("index_missing", "checkpoint_writes") in _found(status.failures)
    assert len(status.failures) == 3
    assert status.notes == ()


async def _repair(uri: str, finding: StatusFinding) -> None:
    await execute(uri, finding.message.rpartition(": run ")[2])  # pyright: ignore[reportArgumentType]


async def test_a_restored_table_lost_the_foreign_keys_that_pointed_at_it(
    db: str,
) -> None:
    """``DROP TABLE ... CASCADE`` drops the keys of the table that stays, and restoring the
    dropped one does not bring them back."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await grow(saver, "t", 5)
    await restore_blobs_table(db)
    status = await _status(db)
    assert _found(status.failures) == [("foreign_key_missing", "opc_blob_patch")] * 2, (
        status.failures
    )
    assert status.notes == ()

    for finding in status.failures:
        await _repair(db, finding)
    assert (await _status(db)).ok
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await saver.adelete_thread("t")
    assert await fetch(db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]


_SIDE_ROWS = "SELECT * FROM opc_blob_patch ORDER BY 1, 2, 3, 4"
_ROWS_WITH_A_VALUE = """SELECT p.* FROM opc_blob_patch p
    JOIN checkpoint_blobs b USING (thread_id, checkpoint_ns, channel, version)
    ORDER BY 1, 2, 3, 4"""


def _guide_sql(heading: str) -> list[LiteralString]:
    """The two SQL blocks of the guide's section under ``heading``."""
    guide = Path(__file__).parents[2] / "docs" / "adoption.md"
    _, _, section = guide.read_text(encoding="utf-8").partition(heading)
    statements = re.findall(r"```sql\n(.*?)```", section.partition("\n#")[0], re.DOTALL)
    assert len(statements) == 2
    return cast("list[LiteralString]", statements)


async def test_the_guide_adds_a_key_back_while_savers_write(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await grow(saver, "t", 5)
    await restore_blobs_table(db)
    add, validate = _guide_sql("#### Adding a foreign key while savers write\n")

    async with await AsyncConnection.connect(db) as conn:
        await conn.execute("UPDATE checkpoint_blobs SET type = type")
        # every save waits behind the step while it waits
        async with asyncio.timeout(30):
            with pytest.raises(LockNotAvailable):
                await execute(db, add)
    await execute(db, add)
    assert len((await _status(db)).failures) == 2  # not validated is not enough
    async with (
        await AsyncConnection.connect(db) as conn,
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, conn_kwargs={"options": "-c lock_timeout=5s"}
        ) as saver,
    ):
        await conn.execute(validate)  # its locks stay until this transaction ends
        await grow(saver, "u", 5)
        await saver.adelete_thread("u")
        await conn.commit()

    assert (await _status(db)).ok


@skip_if_on
async def test_the_advice_deletes_nothing_beside_another_schemas_values(
    fresh_db: str,
) -> None:
    """Our database in ``public`` and upstream's new tables in a schema before it: beside
    those, every patch looks like one that lost its value."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await grow(saver, "t", 5)
    patches = await fetch(fresh_db, _SIDE_ROWS)
    assert patches
    await execute(fresh_db, "CREATE SCHEMA tenant")
    uri = make_conninfo(fresh_db, options="-c search_path=tenant,public")
    for table in ("checkpoints", "checkpoint_blobs", "checkpoint_writes"):
        await execute(
            uri,
            sql.SQL("CREATE TABLE tenant.{0} (LIKE public.{0} INCLUDING ALL)").format(
                sql.Identifier(table)
            ),
        )
    findings = [
        f for f in (await _status(uri)).failures if f.code == "foreign_key_missing"
    ]
    assert findings

    for finding in findings:
        with pytest.raises(ForeignKeyViolation):
            await _repair(uri, finding)

    assert await fetch(fresh_db, _SIDE_ROWS) == patches
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        assert await all_read_back(saver, "t") == 5


@skip_if_on
@pytest.mark.parametrize("schema", ["public", "My App"])
async def test_the_guide_repairs_a_database_pruned_after_the_keys_were_lost(
    fresh_db: str, schema: str
) -> None:
    """The prune cascades to no side row, so Postgres refuses the key until they are
    deleted. The guide's statements, run as they stand, delete those and no other."""
    await execute(
        fresh_db,
        sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)),
    )
    escaped = schema.replace(" ", "\\ ")
    uri = make_conninfo(fresh_db, options=f'-c search_path="{escaped}"')
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.setup()
        await grow(saver, "pruned", 5)
        await grow(saver, "kept", 5)
        await restore_blobs_table(uri)
        await saver.aprune(["pruned"])
    ((leftovers,),) = await fetch(uri, LEFTOVER_SIDE_ROWS)
    assert leftovers > 0
    with_a_value = await fetch(uri, _ROWS_WITH_A_VALUE)
    assert with_a_value
    status = await _status(uri)
    assert _found(status.failures) == [("foreign_key_missing", "opc_blob_patch")] * 2

    count, delete = _guide_sql("#### Repairing after the foreign keys were lost\n")
    assert await fetch(uri, count) == [(leftovers + len(with_a_value), leftovers)]
    await execute(uri, delete)
    for finding in status.failures:
        await _repair(uri, finding)

    assert (await _status(uri)).ok
    assert await fetch(uri, _SIDE_ROWS) == with_a_value
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        assert not (await averify(saver)).problems
        assert await all_read_back(saver, "pruned") == 1
        assert await all_read_back(saver, "kept") == 5


async def test_the_advice_does_not_repair_a_patch_whose_base_is_gone(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await grow(saver, "t", 5)
    await restore_blobs_table(db)
    await execute(
        db,
        """DELETE FROM checkpoint_blobs
           WHERE version IN (SELECT base_version FROM opc_blob_patch)""",
    )
    patches = await fetch(db, _SIDE_ROWS)
    assert patches

    findings = (await _status(db)).failures

    async def repair_all() -> None:
        for finding in findings:
            await _repair(db, finding)

    with pytest.raises(ForeignKeyViolation):
        await repair_all()

    assert await fetch(db, _SIDE_ROWS) == patches


_BASE_KEY = (
    "FOREIGN KEY (thread_id, checkpoint_ns, channel, base_version) REFERENCES "
    + "{}checkpoint_blobs (thread_id, checkpoint_ns, channel, version)"
)
_ROW_KEY = "FOREIGN KEY (thread_id, checkpoint_ns, channel, version) REFERENCES checkpoint_blobs"


@pytest.mark.parametrize(
    ("columns", "changed"),
    [
        ("base_version", _BASE_KEY.format("")),
        ("base_version", _BASE_KEY.format("") + " DEFERRABLE"),
        (
            "base_version",
            _BASE_KEY.format("") + " DEFERRABLE INITIALLY DEFERRED NOT VALID",
        ),
        (
            "base_version",
            _BASE_KEY.format("elsewhere.") + " DEFERRABLE INITIALLY DEFERRED",
        ),
        ("version", _ROW_KEY),
    ],
    ids=["immediate", "initially-immediate", "not-valid", "other-table", "no-cascade"],
)
async def test_a_changed_foreign_key_fails_and_its_repair_replaces_it(
    db: str, columns: str, changed: str
) -> None:
    await execute(db, "CREATE SCHEMA elsewhere")
    await execute(
        db,
        "CREATE TABLE elsewhere.checkpoint_blobs (LIKE checkpoint_blobs INCLUDING ALL)",
    )
    ((name,),) = await fetch(
        db,
        """SELECT conname FROM pg_constraint
           WHERE conrelid = 'opc_blob_patch'::regclass AND contype = 'f'
             AND pg_get_constraintdef(oid) LIKE %s""",
        (f"%channel, {columns}) REFERENCES%",),
    )
    statement = f'ALTER TABLE opc_blob_patch DROP CONSTRAINT {name}, ADD CONSTRAINT "My Key" {changed}'
    await execute(db, statement)  # pyright: ignore[reportArgumentType]
    status = await _status(db)
    (finding,) = status.failures
    assert (finding.code, finding.name) == ("foreign_key_missing", "opc_blob_patch")
    await _repair(db, finding)
    assert (await _status(db)).ok
    assert await fetch(
        db,
        """SELECT count(*) FROM pg_constraint
           WHERE conrelid = 'opc_blob_patch'::regclass AND contype = 'f'""",
    ) == [(2,)]


async def test_invalid_indexes_and_the_statements_that_repair_them(db: str) -> None:
    await execute(db, 'CREATE INDEX "Left_ccnew" ON checkpoint_blobs (channel)')
    for index in ("opc_blob_patch_base", "checkpoints_thread_id_idx", '"Left_ccnew"'):
        await _invalidate(db, index)
    status = await _status(db)
    assert _found(status.failures) == [("index_invalid", "opc_blob_patch_base")]
    assert _found(status.notes) == [
        ("index_invalid", "Left_ccnew"),
        ("index_invalid", "checkpoints_thread_id_idx"),
    ]
    for finding in (*status.failures, *status.notes):
        statement = finding.message.rpartition("run ")[2]
        await execute(db, statement)  # pyright: ignore[reportArgumentType]
    status = await _status(db)
    assert status.failures == status.notes == ()


async def test_the_patching_switch_is_a_note(db: str) -> None:
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    status = await _status(db)
    assert status.ok
    assert _found(status.notes) == [("patching_off", "opc_patching_off")]
    ((since,),) = await fetch(db, "SELECT since FROM opc_patching_off")
    assert status.patching_off_since == since
    assert status.to_dict()["patching_off_since"] == since.isoformat()


async def test_statistics_sizes_and_dead_rows(db: str) -> None:
    for table in ("checkpoints", "checkpoint_blobs", "opc_blob_patch"):
        await execute(
            db,
            sql.SQL("ALTER TABLE {} SET (autovacuum_enabled = false)").format(
                sql.Identifier(table)
            ),
        )
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await grow(saver, "t", 5)
    await execute(
        db,
        """INSERT INTO checkpoint_blobs
           SELECT 't', '', 'big', '1', 'bytes', string_agg(sha256(i::text::bytea), ''::bytea)
           FROM generate_series(1, 2000) i""",
    )
    before = await _status(db)
    notes = _found(before.notes)
    assert before.ok
    for table in ("checkpoints", "checkpoint_blobs", "opc_blob_patch"):
        assert ("no_statistics", table) in notes
    # no rows, so ANALYZE would store no statistics; the ledgers are not reported at all
    assert not {"checkpoint_writes", *_LEDGERS} & {name for _, name in notes}

    for finding in before.notes:
        await execute(db, finding.message.rpartition("run ")[2])  # pyright: ignore[reportArgumentType]
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute("DELETE FROM opc_blob_patch")
        # the counts reach the view when the session that changed them flushes them
        await conn.execute("SELECT pg_stat_force_next_flush()")
    after = await _status(db)
    assert after.notes == ()
    tables = {t.name: t for t in after.tables}
    assert tables["opc_blob_patch"].has_statistics is True
    assert tables["opc_blob_patch"].dead_rows == 4
    assert tables["checkpoint_writes"].has_statistics is False
    assert tables["checkpoint_blobs"].estimated_rows == 6
    assert tables["checkpoint_blobs"].toast_bytes > 64_000
    for table in after.tables:
        assert await fetch(
            db, "SELECT pg_total_relation_size(%s::regclass)", (table.name,)
        ) == [(table.table_bytes + table.index_bytes + table.toast_bytes,)]


async def test_no_statistics_are_asked_for_a_table_whose_rows_are_all_deleted(
    db: str,
) -> None:
    """``rehydrate`` empties ``opc_blob_patch``, and its pages stay until ``VACUUM``. The
    ``ANALYZE`` the note asks for stores no statistics for a table without rows, so the note
    would never go away."""
    await execute(db, "ALTER TABLE opc_blob_patch SET (autovacuum_enabled = false)")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await grow(saver, "t", 5)
    assert ("no_statistics", "opc_blob_patch") in _found((await _status(db)).notes)
    await execute(db, "DELETE FROM opc_blob_patch")
    await execute(db, "ANALYZE")
    assert _found((await _status(db)).notes) == []


async def test_statistics_are_asked_for_a_table_that_was_empty_when_analyzed(
    db: str,
) -> None:
    """A new database that was analyzed before its first thread needs the note all the same."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await execute(db, "ALTER TABLE checkpoints SET (autovacuum_enabled = false)")
        await execute(db, "ANALYZE")
        assert _found((await _status(db)).notes) == []
        await grow(saver, "t", 5)
    assert ("no_statistics", "checkpoints") in _found((await _status(db)).notes)


@skip_if_on
async def test_tables_are_found_through_the_search_path(db: str) -> None:
    """The saver's tables in a schema of their own, beside a set in ``public`` that is
    broken: only the connection's ``search_path`` says which one it uses."""
    await execute(db, 'CREATE SCHEMA "My App"')
    alone = make_conninfo(db, options='-csearch_path="My\\ App"')
    async with AsyncOpenPostgresCheckpointer.from_conn_string(alone) as saver:
        await saver.setup()  # with public in the path it would use the tables there
    uri = make_conninfo(db, options='-csearch_path="My\\ App",public')
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await grow(saver, "t", 1)
        await execute(db, "DROP TABLE public.opc_blob_patch")
        await _invalidate(db, "public.checkpoints_thread_id_idx")
        status = await aget_status(saver)
    assert status.failures == ()
    assert {t.schema for t in status.tables} == {"My App"}
    for finding in status.notes:
        assert finding.code == "no_statistics"
        await execute(db, finding.message.rpartition("run ")[2])  # pyright: ignore[reportArgumentType]
    assert (await _status(uri)).notes == ()
    assert not (await _status(db)).ok


@asynccontextmanager
async def _role(db: str, *grants: LiteralString) -> AsyncGenerator[tuple[str, str]]:
    """A role that holds only ``grants``: its name, and ``db``'s conninfo as that role."""
    name = f"role_{uuid.uuid4().hex[:12]}"
    role = sql.Identifier(name)
    await execute(db, sql.SQL("CREATE ROLE {} LOGIN PASSWORD 'pw'").format(role))
    try:
        for grant in (
            "SELECT ON checkpoint_migrations, opc_migrations, opc_patching_off",
            *grants,
        ):
            await execute(db, sql.SQL("GRANT {} TO {}").format(sql.SQL(grant), role))
        yield name, make_conninfo(db, user=name, password="pw")
    finally:
        await execute(db, sql.SQL("DROP OWNED BY {}").format(role))
        await execute(db, sql.SQL("DROP ROLE {}").format(role))


async def test_a_role_that_may_not_see_statistics(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await grow(saver, "t", 3)
    async with _role(db, "SELECT ON checkpoints") as (_, uri):
        await execute(db, "ALTER TABLE checkpoints ENABLE ROW LEVEL SECURITY")
        await execute(db, "ANALYZE")
        status = await _status(uri)
    assert status.failures == status.notes == ()
    tables = {t.name: t for t in status.tables}
    assert set(tables) == _ALL_TABLES
    assert tables["checkpoints"].has_statistics is None  # row security hides them
    assert tables["checkpoint_blobs"].has_statistics is None  # no SELECT
    assert tables["opc_migrations"].has_statistics is True
    assert tables["checkpoint_blobs"].table_bytes > 0


_SAVER_GRANTS: tuple[LiteralString, ...] = (
    "SELECT, INSERT, UPDATE ON checkpoints, checkpoint_writes, opc_thread_head",
    "SELECT, INSERT ON checkpoint_blobs, opc_blob_patch",
    "USAGE ON SEQUENCE opc_head_seq",
)


async def _save_and_load(uri: str, thread: str) -> None:
    """Every statement of a run: patched puts, both kinds of pending write, both reads."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        last = await grow(saver, thread, 3)
        await saver.aput_writes(last, [("m", "a write")], "task")
        await saver.aput_writes(last, [(ERROR, "an error")], "task")
        assert saver.stats().patch_writes > 0
        assert await all_read_back(saver, thread) == 3


async def test_a_role_with_just_what_saving_and_loading_need_is_ready(db: str) -> None:
    async with _role(db, *_SAVER_GRANTS) as (_, uri):
        await _save_and_load(uri, "t")
        assert (await _status(uri)).failures == ()


@pytest.mark.parametrize(
    ("name", "privilege"),
    [(n, p) for n, ps in _NEEDED_PRIVILEGES.items() for p in ps],
)
async def test_a_role_that_cannot_save_is_a_failure_whose_statement_repairs_it(
    db: str, name: str, privilege: LiteralString
) -> None:
    kind = sql.SQL("SEQUENCE" if privilege == "USAGE" else "TABLE")
    async with _role(db, *_SAVER_GRANTS) as (role, uri):
        await execute(
            db,
            sql.SQL("REVOKE {} ON {} {} FROM {}").format(
                sql.SQL(privilege), kind, sql.Identifier(name), sql.Identifier(role)
            ),
        )
        with pytest.raises(InsufficientPrivilege):
            await _save_and_load(uri, "t")

        (finding,) = (await _status(uri)).failures
        assert (finding.code, finding.name) == ("privilege_missing", name)
        await execute(db, finding.message.rpartition("run ")[2])  # pyright: ignore[reportArgumentType]

        assert (await _status(uri)).failures == ()
        await _save_and_load(uri, "t2")


async def test_a_setup_that_ends_between_two_reads_of_the_catalog(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The role then lacks privileges on a table that was not there a moment before."""
    await _migrate_to(fresh_db, len(_migrations.MIGRATIONS), 4)
    real = AsyncCursor.execute

    async def execute_after_setup(cur: Any, query: Any, *args: Any, **kw: Any) -> Any:
        if is_statement(query, _MISSING_PRIVILEGES_SQL):
            async with AsyncOpenPostgresCheckpointer.from_conn_string(
                fresh_db
            ) as owner:
                await owner.setup()
        return await real(cur, query, *args, **kw)

    async with _role(fresh_db, "INSERT ON checkpoints") as (_, uri):
        monkeypatch.setattr(AsyncCursor, "execute", execute_after_setup)
        status = await _status(uri)

    assert ("privilege_missing", "opc_thread_head") in _found(status.failures)
    assert "opc_thread_head" not in {t.name for t in status.tables}


async def test_a_partitioned_tables_rows_and_sizes_are_its_partitions(db: str) -> None:
    await partition(db, "checkpoints")
    await partition(db, "checkpoint_writes")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await grow(saver, "t", 5)
    await execute(db, "ANALYZE")

    tables = {t.name: t for t in (await _status(db)).tables}

    split = tables["checkpoints"]
    assert split.estimated_rows == 5
    assert split.table_bytes > 0
    assert await fetch(
        db,
        """SELECT sum(pg_total_relation_size(relid))::bigint
           FROM pg_partition_tree('checkpoints')""",
    ) == [(split.table_bytes + split.index_bytes + split.toast_bytes,)]
    assert tables["checkpoint_writes"].estimated_rows == 0


async def test_the_statement_for_a_partitioned_tables_index_works_there(
    db: str,
) -> None:
    await partition(db, "checkpoints")  # which gives its indexes other names
    (finding,) = (await _status(db)).failures
    assert finding.name == "opc_checkpoints_root_latest"
    assert "blocks writes" in finding.message
    # as on the table it replaced, if that is kept
    await execute(db, "CREATE INDEX opc_checkpoints_root_latest ON opc_migrations (v)")
    with pytest.raises(DuplicateTable):
        await _repair(db, finding)
    await execute(db, "DROP INDEX opc_checkpoints_root_latest")
    await _repair(db, finding)
    assert (await _status(db)).ok


async def test_an_index_that_a_partition_lacks_is_built_there_and_attached(
    db: str,
) -> None:
    """``REINDEX`` succeeds on it and leaves it invalid."""
    await partition(db, "checkpoints")
    columns = "(checkpoint_id DESC, thread_id DESC) WHERE checkpoint_ns = ''"
    await execute(
        db,
        f"CREATE INDEX opc_checkpoints_root_latest ON ONLY checkpoints {columns}",
    )
    for i in ("0", "1", "2", "3"):
        (finding,) = (await _status(db)).failures
        assert finding.code == "index_invalid"
        _, _, attach = finding.message.partition("and run ")
        await execute(
            db, f"CREATE INDEX CONCURRENTLY latest_{i} ON checkpoints_{i} {columns}"
        )
        await execute(db, attach.replace(" for each", f" latest_{i}"))  # pyright: ignore[reportArgumentType]
    assert (await _status(db)).ok


async def test_a_dict_row_pool_and_one_without_autocommit(db: str) -> None:
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, kwargs={"autocommit": True, "row_factory": dict_row}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        assert await aget_status(saver) == await _status(db)
    pool = AsyncConnectionPool(db, open=False)
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        with pytest.raises(PoolConfigError):
            await aget_status(saver)


async def test_the_sync_twin(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        status = get_status(saver)
    assert status == await _status(db)


async def test_opc_status_exits_1_only_when_a_check_fails(db: str) -> None:
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    ready = run_opc("status", db)
    assert ready.returncode == 0, ready.stderr
    assert ready.stdout.startswith("Ready for this version.\n")
    assert "note: rehydrate turned patching off at " in ready.stdout
    assert f"{HOME}.checkpoint_blobs" in ready.stdout
    assert "row bytes" in ready.stdout

    await execute(db, "DELETE FROM opc_migrations WHERE v > 3")
    behind = run_opc("status", db)
    assert behind.returncode == 1
    assert behind.stderr == ""
    assert behind.stdout.startswith("Not ready for this version.\n")
    assert "FAIL: opc_migrations records version 3" in behind.stdout

    as_json = run_opc("status", db, "--json")
    assert as_json.returncode == 1
    report = json.loads(as_json.stdout)
    assert report == json.loads(json.dumps((await _status(db)).to_dict()))
    assert report["ok"] is False
    assert [f["code"] for f in report["failures"]] == ["ledger_behind"]


async def test_opc_status_on_an_empty_database(fresh_db: str) -> None:
    proc = run_opc("status", fresh_db)
    assert proc.returncode == 1
    assert "checkpoint_migrations: none (needs " in proc.stdout
    assert "row bytes" not in proc.stdout
