# pyright: reportPrivateUsage=false
"""``setup()`` when the ``search_path`` names more than one schema and the tables are not
all in its first one: the default path is ``"$user", public``, and a schema per tenant is
usually followed by ``public``. ``test_pool.py`` covers a path of one schema.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import InsufficientPrivilege
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _migrations
from open_postgres_checkpointer._errors import MigrationError

from ._lifecycle import (
    all_read_back,
    config,
    execute,
    fetch,
    grow,
    opc_ledger,
    put_values,
)
from .test_setup import _migrate_to

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

pytestmark = pytest.mark.integration

_UPSTREAMS = {
    "checkpoint_blobs",
    "checkpoint_migrations",
    "checkpoint_writes",
    "checkpoints",
}
_ALL = _UPSTREAMS | {
    "opc_blob_patch",
    "opc_migrations",
    "opc_patching_off",
    "opc_thread_head",
}


async def _boot(uri: str) -> None:
    """What a replica does at startup (docs/adoption.md, "In a web service")."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.setup()


async def _tables(uri: str) -> dict[str, set[str]]:
    """The names of the tables in each schema that has any."""
    rows = await fetch(
        uri,
        """SELECT schemaname, array_agg(tablename::text) FROM pg_tables
           WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
           GROUP BY schemaname""",
    )
    return {schema: set(tables) for schema, tables in rows}


async def _upstream_database(uri: str) -> None:
    """Upstream's tables holding one thread ``t``, in the first schema of ``uri``'s path."""
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        await upstream.setup()
        await put_values(upstream, "t", "c1", {"m": ["hello"]})


async def _assert_reads_upstreams_thread(uri: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        read = await saver.aget_tuple(config("t"))
    assert read is not None
    assert read.checkpoint["channel_values"] == {"m": ["hello"]}


@pytest.fixture
async def app_uri(fresh_db: str) -> str:
    """``fresh_db`` through a ``search_path`` whose first schema, ``app``, is empty."""
    await execute(fresh_db, "CREATE SCHEMA app")
    return make_conninfo(fresh_db, options="-c search_path=app,public")


async def test_adopting_upstreams_tables_in_a_later_schema_keeps_its_threads(
    fresh_db: str, app_uri: str
) -> None:
    await _upstream_database(fresh_db)

    await _boot(app_uri)
    await _boot(app_uri)

    await _assert_reads_upstreams_thread(app_uri)


async def test_adopting_on_the_default_path_keeps_upstreams_view(fresh_db: str) -> None:
    """The default path, for a role that got a schema of its own after upstream's tables
    were made in ``public``. ``setup()`` alone, no thread written: upstream still reads."""
    await _upstream_database(fresh_db)
    await execute(fresh_db, "CREATE SCHEMA AUTHORIZATION CURRENT_USER")

    await _boot(fresh_db)
    await _boot(fresh_db)

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        read = await upstream.aget_tuple(config("t"))
    assert read is not None
    assert read.checkpoint["channel_values"] == {"m": ["hello"]}


async def test_a_later_migration_keeps_the_threads_of_tables_in_a_later_schema(
    fresh_db: str, app_uri: str
) -> None:
    await _boot(fresh_db)
    await _boot(app_uri)  # already current: it uses the tables in public
    async with AsyncOpenPostgresCheckpointer.from_conn_string(app_uri) as saver:
        await grow(saver, "t", 3)
    # what an upgrade to a release with one more migration finds
    await execute(
        fresh_db, "DELETE FROM opc_migrations WHERE v = %s", (_migrations.OPC_HEAD,)
    )

    await _boot(app_uri)
    await _boot(app_uri)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(app_uri) as saver:
        assert await all_read_back(saver, "t") == 3


@pytest.fixture
async def tenant_uri(fresh_db: str, app_uri: str) -> str:
    """``app_uri`` where ``app`` holds upstream's own tables and ``public`` a database of
    ours, each with a thread ``t``; our ``setup()`` has run on both."""
    async with AsyncPostgresSaver.from_conn_string(app_uri) as upstream:
        await upstream.setup()
        await put_values(upstream, "t", "c00", {"m": ["hello"]})
    await _boot(fresh_db)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await grow(saver, "t", 1)
    await _boot(app_uri)
    return app_uri


async def test_a_delete_in_one_schema_keeps_the_other_schemas_head_row(
    fresh_db: str, tenant_uri: str
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(tenant_uri) as tenant:
        await tenant.adelete_thread("t")

    # without it the thread in public never expires, and its run in flight is refused
    assert await fetch(fresh_db, "SELECT thread_id FROM public.opc_thread_head") == [
        ("t",)
    ]


async def test_a_schema_adopted_beside_ours_in_public_stores_patches(
    tenant_uri: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(tenant_uri) as tenant:
        await grow(tenant, "new", 4)
        stats = tenant.stats()

    assert (stats.patch_writes, stats.fk_retries) == (3, 0)


def _statements_of_setup(upstream_head: int, opc_head: int) -> Iterator[Any]:
    """Every statement ``setup()`` sends, with its parameters, to a database at these heads
    (-1: not even the ledger) whose tables are all where the path creates them, except the
    look for them: what it sent before it looked for schemas at all."""

    def apply(*statement: Any) -> Iterator[Any]:
        yield ("SET LOCAL lock_timeout = '1s'", None)
        yield statement

    heads = [
        ("SELECT max(v) FROM checkpoint_migrations", None),
        ("SELECT max(v) FROM opc_migrations", None),
    ]
    yield from heads
    if (upstream_head, opc_head) == (_migrations.HEAD, _migrations.OPC_HEAD):
        return
    yield (
        "SELECT name, current_setting(name, true) FROM unnest(%s::text[]) AS name",
        (["statement_timeout", "lock_timeout", "transaction_timeout"],),
    )
    yield ("SELECT pg_try_advisory_lock(%s)", (_migrations._LOCK_KEY,))
    yield from apply(_migrations.MIGRATIONS[0], None)
    yield from apply(_migrations.OPC_MIGRATIONS[0], None)
    yield from heads
    record_upstreams = "INSERT INTO checkpoint_migrations (v) VALUES (%s)"
    record_ours = "INSERT INTO opc_migrations (v) VALUES (%s)"
    for record, migrations, head in (
        (record_upstreams, _migrations.MIGRATIONS, upstream_head),
        (record_ours, _migrations.OPC_MIGRATIONS, opc_head),
    ):
        for v, migration in enumerate(migrations):
            if v <= head:
                continue
            if "INDEX CONCURRENTLY" in migration:
                index = migration.split("IF NOT EXISTS")[1].split()[0]
                yield (
                    """SELECT NOT indisvalid, pg_get_indexdef(indexrelid)
               FROM pg_index
               WHERE indexrelid = to_regclass(%s)""",
                    (index,),
                )
                yield (migration, None)
            else:
                yield from apply(migration, None)
            yield from apply(record, (v,))
    yield ("SELECT pg_advisory_unlock(%s)", (_migrations._LOCK_KEY,))


@pytest.mark.parametrize("path", ["public", 'missing,"$user",public,app'])
@pytest.mark.parametrize(
    ("upstream_head", "opc_head"),
    [
        (-1, -1),
        (_migrations.HEAD, -1),
        (_migrations.HEAD, _migrations.OPC_HEAD - 1),
        (_migrations.HEAD, _migrations.OPC_HEAD),
    ],
    ids=["new", "upstreams", "behind", "current"],
)
async def test_tables_in_the_first_schema_get_the_statements_they_always_got(
    fresh_db: str, path: str, upstream_head: int, opc_head: int
) -> None:
    await execute(fresh_db, "CREATE SCHEMA app")
    await _migrate_to(fresh_db, upstream_head + 1, opc_head + 1)
    sent: list[Any] = []

    class _Recording(AsyncCursor[Any]):
        async def execute(self, query: Any, params: Any = None, **kwargs: Any) -> Any:
            sent.append((query, params))
            return await super().execute(query, params, **kwargs)

    async with await AsyncConnection.connect(
        fresh_db,
        autocommit=True,
        options=f"-c search_path={path}",
        cursor_factory=_Recording,
    ) as conn:
        await _migrations.migrate(conn)

    looks = [s for s in sent if s[0] == _migrations._FIND_SQL]
    # before the ledgers are read, and once more under the lock when there is work to do
    assert len(looks) == (1 if opc_head == _migrations.OPC_HEAD else 2)
    assert [s for s in sent if s not in looks] == list(
        _statements_of_setup(upstream_head, opc_head)
    )
    assert await _tables(fresh_db) == {"public": _ALL}


@pytest.mark.parametrize(
    "path",
    [
        'missing,"$user",first,"My App"',
        '"$user","My App"',
        '"My App",first',
    ],
)
async def test_adopting_finds_upstreams_tables_in_a_quoted_schema(
    fresh_db: str, path: str
) -> None:
    """Beside a missing schema and, in the first case, the role's own and an empty one."""
    await execute(
        fresh_db,
        'CREATE SCHEMA first; CREATE SCHEMA "My App"; CREATE SCHEMA AUTHORIZATION CURRENT_USER',
    )
    await _upstream_database(
        make_conninfo(fresh_db, options='-csearch_path="My\\ App"')
    )
    uri = make_conninfo(
        fresh_db, options=f"-csearch_path={path.replace(' ', chr(92) + ' ')}"
    )

    await _boot(uri)
    await _boot(uri)

    assert await _tables(fresh_db) == {"My App": _ALL}
    await _assert_reads_upstreams_thread(uri)


async def test_concurrent_setups_adopt_the_tables_of_a_later_schema_once(
    fresh_db: str, app_uri: str
) -> None:
    await _upstream_database(fresh_db)

    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(app_uri) as through_app,
        AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as direct,
    ):
        await asyncio.gather(
            *(saver.setup() for saver in (through_app, direct) for _ in range(3))
        )

    assert await _tables(fresh_db) == {"public": _ALL}
    assert await opc_ledger(fresh_db) == list(range(_migrations.OPC_HEAD + 1))
    await _assert_reads_upstreams_thread(app_uri)


async def test_setup_keeps_a_search_path_a_pool_set_on_its_connection(
    fresh_db: str, app_uri: str
) -> None:
    """The path is the session's own here, not the connection string's, so RESET would lose
    it; the next user of the connection still needs it, after a setup() that failed too."""
    await _upstream_database(fresh_db)

    async def configure(conn: AsyncConnection[Any]) -> None:
        await conn.execute("SET search_path TO app, public")

    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        fresh_db,
        min_size=1,
        max_size=1,
        kwargs={"autocommit": True},
        configure=configure,
        open=False,
    )

    async def path() -> Any:
        async with pool.connection() as conn:
            return await (
                await conn.execute(
                    "SELECT pg_backend_pid(), current_setting('search_path')"
                )
            ).fetchone()

    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        before = await path()
        # no key for our side table's foreign key to reference: a migration fails midway
        await execute(
            fresh_db,
            "ALTER TABLE checkpoint_blobs RENAME CONSTRAINT checkpoint_blobs_pkey TO k;"
            + "ALTER TABLE checkpoint_blobs DROP CONSTRAINT k",
        )
        with pytest.raises(Exception, match="no primary key"):
            await saver.setup()
        assert await path() == before
        await execute(
            fresh_db,
            "ALTER TABLE checkpoint_blobs ADD CONSTRAINT checkpoint_blobs_pkey "
            + "PRIMARY KEY (thread_id, checkpoint_ns, channel, version)",
        )

        await saver.setup()
        assert await path() == before
        assert before[1] == "app, public"

    assert await _tables(fresh_db) == {"public": _ALL}


@pytest.fixture
async def role_uri(fresh_db: str, app_uri: str) -> AsyncIterator[str]:
    """``app_uri`` as a role that may use both schemas and create in neither, and owns
    upstream's tables, which are in ``public``."""
    await _upstream_database(fresh_db)
    role = f"app_{uuid.uuid4().hex[:12]}"
    name = sql.Identifier(role)
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as owner:
        await owner.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD 'pw'").format(name))
        try:
            # PG 15+ withholds it from PUBLIC already
            await owner.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            await owner.execute(
                sql.SQL("GRANT USAGE ON SCHEMA app, public TO {}").format(name)
            )
            for table in sorted(_UPSTREAMS):
                await owner.execute(
                    sql.SQL("ALTER TABLE {} OWNER TO {}").format(
                        sql.Identifier(table), name
                    )
                )
            yield make_conninfo(app_uri, user=role, password="pw")
        finally:
            await owner.execute(sql.SQL("DROP OWNED BY {}").format(name))
            await owner.execute(sql.SQL("DROP ROLE {}").format(name))


async def _grant_create(uri: str, schema: str, role_uri: str) -> None:
    ((role,),) = await fetch(role_uri, "SELECT current_user::text")
    await execute(
        uri,
        sql.SQL("GRANT CREATE ON SCHEMA {} TO {}").format(
            sql.Identifier(schema), sql.Identifier(role)
        ),
    )


async def test_adopting_needs_create_only_on_the_schema_of_the_tables(
    fresh_db: str, role_uri: str
) -> None:
    await _grant_create(fresh_db, "public", role_uri)

    await _boot(role_uri)

    assert await _tables(fresh_db) == {"public": _ALL}
    await _assert_reads_upstreams_thread(role_uri)


async def test_create_on_the_first_schema_alone_makes_no_second_set_of_tables(
    fresh_db: str, role_uri: str
) -> None:
    await _grant_create(fresh_db, "app", role_uri)

    with pytest.raises(InsufficientPrivilege, match="public"):
        await _boot(role_uri)

    assert await _tables(fresh_db) == {"public": _UPSTREAMS}


async def _first_tables_only(fresh_db: str, app_uri: str) -> None:
    """What a setup() stopped after two of its tables leaves in ``app``, with every table
    of upstream's in ``public``."""
    await _upstream_database(fresh_db)
    await _migrate_to(app_uri, 2, 0)


async def _upstreams_tables_moved(fresh_db: str, app_uri: str) -> None:
    """A database of ours, one migration behind, of which only upstream's tables moved."""
    await _migrate_to(fresh_db, _migrations.HEAD + 1, _migrations.OPC_HEAD)
    for table in sorted(_UPSTREAMS):
        await execute(
            app_uri,
            sql.SQL("ALTER TABLE {} SET SCHEMA app").format(sql.Identifier(table)),
        )


@pytest.mark.parametrize("split", [_first_tables_only, _upstreams_tables_moved])
async def test_setup_refuses_to_migrate_tables_split_over_two_schemas(
    fresh_db: str, app_uri: str, split: Any
) -> None:
    await split(fresh_db, app_uri)
    before = await _tables(fresh_db)
    assert set(before) == {"app", "public"}

    async with AsyncOpenPostgresCheckpointer.from_conn_string(app_uri) as saver:
        with pytest.raises(MigrationError) as refused:
            await saver.setup()

        assert await _tables(fresh_db) == before
        # its connection is still open in the pool, and holds no lock
        assert await fetch(
            fresh_db, "SELECT pg_try_advisory_lock(%s)", (_migrations._LOCK_KEY,)
        ) == [(True,)]
    message = str(refused.value)
    assert "checkpoint_migrations, checkpoints" in message
    assert "in schema 'app'; " in message
    assert "in schema 'public'" in message
    assert "SET SCHEMA" in message


async def test_a_current_database_spread_over_two_schemas_still_boots(
    fresh_db: str, app_uri: str
) -> None:
    """Every name is found once, so it works and has nothing to migrate: moving our tables
    out of the way by hand must not turn into a refusal at the next start."""
    await _boot(fresh_db)
    await execute(
        fresh_db,
        """ALTER TABLE opc_migrations SET SCHEMA app;
           ALTER TABLE opc_blob_patch SET SCHEMA app;
           ALTER TABLE opc_thread_head SET SCHEMA app""",
    )
    before = await _tables(fresh_db)

    await _boot(app_uri)

    assert await _tables(fresh_db) == before
    async with AsyncOpenPostgresCheckpointer.from_conn_string(app_uri) as saver:
        await grow(saver, "t", 3)
        assert await all_read_back(saver, "t") == 3


async def test_upgrading_a_schema_keeps_the_listing_index_of_the_one_behind_it(
    fresh_db: str, app_uri: str
) -> None:
    """``setup()`` drops a listing index of the old one-column shape before building the new
    one: the ``app`` it upgrades has none yet, and the path then finds public's."""
    before_v8 = 8
    await _migrate_to(app_uri, _migrations.HEAD + 1, before_v8)
    await _migrate_to(fresh_db, _migrations.HEAD + 1, before_v8)
    await execute(
        fresh_db,
        """CREATE INDEX opc_checkpoints_root_latest ON public.checkpoints (checkpoint_id)
           WHERE checkpoint_ns = ''""",
    )
    indexes = """SELECT schemaname::text, indexdef LIKE '%(checkpoint_id DESC, thread_id DESC)%'
                 FROM pg_indexes WHERE indexname = 'opc_checkpoints_root_latest'
                 ORDER BY schemaname"""

    await _boot(app_uri)
    assert await fetch(fresh_db, indexes) == [("app", True), ("public", False)]

    await _boot(fresh_db)
    assert await fetch(fresh_db, indexes) == [("app", True), ("public", True)]
