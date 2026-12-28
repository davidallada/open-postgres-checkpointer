# pyright: reportPrivateUsage=false
"""The integration suite with ``schema=`` on: ``OPC_TEST_SCHEMA=1 pytest -m integration``.

Every test database keeps its tables in ``SCHEMA``. The tests' own SQL and upstream's saver
find them there through the database's default ``search_path``. This package must not: it gets
``SCHEMA`` as ``schema=``, and each connection it gives to ``in_schema`` a ``search_path`` that
finds no table. A statement that names a table without its schema then fails, also one of a later
change. That it gives all of them is checked in ``tests/test_schema_unit.py``.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Final, get_origin

import pytest
from psycopg import AsyncConnection, AsyncCursor, AsyncServerCursor, sql
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import _connection, _schema
from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterator

ON: Final = os.environ.get("OPC_TEST_SCHEMA") == "1"
SCHEMA: Final = 'Tenant "7"\'s 100%s'
#: The schema of the tests' tables, in this mode or not, and how ``format('%I')`` writes it.
HOME: Final = SCHEMA if ON else "public"
SHOWN: Final = _schema.quoted(SCHEMA) if ON else "public"
#: What this package puts before a table's name. A query on the statements the server shows
#: takes it out with ``replace``, which does nothing for an empty string.
PREFIX: Final = f"{SHOWN}." if ON else ""
#: For the server: tests look for a word in the statements it shows, which it cuts at 1,024
#: bytes, and a schema's name makes them longer.
SERVER_ARGS: Final = ["-c", "track_activity_query_size=16384"] if ON else []
# `sweep_hook` holds only the `now()` that test_sweep.py puts there; most databases have none.
_NOWHERE: Final = "sweep_hook, pg_catalog"

skip_if_on = pytest.mark.skipif(
    ON, reason="about the search_path, which a saver with schema= does not use"
)


def sent(statement: str) -> str:
    """``statement`` as psycopg gets it from this package."""
    if not ON:
        return statement
    return _schema._parsed(statement, has_params=True).in_schema(SHOWN)


def cli(args: tuple[str, ...], env: dict[str, str] | None) -> Any:
    """The arguments and environment of an ``opc`` command, which :func:`patched` cannot
    reach."""
    if not ON:
        return args, env
    options = {"PGOPTIONS": f"-c search_path={_NOWHERE.replace(' ', '')}"}
    if "--schema" not in args:
        args = (*args, "--schema", SCHEMA)
    return args, {**(env or os.environ), **options}


async def prepare(uri: str) -> None:
    """Give a new database its schema, as the default of its later sessions."""
    if not ON:
        return
    schema = sql.Identifier(SCHEMA)
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(schema))
        name = sql.Identifier(conn.info.dbname)
        await conn.execute(
            sql.SQL("ALTER DATABASE {} SET search_path = {}").format(name, schema)
        )
        # as `public` is on a server of Postgres 14 and before, for the tests' own roles
        await conn.execute(sql.SQL("GRANT ALL ON SCHEMA {} TO public").format(schema))


def _send(conn: AsyncConnection[Any], statement: bytes) -> None:
    """``statement`` past psycopg, so that no test's cursor sees it. Not in a pipeline or
    while another statement runs, and without effect in an aborted transaction."""
    pgconn = conn.pgconn
    if (
        pgconn.transaction_status in (TransactionStatus.IDLE, TransactionStatus.INTRANS)
        and pgconn.pipeline_status == PipelineStatus.OFF
    ):
        pgconn.exec_(statement)


def patched() -> Iterator[None]:
    """For a session fixture: this package on ``SCHEMA``, and on no ``search_path``."""
    real_init: Any = AsyncOpenPostgresCheckpointer.__init__
    real_in_schema = _schema.in_schema
    real_putconn = AsyncConnectionPool.putconn
    real_held = _connection.HeldConnection.connection
    real_class = _schema._cursor_class

    def init(self: Any, *args: Any, schema: str | None = None, **kwargs: Any) -> None:
        real_init(self, *args, schema=SCHEMA if schema is None else schema, **kwargs)

    def in_schema(conn: AsyncConnection[Any], schema: str | None) -> Any:
        _send(conn, f"SET search_path = {_NOWHERE}".encode())
        return real_in_schema(conn, SCHEMA if schema is None else schema)

    def cursor_class(factory: type[Any], raw: type[Any]) -> type[Any]:
        """A test's own cursor class before ours: it looks for statements as they are
        written."""
        if get_origin(factory) or factory in (AsyncCursor, AsyncServerCursor):
            return real_class(factory, raw)
        return type("AsyncSchemaCursor", (factory, _schema._SchemaCursor, raw), {})

    def set_on_connection(wrapped: Any, name: str, value: Any) -> None:
        """For a test that gives a connection its own cursor class once this package has
        it."""
        target = wrapped._conn if name == "cursor_factory" else wrapped
        object.__setattr__(target, name, value)

    async def putconn(self: Any, conn: AsyncConnection[Any]) -> None:
        _send(conn, b"RESET search_path")
        await real_putconn(self, conn)

    @asynccontextmanager
    async def held(self: Any, **kwargs: Any) -> AsyncGenerator[AsyncConnection[Any]]:
        async with real_held(self, **kwargs) as conn:
            try:
                yield conn
            finally:
                _send(conn, b"RESET search_path")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(AsyncOpenPostgresCheckpointer, "__init__", init)
        patch.setattr(_schema, "in_schema", in_schema)
        patch.setattr(_schema, "_cursor_class", cursor_class)
        patch.setattr(_schema._SchemaConnection, "__setattr__", set_on_connection)
        patch.setattr(AsyncConnectionPool, "putconn", putconn)
        patch.setattr(_connection.HeldConnection, "connection", held)
        yield
