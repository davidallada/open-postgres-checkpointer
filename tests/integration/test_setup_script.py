"""``opc setup --print-sql``: the script applied to real Postgres with ``psql``, as a person
applies it."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection, sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from open_postgres_checkpointer import cli
from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer

from ._lifecycle import execute, login_role, schema_of
from .conftest import _new_database

if TYPE_CHECKING:
    from testcontainers.community.postgres import PostgresContainer

pytestmark = pytest.mark.integration


@pytest.fixture
def script(capsys: pytest.CaptureFixture[str]) -> str:
    cli.main(["setup", "--print-sql"])
    return capsys.readouterr().out


def _psql(container: PostgresContainer, uri: str, script: str) -> None:
    params = conninfo_to_dict(uri)
    code, output = container.get_wrapped_container().exec_run(
        [
            "sh",
            "-c",
            'printf %s "$1" | psql -X -v ON_ERROR_STOP=1 -U "$2" -d "$3"',
            "sh",
            script,
            str(params["user"]),
            str(params["dbname"]),
        ]
    )
    assert code == 0, output


async def test_the_script_builds_what_setup_builds(
    postgres_container: PostgresContainer,
    postgres_uri: str,
    fresh_db: str,
    script: str,
) -> None:
    _psql(postgres_container, fresh_db, script)

    async with _new_database(postgres_uri, "by_setup") as by_setup:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(by_setup) as saver:
            await saver.setup()
        assert await schema_of(fresh_db) == await schema_of(by_setup)


async def test_the_script_runs_again_on_a_database_it_set_up(
    postgres_container: PostgresContainer, fresh_db: str, script: str
) -> None:
    _psql(postgres_container, fresh_db, script)
    schema = await schema_of(fresh_db)

    _psql(postgres_container, fresh_db, script)

    assert await schema_of(fresh_db) == schema


async def test_the_script_adds_ours_to_a_database_upstream_set_up(
    postgres_container: PostgresContainer,
    postgres_uri: str,
    fresh_db: str,
    script: str,
) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()

    _psql(postgres_container, fresh_db, script)

    async with _new_database(postgres_uri, "by_setup") as by_setup:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(by_setup) as saver:
            await saver.setup()
        assert await schema_of(fresh_db) == await schema_of(by_setup)


async def test_setup_after_the_script_needs_no_right_to_create(
    postgres_container: PostgresContainer, fresh_db: str, script: str
) -> None:
    _psql(postgres_container, fresh_db, script)
    async with login_role(fresh_db, "app") as role:
        await execute(
            fresh_db,
            sql.SQL(
                "GRANT SELECT ON checkpoint_migrations, opc_migrations TO {}"
            ).format(sql.Identifier(role)),
        )
        uri = make_conninfo(fresh_db, user=role, password="pw")
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
            await saver.setup()


async def test_the_script_splits_into_single_statements_at_blank_lines(
    fresh_db: str, script: str
) -> None:
    """What docs/adoption.md tells a tool that sends one statement at a time."""
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        for statement in script.split(";\n\n"):
            # the extended protocol takes one command only
            await conn.execute(statement.encode(), prepare=True)
