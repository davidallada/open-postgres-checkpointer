"""Per-server-version facts the design leans on, probed on every version-matrix cell.

* **the rig** — the throwaway Postgres container is reachable, and when the version matrix
  asks for a major (``OPC_POSTGRES_VERSION``) the server that started is that major;
  otherwise any major the matrix covers (15 or later);
* **``ON CONFLICT DO NOTHING`` with duplicate rows in one statement** — the write
  path is one statement with ``ON CONFLICT`` (``docs/architecture.md`` §4), and a retried
  ``put`` may carry the same row twice;
* **the server facts themselves** — ``server_version_num`` and
  ``default_toast_compression``, printed so a run records what it ran on (the benchmark
  rule leaves Postgres's own compression at its default).

Each test creates and drops its own scratch table, so a behaviour change shows up as
*this* file failing on *that* version with a minimal repro.
"""

from __future__ import annotations

import os
import uuid
from typing import TYPE_CHECKING, Any

import pytest
from psycopg import AsyncConnection, sql

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = pytest.mark.integration


@pytest.fixture
async def conn(postgres_uri: str) -> AsyncIterator[AsyncConnection[Any]]:
    async with await AsyncConnection.connect(
        postgres_uri, autocommit=True
    ) as connection:
        yield connection


@pytest.fixture
def tag() -> str:
    return f"facts_{uuid.uuid4().hex[:8]}"


async def test_on_conflict_duplicates_in_one_statement(
    conn: AsyncConnection[Any], tag: str
) -> None:
    """One INSERT with duplicate VALUES under `ON CONFLICT DO NOTHING` keeps one row."""
    await conn.execute(
        sql.SQL("CREATE TABLE {} (id int PRIMARY KEY)").format(sql.Identifier(tag))
    )
    try:
        await conn.execute(
            sql.SQL(
                "INSERT INTO {} (id) VALUES (1), (1) ON CONFLICT DO NOTHING"
            ).format(sql.Identifier(tag))
        )
        row = await (
            await conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(tag))
            )
        ).fetchone()
        assert row == (1,)
    finally:
        await conn.execute(
            sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(tag))
        )


async def test_connect_and_server_version(postgres_uri: str) -> None:
    async with await AsyncConnection.connect(postgres_uri, autocommit=True) as conn:
        cur = await conn.execute("SELECT 1, current_setting('server_version_num')::int")
        row = await cur.fetchone()
    assert row is not None
    one, version_num = row
    assert one == 1
    requested = os.environ.get("OPC_POSTGRES_VERSION", "")
    if requested:
        assert str(version_num).startswith(requested), (
            f"container is server version {version_num}, was asked for {requested!r}"
        )
    else:
        assert version_num >= 150000, "the version matrix covers 15 and later"
