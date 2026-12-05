"""Per-server-version facts the design leans on, probed on every version-matrix cell.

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


async def test_server_facts_captured(conn: AsyncConnection[Any]) -> None:
    """Record the server version and its TOAST compression default."""

    async def _show(name: str) -> Any:
        cur = await conn.execute(sql.SQL("SHOW {}").format(sql.Identifier(name)))
        row = await cur.fetchone()
        assert row is not None
        return row[0]

    version_num = await _show("server_version_num")
    compression = await _show("default_toast_compression")
    print(  # noqa: T201 — evidence side-channel, read with `pytest -s`
        f"[server-facts] server_version_num={version_num} default_toast_compression={compression}"
    )
    requested = os.environ.get("OPC_POSTGRES_VERSION", "")
    if requested:
        assert str(version_num).startswith(requested), (
            f"expected server_version_num to start with requested {requested!r}, got {version_num!r}"
        )
