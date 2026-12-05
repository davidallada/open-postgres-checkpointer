"""Rig smoke test: the throwaway Postgres container is reachable and version-sane.

When the version matrix asks for a major (``OPC_POSTGRES_VERSION``), the server that
started must be that major; otherwise any major the matrix covers (15 or later).
"""

from __future__ import annotations

import os

import pytest
from psycopg import AsyncConnection

pytestmark = pytest.mark.integration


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
