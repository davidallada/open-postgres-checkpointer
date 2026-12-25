"""Our vendored migration list is upstream's, verbatim.

The weekly upstream-drift workflow installs the newest ``langgraph-checkpoint-postgres``;
a release that adds or edits a migration fails here, which is the signal to vendor it
before this saver accepts a database carrying it (docs/architecture.md §10, limit 2).
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, MagicMock

from langgraph.checkpoint.postgres.base import BasePostgresSaver
from psycopg.errors import LockNotAvailable

from open_postgres_checkpointer import _migrations
from open_postgres_checkpointer._migrations import MIGRATIONS

if TYPE_CHECKING:
    import pytest
    from psycopg import AsyncConnection


def test_vendored_migrations_are_upstreams_verbatim() -> None:
    assert list(MIGRATIONS) == BasePostgresSaver.MIGRATIONS


async def test_migrate_logs_warning_when_retrying_on_table_lock(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    attempts = 0

    async def fake_apply(_conn: Any, statement: str, *_a: Any, **_kw: Any) -> None:
        nonlocal attempts
        if statement != _migrations.OPC_MIGRATIONS[-1]:
            return  # a ledger's own statement
        attempts += 1
        if attempts == 1:
            raise LockNotAvailable("canceling statement due to lock timeout")

    class _FakeCursor:
        async def __aenter__(self) -> _FakeCursor:
            return self

        async def __aexit__(self, *_a: Any) -> None:
            return None

        async def execute(self, *_a: Any) -> None:
            return None

        async def fetchone(self) -> tuple[bool]:
            return (True,)

        async def fetchall(self) -> list[tuple[str, str]]:
            return []  # no timeout to clear

    class _FakeConn:
        closed = False
        info = MagicMock()

        def cursor(self, **_kwargs: Any) -> _FakeCursor:
            return _FakeCursor()

        async def execute(self, *_a: Any) -> _FakeCursor:
            return _FakeCursor()

    heads = iter(
        [
            _migrations.HEAD,  # initial upstream check
            _migrations.OPC_HEAD - 1,  # initial opc check (behind by 1)
            _migrations.HEAD,  # pass 1 upstream
            _migrations.OPC_HEAD - 1,  # pass 1 opc -> raises LockNotAvailable
            _migrations.HEAD,  # pass 2 upstream
            _migrations.OPC_HEAD - 1,  # pass 2 opc -> succeeds
        ]
    )

    async def fake_recorded_head(*_args: Any) -> int:
        return next(heads)

    monkeypatch.setattr(_migrations, "_recorded_head", fake_recorded_head)
    monkeypatch.setattr(_migrations, "_drop_if_invalid", AsyncMock())
    monkeypatch.setattr(_migrations, "_apply", fake_apply)
    monkeypatch.setattr(_migrations, "_LOCK_BUSY_PAUSE_S", 0.0)

    with caplog.at_level(logging.WARNING, logger=_migrations.__name__):
        await _migrations.migrate(cast("AsyncConnection[Any]", _FakeConn()))

    assert attempts == 2
    assert any("table lock" in rec.getMessage() for rec in caplog.records)
