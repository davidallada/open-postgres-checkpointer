"""The rehydrate command line reports failures as one line, not a traceback."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import psycopg
import pytest

from open_postgres_checkpointer import _patch
from open_postgres_checkpointer import rehydrate as rehydrate_module

from .conftest import exit_code, fails_with


@pytest.mark.parametrize(
    "error",
    [psycopg.OperationalError("boom"), OSError(24, "Too many open files")],
    ids=["database", "system"],
)
def test_cli_reports_an_error_without_a_traceback(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    error: Exception,
) -> None:
    monkeypatch.setattr(rehydrate_module, "rehydrate", fails_with(error))

    assert exit_code(rehydrate_module.main, ["dbname=x"]) == 1
    assert capsys.readouterr().err == f"rehydrate: {error}\n"


def test_cli_runs_on_the_loop_psycopg_needs(
    monkeypatch: pytest.MonkeyPatch, loops_made: list[asyncio.AbstractEventLoop]
) -> None:
    """On Windows the default loop is one psycopg's async connections refuse."""
    ran_on: list[asyncio.AbstractEventLoop] = []

    async def records_its_loop(
        *_args: object, **_kwargs: object
    ) -> rehydrate_module.RehydrateReport:
        ran_on.append(asyncio.get_running_loop())
        return rehydrate_module.RehydrateReport()

    monkeypatch.setattr(rehydrate_module, "rehydrate", records_its_loop)

    rehydrate_module.main(["dbname=x"])

    assert ran_on == loops_made


def test_cli_interrupted_exits_130_with_a_resume_note(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(rehydrate_module, "rehydrate", fails_with(KeyboardInterrupt()))

    assert exit_code(rehydrate_module.main, ["dbname=x"]) == 130
    assert "running rehydrate again" in capsys.readouterr().err


def test_cli_prints_wait_warnings_to_stderr(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def warns(
        *_args: object, **_kwargs: object
    ) -> rehydrate_module.RehydrateReport:
        rehydrate_module._log.warning("waiting on pid %d", 42)
        return rehydrate_module.RehydrateReport()

    monkeypatch.setattr(rehydrate_module, "rehydrate", warns)

    rehydrate_module.main(["dbname=x"])

    captured = capsys.readouterr()
    assert "rehydrate: waiting on pid 42" in captured.err


def test_rehydrate_drains_scanned_buffer_without_rescanning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = b"x" * 16_384
    enc = _patch.encode(
        "msgpack", raw, None, version="v1", config=_patch.DEFAULT_PATCH_CONFIG
    )
    head = enc.blob[:18]
    all_rows = [
        {
            "thread_id": "t",
            "checkpoint_ns": "",
            "channel": "ch",
            "version": f"v{i:04d}",
            "stored": len(enc.blob),
            "head": head,
            "base_version": None,
            "base_type": None,
            "base_stored": None,
            "base_head": None,
        }
        for i in range(6)
    ]

    scan_calls = 0

    async def fake_scan(
        _conn: Any, query: Any, first_block: int, _end_block: int
    ) -> list[dict[str, Any]]:
        nonlocal scan_calls
        scan_calls += 1
        if query != rehydrate_module._sql.REHYDRATE_FULL_COPIES_SQL or first_block:
            return []
        return list(all_rows)

    class _FakeConn:
        async def __aenter__(self) -> _FakeConn:
            return self

        async def __aexit__(self, *_a: Any) -> None:
            return None

        async def execute(self, *_a: Any) -> None:
            return None

        def cursor(self, **_kwargs: Any) -> Any:
            cur = MagicMock()
            cur.execute = AsyncMock()
            cur.fetchone = AsyncMock(return_value=(0, 0))
            context = MagicMock()
            context.__aenter__ = AsyncMock(return_value=cur)
            context.__aexit__ = AsyncMock(return_value=None)
            return context

    monkeypatch.setattr(rehydrate_module, "_scan", fake_scan)
    two_scans = AsyncMock(return_value=range(0, 300, 256))
    monkeypatch.setattr(rehydrate_module, "_blocks", two_scans)
    monkeypatch.setattr(rehydrate_module, "_rewrite", AsyncMock())
    monkeypatch.setattr(rehydrate_module, "_wait_for_older_transactions", AsyncMock())
    monkeypatch.setattr(rehydrate_module, "check_head", AsyncMock())
    monkeypatch.setattr(
        rehydrate_module.AsyncConnection, "connect", AsyncMock(return_value=_FakeConn())
    )

    report = asyncio.run(
        rehydrate_module.rehydrate("postgresql://fake", batch_bytes=32_768)
    )

    assert report.batches == 3
    assert report.full_copies == 6
    assert report.rewritten_bytes == 6 * 16_384
    assert scan_calls == 3 * 2  # patches, full copies and writes, two block ranges each


@pytest.mark.parametrize(
    ("argv", "called_with"),
    [
        (["--dry-run"], ("", rehydrate_module.DEFAULT_BATCH_BYTES, True, None)),
        (["--batch-bytes", "4096"], ("", 4096, False, None)),
        (
            ["--schema", "tenant_a"],
            ("", rehydrate_module.DEFAULT_BATCH_BYTES, False, "tenant_a"),
        ),
    ],
    ids=["dry-run", "batch-bytes", "schema"],
)
def test_cli_passes_its_options_on_and_conninfo_defaults_to_empty(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    called_with: tuple[str, int, bool, str | None],
) -> None:
    seen: list[tuple[str, int, bool, str | None]] = []

    async def fake_rehydrate(
        conn_string: str = "",
        *,
        batch_bytes: int = rehydrate_module.DEFAULT_BATCH_BYTES,
        dry_run: bool = False,
        conn_kwargs: object = None,
        schema: str | None = None,
    ) -> rehydrate_module.RehydrateReport:
        seen.append((conn_string, batch_bytes, dry_run, schema))
        return rehydrate_module.RehydrateReport()

    monkeypatch.setattr(rehydrate_module, "rehydrate", fake_rehydrate)

    rehydrate_module.main(argv)

    assert seen == [called_with]


def test_rehydrate_forwards_conn_kwargs_and_rejects_autocommit_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from open_postgres_checkpointer import PoolConfigError

    connect_kwargs: list[dict[str, Any]] = []

    class _FakeConn:
        async def __aenter__(self) -> _FakeConn:
            return self

        async def __aexit__(self, *_a: Any) -> None:
            return None

    async def fake_connect(_conninfo: str, **kwargs: Any) -> _FakeConn:
        connect_kwargs.append(kwargs)
        return _FakeConn()

    monkeypatch.setattr(rehydrate_module, "_blocks", AsyncMock(return_value=range(1)))
    monkeypatch.setattr(rehydrate_module, "_scan", AsyncMock(return_value=[]))
    monkeypatch.setattr(rehydrate_module, "check_head", AsyncMock())
    monkeypatch.setattr(
        rehydrate_module.AsyncConnection, "connect", staticmethod(fake_connect)
    )

    asyncio.run(
        rehydrate_module.rehydrate(
            "postgresql://fake",
            dry_run=True,
            conn_kwargs={"prepare_threshold": None, "application_name": "custom-rehyd"},
        )
    )
    assert connect_kwargs[-1]["prepare_threshold"] is None
    assert connect_kwargs[-1]["application_name"] == "custom-rehyd"
    assert connect_kwargs[-1]["autocommit"] is True

    with pytest.raises(PoolConfigError, match="autocommit"):
        asyncio.run(
            rehydrate_module.rehydrate(
                "postgresql://fake",
                dry_run=True,
                conn_kwargs={"autocommit": False},
            )
        )


def test_rehydrate_sync_forwards_its_arguments_and_returns_the_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[str, dict[str, Any]]] = []
    expected = rehydrate_module.RehydrateReport(patches=2, stored_bytes=100)

    async def fake_rehydrate(
        conn_string: str, **kwargs: Any
    ) -> rehydrate_module.RehydrateReport:
        seen.append((conn_string, kwargs))
        return expected

    monkeypatch.setattr(rehydrate_module, "rehydrate", fake_rehydrate)
    arguments: dict[str, Any] = {
        "batch_bytes": 4096,
        "dry_run": True,
        "conn_kwargs": {"application_name": "sync-rehyd"},
        "schema": "tenant_a",
    }

    report = rehydrate_module.rehydrate_sync("postgresql://fake", **arguments)

    assert report == expected
    assert seen == [("postgresql://fake", arguments)]


async def test_rehydrate_sync_refuses_running_event_loop() -> None:
    with pytest.raises(RuntimeError, match="running event loop"):
        rehydrate_module.rehydrate_sync("postgresql://fake", dry_run=True)


async def test_rehydrate_refuses_non_positive_batch_bytes() -> None:
    """Refused before connecting: the conninfo names no server."""
    for bad in (0, -1):
        with pytest.raises(ValueError, match="batch_bytes"):
            await rehydrate_module.rehydrate("dbname=x", batch_bytes=bad)
    assert exit_code(rehydrate_module.main, ["dbname=x", "--batch-bytes", "0"]) == 2
