"""The rehydrate command line reports failures as one line, not a traceback."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import psycopg
import pytest

from open_postgres_checkpointer import _patch
from open_postgres_checkpointer import rehydrate as rehydrate_module


def _fails_with(error: BaseException) -> object:
    async def rehydrate(*_args: object, **_kwargs: object) -> None:
        raise error

    return rehydrate


def test_cli_reports_a_database_error_without_a_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        rehydrate_module, "rehydrate", _fails_with(psycopg.OperationalError("boom"))
    )

    with pytest.raises(SystemExit) as raised:
        rehydrate_module.main(["dbname=x"])

    assert raised.value.code == 1
    assert capsys.readouterr().err.startswith("rehydrate: boom")


def test_cli_runs_on_the_loop_psycopg_needs(monkeypatch: pytest.MonkeyPatch) -> None:
    """On Windows the default loop is one psycopg's async connections refuse."""
    made: list[asyncio.AbstractEventLoop] = []
    ran_on: list[asyncio.AbstractEventLoop] = []

    def factory() -> asyncio.AbstractEventLoop:
        made.append(asyncio.new_event_loop())
        return made[-1]

    async def records_its_loop(
        *_args: object, **_kwargs: object
    ) -> rehydrate_module.RehydrateReport:
        ran_on.append(asyncio.get_running_loop())
        return rehydrate_module.RehydrateReport()

    monkeypatch.setattr(rehydrate_module._connection, "new_event_loop", factory)
    monkeypatch.setattr(rehydrate_module, "rehydrate", records_its_loop)

    rehydrate_module.main(["dbname=x"])

    assert ran_on == made


def test_cli_interrupted_exits_130_with_a_resume_note(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(rehydrate_module, "rehydrate", _fails_with(KeyboardInterrupt()))

    with pytest.raises(SystemExit) as raised:
        rehydrate_module.main(["dbname=x"])

    assert raised.value.code == 130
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
        _conn: Any, query: Any, _after_sql: Any, last_key: Any
    ) -> list[dict[str, Any]]:
        nonlocal scan_calls
        scan_calls += 1
        if query != rehydrate_module._sql.REHYDRATE_FULL_COPIES_SQL:
            return []
        if last_key is None:
            return list(all_rows)
        idx = int(last_key[3][1:]) + 1
        return list(all_rows[idx:])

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
    monkeypatch.setattr(rehydrate_module, "_rewrite", AsyncMock())
    monkeypatch.setattr(rehydrate_module, "_turn_patching_off", AsyncMock())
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
    # 1 empty patches scan + 2 full_copies scans (initial page + trailing empty) + 1 empty writes scan
    assert scan_calls == 4


@pytest.mark.parametrize(
    ("argv", "called_with"),
    [
        (["--dry-run"], ("", rehydrate_module.DEFAULT_BATCH_BYTES, True)),
        (["--batch-bytes", "4096"], ("", 4096, False)),
    ],
    ids=["dry-run", "batch-bytes"],
)
def test_cli_passes_its_options_on_and_conninfo_defaults_to_empty(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    called_with: tuple[str, int, bool],
) -> None:
    seen: list[tuple[str, int, bool]] = []

    async def fake_rehydrate(
        conn_string: str = "",
        *,
        batch_bytes: int = rehydrate_module.DEFAULT_BATCH_BYTES,
        dry_run: bool = False,
        conn_kwargs: object = None,
    ) -> rehydrate_module.RehydrateReport:
        seen.append((conn_string, batch_bytes, dry_run))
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

    monkeypatch.setattr(rehydrate_module, "_scan", AsyncMock(return_value=[]))
    monkeypatch.setattr(rehydrate_module, "check_head", AsyncMock())
    monkeypatch.setattr(rehydrate_module, "_refuse_transcripts", AsyncMock())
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
    seen: list[tuple[str, int, bool, Any]] = []
    expected = rehydrate_module.RehydrateReport(patches=2, stored_bytes=100)

    async def fake_rehydrate(
        conn_string: str, *, batch_bytes: int, dry_run: bool, conn_kwargs: Any
    ) -> rehydrate_module.RehydrateReport:
        seen.append((conn_string, batch_bytes, dry_run, conn_kwargs))
        return expected

    monkeypatch.setattr(rehydrate_module, "rehydrate", fake_rehydrate)

    report = rehydrate_module.rehydrate_sync(
        "postgresql://fake",
        batch_bytes=4096,
        dry_run=True,
        conn_kwargs={"application_name": "sync-rehyd"},
    )

    assert report == expected
    assert seen == [
        ("postgresql://fake", 4096, True, {"application_name": "sync-rehyd"})
    ]


async def test_rehydrate_sync_refuses_running_event_loop() -> None:
    with pytest.raises(RuntimeError, match="running event loop"):
        rehydrate_module.rehydrate_sync("postgresql://fake", dry_run=True)


async def test_rehydrate_refuses_non_positive_batch_bytes() -> None:
    """Refused before connecting: the conninfo names no server."""
    for bad in (0, -1):
        with pytest.raises(ValueError, match="batch_bytes"):
            await rehydrate_module.rehydrate("dbname=x", batch_bytes=bad)
    with pytest.raises(SystemExit) as exited:
        rehydrate_module.main(["dbname=x", "--batch-bytes", "0"])
    assert exited.value.code == 2
