"""Unit tests for the unified ``opc`` CLI (``open_postgres_checkpointer.cli``)."""

from __future__ import annotations

import argparse
import asyncio
import io
import json
import os
import subprocess
import sys
from contextlib import (
    asynccontextmanager,
    contextmanager,
    redirect_stderr,
    redirect_stdout,
)
from datetime import timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import psycopg
import pytest

from open_postgres_checkpointer import (
    MigrationError,
    SweepReport,
    __version__,
    _console,
    _migrations,
)
from open_postgres_checkpointer import calibrate as calibrate_module
from open_postgres_checkpointer import cli as cli_module
from open_postgres_checkpointer import compact as compact_module
from open_postgres_checkpointer import rehydrate as rehydrate_module
from open_postgres_checkpointer.ext import SeedReport

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator


# ── Duration parsing ────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("30d", timedelta(days=30)),
        ("12h", timedelta(hours=12)),
        ("45m", timedelta(minutes=45)),
        ("90s", timedelta(seconds=90)),
        ("2w", timedelta(weeks=2)),
        ("1d12h", timedelta(days=1, hours=12)),
        ("1w2d3h4m5s", timedelta(weeks=1, days=2, hours=3, minutes=4, seconds=5)),
        ("90", timedelta(seconds=90)),
        ("3600", timedelta(seconds=3600)),
        ("  1D12H  ", timedelta(days=1, hours=12)),
    ],
)
def test_parse_duration_valid(raw: str, expected: timedelta) -> None:
    assert cli_module.parse_duration(raw) == expected


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "   ",
        "0",
        "0s",
        "0d",
        "0d0h0m0s",
        "-5",
        "-30d",
        "+30d",
        "1d-2h",
        "abc",
        "30x",
        "30days",
        "d",
        "1.5h",
        "1d 2h",
        "1d2d",
        "9999999999999999d",
    ],
)
def test_parse_duration_rejects_zero_negative_and_invalid(bad: str) -> None:
    with pytest.raises(ValueError, match="duration"):
        cli_module.parse_duration(bad)


@pytest.mark.parametrize("ambiguous", ["6M", " 6M ", "1D6M", "1d6M"])
def test_parse_duration_refuses_an_uppercase_m(ambiguous: str) -> None:
    """Read as minutes, a sweep meant for six months would delete nearly every thread."""
    with pytest.raises(ValueError, match=r"minutes.*no unit for months"):
        cli_module.parse_duration(ambiguous)


# ── Lazy import hygiene ─────────────────────────────────────────────────────────────────


def test_cli_import_does_not_eagerly_load_langgraph_checkpoint_base() -> None:
    code = (
        "import sys, open_postgres_checkpointer.cli; "
        "assert 'langgraph.checkpoint.base' not in sys.modules"
    )
    proc = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr


# ── Top-level CLI ───────────────────────────────────────────────────────────────────────


def test_cli_help_and_version(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exited:
        cli_module.main(["--help"])
    assert exited.value.code == 0
    out = capsys.readouterr().out
    for cmd in ("setup", "sweep", "calibrate", "rehydrate", "compact"):
        assert cmd in out

    with pytest.raises(SystemExit) as exited:
        cli_module.main(["--version"])
    assert exited.value.code == 0
    assert __version__ in capsys.readouterr().out

    with pytest.raises(SystemExit) as exited:
        cli_module.main([])
    assert exited.value.code == 2


# ── opc setup ───────────────────────────────────────────────────────────────────────────


def test_cli_setup_defaults_json_and_prepare_threshold(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[dict[str, Any]] = []

    class _FakeSaver:
        async def setup(self) -> None:
            calls[-1]["setup_called"] = True

    @asynccontextmanager
    async def fake_from_conn_string(
        conn_string: str, **kwargs: Any
    ) -> AsyncGenerator[_FakeSaver]:
        calls.append({"conn_string": conn_string, "kwargs": kwargs})
        yield _FakeSaver()

    monkeypatch.setattr(
        "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
        fake_from_conn_string,
    )

    # Default: no conninfo (PG* env), human-readable output
    cli_module.main(["setup"])
    out = capsys.readouterr().out
    assert f"checkpoint_migrations={_migrations.HEAD}" in out
    assert f"opc_migrations={_migrations.OPC_HEAD}" in out
    assert calls[-1] == {
        "conn_string": "",
        "kwargs": {"min_size": 1, "max_size": 1, "conn_kwargs": None},
        "setup_called": True,
    }

    # Explicit conninfo + --prepare-threshold none + --json
    cli_module.main(["setup", "dbname=app", "--prepare-threshold", "none", "--json"])
    payload = json.loads(capsys.readouterr().out)
    assert payload == {
        "status": "ok",
        "checkpoint_migrations_head": _migrations.HEAD,
        "opc_migrations_head": _migrations.OPC_HEAD,
    }
    assert calls[-1]["conn_string"] == "dbname=app"
    assert calls[-1]["kwargs"]["conn_kwargs"] == {"prepare_threshold": None}

    # Numeric --prepare-threshold and flags before positional conninfo
    cli_module.main(["setup", "--prepare-threshold", "5", "dbname=other"])
    capsys.readouterr()
    assert calls[-1]["conn_string"] == "dbname=other"
    assert calls[-1]["kwargs"]["conn_kwargs"] == {"prepare_threshold": 5}


def test_cli_setup_rejects_bad_prepare_threshold() -> None:
    for bad in ("-1", "abc", ""):
        with pytest.raises(SystemExit) as exited:
            cli_module.main(["setup", "--prepare-threshold", bad])
        assert exited.value.code == 2


def test_cli_setup_errors_warnings_and_interrupt(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class _WarnSaver:
        async def setup(self) -> None:
            _migrations._log.warning("lock busy, retrying")

    @asynccontextmanager
    async def warn_from_conn_string(*_a: Any, **_kw: Any) -> AsyncGenerator[_WarnSaver]:
        yield _WarnSaver()

    monkeypatch.setattr(
        "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
        warn_from_conn_string,
    )
    cli_module.main(["setup"])
    assert "opc setup: lock busy, retrying" in capsys.readouterr().err

    for exc, expected_rc in (
        (MigrationError("ahead of head"), 1),
        (psycopg.OperationalError("connection refused"), 1),
        (KeyboardInterrupt(), 130),
    ):

        @asynccontextmanager
        async def fail_from_conn_string(
            *_a: Any, _exc: BaseException = exc, **_kw: Any
        ) -> AsyncGenerator[Any]:
            raise _exc
            yield  # pragma: no cover

        monkeypatch.setattr(
            "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
            fail_from_conn_string,
        )
        with pytest.raises(SystemExit) as exited:
            cli_module.main(["setup", "dbname=x"])
        assert exited.value.code == expected_rc
        err = capsys.readouterr().err
        assert err.startswith("opc setup:")


# ── opc sweep ───────────────────────────────────────────────────────────────────────────


def test_cli_sweep_loops_batches_respects_max_threads_and_formats_output(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    batch_calls: list[tuple[timedelta, int, bool]] = []
    conn_calls: list[dict[str, Any]] = []
    responses: list[SweepReport] = [
        SweepReport(swept=3, skipped=1, failed=0, more=True),
        SweepReport(swept=2, skipped=0, failed=1, more=True),
        SweepReport(swept=1, skipped=0, failed=0, more=False),
    ]

    class _FakeSaver:
        async def _sweep_expired(
            self,
            idle_for: timedelta,
            *,
            max_threads: int,
            dry_run: bool,
            **_kwargs: Any,
        ) -> SweepReport:
            batch_calls.append((idle_for, max_threads, dry_run))
            return responses.pop(0)

    @asynccontextmanager
    async def fake_from_conn_string(
        conn_string: str, **kwargs: Any
    ) -> AsyncGenerator[_FakeSaver]:
        conn_calls.append({"conn_string": conn_string, "kwargs": kwargs})
        yield _FakeSaver()

    monkeypatch.setattr(
        "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
        fake_from_conn_string,
    )

    cli_module.main(
        [
            "sweep",
            "--older-than",
            "1d12h",
            "--batch-size",
            "4",
            "--prepare-threshold",
            "none",
            "--json",
            "dbname=app",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload == {
        "swept": 6,
        "skipped": 1,
        "failed": 1,
        "more": False,
        "batches": 3,
        "dry_run": False,
    }
    assert batch_calls == [
        (timedelta(days=1, hours=12), 4, False),
        (timedelta(days=1, hours=12), 4, False),
        (timedelta(days=1, hours=12), 4, False),
    ]
    assert conn_calls[-1]["conn_string"] == "dbname=app"
    assert conn_calls[-1]["kwargs"]["conn_kwargs"] == {"prepare_threshold": None}

    # Bounded by --max-threads: last batch shrinks to remaining budget and stops with more=True
    batch_calls.clear()
    responses[:] = [
        SweepReport(swept=4, skipped=0, failed=0, more=True),
        SweepReport(swept=1, skipped=0, failed=0, more=True),
    ]
    cli_module.main(
        ["sweep", "--older-than", "30d", "--batch-size", "4", "--max-threads", "5"]
    )
    text = capsys.readouterr().out
    assert "Swept 5 thread(s) in 2 batch(es)" in text
    assert "more=true" in text
    assert batch_calls == [
        (timedelta(days=30), 4, False),
        (timedelta(days=30), 1, False),
    ]


def test_cli_sweep_dry_run_stops_at_its_bound(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """More threads always wait, as nothing is deleted. A pass makes up for skipped ones."""
    calls: list[tuple[timedelta, int, bool]] = []
    skipped = [2, 0]

    class _FakeSaver:
        async def _sweep_expired(
            self,
            idle_for: timedelta,
            *,
            max_threads: int,
            dry_run: bool,
            filter: dict[str, Any] | None,  # noqa: A002 -- the saver's name
            left_alone: set[str] | None,
        ) -> SweepReport:
            assert filter is None
            assert left_alone is not None
            calls.append((idle_for, max_threads, dry_run))
            skip = skipped.pop(0) if skipped else 0
            return SweepReport(max_threads - skip, skipped=skip, failed=0, more=True)

    @asynccontextmanager
    async def fake_from_conn_string(*_a: Any, **_kw: Any) -> AsyncGenerator[_FakeSaver]:
        yield _FakeSaver()

    monkeypatch.setattr(
        "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
        fake_from_conn_string,
    )

    cli_module.main(
        ["sweep", "--older-than", "7d", "--max-threads", "50", "--dry-run", "--json"]
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload == {
        "swept": 50,
        "skipped": 2,
        "failed": 0,
        "more": True,
        "batches": 2,
        "dry_run": True,
    }
    assert calls == [(timedelta(days=7), 50, True), (timedelta(days=7), 2, True)]

    # Default text formatting for dry-run
    calls.clear()
    cli_module.main(["sweep", "--older-than", "7d", "--dry-run"])
    out = capsys.readouterr().out
    assert "Dry run: would sweep 100 thread(s)" in out
    assert calls == [(timedelta(days=7), cli_module.DEFAULT_SWEEP_BATCH_SIZE, True)]


def test_cli_sweep_goes_on_past_a_batch_that_deletes_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The threads a batch leaves alone are not picked again, so the next one moves on."""
    passed: list[set[str]] = []
    responses = [
        SweepReport(swept=0, skipped=1, failed=1, more=True),
        SweepReport(swept=2, skipped=0, failed=0, more=False),
    ]

    class _FakeSaver:
        async def _sweep_expired(
            self, _idle_for: timedelta, *, left_alone: set[str], **_kwargs: Any
        ) -> SweepReport:
            passed.append(left_alone)
            return responses.pop(0)

    @asynccontextmanager
    async def fake_from_conn_string(*_a: Any, **_kw: Any) -> AsyncGenerator[_FakeSaver]:
        yield _FakeSaver()

    monkeypatch.setattr(
        "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
        fake_from_conn_string,
    )

    cli_module.main(["sweep", "--older-than", "1h", "--batch-size", "2", "--json"])
    payload = json.loads(capsys.readouterr().out)
    assert payload == {
        "swept": 2,
        "skipped": 1,
        "failed": 1,
        "more": False,
        "batches": 2,
        "dry_run": False,
    }
    assert passed[0] is passed[1]  # one set for the whole run


def test_cli_sweep_validates_arguments() -> None:
    for bad_args in (
        ["sweep"],  # missing --older-than
        ["sweep", "--older-than", "0s"],
        ["sweep", "--older-than=-5d"],
        ["sweep", "--older-than", "invalid"],
        ["sweep", "--older-than", "1d", "--batch-size", "0"],
        ["sweep", "--older-than", "1d", "--batch-size", "-3"],
        ["sweep", "--older-than", "1d", "--max-threads", "0"],
        ["sweep", "--older-than", "1d", "--prepare-threshold", "bogus"],
    ):
        with pytest.raises(SystemExit) as exited:
            cli_module.main(bad_args)
        assert exited.value.code == 2


# ── opc sweep --filter, opc thin, opc delete ────────────────────────────────────────────


@pytest.fixture
def no_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail the test when the CLI goes as far as opening the database."""

    def refuse(*_a: Any, **_kw: Any) -> None:
        pytest.fail("the CLI opened a connection")

    monkeypatch.setattr(
        "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
        refuse,
    )


@pytest.mark.usefixtures("no_connection")
@pytest.mark.parametrize(
    "command", [["sweep"], ["prune"], ["thin", "--keep-last", "1"]]
)
@pytest.mark.parametrize(
    "bad",
    [
        *("", "tenant=a", "{}", "[]", '["tenant"]', '"a"', "1", "null"),
        '{"tenant": "a", "tenant": "b"}',
        '{"user": {"id": 1, "id": 2}}',
    ],
)
def test_cli_refuses_a_filter_that_is_not_a_non_empty_object(
    command: list[str], bad: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exited:
        cli_module.main([*command, "--older-than", "1d", "--filter", bad])
    assert exited.value.code == 2
    assert "--filter" in capsys.readouterr().err.splitlines()[-1]


@pytest.mark.usefixtures("no_connection")
@pytest.mark.parametrize(
    "command",
    [
        ["sweep", "--older-than", "1d"],
        ["thin", "--older-than", "1d", "--keep-last", "1"],
        ["archive", "--older-than", "1d", "--output-dir", "unused"],
        ["threads"],
        ["prune", "--older-than", "1d"],
        ["delete"],
    ],
    ids=lambda c: c[0],
)
@pytest.mark.parametrize(
    "bad",
    [
        '{"score": NaN}',
        '{"score": Infinity}',
        '{"score": 1e999}',
        '{"a": [{"b": -Infinity}]}',
        '{"a": "x\\u0000"}',
        '{"a": {"\\u0000": 1}}',
        '{"a": ["\\ud800"]}',
        '{"a": ' * 101 + "1" + "}" * 101,
        '{"a": ' * 20_000 + "1" + "}" * 20_000,
        '{"a": ' * 200_000 + "1" + "}" * 200_000,
    ],
    ids=[
        "nan",
        "infinity",
        "too-large",
        "nested",
        "nul",
        "nul-in-a-key",
        "lone-surrogate",
        "101-deep",
        "too-deep",
        "unparsable",
    ],
)
def test_cli_refuses_a_filter_postgres_cannot_hold(
    command: list[str], bad: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Python's JSON parser takes NaN and Infinity, which are not JSON; the mistake is the
    operator's, so it exits with 2 before connecting (ADR-0059), and with no traceback."""
    with pytest.raises(SystemExit) as exited:
        cli_module.main([*command, "--filter", bad])
    assert exited.value.code == 2
    assert "--filter" in capsys.readouterr().err.splitlines()[-1]


@pytest.mark.parametrize(
    "raw",
    [
        '{"a": ' * 100 + "1" + "}" * 100,
        '{"\\ud83d\\ude00": "\\\\u0000 \\ud83d\\ude00"}',
    ],
    ids=["a-hundred-levels", "surrogate-pair"],
)
def test_a_filter_postgres_can_hold_is_taken(raw: str) -> None:
    parser = argparse.ArgumentParser()
    args = argparse.Namespace(filter=[raw])
    assert cli_module._filter_from_args(args, parser) == json.loads(raw)


@pytest.mark.usefixtures("no_connection")
@pytest.mark.parametrize(
    "command", [["sweep"], ["prune"], ["thin", "--keep-last", "1"]]
)
def test_cli_refuses_a_second_filter(
    command: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """The last one alone would match threads the first one leaves out."""
    filters = ["--filter", '{"tenant": "a"}', "--filter", '{"plan": "free"}']
    with pytest.raises(SystemExit) as exited:
        cli_module.main([*command, "--older-than", "1d", *filters])
    assert exited.value.code == 2
    assert "--filter can be given only once" in capsys.readouterr().err


@pytest.mark.usefixtures("no_connection")
@pytest.mark.parametrize(
    "bad_args",
    [
        ["thin", "--older-than", "1d"],
        ["thin", "--keep-last", "1"],
        ["thin", "--older-than", "0s", "--keep-last", "1"],
        ["thin", "--older-than", "1M", "--keep-last", "1"],
        ["thin", "--older-than", "1d", "--keep-last", "0"],
        ["thin", "--older-than", "1d", "--keep-last", "1", "--max-threads", "0"],
        ["thin", "--older-than", "1d", "--keep-last", "1", "--dry-run"],
        ["prune"],
        ["prune", "--older-than", "0s"],
        ["prune", "--older-than", "30"],
        ["prune", "--older-than", " 30 "],
        ["prune", "--older-than", "1d", "--keep-last", "0"],
        ["prune", "--older-than", "1d", "--max-threads", "0"],
        ["prune", "--older-than", "1d", "--thread-id", "t", "--max-threads", "1"],
        ["prune", "--older-than", "1d", "--thread-id", "t", "--after-thread", ""],
        ["prune", "--older-than", "1d", "--thread-id", "t", "--filter", '{"a": 1}'],
        ["prune", "--older-than", "1d", "--dry-run"],
        ["delete"],
        ["delete", "--yes"],
        ["delete", "--thread-id=t", "--filter", '{"a": 1}', "--yes"],
        ["delete", "--thread-id=t", "--yes", "--dry-run"],
        ["delete", "--yes", "--filter", "{}"],
        ["delete", "--yes", "--filter", "[1]"],
        ["delete", "--yes", "--filter", '{"a": 1, "a": 2}'],
        ["delete", "--yes", "--filter", '{"a": 1}', "--filter", '{"b": 1}'],
        ["threads", "--limit", "0"],
        ["threads", "--filter", "{}"],
        ["threads", "--before", "t1"],
        ["threads", "--before", '["01"]'],
        ["threads", "--before", '["", "t1"]'],
        ["threads", "--before", '["01", 1]'],
    ],
)
def test_cli_thin_prune_delete_and_threads_validate_arguments(
    bad_args: list[str],
) -> None:
    with pytest.raises(SystemExit) as exited:
        cli_module.main(bad_args)
    assert exited.value.code == 2


@pytest.mark.usefixtures("no_connection")
def test_cli_prune_says_to_give_the_age_a_unit(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``30`` is seconds to the other commands, and here nearly all of the history."""
    with pytest.raises(SystemExit) as exited:
        cli_module.main(["prune", "--older-than", "30"])
    assert exited.value.code == 2
    assert "write 30d for 30 days" in capsys.readouterr().err.splitlines()[-1]


def test_cli_sweep_uses_psycopg_event_loop_and_reports_errors(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    made: list[asyncio.AbstractEventLoop] = []
    ran_on: list[asyncio.AbstractEventLoop] = []

    def factory() -> asyncio.AbstractEventLoop:
        made.append(asyncio.new_event_loop())
        return made[-1]

    class _LoopSaver:
        async def _sweep_expired(self, *_a: Any, **_kw: Any) -> SweepReport:
            ran_on.append(asyncio.get_running_loop())
            return SweepReport(0, 0, 0, False)

    @asynccontextmanager
    async def ok_from_conn_string(*_a: Any, **_kw: Any) -> AsyncGenerator[_LoopSaver]:
        yield _LoopSaver()

    monkeypatch.setattr(cli_module._connection, "new_event_loop", factory)
    monkeypatch.setattr(
        "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
        ok_from_conn_string,
    )

    cli_module.main(["sweep", "--older-than", "1h"])
    assert ran_on == made

    # Error handling and KeyboardInterrupt
    for exc, expected_rc, prefix in (
        (psycopg.OperationalError("down"), 1, "opc sweep: down"),
        (KeyboardInterrupt(), 130, "opc sweep: interrupted"),
    ):

        @asynccontextmanager
        async def fail_from_conn_string(
            *_a: Any, _exc: BaseException = exc, **_kw: Any
        ) -> AsyncGenerator[Any]:
            raise _exc
            yield  # pragma: no cover

        monkeypatch.setattr(
            "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
            fail_from_conn_string,
        )
        with pytest.raises(SystemExit) as exited:
            cli_module.main(["sweep", "--older-than", "1h"])
        assert exited.value.code == expected_rc
        assert capsys.readouterr().err.startswith(prefix)


# ── calibrate / rehydrate forwarding ────────────────────────────────────────────────────


def test_cli_forwards_compact_verbatim_under_its_own_prog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[str, list[str]]] = []

    def fake_main(argv: Any = None) -> None:
        seen.append((sys.argv[0], list(argv)))

    monkeypatch.setattr(compact_module, "main", fake_main)
    monkeypatch.setattr(sys, "argv", ["opc"])

    cli_module.main(["compact", "--dry-run", "--max-threads", "5", "dbname=a"])

    assert seen == [("opc compact", ["--dry-run", "--max-threads", "5", "dbname=a"])]


def test_cli_forwards_calibrate_and_rehydrate_verbatim(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen_cal: list[list[str]] = []
    seen_reh: list[list[str]] = []

    def fake_cal(argv: Any = None) -> None:
        seen_cal.append(list(argv))

    def fake_reh(argv: Any = None) -> None:
        seen_reh.append(list(argv))

    monkeypatch.setattr(calibrate_module, "main", fake_cal)
    monkeypatch.setattr(rehydrate_module, "main", fake_reh)

    cli_module.main(["calibrate", "--json", "--max-threads", "10", "dbname=a"])
    assert seen_cal == [["--json", "--max-threads", "10", "dbname=a"]]

    cli_module.main(["rehydrate", "--dry-run", "--batch-bytes", "4096", "dbname=b"])
    assert seen_reh == [["--dry-run", "--batch-bytes", "4096", "dbname=b"]]

    # Leading `--` still forwards cleanly instead of silently exiting 0
    cli_module.main(["--", "calibrate", "--json", "dbname=c"])
    assert seen_cal[-1] == ["--json", "dbname=c"]

    cli_module.main(["--", "rehydrate", "--dry-run", "dbname=d"])
    assert seen_reh[-1] == ["--dry-run", "dbname=d"]

    # Verify real --help forwarding works end-to-end without interception and sets subcommand prog
    monkeypatch.undo()
    with pytest.raises(SystemExit) as exited:
        cli_module.main(["calibrate", "--help"])
    assert exited.value.code == 0
    cal_help = capsys.readouterr().out
    assert "calibrate" in cal_help.splitlines()[0]
    assert "--max-threads" in cal_help

    with pytest.raises(SystemExit) as exited:
        cli_module.main(["rehydrate", "--help"])
    assert exited.value.code == 0
    reh_help = capsys.readouterr().out
    assert "rehydrate" in reh_help.splitlines()[0]
    assert "--batch-bytes" in reh_help

    # Verify `python -m open_postgres_checkpointer --version` entry point
    proc = subprocess.run(
        [sys.executable, "-m", "open_postgres_checkpointer", "--version"],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    assert __version__ in proc.stdout


# ── seed-heads ──────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("arguments", "calls", "seeded", "more"),
    [
        ([], [(1000, None), (1000, "t1000"), (1000, "t2000")], 2500, False),
        (["--max-threads", "2000"], [(1000, None), (1000, "t1000")], 2000, True),
        (["--max-threads", "1001"], [(1000, None), (1, "t1000")], 1001, True),
        (["--after-thread=t2400"], [(1000, "t2400")], 100, False),
    ],
)
def test_cli_seed_heads_goes_on_from_the_last_thread_up_to_max_threads(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    arguments: list[str],
    calls: list[tuple[int, str | None]],
    seeded: int,
    more: bool,
) -> None:
    threads = [f"t{i:04}" for i in range(1, 2501)]
    made: list[tuple[int, str | None]] = []

    async def seed(
        _saver: Any, *, max_threads: int, after_thread: str | None, dry_run: bool
    ) -> SeedReport:
        assert not dry_run
        made.append((max_threads, after_thread))
        left = [t for t in threads if t > (after_thread or "")]
        took = tuple(left[:max_threads])
        return SeedReport(took, len(left) > max_threads, took[-1] if took else None)

    @asynccontextmanager
    async def from_conn_string(*_a: Any, **_kw: Any) -> AsyncGenerator[None]:
        yield None

    monkeypatch.setattr("open_postgres_checkpointer.ext.aseed_thread_heads", seed)
    monkeypatch.setattr(
        "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string",
        from_conn_string,
    )
    cli_module.main(["seed-heads", *arguments, "--json"])
    assert made == calls
    summary = json.loads(capsys.readouterr().out)
    assert (summary["seeded"], summary["more"]) == (seeded, more)


@pytest.mark.parametrize("arguments", [["--max-threads", "0"], ["--max-threads=-1"]])
def test_cli_seed_heads_refuses_max_threads_below_one(arguments: list[str]) -> None:
    with pytest.raises(SystemExit) as exited:
        cli_module.main(["seed-heads", *arguments])
    assert exited.value.code == 2


#: Every command that takes a connection string, with the arguments it needs beside one.
_DATABASE_COMMANDS = {
    "setup": [],
    "status": [],
    "sweep": ["--older-than=1d"],
    "archive": ["--older-than=1d", "--output-dir=."],
    "seed-heads": [],
    "threads": [],
    "thin": ["--older-than=1d", "--keep-last=1"],
    "prune": ["--older-than=1d"],
    "delete": ["--thread-id=t"],
    "usage": ["--top=1"],
    "verify": [],
    "digest": [],
    "export": ["--thread-id=t", "--output=-"],
    "import": ["--input=-"],
    "calibrate": [],
    "compact": [],
    "rehydrate": [],
}


@pytest.mark.parametrize("command", _DATABASE_COMMANDS)
@pytest.mark.parametrize(
    "conninfo",
    [
        "postgresql://u:not-a-real-pw@[::1/db",
        "postgresql://u:not-a-real-pw@[::1]x/db",
        "host=h password=two not-a-real-pw",
        "postgresql://u:two@not-a-real-pw@h/db",
    ],
    ids=["open-bracket", "after-bracket", "unquoted-space", "plain-at"],
)
def test_a_malformed_conninfo_is_refused_without_its_password(
    capsys: pytest.CaptureFixture[str], command: str, conninfo: str
) -> None:
    """libpq quotes the text it could not parse, and a job's log keeps stderr."""
    with pytest.raises(SystemExit) as exited:
        cli_module.main([command, conninfo, *_DATABASE_COMMANDS[command]])
    assert exited.value.code == 1
    err = capsys.readouterr().err
    assert "the connection string is malformed" in err
    leaked = "not-a-real-pw" in err
    assert not leaked, "stderr holds the password"


@pytest.mark.parametrize("database", ["", "/db"])
@pytest.mark.parametrize(
    "password",
    ["a@b", "a@b@c", "@a", "a@b:c", "a:b@c", "a/b", "a@b/c", "a/b@c", "a@b#c", "a?b@c"],
)
def test_a_uri_libpq_splits_inside_the_password_is_refused(
    password: str, database: str
) -> None:
    """Else libpq looks for a host named after the rest of the password, and says so."""
    with pytest.raises(psycopg.ProgrammingError, match="write an '@'") as refused:
        _console.check_conninfo(f"postgresql://u:{password}@h.invalid{database}")
    assert "h.invalid" not in str(refused.value)


def test_a_plain_at_in_a_uris_database_name_is_refused() -> None:
    """It cannot be told from a password with a "/"."""
    with pytest.raises(psycopg.ProgrammingError, match="database name as %40"):
        _console.check_conninfo("postgresql://u:p" + "@h/db@x")


@pytest.mark.parametrize(
    "conninfo",
    [
        "",
        "postgresql://",
        "postgresql://h/db",
        "postgresql://u@h:5432,[::1]:5433/db",
        "postgresql://u:a%40b%2Fc@h/db",
        "postgresql://u:a?b@h/db",
        "postgresql://u:p%40ss@h/db%40x",
        "postgresql://u:p@h/a%40b%2Fc",
        "postgresql://u:p@h/db?application_name=a@b/c",
        "postgresql://u:p@/db?host=/a@b/c",
        "host=h user=u password=a@b/c:d",
    ],
)
def test_a_conninfo_libpq_reads_as_meant_is_taken(
    monkeypatch: pytest.MonkeyPatch, conninfo: str
) -> None:
    monkeypatch.setenv("PGPASSWORD", "a@b/c")
    _console.check_conninfo(conninfo)


@pytest.mark.parametrize("command", _DATABASE_COMMANDS)
def test_an_argument_that_is_not_utf8_is_an_error_not_a_traceback(
    capsys: pytest.CaptureFixture[str], command: str
) -> None:
    with pytest.raises(SystemExit) as exited:
        # how Python passes on a byte 0xff
        cli_module.main([command, "dbname=\udcff", *_DATABASE_COMMANDS[command]])
    assert exited.value.code == 1
    assert "surrogates not allowed" in capsys.readouterr().err


@pytest.mark.parametrize("command", ["delete", "compact"])
def test_a_thread_id_the_console_cannot_encode_does_not_fail_finished_work(
    monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    async def delete(_conninfo: str, **_kwargs: Any) -> dict[str, Any]:
        return {"deleted": True, "threads": [{"thread_id": "\u65e5", "rows": 1}]}

    def compact(_conninfo: str, **_kwargs: Any) -> compact_module.CompactReport:
        return compact_module.CompactReport(has_more=True, last_thread_id="\u65e5")

    monkeypatch.setattr(cli_module, "_delete", delete)
    monkeypatch.setattr(compact_module, "compact_sync", compact)
    printed = io.BytesIO()
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(printed, encoding="latin-1"))

    if command == "delete":
        cli_module.main(["delete", "--thread-id=\u65e5", "--yes"])
    else:
        compact_module.main([])  # as ``opc-compact`` does

    sys.stdout.flush()
    assert b"\\u65e5" in printed.getvalue()


@contextmanager
def _unread_stdout() -> Generator[io.TextIOWrapper]:
    """Stdout is a pipe nobody reads. Closing it fails, as Python's own flush at exit does,
    unless the command took care of what is left in it."""
    reader, writer = os.pipe()
    os.close(reader)
    with open(writer, "w") as stdout, redirect_stdout(stdout):  # noqa: PTH123 -- a file descriptor
        yield stdout


@pytest.mark.parametrize("threads", [1, 1000], ids=["fits-the-buffer", "does-not"])
@pytest.mark.parametrize(
    ("arguments", "failed", "code", "said"),
    [
        (["--yes"], False, 141, ""),
        (["--dry-run"], False, 141, ""),
        (
            ["--yes"],
            True,
            1,
            "opc delete: not deleted: 'kept'. "
            + "Run it again, after removing any cause named above.\n",
        ),
        ([], False, 2, "opc delete: nothing was deleted; pass --yes to delete\n"),
    ],
    ids=["deleted", "dry-run", "failed", "refused"],
)
def test_a_result_nobody_reads_is_no_success_and_hides_no_failure(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    arguments: list[str],
    threads: int,
    code: int,
    said: str,
    *,
    failed: bool,
) -> None:
    async def delete(_conninfo: str, **_kwargs: Any) -> dict[str, Any]:
        rows = [{"thread_id": f"t{i}", "rows": 1} for i in range(threads)]
        return {"threads": rows, "failed": ["kept"] if failed else []}

    monkeypatch.setattr(cli_module, "_delete", delete)
    with _unread_stdout(), pytest.raises(SystemExit) as exited:
        cli_module.main(["delete", "--thread-id=t", *arguments])
    assert (exited.value.code, capsys.readouterr().err) == (code, said)


@pytest.mark.parametrize(("error", "code"), [(KeyboardInterrupt, 130), (ValueError, 1)])
def test_a_command_whose_error_nobody_reads_keeps_its_exit_code(
    monkeypatch: pytest.MonkeyPatch, error: type[BaseException], code: int
) -> None:
    """Ctrl-C also ends the ``tee`` in ``opc threads 2>&1 | tee log``."""

    async def threads(_conninfo: str, **_kwargs: Any) -> dict[str, Any]:
        raise error

    monkeypatch.setattr(cli_module, "_threads", threads)
    with _unread_stdout() as pipe, redirect_stderr(pipe):
        pipe.reconfigure(line_buffering=True)  # as stderr is
        with pytest.raises(SystemExit) as exited:
            cli_module.main(["threads"])
    assert exited.value.code == code


@pytest.mark.parametrize("command", ["status", "verify"])
def test_a_failed_check_nobody_reads_still_exits_with_1(
    monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    found = {"problems": ["x" * 100_000]}  # more than stdout buffers

    async def status(_conninfo: str, **_kwargs: Any) -> object:
        return SimpleNamespace(ok=False, to_dict=lambda: found)

    async def verify(_conninfo: str, **_kwargs: Any) -> object:
        return found

    monkeypatch.setattr(cli_module, "_status", status)
    monkeypatch.setattr(cli_module, "_verify", verify)
    with _unread_stdout(), pytest.raises(SystemExit) as exited:
        cli_module.main([command, "--json"])
    assert exited.value.code == 1
