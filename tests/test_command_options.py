"""What every command's arguments share: ``--prepare-threshold``, and errors that do
not quote a connection string."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from psycopg import AsyncConnection

from open_postgres_checkpointer import calibrate, cli, compact, rehydrate

if TYPE_CHECKING:
    from collections.abc import Callable


@pytest.mark.parametrize(
    ("main", "argv"),
    [
        (rehydrate.main, []),
        (compact.main, []),
        (calibrate.main, []),
        (cli.main, ["rehydrate"]),
        (cli.main, ["compact"]),
        (cli.main, ["calibrate"]),
    ],
    ids=[
        "opc-rehydrate",
        "opc-compact",
        "opc-calibrate",
        "rehydrate",
        "compact",
        "calibrate",
    ],
)
@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ([], 0),
        (["--prepare-threshold", "none"], None),
        (["--prepare-threshold", "5"], 5),
    ],
)
def test_prepare_threshold_reaches_the_connection(
    main: Callable[[list[str]], None],
    argv: list[str],
    options: list[str],
    expected: int | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connected: list[dict[str, Any]] = []

    async def connect(*_args: object, **kwargs: Any) -> None:
        connected.append(kwargs)
        msg = "stop here"
        raise psycopg.OperationalError(msg)

    monkeypatch.setattr(AsyncConnection, "connect", connect)

    with pytest.raises(SystemExit) as raised:
        main([*argv, "dbname=x", *options])

    assert raised.value.code == 1
    assert [c["prepare_threshold"] for c in connected] == [expected]


_SECRET = "Zq9marker"
_URI = f"postgresql://app:{_SECRET}@db.example/app"
_KEYWORDS = f"host=db.example password='{_SECRET} \\' x' dbname=app"


@pytest.mark.parametrize(
    ("main", "argv", "kept"),
    [
        (cli.main, [_URI, "status"], "invalid choice"),
        (cli.main, [_KEYWORDS, "status"], "(choose from"),
        (cli.main, ["status", _URI, _URI], "unrecognized arguments"),
        (cli.main, ["status", _KEYWORDS, _KEYWORDS], "unrecognized arguments"),
        (cli.main, ["status", f"postgresql+psycopg://a:{_SECRET}@h/d", _URI], "un"),
        (cli.main, ["status", "host=h", f"password={_SECRET}"], "unrecognized"),
        (cli.main, ["status", "--prep", _URI], "--prepare-threshold value"),
        (cli.main, ["sweep", "--older-than", _URI], "invalid duration"),
        (
            cli.main,
            ["sweep", "--older-than=1d", f"--batch-size={_URI}"],
            "--batch-size",
        ),
        (cli.main, ["rehydrate", _URI, _URI], "unrecognized arguments"),
        (rehydrate.main, [_URI, _URI], "unrecognized arguments"),
        (rehydrate.main, ["--batch-bytes", _KEYWORDS], "invalid int value"),
        (compact.main, [_URI, _URI], "unrecognized arguments"),
        (compact.main, [f"--max-threads={_URI}"], "--max-threads: invalid int value"),
        (compact.main, [f"--m={_URI}"], "ambiguous option: --m="),
        (calibrate.main, [_URI, _URI], "unrecognized arguments"),
        (calibrate.main, ["--max-bytes", _URI], "--max-bytes: invalid int value"),
    ],
)
def test_an_argument_error_does_not_quote_a_connection_string(
    main: Callable[[list[str]], None],
    argv: list[str],
    kept: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as raised:
        main(argv)

    err = capsys.readouterr().err
    assert raised.value.code == 2
    assert err.startswith("usage: ")
    assert _SECRET not in err
    assert "db.example" not in err
    assert "<not shown: it can hold a password>" in err
    assert kept in err


def test_inspect_refuses_a_connection_string_in_place_of_its_file(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The error for a file that does not exist would name it, password and all."""
    with pytest.raises(SystemExit) as raised:
        cli.main(["inspect", _URI])

    err = capsys.readouterr().err
    assert raised.value.code == 2
    assert "argument FILE: expected a file, not a connection string" in err
    assert _SECRET not in err
