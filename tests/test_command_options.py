"""What every command's arguments share: ``--prepare-threshold``."""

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
    ids=["opc-rehydrate", "opc-compact", "opc-calibrate", "rehydrate", "compact", "calibrate"],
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
