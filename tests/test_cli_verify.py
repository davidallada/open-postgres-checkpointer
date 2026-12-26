"""``opc verify``'s arguments; ``tests/integration/test_verify.py`` has the runs."""

from __future__ import annotations

import pytest

from open_postgres_checkpointer import cli

from .conftest import exit_code


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (("--max-threads", "0"), "--max-threads must be at least 1"),
        (("--thread-id", "t", "--max-threads", "1"), "--thread-id cannot be combined"),
        (("--thread-id", "t", "--after-thread", "a"), "--thread-id cannot be combined"),
        (("--prepare-threshold", "x"), "invalid --prepare-threshold value"),
    ],
)
def test_bad_arguments_are_refused_before_connecting(
    argv: tuple[str, ...], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert exit_code(cli.main, ["verify", *argv]) == 2
    assert message in capsys.readouterr().err


def test_a_failed_connection_exits_1(capsys: pytest.CaptureFixture[str]) -> None:
    assert exit_code(cli.main, ["verify", "not a conninfo"]) == 1
    assert capsys.readouterr().err.startswith("opc verify: ")
