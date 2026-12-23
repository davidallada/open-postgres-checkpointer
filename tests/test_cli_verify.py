"""``opc verify``'s arguments; ``tests/integration/test_verify.py`` has the runs."""

from __future__ import annotations

import pytest

from open_postgres_checkpointer import cli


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
    with pytest.raises(SystemExit) as exited:
        cli.main(["verify", *argv])
    assert exited.value.code == 2
    assert message in capsys.readouterr().err


def test_a_failed_connection_exits_1(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exited:
        cli.main(["verify", "not a conninfo"])
    assert exited.value.code == 1
    assert capsys.readouterr().err.startswith("opc verify: ")
