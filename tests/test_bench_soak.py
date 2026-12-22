"""Unit tests for ``benchmarks/soak.py``. No database and no soak: the saver, the server
and the workload are stand-ins."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
soak = importlib.import_module("soak")

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator


async def test_a_failed_worker_ends_the_soak_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cancelled: list[int] = []

    async def worker(w: int, _graph: object, _run: object) -> None:
        if w == 0:
            msg = "the worker's own error"
            raise RuntimeError(msg)
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            cancelled.append(w)
            raise

    async def text(*_: object) -> str:
        return "stand-in"

    @contextlib.asynccontextmanager
    async def open_saver(*_: object) -> AsyncGenerator[object]:
        yield object()

    def compile_graph(**_: object) -> object:
        return object()

    def build_graph() -> Any:
        return SimpleNamespace(compile=compile_graph)

    monkeypatch.setattr(soak._server, "database_uri", lambda: "stand-in")
    monkeypatch.setattr(soak.gf, "server_line", text)
    monkeypatch.setattr(soak.gf, "new_db", text)
    monkeypatch.setattr(soak.gf, "open_saver", open_saver)
    monkeypatch.setattr(soak, "build_graph", build_graph)
    monkeypatch.setattr(soak, "worker", worker)
    args = argparse.Namespace(minutes=1.0, threads=2, sample_s=60.0)

    # the soak's minute is far past the wait: only the failure can end it in time
    with pytest.RaisesGroup(pytest.RaisesExc(RuntimeError, match="own error")):
        await asyncio.wait_for(soak.main_async(args), 5)

    assert cancelled == [1]


@pytest.mark.skipif(sys.platform == "win32", reason="the stand-in is a #! script")
@pytest.mark.parametrize(
    ("then", "error"),
    [
        ("raise SystemExit(1)", subprocess.CalledProcessError),
        ("time.sleep(10)", subprocess.TimeoutExpired),
    ],
    ids=["fails", "hangs"],
)
def test_a_calibrate_that_does_not_finish_shows_its_stderr(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    then: str,
    error: type[subprocess.SubprocessError],
) -> None:
    command = tmp_path / "opc-calibrate"  # run in place of the interpreter
    lines = [
        f"#!{sys.executable}",
        "import sys, time",
        "print('stand-in: no server', file=sys.stderr, flush=True)",
        then,
    ]
    command.write_text("\n".join(lines) + "\n", encoding="utf-8")
    command.chmod(0o755)
    monkeypatch.setattr(soak.sys, "executable", str(command))
    monkeypatch.setattr(soak, "CALIBRATE_TIMEOUT_S", 2, raising=False)

    with pytest.raises(error):
        soak.calibrate("host=h dbname=d", 1)

    assert "stand-in: no server" in capsys.readouterr().err
