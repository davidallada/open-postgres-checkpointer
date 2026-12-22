"""Unit tests for ``benchmarks/soak.py``. No database and no soak: the saver, the server
and the workload are stand-ins."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import importlib
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
soak = importlib.import_module("soak")
run_all = importlib.import_module("run_all")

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


async def test_every_sample_of_a_soak_lands_in_one_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The runner prints a table per (workload, n), so the sample number is not ``n``."""

    class Cursor:
        async def fetchone(self) -> tuple[int]:
            return (1,)

    class Connection:
        async def execute(self, _sql: str) -> Cursor:
            return Cursor()

    @contextlib.asynccontextmanager
    async def connection() -> AsyncGenerator[Connection]:
        yield Connection()

    async def connect(_uri: str) -> Any:
        return connection()

    @dataclasses.dataclass
    class Stats:
        pass

    async def aget_tuple(_config: object) -> None:
        return None

    def proc_kb(_name: str) -> int:  # the real one reads /proc, which only Linux has
        return 1

    saver = SimpleNamespace(
        aget_tuple=aget_tuple,
        put_ms=[],
        puts=[],
        write_calls=[],
        history_calls=[],
        stats=Stats,
    )
    cells = tmp_path / "cells.jsonl"
    facts = run_all._facts
    start = facts.host_sample()
    context: dict[str, Any] = {
        "server": {
            "provenance": "",
            "image_digest": "",
            "settings": {},
            "settings_missing": [],
            "error": "",
        },
        "host": facts.host_facts(start, start),
        "versions": {"python": "3"},
        "commit": facts.commit_facts(Path(__file__).resolve().parents[1]),
        "ts": facts.now_iso(),
    }
    monkeypatch.setattr(soak.gf, "_CONTEXT", context)
    monkeypatch.setattr(soak.gf, "proc_kb", proc_kb)
    monkeypatch.setenv("OPC_BENCH_CELLS", str(cells))
    monkeypatch.setattr(soak.AsyncConnection, "connect", connect)
    run = soak.Run(deadline=0.0, live=["t"] * 10)

    for i in range(2):
        saver.put_ms[:] = [1.0] * 12
        await soak.sample(i, 0.0, saver, "stand-in", run)

    written = [json.loads(line) for line in cells.read_text("utf-8").splitlines()]
    assert {c["n"] for c in written} == {0}
    assert [c["sample"] for c in written if c["metric"] == "put_ms"] == [0, 1]
    assert {c["sample"] for c in written if c["metric"] == "rss_kb"} == {0, 1}
    assert sum(line == "soak  n=0" for line in run_all.summary(cells)) == 1
    schema = run_all.load_schema()
    for record in written:
        run_all.validate_record(record, schema)
