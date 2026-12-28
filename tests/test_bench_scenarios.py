"""Unit tests for the scenario harnesses' statements, statistics and command lines.

No database: what each test pins is decided before a harness sends a statement, or by
the figures a faked saver hands it.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

from open_postgres_checkpointer import _sql

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
gf = importlib.import_module("_greenfield")
s6 = importlib.import_module("list_index")
core_set = importlib.import_module("core_set")

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator


def test_list_index_unfiltered_q3_is_the_statement_alist_threads_sends() -> None:
    """listing.py adds no metadata predicate for an empty filter, so neither may list_index."""
    assert s6._QUERIES["Q3", "no-filter"] == _sql.list_threads_sql("TRUE")


async def test_list_index_concurrent_bar_is_judged_on_the_median_of_repetition_p50s(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """One noisy repetition with many slow puts must not decide the verdict alone.

    Pooled, the with-index puts have a p50 of 1.2 ms (100 of 120 puts) and fail the bar;
    the median of the three repetitions' p50s is 1.0 ms and meets it.
    """
    # repetition-major, the arms in gf.rotated order: repetition 1 runs `with` first
    put_ms = [[1.0] * 10, [1.2] * 100, [1.0] * 10, [1.0] * 10, [1.0] * 10, [1.0] * 10]

    class _Saver:
        def __init__(self) -> None:
            self.put_ms = put_ms.pop(0)

    @contextlib.asynccontextmanager
    async def open_saver(uri: str, arm: Any) -> AsyncGenerator[_Saver]:
        yield _Saver()

    async def new_db(base_uri: str, name: str) -> str:
        return name

    async def drop_db(base_uri: str, name: str) -> None:
        return None

    async def drive_graph(*args: Any) -> None:
        return None

    class _Builder:
        def compile(self, checkpointer: Any) -> None:
            return None

    def build_graph(*args: Any, **kwargs: Any) -> _Builder:
        return _Builder()

    monkeypatch.setattr(s6, "_BASE", {"W-graph": ("ours",)})
    monkeypatch.setattr(s6, "GRAPH_ARMS", {"W-graph": ("ours", f"ours{s6.IDX}")})
    monkeypatch.setattr(gf, "new_db", new_db)
    monkeypatch.setattr(gf, "drop_db", drop_db)
    monkeypatch.setattr(gf, "open_saver", open_saver)
    monkeypatch.setattr(gf, "build_graph", build_graph)
    monkeypatch.setattr(gf, "drive_graph", drive_graph)

    await s6.concurrent("base", k=2, steps=1, reps=3)

    (line,) = [
        x for x in capsys.readouterr().out.splitlines() if x.startswith("SUMMARY")
    ]
    assert "meets the 1.05x bar" in line


@pytest.mark.parametrize(
    "argv",
    [
        ["--cache-mb", "0"],
        ["--change-k", "0"],
        ["--long-every", "0"],
        ["--mice", "0"],
        ["--burst", "0"],
        ["--small-bytes", "200,12"],
        ["--small-bytes", "200,39"],
        ["--small-bytes", "264"],
        ["--small-bytes", "65545"],
        ["--small-bytes", "65546"],
        ["--benches", "10"],
        ["--modes", "bogus"],
        ["--long-kinds", "plain,bogus"],
    ],
    ids=[
        "no-cache-reads-as-default",
        "summary-every-0-steps",
        "measure-every-0-steps",
        "no-mice",
        "no-burst",
        "value-below-overhead",
        "size-past-fixstr",
        "size-past-str8",
        "size-past-str16",
        "size-past-str16-by-two",
        "unknown-bench-runs-nothing",
        "unknown-mode-fails-late",
        "unknown-long-kind-runs-nothing",
    ],
)
def test_core_set_refuses_a_size_it_cannot_run(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    """A value that would hang, crash or silently run the default stops at the parser."""

    async def run(args: Any) -> None:
        msg = f"{argv} reached run()"
        raise AssertionError(msg)

    monkeypatch.setattr(core_set, "run", run)
    monkeypatch.setattr(sys, "argv", ["core_set.py", *argv])
    with pytest.raises(SystemExit) as exited:
        core_set.main()
    assert exited.value.code == 2


def test_core_set_measures_the_empty_schema_of_selected_arms_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A schema nobody reads costs a database and a VACUUM."""
    measured: list[str] = []

    async def server_line(_uri: str) -> str:
        return "server"

    async def empty_schema(_uri: str, arm: Any) -> Any:
        measured.append(arm.name)
        return SimpleNamespace(total_bytes=0)

    def cell(*_args: Any) -> None:
        return None

    monkeypatch.setattr(core_set, "_SELECTED", core_set._SELECTED)  # run() resets it
    monkeypatch.setattr(core_set._server, "database_uri", lambda: "postgresql://x")
    monkeypatch.setattr(gf, "server_line", server_line)
    monkeypatch.setattr(gf, "empty_schema", empty_schema)
    monkeypatch.setattr(core_set, "_cell", cell)

    args = SimpleNamespace(arms=frozenset({"ours"}), cache_mb=None, benches="0")
    asyncio.run(core_set.run(args))

    assert measured == ["ours"]


def test_core_set_long_kinds_runs_only_those_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Benchmark 3 splits into one process per graph and saver, so a fan-out can run each alone."""
    ran: list[tuple[str, str]] = []

    async def thread(_uri: str, wl: str, name: str, *_args: Any, **_kw: Any) -> None:
        ran.append((wl, name))

    async def drop_db(*_args: Any) -> None:
        return None

    monkeypatch.setattr(core_set, "_SELECTED", frozenset({"upstream-delta"}))
    monkeypatch.setattr(core_set, "thread", thread)
    monkeypatch.setattr(gf, "drop_db", drop_db)
    asyncio.run(
        core_set.long_thread(
            "postgresql://x",
            2,
            1,
            ["mixed"],
            {"upstream": 0, "upstream pipeline": 0},
        )
    )

    assert ran == [("b3-mixed", "upstream"), ("b3-mixed", "upstream pipeline")]


@pytest.mark.parametrize("size", [32, 38, 40, 263, 265, 65544, 65547])
def test_a_value_beside_a_refused_size_is_built_to_it(size: int) -> None:
    text = core_set._sized(0, size)
    assert len(core_set._SERDE.dumps_typed({"text": text})[1]) == size


def test_large_threads_refuses_a_memory_bound_of_no_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    large = importlib.import_module("large_threads")

    async def run(_args: Any) -> None:
        pytest.fail("reached run()")

    monkeypatch.setattr(large, "run", run)
    monkeypatch.setattr(sys, "argv", ["large_threads.py", "--k", "0"])
    with pytest.raises(SystemExit) as exited:
        large.main()
    assert exited.value.code == 2


def test_a_memory_bound_with_no_arm_selected_builds_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Conversations for ``--k`` threads are megabytes each."""
    large = importlib.import_module("large_threads")

    def conversation(*_: object) -> None:
        pytest.fail("built a conversation")

    monkeypatch.setattr(large, "conversation", conversation)
    selected = frozenset({"upstream-delta", "ours-delta"})

    asyncio.run(large.memory_bound("postgresql://x", 2, 1.0, selected))
