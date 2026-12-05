"""Unit tests for ``benchmarks/_greenfield.py`` helpers that need no database."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
import inspect
import sys
from pathlib import Path
from typing import Any, cast

import pytest
from psycopg.conninfo import conninfo_to_dict

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
gf = importlib.import_module("_greenfield")


@pytest.mark.parametrize(
    "base",
    [
        "postgresql://u:p@h:5432/postgres",
        "postgresql:///postgres?host=/var/run/postgresql",  # unix socket, no netloc
        "postgresql://u:p@h:5432/postgres?dbname=postgres",  # dbname in the query wins
        "host=h user=u dbname=postgres",  # key=value DSN
    ],
)
def test_db_uri_targets_the_bench_database(base: str) -> None:
    """Every conninfo form must land on the bench database, never the user's own."""
    assert conninfo_to_dict(gf.db_uri(base, "opc_bench_x"))["dbname"] == "opc_bench_x"


def _result() -> Any:
    """A report-ready Result."""
    m = gf.Measurement("l", 1, 0, 0, 0, 0, 0, 0, 0, "pglz", (), ())
    times = [1.0] * 12
    return gf.Result(
        workload="W1",
        arm="upstream",
        n=1,
        rep=0,
        m=m,
        seed_s=0.0,
        put_ms=times,
        get_ms=times,
        state_ms=[],
        blob_types={},
    )


def _ignore(*_: object) -> None:
    """A stand-in for a reporter or cell writer that the test does not read."""


def test_s1_sequential_rotates_the_arms_per_repeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s1 = importlib.import_module("four_arm")
    order: list[tuple[int, str]] = []
    m = gf.Measurement("l", 1, 1, 0, 0, 0, 0, 0, 0, "pglz", (), ())

    async def run_cell(_uri: str, wl: str, arm: Any, n: int, rep: int) -> Any:
        order.append((rep, arm.name))
        r = _result()
        return dataclasses.replace(r, workload=wl, arm=arm.name, n=n, rep=rep, m=m)

    monkeypatch.setattr(gf, "run_cell", run_cell)
    monkeypatch.setattr(s1, "_lat", _ignore)
    monkeypatch.setattr(s1, "_cell", _ignore)
    arms = ("upstream", "ours", "ours-core")
    asyncio.run(s1.sequential("uri", {"W-graph": arms}, 1, 3, dict.fromkeys(arms, 0)))
    assert [name for rep, name in order if rep == 1] == [
        "ours",
        "ours-core",
        "upstream",
    ]


def test_core_saver_overrides_name_methods_its_base_still_has() -> None:
    """benchmarks/ is not type-checked, so @override is enforced here: a src rename or
    re-signature would otherwise leave the put split reading zero without an error."""
    members = cast("dict[str, Any]", vars(gf.CoreSaver))
    overrides = {
        name: fn for name, fn in members.items() if getattr(fn, "__override__", False)
    }
    assert set(overrides) == {
        "_connection",
        "_fetch",
        "_fetch_tuples",
        "_on_codec_thread",
    }
    for name, fn in overrides.items():
        base = getattr(gf.AsyncOpenPostgresCheckpointer, name)
        assert list(inspect.signature(fn).parameters) == list(
            inspect.signature(base).parameters
        ), name


def test_a_database_tag_names_every_benchmark_database_apart() -> None:
    """``run_all.py --jobs`` runs harnesses on one server; without the tag two of them
    would drop and recreate each other's databases mid-run."""
    import os
    import subprocess

    bench = Path(__file__).resolve().parents[1] / "benchmarks"
    script = (
        f"import sys; sys.path.insert(0, {str(bench)!r}); import _greenfield as gf; "
        "print(gf.bench_db_name('gf_w1_zstd3_100_0'))"
    )
    env = {**os.environ, "OPC_BENCH_DB_TAG": "j3_"}
    out = subprocess.run(  # noqa: S603 - sys.executable and a fixed script
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    assert out.stdout.strip() == "opc_bench_j3_gf_w1_zstd3_100_0"
    assert gf.bench_db_name("gf_w1_zstd3_100_0") == "opc_bench_gf_w1_zstd3_100_0"


def test_reset_peak_rss_refuses_a_host_that_is_not_linux(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gf.sys, "platform", "darwin")
    with pytest.raises(RuntimeError, match="dev container"):
        gf.reset_peak_rss()


def test_s6_sequential_rotates_the_arms_per_repeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s6 = importlib.import_module("list_index")
    order: list[tuple[int, str]] = []
    m = gf.Measurement("l", 1, 1, 0, 0, 0, 0, 0, 0, "pglz", (), ())

    async def run_cell(_uri: str, wl: str, arm: Any, n: int, rep: int) -> Any:
        order.append((rep, arm.name))
        r = _result()
        return dataclasses.replace(r, workload=wl, arm=arm.name, n=n, rep=rep, m=m)

    arms = ("upstream", "upstream+root_idx", "ours")
    monkeypatch.setattr(gf, "run_cell", run_cell)
    monkeypatch.setattr(s6, "GRAPH_ARMS", {"W-graph": arms})
    monkeypatch.setattr(s6, "_BASE", {"W-graph": ("upstream",)})
    monkeypatch.setattr(s6, "_lat", _ignore)
    monkeypatch.setattr(s6, "_cell", _ignore)
    asyncio.run(s6.sequential("uri", 1, 3, dict.fromkeys(arms, 0)))
    assert next(name for rep, name in order if rep == 1) == "upstream+root_idx"
