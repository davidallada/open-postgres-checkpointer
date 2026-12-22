"""Unit tests for ``benchmarks/_greenfield.py`` helpers that need no database."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
import inspect
import sys
from pathlib import Path
from types import SimpleNamespace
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
    m = gf.Measurement("l", 1, 0, 0, 0, 0, 0, 0, "pglz", (), ())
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
    m = gf.Measurement("l", 1, 1, 0, 0, 0, 0, 0, "pglz", (), ())

    async def run_cell(_uri: str, wl: str, arm: Any, n: int, rep: int) -> Any:
        order.append((rep, arm.name))
        r = _result()
        return dataclasses.replace(r, workload=wl, arm=arm.name, n=n, rep=rep, m=m)

    monkeypatch.setattr(gf, "run_cell", run_cell)
    monkeypatch.setattr(s1, "_lat", _ignore)
    monkeypatch.setattr(s1, "_cell", _ignore)
    arms = ("upstream", "ours", "ours-core")
    asyncio.run(
        s1.sequential(
            "uri",
            {"W-graph": arms},
            1,
            3,
            dict.fromkeys(arms, dataclasses.replace(m, total_bytes=0)),
        )
    )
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


@pytest.mark.parametrize("workload", list(gf.WORKLOADS))
def test_a_workload_round_trips_and_times_its_writes_and_history_reads(
    workload: str,
) -> None:
    """Each shape runs as its name says (workers' writes, a resumed interrupt), and the
    timing mixin records every ``aput_writes`` and delta history read the graph makes."""
    from langgraph.checkpoint.memory import InMemorySaver

    class Timed(gf._Timed, InMemorySaver):
        pass

    shape, n = gf.WORKLOADS[workload], 3
    saver = Timed()
    saver.instrument()
    messages = gf.build_conversation(n, shape.workers)
    graph = gf.build_graph(
        messages, delta=shape.delta, workers=shape.workers, interrupts=shape.interrupts
    ).compile(checkpointer=saver)

    async def drive() -> Any:
        await gf.drive_graph(graph, messages, n, "t", shape.stride)
        return await graph.aget_state(gf.thread_config("t"))

    reads = len(saver.history_calls)
    snap = asyncio.run(drive())
    assert gf.serialized(snap.values["messages"]) == gf.serialized(messages)
    # per turn: the input and the reply, each worker, and an interrupt and its resume
    assert len(saver.write_calls) == n * (2 + shape.workers + 2 * shape.interrupts)
    invokes = n * (2 if shape.interrupts else 1)
    # the first invoke has no checkpoint to read; aget_state reads once more
    assert len(saver.history_calls) - reads == (invokes if shape.delta else 0)
    assert saver.puts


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
    m = gf.Measurement("l", 1, 1, 0, 0, 0, 0, 0, "pglz", (), ())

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
    asyncio.run(
        s6.sequential(
            "uri", 1, 3, dict.fromkeys(arms, dataclasses.replace(m, total_bytes=0))
        )
    )
    assert next(name for rep, name in order if rep == 1) == "upstream+root_idx"


def test_timed_reads_time_only_warm_pool_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After an ``ANALYZE`` each pool connection plans its reads again, and Postgres plans a
    prepared statement's first 5 executions custom; timing those moved upstream's own
    ``get`` p50 up to 3x between runs of unchanged code (#95)."""
    clock = [0.0]
    monkeypatch.setattr(gf, "time", SimpleNamespace(perf_counter=lambda: clock[0]))

    class PooledSaver:
        """Each read on the pool's next connection, in turn as ``psycopg_pool`` hands them
        out: 100 ms while the connection is planning (its first 6 reads), then 1 ms."""

        def __init__(self) -> None:
            self.reads = [0] * gf.POOL_SIZE
            self.calls = 0

        async def aget_tuple(self, config: object) -> None:
            conn = self.calls % gf.POOL_SIZE
            self.calls += 1
            self.reads[conn] += 1
            clock[0] += 0.1 if self.reads[conn] <= 6 else 0.001

    wall = asyncio.run(gf.timed_reads(cast("Any", PooledSaver())))

    assert len(wall) == gf.READ_SAMPLES
    assert max(wall) == pytest.approx(1.0)


def test_disk_cells_report_no_dead_tuple_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``measure`` runs ``VACUUM`` before it reads anything, so the count was always 0."""
    metrics: list[str] = []

    def cell(*args: object) -> None:
        metrics.append(str(args[4]))

    monkeypatch.setattr(gf, "cell", cell)

    m = gf.Measurement(
        **{
            f.name: () if f.name.endswith("per_table") else 0
            for f in dataclasses.fields(gf.Measurement)
        }
    )

    gf.emit_disk_cells("h.py", "upstream", "W1", 1, m, m, 0)

    assert "total_bytes" in metrics
    assert "dead_tuples" not in metrics
    assert "n_dead_tup" not in gf.SIZE_SQL


@pytest.mark.parametrize("harness", ["_greenfield", "core_set"])
def test_used_bytes_above_an_empty_schema_leave_its_free_space_out_once(
    monkeypatch: pytest.MonkeyPatch, harness: str
) -> None:
    """The baseline is what the empty schema stores, not the size of its files."""
    cells: dict[str, object] = {}
    empty = gf.Measurement(
        "e", 0, 100, 0, 0, 0, 0, 0, "pglz", (), (("checkpoints", 8),)
    )
    full = gf.Measurement(
        "f", 1, 1000, 0, 0, 0, 0, 0, "pglz", (), (("checkpoints", 50),)
    )
    if harness == "_greenfield":

        def cell(*args: object) -> None:
            cells[str(args[4])] = args[5]

        monkeypatch.setattr(gf, "cell", cell)
        gf.emit_disk_cells("h.py", "upstream", "W1", 1, full, empty, 0)
    else:
        core_set = importlib.import_module("core_set")

        def core_cell(*args: object) -> None:
            cells[str(args[3])] = args[4]

        async def measure(*_: object) -> Any:
            return full

        monkeypatch.setattr(core_set, "_cell", core_cell)
        monkeypatch.setattr(gf, "measure", measure)
        line = asyncio.run(core_set._disk("uri", "upstream", "W1", 1, empty))
        assert f"used-above-empty={858:>14,} " in line

    assert cells["used_bytes_above_empty_schema"] == 950 - 92
    assert cells["bytes_above_empty_schema"] == 900
