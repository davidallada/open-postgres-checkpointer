"""Unit tests for ``benchmarks/_greenfield.latency`` cell sampling.

A latency cell records its ``value`` (the median) and its spread from every timing
collected. When there are more than :data:`CELL_SAMPLES`, ``latency`` stores a
quantile-preserving sample of them — one whose median
and p95 match the full timing — not a strided pick that can line up with a fixed
put order and bias the cell. These tests pin that down without a database.
"""

from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
gf = importlib.import_module("_greenfield")

#: The context ``_greenfield._CONTEXT`` carries into each cell. ``latency`` writes
#: nothing when it is ``None``; ``_cell`` requires these keys, so a bare ``{}`` is
#: not enough to capture a cell.
_CONTEXT: dict[str, Any] = {
    "server": {},
    "host": {},
    "versions": {},
    "commit": {},
    "ts": "2026-01-01T00:00:00+00:00",
}
#: A fixed put order where every fourth put is fast and the rest are slow.
_SKEWED = [1.0, 100.0, 100.0, 100.0] * 200


def _capture(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, samples: list[float]
) -> dict[str, Any]:
    """Record one latency cell for *samples* and return it as a dict."""
    monkeypatch.setattr(gf, "_CONTEXT", _CONTEXT)
    cells = tmp_path / "cells.jsonl"
    monkeypatch.setenv("OPC_BENCH_CELLS", str(cells))
    gf.latency("h", "arm", "wl", 1, "aput_ms", samples)
    lines = cells.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1, f"expected one cell, got {len(lines)}"
    return json.loads(lines[0])


def test_cell_median_stays_true_to_the_whole_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The bias: a strided pick can keep only the fast puts and shrink the median.

    800 samples, three in each group of four being slow (100.0), so a
    ``samples[::4]`` stride keeps only the fast (1.0) puts and reports a median of
    1.0 against a full-sample median of 100.0.
    """
    cell = _capture(monkeypatch, tmp_path, _SKEWED)
    lo = gf._stats.quantile(_SKEWED, 0.495)
    hi = gf._stats.quantile(_SKEWED, 0.505)
    assert lo <= cell["value"] <= hi
    # `run_all` prints its figures from the stored samples, not from `value`
    assert lo <= gf._stats.quantile(cell["samples"], 0.5) <= hi


def test_cell_p95_stays_true_to_the_whole_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The tail: a strided pick can hide the slow puts that set p95."""
    cell = _capture(monkeypatch, tmp_path, _SKEWED)
    lo = gf._stats.quantile(_SKEWED, 0.94)
    hi = gf._stats.quantile(_SKEWED, 0.96)
    assert lo <= cell["stats"]["p95"] <= hi
    assert lo <= gf._stats.quantile(cell["samples"], 0.95) <= hi


@pytest.mark.parametrize("n", [150, gf.CELL_SAMPLES])
def test_small_runs_keep_every_sample(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, n: int
) -> None:
    """With at most ``CELL_SAMPLES`` samples, the cell keeps them all, rounded."""
    samples = [x * 0.123456 for x in range(n)]
    cell = _capture(monkeypatch, tmp_path, samples)
    assert sorted(cell["samples"]) == sorted(round(s, 4) for s in samples)


@pytest.mark.parametrize("n", [gf.CELL_SAMPLES + 1, 5000])
def test_large_runs_are_capped_and_include_the_ends(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, n: int
) -> None:
    """More than ``CELL_SAMPLES`` samples are capped; smallest and largest kept."""
    samples = [float(x) for x in range(n)]
    cell = _capture(monkeypatch, tmp_path, samples)
    assert len(cell["samples"]) == gf.CELL_SAMPLES
    assert min(cell["samples"]) == min(samples)
    assert max(cell["samples"]) == max(samples)


def test_a_capped_cells_interval_is_the_whole_runs_not_the_kept_samples(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The interval narrows with the timings taken, not with the 200 the cell stores."""
    samples = [float(x) for x in range(5000)]
    cell = _capture(monkeypatch, tmp_path, samples)
    assert cell["stats"]["median_ci95"] == [2430.0, 2569.0]
    lo, hi = gf._stats.summarize(cell["samples"])["median_ci95"]
    assert hi - lo > 4 * (2569.0 - 2430.0)


@pytest.mark.parametrize(
    ("n", "lo", "hi"),
    # the published ranks of the distribution-free 95 % interval for a median
    [(10, 2, 9), (100, 40, 61)],
)
def test_the_medians_interval_is_the_order_statistics_at_the_binomial_ranks(
    n: int, lo: int, hi: int
) -> None:
    samples = [float(x) for x in range(n, 0, -1)]
    assert gf._stats.median_ci95(samples) == (float(lo), float(hi))


def test_a_significant_difference_from_a_zero_median_is_not_reported_as_none() -> None:
    """'~' means indistinguishable; a difference that tested significant is not that."""
    zeros = [0.0] * 20
    ones = [1.0] * 20
    assert gf._stats.mann_whitney_u(ones, zeros) < gf._stats.ALPHA
    assert gf._stats.compare(ones, zeros) != "~"
    assert gf._stats.compare(zeros, ones) == "differs (median 0)"
