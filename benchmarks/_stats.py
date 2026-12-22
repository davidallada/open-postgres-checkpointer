"""Statistics for benchmark cells — and the refusal that keeps a cell honest.

One timing can read 2x faster on one run and 8x slower on the next, so a latency needs
n, a spread and a significance test:

- :func:`summarize` computes median, p50/p95/p99 and a 95 % interval for the median
  from the samples' own order statistics — no distributional assumption;
- :func:`mann_whitney_u` compares two arms at alpha = 0.05 and :func:`compare`
  returns ``"~"`` when the difference is not significant, so an arm that merely
  looks faster cannot be written down as faster;
- :func:`latency_cell` **refuses** fewer than :data:`MIN_LATENCY_SAMPLES` samples
  by raising :class:`TooFewSamples`.  A harness that cannot collect ten timings
  must say so rather than record a one-shot number.

A single value goes through :func:`value_cell` instead: an exact count (stored
bytes, rows), where a spread and a significance test add nothing, or one observation of a time or a
rate, which its unit marks as such (``results/schema.json`` lists the units of each kind).

Cells are emitted as JSON Lines to the path in ``OPC_BENCH_CELLS`` (set by
``run_all.py``); a harness run outside the driver simply emits nothing.
"""

from __future__ import annotations

import json
import math
import os
import statistics
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NotRequired, TypedDict

if TYPE_CHECKING:
    from collections.abc import Sequence

#: Below this a latency cell is refused outright.  Ten is
#: not a claim that ten is enough for a tight interval — it is the floor under
#: which the median's interval below stops meaning anything at all.
MIN_LATENCY_SAMPLES = 10

#: Significance level for :func:`compare`.
ALPHA = 0.05

#: Repetition outlier-detection floors: at least three repetitions, a median of at least
#: 0.5 (skipping zero and sub-half-ms timer jitter), and a symmetric ratio of at least 2x.
MIN_OUTLIER_REPS = 3
MIN_OUTLIER_MEDIAN = 0.5
OUTLIER_RATIO = 2.0
_RATE_METRICS = frozenset({"turns/s", "threads/s", "rows/s"})

#: The environment variables ``run_all.py`` sets to collect cells from a harness:
#: where to append them, and where the run's facts (server, host, versions,
#: commit) were written.  Unset => the harness emits nothing, which
#: is what a hand-run harness should do.
CELLS_ENV = "OPC_BENCH_CELLS"
CONTEXT_ENV = "OPC_BENCH_CONTEXT"
#: Set by ``run_all.py --jobs`` to a tag no other harness running at the same time has,
#: so their benchmark databases on the one shared server never share a name: each
#: harness drops and recreates its own (``_greenfield.bench_db_name``).
DB_TAG_ENV = "OPC_BENCH_DB_TAG"


class TooFewSamples(ValueError):
    """A latency cell was built from fewer than :data:`MIN_LATENCY_SAMPLES`."""


class Stats(TypedDict):
    """The spread recorded alongside every latency value."""

    p50: float
    p95: float
    p99: float
    median_ci95: list[float]


class Cell(TypedDict):
    """One ledger cell — the record ``results/schema.json`` validates."""

    kind: Literal["cell"]
    harness: str
    arm: str
    workload: str
    n: int
    metric: str
    value: float
    unit: str
    samples: list[float]
    stats: Stats | None
    server: dict[str, Any]
    host: dict[str, Any]
    versions: dict[str, str]
    commit: dict[str, Any]
    ts: str
    #: Which sample of a time series this is, where a harness takes one (``soak.py``).
    sample: NotRequired[int]


def quantile(samples: Sequence[float], q: float) -> float:
    """Linear-interpolated quantile, NumPy's default method, on sorted samples.

    Hand-rolled rather than :func:`statistics.quantiles` because that function
    needs ``n >= 2`` for every cut point and interpolates between *cut points*,
    not between order statistics — the two disagree in the tail, which is exactly
    where p99 lives.
    """
    if not samples:
        msg = "quantile of an empty sample"
        raise ValueError(msg)
    ordered = sorted(samples)
    if len(ordered) == 1:
        return float(ordered[0])
    pos = q * (len(ordered) - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(ordered[lo])
    return float(ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo))


def median_ci95(samples: Sequence[float]) -> tuple[float, float]:
    """Distribution-free 95 % confidence interval for the median: the order statistics
    at the ranks a Binomial(n, 1/2) count of samples below the median puts 2.5 % outside
    on each side.

    Exact and linear in ``n``, so a cell's interval can be that of every timing taken,
    which a bootstrap was too slow for. Below six samples no pair of ranks
    covers 95 %, and the interval is the sample's range.
    """
    if not samples:
        msg = "interval of an empty sample"
        raise ValueError(msg)
    ordered = sorted(samples)
    n = len(ordered)
    log_half_n = n * math.log(0.5)
    rank, below = 1, 0.0
    for i in range(n // 2):
        below += math.exp(
            math.lgamma(n + 1)
            - math.lgamma(i + 1)
            - math.lgamma(n - i + 1)
            + log_half_n
        )
        if below > 0.025:
            break
        rank = i + 1
    return (float(ordered[rank - 1]), float(ordered[n - rank]))


def summarize(samples: Sequence[float]) -> Stats:
    """p50, p95, p99 and the median's 95 % interval."""
    lo, hi = median_ci95(samples)
    return {
        "p50": quantile(samples, 0.50),
        "p95": quantile(samples, 0.95),
        "p99": quantile(samples, 0.99),
        "median_ci95": [lo, hi],
    }


def mann_whitney_u(a: Sequence[float], b: Sequence[float]) -> float:
    """Two-sided Mann-Whitney U p-value, normal approximation with tie correction.

    The normal approximation is not trustworthy below roughly ten per arm.
    :func:`latency_cell` refuses fewer than :data:`MIN_LATENCY_SAMPLES`; this function
    and :func:`compare` do not, so a verdict printed from a short run is only a hint.
    """
    if not a or not b:
        msg = "Mann-Whitney U over an empty arm"
        raise ValueError(msg)
    combined = sorted([(v, 0) for v in a] + [(v, 1) for v in b])
    ranks: list[float] = [0.0] * len(combined)
    ties: list[int] = []
    i = 0
    while i < len(combined):
        j = i
        while j + 1 < len(combined) and combined[j + 1][0] == combined[i][0]:
            j += 1
        avg = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[k] = avg
        ties.append(j - i + 1)
        i = j + 1

    n1, n2 = len(a), len(b)
    r1 = sum(r for r, (_, group) in zip(ranks, combined, strict=True) if group == 0)
    u1 = r1 - n1 * (n1 + 1) / 2.0
    u = min(u1, n1 * n2 - u1)

    mu = n1 * n2 / 2.0
    n = n1 + n2
    tie_term = sum(t**3 - t for t in ties)
    var = (n1 * n2 / 12.0) * ((n + 1) - tie_term / (n * (n - 1)))
    if var <= 0:  # every observation identical — no evidence of a difference
        return 1.0
    z = (abs(u - mu) - 0.5) / math.sqrt(var)  # continuity correction
    return min(1.0, 2.0 * (1.0 - statistics.NormalDist().cdf(z)))


def compare(a: Sequence[float], b: Sequence[float], *, alpha: float = ALPHA) -> str:
    """``"~"`` when *a* and *b* are not distinguishable at *alpha*, else the ratio.

    ``"1.84x slower"`` means the median of *a* is 1.84x the median of *b*; with no ratio
    to give (*b*'s median is 0) a significant difference reads ``"differs (ref median 0)"``.
    """
    if mann_whitney_u(a, b) >= alpha:
        return "~"
    ma, mb = statistics.median(a), statistics.median(b)
    if mb == 0:
        return "differs (ref median 0)"
    if ma == 0:
        return "differs (median 0)"
    ratio = ma / mb
    return f"{ratio:.2f}x slower" if ratio >= 1 else f"{1 / ratio:.2f}x faster"


def is_outlier_metric(metric: str) -> bool:
    """True for central timing or throughput metrics (excludes tail quantiles, counts, RSS)."""
    is_perf = metric.endswith((" (ms)", " (s)")) or metric in _RATE_METRICS
    return is_perf and "p95" not in metric and "p99" not in metric


def repetition_outliers(samples: Sequence[float]) -> list[tuple[int, float, float]]:
    """Return ``(index, value, ratio_to_median)`` for every outlier repetition.

    Needs at least :data:`MIN_OUTLIER_REPS` repetitions and a median of at least
    :data:`MIN_OUTLIER_MEDIAN`. Flags repetitions at least :data:`OUTLIER_RATIO`
    above or below the median (or non-positive against a positive median).
    """
    if len(samples) < MIN_OUTLIER_REPS:
        return []
    med = statistics.median(samples)
    if med < MIN_OUTLIER_MEDIAN:
        return []
    flagged: list[tuple[int, float, float]] = []
    for idx, x in enumerate(samples):
        ratio = float("inf") if x <= 0 else max(x / med, med / x)
        if ratio >= OUTLIER_RATIO:
            flagged.append((idx, float(x), ratio))
    return flagged


def is_noise_dominated(base: Sequence[float], fix: Sequence[float]) -> bool:
    """True when ``|median(fix) - median(base)| <= max(base_spread, fix_spread)``
    with non-zero spread."""
    if not base or not fix:
        return False
    spread = max(max(base) - min(base), max(fix) - min(fix))
    if spread <= 0:
        return False
    return abs(statistics.median(fix) - statistics.median(base)) <= spread


def _cell(
    *,
    harness: str,
    arm: str,
    workload: str,
    n: int,
    metric: str,
    value: float,
    unit: str,
    samples: Sequence[float],
    stats: Stats | None,
    context: dict[str, Any],
) -> Cell:
    return {
        "kind": "cell",
        "harness": harness,
        "arm": arm,
        "workload": workload,
        "n": n,
        "metric": metric,
        "value": float(value),
        "unit": unit,
        "samples": [float(s) for s in samples],
        "stats": stats,
        "server": context["server"],
        "host": context["host"],
        "versions": context["versions"],
        "commit": context["commit"],
        "ts": context["ts"],
    }


def latency_cell(
    *,
    harness: str,
    arm: str,
    workload: str,
    n: int,
    metric: str,
    unit: str,
    samples: Sequence[float],
    context: dict[str, Any],
) -> Cell:
    """A latency cell: median as the value, with spread and a sample floor.

    Raises :class:`TooFewSamples` below :data:`MIN_LATENCY_SAMPLES` — the refusal
    the ledger is built around.
    """
    if len(samples) < MIN_LATENCY_SAMPLES:
        msg = (
            f"{harness}/{arm}/{metric}: {len(samples)} sample(s), "
            f"below the {MIN_LATENCY_SAMPLES}-sample floor for a latency cell"
        )
        raise TooFewSamples(msg)
    return _cell(
        harness=harness,
        arm=arm,
        workload=workload,
        n=n,
        metric=metric,
        value=statistics.median(samples),
        unit=unit,
        samples=samples,
        stats=summarize(samples),
        context=context,
    )


def value_cell(
    *,
    harness: str,
    arm: str,
    workload: str,
    n: int,
    metric: str,
    value: float,
    unit: str,
    context: dict[str, Any],
) -> Cell:
    """One value, no spread: an exact count, or a single observation by its unit."""
    return _cell(
        harness=harness,
        arm=arm,
        workload=workload,
        n=n,
        metric=metric,
        value=value,
        unit=unit,
        samples=[],
        stats=None,
        context=context,
    )


def load_context() -> dict[str, Any] | None:
    """The run's facts, or ``None`` when the harness was not run by ``run_all.py``.

    A harness run by hand still prints its own table; it just has no run directory
    to write a ledger row into, and no facts to stamp it with.
    """
    path = os.environ.get(CONTEXT_ENV)
    if not path or not Path(path).exists():
        return None
    loaded: dict[str, Any] = json.loads(Path(path).read_text(encoding="utf-8"))
    return loaded


def emit(cell: Cell) -> None:
    """Append *cell* to the ledger sink, or do nothing outside ``run_all.py``.

    Outside ``run_all.py`` there is no run directory, so nothing is written.
    """
    sink = os.environ.get(CELLS_ENV)
    if not sink:
        return
    with Path(sink).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(cell, sort_keys=True) + "\n")
