"""Unit tests for the commit A/B table (``benchmarks/_ab.py``). No database: the runs are
fixture ledger directories with ``four_arm.py.out`` lines in the harness's own format."""

from __future__ import annotations

import importlib
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

BENCH = Path(__file__).resolve().parents[1] / "benchmarks"
sys.path.insert(0, str(BENCH))
_ab = importlib.import_module("_ab")
_facts = importlib.import_module("_facts")

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.usefixtures("isolated_git_config")


def _conc(rep: int, arm: str, turns_per_s: float) -> str:
    return (
        f"CONC W-delta  K=1   rep={rep} {arm:<18} turns/s={turns_per_s:8.1f} "
        "aput p50/p95=1.97/7.50ms client cpu/turn=12.09ms rss growth=1.2MB puts=300 "
        "roundtrip=ok(1 threads)"
    )


def _run_dir(
    root: Path,
    name: str,
    sha: str,
    turns: list[float],
    ts: str = "2026-01-01T00:00:00+00:00",
) -> Path:
    """A ledger directory of one run: ours's K=1 turns/s per repetition, plus lines the
    table must skip (an aggregate, a lag run)."""
    d = root / name
    d.mkdir()
    lines = [_conc(rep, "ours", t) for rep, t in enumerate(turns)]
    lines += [
        "CONC-MEDIAN W-delta  K=1   ours               aput p50 per rep=1.97ms median=1.97ms",
        "LAG  W-delta  K=1   ours               loop lag p50/p95=0.19/1.46ms",
    ]
    (d / "four_arm.py.out").write_text("\n".join(lines) + "\n", encoding="utf-8")
    record = {
        "commit": {"sha": sha, "short_sha": sha[:7], "dirty": False},
        "verdict": "PASS",
        "host": {"contended": False, "io_full_peak": 0.0},
        "cmd": "uv run python benchmarks/four_arm.py --ks 1",
        "stdout_path": "four_arm.py.out",
        "ts": ts,
    }
    (d / "four_arm.py.json").write_text(json.dumps(record), encoding="utf-8")
    return d


def test_summarize_writes_the_table_beside_the_last_run_and_keeps_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The directories can be named in any order; a committed table is never replaced."""
    base, fix = "6" * 40, "3" * 40
    first = _run_dir(tmp_path, "b", base, [1.0], ts="2026-01-01T00:00:00+00:00")
    last = _run_dir(tmp_path, "f", fix, [2.0], ts="2026-01-01T02:00:00+00:00")
    middle = _run_dir(tmp_path, "b2", base, [1.0], ts="2026-01-01T01:00:00+00:00")
    argv = ["--summarize", str(first), str(last), str(middle)]

    assert _ab.main(argv) == 0

    assert list(tmp_path.glob("*/_ab.md")) == [last / "_ab.md"]
    (last / "_ab.md").write_text("committed", encoding="utf-8")
    capsys.readouterr()
    with pytest.raises(SystemExit, match="already exists"):
        _ab.main(argv)
    assert (last / "_ab.md").read_text(encoding="utf-8") == "committed"
    assert "# A/B: base" in capsys.readouterr().out


def test_table_pools_every_repetition_of_both_runs_per_commit(tmp_path: Path) -> None:
    # PR 69's ours K=1 turns/s: base 66c50f9, fix 3ec23f6, run base, fix, base, fix.
    base, fix = "6" * 40, "3" * 40
    dirs = [
        _run_dir(tmp_path, "b1", base, [40.7, 45.1, 42.7]),
        _run_dir(tmp_path, "f1", fix, [41.0, 42.9, 40.6]),
        _run_dir(tmp_path, "b2", base, [39.5, 38.2, 40.0]),
        _run_dir(tmp_path, "f2", fix, [46.3, 36.6, 52.8]),
    ]

    table = _ab.summarize(dirs)

    assert (
        "| CONC W-delta K=1 | ours | turns/s | 6 | 40.35 | 38.2..45.1 | 6.9 "
        "| 6 | 41.95 | 36.6..52.8 | 16.2 | +1.6 (+4.0%) | noise |"
    ) in table.splitlines()
    assert "| CONC W-delta K=1 | ours | aput p95 (ms) | 6 | 7.5 |" in table
    assert "CONC-MEDIAN" not in table
    assert "loop lag" not in table


def test_runs_are_listed_in_the_order_they_ran(tmp_path: Path) -> None:
    """In #88's ``i88ab2`` pair the fix ran first (04:23Z) and the base second (05:05Z);
    the list follows each record's ``ts``, while the first directory stays the base."""
    dirs = [
        _run_dir(tmp_path, "base", "a" * 40, [1.0], "2026-12-14T05:05:00+00:00"),
        _run_dir(tmp_path, "fix", "b" * 40, [2.0], "2026-12-14T04:23:00+00:00"),
    ]
    table = _ab.summarize(dirs)
    assert table.index("- `fix`") < table.index("- `base`")
    assert table.startswith(f"# A/B: base {'a' * 7}, fix {'b' * 7}")


def test_a_side_without_the_row_shows_no_change(tmp_path: Path) -> None:
    dirs = [
        _run_dir(tmp_path, "b", "a" * 40, [10.0]),
        _run_dir(tmp_path, "f", "b" * 40, []),
    ]
    row = "| CONC W-delta K=1 | ours | turns/s | 1 | 10 | 10..10 | 0 | 0 | - | - | - | - | - |"
    assert row in _ab.summarize(dirs).splitlines()


def test_parse_reads_two_word_arms_op_lines_and_thousands() -> None:
    text = """\
W-graph  N=400   rep=1 upstream pipeline total=    3,571,712 toast='pglz' seed=    8.3s put_p50/p95(last50)=1.32/2.60ms
     aget_delta_channel_history W-delta N=400 rep=0 ours: calls=392 wall p50/p95=16.60/37.96ms statement p50/p95=11.16/30.14ms
SYNC W-graph N=400   rep=0 ours sync      puts=1200 put p50/p95(last50)=0.90/1.10ms
"""
    reps = _ab.parse_reps(text)
    assert reps == {
        ("W-graph N=400", "upstream pipeline", "total"): [3571712.0],
        ("W-graph N=400", "upstream pipeline", "seed (s)"): [8.3],
        ("W-graph N=400", "upstream pipeline", "put_p50(last50) (ms)"): [1.32],
        ("W-graph N=400", "upstream pipeline", "put_p95(last50) (ms)"): [2.60],
        ("aget_delta_channel_history W-delta N=400", "ours", "calls"): [392.0],
        ("aget_delta_channel_history W-delta N=400", "ours", "wall p50 (ms)"): [16.60],
        ("aget_delta_channel_history W-delta N=400", "ours", "wall p95 (ms)"): [37.96],
        ("aget_delta_channel_history W-delta N=400", "ours", "statement p50 (ms)"): [
            11.16
        ],
        ("aget_delta_channel_history W-delta N=400", "ours", "statement p95 (ms)"): [
            30.14
        ],
        ("SYNC W-graph N=400", "ours sync", "puts"): [1200.0],
        ("SYNC W-graph N=400", "ours sync", "put p50(last50) (ms)"): [0.90],
        ("SYNC W-graph N=400", "ours sync", "put p95(last50) (ms)"): [1.10],
    }


def test_an_ab_needs_exactly_two_commits(tmp_path: Path) -> None:
    dirs = [
        _run_dir(tmp_path, "a", "a" * 40, [1.0]),
        _run_dir(tmp_path, "b", "a" * 40, [2.0]),
    ]
    with pytest.raises(SystemExit, match="exactly two commits"):
        _ab.summarize(dirs)


def test_checkout_is_the_named_commit_and_clean(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(  # noqa: S603 — fixed git arguments
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args],  # noqa: S607
            cwd=repo,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-q")
    for text in ("one", "two"):
        (repo / "f.txt").write_text(text, encoding="utf-8")
        git("add", "f.txt")
        git("commit", "-q", "-m", text)
    first = git("rev-parse", "HEAD~1")

    _ab.checkout(repo, first, tmp_path / "tree")

    facts = _facts.commit_facts(tmp_path / "tree")
    assert (facts["sha"], facts["dirty"]) == (first, False)
    assert (tmp_path / "tree" / "f.txt").read_text(encoding="utf-8") == "one"


def test_parse_reads_split_lines() -> None:
    # A real line from benchmarks/results/2026-12-13-66c50f9-ab1/four_arm.py.out.
    line = (
        "     split W-delta K=1 rep=0 ours: pool_wait p50/p95=0.02/0.06ms "
        "statement p50/p95=1.52/4.67ms codec_queue p50/p95=0.00/1.52ms "
        "codec_run p50/p95=0.00/0.35ms codec_resume p50/p95=0.00/0.35ms "
        "other p50/p95=0.05/0.21ms"
    )
    metrics = {metric: xs for (_, _, metric), xs in _ab.parse_reps(line).items()}
    assert metrics == {
        "pool_wait p50 (ms)": [0.02],
        "pool_wait p95 (ms)": [0.06],
        "statement p50 (ms)": [1.52],
        "statement p95 (ms)": [4.67],
        "codec_queue p50 (ms)": [0.0],
        "codec_queue p95 (ms)": [1.52],
        "codec_run p50 (ms)": [0.0],
        "codec_run p95 (ms)": [0.35],
        "codec_resume p50 (ms)": [0.0],
        "codec_resume p95 (ms)": [0.35],
        "other p50 (ms)": [0.05],
        "other p95 (ms)": [0.21],
    }


def test_an_unreadable_repetition_line_is_an_error() -> None:
    with pytest.raises(ValueError, match="cannot read"):
        _ab.parse_reps("W-delta  N=400   rep=0 ours")


def test_an_unreadable_steps_line_is_an_error() -> None:
    with pytest.raises(ValueError, match="cannot read"):
        _ab.parse_reps("b9-plain-edge upstream steps=400")


#: Benchmark 6's upstream line from
#: benchmarks/results/2026-12-13-18e81d7-concurrency/core_set.py.out, from ``wall=`` on.
_B6_HEAD = "b6-plain-elephant        upstream steps=1000  wall=15,184ms mouse step p50/p95=748.97/3029.29ms max=3038"
_B6_OLD = f"{_B6_HEAD} elephant steps=4221 3005 3012ms mouse steps during it=400 p50/p95=2738.68/3035.44ms max=3038 values=ok"
#: The same numbers in the suffix core_set.py writes now.
_B6_NEW = (
    f"{_B6_HEAD} elephant step0=4221ms elephant step1=3005ms elephant step2=3012ms "
    "during n=400 during p50/p95=2738.68/3035.44ms during max=3038 values=ok"
)


def test_a_metric_named_twice_in_one_line_is_an_error() -> None:
    """A committed benchmark 6 line names ``max`` twice; it must not pool into n=2."""
    with pytest.raises(ValueError, match="'max' named twice"):
        _ab.parse_reps(_B6_OLD)


def test_parse_reads_every_benchmark_6_elephant_metric() -> None:
    reps = _ab.parse_reps(_B6_NEW)
    where, arm = "b6-plain-elephant steps=1000", "upstream"
    assert {metric: xs for (_, _, metric), xs in reps.items()} == {
        "wall (ms)": [15184.0],
        "mouse step p50 (ms)": [748.97],
        "mouse step p95 (ms)": [3029.29],
        "max": [3038.0],
        "elephant step0 (ms)": [4221.0],
        "elephant step1 (ms)": [3005.0],
        "elephant step2 (ms)": [3012.0],
        "during n": [400.0],
        "during p50 (ms)": [2738.68],
        "during p95 (ms)": [3035.44],
        "during max": [3038.0],
    }
    assert {(w, a) for w, a, _ in reps} == {(where, arm)}


#: Benchmark 9's lines from benchmarks/results/2026-12-14-65f984b-i88b9q1/core_set.py.out,
#: shortened: an arm's line, then its indented line, which the table skips.
_B9_LINES = """\
## 9. Small-value floor — 400 steps
b9-plain-edge            upstream steps=400   total=     2,727,936 above-empty=     2,482,176 per-table={'checkpoints': 1572864} aput p50/p95=1.47/2.86ms get p50/p95={get}/4.09ms
    b9-plain-edge upstream: rss growth=0.1MB roundtrip=ok
"""


def _core_set_dir(root: Path, name: str, sha: str, get_p50: float) -> Path:
    """A ledger directory of one ``core_set.py --benches 9`` run, with its sidecars."""
    d = root / name
    d.mkdir()
    (d / "core_set.py.out").write_text(
        _B9_LINES.replace("{get}", f"{get_p50:.2f}"), encoding="utf-8"
    )
    record = {
        "commit": {"sha": sha, "short_sha": sha[:7], "dirty": False},
        "verdict": "PASS",
        "host": {"contended": False, "io_full_peak": 0.0},
        "cmd": "uv run python benchmarks/core_set.py --benches 9",
        "stdout_path": "core_set.py.out",
        "ts": "2026-01-01T00:00:00+00:00",
    }
    (d / "core_set.py.json").write_text(json.dumps(record), encoding="utf-8")
    for sidecar in ("core_set.py.context.json", "_context.json", "_env.json"):
        (d / sidecar).write_text("{}", encoding="utf-8")
    return d


def test_table_reads_a_core_set_run(tmp_path: Path) -> None:
    """``--summarize`` reads each run's own record and output, not four-arm's (#95)."""
    dirs = [
        _core_set_dir(tmp_path, "b", "a" * 40, 1.28),
        _core_set_dir(tmp_path, "f", "b" * 40, 3.98),
    ]
    table = _ab.summarize(dirs).splitlines()
    assert (
        "| b9-plain-edge steps=400 | upstream | get p50 (ms) | 1 | 1.28 | 1.28..1.28 | 0 "
        "| 1 | 3.98 | 3.98..3.98 | 0 | +2.7 (+210.9%) | - |"
    ) in table
    assert (
        "| b9-plain-edge steps=400 | upstream | above-empty | 1 | 2,482,176 |"
        in "\n".join(table)
    )


def test_a_directory_without_one_run_record_is_refused(tmp_path: Path) -> None:
    d = _core_set_dir(tmp_path, "b", "a" * 40, 1.0)
    (d / "core_set.py.json").unlink()
    with pytest.raises(SystemExit, match="one run record"):
        _ab.summarize([d, _core_set_dir(tmp_path, "f", "b" * 40, 1.0)])


#: A runner that writes a ledger directory and then fails, as run_all.py does on a FAIL.
_FAILING_RUNNER = """
import pathlib, sys
run = pathlib.Path("benchmarks/results/2026-01-01-abc1234-ab1")
run.mkdir(parents=True)
(run / "four_arm.py.out").write_text("Traceback ...")
print("# ledger: benchmarks/results/2026-01-01-abc1234-ab1")
sys.exit(1)
"""


def test_a_failed_run_is_kept_outside_the_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tree, scratch, results = tmp_path / "tree", tmp_path / "tmp", tmp_path / "results"
    (tree / "benchmarks").mkdir(parents=True)
    (tree / "benchmarks" / "run_all.py").write_text(_FAILING_RUNNER, encoding="utf-8")
    scratch.mkdir()
    monkeypatch.setattr(_ab, "RESULTS", results)
    monkeypatch.setattr(_ab.tempfile, "tempdir", str(scratch))

    with pytest.raises(SystemExit, match="kept at"):
        _ab._run(tree, "ab1", [])

    kept = scratch / "opc-ab-failed-2026-01-01-abc1234-ab1" / "four_arm.py.out"
    assert kept.read_text(encoding="utf-8") == "Traceback ..."
    assert not results.exists()


def _arm_run_dir(
    root: Path, name: str, sha: str, arm_turns: dict[str, list[float]]
) -> Path:
    """A ledger directory with multiple arms' K=1 turns/s repetitions."""
    d = root / name
    d.mkdir()
    lines = [
        _conc(rep, arm, t)
        for arm, turns in arm_turns.items()
        for rep, t in enumerate(turns)
    ]
    (d / "four_arm.py.out").write_text("\n".join(lines) + "\n", encoding="utf-8")
    record = {
        "commit": {"sha": sha, "short_sha": sha[:7], "dirty": False},
        "verdict": "PASS",
        "host": {"contended": False, "io_full_peak": 0.0},
        "cmd": "uv run python benchmarks/four_arm.py --ks 1",
        "stdout_path": "four_arm.py.out",
        "ts": "2026-01-01T00:00:00+00:00",
    }
    (d / "four_arm.py.json").write_text(json.dumps(record), encoding="utf-8")
    return d


def test_summarize_flags_noise_dominated_and_passes_clear_signal(
    tmp_path: Path,
) -> None:
    """Cells where max repetition spread >= |median delta| are flagged ``noise``;
    cells where |median delta| > spread (or zero-spread exact counts) are not."""
    base, fix = "a" * 40, "b" * 40
    dirs = [
        _arm_run_dir(
            tmp_path,
            "b",
            base,
            {"ours": [40.0, 45.0, 42.0], "upstream": [40.0, 41.0, 40.5]},
        ),
        _arm_run_dir(
            tmp_path,
            "f",
            fix,
            {"ours": [41.0, 46.0, 43.0], "upstream": [55.0, 56.0, 55.5]},
        ),
    ]

    table = _ab.summarize(dirs)
    rows = table.splitlines()

    # Noise-dominated: |43 - 42| = 1 <= max(5, 5)
    assert (
        "| CONC W-delta K=1 | ours | turns/s | 3 | 42 | 40..45 | 5 "
        "| 3 | 43 | 41..46 | 5 | +1 (+2.4%) | noise |"
    ) in rows
    # Clear signal: |55.5 - 40.5| = 15 > max(1, 1)
    assert (
        "| CONC W-delta K=1 | upstream | turns/s | 3 | 40.5 | 40..41 | 1 "
        "| 3 | 55.5 | 55..56 | 1 | +15 (+37.0%) | - |"
    ) in rows
    # Exact count with zero spread is not flagged as noise.
    assert (
        "| CONC W-delta K=1 | ours | puts | 3 | 300 | 300..300 | 0 "
        "| 3 | 300 | 300..300 | 0 | +0 (+0.0%) | - |"
    ) in rows
    assert "Summary: " in table
    assert "1 noise-dominated" in table


def test_summarize_flags_per_side_outlier_repetitions(tmp_path: Path) -> None:
    """An injected outlier repetition on base or fix is flagged in the note column."""
    base, fix = "a" * 40, "b" * 40
    dirs = [
        _arm_run_dir(
            tmp_path,
            "b",
            base,
            {"ours": [40.0, 41.0, 40.5], "upstream": [40.0, 41.0, 15.0]},
        ),
        _arm_run_dir(
            tmp_path,
            "f",
            fix,
            {"ours": [40.0, 41.0, 15.0], "upstream": [40.5, 41.0, 40.0]},
        ),
    ]

    table = _ab.summarize(dirs)
    rows = table.splitlines()

    assert (
        "| CONC W-delta K=1 | ours | turns/s | 3 | 40.5 | 40..41 | 1 "
        "| 3 | 40 | 15..41 | 26 | -0.5 (-1.2%) | noise, fix outlier |"
    ) in rows
    assert (
        "| CONC W-delta K=1 | upstream | turns/s | 3 | 40 | 15..41 | 26 "
        "| 3 | 40.5 | 40..41 | 1 | +0.5 (+1.2%) | noise, base outlier |"
    ) in rows
    assert "2 row(s) with outlier repetition(s)." in table


def test_summarize_footer_counts_one_sided_outlier_rows_unambiguously(
    tmp_path: Path,
) -> None:
    """A one-sided row with an outlier repetition is counted separately from compared rows."""
    base, fix = "a" * 40, "b" * 40
    dirs = [
        _arm_run_dir(tmp_path, "b", base, {"ours": [40.0, 41.0, 15.0]}),
        _arm_run_dir(tmp_path, "f", fix, {}),
    ]

    table = _ab.summarize(dirs)
    rows = table.splitlines()

    assert (
        "| CONC W-delta K=1 | ours | turns/s | 3 | 40 | 15..41 | 26 "
        "| 0 | - | - | - | - | base outlier |"
    ) in rows
    assert (
        "Summary: 0 compared row(s) (0 noise-dominated); "
        "1 row(s) with outlier repetition(s)."
    ) in rows


def test_stats_outlier_and_noise_helpers() -> None:
    _stats = importlib.import_module("_stats")

    assert _stats.repetition_outliers([10.0, 10.2, 10.5]) == []
    assert _stats.repetition_outliers([10.0, 50.0]) == []  # n < 3
    assert _stats.repetition_outliers([0.01, 0.01, 0.05]) == []  # median < 0.5
    assert _stats.repetition_outliers([10.0, 10.0, 20.0]) == [(2, 20.0, 2.0)]
    assert _stats.repetition_outliers([10.0, 10.0, 5.0]) == [(2, 5.0, 2.0)]
    assert _stats.repetition_outliers([1.0, 1.0, 0.0])[0][:2] == (2, 0.0)

    assert not _stats.is_noise_dominated([], [1.0, 2.0])
    assert not _stats.is_noise_dominated([5.0, 5.0], [5.0, 5.0])
    assert _stats.is_noise_dominated([10.0, 12.0], [11.0, 13.0])
    assert _stats.is_noise_dominated([10.0, 12.0], [12.0, 14.0])  # delta == spread
    assert not _stats.is_noise_dominated([10.0, 11.0], [15.0, 16.0])

    assert _stats.is_outlier_metric("aput p50 (ms)")
    assert _stats.is_outlier_metric("seed (s)")
    assert _stats.is_outlier_metric("turns/s")
    assert not _stats.is_outlier_metric("aput p95 (ms)")
    assert not _stats.is_outlier_metric("puts")
    assert not _stats.is_outlier_metric("rss growth (MB)")


def _fake_commits(
    monkeypatch: pytest.MonkeyPatch, results: Path, run: Callable[..., Path]
) -> None:
    """``main`` with two made-up commits, no checkout and *run* in place of the harness."""

    def rev_parse(*args: str, cwd: Path) -> str:
        return args[-1].removesuffix("^{commit}") * 40

    def no_checkout(*_: object) -> None:
        pass

    monkeypatch.setattr(_ab, "RESULTS", results)
    monkeypatch.setattr(_ab, "_git", rev_parse)
    monkeypatch.setattr(_ab, "checkout", no_checkout)
    monkeypatch.setattr(_ab, "_run", run)


def test_an_ab_whose_directories_are_taken_stops_before_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    today = time.strftime("%Y-%m-%d", time.gmtime())
    (tmp_path / f"{today}-{'a' * 7}-ab1").mkdir()

    def run(*_: object) -> Path:
        pytest.fail("ran a harness")

    _fake_commits(monkeypatch, tmp_path, run)

    with pytest.raises(SystemExit, match="--tag"):
        _ab.main(["a", "b"])


def test_a_tag_names_the_run_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    today = time.strftime("%Y-%m-%d", time.gmtime())
    (tmp_path / f"{today}-{'a' * 7}-ab1").mkdir()
    tags: list[str] = []

    def run(_tree: Path, tag: str, _args: list[str]) -> Path:
        tags.append(tag)
        return tmp_path

    def table(_dirs: object) -> str:
        return ""

    _fake_commits(monkeypatch, tmp_path, run)
    monkeypatch.setattr(_ab, "summarize", table)

    assert _ab.main(["a", "b", "--tag", "again"]) == 0

    assert tags == ["again-ab1", "again-ab1", "again-ab2", "again-ab2"]


def test_a_passed_run_never_replaces_a_ledger_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tree, scratch, results = tmp_path / "tree", tmp_path / "tmp", tmp_path / "results"
    (tree / "benchmarks").mkdir(parents=True)
    (tree / "benchmarks" / "run_all.py").write_text(
        _FAILING_RUNNER.replace("sys.exit(1)", "sys.exit(0)"), encoding="utf-8"
    )
    earlier = results / "2026-01-01-abc1234-ab1"
    earlier.mkdir(parents=True)
    (earlier / "four_arm.py.out").write_text("first", encoding="utf-8")
    scratch.mkdir()
    monkeypatch.setattr(_ab, "RESULTS", results)
    monkeypatch.setattr(_ab.tempfile, "tempdir", str(scratch))

    with pytest.raises(SystemExit, match="already exists"):
        _ab._run(tree, "ab1", [])

    assert (earlier / "four_arm.py.out").read_text(encoding="utf-8") == "first"
    (kept,) = scratch.glob("opc-ab-kept-*/*/four_arm.py.out")
    assert kept.read_text(encoding="utf-8") == "Traceback ..."
