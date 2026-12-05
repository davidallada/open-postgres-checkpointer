"""Unit tests for the benchmark runner and its facts (``benchmarks/run_all.py``,
``benchmarks/_facts.py``). Each harness here is a tiny script run as a real subprocess;
no database is needed: ``_build_context`` (the only step that connects) is replaced.
"""

from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

BENCH = Path(__file__).resolve().parents[1] / "benchmarks"
sys.path.insert(0, str(BENCH))
run_all = importlib.import_module("run_all")
_facts = importlib.import_module("_facts")
_stats = importlib.import_module("_stats")

if TYPE_CHECKING:
    from collections.abc import Callable

#: A harness that writes two cells, the way a real one does through ``_stats``.
_TWO_CELLS = f"""
import sys
sys.path.insert(0, {str(BENCH)!r})
import _stats
ctx = _stats.load_context()
for metric in ("table_bytes:checkpoint_blobs", "total_bytes"):
    _stats.emit(_stats.value_cell(harness="h.py", arm="upstream", workload="w", n=1,
        metric=metric, value=100, unit="bytes", context=ctx))
"""


def _context() -> dict[str, Any]:
    """The facts ``_build_context`` would collect, without a server."""
    return {
        "server": {
            "provenance": "t",
            "image_digest": "x",
            "settings": {},
            "settings_missing": [],
            "error": "",
        },
        "versions": {"python": "3"},
        "commit": {"sha": "a", "short_sha": "a", "dirty": False},
        "ts": "t",
    }


def _run_context() -> dict[str, Any]:
    """What ``main`` hands ``_run_one``: the facts plus the suite-start host sample."""
    return {**_context(), "_samples": {"start": _facts.host_sample()}}


@pytest.fixture
def fake_suite(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Callable[[str], Path]:
    """Point ``main`` at a temporary results root and a single harness *source*."""
    results = tmp_path / "benchmarks" / "results"
    monkeypatch.setattr(run_all, "HERE", results.parent)
    monkeypatch.setattr(run_all, "RESULTS", results)

    def build_context(_commit: dict[str, Any]) -> dict[str, Any]:
        return _context()

    monkeypatch.setattr(run_all, "_build_context", build_context)

    def install(source: str) -> Path:
        harness = tmp_path / "h.py"
        harness.write_text(source, encoding="utf-8")
        monkeypatch.setattr(run_all, "discover", lambda: [harness])
        return results

    return install


def test_rerun_into_the_same_ledger_directory_replaces_it(
    fake_suite: Callable[[str], Path],
) -> None:
    """A same-day re-run at the same sha overwrites its directory, as the README says.

    The cells sink is opened for append, so a re-run into the old directory used to
    count both runs' cells; a file from a harness the re-run did not select stayed.
    """
    results = fake_suite(_TWO_CELLS)
    assert run_all.main(["h", "--ledger", "--quiet"]) == 0
    (run_dir,) = results.iterdir()
    (run_dir / "other.py.json").write_text("{}", encoding="utf-8")

    assert run_all.main(["h", "--ledger", "--quiet"]) == 0

    record = json.loads((run_dir / "h.py.json").read_text(encoding="utf-8"))
    assert record["cells"] == 2
    assert not (run_dir / "other.py.json").exists()


@pytest.mark.parametrize("tag", ["x/../../escape", "x/y", "a b"])
def test_tag_must_be_a_plain_directory_suffix(
    fake_suite: Callable[[str], Path], tag: str
) -> None:
    """The tag is a path component: one with a separator could write outside results/."""
    fake_suite(_TWO_CELLS)
    with pytest.raises(SystemExit) as exc:
        run_all.main(["h", "--ledger", "--quiet", "--tag", tag])
    assert exc.value.code == 2


def test_cmd_quotes_harness_arguments(tmp_path: Path) -> None:
    """The recorded command must re-run as recorded: an argument with a space stays one."""
    harness = tmp_path / "h.py"
    harness.write_text("", encoding="utf-8")
    record = run_all._run_one(
        harness, ["--note", "a b"], 60, tmp_path, _run_context(), run_all.load_schema()
    )
    assert record["cmd"] == "uv run python benchmarks/h.py --note 'a b'"


def test_validate_ledger_rejects_an_empty_run_record(tmp_path: Path) -> None:
    run_dir = tmp_path / "results" / "2026-01-01-abc"
    run_dir.mkdir(parents=True)
    (run_dir / "four_arm.py.json").write_text("  \n", encoding="utf-8")
    assert run_all.validate_ledger(tmp_path / "results") == 1


def test_validate_ledger_checks_split_harness_records(tmp_path: Path) -> None:
    """A split run writes ``core_set.py.b1.json``: it is a record, not a sidecar."""
    run_dir = tmp_path / "results" / "2026-01-01-abc"
    run_dir.mkdir(parents=True)
    (run_dir / "core_set.py.b1.json").write_text("", encoding="utf-8")
    assert run_all.validate_ledger(tmp_path / "results") == 1


def test_validate_ledger_skips_every_sidecar(tmp_path: Path) -> None:
    run_dir = tmp_path / "results" / "2026-01-01-abc"
    run_dir.mkdir(parents=True)
    for name in (
        "_env.json",
        "_context.json",
        "h.py.context.json",
        "core_set.py.b1.context.json",
    ):
        (run_dir / name).write_text("not json", encoding="utf-8")
    assert run_all.validate_ledger(tmp_path / "results") == 0


def test_validate_ledger_checks_committed_records_only(tmp_path: Path) -> None:
    """Raw cells files are gitignored; a local one must not fail the committed-ledger check."""
    run_dir = tmp_path / "results" / "2026-01-01-abc"
    run_dir.mkdir(parents=True)
    (run_dir / "h.py.cells.jsonl").write_text("not json\n", encoding="utf-8")
    assert run_all.validate_ledger(tmp_path / "results") == 0


def test_commit_facts_outside_git_is_not_reported_clean(tmp_path: Path) -> None:
    """A tree git cannot read is not known to be clean, so it must not be recorded so."""
    facts = _facts.commit_facts(tmp_path)  # no repository here: git fails
    assert facts["sha"] == "unknown"
    assert facts["dirty"] is True


def _sample(load: float | None) -> dict[str, Any]:
    """A host sample with a 1-minute load of *load*, or none (no /proc/loadavg)."""
    return {"loadavg": [] if load is None else [load, 0.0, 0.0], "psi": {}}


def _busy_while_running(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    """A harness source; the host reads busy only while it runs, idle before and after."""
    running = tmp_path / "running"
    monkeypatch.setattr(run_all, "HOST_SAMPLE_S", 0.05)
    monkeypatch.setattr(
        _facts, "host_sample", lambda: _sample(1e6 if running.exists() else 0.0)
    )
    return (
        f"import pathlib, time\np = pathlib.Path({str(running)!r})\n"
        "p.touch()\ntime.sleep(0.5)\np.unlink()\n"
    )


def test_host_load_never_measured_is_not_reported_uncontended() -> None:
    """With no /proc/loadavg, nothing was measured: 'unknown' must not read as 'clean'."""
    assert _facts.host_facts(_sample(None), _sample(None))["contended"] is None


def test_contention_during_a_harness_marks_its_record(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A host busy only while the harness runs, idle at its start and end, is contended."""
    harness = tmp_path / "h.py"
    harness.write_text(_busy_while_running(monkeypatch, tmp_path), encoding="utf-8")
    context = {**_context(), "_samples": {"start": _sample(0.0)}}
    record = run_all._run_one(harness, [], 60, tmp_path, context, run_all.load_schema())
    assert record["host"]["contended"] is True


def test_timed_out_harness_output_is_text(tmp_path: Path) -> None:
    """On a timeout the captured output is bytes; it must be decoded, not repr()'d."""
    harness = tmp_path / "slow.py"
    harness.write_text(
        "import time\nprint('line one\\nline two', flush=True)\ntime.sleep(30)\n",
        encoding="utf-8",
    )
    record = run_all._run_one(
        harness, [], 1, tmp_path, _run_context(), run_all.load_schema()
    )
    assert record["verdict"] == "TIMEOUT"
    assert (tmp_path / "slow.py.out").read_text(encoding="utf-8") == (
        "line one\nline two\n"
    )


def test_suite_warns_when_only_a_harness_ran_contended(
    fake_suite: Callable[[str], Path],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The suite's start and end are idle; the harness in between was not."""
    fake_suite(_busy_while_running(monkeypatch, tmp_path))
    run_all.main(["h", "--ledger", "--quiet"])
    assert "# WARNING: host contended" in capsys.readouterr().out


def test_suite_warning_prints_a_zero_io_peak_as_zero(
    fake_suite: Callable[[str], Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake_suite("")
    sample = {
        "loadavg": [1e6, 0.0, 0.0],
        "psi": {"io": "some avg10=0.00 | full avg10=0.00 avg60=0.00"},
    }
    monkeypatch.setattr(_facts, "host_sample", lambda: sample)
    run_all.main(["h", "--ledger", "--quiet"])
    assert "io full peak 0.0" in capsys.readouterr().out


def test_a_cell_is_a_valid_record_without_stats_state() -> None:
    """Planner statistics were read from the server's base database, never from the
    opc_bench_* database a harness measures, so cells no longer carry them."""
    cell = _stats.value_cell(
        harness="h.py",
        arm="upstream",
        workload="w",
        n=1,
        metric="total_bytes",
        value=1,
        unit="bytes",
        context={**_context(), "host": _facts.host_facts(_sample(0.0))},
    )
    run_all.validate_record(cell, run_all.load_schema())


def _host() -> dict[str, Any]:
    return _facts.host_facts(_sample(0.0))


def test_a_latency_cell_without_p95_is_rejected() -> None:
    """The benchmark rule requires p95; a writer that drops it must not pass."""
    cell = _stats.latency_cell(
        harness="h.py",
        arm="upstream",
        workload="w",
        n=1,
        metric="aput_ms",
        unit="ms",
        samples=[float(i) for i in range(10)],
        context={**_context(), "host": _host()},
    )
    assert cell["stats"] is not None
    del cell["stats"]["p95"]
    with pytest.raises(run_all.SchemaViolation, match="p95"):
        run_all.validate_record(dict(cell), run_all.load_schema())


def test_a_host_without_io_full_peak_is_rejected() -> None:
    """The IO-pressure input to `contended` must be recorded, not silently absent."""
    host = _host()
    del host["io_full_peak"]
    cell = _stats.value_cell(
        harness="h.py",
        arm="upstream",
        workload="w",
        n=1,
        metric="total_bytes",
        value=1,
        unit="bytes",
        context={**_context(), "host": host},
    )
    with pytest.raises(run_all.SchemaViolation, match="io_full_peak"):
        run_all.validate_record(dict(cell), run_all.load_schema())


@pytest.mark.parametrize("unit", ["parsecs", ""])
def test_a_single_value_cell_needs_a_known_unit(unit: str) -> None:
    """The unit says whether the value is an exact count or one observation."""
    cell = _stats.value_cell(
        harness="h.py",
        arm="upstream",
        workload="w",
        n=1,
        metric="m",
        value=1,
        unit=unit,
        context={**_context(), "host": _host()},
    )
    with pytest.raises(run_all.SchemaViolation, match="is not one of"):
        run_all.validate_record(dict(cell), run_all.load_schema())


def test_a_run_record_has_no_skip_or_expected_exit_fields(tmp_path: Path) -> None:
    """No harness skips or has an expected non-zero exit; the record must not say so."""
    harness = tmp_path / "h.py"
    harness.write_text("", encoding="utf-8")
    record = run_all._run_one(
        harness, [], 60, tmp_path, _run_context(), run_all.load_schema()
    )
    assert not {"expected_exit", "skipped", "skip_reason"} & set(record)
    verdicts = run_all.load_schema()["$defs"]["run"]["properties"]["verdict"]["enum"]
    assert sorted(verdicts) == ["FAIL", "PASS", "TIMEOUT"]


def test_a_run_without_a_server_records_no_checkpoint_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``null`` is "not read"; a zero would claim no checkpoint fell in the run."""
    monkeypatch.delenv("DATABASE_URI", raising=False)
    harness = tmp_path / "h.py"
    harness.write_text("", encoding="utf-8")
    record = run_all._run_one(
        harness, [], 60, tmp_path, _run_context(), run_all.load_schema()
    )
    assert record["checkpoints"] is None


def test_a_run_record_counts_the_checkpoints_started_while_its_harness_ran(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    counters = iter([{"timed": 3, "requested": 10}, {"timed": 4, "requested": 12}])
    monkeypatch.setattr(run_all, "_checkpoints", lambda: next(counters))
    harness = tmp_path / "h.py"
    harness.write_text("", encoding="utf-8")
    record = run_all._run_one(
        harness, [], 60, tmp_path, _run_context(), run_all.load_schema()
    )
    assert record["checkpoints"] == {"timed": 1, "requested": 2}


def test_a_reset_checkpoint_counter_records_no_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crash recovery resets the server's counters; a negative delta is not a count."""
    counters = iter([{"timed": 5, "requested": 9}, {"timed": 0, "requested": 1}])
    monkeypatch.setattr(run_all, "_checkpoints", lambda: next(counters))
    harness = tmp_path / "h.py"
    harness.write_text("", encoding="utf-8")
    record = run_all._run_one(
        harness, [], 60, tmp_path, _run_context(), run_all.load_schema()
    )
    assert record["checkpoints"] is None


def test_a_bare_run_records_the_four_arm_case(
    fake_suite: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """`just bench` with no name must record the four arms the benchmark rule names,
    not the prototype serde comparison."""
    fake_suite("")
    ran: list[tuple[str, list[str], int]] = []

    def run_one(
        path: Path, extra: list[str], timeout_s: int, *_: object, **__: object
    ) -> dict[str, Any]:
        ran.append((path.name, extra, timeout_s))
        return {
            "harness": path.name,
            "verdict": "PASS",
            "duration_s": 0.0,
            "host": _host(),
        }

    monkeypatch.setattr(run_all, "_run_one", run_one)
    run_all.main(["--ledger", "--quiet"])
    case = run_all.CASES["four-arm"]
    assert ran == [(case.harness, list(case.args), case.timeout_s)]


def test_summary_disk_leaves_out_free_space(tmp_path: Path) -> None:
    """A busy server leaves more free pages for the same rows; the summary's disk
    column must be the used figure where the harness recorded one, not the raw total."""
    ctx = {**_context(), "host": _host()}
    cells = tmp_path / "h.py.cells.jsonl"
    rows = [
        ("upstream", "total_bytes", 1000),
        ("upstream", "used_bytes", 600),
        ("ours", "total_bytes", 900),
    ]
    cells.write_text(
        "".join(
            json.dumps(
                _stats.value_cell(
                    harness="h.py",
                    arm=arm,
                    workload="w",
                    n=1,
                    metric=metric,
                    value=value,
                    unit="bytes",
                    context=ctx,
                )
            )
            + "\n"
            for arm, metric, value in rows
        ),
        encoding="utf-8",
    )
    lines = run_all.summary(cells)
    upstream = next(line for line in lines if line.strip().startswith("upstream"))
    ours = next(line for line in lines if line.strip().startswith("ours"))
    assert "600" in upstream
    assert "1,000" not in upstream
    assert "900" in ours  # no used figure recorded: the total stands


#: A harness that records when it ran and the database tag it was handed.
_STAMP = """
import json, os, sys, time
start = time.monotonic()
time.sleep(0.5)
out = os.path.join(os.environ["STAMP_DIR"], os.path.basename(__file__))
with open(out + ".stamp", "w", encoding="utf-8") as f:
    json.dump({"start": start, "end": time.monotonic(),
               "tag": os.environ.get("OPC_BENCH_DB_TAG")}, f)
"""


def test_jobs_run_harnesses_at_once_each_with_its_own_database_tag(
    fake_suite: Callable[[str], Path],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    results = fake_suite("")
    harnesses: list[Path] = []
    for name in ("a.py", "b.py"):
        h = tmp_path / name
        h.write_text(_STAMP, encoding="utf-8")
        harnesses.append(h)
    monkeypatch.setattr(run_all, "discover", lambda: harnesses)
    monkeypatch.setenv("STAMP_DIR", str(tmp_path))

    assert run_all.main(["all", "--ledger", "--quiet", "--jobs", "2"]) == 0

    (run_dir,) = results.iterdir()
    a, b = (
        json.loads((tmp_path / f"{n}.stamp").read_text(encoding="utf-8"))
        for n in ("a.py", "b.py")
    )
    # They overlapped: each started before the other ended.
    assert a["start"] < b["end"]
    assert b["start"] < a["end"]
    assert {a["tag"], b["tag"]} == {"j0_", "j1_"}
    for n in ("a.py", "b.py"):
        record = json.loads((run_dir / f"{n}.json").read_text(encoding="utf-8"))
        # Two harnesses wrote to the server at once: neither owns its checkpoint count.
        assert record["checkpoints"] is None
    env = json.loads((run_dir / "_env.json").read_text(encoding="utf-8"))
    assert env["jobs"] == 2
    assert env["wall_clock_s"] < 2 * 0.5 + 0.4  # elapsed, not the sum of durations


def test_one_job_hands_no_database_tag(
    fake_suite: Callable[[str], Path],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A sequential run's databases keep the names every earlier ledger run used."""
    fake_suite(_STAMP)
    monkeypatch.setenv("STAMP_DIR", str(tmp_path))
    assert run_all.main(["h", "--ledger", "--quiet"]) == 0
    stamp = json.loads((tmp_path / "h.py.stamp").read_text(encoding="utf-8"))
    assert stamp["tag"] is None


def test_jobs_split_core_set_by_benchmark_only_without_arguments(
    tmp_path: Path,
) -> None:
    core = tmp_path / "core_set.py"
    other = tmp_path / "s1.py"
    split = run_all._units([core, other], [], split=True)
    assert [(u.label, u.args) for u in split] == [
        ("core_set.py.b1", ["--benches", "1"]),
        ("core_set.py.b2", ["--benches", "2"]),
        ("core_set.py.b3", ["--benches", "3"]),
        ("s1.py", []),
    ]
    # Arguments of its own (a chosen --benches, say) are the user's split, not ours.
    assert [u.args for u in run_all._units([core], ["--benches", "4"], split=True)] == [
        ["--benches", "4"]
    ]
    assert [u.label for u in run_all._units([core], [], split=False)] == ["core_set.py"]


def test_core_set_split_covers_exactly_its_default_benchmarks() -> None:
    """Split by hand, core_set must run what it runs unsplit: its --benches default."""
    import ast

    tree = ast.parse((BENCH / "core_set.py").read_text(encoding="utf-8"))
    default = next(
        kw.value.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and node.args[0].value == "--benches"
        for kw in node.keywords
        if kw.arg == "default" and isinstance(kw.value, ast.Constant)
    )
    parts = run_all._SPLITS["core_set.py"].values()
    assert sorted(args[1] for args in parts) == sorted(str(default).split(","))


def test_jobs_must_be_positive(fake_suite: Callable[[str], Path]) -> None:
    fake_suite("")
    with pytest.raises(SystemExit) as exc:
        run_all.main(["h", "--quiet", "--jobs", "0"])
    assert exc.value.code == 2


def test_cells_are_written_off_the_run_directory_then_copied_in(
    fake_suite: Callable[[str], Path],
) -> None:
    """Appends to a Docker Desktop bind mount lose lines; the harness must append
    somewhere else, and the ledger must still end up with every cell."""
    results = fake_suite(
        _TWO_CELLS + "\nimport os\nprint(os.environ['OPC_BENCH_CELLS'])\n"
    )
    assert run_all.main(["h", "--ledger"]) == 0
    (run_dir,) = results.iterdir()
    out = (run_dir / "h.py.out").read_text(encoding="utf-8")
    sink = Path(out.strip().splitlines()[-1])
    assert run_dir not in sink.parents
    assert not sink.exists()  # the staging directory is cleaned up
    record = json.loads((run_dir / "h.py.json").read_text(encoding="utf-8"))
    assert record["cells"] == 2


def test_the_run_table_names_each_part_of_a_split_harness(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    harness = tmp_path / "core_set.py"
    harness.write_text("", encoding="utf-8")
    records = [
        run_all._run_one(
            harness,
            [],
            60,
            tmp_path,
            _run_context(),
            run_all.load_schema(),
            label=label,
        )
        for label in ("core_set.py.b1", "core_set.py.b2")
    ]
    run_all._human_table(records)
    out = capsys.readouterr().out
    assert "core_set.py.b1" in out
    assert "core_set.py.b2" in out
