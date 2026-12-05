"""Run the ``benchmarks/`` harnesses: ``just bench-case`` and ``just bench``.

``just bench-case <case>`` runs one named case from :data:`CASES` (a harness and its
arguments), and ``just bench [all|<harness>]`` runs harnesses by name; with no name it runs
the ``four-arm`` case, the four arms the benchmark rule names. Either
way the driver resolves one server (``_server.py``), hands every harness the run's
facts (``_facts.py``), collects each harness's cells and, unless ``--quiet``, prints
a summary per harness: bytes per table group after ``VACUUM``, ``aput`` and
``aget_tuple`` p50/p95, and each arm's ratio to ``upstream``.

Where the files go.  Without ``--ledger`` (the ``bench-case`` default) a run writes to
a fresh temporary directory, so it leaves the working tree clean. With ``--ledger``
(what ``just bench`` passes) it writes ``benchmarks/results/<UTC date>-<short sha>[-<tag>]/``:

    _env.json              the run envelope: selection, server, host either side of
                           the run, commit, wall-clock, every installed distribution
    _context.json          the facts handed to each harness so its cells carry them
    <harness>.out          the harness's stdout and stderr
    <harness>.json         one ``kind: "run"`` record per harness
    <harness>.cells.jsonl  one ``kind: "cell"`` record per measured cell (gitignored)

A re-run at the same sha on the same day overwrites that directory, so "the ledger for
this commit" stays one thing; ``--tag`` keeps a second reading beside the first.

Every record is validated against ``results/schema.json`` *before* it is written, and
the driver exits non-zero on a violation. ``--validate-ledger`` re-validates every
committed record without running a benchmark (a CI step).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, TypedDict

sys.path.insert(0, str(Path(__file__).resolve().parent))

import _facts
import _server
import _stats

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    import psycopg

HERE = Path(__file__).resolve().parent
RESULTS = HERE / "results"
SCHEMA_PATH = RESULTS / "schema.json"


class Case(NamedTuple):
    harness: str
    args: tuple[str, ...]
    #: Per-harness timeout; ``--timeout`` overrides it.
    timeout_s: int
    about: str


_HOUR = 3600
#: ``just bench-case <name>``: each case is one harness and its arguments. Arguments
#: after ``--`` are appended, so a later ``--flag value`` overrides the case's.
CASES: dict[str, Case] = {
    "smoke": Case(
        "four_arm.py",
        ("--ns", "30", "--reps", "1", "--ks", "2", "--conc-steps", "10"),
        _HOUR // 4,
        "every arm at toy sizes: proves the setup works, measures nothing",
    ),
    "quick": Case(
        "four_arm.py",
        ("--ns", "100", "--reps", "2", "--ks", "1,8", "--conc-steps", "25"),
        _HOUR,
        "a 100-turn chat thread, then 1 and 8 threads at once on one saver",
    ),
    "four-arm": Case(
        "four_arm.py",
        (),
        4 * _HOUR,
        "a 400-turn chat thread x3, then 1, 8 and 32 threads at once on one saver",
    ),
    "core": Case(
        "core_set.py",
        (),
        24 * _HOUR,
        "1 and 10 MB appends, six ways a value changes, a 5,000-step thread",
    ),
    "large": Case(
        "large_threads.py",
        ("--warm",),
        6 * _HOUR,
        "1, 3 and 10 MB agent/tool threads; 50 threads under a bounded base cache",
    ),
    "history": Case(
        "core_set.py",
        ("--benches", "4"),
        6 * _HOUR,
        "reads 0 to 2,000 checkpoints behind the head, at snapshots, after a fork",
    ),
    "fleet": Case(
        "core_set.py",
        ("--benches", "5"),
        6 * _HOUR,
        "60 threads of 1-3 MB round-robin: one saver, two, branches, a restart",
    ),
    "concurrency": Case(
        "core_set.py",
        ("--benches", "6"),
        6 * _HOUR,
        "100 tiny threads at once, beside a 50 MB put, and a 1,000-thread burst",
    ),
    "supervisor": Case(
        "core_set.py",
        ("--benches", "7"),
        6 * _HOUR,
        "a subgraph call each step and a Send fan-out to 50 workers",
    ),
    "retention": Case(
        "core_set.py",
        ("--benches", "8"),
        6 * _HOUR,
        "pruning while writing: never, after each run, keep_last=3, a racing loop",
    ),
    "small-values": Case(
        "core_set.py",
        ("--benches", "9"),
        6 * _HOUR,
        "tiny appends, 200 B-2 KB dicts, values either side of 256 B, wide states",
    ),
    "listing": Case(
        "list_index.py",
        (),
        6 * _HOUR,
        "thread listing at 1,000-100,000 threads, and its index's write cost",
    ),
}

#: ``just bench [all|<harness>]`` without ``--timeout``, for a harness no case names.
#: A harness some case names gets that case's timeout instead (:func:`harness_timeout`).
_DEFAULT_TIMEOUT_S = 1800


def harness_timeout(name: str) -> int:
    """A harness's timeout when run by name: its longest case's, else 1800."""
    from_cases = [c.timeout_s for c in CASES.values() if c.harness == name]
    if from_cases:
        return max(from_cases)
    return _DEFAULT_TIMEOUT_S


class _Unit(NamedTuple):
    """One harness process: what it runs and the name its files take in the run."""

    path: Path
    args: list[str]
    label: str


#: ``--jobs``: a harness run with no arguments of its own that splits into independent
#: processes, each written under ``<harness>.<part>``. ``core_set.py``'s parts are its
#: default ``--benches`` (1,2,3), one benchmark each, so its 24 h case no longer sets the
#: length of the whole run.
_SPLITS: dict[str, dict[str, tuple[str, ...]]] = {
    "core_set.py": {f"b{b}": ("--benches", b) for b in ("1", "2", "3")},
}

#: ``--jobs``: ``max_connections`` per harness on the shared throwaway server, Postgres's
#: own default, so each harness can open as many as it could alone.
_CONNECTIONS_PER_JOB = 100


def _units(selected: list[Path], extra: list[str], *, split: bool) -> list[_Unit]:
    """Each selected harness as one process, or as its :data:`_SPLITS` parts."""
    units: list[_Unit] = []
    for path in selected:
        parts = _SPLITS.get(path.name) if split and not extra else None
        if parts:
            units += [
                _Unit(path, [*args], f"{path.name}.{part}")
                for part, args in parts.items()
            ]
        else:
            units.append(_Unit(path, list(extra), path.name))
    return units


class RunRecord(TypedDict):
    kind: str
    harness: str
    exit_code: int
    timed_out: bool
    duration_s: float
    cmd: str
    verdict: str
    failure: str
    stdout_path: str
    cells: int
    checkpoints: dict[str, int] | None
    server: dict[str, Any]
    host: dict[str, Any]
    versions: dict[str, str]
    commit: dict[str, Any]
    ts: str


# ───────────────────────────────────────────────────────── schema validation


class SchemaViolation(ValueError):
    """A record did not satisfy ``results/schema.json``."""


#: Every keyword the validator below implements.  Anything else in the schema is
#: an error, not a silent pass — a hand-rolled subset validator that ignores what
#: it does not understand is how a schema quietly stops being enforced.
_SUPPORTED = frozenset(
    {
        "$schema",
        "$id",
        "$ref",
        "$defs",
        "$comment",
        "title",
        "description",
        "oneOf",
        "type",
        "properties",
        "required",
        "additionalProperties",
        "items",
        "const",
        "enum",
        "minimum",
        "minItems",
    }
)

_TYPE_CHECKS: dict[str, Callable[[Any], bool]] = {
    "object": lambda v: isinstance(v, dict),
    "array": lambda v: isinstance(v, list),
    "string": lambda v: isinstance(v, str),
    "boolean": lambda v: isinstance(v, bool),
    "null": lambda v: v is None,
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "number": lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
}


def _fail(path: str, message: str) -> None:
    raise SchemaViolation(f"{path or '<root>'}: {message}")


def _validate(
    value: Any, schema: dict[str, Any], root: dict[str, Any], path: str
) -> None:
    unknown = set(schema) - _SUPPORTED
    if unknown:
        msg = (
            f"schema uses keywords this validator does not implement: {sorted(unknown)}"
        )
        raise SchemaViolation(msg)

    if "$ref" in schema:
        ref = schema["$ref"]
        if not ref.startswith("#/$defs/"):
            msg = f"only local #/$defs/ refs are supported, got {ref!r}"
            raise SchemaViolation(msg)
        _validate(value, root["$defs"][ref.removeprefix("#/$defs/")], root, path)
        return

    if "oneOf" in schema:
        matched = 0
        errors: list[str] = []
        for sub in schema["oneOf"]:
            try:
                _validate(value, sub, root, path)
            except SchemaViolation as err:
                errors.append(str(err))
            else:
                matched += 1
        if matched != 1:
            _fail(
                path,
                f"matched {matched} of {len(schema['oneOf'])} oneOf branches: {errors}",
            )

    if "type" in schema:
        wanted = schema["type"]
        allowed = [wanted] if isinstance(wanted, str) else list(wanted)
        for name in allowed:
            if name not in _TYPE_CHECKS:
                msg = f"unknown type {name!r} in schema"
                raise SchemaViolation(msg)
        if not any(_TYPE_CHECKS[name](value) for name in allowed):
            _fail(path, f"expected type {allowed}, got {type(value).__name__}")

    if "const" in schema and value != schema["const"]:
        _fail(path, f"expected const {schema['const']!r}, got {value!r}")
    if "enum" in schema and value not in schema["enum"]:
        _fail(path, f"{value!r} is not one of {schema['enum']!r}")
    if (
        "minimum" in schema
        and isinstance(value, (int, float))
        and value < schema["minimum"]
    ):
        _fail(path, f"{value!r} is below minimum {schema['minimum']!r}")

    if isinstance(value, list):
        if "minItems" in schema and len(value) < schema["minItems"]:
            _fail(path, f"{len(value)} items, minimum {schema['minItems']}")
        if "items" in schema:
            for index, item in enumerate(value):
                _validate(item, schema["items"], root, f"{path}[{index}]")

    if isinstance(value, dict):
        properties: dict[str, Any] = schema.get("properties", {})
        for name in schema.get("required", []):
            if name not in value:
                _fail(path, f"missing required property {name!r}")
        extra = schema.get("additionalProperties", True)
        for name, item in value.items():
            if name in properties:
                _validate(item, properties[name], root, f"{path}.{name}")
            elif extra is False:
                _fail(path, f"additional property {name!r} is not permitted")
            elif isinstance(extra, dict):
                _validate(item, extra, root, f"{path}.{name}")


def load_schema() -> dict[str, Any]:
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def validate_record(record: dict[str, Any], schema: dict[str, Any]) -> None:
    """Raise :class:`SchemaViolation` unless *record* satisfies the ledger schema."""
    _validate(record, schema, schema, "")


def validate_ledger(root: Path) -> int:
    """Validate every committed run record under *root*.  Returns a process exit code."""
    schema = load_schema()
    checked = 0
    problems: list[str] = []
    # Only run records (`h.py.json`, and a split run's `core_set.py.b1.json`).
    # `_env.json`, `_context.json`, `*.context.json` and `schema.json` are sidecars,
    # not records, and `*.cells.jsonl` is gitignored raw data, validated as it is
    # written (_validate_cells): a local one must not fail the committed-ledger check.
    for path in sorted(root.rglob("*.json")):
        if (
            path.name == "schema.json"
            or path.name.startswith("_")
            or path.name.endswith(".context.json")
        ):
            continue
        where = str(path.relative_to(root.parent))
        text = path.read_text(encoding="utf-8")
        checked += 1
        if not text.strip():
            problems.append(f"{where}: empty record")
            continue
        try:
            record = json.loads(text)
        except json.JSONDecodeError as err:
            problems.append(f"{where}: not JSON — {err}")
            continue
        try:
            validate_record(record, schema)
        except SchemaViolation as err:
            problems.append(f"{where}: {err}")

    for problem in problems:
        sys.stdout.write(f"INVALID {problem}\n")
    sys.stdout.write(
        f"# ledger: {checked} record(s) checked against {SCHEMA_PATH.name}, "
        f"{len(problems)} violation(s)\n"
    )
    return 1 if problems else 0


# ─────────────────────────────────────────────────────────────────── facts


def _connect(uri: str) -> psycopg.Connection[Any]:
    import psycopg

    return psycopg.connect(uri, autocommit=True, connect_timeout=15)


def _collect_server_facts(uri: str, provenance: str) -> dict[str, Any]:
    image_digest = _server.image_digest()
    try:
        with _connect(uri) as conn:
            facts = _facts.server_facts(conn, image_digest=image_digest)
        return {"provenance": provenance, "error": "", **facts}
    except Exception as err:  # a benchmark suite must still run without facts
        return {
            "provenance": provenance,
            "image_digest": image_digest,
            "settings": {},
            "settings_missing": list(_facts.TRACKED_SETTINGS),
            "error": f"{type(err).__name__}: {err}",
        }


def _checkpoints() -> dict[str, int] | None:
    uri = os.environ.get("DATABASE_URI")
    if not uri:
        return None
    try:
        with _connect(uri) as conn:
            return _facts.checkpoints(conn)
    except Exception:  # as server facts: a suite must still run without them
        return None


# ────────────────────────────────────────────────────────────── harness run


def discover() -> list[Path]:
    """Return the sorted list of harness files under ``benchmarks/``."""
    return sorted(
        p
        for p in HERE.glob("*.py")
        if p.name not in ("run_all.py", "__init__.py") and not p.name.startswith("_")
    )


def _failure_snippet(output: str) -> str:
    """Return the tail end of a harness's captured output as its failure reason."""
    snipped = output.strip().splitlines()[-8:]
    return "\n".join(line.rstrip()[:160] for line in snipped)[-300:]


#: Seconds between host samples while a harness runs: its run record's ``contended``
#: is judged on the peak over all of them, not only on its start and end.
HOST_SAMPLE_S = 10.0


def _run_one(
    path: Path,
    extra_args: list[str],
    timeout_s: int,
    run_dir: Path,
    context: dict[str, Any],
    schema: dict[str, Any],
    *,
    label: str | None = None,
    env_extra: Mapping[str, str] | None = None,
    count_checkpoints: bool = True,
) -> RunRecord:
    """Run one harness process; its files are named *label* (default: the harness).

    ``count_checkpoints=False`` records ``checkpoints: null``: with other harnesses
    writing to the same server at once, the server's count is not this harness's.
    """
    name = path.name
    label = label or name
    cells_path = run_dir / f"{label}.cells.jsonl"
    out_path = run_dir / f"{label}.out"
    cmd = "uv run python " + shlex.join([f"benchmarks/{name}", *extra_args])

    suite_start = context["_samples"]["start"]
    now = _facts.host_sample()
    # A copy: the per-harness host sample below must not leak into later records.
    harness_context: dict[str, Any] = {**context}
    # Load as this harness starts, not as the suite started: load drifts over a long suite.
    harness_context["host"] = _facts.host_facts(suite_start, now)
    harness_context["host_samples"] = _facts.host_samples(suite_start, now)
    del harness_context["_samples"]
    context_path = run_dir / f"{label}.context.json"
    context_path.write_text(
        json.dumps(harness_context, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    # Appends to a Docker Desktop for Mac bind mount (virtiofs) can lose or overwrite lines,
    # so cells are staged on local disk and the finished file copied.
    staging = Path(tempfile.mkdtemp(prefix="opc-cells-"))
    staged_cells = staging / cells_path.name
    env = os.environ.copy()
    env[_stats.CELLS_ENV] = str(staged_cells)
    env[_stats.CONTEXT_ENV] = str(context_path)
    env.update(env_extra or {})

    samples = [now]
    checkpoints_before = _checkpoints() if count_checkpoints else None
    start = time.monotonic()
    deadline = start + timeout_s
    timed_out = False
    # sys.executable plus a path from our own glob of benchmarks/ — fixed,
    # repo-controlled arguments, so S603's generic warning does not apply.
    with subprocess.Popen(  # noqa: S603
        [sys.executable, str(path), *extra_args],
        cwd=HERE.parent,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    ) as proc:
        while True:
            wait_s = min(HOST_SAMPLE_S, max(0.0, deadline - time.monotonic()))
            try:
                # Retrying communicate() after its timeout loses no output.
                stdout, stderr = proc.communicate(timeout=wait_s)
                break
            except subprocess.TimeoutExpired:
                samples.append(_facts.host_sample())
                if time.monotonic() >= deadline:
                    proc.kill()
                    stdout, stderr = proc.communicate()
                    timed_out = True
                    break
    exit_code = 124 if timed_out else proc.returncode
    output = stdout + stderr
    duration_s = time.monotonic() - start
    samples.append(_facts.host_sample())
    checkpoints_after = _checkpoints() if count_checkpoints else None

    out_path.write_text(output, encoding="utf-8")
    if staged_cells.exists():
        shutil.copyfile(staged_cells, cells_path)
    shutil.rmtree(staging, ignore_errors=True)

    verdict = "TIMEOUT" if timed_out else ("PASS" if exit_code == 0 else "FAIL")
    checkpoint_delta = None
    if checkpoints_before and checkpoints_after:
        delta = {k: checkpoints_after[k] - v for k, v in checkpoints_before.items()}
        # A crash recovery resets the counters: a negative delta is not a count.
        if all(v >= 0 for v in delta.values()):
            checkpoint_delta = delta
    record: RunRecord = {
        "kind": "run",
        "harness": name,
        "exit_code": exit_code,
        "timed_out": timed_out,
        "duration_s": round(duration_s, 2),
        "cmd": cmd,
        "verdict": verdict,
        "failure": "" if verdict == "PASS" else _failure_snippet(output),
        "stdout_path": out_path.name,
        "cells": _validate_cells(cells_path, schema),
        "checkpoints": checkpoint_delta,
        "server": context["server"],
        "host": _facts.host_facts(suite_start, *samples),
        "versions": context["versions"],
        "commit": context["commit"],
        "ts": _facts.now_iso(),
    }
    _write_record(record, run_dir / f"{label}.json", schema)
    return record


def _write_record(record: dict[str, Any], path: Path, schema: dict[str, Any]) -> None:
    """Validate *before* writing: an invalid record never reaches the ledger."""
    validate_record(record, schema)
    path.write_text(
        json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def _validate_cells(path: Path, schema: dict[str, Any]) -> int:
    if not path.exists():
        return 0
    count = 0
    for number, line in enumerate(
        path.read_text(encoding="utf-8").splitlines(), start=1
    ):
        if not line.strip():
            continue
        try:
            validate_record(json.loads(line), schema)
        except (SchemaViolation, json.JSONDecodeError) as err:
            msg = f"{path.name}:{number}: {err}"
            raise SchemaViolation(msg) from err
        count += 1
    return count


# ──────────────────────────────────────────────────────────────── selection


def _select(paths: list[Path], arg: str) -> list[Path]:
    """Resolve an argument to the set of harnesses to run."""
    if arg == "all":
        return paths
    exact = [p for p in paths if p.name == arg or p.stem == arg]
    if exact:
        return exact
    pref = [p for p in paths if p.stem.startswith(arg)]
    if not pref:
        msg = (
            f"no harness named {arg!r}; discovered: {', '.join(p.stem for p in paths)}"
        )
        raise SystemExit(msg)
    if len(pref) > 1:
        msg = f"{arg!r} is ambiguous ({', '.join(p.name for p in pref)}); use a longer prefix"
        raise SystemExit(msg)
    return pref


def _human_table(records: list[RunRecord]) -> None:
    if not records:
        return
    header = (
        f"{'harness':<28} {'verdict':<8} {'exit':>4} {'dur_s':>8} {'cells':>6}  "
        f"{'server_version':<15} {'toast':<6}"
    )
    sys.stdout.write(header + "\n")
    sys.stdout.write("-" * len(header) + "\n")
    for r in records:
        settings = r["server"].get("settings", {})
        # The process's own name: core_set.py's parts under --jobs share one harness.
        process = r["stdout_path"].removesuffix(".out")
        sys.stdout.write(
            f"{process:<28} {r['verdict']:<8} {r['exit_code']:>4} "
            f"{r['duration_s']:>8.1f} {r['cells']:>6}  "
            f"{settings.get('server_version_num', 'n/a'):<15} "
            f"{settings.get('default_toast_compression', 'n/a'):<6}\n"
        )
    sys.stdout.flush()


# ───────────────────────────────────────────────────────────────── summary

#: The latency cells a summary pools: the whole metric or one repetition of it.
_PUT = re.compile(r"aput_ms(:rep\d+)?")
_GET = re.compile(r"aget_tuple_ms(:rep\d+)?")


@dataclass
class _Row:
    upstream_bytes: float = 0.0  # upstream's tables
    ours_bytes: float = 0.0  # our opc_* side tables
    has_tables: bool = False
    total: float | None = None
    used: float | None = None
    above_empty: float | None = None
    used_above_empty: float | None = None
    put: list[float] = field(default_factory=list[float])
    get: list[float] = field(default_factory=list[float])

    def disk(self) -> float | None:
        """The most specific figure recorded: free space left out, the empty schema
        subtracted. Free space is what a busy server (``--jobs``) inflates."""
        for value in (self.used_above_empty, self.above_empty, self.used, self.total):
            if value is not None:
                return value
        return None


def _pq(xs: list[float]) -> str:
    if not xs:
        return "-"
    return f"{_stats.quantile(xs, 0.5):.2f}/{_stats.quantile(xs, 0.95):.2f}"


def _ratio(x: float | None, ref: float | None) -> str:
    return f"{x / ref:.2f}x" if x is not None and ref else "-"


def summary(cells_path: Path) -> list[str]:
    """One table per (workload, n): each arm's bytes, ``aput``/``aget_tuple`` and ratios.

    Disk is the stored (used) bytes above the arm's empty schema where the harness
    recorded them, falling back to bytes with free space or the empty schema left in;
    ratios are against the ``upstream`` arm of the same workload.
    """
    if not cells_path.exists():
        return []
    groups: dict[tuple[str, int], dict[str, _Row]] = {}
    for line in cells_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        cell = json.loads(line)
        metric, value = cell["metric"], cell["value"]
        row = groups.setdefault((cell["workload"], cell["n"]), {})
        row = row.setdefault(cell["arm"], _Row())
        if metric.startswith("table_bytes:"):
            row.has_tables = True
            if metric.removeprefix("table_bytes:").startswith("opc_"):
                row.ours_bytes += value
            else:
                row.upstream_bytes += value
        elif metric == "total_bytes":
            row.total = value
        elif metric == "used_bytes":
            row.used = value
        elif metric == "bytes_above_empty_schema":
            row.above_empty = value
        elif metric == "used_bytes_above_empty_schema":
            row.used_above_empty = value
        elif _PUT.fullmatch(metric):
            row.put += cell["samples"]
        elif _GET.fullmatch(metric):
            row.get += cell["samples"]

    head = (
        f"  {'arm':<20} {'upstream tbl':>13} {'ours tbl':>11} {'disk':>13} "
        f"{'x up':>6} {'put p50/p95 ms':>15} {'x up':>6} {'get p50/p95 ms':>15}"
    )
    out = [
        "disk: used bytes (free space left out) above the arm's empty schema, where"
        " recorded;"
        " x up: ratio to the upstream arm on the same rows"
    ]
    for (workload, n), rows in groups.items():
        shown = {
            arm: r
            for arm, r in rows.items()
            if r.has_tables or r.total is not None or r.put or r.get
        }
        if not shown:
            continue
        ref = rows.get("upstream")
        ref_put = _stats.quantile(ref.put, 0.5) if ref and ref.put else None
        out += [f"{workload}  n={n}", head]
        for arm, r in shown.items():
            put50 = _stats.quantile(r.put, 0.5) if r.put else None
            disk = r.disk()
            out.append(
                f"  {arm:<20} "
                + (
                    f"{r.upstream_bytes:>13,.0f} {r.ours_bytes:>11,.0f} "
                    if r.has_tables
                    else f"{'-':>13} {'-':>11} "
                )
                + (f"{disk:>13,.0f} " if disk is not None else f"{'-':>13} ")
                + f"{_ratio(disk, ref.disk() if ref else None):>6} "
                f"{_pq(r.put):>15} {_ratio(put50, ref_put):>6} {_pq(r.get):>15}"
            )
    return out if len(out) > 1 else []


# ───────────────────────────────────────────────────────────────────── main


def _build_context(commit: dict[str, Any]) -> dict[str, Any]:
    """Resolve a server, capture the facts, and write the harness-side context."""
    provenance = "DATABASE_URI (external)" if os.environ.get("DATABASE_URI") else ""
    uri = _server.database_uri()
    if not provenance:
        provenance = f"throwaway {_server.postgres_image()} testcontainer"
        # One server for every harness, so the recorded facts are the facts of the
        # server they ran against.
        os.environ["DATABASE_URI"] = uri

    context: dict[str, Any] = {
        "server": _collect_server_facts(uri, provenance),
        "versions": _facts.versions(),
        "commit": commit,
        "ts": _facts.now_iso(),
    }
    return context


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="run_all.py",
        description="Run benchmark harnesses or a named case; arguments after `--` "
        "go to the harness.",
    )
    parser.add_argument(
        "selection",
        nargs="*",
        help="none -> the four-arm case; 'all' -> everything; a harness name -> one "
        "harness",
    )
    parser.add_argument(
        "--case",
        nargs="?",
        const="",
        metavar="NAME",
        help="run one named case (see --case --list) instead of a selection",
    )
    parser.add_argument(
        "--list", action="store_true", help="print harnesses (with --case: cases)"
    )
    parser.add_argument(
        "--quiet", action="store_true", help="suppress the summaries and the table"
    )
    parser.add_argument(
        "--validate-ledger",
        action="store_true",
        help="validate every committed run record under results/ and exit (runs no "
        "benchmark)",
    )
    parser.add_argument(
        "--ledger",
        action="store_true",
        help="write the run under benchmarks/results/ instead of a temporary directory",
    )
    parser.add_argument(
        "--tag",
        default="",
        metavar="NAME",
        help="with --ledger: suffix the run directory ([A-Za-z0-9._-]), so a second "
        "reading at the same sha sits beside the first instead of overwriting it",
    )
    parser.add_argument(
        "--pg",
        metavar="VERSION",
        help="Postgres major version of the throwaway container (default "
        f"{_server.DEFAULT_POSTGRES_VERSION}; sets OPC_POSTGRES_VERSION)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        metavar="SEC",
        help="per-harness timeout (default: the case's; by name, its longest case's, else 1800)",
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=1,
        metavar="N",
        help="run up to N harness processes at once on one shared server, core_set "
        "split by benchmark; counts and used bytes hold, timings do not (default 1)",
    )
    own, passthrough = (
        (argv[: argv.index("--")], argv[argv.index("--") + 1 :])
        if "--" in argv
        else (argv, [])
    )
    args = parser.parse_args(own)

    if args.validate_ledger:
        return validate_ledger(RESULTS)
    if args.tag and not args.ledger:
        parser.error("--tag names a ledger directory: pass --ledger with it")
    if args.tag and not re.fullmatch(r"[A-Za-z0-9._-]+", args.tag):
        parser.error("--tag is part of a directory name: use only [A-Za-z0-9._-]")
    if args.jobs < 1:
        parser.error("--jobs must be at least 1")
    if args.pg:
        if os.environ.get("DATABASE_URI"):
            parser.error("--pg picks the throwaway container; DATABASE_URI is set")
        os.environ["OPC_POSTGRES_VERSION"] = args.pg

    if args.case is None and not args.selection and not args.list:
        args.case = "four-arm"
    if args.case is not None:
        if args.list or not args.case:
            width = max(map(len, CASES))
            for name, case in CASES.items():
                sys.stdout.write(f"{name:<{width}}  {case.about}\n")
                sys.stdout.write(
                    f"{'':<{width}}    {case.harness} {' '.join(case.args)}\n"
                )
            return 0
        if args.selection:
            parser.error("--case runs one case; name no harness beside it")
        if args.case not in CASES:
            parser.error(f"no case {args.case!r}; cases: {', '.join(CASES)}")
        case = CASES[args.case]
        selected = [HERE / case.harness]
        extra = [*case.args, *passthrough]
        selection = f"case {args.case}"
        timeouts = {selected[0]: args.timeout or case.timeout_s}
    else:
        paths = discover()
        if args.list:
            for p in paths:
                sys.stdout.write(f"{p.name}\n")
            return 0
        first = args.selection[0]
        selected = _select(paths, first)
        extra = [*args.selection[1:], *passthrough]
        if extra and len(selected) > 1:
            parser.error(f"harness arguments need one harness; {first!r} selects many")
        selection = first
        timeouts = {p: args.timeout or harness_timeout(p.name) for p in selected}

    schema = load_schema()
    host_start = _facts.host_sample()
    commit = _facts.commit_facts(HERE.parent)
    if args.ledger:
        stamp = f"{time.strftime('%Y-%m-%d', time.gmtime())}-{commit['short_sha']}"
        run_dir = RESULTS / (f"{stamp}-{args.tag}" if args.tag else stamp)
        # A same-day re-run at the same sha replaces the directory: cells are appended,
        # and a harness this run did not select must not leave its old files behind.
        if run_dir.exists():
            shutil.rmtree(run_dir)
        run_dir.mkdir(parents=True)
        where = f"# ledger: {run_dir.relative_to(HERE.parent)}"
    else:
        run_dir = Path(tempfile.mkdtemp(prefix="opc-bench-"))
        where = f"# output: {run_dir} (no ledger; --ledger writes one)"

    units = _units(selected, extra, split=args.jobs > 1)
    distinct = set(timeouts.values())
    timeout_note = (
        f"timeout {distinct.pop()}s each"
        if len(distinct) == 1
        else "timeouts " + ", ".join(f"{p.stem} {t}s" for p, t in timeouts.items())
    )
    jobs_note = (
        f", {len(units)} processes, {args.jobs} at a time on one server"
        if args.jobs > 1
        else ""
    )
    sys.stdout.write(
        f"# bench: {selection}: {len(selected)} harness(es){jobs_note} ({timeout_note})\n"
        f"{where}\n"
    )
    sys.stdout.flush()

    if args.jobs > 1:
        os.environ.setdefault(
            _server.MAX_CONNECTIONS_ENV, str(_CONNECTIONS_PER_JOB * args.jobs)
        )
    context = _build_context(commit)
    context["_samples"] = {"start": host_start}
    context["host"] = _facts.host_facts(host_start, host_start)
    (run_dir / "_context.json").write_text(
        json.dumps(context, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    printing = threading.Lock()

    def run(index: int, unit: _Unit) -> RunRecord:
        concurrent = args.jobs > 1
        record = _run_one(
            unit.path,
            unit.args,
            timeouts[unit.path],
            run_dir,
            context,
            schema,
            label=unit.label,
            env_extra={_stats.DB_TAG_ENV: f"j{index}_"} if concurrent else None,
            count_checkpoints=not concurrent,
        )
        if not args.quiet:
            with printing:
                sys.stdout.write(
                    f"\n## {unit.label}: {record['verdict']} in "
                    f"{record['duration_s']:.0f}s ({run_dir / record['stdout_path']})\n"
                )
                for line in summary(run_dir / f"{unit.label}.cells.jsonl"):
                    sys.stdout.write(line + "\n")
                sys.stdout.flush()
        return record

    suite_t0 = time.monotonic()
    if args.jobs > 1:
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            records = list(pool.map(run, range(len(units)), units))
    else:
        records = [run(i, unit) for i, unit in enumerate(units)]
    elapsed_s = time.monotonic() - suite_t0

    host_end = _facts.host_sample()
    context["host"] = _facts.host_facts(host_start, host_end)
    context["host_samples"] = _facts.host_samples(host_start, host_end)
    _facts.write_env(
        run_dir / "_env.json",
        {
            "selection": selection,
            "harnesses": [p.name for p in selected],
            "processes": [u.label for u in units],
            "jobs": args.jobs,
            "server": context["server"],
            "host": context["host"],
            "host_samples": context["host_samples"],
            "commit": commit,
            "wall_clock_s": round(elapsed_s, 2),
        },
    )

    if not args.quiet:
        sys.stdout.write("\n")
        _human_table(records)

    failed = [r for r in records if r["verdict"] != "PASS"]
    sys.stdout.write(
        f"# bench summary: {len(records) - len(failed)} passed, {len(failed)} failed "
        f"({round(sum(r['duration_s'] for r in records), 1)}s total, "
        f"{round(elapsed_s, 1)}s elapsed)\n"
    )
    # The suite's start/end samples plus each record's, which were sampled throughout.
    hosts = [context["host"], *(r["host"] for r in records)]
    if any(h["contended"] for h in hosts):
        load = max(
            (
                h["load_per_core_peak"]
                for h in hosts
                if h["load_per_core_peak"] is not None
            ),
            default=None,
        )
        io = max(
            (h["io_full_peak"] for h in hosts if h.get("io_full_peak") is not None),
            default=None,
        )
        sys.stdout.write(
            f"# WARNING: host contended (load/core peak {load}, io full peak {io}) — "
            "timings in this run are NOT a valid performance measurement; exact "
            "counts are unaffected.\n"
        )
    elif any(h["contended"] is None for h in hosts):
        sys.stdout.write(
            "# WARNING: host load not measured (no /proc/loadavg) — timings in this "
            "run are NOT a valid performance measurement; exact counts are unaffected.\n"
        )
    for r in failed:
        reason = r["failure"].splitlines()[-1] if r["failure"] else ""
        sys.stdout.write(f"# FAIL  {r['harness']}: exit={r['exit_code']} {reason}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
