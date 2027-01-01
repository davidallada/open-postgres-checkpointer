"""``just bench-ab <base> <fix> [--tag NAME] [-- <harness args>]``: A/B two commits on one host.

Runs the ``four-arm`` case on a clean checkout of each commit in the order base, fix, base,
fix, and copies each run's ledger directory (``<date>-<sha>-ab<n>``, or ``-NAME-ab<n>`` with
``--tag``) into ``benchmarks/results/``. It never replaces one that is there. With no harness
arguments that is every arm, upstream with and without pipeline mode, so the benchmark rule
holds. Then it prints one table over every repetition of every run and writes it to the last
run's ``_ab.md``, never over a table already there.

The table is read from each run's output (its record's ``stdout_path``), not the cells:
cells are gitignored, so the ``.out`` is what a committed ledger keeps. ``--summarize DIR...``
tables runs already in the ledger, of ``four_arm.py`` or ``core_set.py``; the first
directory's commit is the base.
"""

from __future__ import annotations

import argparse
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import _stats
import run_all

if TYPE_CHECKING:
    from collections.abc import Sequence

HERE = Path(__file__).resolve().parent
RESULTS = HERE / "results"
TABLE = "_ab.md"

Key = run_all.Key
parse_reps = run_all.parse_reps


def _fmt(x: float, sign: str = "") -> str:
    # Three places: a median of two 2-place values is exact, so the table never rounds.
    return f"{x:{sign},.3f}".rstrip("0").rstrip(".")


def _side(xs: list[float]) -> list[str]:
    if not xs:
        return ["0", "-", "-", "-"]
    lo, hi = min(xs), max(xs)
    return [
        str(len(xs)),
        _fmt(statistics.median(xs)),
        f"{_fmt(lo)}..{_fmt(hi)}",
        _fmt(hi - lo),
    ]


def _change(base: list[float], fix: list[float]) -> str:
    if not base or not fix:
        return "-"
    b, f = statistics.median(base), statistics.median(fix)
    pct = f" ({(f - b) / b * 100:+.1f}%)" if b else ""
    return _fmt(f - b, "+") + pct


def _row_flags(
    metric: str, base: list[float], fix: list[float]
) -> tuple[bool, bool, str]:
    """Return ``(noise_dominated, has_outlier, note_cell)`` for one A/B row."""
    noise = _stats.is_noise_dominated(base, fix)
    outliers = (
        [
            f"{side} outlier"
            for side, xs in (("base", base), ("fix", fix))
            if _stats.repetition_outliers(xs)
        ]
        if _stats.is_outlier_metric(metric)
        else []
    )
    flags = (["noise"] if noise else []) + outliers
    return noise, bool(outliers), ", ".join(flags) or "-"


def _record(d: Path) -> dict[str, Any]:
    """The one run record in ledger directory *d*."""
    records = run_all.run_records(d)
    if len(records) != 1:
        msg = f"{d}: an A/B needs one run record per directory, got {len(records)}"
        raise SystemExit(msg)
    return records[0]


def _ran_at(d: Path) -> datetime:
    return datetime.fromisoformat(_record(d)["ts"])


def summarize(dirs: Sequence[Path]) -> str:
    """One Markdown table over every repetition of every run in *dirs*.

    The base is the first directory's commit; every directory must be a run of the base
    or of one other commit.
    """
    records = [_record(d) for d in dirs]
    shas = list(dict.fromkeys(r["commit"]["sha"] for r in records))
    if len(shas) != 2:
        msg = f"an A/B needs runs of exactly two commits, got {len(shas)}: {shas}"
        raise SystemExit(msg)
    base, fix = shas
    by_sha: dict[str, dict[Key, list[float]]] = {base: {}, fix: {}}
    for d, r in zip(dirs, records, strict=True):
        for key, xs in parse_reps(
            (d / r["stdout_path"]).read_text(encoding="utf-8")
        ).items():
            by_sha[r["commit"]["sha"]].setdefault(key, []).extend(xs)

    lines = [
        f"# A/B: base {base[:7]}, fix {fix[:7]}",
        "",
        "Runs, in the order they ran, with provenance from each run record:",
        "",
    ]
    ran = sorted(
        zip(dirs, records, strict=True),
        key=lambda run: datetime.fromisoformat(run[1]["ts"]),
    )
    for d, r in ran:
        lines.append(f"- `{d.name}`: {run_all.provenance(r)}")
    lines += [
        "",
        "Every repetition of every run: n, median, min..max and spread (max - min) per"
        " side; change is the fix median minus the base median; note flags `noise`"
        " (|change| <= max spread, when spread > 0) and `base outlier` / `fix outlier`"
        " (n >= 3, median >= 0.5, >= 2x from the side's median on a central timing or"
        " rate metric).",
        "",
        "| where | arm | metric | base n | base median | base min..max | base spread"
        " | fix n | fix median | fix min..max | fix spread | change | note |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    compared = 0
    noise_rows = 0
    outlier_rows = 0
    for key in dict.fromkeys([*by_sha[base], *by_sha[fix]]):
        b, f = by_sha[base].get(key, []), by_sha[fix].get(key, [])
        noise, has_outlier, note = _row_flags(key[2], b, f)
        if b and f:
            compared += 1
        if noise:
            noise_rows += 1
        if has_outlier:
            outlier_rows += 1
        cells = [*key, *_side(b), *_side(f), _change(b, f), note]
        lines.append("| " + " | ".join(cells) + " |")
    lines += [
        "",
        f"Summary: {compared} compared row(s) ({noise_rows} noise-dominated); "
        f"{outlier_rows} row(s) with outlier repetition(s).",
    ]
    return "\n".join(lines) + "\n"


# ─────────────────────────────────────────────────────────────────────── run


def _git(*args: str, cwd: Path) -> str:
    # `git` from PATH with fixed arguments and the caller's commit names.
    proc = subprocess.run(  # noqa: S603
        ["git", *args],  # noqa: S607
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        timeout=300,  # a checkout of the whole tree on a busy disk
    )
    return proc.stdout.strip()


def checkout(repo: Path, sha: str, dest: Path) -> None:
    """A clean checkout of *sha* at *dest*. A clone sharing *repo*'s objects has every
    commit *repo* has, and its run records the real sha and a clean tree."""
    _git(
        "clone", "--quiet", "--shared", "--no-checkout", str(repo), str(dest), cwd=repo
    )
    _git("checkout", "--quiet", "--detach", sha, cwd=dest)


def _run(tree: Path, tag: str, harness_args: list[str]) -> Path:
    """The commit's own runner on the ``four-arm`` case; returns the copied ledger dir."""
    cmd = ["uv", "run", "--frozen", "python", "benchmarks/run_all.py", "--ledger"]
    cmd += ["--tag", tag, "--case", "four-arm", "--", *harness_args]
    ledger = None
    with subprocess.Popen(  # noqa: S603 — fixed command, the caller's harness arguments
        cmd,
        cwd=tree,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    ) as proc:
        assert proc.stdout is not None  # noqa: S101 — stdout=PIPE
        for line in proc.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            if line.startswith("# ledger: "):
                ledger = tree / line.removeprefix("# ledger: ").strip()
    if ledger is None:
        msg = f"# bench-ab: {tag} in {tree} exited {proc.returncode} before writing a ledger"
        raise SystemExit(msg)
    passed = proc.returncode == 0
    if passed and (RESULTS / ledger.name).exists():
        kept = Path(tempfile.mkdtemp(prefix="opc-ab-kept-")) / ledger.name
        shutil.copytree(ledger, kept)
        msg = f"# bench-ab: {RESULTS / ledger.name} already exists; this run is kept at {kept}"
        raise SystemExit(msg)
    # A failed run is kept outside benchmarks/results/, so it is never read as a result.
    dest = (
        RESULTS / ledger.name
        if passed
        else Path(tempfile.gettempdir()) / f"opc-ab-failed-{ledger.name}"
    )
    if dest.exists():  # an earlier failed run's copy, outside the ledger
        shutil.rmtree(dest)
    shutil.copytree(ledger, dest)
    if not passed:
        msg = (
            f"# bench-ab: {tag} exited {proc.returncode}; its run is kept at {dest}; "
            "the A/B stops here"
        )
        raise SystemExit(msg)
    return dest


def _refuse_taken(shas: list[str], tags: list[str]) -> None:
    """Stop before hours of runs whose ledger directory today's results already hold."""
    today = time.strftime("%Y-%m-%d", time.gmtime())
    taken = [
        path.name
        for tag in tags
        for sha in shas
        if (path := RESULTS / f"{today}-{sha[:7]}-{tag}").exists()
    ]
    if taken:
        msg = (
            f"# bench-ab: {RESULTS} already has {', '.join(taken)}; "
            "pass --tag NAME to keep both"
        )
        raise SystemExit(msg)


def main(argv: list[str]) -> int:
    own, harness_args = (
        (argv[: argv.index("--")], argv[argv.index("--") + 1 :])
        if "--" in argv
        else (argv, [])
    )
    parser = argparse.ArgumentParser(
        prog="_ab.py",
        description="Run the four-arm case on two commits as base, fix, base, fix and "
        "table every repetition; arguments after `--` go to the harness.",
    )
    parser.add_argument("commits", nargs="*", metavar="COMMIT", help="base, then fix")
    parser.add_argument(
        "--tag",
        default="",
        metavar="NAME",
        help="name the run directories <date>-<sha>-NAME-ab<n>, to keep a second A/B "
        "beside the first ([A-Za-z0-9._-])",
    )
    parser.add_argument(
        "--summarize",
        nargs="+",
        type=Path,
        metavar="DIR",
        help="table these ledger directories instead of running; the first one's "
        "commit is the base",
    )
    args = parser.parse_args(own)

    if args.summarize:
        if args.commits or harness_args or args.tag:
            parser.error(
                "--summarize runs nothing: name no commits, tag or harness arguments"
            )
        dirs: list[Path] = args.summarize
    else:
        if len(args.commits) != 2:
            parser.error("name a base and a fix commit")
        repo = HERE.parent
        shas = [
            _git("rev-parse", "--verify", f"{c}^{{commit}}", cwd=repo)
            for c in args.commits
        ]
        if shas[0] == shas[1]:
            parser.error("base and fix are the same commit")
        tags = [f"{args.tag}-ab{n}" if args.tag else f"ab{n}" for n in (1, 2)]
        _refuse_taken(shas, tags)
        with tempfile.TemporaryDirectory(prefix="opc-ab-") as tmp:
            trees = {sha: Path(tmp) / sha for sha in shas}
            for sha, tree in trees.items():
                checkout(repo, sha, tree)
            dirs = [_run(trees[sha], tag, harness_args) for tag in tags for sha in shas]

    table = summarize(dirs)
    sys.stdout.write("\n" + table)
    # --summarize's directories come in any order; the record's ts says which ran last
    last = max(dirs, key=_ran_at) if args.summarize else dirs[-1]
    path = last / TABLE
    if path.exists():
        msg = f"# bench-ab: {path} already exists; the table above was not written"
        raise SystemExit(msg)
    path.write_text(table, encoding="utf-8")
    sys.stdout.write(f"# table: {path}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
