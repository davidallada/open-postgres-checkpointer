"""Everything a benchmark number depends on, captured next to the number.

A record that does not say what it was measured against cannot show that a later
run measured something else.  So each record carries, alongside the value:

- :func:`server_facts` — :data:`TRACKED_SETTINGS`, the settings that move a Postgres
  benchmark, plus the image digest the server came from; :func:`checkpoints` — the
  server's checkpoint counters;
- :func:`host_facts` — ``nproc``, peak load per core over every sample taken (a run
  record's include one every ``run_all.HOST_SAMPLE_S`` while its harness runs), a
  ``contended`` verdict and a free-text ``note`` from ``OPC_BENCH_NOTE``; the raw
  ``/proc/loadavg`` and PSI samples taken at the start and end of the run go to
  :func:`host_samples`, which
  the run sidecar stores once instead of on every row.  A run
  taken on a loaded machine is recorded as such, in the record;
- :func:`commit_facts` — ``git rev-parse HEAD`` and whether the tree was dirty
  (untracked ledgers under ``benchmarks/results/`` don't count);
- :func:`versions` / :func:`all_distributions` — what was installed.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from datetime import UTC, datetime
from importlib import metadata
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from psycopg import Connection

#: The settings that move a Postgres benchmark result.  Recorded verbatim so a
#: record measured against a differently-tuned server is visibly different rather
#: than silently comparable.
TRACKED_SETTINGS = (
    "server_version_num",
    "default_toast_compression",
    "shared_buffers",
    "wal_compression",
    "full_page_writes",
    "jit",
    "random_page_cost",
    # whether statistics reach a timed run's tables beyond the harness's own ANALYZE
    "autovacuum",
    # what a write costs, and how often a checkpoint lands in a timed window
    "fsync",
    "synchronous_commit",
    "checkpoint_timeout",
    "max_wal_size",
)

#: Carried inside every cell.  The full installed set is large and near-constant,
#: so it is written once per run directory as ``_env.json`` (see
#: :func:`all_distributions`) rather than repeated in every row.
KEY_DEPENDENCIES = (
    "open-postgres-checkpointer",
    "psycopg",
    "psycopg-pool",
    # the zstd the codec runs on below Python 3.14; "not-installed" from 3.14 on
    "backports.zstd",
    "ormsgpack",
    "langgraph-checkpoint",
    "langgraph",
    "langgraph-checkpoint-postgres",
)

#: ``loadavg[0] / nproc`` at or above this marks the run ``contended``.  0.7 is a
#: judgement, not a measurement: below it the machine still has idle cores, above
#: it the harnesses are queueing against something.  The raw loadavg is recorded
#: too, so a reader can apply their own threshold.
CONTENTION_RATIO = 0.7

#: PSI ``io`` "full avg10" (percent of the last 10 s in which every non-idle task was
#: stalled on IO) at or above this also marks the run ``contended``: Postgres fsyncs on
#: every commit, so IO stalls land in the timings while the load average looks idle.
#: A contended development host read 15-61, an idle dedicated host 0.06; 10 sits between them.
IO_FULL_LIMIT = 10.0


def _read(path: str) -> str:
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def _psi() -> dict[str, str]:
    """Linux pressure-stall information, or ``{}`` where the kernel lacks it."""
    out: dict[str, str] = {}
    for resource in ("cpu", "io", "memory"):
        text = _read(f"/proc/pressure/{resource}")
        if text:
            out[resource] = " | ".join(text.splitlines())
    return out


def _meminfo_kb(key: str) -> int:
    for line in _read("/proc/meminfo").splitlines():
        if line.startswith(key + ":"):
            return int(line.split()[1])
    return -1


def host_sample() -> dict[str, Any]:
    """One point-in-time sample of load, pressure and free memory."""
    loadavg = _read("/proc/loadavg").split()
    return {
        "loadavg": [float(x) for x in loadavg[:3]] if len(loadavg) >= 3 else [],
        "psi": _psi(),
        "mem_available_kb": _meminfo_kb("MemAvailable"),
        "ts": now_iso(),
    }


def host_facts(*samples: dict[str, Any]) -> dict[str, Any]:
    """The host block carried by every record: enough to judge the number.

    The raw samples go to the run's sidecar once (:func:`host_samples`); this block keeps
    what a reader needs beside the number: cores, load, the ``contended`` verdict and the
    note.
    """
    nproc = os.cpu_count() or 0
    loads = [s["loadavg"][0] for s in samples if s.get("loadavg")]
    per_core = max(loads) / nproc if loads and nproc else None
    io_full = [
        float(m.group(1))
        for s in samples
        if (m := re.search(r"full avg10=([\d.]+)", s.get("psi", {}).get("io", "")))
    ]
    io_peak = max(io_full, default=None)
    return {
        "nproc": nproc,
        "mem_total_kb": _meminfo_kb("MemTotal"),
        "load_per_core_peak": round(per_core, 3) if per_core is not None else None,
        "io_full_peak": io_peak,
        # True => the TIMINGS in this record are NOT a valid performance claim.
        # None => load was never measured, which must not read as uncontended.
        "contended": (io_peak is not None and io_peak >= IO_FULL_LIMIT)
        or (None if per_core is None else per_core >= CONTENTION_RATIO),
        "note": os.environ.get("OPC_BENCH_NOTE", ""),
    }


def host_samples(start: dict[str, Any], end: dict[str, Any]) -> dict[str, Any]:
    """The raw load/PSI/memory samples, for the run sidecar rather than each row."""
    return {"start": start, "end": end}


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def commit_facts(repo_root: Path) -> dict[str, Any]:
    """``HEAD`` and whether the working tree carried uncommitted changes."""

    def git(*args: str) -> str | None:
        try:
            # Fixed, repo-controlled arguments; the only variable is our own root.
            proc = subprocess.run(  # noqa: S603
                ["git", *args],  # noqa: S607 — `git` from PATH is the documented tool
                cwd=repo_root,
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        return proc.stdout.strip() if proc.returncode == 0 else None

    sha = git("rev-parse", "HEAD")
    status = git("status", "--porcelain", "--untracked-files=all")
    return {
        "sha": sha or "unknown",
        "short_sha": sha[:7] if sha else "unknown",
        # A tree git could not read is not known to be clean.  An earlier run's
        # uncommitted ledger is output, not code; tracked edits there still count.
        "dirty": sha is None
        or status is None
        or any(
            not line.startswith("?? benchmarks/results/")
            for line in status.splitlines()
        ),
    }


def versions() -> dict[str, str]:
    """Python plus the dependencies whose version can move a number."""
    out = {"python": sys.version.split()[0]}
    for name in KEY_DEPENDENCIES:
        try:
            out[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            out[name] = "not-installed"
    return out


def all_distributions() -> dict[str, str]:
    """Every installed distribution — written once per run as ``_env.json``."""
    out: dict[str, str] = {}
    for dist in metadata.distributions():
        name = dist.metadata["Name"]
        if name:
            out[str(name)] = dist.version
    return dict(sorted(out.items()))


def server_facts(conn: Connection[Any], *, image_digest: str) -> dict[str, Any]:
    """:data:`TRACKED_SETTINGS` read out of ``pg_settings``, plus the image digest."""
    rows = conn.execute(
        "SELECT name, setting FROM pg_settings WHERE name = ANY(%s) ORDER BY name",
        (list(TRACKED_SETTINGS),),
    ).fetchall()
    settings = {str(name): str(setting) for name, setting in rows}
    missing = [name for name in TRACKED_SETTINGS if name not in settings]
    return {
        "settings": settings,
        # Named rather than silently absent: a setting this server does not have
        # is a fact about the server, and a reader must be able to see which.
        "settings_missing": missing,
        "image_digest": image_digest,
    }


def checkpoints(conn: Connection[Any]) -> dict[str, int]:
    """The server's checkpoint counters: a checkpoint inside one arm's timed window and
    not another's is IO the arms did not share, so a run record carries how many
    started while its harness ran."""
    # Postgres 17 moved the counters out of pg_stat_bgwriter
    query = (
        "SELECT num_timed, num_requested FROM pg_stat_checkpointer"
        if conn.info.server_version >= 170000
        else "SELECT checkpoints_timed, checkpoints_req FROM pg_stat_bgwriter"
    )
    row = conn.execute(query).fetchone()
    assert row is not None  # noqa: S101 — both views hold exactly one row
    return {"timed": int(row[0]), "requested": int(row[1])}


def write_env(path: Path, extra: dict[str, Any]) -> None:
    """Write the once-per-run environment sidecar next to the ledger rows."""
    payload = {"distributions": all_distributions(), **extra}
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", "utf-8")
