"""Run one ledger benchmark detached on a Coder workspace, so no agent waits on it.

Copy this file outside the checkout, so the run stays on a clean commit (an older commit does
not have it), and run it from the repository root on the workspace (README "Detached runs on
Coder")::

    uv run python ~/opc-bench/_coder_run.py start --case supervisor --tag sup
    uv run python ~/opc-bench/_coder_run.py wait

``start`` writes ``~/opc-bench/manifest.json``, starts ``run_all.py --ledger <args>`` in its
own session and returns at once, printing the manifest. When the run ends, it writes
``~/opc-bench/exit.json``: the exit code and the ledger directory the run wrote. ``wait``
returns when the run is over (exit 0, printing ``exit.json``), or exits 1 when it is still
running after ``--timeout`` seconds. Linux only.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

#: A fixed place, so the collector needs only the workspace name to find the run.
STATE = Path.home() / "opc-bench"
MANIFEST = STATE / "manifest.json"
LOG = STATE / "run.log"
EXIT = STATE / "exit.json"
#: The line run_all.py prints before its harnesses run: the ledger directory, from the repo root.
_LEDGER_LINE = re.compile(r"^# ledger: (benchmarks/results/\S+)$", re.MULTILINE)


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def start(args: list[str]) -> int:
    if MANIFEST.exists():
        sys.exit(f"{MANIFEST} exists: one run per workspace")
    repo = Path.cwd()
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"],  # noqa: S607 — `git` from PATH, as _facts.py runs it
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    ).stdout.strip()
    workspace_id = os.environ.get("CODER_WORKSPACE_ID")
    manifest = {
        "workspace": {
            "name": os.environ.get("CODER_WORKSPACE_NAME"),
            "id": workspace_id,
        },
        "commit": sha,
        "cwd": str(repo),
        "command": [sys.executable, "benchmarks/run_all.py", "--ledger", *args],
        "log": str(LOG),
        "exit": str(EXIT),
        "started_at": _now(),
        "delete": {
            "tool": "coderagents-coder_create_workspace_build",
            "arguments": {"workspace_id": workspace_id, "transition": "delete"},
        },
    }
    STATE.mkdir(parents=True, exist_ok=True)
    with LOG.open("w", encoding="utf-8") as log:
        # Its own session: the run outlives the shell that started it.
        child = subprocess.Popen(  # noqa: S603 — sys.executable and this script
            [sys.executable, __file__, "_run", *manifest["command"]],
            cwd=repo,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    manifest["pid"] = child.pid
    MANIFEST.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    sys.stdout.write(MANIFEST.read_text(encoding="utf-8"))
    return 0


def _run(command: list[str]) -> int:
    code = subprocess.run(command, check=False).returncode  # noqa: S603 — the command start built
    found = _LEDGER_LINE.findall(LOG.read_text(encoding="utf-8", errors="replace"))
    record = {
        "exit_code": code,
        "finished_at": _now(),
        "ledger_dir": str(Path.cwd() / found[-1]) if found else None,
    }
    # Written whole or not at all: wait reads it as soon as it exists.
    tmp = EXIT.with_name(EXIT.name + ".tmp")
    tmp.write_text(json.dumps(record) + "\n", encoding="utf-8")
    tmp.replace(EXIT)
    return 0


def _alive(pid: int) -> bool:
    # Linux /proc: a zombie (state Z) has exited but still answers os.kill(pid, 0).
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except (FileNotFoundError, ProcessLookupError):  # the second: gone once opened
        return False
    return stat.rsplit(")", 1)[1].split()[0] != "Z"


def wait(timeout: float) -> int:
    pid = json.loads(MANIFEST.read_text(encoding="utf-8"))["pid"]
    deadline = time.monotonic() + timeout
    while True:
        # Liveness first: the run writes exit.json before it ends, so a dead pid means it is there now.
        alive = _alive(pid)
        if EXIT.exists():
            sys.stdout.write(EXIT.read_text(encoding="utf-8"))
            return 0
        if not alive:
            # Killed (an OOM, a lost pod) before it could record its exit: still over.
            error = f"run ended without {EXIT}; read {LOG}"
            sys.stdout.write(json.dumps({"exit_code": None, "error": error}) + "\n")
            return 0
        if time.monotonic() >= deadline:
            sys.stdout.write(f"still running after {timeout:g}s; log: {LOG}\n")
            return 1
        time.sleep(2)


def main() -> int:
    # Dispatched by hand: argparse would consume the runner's own flags and its "--".
    cmd, rest = (sys.argv[1], sys.argv[2:]) if len(sys.argv) > 1 else ("", [])
    if cmd == "start":
        return start(rest)
    if cmd == "_run":
        return _run(rest)
    if cmd == "wait":
        parser = argparse.ArgumentParser(prog="_coder_run.py wait")
        parser.add_argument(
            "--timeout", type=float, default=45, help="seconds (default 45)"
        )
        return wait(parser.parse_args(rest).timeout)
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main())
