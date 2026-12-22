"""Tests for shell scripts that set up a machine, with the tools they call replaced."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def bash(code: str, *args: str, home: Path) -> str:
    """Run bash code in this home directory and return what it printed."""
    return subprocess.run(  # noqa: S603
        ["bash", "-c", code, "bash", *args],  # noqa: S607
        env={**os.environ, "HOME": str(home)},
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def test_sourcing_the_ssh_agent_script_reports_a_key_it_could_not_add(
    tmp_path: Path,
) -> None:
    script = ROOT / "host_setup_scripts/start-host-ssh-agent-mac-linux.sh"

    printed = bash(
        'ssh-add() { return 1; }; . "$1" no-such-key; echo "status $?"',
        script.as_posix(),
        home=tmp_path,
    )

    assert "Failed to add key: no-such-key" in printed
    assert printed.endswith("status 1\n")
