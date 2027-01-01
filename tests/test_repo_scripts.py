"""Tests for the shell scripts that set things up, with the tools they call replaced."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

# On Windows `bash` may start WSL, which does not have these paths.
pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="these are scripts for Linux and macOS"
)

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


def test_the_github_settings_dry_run_prints_every_setting(tmp_path: Path) -> None:
    script = ROOT / "scripts/configure-github-repo.sh"
    settings = set(re.findall(r'"(\w+)":', script.read_text(encoding="utf-8")))

    # The function stands in for the GitHub CLI also in the script's own shell.
    printed = bash(
        'gh() { echo 1; }; export -f gh; bash "$1" --dry-run',
        script.as_posix(),
        home=tmp_path,
    )

    assert "has_wiki" in settings
    assert {name for name in settings if f'"{name}":' not in printed} == set()
