"""Tests for ``scripts/prepare-release.sh``, run on a copy with its own changelog."""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="the release script runs on Linux"
)

ROOT = Path(__file__).resolve().parents[1]
VERSION_FILE = Path("src/open_postgres_checkpointer/__version__.py")


def prepare(
    tmp_path: Path,
    unreleased: str,
    *,
    heading: str = "## [Unreleased]",
    footer: str = "",
) -> tuple[subprocess.CompletedProcess[str], str]:
    """Prepare version 9.9.9 with these [Unreleased] lines; the result and the changelog."""
    for file in (Path("scripts/prepare-release.sh"), VERSION_FILE):
        (tmp_path / file).parent.mkdir(parents=True)
        shutil.copy(ROOT / file, tmp_path / file)
    changelog = tmp_path / "CHANGELOG.md"
    changelog.write_text(
        f"{heading}\n{unreleased}\n## [1.0.0]\n\n- Old.\n{footer}", encoding="utf-8"
    )
    done = subprocess.run(  # noqa: S603
        ["bash", str(tmp_path / "scripts/prepare-release.sh"), "9.9.9"],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
    )
    return done, changelog.read_text(encoding="utf-8")


def test_a_long_unreleased_section_is_accepted(tmp_path: Path) -> None:
    entries = "\n### Added\n\n" + "- An entry.\n" * 20_000  # more than a pipe holds

    done, changelog = prepare(tmp_path, entries)

    assert (done.returncode, done.stdout) == (0, "9.9.9\n"), done.stderr
    assert '"9.9.9"' in (tmp_path / VERSION_FILE).read_text(encoding="utf-8")
    assert changelog.startswith("## [Unreleased]\n\n## [9.9.9] - ")


def test_an_unreleased_heading_with_a_trailing_space_is_accepted(
    tmp_path: Path,
) -> None:
    done, changelog = prepare(tmp_path, "\n- An entry.\n", heading="## [Unreleased] ")

    assert (done.returncode, done.stdout) == (0, "9.9.9\n"), done.stderr
    assert changelog.startswith("## [Unreleased] \n\n## [9.9.9] - ")


def test_the_new_version_gets_its_compare_link(tmp_path: Path) -> None:
    url = "https://example.com/compare"
    entries = "\n- An entry.\n"
    footer = f"\n[Unreleased]: {url}/v1.0.0...HEAD\n[1.0.0]: {url}/v1.0.0rc1...v1.0.0\n"

    done, changelog = prepare(tmp_path, entries, footer=footer)

    assert done.returncode == 0, done.stderr
    assert changelog.endswith(
        f"- Old.\n\n[Unreleased]: {url}/v9.9.9...HEAD\n"
        f"[9.9.9]: {url}/v1.0.0...v9.9.9\n"
        f"[1.0.0]: {url}/v1.0.0rc1...v1.0.0\n"
    )


@pytest.mark.parametrize("unreleased", ["", "\n  \n\t\n"])
def test_an_unreleased_section_without_entries_is_refused(
    tmp_path: Path, unreleased: str
) -> None:
    done, changelog = prepare(tmp_path, unreleased)

    assert done.returncode == 2
    assert "no ## [Unreleased] entries" in done.stderr
    assert "9.9.9" not in changelog
