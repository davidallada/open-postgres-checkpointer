"""Smoke tests — package version, lazy top-level exports, and lightweight CLI import."""

from __future__ import annotations

import subprocess
import sys

import pytest

import open_postgres_checkpointer


def test_version_is_nonempty_string() -> None:
    assert isinstance(open_postgres_checkpointer.__version__, str)
    assert open_postgres_checkpointer.__version__


def test_lazy_exports_resolve_all_public_symbols_and_dir() -> None:
    names = dir(open_postgres_checkpointer)
    for symbol in open_postgres_checkpointer.__all__:
        assert symbol in names
        assert getattr(open_postgres_checkpointer, symbol) is not None

    with pytest.raises(AttributeError, match="no attribute"):
        _ = open_postgres_checkpointer.__getattr__("does_not_exist")


def test_the_package_loads_psycopg_itself() -> None:
    """Two threads that import different exports first, at once, would otherwise enter
    psycopg's circular imports at two ends, and one gets an ImportError."""
    code = "import sys, open_postgres_checkpointer; assert 'psycopg' in sys.modules"
    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)  # noqa: S603 -- fixed sys.executable + a script of this test's


@pytest.mark.parametrize("module", ["cli", "rehydrate", "calibrate", "compact"])
def test_command_import_does_not_eagerly_load_langgraph_checkpoint_base(
    module: str,
) -> None:
    code = (
        f"import sys, open_postgres_checkpointer.{module}; "
        "assert 'langgraph.checkpoint.base' not in sys.modules"
    )
    proc = subprocess.run(  # noqa: S603 -- fixed sys.executable + a script of this test's
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
