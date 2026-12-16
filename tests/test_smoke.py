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


def test_rehydrate_import_does_not_eagerly_load_langgraph_checkpoint_base() -> None:
    code = (
        "import sys, open_postgres_checkpointer.rehydrate; "
        "assert 'langgraph.checkpoint.base' not in sys.modules"
    )
    proc = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr


def test_calibrate_import_does_not_eagerly_load_langgraph_checkpoint_base() -> None:
    code = (
        "import sys, open_postgres_checkpointer.calibrate; "
        "assert 'langgraph.checkpoint.base' not in sys.modules"
    )
    proc = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr


def test_compact_import_does_not_eagerly_load_langgraph_checkpoint_base() -> None:
    code = (
        "import sys, open_postgres_checkpointer.compact; "
        "assert 'langgraph.checkpoint.base' not in sys.modules"
    )
    proc = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
