"""Shared pytest hooks for the test suite."""

from __future__ import annotations

import gc
import os
import sys
from typing import TYPE_CHECKING

import pytest

from open_postgres_checkpointer._connection import new_event_loop

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Callable, Generator, Mapping

if sys.platform == "win32":

    def pytest_asyncio_loop_factories(
        config: pytest.Config,
        item: pytest.Item,
    ) -> Mapping[str, Callable[[], asyncio.AbstractEventLoop]]:
        """Run async tests on a selector event loop on Windows, as psycopg requires."""
        return {"selector": new_event_loop}


@pytest.fixture
def isolated_git_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the developer's own git config (commit signing, hooks, templates) out of the
    throwaway repositories a test creates."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


@pytest.fixture
def no_collector() -> Generator[None]:
    """Keep the garbage collector from freeing what a reference cycle holds."""
    gc.disable()
    yield
    gc.enable()


class OpenPool:
    """A stand-in for an open pool that holds no connections: a saver built on it answers
    only what it can without the database."""

    closed = False
    name = "stub-pool"
