"""Shared pytest hooks for the test suite."""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

from open_postgres_checkpointer._connection import new_event_loop

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Callable, Mapping

    import pytest

if sys.platform == "win32":

    def pytest_asyncio_loop_factories(
        config: pytest.Config,
        item: pytest.Item,
    ) -> Mapping[str, Callable[[], asyncio.AbstractEventLoop]]:
        """Run async tests on a selector event loop on Windows, as psycopg requires."""
        return {"selector": new_event_loop}


class OpenPool:
    """A stand-in for an open pool that holds no connections: a saver built on it answers
    only what it can without the database."""

    closed = False
    name = "stub-pool"
