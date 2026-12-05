"""Prove the conformance harness itself: upstream's AsyncPostgresSaver must pass the
conformance suite on our rig. If this is red, the rig is broken, not the saver.
"""

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from .conftest import assert_conformance

pytestmark = pytest.mark.integration


async def test_upstream_saver_passes_conformance(fresh_db: str) -> None:
    async def postgres_saver():
        async with AsyncPostgresSaver.from_conn_string(fresh_db) as saver:
            await saver.setup()
            yield saver

    await assert_conformance("AsyncPostgresSaver", postgres_saver, base_only=True)
