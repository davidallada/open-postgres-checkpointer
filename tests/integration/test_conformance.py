"""Upstream's conformance suite passes unmodified against our saver, with patches on (the
default) and in full-copies mode: every capability the saver overrides, not only the base
ones. The sync saver passes it too, through :class:`~._sync.AsAsync`.

The same harness as ``test_conformance_baseline.py``, which proves the rig on upstream's
own saver; only the saver differs.
"""

from __future__ import annotations

import pytest

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)

from ._sync import AsAsync
from .conftest import assert_conformance

pytestmark = pytest.mark.integration


def _skip(full_copies: bool) -> frozenset[str]:
    """Full-copies mode refuses transcripts, whose rows upstream's saver cannot read. The
    suite tests them from 0.0.3 on."""
    return frozenset({"transcript"} if full_copies else ())


async def test_our_saver_passes_conformance(db: str, full_copies: bool) -> None:
    async def our_saver():
        async with AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=full_copies
        ) as saver:
            yield saver

    await assert_conformance(
        f"AsyncOpenPostgresCheckpointer, full_copies_only={full_copies}",
        our_saver,
        skip=_skip(full_copies),
    )


async def test_the_sync_saver_passes_conformance(db: str, full_copies: bool) -> None:
    async def sync_saver():
        with OpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=full_copies
        ) as saver:
            yield AsAsync(saver)

    # every capability detected: one AsAsync does not override would otherwise pass
    await assert_conformance(
        "OpenPostgresCheckpointer", sync_saver, skip=_skip(full_copies)
    )
