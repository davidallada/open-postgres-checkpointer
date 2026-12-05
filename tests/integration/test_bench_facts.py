"""The benchmark ledger's server facts, read from a real server: the checkpoint counters
moved views in Postgres 17, and the matrix runs both sides of that move."""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

import psycopg
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmarks"))
_facts = importlib.import_module("_facts")

pytestmark = pytest.mark.integration


def test_a_requested_checkpoint_shows_in_the_counters(postgres_uri: str) -> None:
    with psycopg.connect(postgres_uri, autocommit=True) as conn:
        before = _facts.checkpoints(conn)
        conn.execute("CHECKPOINT")
        # the checkpointer reports its counters a moment after the command returns
        after = before
        for _ in range(50):
            if after["requested"] > before["requested"]:
                break
            conn.execute("SELECT pg_stat_clear_snapshot(), pg_sleep(0.1)")
            after = _facts.checkpoints(conn)
        assert after["requested"] > before["requested"]
        assert after["timed"] >= before["timed"]


def test_every_tracked_setting_exists_on_this_server(postgres_uri: str) -> None:
    with psycopg.connect(postgres_uri, autocommit=True) as conn:
        facts = _facts.server_facts(conn, image_digest="x")
    assert facts["settings_missing"] == []
