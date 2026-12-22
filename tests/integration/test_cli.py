# pyright: reportPrivateUsage=false
"""Integration tests for the ``opc`` CLI against real PostgreSQL."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import timedelta

import pytest
from psycopg import AsyncConnection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    _migrations,
)
from open_postgres_checkpointer.cli import _sweep

from ._lifecycle import (
    config,
    execute,
    fail_checkpoint_deletes,
    fetch,
    put_checkpoint,
    root_ids,
)

pytestmark = pytest.mark.integration


def _run_opc(
    *args: str, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    """Run ``python -m open_postgres_checkpointer`` as a real CLI subprocess."""
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", "open_postgres_checkpointer", *args],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )


async def test_opc_setup_is_idempotent_on_a_fresh_database(fresh_db: str) -> None:
    first = _run_opc("setup", fresh_db, "--json")
    assert first.returncode == 0, first.stderr
    assert json.loads(first.stdout) == {
        "status": "ok",
        "checkpoint_migrations_head": _migrations.HEAD,
        "opc_migrations_head": _migrations.OPC_HEAD,
    }

    # Re-running on an already-migrated database succeeds cleanly (including with --prepare-threshold none).
    second = _run_opc("setup", "--prepare-threshold", "none", fresh_db)
    assert second.returncode == 0, second.stderr
    assert f"checkpoint_migrations={_migrations.HEAD}" in second.stdout
    assert f"opc_migrations={_migrations.OPC_HEAD}" in second.stdout

    # Verify via saver that the database is usable.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await put_checkpoint(saver, config("t-setup"), "01")
    assert await root_ids(fresh_db, "t-setup") == ["01"]


async def test_opc_setup_honors_pg_env_vars(fresh_db: str) -> None:
    from psycopg.conninfo import conninfo_to_dict

    params = conninfo_to_dict(fresh_db)
    env = dict(os.environ)
    env["PGHOST"] = str(params["host"])
    env["PGPORT"] = str(params["port"])
    env["PGUSER"] = str(params["user"])
    env["PGPASSWORD"] = str(params["password"])
    env["PGDATABASE"] = str(params["dbname"])

    proc = _run_opc("setup", "--json", env=env)
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["status"] == "ok"


async def test_opc_sweep_expires_old_threads_preserves_fresh_and_bounds_batches(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for tid in ("old-1", "old-2", "old-3", "fresh-1"):
            await put_checkpoint(saver, config(tid), "01")
    for tid in ("old-1", "old-2", "old-3"):
        await execute(
            db,
            "UPDATE opc_thread_head SET touched_at = now() - interval '48 hours' WHERE thread_id = %s",
            (tid,),
        )

    # Dry-run previews all 3 expired threads without deleting any.
    preview = _run_opc("sweep", db, "--older-than", "1d", "--dry-run", "--json")
    assert preview.returncode == 0, preview.stderr
    assert json.loads(preview.stdout) == {
        "swept": 3,
        "skipped": 0,
        "failed": 0,
        "more": False,
        "batches": 1,
        "dry_run": True,
    }
    assert await root_ids(db, "old-1") == ["01"]

    # Bounded CronJob sweep: --max-threads 2 --batch-size 1 deletes 2 in 2 batches and reports more=True.
    bounded = _run_opc(
        "sweep",
        db,
        "--older-than",
        "1d",
        "--batch-size",
        "1",
        "--max-threads",
        "2",
        "--json",
    )
    assert bounded.returncode == 0, bounded.stderr
    assert json.loads(bounded.stdout) == {
        "swept": 2,
        "skipped": 0,
        "failed": 0,
        "more": True,
        "batches": 2,
        "dry_run": False,
    }

    # Unbounded drain sweeps the final expired thread and preserves the fresh one.
    drain = _run_opc(
        "sweep",
        db,
        "--older-than",
        "1d",
        "--prepare-threshold",
        "none",
        "--json",
    )
    assert drain.returncode == 0, drain.stderr
    assert json.loads(drain.stdout) == {
        "swept": 1,
        "skipped": 0,
        "failed": 0,
        "more": False,
        "batches": 1,
        "dry_run": False,
    }

    remaining = await fetch(
        db, "SELECT thread_id FROM opc_thread_head ORDER BY thread_id"
    )
    assert remaining == [("fresh-1",)]
    assert await root_ids(db, "fresh-1") == ["01"]


async def test_opc_forwards_calibrate_and_rehydrate_subcommands(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await put_checkpoint(saver, config("t-cli"), "01")

    cal = _run_opc("calibrate", db, "--json", "--max-threads", "5")
    assert cal.returncode == 0, cal.stderr
    cal_data = json.loads(cal.stdout)
    assert cal_data["corpus"]["source_format"] == "opc"
    assert cal_data["corpus"]["threads_sampled"] == 1

    reh = _run_opc("rehydrate", db, "--dry-run")
    assert reh.returncode == 0, reh.stderr
    assert "RehydrateReport(" in reh.stdout


@pytest.mark.parametrize("fate", ["locked", "failing"])
@pytest.mark.parametrize(
    ("max_threads", "swept", "more"), [(None, 13, False), (12, 11, True)]
)
async def test_opc_sweep_tries_a_thread_it_cannot_delete_once(
    db: str, fate: str, max_threads: int | None, swept: int, more: bool
) -> None:
    threads = [f"t{i:02}" for i in range(14)]  # t00 is the longest idle
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for thread in threads:
            await put_checkpoint(saver, config(thread), "01")
    if fate == "failing":
        await fail_checkpoint_deletes(db, "t00", "40001")

    async with await AsyncConnection.connect(db) as holder:
        if fate == "locked":
            await holder.execute(
                "SELECT FROM opc_thread_head WHERE thread_id = 't00' FOR UPDATE"
            )
        summary = await _sweep(
            db, older_than=timedelta(0), batch_size=3, max_threads=max_threads
        )

    assert summary.swept == swept
    assert summary.skipped == (1 if fate == "locked" else 0)
    assert summary.failed == (1 if fate == "failing" else 0)
    assert summary.more is more
    assert await root_ids(db, "t00") == ["01"]


async def test_opc_sweep_goes_past_a_batch_of_locked_threads(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for thread in ("a", "b", "c", "d"):
            await put_checkpoint(saver, config(thread), "01")

    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(
            "SELECT FROM opc_thread_head WHERE thread_id IN ('a', 'b') FOR UPDATE"
        )
        summary = await _sweep(db, older_than=timedelta(0), batch_size=2)

    assert (summary.swept, summary.skipped, summary.more) == (2, 2, False)
