"""``dry_run`` of ``ext.asweep_thin`` and ``ext.asweep_older_than``, and ``--dry-run`` of
``opc thin`` and ``opc prune`` (ADR-0104): the numbers of the call that then deletes, from a
call that changes and locks nothing."""

from __future__ import annotations

import json
import logging
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING, Any

import pytest
from psycopg import AsyncConnection
from psycopg.conninfo import make_conninfo

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.ext import asweep_older_than, asweep_thin

from ._lifecycle import (
    TABLES,
    every_row,
    execute,
    fetch,
    grow,
    run_opc,
    run_turns,
)
from .test_ext_age import _GRAPHS, _age

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.integration

_MONTH = timedelta(days=30)
_SWEEPS: dict[str, Callable[..., Any]] = {
    "thin": partial(asweep_thin, idle_for=timedelta(0), keep_last=1),
    "prune": partial(asweep_older_than, age=_MONTH),
}
_COMMANDS = {
    "thin": ("thin", "--older-than=1s", "--keep-last=1"),
    "prune": ("prune", "--older-than=30d"),
}


async def _age_two_thirds(uri: str, thread: str) -> None:
    """Make the older two thirds of ``thread``'s checkpoints 40 days old."""
    keys = await fetch(
        uri,
        """SELECT checkpoint_ns, checkpoint_id FROM checkpoints WHERE thread_id = %s
           ORDER BY checkpoint_id""",
        (thread,),
    )
    await _age(uri, thread, keys[: len(keys) * 2 // 3])


@pytest.mark.parametrize("sweep", _SWEEPS)
@pytest.mark.parametrize("kind", _GRAPHS)
async def test_a_dry_run_has_the_numbers_of_the_sweep_after_it_and_changes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str, kind: str, sweep: str
) -> None:
    """Of a graph on plain channels, on ``DeltaChannel``s, with subgraph calls, and with a
    subgraph that has a namespace and a history of its own."""
    app = _GRAPHS[kind].compile(checkpointer=ours)
    await run_turns(app, "runs", 6, run_id="run")
    await run_turns(app, "no-runs", 8)
    await run_turns(app, "short", 1)
    for thread in ("runs", "no-runs"):
        await _age_two_thirds(db, thread)
    before, held = await every_row(db), ours._base_cache.held
    assert held > 0

    planned = await _SWEEPS[sweep](ours, dry_run=True)

    assert await every_row(db) == before
    assert ours._base_cache.held == held
    assert await _SWEEPS[sweep](ours) == planned
    assert ours._base_cache.held < held  # the sweep can delete their rows
    left = len((await every_row(db))["checkpoints"])
    assert planned.deleted == len(before["checkpoints"]) - left > 0


@pytest.mark.parametrize("sweep", _SWEEPS)
async def test_a_dry_run_waits_for_no_row_lock_and_so_takes_none(
    ours: AsyncOpenPostgresCheckpointer, db: str, sweep: str
) -> None:
    """Another session holds the strongest lock on every row; the sweep itself cannot pass."""
    await grow(ours, "t", 3)
    await _age_two_thirds(db, "t")
    uri = make_conninfo(db, options="-c lock_timeout=1s")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
        await AsyncConnection.connect(db) as holder,
    ):
        for table in (*TABLES, "opc_thread_head"):
            await holder.execute(f"SELECT FROM {table} FOR UPDATE")

        planned = await _SWEEPS[sweep](saver, dry_run=True)
        blocked = await _SWEEPS[sweep](saver)

    assert (planned.deleted, planned.failed) == (2, 0)
    assert (blocked.deleted, blocked.failed) == (0, 1)


@pytest.mark.parametrize("sweep", _SWEEPS)
async def test_a_dry_run_counts_a_thread_that_cannot_be_read_as_the_sweep_does(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    sweep: str,
) -> None:
    for thread in ("bad", "good"):
        await grow(ours, thread, 3)
        await _age_two_thirds(db, thread)
    await execute(
        db,
        """UPDATE checkpoints SET checkpoint = checkpoint || '{"v": "four", "ts": "noon-ish"}'
           WHERE thread_id = 'bad'""",
    )

    with caplog.at_level(logging.WARNING, "open_postgres_checkpointer"):
        planned = await _SWEEPS[sweep](ours, dry_run=True)
        (said,) = [r.getMessage() for r in caplog.records]
        swept = await _SWEEPS[sweep](ours)

    assert said.startswith("thread 'bad' would not be ")
    assert (planned.deleted, planned.failed) == (2, 1)
    assert swept == planned


@pytest.mark.parametrize("command", _COMMANDS)
async def test_opc_dry_run_prints_what_the_command_then_deletes(
    ours: AsyncOpenPostgresCheckpointer, db: str, command: str
) -> None:
    for thread in ("a", "b", "c"):
        await grow(ours, thread, 3)
        await _age_two_thirds(db, thread)
    await execute(db, "UPDATE opc_thread_head SET touched_at = now() - interval '1 h'")
    before = await every_row(db)
    name, *options = _COMMANDS[command]
    run = partial(run_opc, name, db, *options, "--max-threads=2")

    text = run("--dry-run")
    planned = run("--dry-run", "--json")

    assert (text.returncode, planned.returncode) == (0, 0), text.stderr + planned.stderr
    assert await every_row(db) == before
    assert text.stdout.startswith("Dry run: would ")
    assert "delete 4 checkpoint(s)" in text.stdout
    assert "(failed=0, more=true)." in text.stdout
    # from there on is no way to start the real run: it would pass over `a` and `b`
    assert text.stdout.endswith("pass --after-thread=b to continue the dry run.\n")
    done = run("--json")
    assert json.loads(done.stdout) == json.loads(planned.stdout) | {"dry_run": False}
    assert json.loads(done.stdout)["deleted"] == 4


async def test_opc_prune_dry_run_of_a_named_thread_leaves_it_whole(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    await _age_two_thirds(db, "t")
    before = await every_row(db)

    planned = run_opc("prune", db, "--older-than=30d", "--thread-id=t", "--dry-run")

    assert planned.stdout == (
        "Dry run: would delete 2 checkpoint(s), checking 1 thread(s) "
        "(failed=0, more=false).\n"
    )
    assert await every_row(db) == before
