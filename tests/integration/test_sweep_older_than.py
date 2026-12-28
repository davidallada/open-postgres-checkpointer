"""``ext.asweep_older_than`` and ``opc prune`` (ADR-0070): the age cut of
``aprune_older_than``, whose own tests are in ``test_ext_age.py``, over every thread."""

from __future__ import annotations

import asyncio
import json
import logging
import shlex
import sys
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection
from psycopg.conninfo import make_conninfo
from psycopg.errors import LockNotAvailable, QueryCanceled

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer import cli as cli_module
from open_postgres_checkpointer.ext import (
    AgeSweepReport,
    age,
    aseed_thread_heads,
    asweep_older_than,
    sweep_older_than,
)

from ._lifecycle import (
    HOLD_BAD,
    META,
    all_read_back,
    assert_named,
    cancel_the_blocked_statement,
    config,
    execute,
    fail_checkpoint_deletes,
    grow,
    id_versioned_checkpoint,
    put_checkpoint,
    root_ids,
    run_opc,
    tagged,
)
from .test_ext_age import _age

pytestmark = pytest.mark.integration

_MONTH = timedelta(days=30)


async def _daily(
    saver: AsyncOpenPostgresCheckpointer, uri: str, *threads: str, **metadata: str
) -> None:
    """Threads written just now, each with checkpoints ``01`` and ``02`` of 40 days ago and
    ``03`` of today."""
    for thread in threads:
        for checkpoint_id in ("01", "02", "03"):
            await put_checkpoint(saver, tagged(thread, **metadata), checkpoint_id)
        await _age(uri, thread, [("", "01"), ("", "02")])


async def _break_ts(uri: str, thread: str, ts: str = "yesterday-ish") -> None:
    await execute(
        uri,
        """UPDATE checkpoints SET checkpoint = jsonb_set(checkpoint, '{ts}', to_jsonb(%s::text))
           WHERE thread_id = %s AND checkpoint_id = '02'""",
        (ts, thread),
    )


async def test_threads_in_use_lose_their_old_checkpoints_and_keep_the_rest(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("busy", "old", "young"):
        await grow(ours, thread, 5)
    ids = {t: [("", i) for i in await root_ids(db, t)] for t in ("busy", "old")}
    await _age(db, "busy", ids["busy"][:3])
    await _age(db, "old", ids["old"])

    report = await asweep_older_than(ours, _MONTH)

    assert report == AgeSweepReport(
        threads=3, deleted=3 + 4, failed=0, more=False, last_thread_id="young"
    )
    kept = [await all_read_back(ours, t) for t in ("busy", "old", "young")]
    assert kept == [2, 1, 5]
    assert (await asweep_older_than(ours, _MONTH, keep_last=3)).deleted == 0


async def test_a_loop_visits_every_thread_once_also_when_nothing_is_old(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``""`` is a thread id like any other, and as a cursor it is not "from the start"."""
    await _daily(ours, db, "", "a", "b", "c", "d")

    async def sweep() -> list[tuple[int, str | None, bool]]:
        calls: list[tuple[int, str | None, bool]] = []
        after: str | None = None
        while True:
            r = await asweep_older_than(ours, _MONTH, max_threads=1, after_thread=after)
            assert (r.threads, r.failed) == (1, 0)
            calls.append((r.deleted, r.last_thread_id, r.more))
            assert len(calls) <= 5
            if not r.more:
                return calls
            after = r.last_thread_id

    ids = ["", "a", "b", "c", "d"]
    assert await sweep() == [(2, t, t != "d") for t in ids]
    assert await sweep() == [(0, t, t != "d") for t in ids]
    assert await asweep_older_than(ours, _MONTH, after_thread="d") == AgeSweepReport(
        threads=0, deleted=0, failed=0, more=False, last_thread_id=None
    )
    whole = await asweep_older_than(ours, _MONTH, max_threads=sys.maxsize)
    assert (whole.threads, whole.more) == (5, False)


async def test_a_filter_matches_the_latest_root_checkpoints_metadata(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _daily(ours, db, "a", tenant="a")
    await _daily(ours, db, "b", tenant="b")

    report = await asweep_older_than(ours, _MONTH, filter={"tenant": "b"})

    assert (report.threads, report.deleted) == (1, 2)
    assert await root_ids(db, "a") == ["01", "02", "03"]
    assert await root_ids(db, "b") == ["03"]


@pytest.mark.parametrize("ts", ["yesterday-ish", "2026-13-45T00:00:00+00:00", ""])
async def test_a_ts_postgres_cannot_read_fails_its_thread_only_and_names_it(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    ts: str,
) -> None:
    await _daily(ours, db, "a", "bad", "c")
    await _break_ts(db, "bad", ts)

    with caplog.at_level(logging.WARNING, "open_postgres_checkpointer.ext.age"):
        report = await asweep_older_than(ours, _MONTH)

    assert report == AgeSweepReport(
        threads=2, deleted=4, failed=1, more=False, last_thread_id="c"
    )
    assert await root_ids(db, "bad") == ["01", "02", "03"]
    (record,) = caplog.records
    assert "'bad'" in record.getMessage()


@pytest.mark.parametrize("sqlstate", ["23001", "23503", "40001", "40P01"])
async def test_a_thread_whose_prune_conflicts_is_counted_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    sqlstate: str,
) -> None:
    await _daily(ours, db, "bad", "good")
    await fail_checkpoint_deletes(db, "bad", sqlstate)

    report = await asweep_older_than(ours, _MONTH)

    assert report == AgeSweepReport(
        threads=1, deleted=2, failed=1, more=False, last_thread_id="good"
    )
    assert await root_ids(db, "bad") == ["01", "02", "03"]
    assert_named(caplog, "bad", sqlstate)


@pytest.mark.parametrize(
    ("setting", "error"),
    [("statement_timeout", QueryCanceled), ("lock_timeout", LockNotAvailable)],
)
async def test_a_thread_whose_prune_times_out_is_named_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    setting: str,
    error: type[Exception],
) -> None:
    """The server's own timeouts, while another session holds the thread's rows."""
    await _daily(ours, db, "a", "bad", "c")
    uri = make_conninfo(db, options=f"-c {setting}=1s")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
        await AsyncConnection.connect(db) as holder,
    ):
        await holder.execute(HOLD_BAD)
        with caplog.at_level(logging.WARNING, "open_postgres_checkpointer.ext.age"):
            report = await asweep_older_than(saver, _MONTH)
        assert report == AgeSweepReport(
            threads=2, deleted=4, failed=1, more=False, last_thread_id="c"
        )
        (record,) = caplog.records
        assert "'bad'" in record.getMessage()
        await holder.rollback()

        # outside a thread's prune, a timeout ends the pass
        await holder.execute("LOCK TABLE opc_thread_head IN ACCESS EXCLUSIVE MODE")
        with pytest.raises(error):
            await asweep_older_than(saver, _MONTH)
        await holder.rollback()

        assert (await asweep_older_than(saver, _MONTH)).deleted == 2
    assert await root_ids(db, "bad") == ["03"]


async def test_a_prune_that_is_cancelled_on_the_server_ends_the_pass(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``pg_cancel_backend`` has the SQLSTATE of a statement timeout, but someone meant the
    job to stop: it exits with 1 and prunes no other thread."""
    await _daily(ours, db, "a", "bad", "c")
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(HOLD_BAD)
        run = asyncio.create_task(
            asyncio.to_thread(run_opc, "prune", db, "--older-than=30d", "--json")
        )
        await cancel_the_blocked_statement(db, "checkpoints")
        proc = await run
        await holder.rollback()

    assert proc.returncode == 1
    assert proc.stdout == ""
    assert "canceling statement due to user request" in proc.stderr
    left = [await root_ids(db, t) for t in ("a", "bad", "c")]
    assert left == [["03"], ["01", "02", "03"], ["01", "02", "03"]]


async def test_threads_upstream_writes_are_swept_once_they_have_a_head_row(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``ours`` has a head row that upstream's newer checkpoint is ahead of; ``theirs`` has
    none until it is seeded."""
    await _daily(ours, db, "ours")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        for thread in ("ours", "theirs"):
            for checkpoint_id in ("04", "05"):
                await upstream.aput(
                    config(thread), id_versioned_checkpoint(checkpoint_id), META, {}
                )
    await _age(db, "theirs", [("", "04")])

    assert (await asweep_older_than(ours, _MONTH)).threads == 1
    assert await root_ids(db, "ours") == ["03", "04", "05"]
    assert await root_ids(db, "theirs") == ["04", "05"]

    await aseed_thread_heads(ours)
    assert (await asweep_older_than(ours, _MONTH)).threads == 2
    assert await root_ids(db, "theirs") == ["05"]


async def test_the_sync_twin_passes_every_argument_on(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _daily(ours, db, "a", "c", "d", tenant="y")
    await _daily(ours, db, "b", tenant="x")
    for thread in ("a", "b", "c", "d"):
        await _age(db, thread, [("", "03")])

    def sweep() -> list[AgeSweepReport]:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            return [
                sweep_older_than(
                    saver,
                    _MONTH,
                    keep_last=2,
                    filter={"tenant": "y"},
                    max_threads=1,
                    after_thread="a",
                    dry_run=dry_run,
                )
                for dry_run in (True, False)
            ]

    planned, report = await asyncio.to_thread(sweep)

    assert report == AgeSweepReport(
        threads=1, deleted=1, failed=0, more=True, last_thread_id="c"
    )
    assert planned == report
    assert await root_ids(db, "c") == ["02", "03"]


# ── opc prune ───────────────────────────────────────────────────────────────────────


async def _prune(uri: str, **options: Any) -> cli_module._PruneSummary:
    """``opc prune --older-than 30d`` in this process, so that a test can shrink its batches."""
    defaults: dict[str, Any] = {
        "keep_last": 1,
        "thread_ids": None,
        "metadata_filter": None,
        "max_threads": None,
        "after_thread": None,
        "dry_run": False,
        "conn_kwargs": None,
    }
    return await cli_module._prune(uri, older_than=_MONTH, **{**defaults, **options})


async def test_opc_prune_run_again_with_a_small_limit_reaches_every_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scheduled job starts at the first thread each time. Threads pruned before, one with
    nothing old and one that fails on every run come first, and none uses up the limit."""
    old = [f"t{i}" for i in range(7)]
    await _daily(ours, db, "bad", *old)
    await _break_ts(db, "bad")
    await put_checkpoint(ours, config("a-young"), "01")
    monkeypatch.setattr(cli_module, "DEFAULT_SWEEP_BATCH_SIZE", 3)

    runs: list[cli_module._PruneSummary] = []
    while not runs or runs[-1].more:
        planned = await _prune(db, max_threads=2, dry_run=True)
        runs.append(await _prune(db, max_threads=2))
        assert planned == replace(runs[-1], dry_run=True)
        assert len(runs) <= 4

    assert [(r.deleted, r.last_thread_id) for r in runs] == [
        (4, "t1"),
        (4, "t3"),
        (4, "t5"),
        (2, "t6"),
    ]
    assert {r.failed for r in runs} == {1}
    assert [await root_ids(db, t) for t in old] == [["03"]] * 7


async def test_opc_prune_goes_on_from_its_cursor_without_skipping_a_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The limit is reached in the middle of a batch, at its end and at the last thread."""
    threads = ["", "a", "b", "c", "d"]
    await _daily(ours, db, *threads)
    monkeypatch.setattr(cli_module, "DEFAULT_SWEEP_BATCH_SIZE", 3)

    after: str | None = None
    for thread in threads:
        run = await _prune(db, max_threads=1, after_thread=after)
        after = run.last_thread_id
        assert (after, run.threads, run.deleted) == (thread, 1, 2)
        assert run.more == (thread != "d")

    assert [await root_ids(db, t) for t in threads] == [["03"]] * 5


async def test_opc_prune_picks_its_threads_a_batch_at_a_time_also_with_a_limit(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _daily(ours, db, *"abcdef")
    await _prune(db, max_threads=5)
    asked: list[int] = []
    pick = age.pick_page

    async def counted(
        saver: AsyncOpenPostgresCheckpointer,
        metadata_filter: dict[str, Any] | None,
        max_threads: int,
        after_thread: str | None,
    ) -> tuple[list[str], bool]:
        asked.append(max_threads)
        return await pick(saver, metadata_filter, max_threads, after_thread)

    monkeypatch.setattr(age, "pick_page", counted)

    run = await _prune(db, max_threads=1)

    assert (run.threads, run.deleted, run.more) == (6, 2, False)
    assert asked == [cli_module.DEFAULT_SWEEP_BATCH_SIZE]


async def test_opc_prune_goes_on_from_its_hint_also_past_an_empty_thread_id(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _daily(ours, db, "", "-it's 1", "t2")
    prune = ("prune", db, "--older-than", "30d", "--max-threads", "1")

    first = run_opc(*prune)
    assert first.returncode == 0, first.stderr
    assert (
        "Deleted 2 checkpoint(s), checking 1 thread(s) in 1 batch(es) "
        "(failed=0, more=true)." in first.stdout
    )
    (hint,) = [w for w in shlex.split(first.stdout) if w.startswith("--after-thread=")]
    assert hint == "--after-thread="

    second = run_opc(*prune, hint, "--json")
    assert json.loads(second.stdout) == {
        "threads": 1,
        "deleted": 2,
        "failed": 0,
        "more": True,
        "batches": 1,
        "last_thread_id": "-it's 1",
        "dry_run": False,
    }
    assert await root_ids(db, "t2") == ["01", "02", "03"]


async def test_opc_prune_reports_a_failed_thread_and_exits_0(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _daily(ours, db, "a", "bad", "c", "d", "e")
    await _break_ts(db, "bad")
    monkeypatch.setattr(cli_module, "DEFAULT_SWEEP_BATCH_SIZE", 2)

    summary = await _prune(db, keep_last=2, max_threads=2)
    assert (summary.threads, summary.deleted, summary.failed) == (2, 2, 1)
    assert (summary.batches, summary.more, summary.last_thread_id) == (2, True, "c")

    proc = run_opc("prune", db, "--older-than=30d", "--json")
    assert proc.returncode == 0, proc.stderr
    assert proc.stderr.startswith("opc prune: thread 'bad' was not pruned by age: ")
    result = json.loads(proc.stdout)
    assert (result["threads"], result["failed"], result["more"]) == (4, 1, False)
    assert await root_ids(db, "e") == ["03"]


async def test_opc_prune_takes_a_filter_or_named_threads(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _daily(ours, db, "a", "c", "d", tenant="a")
    await _daily(ours, db, "b", tenant="b")
    prune = ("prune", db, "--older-than=30d", "--json")

    named = run_opc(*prune, "--thread-id=c", "--thread-id=absent", "--thread-id=c")
    assert named.returncode == 0, named.stderr
    assert json.loads(named.stdout) == {
        "threads": 2,
        "deleted": 2,
        "failed": 0,
        "more": False,
        "batches": 1,
        "last_thread_id": "absent",
        "dry_run": False,
    }
    left = [len(await root_ids(db, t)) for t in ("a", "b", "c", "d")]
    assert left == [3, 3, 1, 3]

    matching = run_opc(*prune, "--filter", '{"tenant": "b"}')
    assert json.loads(matching.stdout)["threads"] == 1
    left = [len(await root_ids(db, t)) for t in ("a", "b", "c", "d")]
    assert left == [3, 1, 1, 3]
