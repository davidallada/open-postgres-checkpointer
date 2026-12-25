"""``ext.asweep_thin``: idle threads keep their latest checkpoints and lose the rest."""

from __future__ import annotations

import asyncio
import logging
import sys
from datetime import timedelta

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection
from psycopg.conninfo import make_conninfo
from psycopg.errors import QueryCanceled

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer.ext import ThinReport, asweep_thin, sweep_thin

from ._lifecycle import (
    META,
    all_read_back,
    assert_named,
    backdate,
    clocks_moved,
    config,
    execute,
    fail_checkpoint_deletes,
    fetch,
    grow,
    id_versioned_checkpoint,
    put_checkpoint,
    root_ids,
    tagged,
    wait_for_lock,
)

pytestmark = pytest.mark.integration

_HOLD_BAD = "SELECT FROM checkpoints WHERE thread_id = 'bad' FOR UPDATE"


async def test_only_idle_threads_are_thinned_and_what_stays_reads_back(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("idle", "busy"):
        await grow(ours, thread, 5)
    await backdate(db, "idle")
    touched = "SELECT touched_at FROM opc_thread_head WHERE thread_id = 'idle'"
    before = await fetch(db, touched)

    report = await asweep_thin(ours, timedelta(hours=1), keep_last=2)

    assert report == ThinReport(
        thread_ids=("idle",), failed=0, more=False, last_thread_id="idle"
    )
    assert await all_read_back(ours, "idle") == 2
    assert await all_read_back(ours, "busy") == 5
    # still idle since its last put, so asweep_expired deletes it when it would have
    assert await fetch(db, touched) == before


@pytest.mark.parametrize(
    ("forward", "idle", "thinned"), [(True, "23:30", ()), (False, "24:30", ("t",))]
)
async def test_a_day_is_24_hours_across_a_clock_change(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    forward: bool,
    idle: str,
    thinned: tuple[str, ...],
) -> None:
    await grow(ours, "t", 3)
    await execute(
        db, "UPDATE opc_thread_head SET touched_at = now() - %s::interval", (idle,)
    )
    uri = clocks_moved(db, forward=forward)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        report = await asweep_thin(saver, timedelta(days=1), keep_last=1)

    assert report.thread_ids == thinned


async def test_a_period_longer_than_the_calendar_thins_nothing(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    await grow(ours, "t", 3)

    report = await asweep_thin(ours, timedelta.max, keep_last=1)

    assert report.thread_ids == ()


async def test_a_loop_visits_every_thread_once_and_the_next_pass_finds_no_work(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """A thinned thread stays idle; it must neither come back within a pass nor be read
    again by every later one."""
    for thread in ("a", "b", "c"):
        await grow(ours, thread, 3)
    await grow(ours, "short", 1)

    visited: list[str] = []
    report = await asweep_thin(ours, timedelta(0), keep_last=1, max_threads=2)
    visited += report.thread_ids
    while report.more:
        report = await asweep_thin(
            ours,
            timedelta(0),
            keep_last=1,
            max_threads=2,
            after_thread=report.last_thread_id,
        )
        visited += report.thread_ids

    assert visited == ["a", "b", "c"]
    assert await asweep_thin(ours, timedelta(0), keep_last=1) == ThinReport(
        thread_ids=(), failed=0, more=False, last_thread_id=None
    )


async def test_a_thread_whose_id_is_empty_is_thinned(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """Its id sorts before every other, so nothing comes before it to start after."""
    for thread in ("", "a"):
        await grow(ours, thread, 3)

    first = await asweep_thin(ours, timedelta(0), keep_last=1, max_threads=1)
    rest = await asweep_thin(
        ours, timedelta(0), keep_last=1, after_thread=first.last_thread_id
    )

    assert first == ThinReport(thread_ids=("",), failed=0, more=True, last_thread_id="")
    assert rest.thread_ids == ("a",)
    assert await all_read_back(ours, "") == 1


async def test_the_largest_max_threads_takes_every_thread(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    await grow(ours, "t", 3)

    report = await asweep_thin(ours, timedelta(0), keep_last=1, max_threads=sys.maxsize)

    assert (report.thread_ids, report.more) == (("t",), False)


async def test_a_thread_is_picked_by_its_longest_namespace_not_by_all_of_them(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``long`` has one root checkpoint and three of a subgraph, the newest in the thread;
    ``wide`` has as many, but no namespace holds more than ``keep_last``."""
    for thread, names in (("long", ("c", "c", "c")), ("wide", ("c", "d", "e"))):
        await put_checkpoint(ours, config(thread), "01")
        for i, ns in enumerate(names, start=2):
            await put_checkpoint(ours, config(thread, checkpoint_ns=ns), f"0{i}")

    report = await asweep_thin(ours, timedelta(0), keep_last=2)

    assert report.thread_ids == ("long",)
    assert await fetch(
        db,
        """SELECT checkpoint_ns, checkpoint_id FROM checkpoints
           WHERE thread_id = 'long' ORDER BY checkpoint_id""",
    ) == [("", "01"), ("c", "03"), ("c", "04")]


async def test_a_filter_thins_only_threads_whose_latest_root_checkpoint_matches(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for tenant in ("a", "b"):
        for checkpoint_id in ("01", "02", "03"):
            await put_checkpoint(ours, tagged(tenant, tenant=tenant), checkpoint_id)

    report = await asweep_thin(ours, timedelta(0), keep_last=1, filter={"tenant": "a"})

    assert report.thread_ids == ("a",)
    assert await root_ids(db, "a") == ["03"]
    assert await root_ids(db, "b") == ["01", "02", "03"]


async def test_a_thread_upstream_wrote_since_our_last_put_is_left_whole(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Its touch time is ours alone, so the thread looks idle while upstream writes it."""
    await grow(ours, "t", 3)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("d"), META, {})

    report = await asweep_thin(ours, timedelta(0), keep_last=1)

    assert report.thread_ids == ()
    assert len(await root_ids(db, "t")) == 4


@pytest.mark.parametrize("sqlstate", ["23001", "23503", "40001"])
async def test_a_thread_whose_prune_fails_is_counted_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    sqlstate: str,
) -> None:
    for thread in ("bad", "good"):
        await grow(ours, thread, 3)
    await fail_checkpoint_deletes(db, "bad", sqlstate)

    report = await asweep_thin(ours, timedelta(0), keep_last=1)

    assert report == ThinReport(
        thread_ids=("good",), failed=1, more=False, last_thread_id="good"
    )
    assert await all_read_back(ours, "bad") == 3
    assert await all_read_back(ours, "good") == 1
    assert_named(caplog, "bad", sqlstate)


async def test_a_thread_whose_prune_deadlocks_is_counted_and_the_pass_goes_on(
    db: str,
) -> None:
    # the prune checks for a deadlock late enough for the other side to have joined it,
    # and the other side never checks, so the prune's delete is the one refused
    pruner_uri = make_conninfo(db, options="-c deadlock_timeout=5s")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(pruner_uri) as saver:
        for thread in ("bad", "good"):
            await grow(saver, thread, 3)
        first, second, _ = await root_ids(db, "bad")
        lock = """SELECT FROM checkpoints WHERE thread_id = 'bad' AND checkpoint_id = %s
                  FOR UPDATE"""
        async with await AsyncConnection.connect(db) as other:
            await other.execute("SET deadlock_timeout = '10min'")
            await other.execute(lock, (second,))
            thin = asyncio.create_task(asweep_thin(saver, timedelta(0), keep_last=1))
            # the prune has deleted the first checkpoint and waits for the second
            await wait_for_lock(db, marker="checkpoints")
            await other.execute(lock, (first,))
            await other.rollback()
            report = await thin

        assert report == ThinReport(
            thread_ids=("good",), failed=1, more=False, last_thread_id="good"
        )
        assert await all_read_back(saver, "bad") == 3
        assert await all_read_back(saver, "good") == 1


@pytest.mark.parametrize("setting", ["statement_timeout", "lock_timeout"])
async def test_a_thread_whose_prune_times_out_is_named_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    setting: str,
) -> None:
    """Every pass goes in ``thread_id`` order, so one that ended here would never reach the
    threads after it."""
    for thread in ("a", "bad", "c"):
        await grow(ours, thread, 3)
    uri = make_conninfo(db, options=f"-c {setting}=1s")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
        await AsyncConnection.connect(db) as holder,
    ):
        await holder.execute(_HOLD_BAD)
        with caplog.at_level(
            logging.WARNING, "open_postgres_checkpointer.ext.retention"
        ):
            report = await asweep_thin(saver, timedelta(0), keep_last=1)

    assert report == ThinReport(
        thread_ids=("a", "c"), failed=1, more=False, last_thread_id="c"
    )
    assert await all_read_back(ours, "bad") == 3
    (record,) = caplog.records
    assert "'bad'" in record.getMessage()


async def test_a_thread_with_a_format_postgres_cannot_read_fails_alone(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("bad", "good"):
        await grow(ours, thread, 3)
    await execute(
        db,
        """UPDATE checkpoints SET checkpoint = checkpoint || '{"v": "four"}'
           WHERE thread_id = 'bad'""",
    )

    report = await asweep_thin(ours, timedelta(0), keep_last=1)

    assert (report.thread_ids, report.failed) == (("good",), 1)


async def test_a_prune_that_is_cancelled_on_the_server_ends_the_pass(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``pg_cancel_backend`` has the SQLSTATE of a statement timeout, but someone meant the
    pass to stop: it prunes no other thread."""
    for thread in ("a", "bad", "c"):
        await grow(ours, thread, 3)
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(_HOLD_BAD)
        thin = asyncio.create_task(asweep_thin(ours, timedelta(0), keep_last=1))
        await wait_for_lock(db, marker="checkpoints")
        cancelled = await fetch(
            db,
            """SELECT pg_cancel_backend(pid) FROM pg_stat_activity
               WHERE wait_event_type = 'Lock' AND datname = current_database()""",
        )
        assert cancelled == [(True,)]
        with pytest.raises(QueryCanceled, match="user request"):
            await thin

    assert [len(await root_ids(db, t)) for t in ("a", "bad", "c")] == [1, 3, 3]


async def test_the_sync_twin_passes_every_argument_on(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Dropping any one argument changes the report or what the threads keep."""
    for thread in ("a", "b", "c", "d"):
        conf = tagged(thread, tenant="x" if thread == "b" else "y")
        for checkpoint_id in ("01", "02", "03"):
            await put_checkpoint(ours, conf, checkpoint_id)

    def thin() -> ThinReport:
        with OpenPostgresCheckpointer.from_conn_string(db) as sync_saver:
            return sweep_thin(
                sync_saver,
                timedelta(0),
                keep_last=2,
                filter={"tenant": "y"},
                max_threads=1,
                after_thread="a",
            )

    report = await asyncio.to_thread(thin)

    assert report == ThinReport(
        thread_ids=("c",), failed=0, more=True, last_thread_id="c"
    )
    assert await root_ids(db, "c") == ["02", "03"]
