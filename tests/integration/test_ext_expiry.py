# pyright: reportPrivateUsage=false
"""``ext.aset_expiry`` (ADR-0106): a thread with an expiry period of its own is swept and
archived by that one, and setting it disturbs no run."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    SweepReport,
    _sql,
)
from open_postgres_checkpointer.ext import (
    aarchive_expired,
    aexport_thread_stream,
    afork_thread,
    aimport_thread_stream,
    aseed_thread_heads,
    aset_expiry,
    asweep_thin,
    set_expiry,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    backdate,
    config,
    continuing_config,
    fetch,
    grow,
    head_row,
    paused_before,
    put_checkpoint,
    put_threads,
    read_config,
    root_ids,
    set_default_isolation,
    tagged,
    until_paused,
    upstream_put,
    wait_for_lock,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

pytestmark = pytest.mark.integration

HOUR, DAY = timedelta(hours=1), timedelta(days=1)


async def _periods(uri: str) -> dict[str, timedelta | None]:
    return dict(await fetch(uri, "SELECT thread_id, idle_for FROM opc_thread_head"))


async def _idle_threads(
    saver: AsyncOpenPostgresCheckpointer, uri: str, *threads: str
) -> None:
    """``threads``, each last written two hours ago."""
    await put_threads(saver, *threads)
    for thread in threads:
        await backdate(uri, thread)


# ── which period a sweep goes by ────────────────────────────────────────────────────────


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize(
    ("own", "called_with", "swept"),
    [
        pytest.param(HOUR, timedelta.max, ("own",), id="shorter"),
        pytest.param(DAY, timedelta(0), ("other",), id="longer"),
        pytest.param(None, HOUR, ("other", "own"), id="none"),
    ],
)
async def test_a_thread_is_swept_by_its_own_period_and_the_others_by_the_calls(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    own: timedelta | None,
    called_with: timedelta,
    swept: tuple[str, ...],
    dry_run: bool,
) -> None:
    """Idle for two hours before the period is set, which does not count as activity."""
    await _idle_threads(ours, db, "other", "own")
    await aset_expiry(ours, ["own"], own)

    report = await ours.asweep_expired(called_with, dry_run=dry_run)

    assert tuple(sorted(report.thread_ids)) == swept
    gone = () if dry_run else swept
    assert set(await _periods(db)) == {"other", "own"} - set(gone)


async def test_timedelta_max_keeps_a_thread_for_good(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_threads(ours, "t")
    await aset_expiry(ours, ["t"], timedelta.max)
    await backdate(db, "t", timedelta(days=365_000))

    assert await ours.asweep_expired(timedelta(0)) == SweepReport(0, 0, 0, False)
    assert await _periods(db) == {"t": timedelta.max}


async def test_none_takes_the_period_away(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _idle_threads(ours, db, "t")
    await aset_expiry(ours, ["t"], timedelta.max)

    assert await aset_expiry(ours, ["t"], None) == ["t"]

    assert (await ours.asweep_expired(HOUR)).thread_ids == ("t",)


async def test_a_filtered_sweep_takes_a_thread_past_its_own_period_only_if_it_matches(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread, tenant in (("a", "a"), ("a-kept", "a"), ("b", "b")):
        await put_checkpoint(ours, tagged(thread, tenant=tenant), "01")
        await backdate(db, thread)
    await aset_expiry(ours, ["a", "b"], HOUR)
    await aset_expiry(ours, ["a-kept"], DAY)

    report = await ours.asweep_expired(timedelta(0), filter={"tenant": "a"})

    assert report.thread_ids == ("a",)


@pytest.mark.parametrize(
    ("own", "called_with", "then"),
    [
        pytest.param(None, HOUR, timedelta.max, id="given"),
        pytest.param(HOUR, DAY, None, id="taken-away"),
    ],
)
async def test_a_period_changed_after_the_sweep_picked_the_thread_keeps_it(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    own: timedelta | None,
    called_with: timedelta,
    then: timedelta | None,
) -> None:
    await _idle_threads(ours, db, "t")
    await aset_expiry(ours, ["t"], own)
    async with paused_before(db, _sql.SWEEP_LOCK_SQL) as (sweeper, arrived, go):
        sweep = asyncio.create_task(sweeper.asweep_expired(called_with))
        await until_paused(sweep, arrived)
        await aset_expiry(ours, ["t"], then)
        go.set()
        report = await sweep

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await root_ids(db, "t") == ["01"]


async def test_the_archive_goes_by_the_period_the_thread_has_when_it_is_deleted(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _idle_threads(ours, db, "due", "kept", "kept-meanwhile")
    await aset_expiry(ours, ["due", "kept-meanwhile"], HOUR)
    bundles: set[str] = set()

    async def write(thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        bundles.add(thread_id)
        async for _ in chunks:
            pass
        await aset_expiry(ours, ["kept-meanwhile"], timedelta.max)

    async def discard(thread_id: str, /) -> None:
        bundles.remove(thread_id)

    report = await aarchive_expired(ours, DAY, write, discard=discard)

    assert (report.thread_ids, report.kept) == (("due",), ("kept-meanwhile",))
    assert bundles == {"due"}
    assert set(await _periods(db)) == {"kept", "kept-meanwhile"}


async def test_thinning_goes_by_the_calls_period_alone(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("kept", "short"):
        await grow(ours, thread, 3)
        await backdate(db, thread)
    await aset_expiry(ours, ["kept"], timedelta.max)
    await aset_expiry(ours, ["short"], timedelta(0))

    assert (await asweep_thin(ours, DAY, keep_last=1)).thread_ids == ()
    assert (await asweep_thin(ours, HOUR, keep_last=1)).thread_ids == ("kept", "short")


# ── which threads have one ──────────────────────────────────────────────────────────────


async def test_only_threads_with_a_head_row_are_reached_and_named(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_threads(ours, "a", "b")
    await upstream_put(db, "upstreams", "01")
    asked = ["b", "missing", "upstreams", "a", "b"]

    assert await aset_expiry(ours, asked, HOUR) == ["b", "a"]
    assert await _periods(db) == {"a": HOUR, "b": HOUR}

    await aseed_thread_heads(ours)
    assert await aset_expiry(ours, asked, HOUR) == ["b", "upstreams", "a"]


async def _copy(saver: AsyncOpenPostgresCheckpointer) -> None:
    await saver.acopy_thread("src", "dst")


async def _fork(saver: AsyncOpenPostgresCheckpointer) -> None:
    await afork_thread(saver, "src", "dst", checkpoint_id="01")


async def _import(saver: AsyncOpenPostgresCheckpointer) -> None:
    await aimport_thread_stream(
        saver, aexport_thread_stream(saver, "src"), target_thread_id="dst"
    )


@pytest.mark.parametrize("row_left", [False, True], ids=["new-row", "row-left"])
@pytest.mark.parametrize("make", [_copy, _fork, _import])
async def test_a_copy_a_fork_and_an_import_start_without_a_period(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    make: Callable[[AsyncOpenPostgresCheckpointer], Awaitable[None]],
    row_left: bool,
) -> None:
    """Also on the head row, period and all, that upstream's delete of an earlier thread
    leaves behind."""
    await put_threads(ours, "src", *(["dst"] if row_left else []))
    await aset_expiry(ours, ["src", "dst"], HOUR)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("dst")

    await make(ours)

    assert await _periods(db) == {"src": HOUR, "dst": None}


async def test_a_thread_deleted_and_created_again_starts_without_a_period(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_threads(ours, "t")
    await aset_expiry(ours, ["t"], HOUR)

    await ours.adelete_thread("t")
    await put_threads(ours, "t")

    assert await _periods(db) == {"t": None}


async def test_rehydrate_leaves_the_period(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    await aset_expiry(ours, ["t"], timedelta.max)

    await rehydrate(db)

    assert await _periods(db) == {"t": timedelta.max}


# ── beside a run, a delete and another saver ────────────────────────────────────────────


async def test_a_run_goes_on_with_the_token_it_read_before_the_period_was_set(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_threads(ours, "t")
    run = await read_config(ours, "t")

    await aset_expiry(ours, ["t"], DAY)
    await ours.aput_writes(run, [("m", "v")], "task")
    await put_checkpoint(ours, run, "02")
    await aset_expiry(ours, ["t"], HOUR)
    await put_checkpoint(ours, continuing_config(run, "02"), "03")

    assert await root_ids(db, "t") == ["01", "02", "03"]
    assert await _periods(db) == {"t": HOUR}


@pytest.mark.parametrize("level", ["read committed", "repeatable read"])
async def test_a_put_that_waited_for_the_period_to_be_set_is_stored(
    db: str, level: str
) -> None:
    """The longest wait there is: the period is set in a transaction of the caller's."""
    await set_default_isolation(db, level)
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver,
        await AsyncConnection.connect(db, autocommit=True) as conn,
        saver.on_connection(conn) as lent,
    ):
        await put_threads(saver, "t")
        run = await read_config(saver, "t")
        async with conn.transaction():
            await aset_expiry(lent, ["t"], DAY)
            put = asyncio.create_task(put_checkpoint(saver, run, "02"))
            await wait_for_lock(db, marker="opc_head_seq")
        await put

    assert await root_ids(db, "t") == ["01", "02"]
    assert await _periods(db) == {"t": DAY}


@pytest.mark.parametrize("level", ["read committed", "repeatable read"])
async def test_a_period_set_behind_an_uncommitted_put_keeps_the_puts_head(
    db: str, level: str
) -> None:
    await set_default_isolation(db, level)
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver,
        await AsyncConnection.connect(db, autocommit=True) as conn,
    ):
        await put_threads(saver, "t")
        async with conn.transaction():
            await conn.execute("UPDATE opc_thread_head SET head_id = '02', seq = 1000")
            setting = asyncio.create_task(aset_expiry(saver, ["t"], DAY))
            await wait_for_lock(db, marker="idle_for")

        assert await setting == ["t"]

    assert await head_row(db, "t") == ("02", 1000)
    assert await _periods(db) == {"t": DAY}


async def test_a_thread_deleted_while_the_call_waits_is_not_reached(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_threads(ours, "t")
    async with (
        await AsyncConnection.connect(db, autocommit=True) as conn,
        ours.on_connection(conn) as lent,
    ):
        async with conn.transaction():
            await lent.adelete_thread("t")
            setting = asyncio.create_task(aset_expiry(ours, ["t"], DAY))
            await wait_for_lock(db, marker="idle_for")

        assert await setting == []


async def test_a_call_that_waits_for_one_thread_holds_up_no_put_to_another(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_threads(ours, "first", "held")
    async with (
        await AsyncConnection.connect(db, autocommit=True) as conn,
        asyncio.timeout(30),  # a hang guard, not a latency claim
    ):
        async with conn.transaction():
            await conn.execute(
                "SELECT FROM opc_thread_head WHERE thread_id = 'held' FOR UPDATE"
            )
            setting = asyncio.create_task(aset_expiry(ours, ["first", "held"], DAY))
            await wait_for_lock(db, marker="idle_for")
            await put_checkpoint(ours, config("first", "01"), "02")

        assert await setting == ["first", "held"]


async def test_the_sync_saver_sets_a_period_and_sweeps_by_it(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _idle_threads(ours, db, "kept", "t")

    def scenario() -> Any:
        with OpenPostgresCheckpointer.from_conn_string(db) as sync:
            reached = set_expiry(sync, ["kept", "missing"], timedelta.max)
            return reached, sync.sweep_expired(HOUR).thread_ids

    assert await asyncio.to_thread(scenario) == (["kept"], ("t",))
