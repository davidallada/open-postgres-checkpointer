# pyright: reportPrivateUsage=false
"""Expiry and the sweeper (docs/design/fence-and-expiry.md §7): a thread deleted and
re-created is never swept, and a put or writes racing the sweep or delete of their thread
go with it.

The saver-level cases mirror the design's experiment E2 (E2.7-E2.10). A race is made
deterministic, not timed: a barrier or a paused cursor holds a statement.
"""

from __future__ import annotations

import asyncio
import random
import sys
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Any, LiteralString, TypedDict

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import RESUME
from langgraph.graph import START, StateGraph
from psycopg import (
    AsyncConnection,
    AsyncCursor,
    IntegrityError,
    IsolationLevel,
    OperationalError,
    sql,
)
from psycopg.conninfo import make_conninfo
from psycopg.errors import LockNotAvailable, QueryCanceled
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
    SweepReport,
    ThreadConflictError,
    _sql,
    aio,
)
from open_postgres_checkpointer.ext import (
    aarchive_expired,
    aexport_thread_stream,
    aimport_thread_stream,
    aseed_thread_heads,
    asweep_thin,
)

from ._lifecycle import (
    _BARRIER_KEY,
    META,
    TABLES,
    Barrier,
    all_read_back,
    backdate,
    barrier,
    big_graph,
    cancel_a_delete_once,
    clocks_moved,
    config,
    continuing_config,
    counts,
    execute,
    fail_checkpoint_deletes,
    fetch,
    grow,
    head_row,
    id_versioned_checkpoint,
    install_barrier,
    is_statement,
    messages,
    newest_root_id,
    paused_before,
    put_checkpoint,
    read_config,
    root_ids,
    run_turns,
    set_default_isolation,
    tagged,
    user_message,
    wait_for_lock,
)
from .conftest import _Chat, _chat_graph, _subgraph_graph, saver_with_cursor

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Callable,
        Coroutine,
    )

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointMetadata
    from psycopg.abc import Query

pytestmark = pytest.mark.integration


# ── expiry and the sweeper (E2.7-E2.10) ─────────────────────────────────────────────────


async def _delete_ours(saver: AsyncOpenPostgresCheckpointer, _db: str) -> None:
    await saver.adelete_thread("t")


async def _delete_upstream(
    _saver: AsyncOpenPostgresCheckpointer, db: str, thread: str = "t"
) -> None:
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread(thread)  # leaves our head row


@pytest.mark.parametrize(
    "delete", [_delete_ours, _delete_upstream], ids=["ours", "upstream"]
)
async def test_e2_7_a_thread_deleted_and_re_created_after_the_sweep_picked_it_is_not_swept(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    delete: Callable[[AsyncOpenPostgresCheckpointer, str], Awaitable[None]],
) -> None:
    app = _chat_graph(_Chat).compile(checkpointer=ours)
    await app.ainvoke(user_message("old"), config("t"))
    async with paused_before(db, _sql.SWEEP_LOCK_SQL) as (sweeper, arrived, go):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()  # the candidate is picked
        await delete(ours, db)
        await app.ainvoke(user_message("new"), config("t"))
        go.set()
        report = await sweep

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert len(await root_ids(db, "t")) > 0


async def test_e2_7_a_thread_re_created_at_generation_0_after_the_sweep_picked_it_is_not_swept(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    # Writes to a thread with no head row give it generation 0, the generation an adopted
    # thread's backfilled row has too, so the generation alone cannot tell the re-created
    # thread from the candidate (#118). "t" is re-created while the sweep works on "a",
    # before the transaction that locks "t" starts.
    for thread in ("a", "t"):
        await ours.aput_writes(config(thread, "01"), [("m", "old")], "task")
    await backdate(db, "a")  # swept first
    async with paused_before(db, _sql.SWEEP_LOCK_SQL) as (sweeper, arrived, go):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()  # both candidates are picked; "a" is next
        await ours.adelete_thread("t")
        await ours.aput_writes(config("t", "01"), [("m", "new")], "task")
        assert await head_row(db, "t") == (None, 0)
        go.set()
        report = await sweep

    assert report == SweepReport(swept=1, skipped=1, failed=0, more=False)
    assert (await counts(db, "t"))["checkpoint_writes"] == 1


async def test_e2_8_a_thread_whose_head_row_a_put_holds_is_skipped_without_waiting(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_checkpoint(ours, config("t"), "01")
    read = await read_config(ours, "t")
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(put_checkpoint(ours, read, "02"))
        await held.reached()  # the put holds the head row, uncommitted
        # a hang guard, not a latency claim: a sweep that waited would wait on the barrier
        async with asyncio.timeout(30):
            report = await ours.asweep_expired(timedelta(0))
        await held.release()
        await put

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await root_ids(db, "t") == ["01", "02"]


async def test_e2_9_a_thread_upstream_wrote_a_newer_root_checkpoint_to_is_not_swept(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_checkpoint(ours, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), id_versioned_checkpoint("02"), META, {})

    report = await ours.asweep_expired(timedelta(0))

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await root_ids(db, "t") == ["01", "02"]


async def _upstream_writes_after(
    ours: AsyncOpenPostgresCheckpointer, db: str, head: str | None, touched_at: str
) -> None:
    """Thread ``t``: our head row as given, then upstream's ``02`` and run A's ``03``."""
    await put_checkpoint(ours, config("t"), "01")
    run_a: CheckpointMetadata = {**META, "run_id": "A"}
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), id_versioned_checkpoint("02"), META, {})
        await upstream.aput(config("t", "02"), id_versioned_checkpoint("03"), run_a, {})
    await execute(
        db,
        "UPDATE opc_thread_head SET head_id = %s, touched_at = %s",
        (head, touched_at),
    )


@pytest.mark.parametrize("head", ["01", None], ids=["older-head", "no-head-yet"])
async def test_e2_9_holds_after_a_delete_moved_the_head_to_what_upstream_wrote(
    ours: AsyncOpenPostgresCheckpointer, db: str, head: str | None
) -> None:
    """The head then names upstream's newest checkpoint, so none is newer than it."""
    await _upstream_writes_after(ours, db, head, "2020-01-01")
    await ours.adelete_for_runs(["A"])

    await ours.asweep_expired(timedelta(hours=1))

    assert await root_ids(db, "t") == ["01", "02"]


async def test_a_thread_pinned_at_infinity_stays_pinned_when_a_delete_moves_its_head(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_writes_after(ours, db, "01", "infinity")
    await ours.adelete_for_runs(["A"])

    await ours.asweep_expired(timedelta(0))

    assert await root_ids(db, "t") == ["01", "02"]


async def test_deleting_the_newest_run_of_an_idle_thread_does_not_put_off_its_sweep(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    first = await put_checkpoint(ours, config("t"), "01")
    run_a: CheckpointMetadata = {**META, "run_id": "A"}
    await ours.aput(first, id_versioned_checkpoint("02"), run_a, {})
    await backdate(db, "t")
    await ours.adelete_for_runs(["A"])

    await ours.asweep_expired(timedelta(hours=1))

    assert await root_ids(db, "t") == []


async def test_a_thread_upstream_still_writes_is_not_picked_again_by_the_next_sweep(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Upstream's write is activity: left idle-looking, the thread would be picked first on
    every pass, and max_threads of them would starve every other candidate."""
    await put_checkpoint(ours, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), id_versioned_checkpoint("02"), META, {})
    await backdate(db, "t")
    await ours.asweep_expired(timedelta(hours=1))

    report = await ours.asweep_expired(timedelta(hours=1))

    assert report == SweepReport(swept=0, skipped=0, failed=0, more=False)


async def _idle_pass(
    saver: AsyncOpenPostgresCheckpointer, db: str, thread: str
) -> SweepReport:
    """One sweep pass with ``thread`` idle past the threshold."""
    await backdate(db, thread)
    return await saver.asweep_expired(timedelta(hours=1))


async def test_a_thread_upstream_wrote_last_expires_one_idle_period_later(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A rolling deploy (ADR-0009): an upstream replica writes the thread last, then nothing
    writes it again. The first idle pass counts that write as activity, the next sweeps."""
    await put_checkpoint(ours, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), id_versioned_checkpoint("02"), META, {})

    assert await _idle_pass(ours, db, "t") == SweepReport(0, 1, 0, False)
    assert await _idle_pass(ours, db, "t") == SweepReport(1, 0, 0, False)
    assert await root_ids(db, "t") == []


@pytest.mark.parametrize(
    "ids", [["02", "01"], ["03", "02", "01"]], ids=["two-first-runs", "reversed-import"]
)
async def test_a_thread_whose_tokenless_puts_left_its_head_behind_still_expires(
    ours: AsyncOpenPostgresCheckpointer, db: str, ids: list[str]
) -> None:
    """Puts without a token committing out of id order (two first runs on a new thread, or
    an import copying ``alist()``, newest first) leave the head below the newest root
    checkpoint, which the sweep cannot tell from an upstream write."""
    for checkpoint_id in ids:
        await put_checkpoint(ours, config("t"), checkpoint_id)
    assert (await head_row(db, "t") or (None,))[0] == "01"

    assert await _idle_pass(ours, db, "t") == SweepReport(0, 1, 0, False)
    assert await _idle_pass(ours, db, "t") == SweepReport(1, 0, 0, False)
    assert await root_ids(db, "t") == []


async def test_a_thread_whose_fenced_put_came_from_a_lagging_clock_still_expires(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A run on a host whose clock is behind writes an id older than the one it read; the
    fence admits it (its parent is the head). The refresh moves the head to the newest root
    checkpoint and keeps the generation, so a token read before it still matches."""
    await put_checkpoint(ours, config("t"), "05")
    read = await read_config(ours, "t")
    await put_checkpoint(ours, continuing_config(read, "05"), "03")
    head = await head_row(db, "t")
    assert head is not None
    assert head[0] == "03"

    assert await _idle_pass(ours, db, "t") == SweepReport(0, 1, 0, False)
    assert await head_row(db, "t") == ("05", head[1])
    assert await _idle_pass(ours, db, "t") == SweepReport(1, 0, 0, False)
    assert await root_ids(db, "t") == []


async def test_e2_10_only_a_thread_idle_past_the_threshold_is_swept_then_its_run_is_refused(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_checkpoint(ours, config("t"), "01")
    running = await read_config(ours, "t")

    assert await ours.asweep_expired(timedelta(hours=1)) == SweepReport(0, 0, 0, False)
    assert await ours.asweep_expired(timedelta(0)) == SweepReport(1, 0, 0, False)
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(ours, running, "02")
    assert await root_ids(db, "t") == []
    assert await head_row(db, "t") is None


@pytest.mark.parametrize(
    ("forward", "idle", "swept"), [(True, "23:30", 0), (False, "24:30", 1)]
)
async def test_a_day_is_24_hours_across_a_clock_change(
    ours: AsyncOpenPostgresCheckpointer, db: str, forward: bool, idle: str, swept: int
) -> None:
    await put_checkpoint(ours, config("t"), "01")
    await execute(
        db, "UPDATE opc_thread_head SET touched_at = now() - %s::interval", (idle,)
    )
    uri = clocks_moved(db, forward=forward)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        report = await saver.asweep_expired(timedelta(days=1))

    assert report == SweepReport(swept=swept, skipped=0, failed=0, more=False)


@pytest.mark.parametrize("row_left", [False, True], ids=["new-row", "row-left"])
async def test_an_imported_thread_is_idle_from_the_end_of_its_import(
    ours: AsyncOpenPostgresCheckpointer, db: str, row_left: bool
) -> None:
    """The import is one transaction, open while its bundle arrives, and ``now()`` is that
    transaction's start: after a slow import the next sweep would delete the new thread.
    Upstream's delete of an earlier thread leaves a head row, which the import updates."""
    if row_left:
        await put_checkpoint(ours, config("dst"), "01")
        await _delete_upstream(ours, db, "dst")
    random_bytes = random.Random(0).randbytes
    last = config("src")
    for step in range(25):  # past the 8 MiB an import reads before its first insert
        last = await put_checkpoint(
            ours, last, f"{step:02}", [random_bytes(200_000).hex()]
        )
    bundle = b"".join([part async for part in aexport_thread_stream(ours, "src")])

    last_bytes_at: list[tuple[Any, ...]] = []

    async def arriving() -> AsyncGenerator[bytes]:
        yield bundle[:-20]
        last_bytes_at.extend(await fetch(db, "SELECT clock_timestamp()"))
        yield bundle[-20:]

    await aimport_thread_stream(ours, arriving(), target_thread_id="dst")

    touched_at = await fetch(
        db, "SELECT touched_at FROM opc_thread_head WHERE thread_id = 'dst'"
    )
    assert touched_at > last_bytes_at


async def test_a_period_longer_than_the_calendar_expires_nothing(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """``timedelta.max`` is how a tenant that never expires is written."""
    await put_checkpoint(ours, config("t"), "01")

    report = await ours.asweep_expired(timedelta.max)

    assert report == SweepReport(swept=0, skipped=0, failed=0, more=False)


async def test_a_thread_written_after_the_sweep_picked_it_is_not_swept(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A retried put refreshes the clock but keeps the generation: only the sweep's idle
    re-check, not its generation check, sees that write."""
    await put_checkpoint(ours, config("t"), "01")
    read = await read_config(ours, "t")
    await put_checkpoint(ours, read, "02")
    await backdate(db, "t")
    async with paused_before(db, _sql.SWEEP_LOCK_SQL) as (sweeper, arrived, go):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(hours=1)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        await put_checkpoint(ours, read, "02")
        go.set()
        report = await sweep

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await root_ids(db, "t") == ["01", "02"]


async def test_a_thread_of_writes_only_gets_a_head_row_that_writes_never_refresh(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await ours.aput_writes(config("w", "01"), [("m", "v")], "task-1")
    assert await head_row(db, "w") == (None, 0)
    await backdate(db, "w")
    await ours.aput_writes(config("w", "01"), [("m", "v")], "task-2")

    report = await ours.asweep_expired(timedelta(hours=1))

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await fetch(db, "SELECT 1 FROM checkpoint_writes") == []


async def test_a_runs_pending_writes_keep_its_thread_from_expiring(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A run's writes are activity, the first one and each later one, as its puts are."""
    await put_checkpoint(ours, config("t"), "01")
    read = await read_config(ours, "t")
    for task in ("first", "later"):
        await backdate(db, "t")
        await ours.aput_writes(read, [("m", "v")], task)

        report = await ours.asweep_expired(timedelta(hours=1))

        assert report == SweepReport(swept=0, skipped=0, failed=0, more=False), task


async def test_a_thread_whose_head_row_a_runs_writes_made_expires_after_one_idle_period(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Upstream wrote the thread, so it has no head row; a run that reads it and stops at
    its first writes gives it one, at the checkpoint it read. With no head there, the sweep
    would take that checkpoint for a newer one and leave the thread for another period."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("01"), META, {})
    await ours.aput_writes(await read_config(ours, "t"), [("m", "v")], "task")

    assert await _idle_pass(ours, db, "t") == SweepReport(1, 0, 0, False)
    assert await root_ids(db, "t") == []


async def test_a_run_goes_on_after_a_sweep_that_kept_its_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The sweep moves the head to the checkpoint upstream wrote. A run that read it and
    claimed the thread with a task's writes has missed nothing, so its put is admitted."""
    await put_checkpoint(ours, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("02"), META, {})
    run = await read_config(ours, "t")
    await ours.aput_writes(run, [("m", "v")], "task")
    assert await _idle_pass(ours, db, "t") == SweepReport(0, 1, 0, False)

    await put_checkpoint(ours, run, "03")

    assert await root_ids(db, "t") == ["01", "02", "03"]


async def test_a_checkpoint_upstream_put_after_unfenced_writes_made_the_head_row_counts(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Writes with no token give the thread a head row with no head. A root checkpoint
    there is then one this saver never saw, so the first idle pass leaves the thread."""
    await ours.aput_writes(config("t", "01"), [("m", "v")], "task")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("01"), META, {})
    await backdate(db, "t")

    preview = await ours.asweep_expired(timedelta(hours=1), dry_run=True)
    assert preview == SweepReport(0, 1, 0, False)
    assert await _idle_pass(ours, db, "t") == SweepReport(0, 1, 0, False)
    assert await root_ids(db, "t") == ["01"]


async def test_a_thread_written_only_in_full_copies_mode_has_a_head_row_and_expires(
    db: str,
) -> None:
    """A saver rolled out with full_copies_only=True writes only upstream's rows, but
    still gives the thread the head row a sweep finds it by."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as plain:
        app = big_graph(delta=False).compile(checkpointer=plain)
        await run_turns(app, "t", 3)  # enough for patches, were they on
        assert (await head_row(db, "t") or (None,))[0] == await newest_root_id(db, "t")
        assert (await counts(db, "t"))["opc_blob_patch"] == 0
        await backdate(db, "t")

        report = await plain.asweep_expired(timedelta(hours=1))

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await head_row(db, "t") is None


async def test_writes_racing_the_sweep_of_their_thread_still_expire(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The writes are inserted, uncommitted, when the sweep runs: they hold the head row,
    so the sweep skips the thread rather than deleting it under them, and the next sweep
    takes the thread and the writes."""
    await put_checkpoint(ours, config("t"), "01")
    await install_barrier(db, "checkpoint_writes", "t")
    async with barrier(db) as held:
        writes = asyncio.create_task(
            ours.aput_writes(config("t", "01"), [("m", "v")], "task-1")
        )
        await held.reached()
        # a hang guard, not a latency claim: a sweep that waited would wait on the barrier
        async with asyncio.timeout(30):
            first = await ours.asweep_expired(timedelta(0))
        await held.release()
        await writes

    assert first == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await ours.asweep_expired(timedelta(0)) == SweepReport(1, 0, 0, False)

    assert await fetch(db, "SELECT 1 FROM checkpoint_writes") == []


async def _writes(saver: AsyncOpenPostgresCheckpointer, thread: str) -> None:
    await saver.aput_writes(config(thread, "01"), [("m", "v")], "task-1")


async def _subgraph_put(saver: AsyncOpenPostgresCheckpointer, thread: str) -> None:
    await put_checkpoint(saver, config(thread, checkpoint_ns="child:1"), "02")


# The writers that hold the head row only FOR KEY SHARE and never update it.
_KEY_SHARE_WRITERS = pytest.mark.parametrize(
    "write", [_writes, _subgraph_put], ids=["writes", "subgraph-put"]
)


@asynccontextmanager
async def _sweeper_held_before_its_lock(
    db: str,
) -> AsyncGenerator[tuple[AsyncOpenPostgresCheckpointer, Barrier]]:
    """A saver whose sweep, in the statement that takes the head row's lock, waits on the
    barrier after that statement's snapshot and before the lock: a ``now()`` ahead of
    ``pg_catalog`` on its search path, which the idle filter calls as it scans the row.
    A statement that no longer calls it there never reaches the barrier, and the test's
    wait for it times out."""
    await execute(db, "CREATE SCHEMA sweep_hook")
    await execute(
        db,
        sql.SQL("""CREATE FUNCTION sweep_hook.now() RETURNS timestamptz AS $$
        BEGIN
            IF pg_catalog.strpos(pg_catalog.current_query(), 'SKIP LOCKED') > 0 THEN
                PERFORM pg_catalog.pg_advisory_xact_lock_shared({});
            END IF;
            RETURN pg_catalog.now();
        END $$ LANGUAGE plpgsql""").format(sql.Literal(_BARRIER_KEY)),
    )
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db,
        kwargs={
            "autocommit": True,
            "options": "-c search_path=sweep_hook,pg_catalog,public",
        },
        open=False,
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver, barrier(db) as held:
        yield saver, held


@_KEY_SHARE_WRITERS
async def test_a_write_committing_after_the_sweeps_snapshot_but_before_its_lock_is_swept_too(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    write: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """The write has committed before the sweep reaches the head row, so it leaves no lock
    to skip and no newer row version to re-check. A sweep that deleted in the snapshot it
    had before it locked would miss the write's rows and leave them with no head row,
    where no sweep finds them."""
    await put_checkpoint(ours, config("t"), "01")
    async with _sweeper_held_before_its_lock(db) as (sweeper, held):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        await held.reached()  # past its snapshot, the head row not yet locked
        await write(ours, "t")  # commits
        await held.release()
        report = await sweep

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await head_row(db, "t") is None


async def _archive(saver: AsyncOpenPostgresCheckpointer) -> None:
    async def write(_thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        async for _ in chunks:
            pass

    async def discard(_thread_id: str, /) -> None:
        pass

    await aarchive_expired(saver, timedelta(0), write, discard=discard)


async def _sweep(saver: AsyncOpenPostgresCheckpointer) -> None:
    await saver.asweep_expired(timedelta(0))


@pytest.mark.parametrize("expire", [_sweep, _archive], ids=["sweep", "archive"])
async def test_expiry_on_a_repeatable_read_database_leaves_no_rows_without_a_head_row(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    expire: Callable[[AsyncOpenPostgresCheckpointer], Coroutine[Any, Any, None]],
) -> None:
    """The delete needs a snapshot newer than its lock's, which only READ COMMITTED gives;
    a database may default to another level, and the delete must not inherit it."""
    await put_checkpoint(ours, config("t"), "01")
    await set_default_isolation(db, "repeatable read")
    async with _sweeper_held_before_its_lock(db) as (sweeper, held):
        expiring = asyncio.create_task(expire(sweeper))
        await held.reached()  # past its snapshot, the head row not yet locked
        await _writes(ours, "t")  # commits
        await held.release()
        await expiring

    left = await counts(db, "t")
    assert (await head_row(db, "t") is not None) or left == dict.fromkeys(TABLES, 0)


@_KEY_SHARE_WRITERS
async def test_a_write_arriving_while_the_sweep_holds_the_head_row_waits_then_still_expires(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    write: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """Between the sweep's lock and its delete, the write waits on the head row; once the
    sweep has deleted the thread it gives the thread a new head row, so the next sweep
    takes it. Neither can commit between the two statements, so the delete's snapshot
    holds every committed write or the write gets a row of its own."""
    await put_checkpoint(ours, config("t"), "01")
    async with paused_before(db, _sql.SWEEP_DELETE_SQL) as (sweeper, arrived, go):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()  # the head row is locked
        writing = asyncio.create_task(write(ours, "t"))
        # either writer's statement opens with the switch; the activity view truncates
        await wait_for_lock(db, marker="opc_patching_off")
        go.set()
        report = await sweep
        await writing

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await head_row(db, "t") == (None, 0)
    assert await ours.asweep_expired(timedelta(0)) == SweepReport(1, 0, 0, False)
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)


async def _delete_thread(saver: AsyncOpenPostgresCheckpointer, thread: str) -> None:
    await saver.adelete_thread(thread)


async def _prune_delete(saver: AsyncOpenPostgresCheckpointer, thread: str) -> None:
    await saver.aprune([thread], strategy="delete")


_DELETES = pytest.mark.parametrize(
    "delete", [_delete_thread, _prune_delete], ids=["delete_thread", "prune"]
)


@_DELETES
async def test_a_put_racing_the_delete_of_its_thread_is_deleted_too(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    delete: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """The put has moved the head and written its checkpoint, uncommitted, when the delete
    starts: the delete waits for it and must then delete what it wrote, or those rows are
    left with no head row, where no sweep finds them."""
    await put_checkpoint(ours, config("t"), "01")
    read = await read_config(ours, "t")
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(put_checkpoint(ours, read, "02", ["v"]))
        await held.reached()
        deleting = asyncio.create_task(delete(ours, "t"))
        await held.reached(2)  # the delete waits on the put's head row
        await held.release()
        await put
        await deleting

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await head_row(db, "t") is None


async def _read_upstreams_thread(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> RunnableConfig:
    """Thread ``t``, which only upstream's saver wrote, so it has no head row (ADR-0020), as
    a run of ours reads it."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(
            config("t"), id_versioned_checkpoint("01", ["v"]), META, {"m": "01"}
        )
    assert await head_row(db, "t") is None
    return await read_config(saver, "t")


@_DELETES
async def test_our_first_put_to_upstreams_thread_is_deleted_by_a_delete_racing_it(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    delete: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """The delete finds no head row to wait on while the put is uncommitted."""
    read = await _read_upstreams_thread(ours, db)
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(put_checkpoint(ours, read, "02", ["v"]))
        await held.reached()
        deleting = asyncio.create_task(delete(ours, "t"))
        await held.reached(2)  # the delete waits on the checkpoint the put goes on from
        await held.release()
        await put
        await deleting

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await head_row(db, "t") is None


async def test_our_first_put_to_upstreams_thread_is_refused_by_a_delete_under_way(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    read = await _read_upstreams_thread(ours, db)
    async with paused_before(db, _sql.DELETE_THREADS_SQL) as (deleter, arrived, go):
        deleting = asyncio.create_task(deleter.adelete_thread("t"))
        await arrived.wait()
        put = asyncio.create_task(put_checkpoint(ours, read, "02", ["v"]))
        await wait_for_lock(db, marker="opc_patching_off")  # the put
        go.set()
        await deleting

        with pytest.raises(ThreadConflictError):
            await put

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)


async def test_our_second_put_to_upstreams_thread_does_not_outlive_a_delete_the_first_held_up(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The first put gave the thread its head row after the delete had started. The delete
    must lock that row too, or the second put, uncommitted while it deletes, stays."""
    read = await _read_upstreams_thread(ours, db)
    await install_barrier(db, "checkpoints", "t")
    async with paused_before(db, _sql.DELETE_THREADS_SQL) as (deleter, arrived, go):
        async with barrier(db) as first:
            put = asyncio.create_task(put_checkpoint(ours, read, "02", ["v"]))
            await first.reached()
            deleting = asyncio.create_task(deleter.adelete_thread("t"))
            await first.reached(2)
            await first.release()
            await put
        await arrived.wait()
        async with barrier(db) as second:
            put = asyncio.create_task(
                put_checkpoint(ours, continuing_config(read, "02"), "03", ["v"])
            )
            await second.reached()  # waits for the delete, or stands at the barrier
            go.set()
            await asyncio.wait([deleting], timeout=1)
            await second.release()
            await asyncio.wait([put, deleting])

    assert isinstance(put.exception(), ThreadConflictError)
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)


_CHILD = config("t", "c1", checkpoint_ns="child:1")


async def _write_in_a_subgraph(
    saver: AsyncOpenPostgresCheckpointer, _: RunnableConfig
) -> None:
    await saver.aput_writes(_CHILD, [("m", "w")], "task")


async def _put_in_a_subgraph(
    saver: AsyncOpenPostgresCheckpointer, _: RunnableConfig
) -> None:
    await put_checkpoint(saver, _CHILD, "c2")


async def _seed(saver: AsyncOpenPostgresCheckpointer, _: RunnableConfig) -> None:
    await aseed_thread_heads(saver)


@pytest.mark.parametrize(
    "adds_the_row", [_write_in_a_subgraph, _put_in_a_subgraph, _seed]
)
async def test_our_first_put_is_refused_by_a_delete_that_missed_the_head_row_made_before_it(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    adds_the_row: Callable[
        [AsyncOpenPostgresCheckpointer, RunnableConfig], Coroutine[Any, Any, None]
    ],
) -> None:
    """The head row comes after the delete looked for one, so the put finds a row that the
    delete does not hold."""
    read = await _read_upstreams_thread(ours, db)
    await install_barrier(db, "checkpoint_blobs", "t", "DELETE")
    async with barrier(db) as held:
        deleting = asyncio.create_task(ours.adelete_thread("t"))
        await held.reached()  # in its last statement
        await adds_the_row(ours, read)
        put = asyncio.create_task(put_checkpoint(ours, read, "02", ["v"]))
        await held.reached(2)
        await held.release()
        await deleting

        with pytest.raises(ThreadConflictError):
            await put

    assert await root_ids(db, "t") == []


async def _no_head_row(_: AsyncOpenPostgresCheckpointer, __: RunnableConfig) -> None:
    pass


@pytest.mark.parametrize("adopt", [_no_head_row, _seed])
@pytest.mark.parametrize("channel", ["m", RESUME])
async def test_a_write_of_our_first_run_that_comes_during_a_delete_is_refused(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    channel: str,
    adopt: Callable[
        [AsyncOpenPostgresCheckpointer, RunnableConfig], Coroutine[Any, Any, None]
    ],
) -> None:
    """A resumed run writes before its first put. Were the write admitted, a second run could
    read the generation it gives the thread, and its put would not wait for the delete. A
    write that locked the checkpoint before the head row would deadlock with the delete."""
    read = await _read_upstreams_thread(ours, db)
    await adopt(ours, read)
    async with paused_before(db, _sql.DELETE_THREADS_SQL) as (deleter, arrived, go):
        deleting = asyncio.create_task(deleter.adelete_thread("t"))
        await arrived.wait()
        write = asyncio.create_task(ours.aput_writes(read, [(channel, "w")], "task"))
        await wait_for_lock(db, marker="checkpoint_writes")
        go.set()
        await deleting

        with pytest.raises(ThreadConflictError):
            await write

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)


@pytest.mark.parametrize("channel", ["m", RESUME])
async def test_a_write_of_our_first_run_racing_a_delete_is_deleted_too(
    ours: AsyncOpenPostgresCheckpointer, db: str, channel: str
) -> None:
    """The thread has no head row the delete could wait on."""
    read = await _read_upstreams_thread(ours, db)
    await install_barrier(db, "checkpoint_writes", "t")
    async with barrier(db) as held:
        write = asyncio.create_task(ours.aput_writes(read, [(channel, "w")], "task"))
        await held.reached()
        deleting = asyncio.create_task(ours.adelete_thread("t"))
        await held.reached(2)
        await held.release()
        await write
        await deleting

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)


async def test_a_subgraph_of_our_first_run_does_not_wait_for_the_root_checkpoint(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """It can carry the run's token. Under a generic plan, Postgres may evaluate the lock
    before the condition that only a root write takes it."""
    read = await _read_upstreams_thread(ours, db)
    child: RunnableConfig = {
        "configurable": {**read.get("configurable", {}), "checkpoint_ns": "child:1"}
    }
    generic = make_conninfo(db, options="-c plan_cache_mode=force_generic_plan")
    async with (
        await AsyncConnection.connect(db) as other,
        AsyncOpenPostgresCheckpointer.from_conn_string(generic) as saver,
    ):
        await other.execute(
            "SELECT 1 FROM checkpoints WHERE thread_id = 't' FOR UPDATE"
        )
        async with asyncio.timeout(5):
            await saver.aput_writes(child, [("m", "w")], "task")

    assert (await counts(db, "t"))["checkpoint_writes"] == 1


@pytest.mark.parametrize("adopt", [_no_head_row, _seed])
async def test_only_the_first_run_on_upstreams_thread_locks_the_checkpoints_it_goes_on_from(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    adopt: Callable[
        [AsyncOpenPostgresCheckpointer, RunnableConfig], Coroutine[Any, Any, None]
    ],
) -> None:
    """The lock is one more row written by a put."""
    read = await _read_upstreams_thread(ours, db)
    await adopt(ours, read)
    await put_checkpoint(ours, read, "02", ["v"])
    await put_checkpoint(ours, continuing_config(read, "02"), "03", ["v"])
    await put_checkpoint(ours, await read_config(ours, "t"), "04", ["v"])

    locked = "SELECT checkpoint_id FROM checkpoints WHERE xmax::text <> '0' ORDER BY 1"
    assert await fetch(db, locked) == [("01",), ("02",)]


@_DELETES
async def test_writes_racing_the_delete_of_their_thread_are_deleted_too(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    delete: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """As for a put: the writes hold the head row, uncommitted, when the delete starts."""
    await put_checkpoint(ours, config("t"), "01")
    await install_barrier(db, "checkpoint_writes", "t")
    async with barrier(db) as held:
        writes = asyncio.create_task(
            ours.aput_writes(config("t", "01"), [("m", "v")], "task-1")
        )
        await held.reached()
        deleting = asyncio.create_task(delete(ours, "t"))
        await held.reached(2)  # the delete waits on the head row the writes hold
        await held.release()
        await writes
        await deleting

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await head_row(db, "t") is None


async def test_writes_racing_a_delete_on_a_repeatable_read_database_are_deleted_too(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The delete must not read the snapshot its lock's statement took while the writes
    were uncommitted."""
    await put_checkpoint(ours, config("t"), "01")
    await install_barrier(db, "checkpoint_writes", "t")
    await set_default_isolation(db, "repeatable read")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as deleter,
        barrier(db) as held,
    ):
        writes = asyncio.create_task(_writes(ours, "t"))
        await held.reached()
        deleting = asyncio.create_task(deleter.adelete_thread("t"))
        await held.reached(2)  # the delete waits on the head row the writes hold
        await held.release()
        await writes
        await deleting

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)


async def test_a_delete_and_a_sweep_give_the_connection_its_isolation_level_back(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The pool can be the application's, whose own transactions rely on its level."""

    async def configure(conn: AsyncConnection[Any]) -> None:
        await conn.set_isolation_level(IsolationLevel.SERIALIZABLE)

    for thread in ("bad", "good", "t"):
        await put_checkpoint(ours, config(thread), "01")
    await fail_checkpoint_deletes(db, "bad", "40001")
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, min_size=1, kwargs={"autocommit": True}, configure=configure, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        await saver.adelete_thread("t")
        report = await saver.asweep_expired(timedelta(0))
        async with pool.connection() as conn:
            level = conn.isolation_level

    assert report == SweepReport(swept=1, skipped=0, failed=1, more=False)
    assert level == IsolationLevel.SERIALIZABLE


async def test_a_first_run_swept_under_is_refused_or_keeps_its_state(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """ADR-0023: a run its thread expired under is refused loudly, with no silent partial
    state. A thread's first run read nothing, so its puts carry no token."""

    class _Notes(TypedDict):
        first: list[str]
        second: list[str]

    async def write_first(_state: Any) -> dict[str, list[str]]:
        return {"first": ["kept"]}

    async def outlive_the_thread(_state: Any) -> dict[str, list[str]]:
        async with asyncio.timeout(30):  # skipped while the last task's writes commit
            while not (await ours.asweep_expired(timedelta(0))).swept:
                await asyncio.sleep(0.02)
        return {"second": ["kept"]}

    g: Any = StateGraph(_Notes)
    g.add_sequence([write_first, outlive_the_thread])
    g.add_edge(START, "write_first")
    app = g.compile(checkpointer=ours)

    run: Awaitable[Any] = app.ainvoke({"first": []}, config("t"), durability="sync")
    result: Any = (await asyncio.gather(run, return_exceptions=True))[0]

    stored = (await app.aget_state(config("t"))).values
    assert isinstance(result, ThreadConflictError) or stored == result


async def test_a_subgraph_put_after_its_thread_was_swept_still_expires(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Subgraph puts are not fenced (§2.4 item 4), so a run swept under goes on writing
    its subgraph's checkpoints; like its writes, they must leave a head row."""
    await put_checkpoint(ours, config("t"), "01")
    await ours.asweep_expired(timedelta(0))
    await put_checkpoint(ours, config("t", checkpoint_ns="child:1"), "02")

    await ours.asweep_expired(timedelta(0))

    assert await fetch(db, "SELECT 1 FROM checkpoints") == []


async def test_a_put_without_a_token_that_waited_on_the_sweep_still_expires(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The put waits on the row the sweep holds; once the sweep deletes the thread, the put
    finds no row to move, so it must create one rather than leave its checkpoint unswept."""
    await put_checkpoint(ours, config("t"), "01")
    async with await AsyncConnection.connect(db) as sweep:
        await sweep.execute(
            "SELECT 1 FROM opc_thread_head WHERE thread_id = 't' FOR UPDATE"
        )
        put = asyncio.create_task(put_checkpoint(ours, config("t", "01"), "02"))
        await wait_for_lock(db, marker="opc_head_seq")
        await sweep.execute("DELETE FROM opc_thread_head WHERE thread_id = 't'")
        await sweep.execute("DELETE FROM checkpoints WHERE thread_id = 't'")
        await sweep.commit()
        await put

    await ours.asweep_expired(timedelta(0))

    assert await root_ids(db, "t") == []


async def test_a_put_that_needs_the_checkpoint_the_sweep_deleted_is_refused(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The same wait, by a put that relies on a value stored with its parent. Its snapshot
    still shows the parent, so only the missing head row tells that the thread is gone."""
    await put_checkpoint(ours, config("t"), "01", ["v"])
    second = {**id_versioned_checkpoint("02"), "channel_versions": {"m": "01"}}
    async with await AsyncConnection.connect(db) as sweep:
        await sweep.execute(
            "SELECT 1 FROM opc_thread_head WHERE thread_id = 't' FOR UPDATE"
        )
        put = asyncio.create_task(ours.aput(config("t", "01"), second, META, {}))  # pyright: ignore[reportArgumentType]
        await wait_for_lock(db, marker="opc_head_seq")
        for table in ("opc_thread_head", *TABLES):
            await sweep.execute(
                sql.SQL("DELETE FROM {} WHERE thread_id = 't'").format(
                    sql.Identifier(table)
                )
            )
        await sweep.commit()
        with pytest.raises(ThreadConflictError, match="no longer exists"):
            await put

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await head_row(db, "t") is None


async def test_writes_that_waited_on_the_sweep_still_expire(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """As for a put: the sweep deleted the head row the writes waited on, so the writes
    must give the thread a new one rather than leave themselves unswept."""
    await put_checkpoint(ours, config("t"), "01")
    async with await AsyncConnection.connect(db) as sweep:
        await sweep.execute(
            "SELECT 1 FROM opc_thread_head WHERE thread_id = 't' FOR UPDATE"
        )
        writes = asyncio.create_task(
            ours.aput_writes(config("t", "01"), [("m", "v")], "task-1")
        )
        # `checkpoint_writes` is only in a write's statement
        await wait_for_lock(db, marker="checkpoint_writes")
        await sweep.execute("DELETE FROM opc_thread_head WHERE thread_id = 't'")
        await sweep.execute("DELETE FROM checkpoints WHERE thread_id = 't'")
        await sweep.commit()
        await writes

    await ours.asweep_expired(timedelta(0))

    assert await fetch(db, "SELECT 1 FROM checkpoint_writes") == []


async def test_a_sweep_takes_at_most_max_threads_and_says_more_are_waiting(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    for thread in ("t1", "t2", "t3"):
        await put_checkpoint(ours, config(thread), "01")

    first = await ours.asweep_expired(timedelta(0), max_threads=2)
    second = await ours.asweep_expired(timedelta(0), max_threads=2)

    assert first == SweepReport(swept=2, skipped=0, failed=0, more=True)
    assert second == SweepReport(swept=1, skipped=0, failed=0, more=False)


async def test_a_sweep_with_the_largest_max_threads_takes_every_thread(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    await put_checkpoint(ours, config("t"), "01")

    report = await ours.asweep_expired(timedelta(0), max_threads=sys.maxsize)

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)


@pytest.mark.parametrize("n", [1, 2])
async def test_a_sweep_taking_exactly_max_threads_says_none_are_waiting(
    ours: AsyncOpenPostgresCheckpointer, n: int
) -> None:
    for i in range(n):
        await put_checkpoint(ours, config(f"t{i}"), "01")

    report = await ours.asweep_expired(timedelta(0), max_threads=n)

    assert report == SweepReport(swept=n, skipped=0, failed=0, more=False)


@pytest.mark.parametrize(("threads", "checkouts"), [(0, 1), (3, 2)])
async def test_a_sweep_nobody_waits_on_checks_out_one_connection_for_all_its_threads(
    ours: AsyncOpenPostgresCheckpointer, threads: int, checkouts: int
) -> None:
    """One checkout picks the candidates and one more serves every thread's
    transaction, however many threads there are; none when there are none (#53)."""
    for i in range(threads):
        await put_checkpoint(ours, config(f"t{i}"), "01")
    before = ours.pool.get_stats().get("requests_num", 0)

    report = await ours.asweep_expired(timedelta(0))

    assert report == SweepReport(swept=threads, skipped=0, failed=0, more=False)
    assert ours.pool.get_stats().get("requests_num", 0) - before == checkouts


async def test_a_sweep_hands_its_connection_to_a_waiting_client_between_threads(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """On a saturated pool a queued read waits for one thread's delete, never for the
    rest of the sweep: the fairness PR #64's version of #53 lost."""
    for i in range(3):
        await put_checkpoint(ours, config(f"t{i}"), "01")
    sent: list[str] = []
    arrived, go = asyncio.Event(), asyncio.Event()

    class HeldAtItsFirstLock(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            if query is _sql.SWEEP_LOCK_SQL:
                sent.append("sweep")
                arrived.set()
                await go.wait()
            elif is_statement(query, _sql.GET_LATEST_SQL):
                sent.append("read")
            return await super().execute(query, *args, **kwargs)

    async with (
        saver_with_cursor(db, HeldAtItsFirstLock, pool_size=1) as saver,
        asyncio.timeout(30),
        asyncio.TaskGroup() as tasks,
    ):
        sweep = tasks.create_task(saver.asweep_expired(timedelta(0)))
        await arrived.wait()
        tasks.create_task(saver.aget_tuple(config("other")))
        while not saver.pool.get_stats()["requests_waiting"]:
            await asyncio.sleep(0.01)
        go.set()

    assert sweep.result() == SweepReport(swept=3, skipped=0, failed=0, more=False)
    assert sent == ["sweep", "read", "sweep", "sweep"]


async def test_a_sweep_that_gets_no_connection_back_still_names_what_it_deleted(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The client it gave its connection to keeps it past the pool's timeout. ``t0`` is
    gone by then, and no later call can name it, so what the application keeps beside the
    thread would never be deleted."""
    for i in range(3):
        await put_checkpoint(ours, config(f"t{i}"), "01")
    async with (
        paused_before(db, _sql.SWEEP_DELETE_SQL, pool_size=1) as (saver, arrived, go),
        asyncio.timeout(30),
    ):

        async def keep_the_connection() -> None:
            async with saver.pool.connection(timeout=30):
                await asyncio.wait([sweep])

        sweep = asyncio.create_task(saver.asweep_expired(timedelta(0)))
        await arrived.wait()
        # not earlier: the sweep's first connection can take longer
        saver.pool.timeout = 0.2
        client = asyncio.create_task(keep_the_connection())
        while not saver.pool.get_stats()["requests_waiting"]:
            await asyncio.sleep(0.01)
        go.set()
        await client
        report = await sweep
        rest = await saver.asweep_expired(timedelta(0))

    assert (report.thread_ids, report.more) == (("t0",), True)
    assert (rest.thread_ids, rest.more) == (("t1", "t2"), False)


@pytest.mark.parametrize("nth", [1, 2])
async def test_a_sweep_that_loses_its_connection_names_what_it_deleted_or_raises(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    nth: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Killed before the ``nth`` thread's delete. With nothing deleted there is nothing to
    name, and the error must not look like a pass that found no work."""
    for i in range(3):
        await put_checkpoint(ours, config(f"t{i}"), "01")
    async with _paused_at(db, _sql.SWEEP_DELETE_SQL, nth) as (saver, arrived, go):
        sweep = asyncio.create_task(saver.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        await execute(
            db,
            """SELECT pg_terminate_backend(pid) FROM pg_stat_activity
               WHERE datname = current_database() AND state = 'idle in transaction'""",
        )
        go.set()
        if nth == 1:
            with pytest.raises(OperationalError):
                await sweep
        else:
            report = await sweep
            assert report == SweepReport(swept=1, skipped=0, failed=0, more=True)
            assert report.thread_ids == ("t0",)
            (record,) = [r for r in caplog.records if r.name == aio.__name__]
            assert record.exc_info is not None
            assert isinstance(record.exc_info[1], OperationalError)
        rest = await saver.asweep_expired(timedelta(0))

    assert rest.thread_ids == ("t0", "t1", "t2")[nth - 1 :]


async def test_a_thread_someone_pinned_at_infinity_is_never_idle(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("pinned", "t"):
        await grow(ours, thread, 2)
    await execute(
        db,
        "UPDATE opc_thread_head SET touched_at = 'infinity' WHERE thread_id = 'pinned'",
    )

    thinned = await asweep_thin(ours, timedelta(0), keep_last=1)
    swept = await ours.asweep_expired(timedelta(0))

    assert (thinned.thread_ids, swept.thread_ids) == (("t",), ("t",))
    assert await all_read_back(ours, "pinned") == 2


async def test_a_saver_closed_during_a_sweep_stops_it_before_the_next_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Holding the connection does not outlive the saver: the sweep still checks that it
    is open before each thread, as its checkout per thread did."""
    for i in range(3):
        await put_checkpoint(ours, config(f"t{i}"), "01")
    async with paused_before(db, _sql.SWEEP_LOCK_SQL) as (saver, arrived, go):
        sweep = asyncio.create_task(saver.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):
            await arrived.wait()
            await saver.aclose()
            go.set()
            with pytest.raises(CheckpointerError, match="closed"):
                await sweep

    left = await fetch(db, "SELECT count(*) FROM opc_thread_head")
    assert left == [(2,)]


@pytest.mark.parametrize(
    "builder",
    [_subgraph_graph(), big_graph()],
    ids=["subgraph", "delta"],
)
async def test_a_sweep_deletes_every_namespace_and_side_row_of_a_graph_thread(
    db: str, builder: Any
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as ours:
        app = builder.compile(checkpointer=ours)
        for turn in range(4):
            await app.ainvoke(user_message(f"turn-{turn} " + "x" * 2000), config("t"))
        head = await ours.aget_tuple(config("t"))
        assert head is not None
        await ours.aput_writes(head.config, [("m", messages(30))], "task-big")
        assert all(n > 0 for n in (await counts(db, "t")).values())
        assert await fetch(
            db,
            """SELECT 1 FROM checkpoint_writes
               WHERE thread_id = 't' AND type LIKE 'opc:%%' LIMIT 1""",
        )  # a pending write this saver compressed
        await backdate(db, "t")

        report = await ours.asweep_expired(timedelta(hours=1))

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await head_row(db, "t") is None


async def test_two_sweeps_at_once_sweep_each_thread_exactly_once(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Both pick all ten threads before either locks one: each thread is locked by one
    sweep, and the other skips it."""
    threads = [f"t{i}" for i in range(10)]
    for thread in threads:
        await put_checkpoint(ours, config(thread), "01")
    async with (
        paused_before(db, _sql.SWEEP_LOCK_SQL) as (first, first_arrived, first_go),
        paused_before(db, _sql.SWEEP_LOCK_SQL) as (second, second_arrived, second_go),
    ):
        sweeps = [
            asyncio.create_task(s.asweep_expired(timedelta(0), max_threads=20))
            for s in (first, second)
        ]
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await first_arrived.wait()
            await second_arrived.wait()
        first_go.set()
        second_go.set()
        reports = await asyncio.gather(*sweeps)

    assert sum(r.swept for r in reports) == 10
    assert [(r.swept + r.skipped, r.failed) for r in reports] == [(10, 0), (10, 0)]
    assert [await root_ids(db, t) for t in threads] == [[]] * 10
    assert await fetch(db, "SELECT 1 FROM opc_thread_head") == []


@asynccontextmanager
async def _paused_at(
    uri: str, statement: str, nth: int
) -> AsyncGenerator[tuple[AsyncOpenPostgresCheckpointer, asyncio.Event, asyncio.Event]]:
    """A saver that, about to send ``statement`` for the ``nth`` time, sets the first event
    and waits for the second."""
    arrived, go = asyncio.Event(), asyncio.Event()
    sent = 0

    class Pausing(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            nonlocal sent
            if query is statement:
                sent += 1
                if sent == nth:
                    arrived.set()
                    await go.wait()
            return await super().execute(query, *args, **kwargs)

    async with saver_with_cursor(uri, Pausing) as saver:
        yield saver, arrived, go


async def test_a_sweep_cancelled_at_its_second_thread_leaves_each_thread_whole_or_gone(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Cancelled with the second thread's head row locked, before its delete: the first
    thread is gone with its head row, the others are whole with theirs, and the lock is
    gone with the cancelled transaction."""
    for thread in ("t0", "t1", "t2"):
        await put_checkpoint(ours, config(thread), "01")
    async with _paused_at(db, _sql.SWEEP_DELETE_SQL, 2) as (sweeper, arrived, _go):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        sweep.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sweep

    left = {
        t: (await root_ids(db, t), await head_row(db, t)) for t in ("t0", "t1", "t2")
    }
    assert left["t0"] == ([], None)
    assert [(ids, head is not None) for ids, head in (left["t1"], left["t2"])] == [
        (["01"], True),
        (["01"], True),
    ]
    assert await ours.asweep_expired(timedelta(0)) == SweepReport(2, 0, 0, False)


@pytest.mark.parametrize(
    "sqlstate", ["23503", "40001"], ids=["foreign-key", "serialization"]
)
async def test_a_thread_whose_delete_fails_is_counted_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer, db: str, sqlstate: str
) -> None:
    await fail_checkpoint_deletes(db, "bad", sqlstate)
    await put_checkpoint(ours, config("bad"), "01")
    await put_checkpoint(ours, config("good"), "01")

    report = await ours.asweep_expired(timedelta(0))

    assert report == SweepReport(swept=1, skipped=0, failed=1, more=False)
    assert await root_ids(db, "bad") == ["01"]
    assert await root_ids(db, "good") == []


async def test_a_thread_whose_delete_deadlocks_is_counted_and_the_pass_goes_on(
    db: str,
) -> None:
    # the sweep checks for a deadlock late enough for the other side to have joined it,
    # and the other side never checks, so the sweep's delete is the one refused
    sweeper_uri = make_conninfo(db, options="-c deadlock_timeout=5s")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(sweeper_uri) as saver:
        await put_checkpoint(saver, config("bad"), "01")  # longest idle, swept first
        await put_checkpoint(saver, config("good"), "01")
        async with await AsyncConnection.connect(db) as other:
            await other.execute("SET deadlock_timeout = '10min'")
            await other.execute(
                "SELECT FROM checkpoints WHERE thread_id = 'bad' FOR UPDATE"
            )
            sweep = asyncio.create_task(saver.asweep_expired(timedelta(0)))
            # the sweep holds the head row and waits for the checkpoint row
            await wait_for_lock(db, marker="checkpoints")
            await other.execute(
                "SELECT FROM opc_thread_head WHERE thread_id = 'bad' FOR UPDATE"
            )
            await other.rollback()
            report = await sweep

    assert report == SweepReport(swept=1, skipped=0, failed=1, more=False)
    assert report.thread_ids == ("good",)
    assert await root_ids(db, "bad") == ["01"]
    assert await root_ids(db, "good") == []


#: Each table of upstream's, in the order its `delete_thread` empties them.
_LOCK_ORDER: list[LiteralString] = [
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
]


def _lock_rows(table: LiteralString, how: LiteralString = "") -> LiteralString:
    return f"SELECT FROM {table} WHERE thread_id = 't' FOR UPDATE {how}"


async def _delete_without_a_head_row(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await execute(db, "DELETE FROM opc_thread_head")
    await saver.adelete_thread("t")


_THREAD_DELETES: dict[
    str, Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]]
] = {
    "delete": _delete_ours,
    "delete-without-a-head-row": _delete_without_a_head_row,
    "sweep": lambda saver, _db: _sweep(saver),
    "archive": lambda saver, _db: _archive(saver),
    "prune": lambda saver, _db: saver.aprune(["t"]),
    "upstream-delete": _delete_upstream,
}


@pytest.mark.parametrize("held", _LOCK_ORDER)
@pytest.mark.parametrize("operation", _THREAD_DELETES)
async def test_whatever_deletes_a_threads_rows_locks_its_tables_in_one_order(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    operation: str,
    held: LiteralString,
) -> None:
    """A prune and upstream's delete do not wait for the head row, so with another order one
    of them and a delete or a sweep of the same thread each hold rows the other waits for."""
    await grow(ours, "t", 3)
    for step in ("c01", "c02", "c03"):
        await ours.aput_writes(config("t", step), [("m", step)], "task")

    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(_lock_rows(held))
        running = asyncio.create_task(_THREAD_DELETES[operation](ours, db))
        await wait_for_lock(db, marker="")  # Postgres shows a long statement cut short
        async with await AsyncConnection.connect(db) as probe:
            free = [
                table
                for table in _LOCK_ORDER
                if (await probe.execute(_lock_rows(table, "SKIP LOCKED"))).rowcount
                == (await counts(db, "t"))[table]
            ]
        await holder.rollback()
        await running

    assert free == _LOCK_ORDER[_LOCK_ORDER.index(held) + 1 :]


_HOLD_BAD = "SELECT FROM checkpoints WHERE thread_id = 'bad' FOR UPDATE"


@pytest.mark.parametrize("sync", [False, True], ids=["async", "sync"])
@pytest.mark.parametrize("setting", ["statement_timeout", "lock_timeout"])
async def test_a_thread_whose_delete_times_out_is_counted_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    setting: str,
    sync: bool,
) -> None:
    """It stays the longest idle, so a sweep that ended here would end here every time."""
    for thread in ("bad", "b", "c"):
        await put_checkpoint(ours, config(thread), "01")
    uri = make_conninfo(db, options=f"-c {setting}=1s")

    def sweep_sync() -> SweepReport:
        with OpenPostgresCheckpointer.from_conn_string(uri) as saver:
            return saver.sweep_expired(timedelta(0))

    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(_HOLD_BAD)
        if sync:
            report = await asyncio.to_thread(sweep_sync)
        else:
            async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
                report = await saver.asweep_expired(timedelta(0))

    assert report == SweepReport(swept=2, skipped=0, failed=1, more=False)
    assert report.thread_ids == ("b", "c")
    assert await root_ids(db, "bad") == ["01"]
    (record,) = [r for r in caplog.records if r.name == aio.__name__]
    assert "'bad'" in record.getMessage()


@pytest.mark.parametrize("sync", [False, True], ids=["async", "sync"])
async def test_the_documented_loop_over_threads_that_time_out_ends(
    ours: AsyncOpenPostgresCheckpointer, db: str, sync: bool
) -> None:
    """Callers wrote `while ....more: pass`. A call that only timed out picks the same threads
    the next time, so it raises instead of returning ``more``."""
    for thread in ("bad", "b"):
        await put_checkpoint(ours, config(thread), "01")
    uri = make_conninfo(db, options="-c lock_timeout=100ms")

    def loop_sync() -> None:
        with OpenPostgresCheckpointer.from_conn_string(uri) as saver:
            while saver.sweep_expired(timedelta(0), max_threads=1).more:
                pass

    async def loop() -> None:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
            while (await saver.asweep_expired(timedelta(0), max_threads=1)).more:
                pass

    # leaving the block releases the thread, so a loop that hangs ends once the test failed
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(_HOLD_BAD)
        looping = asyncio.to_thread(loop_sync) if sync else loop()
        with pytest.raises(LockNotAvailable):
            await asyncio.wait_for(looping, 15)  # a hang guard, not a latency claim


async def test_a_sweep_that_only_times_out_tries_every_thread_then_raises_the_first(
    ours: AsyncOpenPostgresCheckpointer, db: str, caplog: pytest.LogCaptureFixture
) -> None:
    for thread in ("bad", "bad2"):
        await put_checkpoint(ours, config(thread), "01")
    uri = make_conninfo(db, options="-c lock_timeout=100ms")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
        await AsyncConnection.connect(db) as holder,
    ):
        await holder.execute("SELECT FROM checkpoints FOR UPDATE")
        with pytest.raises(LockNotAvailable) as caught:
            await saver.asweep_expired(timedelta(0))

    first, second = [r for r in caplog.records if r.name == aio.__name__]
    assert "'bad'" in first.getMessage()
    assert "'bad2'" in second.getMessage()
    assert isinstance(first.args, tuple)
    assert first.args[1] is caught.value


@pytest.mark.parametrize("on_delete", ["NO ACTION", "RESTRICT"])
async def test_threads_a_table_of_the_application_refers_to_are_named_and_end_the_loop(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    on_delete: LiteralString,
) -> None:
    """No sweep can delete them, and they stay the longest idle: the loop callers write,
    `while ....more: pass`, picked them forever. Postgres 18 has an error of its own for
    ``RESTRICT``."""
    for thread in ("bad", "bad2", "c"):
        await put_checkpoint(ours, config(thread), "01")
    await execute(
        db,
        f"""CREATE TABLE app (t text, ns text, id text, FOREIGN KEY (t, ns, id)
                              REFERENCES checkpoints ON DELETE {on_delete})""",
    )
    await execute(db, "INSERT INTO app VALUES ('bad', '', '01'), ('bad2', '', '01')")

    async def loop() -> None:
        while (await ours.asweep_expired(timedelta(0), max_threads=2)).more:
            pass

    with pytest.raises(IntegrityError, match='on table "app"') as caught:
        await asyncio.wait_for(loop(), 15)  # a hang guard, not a latency claim

    first, second = [r for r in caplog.records if r.name == aio.__name__]
    assert "'bad'" in first.getMessage()
    assert "'bad2'" in second.getMessage()
    assert isinstance(first.args, tuple)
    assert first.args[1] is caught.value
    report = await ours.asweep_expired(timedelta(0), max_threads=3)
    assert report == SweepReport(swept=1, skipped=0, failed=2, more=False)
    assert report.thread_ids == ("c",)


async def test_passes_that_share_what_they_left_alone_go_on_past_a_timeout(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """How ``opc sweep`` runs: no pass picks a thread again, so none has to raise."""
    for thread in ("bad", "b", "c"):
        await put_checkpoint(ours, config(thread), "01")
    uri = make_conninfo(db, options="-c lock_timeout=100ms")
    left_alone: set[str] = set()
    reports: list[SweepReport] = []
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
        await AsyncConnection.connect(db) as holder,
    ):
        await holder.execute(_HOLD_BAD)
        while not reports or reports[-1].more:
            reports.append(
                await saver._sweep_expired(
                    timedelta(0),
                    max_threads=1,
                    dry_run=False,
                    filter=None,
                    left_alone=left_alone,
                )
            )

    assert [(r.thread_ids, r.failed) for r in reports] == [
        ((), 1),
        (("b",), 0),
        (("c",), 0),
    ]
    assert left_alone == {"bad"}


async def test_a_delete_that_is_cancelled_on_the_server_ends_the_sweep(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``pg_cancel_backend`` has the SQLSTATE of a statement timeout."""
    for thread in ("bad", "b"):
        await put_checkpoint(ours, config(thread), "01")
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(_HOLD_BAD)
        sweep = asyncio.create_task(ours.asweep_expired(timedelta(0)))
        await wait_for_lock(db, marker="checkpoints")
        cancelled = await fetch(
            db,
            """SELECT pg_cancel_backend(pid) FROM pg_stat_activity
               WHERE wait_event_type = 'Lock' AND datname = current_database()""",
        )
        assert cancelled == [(True,)]
        with pytest.raises(QueryCanceled, match="user request"):
            await sweep

    assert await root_ids(db, "bad") == await root_ids(db, "b") == ["01"]


@pytest.mark.parametrize("sync", [False, True], ids=["async", "sync"])
async def test_a_sweep_cancelled_after_a_delete_names_the_threads_that_are_gone(
    ours: AsyncOpenPostgresCheckpointer, db: str, sync: bool
) -> None:
    """Nothing else ever names them, so a call returns its report in place of the cancel. Only
    ``opc sweep`` gets the cancel, as it would go on with the next batch."""
    for thread in ("a", "b", "c"):
        await put_checkpoint(ours, config(thread), "01")
    await cancel_a_delete_once(db, "b")

    def sweep_sync() -> SweepReport:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            return saver.sweep_expired(timedelta(0))

    if sync:
        report = await asyncio.to_thread(sweep_sync)
    else:
        report = await ours.asweep_expired(timedelta(0))

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=True)
    assert report.thread_ids == ("a",)
    assert await root_ids(db, "b") == await root_ids(db, "c") == ["01"]


async def test_a_timeout_while_the_sweep_looks_for_idle_threads_is_raised(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await put_checkpoint(ours, config("t"), "01")
    uri = make_conninfo(db, options="-c lock_timeout=1s")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
        await AsyncConnection.connect(db) as holder,
    ):
        await holder.execute("LOCK TABLE opc_thread_head")
        with pytest.raises(LockNotAvailable):
            await saver.asweep_expired(timedelta(0))


async def test_dry_run_sweep_reports_eligible_and_skipped_without_mutating(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """dry_run=True reports the same swept/skipped/more breakdown without deleting rows
    or refreshing a skipped thread's head row."""
    for idx, thread in enumerate(("t1", "t2", "t3")):
        await put_checkpoint(ours, config(thread), "01")
        await execute(
            db,
            """UPDATE opc_thread_head
               SET touched_at = now() - make_interval(hours => %s)
               WHERE thread_id = %s""",
            (4 - idx, thread),
        )
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t2", "01"), id_versioned_checkpoint("02"), META, {})
    head_before = await head_row(db, "t2")

    bounded = await ours.asweep_expired(timedelta(0), max_threads=2, dry_run=True)
    assert bounded == SweepReport(swept=1, skipped=1, failed=0, more=True)

    full_preview = await ours.asweep_expired(timedelta(0), max_threads=10, dry_run=True)
    assert full_preview == SweepReport(swept=2, skipped=1, failed=0, more=False)
    # Nothing was deleted or refreshed.
    assert await root_ids(db, "t1") == ["01"]
    assert await root_ids(db, "t2") == ["01", "02"]
    assert await root_ids(db, "t3") == ["01"]
    assert await head_row(db, "t2") == head_before

    actual = await ours.asweep_expired(timedelta(0), max_threads=10)
    assert actual == full_preview
    assert await root_ids(db, "t1") == []
    assert await root_ids(db, "t2") == ["01", "02"]
    assert await root_ids(db, "t3") == []


async def test_a_dry_run_counts_a_thread_whose_newest_checkpoint_is_a_subgraphs(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A run stopped inside a subgraph leaves its newest checkpoint there. Only a newer root
    checkpoint makes a sweep skip the thread, so the preview must not skip it either."""
    await put_checkpoint(ours, config("t"), "01")
    await put_checkpoint(ours, config("t", checkpoint_ns="child:1"), "02")

    preview = await ours.asweep_expired(timedelta(0), dry_run=True)

    assert (preview.swept, preview.skipped) == (1, 0)
    assert await ours.asweep_expired(timedelta(0)) == preview


# ── which threads, and which were swept (ADR-0051) ──────────────────────────────────────


async def test_a_filtered_sweep_takes_only_threads_whose_latest_root_checkpoint_matches(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """One sweep per tenant, each with its own ``idle_for``: ``limit`` counts matching
    threads only, so another tenant's older threads cannot fill the call."""
    await put_checkpoint(ours, tagged("b1", tenant="b"), "01")
    await put_checkpoint(ours, tagged("was-a", tenant="a"), "01")
    await put_checkpoint(ours, tagged("was-a", tenant="b"), "02")
    await put_checkpoint(ours, tagged("a1", tenant="a", plan="free"), "01")
    await put_checkpoint(ours, tagged("a2", tenant="a"), "01")
    await ours.aput_writes(  # a head row, but no root checkpoint to match
        config("writes-only", "01"), [("m", "x")], "task"
    )

    tenant_a = {"tenant": "a"}
    preview = await ours.asweep_expired(timedelta(0), filter=tenant_a, dry_run=True)
    first = await ours.asweep_expired(timedelta(0), filter=tenant_a, max_threads=1)
    second = await ours.asweep_expired(timedelta(0), filter=tenant_a, max_threads=1)

    assert preview.thread_ids == ("a1", "a2")
    assert (first.thread_ids, first.more) == (("a1",), True)
    assert (second.thread_ids, second.more) == (("a2",), False)
    left = await fetch(db, "SELECT thread_id FROM opc_thread_head ORDER BY 1")
    assert left == [("b1",), ("was-a",), ("writes-only",)]


async def test_a_filtered_sweep_goes_by_the_newest_root_checkpoints_metadata_alone(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A chat that was free and is now paid stays, whatever its older checkpoints or a
    subgraph's newer one say. The other rows and the analysis make Postgres plan as on a
    used table, where an unordered read need not return the newest checkpoint first."""
    for checkpoint_id, plan in (("01", "free"), ("02", "free"), ("03", "paid")):
        await put_checkpoint(ours, tagged("t", plan=plan), checkpoint_id)
    subgraph = config("t", checkpoint_ns="child:1")
    await put_checkpoint(ours, {**subgraph, "metadata": {"plan": "free"}}, "04")
    await execute(
        db,
        """INSERT INTO checkpoints (thread_id, checkpoint_id, checkpoint, metadata)
           SELECT 'other' || g, '01', '{}', '{}' FROM generate_series(1, 5000) g""",
    )
    await execute(db, "VACUUM ANALYZE checkpoints")

    free = await ours.asweep_expired(timedelta(0), filter={"plan": "free"})
    paid = await ours.asweep_expired(timedelta(0), filter={"plan": "paid"})

    assert (free.thread_ids, paid.thread_ids) == ((), ("t",))


async def test_a_sweep_limited_by_max_threads_takes_the_longest_idle_threads_first(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Idle time runs against the order the threads were written in, so rows taken as the
    table holds them are the wrong ones."""
    for thread, days in (("newer", 2), ("older", 3), ("oldest", 30)):
        await put_checkpoint(ours, config(thread), "01")
        await execute(
            db,
            """UPDATE opc_thread_head SET touched_at = now() - make_interval(days => %s)
               WHERE thread_id = %s""",
            (days, thread),
        )

    first = await ours.asweep_expired(timedelta(days=1), max_threads=1)
    second = await ours.asweep_expired(timedelta(days=1), max_threads=1)

    assert (first.thread_ids, second.thread_ids) == (("oldest",), ("older",))


async def test_a_sweep_names_the_threads_it_deleted_and_not_the_ones_it_left(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Oldest first, so an application can delete what it keeps beside each thread; a
    skipped thread is not named, by the sweep or by its dry run."""
    for hours, thread in ((3, "old"), (2, "upstream-wrote"), (1, "newer")):
        await put_checkpoint(ours, config(thread), "01")
        await execute(
            db,
            """UPDATE opc_thread_head SET touched_at = now() - make_interval(hours => %s)
               WHERE thread_id = %s""",
            (hours, thread),
        )
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(
            config("upstream-wrote", "01"), id_versioned_checkpoint("02"), META, {}
        )

    preview = await ours.asweep_expired(timedelta(0), dry_run=True)
    report = await ours.asweep_expired(timedelta(0))

    assert preview.thread_ids == report.thread_ids == ("old", "newer")
    # the names do not take part in equality, so code comparing counts keeps working
    assert report == SweepReport(swept=2, skipped=1, failed=0, more=False)
