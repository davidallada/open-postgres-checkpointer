# pyright: reportPrivateUsage=false
"""The fence (docs/design/fence-and-expiry.md §7): two racing writers cannot both win.

The saver-level cases mirror the design's experiment E2 (E2.1-E2.6); the Pregel races run
real graphs. A race is made deterministic, not timed: either a barrier holds the first put
inside its statement, or :class:`~.conftest.Racing` holds each run's first fenced write
(a put or its pending writes) until both runs have read the thread.
"""

from __future__ import annotations

import asyncio
import operator
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langchain_core.messages import AIMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, Send
from psycopg import AsyncCursor

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    ThreadConflictError,
    _sql,
)
from open_postgres_checkpointer.aio import HEAD_TOKEN_KEY, _mint_head_token

from ._lifecycle import (
    META,
    TABLES,
    barrier,
    config,
    continuing_config,
    counts,
    execute,
    fetch,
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
    user_message,
    wait_for_lock,
)
from .conftest import (
    Racing,
    _Chat,
    _chat_graph,
    _DeltaChat,
    _interrupt_graph,
    saver_with_cursor,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from langchain_core.runnables import RunnableConfig
    from psycopg.abc import Query

pytestmark = pytest.mark.integration


async def _barrier_race(
    db: str, saver: AsyncOpenPostgresCheckpointer, read: RunnableConfig, thread: str
) -> None:
    """Two runs' first puts from one read: the first is held inside its statement (head
    row moved, not committed) until the second waits on it; the first must win."""
    await install_barrier(db, "checkpoints", thread)
    async with barrier(db) as held:
        first = asyncio.create_task(put_checkpoint(saver, read, "a1"))
        await held.reached()
        second = asyncio.create_task(put_checkpoint(saver, read, "b1"))
        await held.reached(2)  # the second waits on the first's head row
        await held.release()
        await first
        with pytest.raises(ThreadConflictError):
            await second


# ── the fence, saver level (E2.1-E2.6) ──────────────────────────────────────────────────


async def test_e2_1_two_first_puts_from_one_read_the_second_waits_then_is_refused(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    read = await read_config(racing, "t")

    await _barrier_race(db, racing, read, "t")

    assert await root_ids(db, "t") == ["01", "a1"]


async def test_e2_2_after_a_race_the_winner_goes_on_and_the_loser_is_refused(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    read = await read_config(racing, "t")
    await put_checkpoint(racing, read, "a1")
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, read, "b1")

    await put_checkpoint(racing, continuing_config(read, "a1"), "a2")
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, continuing_config(read, "b1"), "b2")

    assert await root_ids(db, "t") == ["01", "a1", "a2"]


async def test_e2_3_the_same_race_on_an_adopted_thread_with_no_head_row(
    racing: Racing, db: str
) -> None:
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("01"), META, {})
    assert await head_row(db, "t") is None
    read = await read_config(racing, "t")

    await _barrier_race(db, racing, read, "t")

    assert await root_ids(db, "t") == ["01", "a1"]
    assert (await head_row(db, "t") or (None,))[0] == "a1"


async def test_two_resumes_writing_at_once_to_a_thread_with_no_head_row_admit_one(
    racing: Racing, db: str
) -> None:
    """Both find no head row, so the second meets the row the first is still making and
    must be judged against it."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("01"), META, {})
    read_a = await read_config(racing, "t")
    read_b = await read_config(racing, "t")

    await install_barrier(db, "checkpoint_writes", "t")
    async with barrier(db) as held:
        first = asyncio.create_task(racing.aput_writes(read_a, [("m", "a")], "task"))
        await held.reached()
        second = asyncio.create_task(racing.aput_writes(read_b, [("m", "b")], "task"))
        await held.reached(2)  # the second waits on the first's head row
        await held.release()
        await first
        with pytest.raises(ThreadConflictError):
            await second

    got = await racing.aget_tuple(config("t"))
    assert got is not None
    assert got.pending_writes == [("task", "m", "a")]


async def test_e2_4_a_run_resuming_from_a_checkpoint_upstream_wrote_after_our_head_is_admitted(
    racing: Racing, db: str
) -> None:
    """A rolling deploy: upstream's saver wrote past our head, our run read that."""
    await put_checkpoint(racing, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), id_versioned_checkpoint("02"), META, {})
    read = await read_config(racing, "t")

    await put_checkpoint(racing, read, "03")

    assert await root_ids(db, "t") == ["01", "02", "03"]


async def test_e2_5_a_run_that_read_before_delete_thread_is_refused_before_and_after_re_creation(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    stale = await read_config(racing, "t")
    await racing.adelete_thread("t")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, stale, "a1")
    await put_checkpoint(racing, config("t"), "10")  # a new run re-creates the thread
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, stale, "a1")

    assert await root_ids(db, "t") == ["10"]


@pytest.mark.parametrize("copied", [False, True], ids=["no-copy", "copy-left"])
async def test_a_run_that_read_an_adopted_thread_is_refused_after_delete_thread(
    racing: Racing, db: str, copied: bool
) -> None:
    """Generation 0 cannot tell a deleted thread from one only upstream wrote; the read
    checkpoint being gone can. A fenced write is refused immediately, and even if an
    unfenced write re-creates a generation-0 row (U6), the put is still refused."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("01"), META, {})
    stale = await read_config(racing, "t")
    if copied:  # the copy holds the checkpoint id the run read
        await racing.acopy_thread("t", "backup")
    await racing.adelete_thread("t")
    with pytest.raises(ThreadConflictError):
        await racing.aput_writes(stale, [("m", "v")], "task-1")
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    await racing.aput_writes(config("t", "01"), [("m", "v")], "task-1")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, stale, "a1")

    assert await root_ids(db, "t") == []


async def test_a_run_that_read_before_upstreams_delete_thread_is_refused(
    racing: Racing, db: str
) -> None:
    """Upstream's ``adelete_thread`` leaves our head row naming the deleted checkpoint, so
    the run that read it must not get its next put admitted through ``head = parent``."""
    await put_checkpoint(racing, config("t"), "01")
    read = await read_config(racing, "t")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("t")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, continuing_config(read, "01"), "02")

    assert await root_ids(db, "t") == []


async def test_a_fork_from_a_checkpoint_upstreams_delete_thread_removed_is_refused(
    racing: Racing, db: str
) -> None:
    """The from-the-read arm alone: the head moved past the checkpoint the run read, so only
    an unchanged generation and ``P = A`` admit it, and ``A`` is gone."""
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")
    read = await read_config(racing, "t", "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("t")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, read, "03")

    assert await root_ids(db, "t") == []


async def test_a_run_whose_parent_delete_for_runs_removed_is_refused_at_its_next_put(
    racing: Racing, db: str
) -> None:
    """The head row stays when ``adelete_for_runs`` deletes the head, under a new
    generation: the run goes on only onto a checkpoint that still exists."""
    cp = id_versioned_checkpoint("01")
    await racing.aput(
        config("t"), cp, {**META, "run_id": "A"}, dict(cp["channel_versions"])
    )
    read = await read_config(racing, "t")
    await racing.adelete_for_runs(["A"])

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, continuing_config(read, "01"), "02")

    assert await root_ids(db, "t") == []


async def test_a_runs_pending_writes_are_refused_once_the_checkpoint_it_read_is_deleted(
    racing: Racing, db: str
) -> None:
    """Stored, its writes would have no checkpoint."""
    cp = id_versioned_checkpoint("01")
    await racing.aput(
        config("t"), cp, {**META, "run_id": "A"}, dict(cp["channel_versions"])
    )
    read = await read_config(racing, "t")
    await racing.adelete_for_runs(["A"])

    with pytest.raises(ThreadConflictError):
        await racing.aput_writes(read, [("m", "orphan")], "task")

    assert await fetch(db, "SELECT 1 FROM checkpoint_writes") == []


async def test_a_run_on_an_adopted_thread_deleted_mid_run_is_refused_at_its_next_put(
    racing: Racing, db: str
) -> None:
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("01"), META, {})
    read = await read_config(racing, "t")
    await put_checkpoint(racing, read, "a1")
    await racing.adelete_thread("t")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, continuing_config(read, "a1"), "a2")

    assert await root_ids(db, "t") == []


async def test_e2_6_a_put_with_no_token_from_a_non_head_parent_is_admitted(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")

    await put_checkpoint(racing, config("t", "01"), "03")

    assert await root_ids(db, "t") == ["01", "02", "03"]


async def test_two_first_puts_without_a_token_on_a_new_thread_are_both_admitted(
    racing: Racing, db: str
) -> None:
    """Their reads found nothing, so neither carries a token (spec §2.4 item 1): the
    second's head row insert meets the first's and, having no token, is admitted."""
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        first = asyncio.create_task(put_checkpoint(racing, config("t"), "a1"))
        await held.reached()
        second = asyncio.create_task(put_checkpoint(racing, config("t"), "b1"))
        await held.reached(2)  # the second waits on the first's head row insert
        await held.release()
        await first
        await second

    assert await root_ids(db, "t") == ["a1", "b1"]


async def test_a_retried_put_that_already_committed_is_admitted_and_leaves_the_head(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    read = await read_config(racing, "t")
    await put_checkpoint(racing, read, "02")
    head = await head_row(db, "t")

    await put_checkpoint(racing, read, "02")  # its reply was lost, say

    assert await head_row(db, "t") == head
    assert await root_ids(db, "t") == ["01", "02"]


async def test_a_retry_overlapping_its_first_attempt_on_a_thread_with_no_head_row_is_admitted(
    racing: Racing, db: str
) -> None:
    """The retry's snapshot predates the first attempt's head row, so it meets that row
    only as its insert's conflict; it is admitted there and keeps the first's generation."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), id_versioned_checkpoint("01"), META, {})
    read = await read_config(racing, "t")
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        first = asyncio.create_task(put_checkpoint(racing, read, "a1"))
        await held.reached()
        retry = asyncio.create_task(put_checkpoint(racing, read, "a1"))
        await held.reached(2)  # the retry waits on the first's head row
        await held.release()
        await first
        await retry

    (drawn,) = (await fetch(db, "SELECT last_value FROM opc_head_seq"))[0]
    assert await head_row(db, "t") == (
        "a1",
        drawn - 1,
    )  # the retry drew `drawn`, unused
    assert await root_ids(db, "t") == ["01", "a1"]


async def test_a_time_travel_put_from_the_checkpoint_read_is_admitted(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")
    read = await read_config(racing, "t", "01")

    await put_checkpoint(racing, read, "03")

    assert await root_ids(db, "t") == ["01", "02", "03"]


async def test_a_put_from_neither_the_head_nor_the_checkpoint_read_is_refused(
    racing: Racing, db: str
) -> None:
    """The head has not moved since the read, but the read returned ``02``: only a read of
    ``01`` lets a run branch off it."""
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")
    await put_checkpoint(racing, config("t", "02"), "03")
    read = await read_config(racing, "t", "02")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, continuing_config(read, "01"), "04")

    assert await root_ids(db, "t") == ["01", "02", "03"]


async def test_a_token_for_another_thread_is_treated_as_absent(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")
    foreign: RunnableConfig = {
        "configurable": {
            "thread_id": "t",
            "checkpoint_ns": "",
            "checkpoint_id": "01",
            HEAD_TOKEN_KEY: _mint_head_token("other", 999, "zz"),
        }
    }

    await put_checkpoint(racing, foreign, "03")

    assert await root_ids(db, "t") == ["01", "02", "03"]


def _token_config(thread: str, seq: int, at: str) -> RunnableConfig:
    """A put's config from ``at`` carrying a token of generation ``seq``."""
    return {
        "configurable": {
            "thread_id": thread,
            "checkpoint_ns": "",
            "checkpoint_id": at,
            HEAD_TOKEN_KEY: _mint_head_token(thread, seq, at),
        }
    }


@pytest.mark.parametrize("seq", [2**63, -(2**63) - 1], ids=["above", "below"])
async def test_a_token_whose_generation_is_outside_bigint_is_treated_as_absent(
    racing: Racing, db: str, seq: int
) -> None:
    """The put casts the generation to bigint: one outside it must not reach the cast."""
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")

    await put_checkpoint(racing, _token_config("t", seq, "01"), "03")

    assert await root_ids(db, "t") == ["01", "02", "03"]


async def test_a_stale_token_at_the_bigint_maximum_is_still_checked(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, _token_config("t", 2**63 - 1, "01"), "03")

    assert await root_ids(db, "t") == ["01", "02"]


async def test_subgraph_namespace_puts_are_not_fenced_and_leave_the_head_row(
    racing: Racing, db: str
) -> None:
    """A subgraph's first put inherits the root read's config (and so its token)."""
    await put_checkpoint(racing, config("t"), "01")
    read = await read_config(racing, "t")
    await put_checkpoint(racing, read, "02")  # the token is stale from here on
    head = await head_row(db, "t")
    token = read.get("configurable", {})[HEAD_TOKEN_KEY]
    child: RunnableConfig = {
        "configurable": {
            "thread_id": "t",
            "checkpoint_ns": "sub:1",
            HEAD_TOKEN_KEY: token,
        }
    }

    await put_checkpoint(racing, child, "c1")
    await put_checkpoint(racing, config("t", checkpoint_ns="sub:1"), "c2")

    assert await head_row(db, "t") == head


async def test_a_refused_put_names_its_parent_and_the_head_and_points_to_sync_durability(
    racing: Racing,
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    read = await read_config(racing, "t")
    await put_checkpoint(racing, read, "02")

    with pytest.raises(ThreadConflictError) as refused:
        await put_checkpoint(racing, read, "03")

    message = str(refused.value)
    assert "'01'" in message
    assert "'02'" in message
    assert 'durability="sync"' in message


@pytest.mark.parametrize(
    "deleted_by", ["our saver", "upstream's saver", "ours, then a subgraph saves"]
)
async def test_a_config_kept_from_a_deleted_thread_is_refused_with_the_way_out(
    racing: Racing, db: str, deleted_by: str
) -> None:
    """Reading the thread again does not help: it finds nothing, and `get_state` then
    returns the config it was given, token and all. The head row does not tell: upstream's
    delete leaves it, and a subgraph's save that comes after a delete makes a new one."""
    await put_checkpoint(racing, config("t"), "01")
    kept = await read_config(racing, "t")
    if deleted_by == "upstream's saver":
        async with AsyncPostgresSaver.from_conn_string(db) as upstream:
            await upstream.adelete_thread("t")
    else:
        await racing.adelete_thread("t")
    if deleted_by == "ours, then a subgraph saves":
        await put_checkpoint(racing, config("t", checkpoint_ns="sub:1"), "c1")

    way_out = (
        "it was deleted.*Read it again with a config that holds only the thread_id"
    )
    with pytest.raises(ThreadConflictError, match=way_out):
        await put_checkpoint(racing, kept, "02")
    with pytest.raises(ThreadConflictError, match=way_out):
        await racing.aput_writes(kept, [("c", 1)], "task")

    await put_checkpoint(racing, config("t"), "02")
    assert await root_ids(db, "t") == ["02"]


async def test_a_fenced_put_while_patching_is_off_raises_after_the_full_copy_retry(
    racing: Racing, db: str
) -> None:
    """The switch's refusal retries with full copies; that retry meets the fence."""
    big = ["x" * 5000]
    await put_checkpoint(racing, config("t"), "01", big)
    read = await read_config(racing, "t")
    await put_checkpoint(racing, read, "02", big)
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, read, "03", big)

    assert racing._codec_state.patching_off
    assert await root_ids(db, "t") == ["01", "02"]


class _Died(Exception):
    """The process dies between the switch's refusal and the full-copy retry."""


async def test_a_put_the_patching_off_switch_refuses_leaves_the_head_where_it_was(
    racing: Racing, db: str
) -> None:
    """The retry would hide a head moved by the refused statement; a process dying in
    between would leave the head at a checkpoint never written, refusing every run."""
    big = ["x" * 5000]
    await put_checkpoint(racing, config("t"), "01", big)
    read = await read_config(racing, "t")
    head = await head_row(db, "t")
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    sent: list[Query] = []

    class DiesBeforeRetry(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            if is_statement(query, _sql.PUT_SQL):
                sent.append(query)
                if len(sent) == 2:
                    raise _Died
            return await super().execute(query, *args, **kwargs)

    async with saver_with_cursor(db, DiesBeforeRetry) as dying:
        with pytest.raises(_Died):
            await put_checkpoint(dying, read, "02", big)

    assert await head_row(db, "t") == head
    assert await root_ids(db, "t") == ["01"]


async def test_a_copy_gives_its_target_a_new_generation_at_the_sources_head(
    racing: Racing, db: str
) -> None:
    """Upstream's delete leaves the target's head row; the copy replaces it, so a run that
    read the target's old thread is refused even from a checkpoint id the copy brings."""
    await put_checkpoint(racing, config("dst"), "01")
    await put_checkpoint(racing, config("dst", "01"), "02")
    stale = await read_config(racing, "dst", "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("dst")
    await put_checkpoint(racing, config("src"), "01")
    await put_checkpoint(racing, config("src", "01"), "03")

    await racing.acopy_thread("src", "dst")

    assert (await head_row(db, "dst") or (None,))[0] == "03"
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, stale, "04")


async def test_a_run_that_read_before_its_thread_was_deleted_and_restored_is_refused(
    racing: Racing, db: str
) -> None:
    """ADR-0018: a deleted and re-copied thread gets its old head id back, and a token from
    before the delete must not match it, so the forward arm cannot go by the id alone."""
    await put_checkpoint(racing, config("t"), "01")
    stale = await read_config(racing, "t")
    await racing.acopy_thread("t", "backup")
    await racing.adelete_thread("t")
    await racing.acopy_thread("backup", "t")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, stale, "02")

    assert await root_ids(db, "t") == ["01"]


async def test_a_second_put_from_a_read_is_refused_after_the_runs_put_and_write(
    racing: Racing, db: str
) -> None:
    """The write must keep the claim's sign: a negative one says that the run has not put
    yet, and would admit a second branch from the checkpoint it read."""
    await put_checkpoint(racing, config("t"), "01")
    run = await read_config(racing, "t")
    await put_checkpoint(racing, run, "02")
    await racing.aput_writes(continuing_config(run, "02"), [("m", "v")], "task")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, run, "03")

    assert await root_ids(db, "t") == ["01", "02"]


async def test_a_config_from_alist_is_refused_once_its_thread_was_restored(
    racing: Racing, db: str
) -> None:
    """`alist`'s tokens have no read id: what the token names stands in for it."""
    await put_checkpoint(racing, config("t"), "01")
    [listed] = [t async for t in racing.alist(config("t"))]
    await racing.acopy_thread("t", "backup")
    await racing.adelete_thread("t")
    await racing.acopy_thread("backup", "t")

    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, listed.config, "02")

    assert await root_ids(db, "t") == ["01"]


async def test_puts_that_go_on_from_a_config_from_alist_are_admitted(
    racing: Racing, db: str
) -> None:
    await put_checkpoint(racing, config("t"), "01")
    [listed] = [t async for t in racing.alist(config("t"))]

    await put_checkpoint(racing, listed.config, "02")
    await put_checkpoint(racing, continuing_config(listed.config, "02"), "03")

    assert await root_ids(db, "t") == ["01", "02", "03"]


async def test_a_run_that_read_before_a_running_runs_later_writes_is_refused(
    racing: Racing,
) -> None:
    """Run A saves a checkpoint, run B reads it, then A stores a task's writes on it. B has
    not seen those, so its own writes for the same task must be refused: admitted, they are
    dropped (the task's row exists) and B goes on as if they were stored."""
    await put_checkpoint(racing, config("t"), "01")
    run_a = await read_config(racing, "t")
    await put_checkpoint(racing, run_a, "02")
    run_b = await read_config(racing, "t")
    await racing.aput_writes(continuing_config(run_a, "02"), [("m", "a")], "task-1")

    with pytest.raises(ThreadConflictError):
        await racing.aput_writes(run_b, [("m", "b")], "task-1")


async def test_every_write_of_a_run_keeps_its_claim_for_its_next_put(
    racing: Racing, db: str
) -> None:
    """Each write takes a new generation. The run's own next put must still be admitted: its
    first one, from a checkpoint that is not the head, and one that goes on from the head."""
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")
    run = await read_config(racing, "t", "01")

    for task in ("task-1", "task-2"):
        await racing.aput_writes(run, [("m", "v")], task)
    await put_checkpoint(racing, run, "03")
    for task in ("task-1", "task-2"):
        await racing.aput_writes(continuing_config(run, "03"), [("m", "v")], task)
    await put_checkpoint(racing, continuing_config(run, "03"), "04")

    assert await root_ids(db, "t") == ["01", "02", "03", "04"]


async def test_checkpoints_copied_newest_first_need_no_parent(
    racing: Racing, db: str
) -> None:
    """A migration script copies what `alist` yields, so each parent comes later or, in a
    pruned history, never. Such a put stores every value itself and relies on no parent."""
    for checkpoint_id, parent in (("03", "02"), ("02", "01")):
        await put_checkpoint(racing, config("t", parent), checkpoint_id, [parent])

    assert await root_ids(db, "t") == ["02", "03"]


async def test_a_put_without_a_token_is_refused_when_its_thread_was_deleted(
    racing: Racing, db: str
) -> None:
    """A thread's first run has no token. Its put names a value stored with the deleted
    checkpoint, so admitted, it would read back without that value (ADR-0074)."""
    await put_checkpoint(racing, config("t"), "01", ["v"])
    await racing.adelete_thread("t")
    second = {**id_versioned_checkpoint("02"), "channel_versions": {"m": "01"}}

    with pytest.raises(ThreadConflictError, match="no longer exists"):
        await racing.aput(config("t", "01"), second, META, {})  # pyright: ignore[reportArgumentType]

    assert await root_ids(db, "t") == []
    assert await head_row(db, "t") is None


# ── the fence through Pregel ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("first_full", "second_full"),
    [(True, True), (True, False), (False, True)],
    ids=["full-vs-full", "full-vs-patching", "patching-vs-full"],
)
async def test_a_full_copies_saver_fences_a_racing_put(
    db: str, first_full: bool, second_full: bool
) -> None:
    """Full-copies mode writes upstream's rows but keeps the fence: two savers, at least
    one in that mode, read one head and both put from it; the first is held inside its
    statement until the second waits on it, and only the first is admitted."""
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=first_full
        ) as first,
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=second_full
        ) as second,
    ):
        await put_checkpoint(first, config("t"), "01", messages(30))
        first_read, second_read = (
            await read_config(first, "t"),
            await read_config(second, "t"),
        )
        await install_barrier(db, "checkpoints", "t")
        async with barrier(db) as held:
            winner = asyncio.create_task(
                put_checkpoint(first, first_read, "a1", messages(31))
            )
            await held.reached()
            loser = asyncio.create_task(
                put_checkpoint(second, second_read, "b1", messages(32))
            )
            await held.reached(2)  # the second waits on the first's head row
            await held.release()
            await winner
            with pytest.raises(ThreadConflictError):
                await loser

    assert await root_ids(db, "t") == ["01", "a1"]
    assert (await head_row(db, "t") or (None,))[0] == "a1"


async def _race(saver: Racing, first: Awaitable[Any], second: Awaitable[Any]) -> None:
    """Run both with their first fenced writes held until both have read; exactly one may
    win."""
    saver.go, saver.reads = asyncio.Event(), set()
    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        results = await asyncio.gather(first, second, return_exceptions=True)
    losers = [r for r in results if isinstance(r, BaseException)]
    assert len(losers) == 1, results
    assert isinstance(losers[0], ThreadConflictError), results


async def _parents(db: str, thread: str) -> dict[str, str | None]:
    rows = await fetch(
        db,
        """SELECT checkpoint_id, parent_checkpoint_id FROM checkpoints
           WHERE thread_id = %s AND checkpoint_ns = ''""",
        (thread,),
    )
    return {r[0]: r[1] for r in rows}


async def _assert_one_new_branch(
    db: str, thread: str, before: dict[str, str | None], start: str
) -> None:
    """The checkpoints written since ``before`` are one chain off ``start``: one run's."""
    new = {k: v for k, v in (await _parents(db, thread)).items() if k not in before}
    parents = list(new.values())
    assert parents.count(start) == 1, new
    assert len(set(parents)) == len(parents), new  # no checkpoint has two children
    assert set(parents) <= {start, *new}, new


@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_two_invokes_from_one_head_one_wins(
    racing: Racing, db: str, schema: type[Any]
) -> None:
    app = _chat_graph(schema).compile(checkpointer=racing)
    await app.ainvoke(user_message("hi"), config("t"))
    start, before = await newest_root_id(db, "t"), await _parents(db, "t")

    await _race(
        racing,
        app.ainvoke(user_message("a"), config("t")),
        app.ainvoke(user_message("b"), config("t")),
    )

    await _assert_one_new_branch(db, "t", before, start)


async def test_two_update_states_from_one_head_one_wins(
    racing: Racing, db: str
) -> None:
    app = _chat_graph(_Chat).compile(checkpointer=racing)
    await app.ainvoke(user_message("hi"), config("t"))
    start, before = await newest_root_id(db, "t"), await _parents(db, "t")

    await _race(
        racing,
        app.aupdate_state(config("t"), user_message("a"), as_node="model"),
        app.aupdate_state(config("t"), user_message("b"), as_node="model"),
    )

    await _assert_one_new_branch(db, "t", before, start)


async def test_two_copies_of_one_checkpoint_one_wins(racing: Racing, db: str) -> None:
    """``__copy__`` forks from the head's parent, through the read's parent config."""
    app = _chat_graph(_Chat).compile(checkpointer=racing)
    await app.ainvoke(user_message("hi"), config("t"))
    before = await _parents(db, "t")
    start = before[await newest_root_id(db, "t")]
    assert start is not None

    await _race(
        racing,
        app.aupdate_state(config("t"), None, as_node="__copy__"),
        app.aupdate_state(config("t"), None, as_node="__copy__"),
    )

    await _assert_one_new_branch(db, "t", before, start)


async def test_two_time_travel_invokes_from_one_checkpoint_one_wins(
    racing: Racing, db: str
) -> None:
    app = _chat_graph(_Chat).compile(checkpointer=racing)
    await app.ainvoke(user_message("one"), config("t"))
    await app.ainvoke(user_message("two"), config("t"))
    history = [s async for s in app.aget_state_history(config("t"))]
    old = [s for s in history if s.next == ("model",)][-1]
    start = old.config.get("configurable", {})["checkpoint_id"]
    before = await _parents(db, "t")
    travel = {"configurable": {"thread_id": "t", "checkpoint_id": start}}

    await _race(racing, app.ainvoke(None, travel), app.ainvoke(None, travel))

    await _assert_one_new_branch(db, "t", before, start)


async def test_a_resume_racing_an_invoke_one_wins(racing: Racing, db: str) -> None:
    app = _interrupt_graph().compile(checkpointer=racing)
    await app.ainvoke(user_message("hi"), config("t"))  # stops at the interrupt
    start, before = await newest_root_id(db, "t"), await _parents(db, "t")

    await _race(
        racing,
        app.ainvoke(Command(resume="yes"), config("t")),
        app.ainvoke(user_message("again"), config("t")),
    )

    await _assert_one_new_branch(db, "t", before, start)


async def test_a_copy_of_a_checkpoint_with_no_parent_is_admitted(
    racing: Racing, db: str
) -> None:
    """``aprune`` leaves the latest checkpoint without a parent, so ``__copy__`` puts with
    the read's token and no parent id. Nobody else wrote, so nothing may refuse it."""
    app = _chat_graph(_Chat).compile(checkpointer=racing)
    await app.ainvoke(user_message("hi"), config("t"))
    await racing.aprune(["t"])

    await app.aupdate_state(config("t"), None, as_node="__copy__")

    assert len(await root_ids(db, "t")) == 2


async def test_a_run_that_takes_over_a_running_one_reads_back_its_own_messages(
    racing: Racing, db: str
) -> None:
    """A job queue redelivers a turn whose first worker is still running: run B goes on from
    A's checkpoint while A's tasks run, and A's ``fast`` task ends first. One of them wins;
    the thread must then hold what the winner returned, not the loser's ``fast`` message."""
    gates = {name: asyncio.Event() for name in ("fast-a", "slow-a", "fast-b", "slow-b")}
    started: set[str] = set()

    def app(run: str) -> Any:
        def node(name: str) -> Any:
            async def say(_state: Any) -> dict[str, Any]:
                started.add(f"{name}-{run}")
                await gates[f"{name}-{run}"].wait()
                return {"messages": [AIMessage(f"{name}-{run}", id=f"{name}-{run}")]}

            return say

        g: Any = StateGraph(_DeltaChat)
        for name in ("fast", "slow"):
            g.add_node(name, node(name))
            g.add_edge(START, name)
            g.add_edge(name, END)
        return g.compile(checkpointer=racing)

    async def until(done: Callable[[], Awaitable[bool]]) -> None:
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            while not await done():
                await asyncio.sleep(0.02)

    async def running(run: str) -> bool:
        return {f"fast-{run}", f"slow-{run}"} <= started

    async def fast_a_stored() -> bool:
        return bool(
            await fetch(
                db,
                """SELECT 1 FROM checkpoint_writes
                   WHERE channel = 'messages' AND position('fast-a'::bytea IN blob) > 0""",
            )
        )

    await (
        _chat_graph(_DeltaChat)
        .compile(checkpointer=racing)
        .ainvoke(user_message("hi"), config("t"))
    )
    a = asyncio.create_task(
        app("a").ainvoke(user_message("go"), config("t"), durability="sync")
    )
    await until(lambda: running("a"))
    b = asyncio.create_task(app("b").ainvoke(None, config("t"), durability="sync"))
    await until(lambda: running("b"))
    gates["fast-a"].set()
    await until(fast_a_stored)
    gates["fast-b"].set()
    gates["slow-b"].set()
    await asyncio.wait([b])
    gates["slow-a"].set()

    results = await asyncio.gather(a, b, return_exceptions=True)
    (winner,) = [r for r in results if not isinstance(r, BaseException)]
    stored = (await app("b").aget_state(config("t"))).values
    assert [m.id for m in stored["messages"]] == [m.id for m in winner["messages"]]


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_a_first_and_a_second_run_are_admitted_in_every_durability(
    racing: Racing, schema: type[Any], durability: Any
) -> None:
    app = _chat_graph(schema).compile(checkpointer=racing)
    for turn in ("one", "two"):
        result = await app.ainvoke(
            user_message(turn), config("t"), durability=durability
        )
        stored = (await app.aget_state(config("t"))).values
        assert [m.id for m in stored["messages"]] == [m.id for m in result["messages"]]


@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_a_run_whose_writes_give_an_upstream_thread_its_head_row_first_is_admitted(
    db: str, schema: type[Any]
) -> None:
    """ADR-0020 in a rolling deploy: upstream created the thread after our
    setup(), so it has no head row. The run's writes create one (generation 0) while its
    first put is in flight (U6); the put must still be admitted from the read."""
    builder = _chat_graph(schema)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await builder.compile(checkpointer=upstream).ainvoke(
            user_message("u"), config("t")
        )
    assert await head_row(db, "t") is None
    await install_barrier(db, "checkpoint_writes", "t")

    async with (
        paused_before(db, _sql.GENERATION_0_PUT_SQL) as (ours, arrived, go),
        barrier(db) as held,
    ):
        run = asyncio.create_task(
            builder.compile(checkpointer=ours).ainvoke(user_message("o"), config("t"))
        )
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()  # the run's first put, not yet sent
        await held.reached()  # a write holds the new head row, not committed
        go.set()
        # the put, past its snapshot, waits on that row: `moved AS` is only in a put
        await wait_for_lock(db, marker="moved AS")
        await held.release()
        await run

    assert (await head_row(db, "t") or (None,))[0] == await newest_root_id(db, "t")


# ── fencing aput_writes (ADR-0047, issue #36) ──────────────────────────────────────────


def _two_interrupt_graph() -> Any:
    from langgraph.graph import END, START, StateGraph
    from langgraph.types import interrupt

    def ask_twice(state: Any) -> Any:
        first = interrupt("first?")
        second = interrupt(f"second after {first}?")
        return {"messages": [{"role": "assistant", "content": f"{first}+{second}"}]}

    g: Any = StateGraph(_Chat)
    g.add_node("ask", ask_twice)
    g.add_edge(START, "ask")
    g.add_edge("ask", END)
    return g


class _FanState(TypedDict):
    items: Annotated[list[str], operator.add]


def _parallel_send_graph() -> Any:
    from langgraph.graph import END, START, StateGraph

    def fan_out(_state: _FanState) -> list[Send]:
        return [Send("worker", {"item": f"w{i}"}) for i in range(4)]

    def worker(state: dict[str, str]) -> dict[str, list[str]]:
        return {"items": [state["item"]]}

    g: Any = StateGraph(_FanState)
    g.add_node("worker", worker)
    g.add_conditional_edges(START, fan_out)
    g.add_edge("worker", END)
    return g


@pytest.mark.parametrize("resume_form", ["scalar", "dict"])
async def test_two_concurrent_resumes_stopping_at_second_interrupt_one_wins(
    racing: Racing, resume_form: str
) -> None:
    """Issue #36 / ADR-0047: two concurrent Command(resume=...) runs from an interrupted
    checkpoint that both stop at a second interrupt without calling aput cannot overwrite
    each other's pending writes; one wins, the other raises ThreadConflictError, and a
    subsequent sequential resume from the second interrupt succeeds."""
    app = _two_interrupt_graph().compile(checkpointer=racing)
    await app.ainvoke(user_message("start"), config("t"))
    state1 = await app.aget_state(config("t"))
    assert len(state1.interrupts) == 1
    interrupt_id = state1.interrupts[0].id

    cmd_a = (
        Command(resume="A")
        if resume_form == "scalar"
        else Command(resume={interrupt_id: "A"})
    )
    cmd_b = (
        Command(resume="B")
        if resume_form == "scalar"
        else Command(resume={interrupt_id: "B"})
    )

    first: Awaitable[Any] = app.ainvoke(cmd_a, config("t"))
    second: Awaitable[Any] = app.ainvoke(cmd_b, config("t"))
    racing.go, racing.reads = asyncio.Event(), set()
    async with asyncio.timeout(60):
        results = await asyncio.gather(first, second, return_exceptions=True)
    losers = [r for r in results if isinstance(r, BaseException)]
    assert len(losers) == 1, results
    assert isinstance(losers[0], ThreadConflictError), results
    winner = "B" if isinstance(results[0], BaseException) else "A"

    # Winner's second interrupt is intact and uncorrupted.
    state2 = await app.aget_state(config("t"))
    assert len(state2.interrupts) == 1
    assert state2.interrupts[0].value == f"second after {winner}?"

    # A subsequent sequential resume reads the bumped seq and completes the run.
    racing.go = None
    final_cmd = (
        Command(resume="done")
        if resume_form == "scalar"
        else Command(resume={state2.interrupts[0].id: "done"})
    )
    await app.ainvoke(final_cmd, config("t"))
    final_state = await app.aget_state(config("t"))
    assert final_state.interrupts == ()
    assert final_state.values["messages"][-1].content == f"{winner}+done"


async def test_parallel_send_tasks_of_one_run_share_the_read_claim(
    racing: Racing,
) -> None:
    """All parallel Send tasks in one run carry the same read_id and must all commit."""
    app = _parallel_send_graph().compile(checkpointer=racing)
    await app.ainvoke({"items": ["init"]}, config("t"))
    result = await app.ainvoke({"items": ["go"]}, config("t"))
    assert sorted(result["items"]) == [
        "go",
        "init",
        "w0",
        "w0",
        "w1",
        "w1",
        "w2",
        "w2",
        "w3",
        "w3",
    ]


async def test_aput_writes_claim_fences_racing_writes_and_puts_and_respects_old_replica(
    racing: Racing, db: str
) -> None:
    """Saver-level ADR-0047 invariants:
    - a second read's aput_writes and aput are both refused once the first read claims;
    - the first read's subsequent aput_writes and aput succeed;
    - deleting the thread refuses a stale read's aput_writes without leaving orphan rows;
    - bumping seq without updating claim_seq (rolling-deploy old replica) invalidates the claim."""
    await put_checkpoint(racing, config("t"), "01")
    read_a = await read_config(racing, "t")
    read_b = await read_config(racing, "t")

    await racing.aput_writes(read_a, [("__resume__", ["a"])], "t-a1")
    # Same read's second write succeeds.
    await racing.aput_writes(read_a, [("__interrupt__", ("i2",))], "t-a2")
    # Concurrent read's write and put are both refused.
    with pytest.raises(ThreadConflictError):
        await racing.aput_writes(read_b, [("__resume__", ["b"])], "t-b1")
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, read_b, "b1")
    # Winner's put advances the head cleanly.
    await put_checkpoint(racing, read_a, "a1")
    assert await root_ids(db, "t") == ["01", "a1"]

    # Simulate an older replica bumping seq without updating claim_seq: read_a's claim dies.
    await execute(
        db,
        "UPDATE opc_thread_head SET seq = nextval('opc_head_seq') WHERE thread_id = 't'",
    )
    with pytest.raises(ThreadConflictError):
        await racing.aput_writes(continuing_config(read_a, "a1"), [("m", "x")], "t-a3")

    # Deleting the thread refuses a stale read's aput_writes and leaves no head row / writes.
    stale = await read_config(racing, "t")
    await racing.adelete_thread("t")
    with pytest.raises(ThreadConflictError):
        await racing.aput_writes(stale, [("m", "orphan")], "t-orphan")
    assert await head_row(db, "t") is None
    assert (
        await fetch(db, "SELECT 1 FROM checkpoint_writes WHERE thread_id = 't'") == []
    )


async def test_aput_writes_fenced_while_patching_is_off_retries_then_raises(
    racing: Racing, db: str
) -> None:
    """Patching-off refusal retries uncompressed writes; that retry still meets the fence."""
    await put_checkpoint(racing, config("t"), "01")
    read_a = await read_config(racing, "t")
    read_b = await read_config(racing, "t")
    await racing.aput_writes(read_a, [("m", "winner")], "t-a")
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")

    with pytest.raises(ThreadConflictError):
        await racing.aput_writes(read_b, [("m", "x" * 2048)], "t-b")

    assert racing._codec_state.patching_off
    rows = await fetch(
        db, "SELECT task_id FROM checkpoint_writes WHERE thread_id = 't'"
    )
    assert rows == [("t-a",)]


async def test_time_travel_aput_writes_then_aput_stays_admitted_and_fences_sibling(
    racing: Racing, db: str
) -> None:
    """A time-travel read (token_at != head_id) whose aput_writes claims the head before
    its first aput must still admit that first aput via negative claim_seq, while still
    refusing a second conflicting aput with the same read token and any racing reader."""
    await put_checkpoint(racing, config("t"), "01")
    await put_checkpoint(racing, config("t", "01"), "02")
    travel_a = await read_config(racing, "t", "01")
    travel_b = await read_config(racing, "t", "01")

    await racing.aput_writes(travel_a, [("m", "from-a")], "t-a")
    # Racing time-travel reader is fenced at both aput_writes and aput.
    with pytest.raises(ThreadConflictError):
        await racing.aput_writes(travel_b, [("m", "from-b")], "t-b")
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, travel_b, "03b")

    # Winner's first aput from token_at="01" succeeds (flips claim_seq from -seq to +seq).
    await put_checkpoint(racing, travel_a, "03a")
    assert await root_ids(db, "t") == ["01", "02", "03a"]
    # A duplicate conflicting put with the same read token is now refused.
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(racing, travel_a, "03dup")
