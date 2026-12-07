# pyright: reportPrivateUsage=false
"""The fence and expiry (docs/design/fence-and-expiry.md §7): two racing writers cannot both
win, and a thread deleted and re-created is never swept.

The saver-level cases mirror the design's experiment E2 (E2.1-E2.10); the Pregel races run
real graphs. A race is made deterministic, not timed: either a barrier holds the first put
inside its statement, or :class:`_Racing` holds each run's first put until both runs have
read the thread.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.types import Command
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    SweepReport,
    ThreadConflictError,
    _sql,
)
from open_postgres_checkpointer.aio import HEAD_TOKEN_KEY, _mint_head_token

from ._lifecycle import (
    _BARRIER_KEY,
    META,
    TABLES,
    Barrier,
    barrier,
    big_graph,
    config,
    counts,
    install_barrier,
    messages,
    paused_before,
)
from .conftest import (
    _Chat,
    _chat_graph,
    _DeltaChat,
    _interrupt_graph,
    _subgraph_graph,
    saver_with_cursor,
)

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Callable,
        Coroutine,
    )

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
    )
    from psycopg.abc import Query

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


class _Racing(AsyncOpenPostgresCheckpointer):
    """Once ``go`` is set to a fresh event, holds each put until two are held: a run
    reads the thread before its first put, so both runs have read before either writes."""

    go: asyncio.Event | None = None
    held = 0

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        if self.go is not None and not self.go.is_set():
            self.held += 1
            if self.held == 2:
                self.go.set()
            await self.go.wait()
        return await super().aput(config, checkpoint, metadata, new_versions)


@pytest.fixture
async def saver(db: str) -> AsyncIterator[_Racing]:
    async with _Racing.from_conn_string(db) as saver:
        yield saver


# ── helpers ─────────────────────────────────────────────────────────────────────────────


def _checkpoint(checkpoint_id: str, value: Any = None) -> Checkpoint:
    cp = empty_checkpoint()
    cp["id"] = checkpoint_id
    if value is not None:
        cp["channel_values"] = {"m": value}
        cp["channel_versions"] = {"m": checkpoint_id}
    return cp


async def _put(
    saver: AsyncOpenPostgresCheckpointer,
    conf: RunnableConfig,
    checkpoint_id: str,
    value: Any = None,
) -> RunnableConfig:
    cp = _checkpoint(checkpoint_id, value)
    return await saver.aput(conf, cp, META, dict(cp["channel_versions"]))


async def _read(
    saver: AsyncOpenPostgresCheckpointer, thread: str, checkpoint_id: str | None = None
) -> RunnableConfig:
    """The config a run's read hands to its puts, token included."""
    t = await saver.aget_tuple(config(thread, checkpoint_id))
    assert t is not None
    return t.config


def _continuing(read: RunnableConfig, parent_id: str) -> RunnableConfig:
    """A later put of the run that read ``read``: LangGraph keeps the read's configurable,
    token included, and names the run's previous put as the parent."""
    return {
        "configurable": {**read.get("configurable", {}), "checkpoint_id": parent_id}
    }


async def _execute(uri: str, query: Any, params: Any = None) -> None:
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(query, params)


async def _rows(uri: str, query: Any, params: Any = None) -> list[tuple[Any, ...]]:
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(query, params)
        return await cur.fetchall()


async def _head(uri: str, thread: str) -> tuple[str | None, int] | None:
    rows = await _rows(
        uri, "SELECT head_id, seq FROM opc_thread_head WHERE thread_id = %s", (thread,)
    )
    return (rows[0][0], rows[0][1]) if rows else None


async def _root_ids(uri: str, thread: str) -> list[str]:
    rows = await _rows(
        uri,
        """SELECT checkpoint_id FROM checkpoints
           WHERE thread_id = %s AND checkpoint_ns = '' ORDER BY checkpoint_id""",
        (thread,),
    )
    return [r[0] for r in rows]


async def _backdate(uri: str, thread: str) -> None:
    """The database clock, faked: the thread was last written two hours ago."""
    await _execute(
        uri,
        """UPDATE opc_thread_head SET touched_at = now() - interval '2 hours'
           WHERE thread_id = %s""",
        (thread,),
    )


async def _barrier_race(
    db: str, saver: AsyncOpenPostgresCheckpointer, read: RunnableConfig, thread: str
) -> None:
    """Two runs' first puts from one read: the first is held inside its statement (head
    row moved, not committed) until the second waits on it; the first must win."""
    await install_barrier(db, "checkpoints", thread)
    async with barrier(db) as held:
        first = asyncio.create_task(_put(saver, read, "a1"))
        await held.reached()
        second = asyncio.create_task(_put(saver, read, "b1"))
        await held.reached(2)  # the second waits on the first's head row
        await held.release()
        await first
        with pytest.raises(ThreadConflictError):
            await second


# ── the fence, saver level (E2.1-E2.6) ──────────────────────────────────────────────────


async def test_e2_1_two_first_puts_from_one_read_the_second_waits_then_is_refused(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")

    await _barrier_race(db, saver, read, "t")

    assert await _root_ids(db, "t") == ["01", "a1"]


async def test_e2_2_after_a_race_the_winner_goes_on_and_the_loser_is_refused(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")
    await _put(saver, read, "a1")
    with pytest.raises(ThreadConflictError):
        await _put(saver, read, "b1")

    await _put(saver, _continuing(read, "a1"), "a2")
    with pytest.raises(ThreadConflictError):
        await _put(saver, _continuing(read, "b1"), "b2")

    assert await _root_ids(db, "t") == ["01", "a1", "a2"]


async def test_e2_3_the_same_race_on_an_adopted_thread_with_no_head_row(
    saver: _Racing, db: str
) -> None:
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), _checkpoint("01"), META, {})
    assert await _head(db, "t") is None
    read = await _read(saver, "t")

    await _barrier_race(db, saver, read, "t")

    assert await _root_ids(db, "t") == ["01", "a1"]
    assert (await _head(db, "t") or (None,))[0] == "a1"


async def test_e2_4_a_run_resuming_from_a_checkpoint_upstream_wrote_after_our_head_is_admitted(
    saver: _Racing, db: str
) -> None:
    """A rolling deploy: upstream's saver wrote past our head, our run read that."""
    await _put(saver, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), _checkpoint("02"), META, {})
    read = await _read(saver, "t")

    await _put(saver, read, "03")

    assert await _root_ids(db, "t") == ["01", "02", "03"]


async def test_e2_5_a_run_that_read_before_delete_thread_is_refused_before_and_after_re_creation(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    stale = await _read(saver, "t")
    await saver.adelete_thread("t")

    with pytest.raises(ThreadConflictError):
        await _put(saver, stale, "a1")
    await _put(saver, config("t"), "10")  # a new run re-creates the thread
    with pytest.raises(ThreadConflictError):
        await _put(saver, stale, "a1")

    assert await _root_ids(db, "t") == ["10"]


async def test_a_run_that_read_an_adopted_thread_is_refused_after_delete_thread(
    saver: _Racing, db: str
) -> None:
    """Generation 0 cannot tell a deleted thread from one only upstream wrote; the read
    checkpoint being gone can. The run's writes land first and re-create a row (U6)."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), _checkpoint("01"), META, {})
    stale = await _read(saver, "t")
    await saver.adelete_thread("t")
    await saver.aput_writes(stale, [("m", "v")], "task-1")

    with pytest.raises(ThreadConflictError):
        await _put(saver, stale, "a1")

    assert await _root_ids(db, "t") == []


async def test_a_run_that_read_before_upstreams_delete_thread_is_refused(
    saver: _Racing, db: str
) -> None:
    """Upstream's ``adelete_thread`` leaves our head row naming the deleted checkpoint, so
    the run that read it must not get its next put admitted through ``head = parent``."""
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("t")

    with pytest.raises(ThreadConflictError):
        await _put(saver, _continuing(read, "01"), "02")

    assert await _root_ids(db, "t") == []


async def test_a_fork_from_a_checkpoint_upstreams_delete_thread_removed_is_refused(
    saver: _Racing, db: str
) -> None:
    """The from-the-read arm alone: the head moved past the checkpoint the run read, so only
    an unchanged generation and ``P = A`` admit it, and ``A`` is gone."""
    await _put(saver, config("t"), "01")
    await _put(saver, config("t", "01"), "02")
    read = await _read(saver, "t", "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("t")

    with pytest.raises(ThreadConflictError):
        await _put(saver, read, "03")

    assert await _root_ids(db, "t") == []


async def test_a_run_whose_parent_delete_for_runs_removed_is_refused_at_its_next_put(
    saver: _Racing, db: str
) -> None:
    """The head row stays when ``adelete_for_runs`` deletes the head, so the forward arm
    also needs the parent: the run goes on only onto a checkpoint that still exists."""
    cp = _checkpoint("01")
    await saver.aput(
        config("t"), cp, {**META, "run_id": "A"}, dict(cp["channel_versions"])
    )
    read = await _read(saver, "t")
    await saver.adelete_for_runs(["A"])

    with pytest.raises(ThreadConflictError):
        await _put(saver, _continuing(read, "01"), "02")

    assert await _root_ids(db, "t") == []


async def test_a_run_on_an_adopted_thread_deleted_mid_run_is_refused_at_its_next_put(
    saver: _Racing, db: str
) -> None:
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), _checkpoint("01"), META, {})
    read = await _read(saver, "t")
    await _put(saver, read, "a1")
    await saver.adelete_thread("t")

    with pytest.raises(ThreadConflictError):
        await _put(saver, _continuing(read, "a1"), "a2")

    assert await _root_ids(db, "t") == []


async def test_e2_6_a_put_with_no_token_from_a_non_head_parent_is_admitted(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    await _put(saver, config("t", "01"), "02")

    await _put(saver, config("t", "01"), "03")

    assert await _root_ids(db, "t") == ["01", "02", "03"]


async def test_two_first_puts_without_a_token_on_a_new_thread_are_both_admitted(
    saver: _Racing, db: str
) -> None:
    """Their reads found nothing, so neither carries a token (spec §2.4 item 1): the
    second's head row insert meets the first's and, having no token, is admitted."""
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        first = asyncio.create_task(_put(saver, config("t"), "a1"))
        await held.reached()
        second = asyncio.create_task(_put(saver, config("t"), "b1"))
        await held.reached(2)  # the second waits on the first's head row insert
        await held.release()
        await first
        await second

    assert await _root_ids(db, "t") == ["a1", "b1"]


async def test_a_retried_put_that_already_committed_is_admitted_and_leaves_the_head(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")
    await _put(saver, read, "02")
    head = await _head(db, "t")

    await _put(saver, read, "02")  # its reply was lost, say

    assert await _head(db, "t") == head
    assert await _root_ids(db, "t") == ["01", "02"]


async def test_a_retry_overlapping_its_first_attempt_on_a_thread_with_no_head_row_is_admitted(
    saver: _Racing, db: str
) -> None:
    """The retry's snapshot predates the first attempt's head row, so it meets that row
    only as its insert's conflict; it is admitted there and keeps the first's generation."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), _checkpoint("01"), META, {})
    read = await _read(saver, "t")
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        first = asyncio.create_task(_put(saver, read, "a1"))
        await held.reached()
        retry = asyncio.create_task(_put(saver, read, "a1"))
        await held.reached(2)  # the retry waits on the first's head row
        await held.release()
        await first
        await retry

    (drawn,) = (await _rows(db, "SELECT last_value FROM opc_head_seq"))[0]
    assert await _head(db, "t") == ("a1", drawn - 1)  # the retry drew `drawn`, unused
    assert await _root_ids(db, "t") == ["01", "a1"]


async def test_a_time_travel_put_from_the_checkpoint_read_is_admitted(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    await _put(saver, config("t", "01"), "02")
    read = await _read(saver, "t", "01")

    await _put(saver, read, "03")

    assert await _root_ids(db, "t") == ["01", "02", "03"]


async def test_a_token_for_another_thread_is_treated_as_absent(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    await _put(saver, config("t", "01"), "02")
    foreign: RunnableConfig = {
        "configurable": {
            "thread_id": "t",
            "checkpoint_ns": "",
            "checkpoint_id": "01",
            HEAD_TOKEN_KEY: _mint_head_token("other", 999, "zz"),
        }
    }

    await _put(saver, foreign, "03")

    assert await _root_ids(db, "t") == ["01", "02", "03"]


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
    saver: _Racing, db: str, seq: int
) -> None:
    """The put casts the generation to bigint: one outside it must not reach the cast."""
    await _put(saver, config("t"), "01")
    await _put(saver, config("t", "01"), "02")

    await _put(saver, _token_config("t", seq, "01"), "03")

    assert await _root_ids(db, "t") == ["01", "02", "03"]


async def test_a_stale_token_at_the_bigint_maximum_is_still_checked(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    await _put(saver, config("t", "01"), "02")

    with pytest.raises(ThreadConflictError):
        await _put(saver, _token_config("t", 2**63 - 1, "01"), "03")

    assert await _root_ids(db, "t") == ["01", "02"]


async def test_subgraph_namespace_puts_are_not_fenced_and_leave_the_head_row(
    saver: _Racing, db: str
) -> None:
    """A subgraph's first put inherits the root read's config (and so its token)."""
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")
    await _put(saver, read, "02")  # the token is stale from here on
    head = await _head(db, "t")
    token = read.get("configurable", {})[HEAD_TOKEN_KEY]
    child: RunnableConfig = {
        "configurable": {
            "thread_id": "t",
            "checkpoint_ns": "sub:1",
            HEAD_TOKEN_KEY: token,
        }
    }

    await _put(saver, child, "c1")
    await _put(saver, config("t", checkpoint_ns="sub:1"), "c2")

    assert await _head(db, "t") == head


async def test_a_refused_put_names_its_parent_and_the_head_and_points_to_sync_durability(
    saver: _Racing,
) -> None:
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")
    await _put(saver, read, "02")

    with pytest.raises(ThreadConflictError) as refused:
        await _put(saver, read, "03")

    message = str(refused.value)
    assert "'01'" in message
    assert "'02'" in message
    assert 'durability="sync"' in message


async def test_a_fenced_put_while_patching_is_off_raises_after_the_full_copy_retry(
    saver: _Racing, db: str
) -> None:
    """The switch's refusal retries with full copies; that retry meets the fence."""
    big = ["x" * 5000]
    await _put(saver, config("t"), "01", big)
    read = await _read(saver, "t")
    await _put(saver, read, "02", big)
    await _execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")

    with pytest.raises(ThreadConflictError):
        await _put(saver, read, "03", big)

    assert saver._codec_state.patching_off
    assert await _root_ids(db, "t") == ["01", "02"]


class _Died(Exception):
    """The process dies between the switch's refusal and the full-copy retry."""


async def test_a_put_the_patching_off_switch_refuses_leaves_the_head_where_it_was(
    saver: _Racing, db: str
) -> None:
    """The retry would hide a head moved by the refused statement; a process dying in
    between would leave the head at a checkpoint never written, refusing every run."""
    big = ["x" * 5000]
    await _put(saver, config("t"), "01", big)
    read = await _read(saver, "t")
    head = await _head(db, "t")
    await _execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    sent: list[Query] = []

    class DiesBeforeRetry(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            if query is _sql.PUT_SQL:
                sent.append(query)
                if len(sent) == 2:
                    raise _Died
            return await super().execute(query, *args, **kwargs)

    async with saver_with_cursor(db, DiesBeforeRetry) as dying:
        with pytest.raises(_Died):
            await _put(dying, read, "02", big)

    assert await _head(db, "t") == head
    assert await _root_ids(db, "t") == ["01"]


async def test_a_copy_gives_its_target_a_new_generation_at_the_sources_head(
    saver: _Racing, db: str
) -> None:
    """Upstream's delete leaves the target's head row; the copy replaces it, so a run that
    read the target's old thread is refused even from a checkpoint id the copy brings."""
    await _put(saver, config("dst"), "01")
    await _put(saver, config("dst", "01"), "02")
    stale = await _read(saver, "dst", "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("dst")
    await _put(saver, config("src"), "01")
    await _put(saver, config("src", "01"), "03")

    await saver.acopy_thread("src", "dst")

    assert (await _head(db, "dst") or (None,))[0] == "03"
    with pytest.raises(ThreadConflictError):
        await _put(saver, stale, "04")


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
        await _put(first, config("t"), "01", messages(30))
        first_read, second_read = await _read(first, "t"), await _read(second, "t")
        await install_barrier(db, "checkpoints", "t")
        async with barrier(db) as held:
            winner = asyncio.create_task(_put(first, first_read, "a1", messages(31)))
            await held.reached()
            loser = asyncio.create_task(_put(second, second_read, "b1", messages(32)))
            await held.reached(2)  # the second waits on the first's head row
            await held.release()
            await winner
            with pytest.raises(ThreadConflictError):
                await loser

    assert await _root_ids(db, "t") == ["01", "a1"]
    assert (await _head(db, "t") or (None,))[0] == "a1"


def _message(text: str) -> dict[str, Any]:
    return {"messages": [{"role": "user", "content": text}]}


async def _race(saver: _Racing, first: Awaitable[Any], second: Awaitable[Any]) -> None:
    """Run both with their first puts held until both have read; exactly one may win."""
    saver.go, saver.held = asyncio.Event(), 0
    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        results = await asyncio.gather(first, second, return_exceptions=True)
    losers = [r for r in results if isinstance(r, BaseException)]
    assert len(losers) == 1, results
    assert isinstance(losers[0], ThreadConflictError), results


async def _parents(db: str, thread: str) -> dict[str, str | None]:
    rows = await _rows(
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


async def _newest_root_id(db: str, thread: str) -> str:
    return (await _root_ids(db, thread))[-1]


@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_two_invokes_from_one_head_one_wins(
    saver: _Racing, db: str, schema: type[Any]
) -> None:
    app = _chat_graph(schema).compile(checkpointer=saver)
    await app.ainvoke(_message("hi"), config("t"))
    start, before = await _newest_root_id(db, "t"), await _parents(db, "t")

    await _race(
        saver,
        app.ainvoke(_message("a"), config("t")),
        app.ainvoke(_message("b"), config("t")),
    )

    await _assert_one_new_branch(db, "t", before, start)


async def test_two_update_states_from_one_head_one_wins(
    saver: _Racing, db: str
) -> None:
    app = _chat_graph(_Chat).compile(checkpointer=saver)
    await app.ainvoke(_message("hi"), config("t"))
    start, before = await _newest_root_id(db, "t"), await _parents(db, "t")

    await _race(
        saver,
        app.aupdate_state(config("t"), _message("a"), as_node="model"),
        app.aupdate_state(config("t"), _message("b"), as_node="model"),
    )

    await _assert_one_new_branch(db, "t", before, start)


async def test_two_copies_of_one_checkpoint_one_wins(saver: _Racing, db: str) -> None:
    """``__copy__`` forks from the head's parent, through the read's parent config."""
    app = _chat_graph(_Chat).compile(checkpointer=saver)
    await app.ainvoke(_message("hi"), config("t"))
    before = await _parents(db, "t")
    start = before[await _newest_root_id(db, "t")]
    assert start is not None

    await _race(
        saver,
        app.aupdate_state(config("t"), None, as_node="__copy__"),
        app.aupdate_state(config("t"), None, as_node="__copy__"),
    )

    await _assert_one_new_branch(db, "t", before, start)


async def test_two_time_travel_invokes_from_one_checkpoint_one_wins(
    saver: _Racing, db: str
) -> None:
    app = _chat_graph(_Chat).compile(checkpointer=saver)
    await app.ainvoke(_message("one"), config("t"))
    await app.ainvoke(_message("two"), config("t"))
    history = [s async for s in app.aget_state_history(config("t"))]
    old = [s for s in history if s.next == ("model",)][-1]
    start = old.config.get("configurable", {})["checkpoint_id"]
    before = await _parents(db, "t")
    travel = {"configurable": {"thread_id": "t", "checkpoint_id": start}}

    await _race(saver, app.ainvoke(None, travel), app.ainvoke(None, travel))

    await _assert_one_new_branch(db, "t", before, start)


async def test_a_resume_racing_an_invoke_one_wins(saver: _Racing, db: str) -> None:
    app = _interrupt_graph().compile(checkpointer=saver)
    await app.ainvoke(_message("hi"), config("t"))  # stops at the interrupt
    start, before = await _newest_root_id(db, "t"), await _parents(db, "t")

    await _race(
        saver,
        app.ainvoke(Command(resume="yes"), config("t")),
        app.ainvoke(_message("again"), config("t")),
    )

    await _assert_one_new_branch(db, "t", before, start)


async def _waits_on_a_lock(db: str, marker: str) -> None:
    """Until a statement containing ``marker`` waits on a lock: ``opc_head_seq`` is only
    in a put's, ``checkpoint_writes`` only in a write's."""
    async with (
        asyncio.timeout(30),  # a hang guard, not a latency claim
        await AsyncConnection.connect(db, autocommit=True) as conn,
    ):
        while not await (
            await conn.execute(
                """SELECT 1 FROM pg_stat_activity
                   WHERE wait_event_type = 'Lock' AND datname = current_database()
                     AND query LIKE %s""",
                (f"%{marker}%",),
            )
        ).fetchall():
            await asyncio.sleep(0.02)


@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_a_run_whose_writes_give_an_upstream_thread_its_head_row_first_is_admitted(
    db: str, schema: type[Any]
) -> None:
    """ADR-0020 in a rolling deploy: upstream created the thread after our
    setup(), so it has no head row. The run's writes create one (generation 0) while its
    first put is in flight (U6); the put must still be admitted from the read."""
    builder = _chat_graph(schema)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await builder.compile(checkpointer=upstream).ainvoke(_message("u"), config("t"))
    assert await _head(db, "t") is None
    await install_barrier(db, "checkpoint_writes", "t")

    async with (
        paused_before(db, _sql.PUT_SQL) as (ours, arrived, go),
        barrier(db) as held,
    ):
        run = asyncio.create_task(
            builder.compile(checkpointer=ours).ainvoke(_message("o"), config("t"))
        )
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()  # the run's first put, not yet sent
        await held.reached()  # a write holds the new head row, not committed
        go.set()
        # the put, past its snapshot, waits on that row
        await _waits_on_a_lock(db, "opc_head_seq")
        await held.release()
        await run

    assert (await _head(db, "t") or (None,))[0] == await _newest_root_id(db, "t")


# ── expiry and the sweeper (E2.7-E2.10) ─────────────────────────────────────────────────


async def _delete_ours(saver: AsyncOpenPostgresCheckpointer, _db: str) -> None:
    await saver.adelete_thread("t")


async def _delete_upstream(_saver: AsyncOpenPostgresCheckpointer, db: str) -> None:
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("t")  # leaves our head row


@pytest.mark.parametrize(
    "delete", [_delete_ours, _delete_upstream], ids=["ours", "upstream"]
)
async def test_e2_7_a_thread_deleted_and_re_created_after_the_sweep_picked_it_is_not_swept(
    saver: _Racing,
    db: str,
    delete: Callable[[AsyncOpenPostgresCheckpointer, str], Awaitable[None]],
) -> None:
    app = _chat_graph(_Chat).compile(checkpointer=saver)
    await app.ainvoke(_message("old"), config("t"))
    async with paused_before(db, _sql.SWEEP_LOCK_SQL) as (sweeper, arrived, go):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()  # the candidate is picked
        await delete(saver, db)
        await app.ainvoke(_message("new"), config("t"))
        go.set()
        report = await sweep

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert len(await _root_ids(db, "t")) > 0


async def test_e2_8_a_thread_whose_head_row_a_put_holds_is_skipped_without_waiting(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(_put(saver, read, "02"))
        await held.reached()  # the put holds the head row, uncommitted
        # a hang guard, not a latency claim: a sweep that waited would wait on the barrier
        async with asyncio.timeout(30):
            report = await saver.asweep_expired(timedelta(0))
        await held.release()
        await put

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await _root_ids(db, "t") == ["01", "02"]


async def test_e2_9_a_thread_upstream_wrote_a_newer_root_checkpoint_to_is_not_swept(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), _checkpoint("02"), META, {})

    report = await saver.asweep_expired(timedelta(0))

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await _root_ids(db, "t") == ["01", "02"]


async def test_a_thread_upstream_still_writes_is_not_picked_again_by_the_next_sweep(
    saver: _Racing, db: str
) -> None:
    """Upstream's write is activity: left idle-looking, the thread would be picked first on
    every pass, and max_threads of them would starve every other candidate."""
    await _put(saver, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), _checkpoint("02"), META, {})
    await _backdate(db, "t")
    await saver.asweep_expired(timedelta(hours=1))

    report = await saver.asweep_expired(timedelta(hours=1))

    assert report == SweepReport(swept=0, skipped=0, failed=0, more=False)


async def _idle_pass(
    saver: AsyncOpenPostgresCheckpointer, db: str, thread: str
) -> SweepReport:
    """One sweep pass with ``thread`` idle past the threshold."""
    await _backdate(db, thread)
    return await saver.asweep_expired(timedelta(hours=1))


async def test_a_thread_upstream_wrote_last_expires_one_idle_period_later(
    saver: _Racing, db: str
) -> None:
    """A rolling deploy (ADR-0009): an upstream replica writes the thread last, then nothing
    writes it again. The first idle pass counts that write as activity, the next sweeps."""
    await _put(saver, config("t"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t", "01"), _checkpoint("02"), META, {})

    assert await _idle_pass(saver, db, "t") == SweepReport(0, 1, 0, False)
    assert await _idle_pass(saver, db, "t") == SweepReport(1, 0, 0, False)
    assert await _root_ids(db, "t") == []


@pytest.mark.parametrize(
    "ids", [["02", "01"], ["03", "02", "01"]], ids=["two-first-runs", "reversed-import"]
)
async def test_a_thread_whose_tokenless_puts_left_its_head_behind_still_expires(
    saver: _Racing, db: str, ids: list[str]
) -> None:
    """Puts without a token committing out of id order (two first runs on a new thread, or
    an import copying ``alist()``, newest first) leave the head below the newest root
    checkpoint, which the sweep cannot tell from an upstream write."""
    for checkpoint_id in ids:
        await _put(saver, config("t"), checkpoint_id)
    assert (await _head(db, "t") or (None,))[0] == "01"

    assert await _idle_pass(saver, db, "t") == SweepReport(0, 1, 0, False)
    assert await _idle_pass(saver, db, "t") == SweepReport(1, 0, 0, False)
    assert await _root_ids(db, "t") == []


async def test_a_thread_whose_fenced_put_came_from_a_lagging_clock_still_expires(
    saver: _Racing, db: str
) -> None:
    """A run on a host whose clock is behind writes an id older than the one it read; the
    fence admits it (its parent is the head). The refresh moves the head to the newest root
    checkpoint and keeps the generation, so a token read before it still matches."""
    await _put(saver, config("t"), "05")
    read = await _read(saver, "t")
    await _put(saver, _continuing(read, "05"), "03")
    head = await _head(db, "t")
    assert head is not None
    assert head[0] == "03"

    assert await _idle_pass(saver, db, "t") == SweepReport(0, 1, 0, False)
    assert await _head(db, "t") == ("05", head[1])
    assert await _idle_pass(saver, db, "t") == SweepReport(1, 0, 0, False)
    assert await _root_ids(db, "t") == []


async def test_e2_10_only_a_thread_idle_past_the_threshold_is_swept_then_its_run_is_refused(
    saver: _Racing, db: str
) -> None:
    await _put(saver, config("t"), "01")
    running = await _read(saver, "t")

    assert await saver.asweep_expired(timedelta(hours=1)) == SweepReport(0, 0, 0, False)
    assert await saver.asweep_expired(timedelta(0)) == SweepReport(1, 0, 0, False)
    with pytest.raises(ThreadConflictError):
        await _put(saver, running, "02")
    assert await _root_ids(db, "t") == []
    assert await _head(db, "t") is None


async def test_a_thread_written_after_the_sweep_picked_it_is_not_swept(
    saver: _Racing, db: str
) -> None:
    """A retried put refreshes the clock but keeps the generation: only the sweep's idle
    re-check, not its generation check, sees that write."""
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")
    await _put(saver, read, "02")
    await _backdate(db, "t")
    async with paused_before(db, _sql.SWEEP_LOCK_SQL) as (sweeper, arrived, go):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(hours=1)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        await _put(saver, read, "02")
        go.set()
        report = await sweep

    assert report == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await _root_ids(db, "t") == ["01", "02"]


async def test_a_thread_of_writes_only_gets_a_head_row_that_writes_never_refresh(
    saver: _Racing, db: str
) -> None:
    await saver.aput_writes(config("w", "01"), [("m", "v")], "task-1")
    assert await _head(db, "w") == (None, 0)
    await _backdate(db, "w")
    await saver.aput_writes(config("w", "01"), [("m", "v")], "task-2")

    report = await saver.asweep_expired(timedelta(hours=1))

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await _rows(db, "SELECT 1 FROM checkpoint_writes") == []


async def test_a_thread_written_only_in_full_copies_mode_has_a_head_row_and_expires(
    db: str,
) -> None:
    """A saver rolled out with full_copies_only=True writes only upstream's rows, but
    still gives the thread the head row a sweep finds it by."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as plain:
        app = _chat_graph(_Chat).compile(checkpointer=plain)
        await app.ainvoke(_message("hi"), config("t"))
        assert (await _head(db, "t") or (None,))[0] == await _newest_root_id(db, "t")
        assert (await counts(db, "t"))["opc_blob_patch"] == 0
        await _backdate(db, "t")

        report = await plain.asweep_expired(timedelta(hours=1))

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await _head(db, "t") is None


async def test_writes_racing_the_sweep_of_their_thread_still_expire(
    saver: _Racing, db: str
) -> None:
    """The writes are inserted, uncommitted, when the sweep runs: they hold the head row,
    so the sweep skips the thread rather than deleting it under them, and the next sweep
    takes the thread and the writes."""
    await _put(saver, config("t"), "01")
    await install_barrier(db, "checkpoint_writes", "t")
    async with barrier(db) as held:
        writes = asyncio.create_task(
            saver.aput_writes(config("t", "01"), [("m", "v")], "task-1")
        )
        await held.reached()
        # a hang guard, not a latency claim: a sweep that waited would wait on the barrier
        async with asyncio.timeout(30):
            first = await saver.asweep_expired(timedelta(0))
        await held.release()
        await writes

    assert first == SweepReport(swept=0, skipped=1, failed=0, more=False)
    assert await saver.asweep_expired(timedelta(0)) == SweepReport(1, 0, 0, False)

    assert await _rows(db, "SELECT 1 FROM checkpoint_writes") == []


async def _writes(saver: AsyncOpenPostgresCheckpointer, thread: str) -> None:
    await saver.aput_writes(config(thread, "01"), [("m", "v")], "task-1")


async def _subgraph_put(saver: AsyncOpenPostgresCheckpointer, thread: str) -> None:
    await _put(saver, config(thread, checkpoint_ns="child:1"), "02")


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
    await _execute(db, "CREATE SCHEMA sweep_hook")
    await _execute(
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
    saver: _Racing,
    db: str,
    write: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """The write has committed before the sweep reaches the head row, so it leaves no lock
    to skip and no newer row version to re-check. A sweep that deleted in the snapshot it
    had before it locked would miss the write's rows and leave them with no head row,
    where no sweep finds them."""
    await _put(saver, config("t"), "01")
    async with _sweeper_held_before_its_lock(db) as (sweeper, held):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        await held.reached()  # past its snapshot, the head row not yet locked
        await write(saver, "t")  # commits
        await held.release()
        report = await sweep

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await _head(db, "t") is None


@_KEY_SHARE_WRITERS
async def test_a_write_arriving_while_the_sweep_holds_the_head_row_waits_then_still_expires(
    saver: _Racing,
    db: str,
    write: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """Between the sweep's lock and its delete, the write waits on the head row; once the
    sweep has deleted the thread it gives the thread a new head row, so the next sweep
    takes it. Neither can commit between the two statements, so the delete's snapshot
    holds every committed write or the write gets a row of its own."""
    await _put(saver, config("t"), "01")
    async with paused_before(db, _sql.SWEEP_DELETE_SQL) as (sweeper, arrived, go):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()  # the head row is locked
        writing = asyncio.create_task(write(saver, "t"))
        # either writer's statement opens with the switch; the activity view truncates
        await _waits_on_a_lock(db, "opc_patching_off")
        go.set()
        report = await sweep
        await writing

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await _head(db, "t") == (None, 0)
    assert await saver.asweep_expired(timedelta(0)) == SweepReport(1, 0, 0, False)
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
    saver: _Racing,
    db: str,
    delete: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """The put has moved the head and written its checkpoint, uncommitted, when the delete
    starts: the delete waits for it and must then delete what it wrote, or those rows are
    left with no head row, where no sweep finds them."""
    await _put(saver, config("t"), "01")
    read = await _read(saver, "t")
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(_put(saver, read, "02", ["v"]))
        await held.reached()
        deleting = asyncio.create_task(delete(saver, "t"))
        await held.reached(2)  # the delete waits on the put's head row
        await held.release()
        await put
        await deleting

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await _head(db, "t") is None


@_DELETES
async def test_writes_racing_the_delete_of_their_thread_are_deleted_too(
    saver: _Racing,
    db: str,
    delete: Callable[[AsyncOpenPostgresCheckpointer, str], Coroutine[Any, Any, None]],
) -> None:
    """As for a put: the writes hold the head row, uncommitted, when the delete starts."""
    await _put(saver, config("t"), "01")
    await install_barrier(db, "checkpoint_writes", "t")
    async with barrier(db) as held:
        writes = asyncio.create_task(
            saver.aput_writes(config("t", "01"), [("m", "v")], "task-1")
        )
        await held.reached()
        deleting = asyncio.create_task(delete(saver, "t"))
        await held.reached(2)  # the delete waits on the head row the writes hold
        await held.release()
        await writes
        await deleting

    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await _head(db, "t") is None


async def test_a_subgraph_put_after_its_thread_was_swept_still_expires(
    saver: _Racing, db: str
) -> None:
    """Subgraph puts are not fenced (§2.4 item 4), so a run swept under goes on writing
    its subgraph's checkpoints; like its writes, they must leave a head row."""
    await _put(saver, config("t"), "01")
    await saver.asweep_expired(timedelta(0))
    await _put(saver, config("t", checkpoint_ns="child:1"), "02")

    await saver.asweep_expired(timedelta(0))

    assert await _rows(db, "SELECT 1 FROM checkpoints") == []


async def test_a_put_without_a_token_that_waited_on_the_sweep_still_expires(
    saver: _Racing, db: str
) -> None:
    """The put waits on the row the sweep holds; once the sweep deletes the thread, the put
    finds no row to move, so it must create one rather than leave its checkpoint unswept."""
    await _put(saver, config("t"), "01")
    async with await AsyncConnection.connect(db) as sweep:
        await sweep.execute(
            "SELECT 1 FROM opc_thread_head WHERE thread_id = 't' FOR UPDATE"
        )
        put = asyncio.create_task(_put(saver, config("t", "01"), "02"))
        await _waits_on_a_lock(db, "opc_head_seq")
        await sweep.execute("DELETE FROM opc_thread_head WHERE thread_id = 't'")
        await sweep.execute("DELETE FROM checkpoints WHERE thread_id = 't'")
        await sweep.commit()
        await put

    await saver.asweep_expired(timedelta(0))

    assert await _root_ids(db, "t") == []


async def test_writes_that_waited_on_the_sweep_still_expire(
    saver: _Racing, db: str
) -> None:
    """As for a put: the sweep deleted the head row the writes waited on, so the writes
    must give the thread a new one rather than leave themselves unswept."""
    await _put(saver, config("t"), "01")
    async with await AsyncConnection.connect(db) as sweep:
        await sweep.execute(
            "SELECT 1 FROM opc_thread_head WHERE thread_id = 't' FOR UPDATE"
        )
        writes = asyncio.create_task(
            saver.aput_writes(config("t", "01"), [("m", "v")], "task-1")
        )
        await _waits_on_a_lock(db, "checkpoint_writes")
        await sweep.execute("DELETE FROM opc_thread_head WHERE thread_id = 't'")
        await sweep.execute("DELETE FROM checkpoints WHERE thread_id = 't'")
        await sweep.commit()
        await writes

    await saver.asweep_expired(timedelta(0))

    assert await _rows(db, "SELECT 1 FROM checkpoint_writes") == []


async def test_a_sweep_takes_at_most_max_threads_and_says_more_are_waiting(
    saver: _Racing,
) -> None:
    for thread in ("t1", "t2", "t3"):
        await _put(saver, config(thread), "01")

    first = await saver.asweep_expired(timedelta(0), max_threads=2)
    second = await saver.asweep_expired(timedelta(0), max_threads=2)

    assert first == SweepReport(swept=2, skipped=0, failed=0, more=True)
    assert second == SweepReport(swept=1, skipped=0, failed=0, more=False)


@pytest.mark.parametrize("n", [1, 2])
async def test_a_sweep_taking_exactly_max_threads_says_none_are_waiting(
    saver: _Racing, n: int
) -> None:
    for i in range(n):
        await _put(saver, config(f"t{i}"), "01")

    report = await saver.asweep_expired(timedelta(0), max_threads=n)

    assert report == SweepReport(swept=n, skipped=0, failed=0, more=False)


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
            await app.ainvoke(_message(f"turn-{turn} " + "x" * 2000), config("t"))
        head = await ours.aget_tuple(config("t"))
        assert head is not None
        await ours.aput_writes(head.config, [("m", messages(30))], "task-big")
        assert all(n > 0 for n in (await counts(db, "t")).values())
        assert await _rows(
            db,
            """SELECT 1 FROM checkpoint_writes
               WHERE thread_id = 't' AND type LIKE 'opc:%%' LIMIT 1""",
        )  # a pending write this saver compressed
        await _backdate(db, "t")

        report = await ours.asweep_expired(timedelta(hours=1))

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert await counts(db, "t") == dict.fromkeys(TABLES, 0)
    assert await _head(db, "t") is None


async def test_two_sweeps_at_once_sweep_each_thread_exactly_once(
    saver: _Racing, db: str
) -> None:
    """Both pick all ten threads before either locks one: each thread is locked by one
    sweep, and the other skips it."""
    threads = [f"t{i}" for i in range(10)]
    for thread in threads:
        await _put(saver, config(thread), "01")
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
    assert [await _root_ids(db, t) for t in threads] == [[]] * 10
    assert await _rows(db, "SELECT 1 FROM opc_thread_head") == []


@asynccontextmanager
async def _paused_at(
    uri: str, statement: str, nth: int
) -> AsyncGenerator[tuple[AsyncOpenPostgresCheckpointer, asyncio.Event]]:
    """A saver that, about to send ``statement`` for the ``nth`` time, sets the event
    and waits until cancelled."""
    arrived = asyncio.Event()
    sent = 0

    class Pausing(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            nonlocal sent
            if query is statement:
                sent += 1
                if sent == nth:
                    arrived.set()
                    await asyncio.Event().wait()
            return await super().execute(query, *args, **kwargs)

    async with saver_with_cursor(uri, Pausing) as saver:
        yield saver, arrived


async def test_a_sweep_cancelled_at_its_second_thread_leaves_each_thread_whole_or_gone(
    saver: _Racing, db: str
) -> None:
    """Cancelled with the second thread's head row locked, before its delete: the first
    thread is gone with its head row, the others are whole with theirs, and the lock is
    gone with the cancelled transaction."""
    for thread in ("t0", "t1", "t2"):
        await _put(saver, config(thread), "01")
    async with _paused_at(db, _sql.SWEEP_DELETE_SQL, 2) as (sweeper, arrived):
        sweep = asyncio.create_task(sweeper.asweep_expired(timedelta(0)))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        sweep.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sweep

    left = {t: (await _root_ids(db, t), await _head(db, t)) for t in ("t0", "t1", "t2")}
    assert left["t0"] == ([], None)
    assert [(ids, head is not None) for ids, head in (left["t1"], left["t2"])] == [
        (["01"], True),
        (["01"], True),
    ]
    assert await saver.asweep_expired(timedelta(0)) == SweepReport(2, 0, 0, False)


@pytest.mark.parametrize("max_threads", [0, -1, -2])
async def test_a_sweep_refuses_max_threads_below_one(
    saver: _Racing, max_threads: int
) -> None:
    """Below 1 a sweep could never make progress, so a `while report.more` loop would spin."""
    await _put(saver, config("t"), "01")

    with pytest.raises(ValueError, match="max_threads must be at least 1"):
        await saver.asweep_expired(timedelta(0), max_threads=max_threads)


@pytest.mark.parametrize(
    "sqlstate", ["23503", "40001"], ids=["foreign-key", "serialization"]
)
async def test_a_thread_whose_delete_fails_is_counted_and_the_pass_goes_on(
    saver: _Racing, db: str, sqlstate: str
) -> None:
    """The failure is injected at the database, where a patching writer or a concurrent
    transaction would raise it."""
    await _execute(
        db,
        """CREATE FUNCTION test_fail() RETURNS trigger AS $$
           BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = TG_ARGV[0]; END
           $$ LANGUAGE plpgsql""",
    )
    await _execute(
        db,
        sql.SQL(
            """CREATE TRIGGER test_fail BEFORE DELETE ON checkpoints FOR EACH ROW
               WHEN (OLD.thread_id = 'bad') EXECUTE FUNCTION test_fail({})"""
        ).format(sql.Literal(sqlstate)),
    )
    await _put(saver, config("bad"), "01")
    await _put(saver, config("good"), "01")

    report = await saver.asweep_expired(timedelta(0))

    assert report == SweepReport(swept=1, skipped=0, failed=1, more=False)
    assert await _root_ids(db, "bad") == ["01"]
    assert await _root_ids(db, "good") == []


async def test_dry_run_sweep_reports_eligible_and_skipped_without_mutating(
    saver: _Racing, db: str
) -> None:
    """dry_run=True reports the same swept/skipped/more breakdown without deleting rows
    or refreshing a skipped thread's head row."""
    for idx, thread in enumerate(("t1", "t2", "t3")):
        await _put(saver, config(thread), "01")
        await _execute(
            db,
            """UPDATE opc_thread_head
               SET touched_at = now() - make_interval(hours => %s)
               WHERE thread_id = %s""",
            (4 - idx, thread),
        )
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t2", "01"), _checkpoint("02"), META, {})
    head_before = await _head(db, "t2")

    bounded = await saver.asweep_expired(timedelta(0), max_threads=2, dry_run=True)
    assert bounded == SweepReport(swept=1, skipped=1, failed=0, more=True)

    full_preview = await saver.asweep_expired(
        timedelta(0), max_threads=10, dry_run=True
    )
    assert full_preview == SweepReport(swept=2, skipped=1, failed=0, more=False)
    # Nothing was deleted or refreshed.
    assert await _root_ids(db, "t1") == ["01"]
    assert await _root_ids(db, "t2") == ["01", "02"]
    assert await _root_ids(db, "t3") == ["01"]
    assert await _head(db, "t2") == head_before

    actual = await saver.asweep_expired(timedelta(0), max_threads=10)
    assert actual == full_preview
    assert await _root_ids(db, "t1") == []
    assert await _root_ids(db, "t2") == ["01", "02"]
    assert await _root_ids(db, "t3") == []


# ── the ledger migration ────────────────────────────────────────────────────────────────


async def test_setup_on_a_database_upstream_wrote_gives_each_thread_a_head_row_at_its_newest_root(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    threads = [
        r[0]
        for r in await _rows(
            uri,
            """SELECT thread_id FROM checkpoints UNION SELECT thread_id FROM checkpoint_blobs
               UNION SELECT thread_id FROM checkpoint_writes""",
        )
    ]
    expected: dict[str, tuple[str | None, int]] = {}
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        for thread in threads:
            # upstream's own "latest"
            latest = await upstream.aget_tuple(config(thread))
            expected[thread] = (
                latest.config.get("configurable", {})["checkpoint_id"]
                if latest
                else None,
                0,
            )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
        await ours.setup()
    heads = await _rows(uri, "SELECT thread_id, head_id, seq FROM opc_thread_head")

    assert len(threads) >= 4  # the four graph threads, and the corpus's
    assert {r[0]: (r[1], r[2]) for r in heads} == expected
