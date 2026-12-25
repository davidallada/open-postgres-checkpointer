"""The core operations (docs/architecture.md §2) against real Postgres, with upstream's saver as the reference reader.

In full-copies mode our saver writes rows exactly as upstream does, so upstream's
``AsyncPostgresSaver`` can read a database it wrote; where a test compares reads, it compares
ours with upstream's on the same database. ``test_patch_storage.py`` covers the same reads
with patches on.
"""

from __future__ import annotations

import asyncio
import itertools
import operator
from collections import Counter
from datetime import timedelta
from typing import TYPE_CHECKING, Annotated, Any, LiteralString, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import TASKS
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from psycopg import AsyncClientCursor, AsyncConnection, AsyncCursor
from psycopg.errors import InvalidRowCountInLimitClause

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    ThreadConflictError,
    alist_threads,
)
from open_postgres_checkpointer.aio import HEAD_TOKEN_KEY

from ._lifecycle import (
    META,
    TABLES,
    TYPED_FILTERS,
    TYPED_METADATA,
    big_graph,
    config,
    execute,
    fetch,
    messages,
    new_checkpoint,
    rows_read,
    run_turns,
    stored_forms,
)
from .conftest import (
    Statements,
    _Chat,
    _chat_graph,
    _DeltaChat,
    checkpoint_key,
    counted_saver,
    saver_with_cursor,
    without_token,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import BaseCheckpointSaver, ChannelVersions

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


# our saver's list page, read at call time; patched down so a few puts cross pages
_LIST_PAGE_ATTR = "open_postgres_checkpointer.aio._LIST_PAGE_SIZE"


@pytest.fixture
async def upstream(db: str) -> AsyncIterator[AsyncPostgresSaver]:
    """Upstream's saver reading the same database as ``ours_full``."""
    async with AsyncPostgresSaver.from_conn_string(db) as saver:
        yield saver


@pytest.fixture
async def counted(
    db: str,
) -> AsyncIterator[tuple[AsyncOpenPostgresCheckpointer, Statements]]:
    """A saver on the set-up database whose statements are counted; warmed up, patches on."""
    async with counted_saver(db) as pair:
        yield pair


async def _put(
    saver: AsyncOpenPostgresCheckpointer,
    config: RunnableConfig,
    checkpoint_id: str,
    values: dict[str, Any],
    versions: ChannelVersions,
) -> RunnableConfig:
    return await saver.aput(
        config, new_checkpoint(checkpoint_id, values, versions), META, versions
    )


async def _table_rows(uri: str) -> dict[str, list[tuple[Any, ...]]]:
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        checkpoints = await conn.execute("SELECT * FROM checkpoints ORDER BY 1, 2, 3")
        blobs = await conn.execute("SELECT * FROM checkpoint_blobs ORDER BY 1, 2, 3, 4")
        writes = await conn.execute(
            "SELECT * FROM checkpoint_writes ORDER BY 1, 2, 3, 4, 5"
        )
        return {
            "checkpoints": await checkpoints.fetchall(),
            "blobs": await blobs.fetchall(),
            "writes": await writes.fetchall(),
        }


# ── feature 2: one round trip, safe to retry ───────────────────────────────


async def test_each_operation_is_one_statement_but_delete_thread_takes_three(
    counted: tuple[AsyncOpenPostgresCheckpointer, Statements],
) -> None:
    saver, statements = counted
    per_call: list[int] = []

    def counted_call() -> None:
        per_call.append(len(statements.rowcounts))
        statements.rowcounts.clear()

    written = await _put(
        saver, config("t"), "01", {"m": ["a"], "n": 1}, {"m": "1", "n": "1"}
    )
    counted_call()
    await saver.aput_writes(written, [("m", ["b"]), ("__error__", "e")], "task")
    counted_call()
    await saver.aget_tuple(written)
    counted_call()
    _ = [t async for t in saver.alist(config("t"))]
    counted_call()
    await saver.aget_delta_channel_history(config=written, channels=["m"])
    counted_call()
    await saver.adelete_thread("t")
    counted_call()

    # delete_thread deletes the root checkpoints of a thread without a head row, locks the
    # head row, then deletes the rest: one statement would miss a racing writer's rows
    assert per_call == [1, 1, 1, 1, 1, 3]


async def test_empty_put_writes_sends_no_statements_and_creates_no_head_row(
    db: str, counted: tuple[AsyncOpenPostgresCheckpointer, Statements]
) -> None:
    saver, statements = counted
    statements.rowcounts.clear()

    await saver.aput_writes(config("empty-w", "01"), [], "task")

    assert statements.rowcounts == []
    assert await fetch(
        db, "SELECT count(*) FROM opc_thread_head WHERE thread_id = 'empty-w'"
    ) == [(0,)]


async def test_a_retried_put_and_put_writes_change_nothing(
    db: str, ours_full: AsyncOpenPostgresCheckpointer
) -> None:
    checkpoint = new_checkpoint("01", {"m": ["a"]}, {"m": "1"})
    writes = [("m", ["b"]), ("__interrupt__", "i")]
    written = await ours_full.aput(config("t"), checkpoint, META, {"m": "1"})
    await ours_full.aput_writes(written, writes, "task", "~0")
    once = await _table_rows(db)

    await ours_full.aput(config("t"), checkpoint, META, {"m": "1"})
    await ours_full.aput_writes(written, writes, "task", "~0")

    assert await _table_rows(db) == once


# ── feature 3: list pages, and reads each stored value once per page ─────────


async def test_list_pages_match_upstreams_listing_across_threads_and_namespaces(
    ours_full: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_LIST_PAGE_ATTR, 4)
    # The same checkpoint ids in 6 (thread, namespace) pairs: with pages of 4 a boundary
    # falls inside a run of equal ids, which only the tie-breaking cursor gets right (with
    # a pair count that divides the page size, every boundary falls between runs).
    for thread in ("t1", "t2", "t3"):
        for ns in ("", "child:1"):
            for i in range(10):
                await _put(
                    ours_full,
                    config(thread, checkpoint_ns=ns),
                    f"{i:04}",
                    {"m": [i]},
                    {"m": f"{i}"},
                )

    ours_all = [t async for t in ours_full.alist(None)]
    theirs_all = [t async for t in upstream.alist(None)]
    ids = [t.config.get("configurable", {})["checkpoint_id"] for t in ours_all]

    assert len(ours_all) == 60
    assert ids == sorted(ids, reverse=True)
    assert {checkpoint_key(t): without_token(t) for t in ours_all} == {
        checkpoint_key(t): t for t in theirs_all
    }


async def test_list_honours_limit_before_filter_and_id_like_upstream(
    ours_full: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_LIST_PAGE_ATTR, 4)
    for i in range(15):
        cp = new_checkpoint(f"{i:04}", {"m": [i]}, {"m": f"{i}"})
        await ours_full.aput(
            config("t"), cp, {"source": "loop", "step": i % 3}, {"m": f"{i}"}
        )
    cases: list[tuple[RunnableConfig, dict[str, Any]]] = [
        # limits over several pages that do not divide by the page size
        (config("t"), {"limit": 10}),
        (config("t"), {"before": config("t", "0013"), "limit": 9}),
        (config("t"), {"limit": 0}),
        (config("t"), {"limit": 8}),  # exactly two pages
        (config("t"), {"filter": {"step": 1}}),
        (config("t", "0007"), {}),
    ]
    for where, kwargs in cases:
        assert [without_token(t) async for t in ours_full.alist(where, **kwargs)] == [
            t async for t in upstream.alist(where, **kwargs)
        ], (where, kwargs)


async def test_list_with_limit_zero_sends_no_statements(
    counted: tuple[AsyncOpenPostgresCheckpointer, Statements],
) -> None:
    saver, statements = counted
    await _put(saver, config("t"), "01", {"m": [1]}, {"m": "1"})
    statements.rowcounts.clear()

    assert [t async for t in saver.alist(config("t"), limit=0)] == []
    assert [t async for t in saver.alist(None, limit=0)] == []
    assert statements.rowcounts == []


async def test_a_negative_list_limit_fails_in_postgres_as_upstreams_does(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    await _put(ours_full, config("t"), "01", {"m": [1]}, {"m": "1"})

    with pytest.raises(InvalidRowCountInLimitClause):
        _ = [t async for t in upstream.alist(config("t"), limit=-1)]
    with pytest.raises(InvalidRowCountInLimitClause):
        _ = [t async for t in ours_full.alist(config("t"), limit=-1)]


async def test_list_reads_a_value_shared_by_many_checkpoints_once(
    counted: tuple[AsyncOpenPostgresCheckpointer, Statements],
) -> None:
    saver, statements = counted
    for i in range(20):
        # `big` keeps version 1 throughout; `small` changes every checkpoint
        await _put(
            saver,
            config("t"),
            f"{i:02}",
            {"big": ["x" * 1000], "small": [i]},
            {"big": "1", "small": f"{i}"},
        )
    statements.rowcounts.clear()

    listed = [t async for t in saver.alist(config("t"))]

    assert len(listed) == 20
    assert all(t.checkpoint["channel_values"]["big"] == ["x" * 1000] for t in listed)
    # one statement: 20 checkpoint rows + 21 distinct values (not 20 + 40)
    assert statements.rowcounts == [20 + 21]


async def test_list_pages_without_a_namespace_match_one_unpaged_read(
    ours_full: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # two threads, four namespaces each (subgraphs), ids shared across namespaces so page
    # boundaries fall inside runs of equal ids, plus ids only one namespace has
    namespaces = ("", "child:1", "child:2", "outer:a|inner:b")
    for thread in ("t1", "t2"):
        for n, ns in enumerate(namespaces):
            for i in [*range(10), 20 + n]:
                cp = new_checkpoint(f"{i:04}", {"m": [i]}, {"m": f"{i}"})
                await ours_full.aput(
                    config(thread, checkpoint_ns=ns),
                    cp,
                    {"source": "loop", "step": i % 3},
                    {"m": f"{i}"},
                )
    t1: RunnableConfig = {"configurable": {"thread_id": "t1"}}
    cases: list[tuple[RunnableConfig | None, dict[str, Any]]] = [
        (None, {}),
        (None, {"filter": {"step": 1}}),
        (None, {"before": config("t1", "0006"), "limit": 13}),
        (t1, {}),
        (t1, {"filter": {"step": 2}}),
        (t1, {"before": config("t1", "0007")}),
        (t1, {"limit": 9}),
        (t1, {"limit": 8}),  # exactly two pages
        (t1, {"limit": 0}),
        (t1, {"before": config("t1", "0009"), "filter": {"step": 0}, "limit": 5}),
        ({"configurable": {"thread_id": "t1", "checkpoint_id": "0005"}}, {}),
        (config("t1", checkpoint_ns="child:1"), {"limit": 7}),
    ]
    for where, kwargs in cases:
        monkeypatch.setattr(_LIST_PAGE_ATTR, 10_000)
        unpaged = [t async for t in ours_full.alist(where, **kwargs)]
        monkeypatch.setattr(_LIST_PAGE_ATTR, 4)
        paged = [t async for t in ours_full.alist(where, **kwargs)]
        theirs = [t async for t in upstream.alist(where, **kwargs)]

        assert paged == unpaged, (where, kwargs)
        ids = [checkpoint_key(t)[2] for t in paged]
        assert ids == sorted(ids, reverse=True), (where, kwargs)
        if "limit" not in kwargs:  # upstream's limit cuts a run of equal ids anywhere
            # upstream orders only by checkpoint_id, so ties compare as a set
            assert {checkpoint_key(t): without_token(t) for t in paged} == {
                checkpoint_key(t): t for t in theirs
            }, (where, kwargs)
            assert len(paged) == len(theirs), (where, kwargs)


async def test_list_without_a_namespace_reads_each_row_a_bounded_number_of_times(
    db: str,
    ours_full: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No index orders a thread's checkpoints across namespaces, so a listing that pages
    with a keyset cursor re-reads every row below the cursor on every page."""
    page, per_ns = 10, 200
    table_rows = 6 * per_ns
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for thread in ("t", "other"):
            for ns in ("", "child:1", "child:2"):
                await conn.execute(
                    """
                    INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id,
                                             checkpoint, metadata)
                    SELECT %(thread)s, %(ns)s, lpad(i::text, 10, '0'),
                           jsonb_build_object('v', 4, 'id', lpad(i::text, 10, '0'),
                               'ts', '', 'channel_values', '{}'::jsonb,
                               'channel_versions', '{}'::jsonb,
                               'versions_seen', '{}'::jsonb),
                           '{}'::jsonb
                    FROM generate_series(1, %(n)s) i
                    """,
                    {"thread": thread, "ns": ns, "n": per_ns},
                )
        await conn.execute("VACUUM ANALYZE checkpoints")

    sent: list[tuple[LiteralString, dict[str, Any]]] = []

    class Recording(AsyncCursor[Any]):
        async def execute(self, query: Any, params: Any = None, **kw: Any) -> Any:
            sent.append((query, params))
            return await super().execute(query, params, **kw)

    monkeypatch.setattr(_LIST_PAGE_ATTR, page)
    async with (
        saver_with_cursor(db, Recording) as saver,
        await AsyncConnection.connect(db, autocommit=True) as plain,
    ):
        await saver.adelete_thread("warm-up")  # pays the one-time head check
        shapes: list[tuple[RunnableConfig | None, int]] = [
            ({"configurable": {"thread_id": "t"}}, 3 * per_ns),
            (None, table_rows),
        ]
        for where, rows in shapes:
            sent.clear()
            listed = [t async for t in saver.alist(where)]
            assert len(listed) == rows
            read = 0
            for query, params in sent:
                async with AsyncClientCursor(plain) as cur:
                    await cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + query, params)
                    explained = await cur.fetchone()
                assert explained is not None
                read += rows_read(explained[0][0]["Plan"], "checkpoints")
            # one pass for the keys and one probe per row listed; paging with the
            # cursor reads about rows * rows / (2 * page): 32,680 for the thread.
            # The pass may read the whole table: another session's snapshot keeps VACUUM from
            # marking pages all-visible, and the planner then takes a sequential scan
            assert read <= table_rows + rows, (where, read)


# ── feature 4: delta history along the real parent chain ────────────────────


async def test_delta_history_follows_the_parent_chain_and_skips_a_fork(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    # As a DeltaChannel does: a value stored at c1 (`a` inline, `b` as a blob), then only
    # new versions with no stored value, the updates kept as writes.
    root = config("t")
    c1 = await _put(
        ours_full, root, "01", {"a": 5, "b": ["seed"]}, {"a": "1", "b": "1"}
    )
    c2 = await _put(ours_full, c1, "02", {}, {"a": "2", "b": "2"})
    await ours_full.aput_writes(c2, [("a", 1), ("b", ["x"]), ("c", "c1")], "t1", "~0")
    c3 = await _put(ours_full, c2, "03", {}, {"a": "3", "b": "3"})
    await ours_full.aput_writes(c3, [("a", 3)], "tA", "~1")
    await ours_full.aput_writes(c3, [("a", 2)], "tB", "~0")
    fork = await _put(ours_full, c2, "03b", {}, {"a": "3", "b": "3"})
    await ours_full.aput_writes(fork, [("a", 99)], "tF", "~0")
    c4 = await _put(ours_full, c3, "04", {}, {"a": "4", "b": "4"})
    await ours_full.aput_writes(
        c4, [("a", 100)], "tT", "~0"
    )  # the target's own: pending
    channels = ["a", "b", "c", "missing"]

    history = await ours_full.aget_delta_channel_history(config=c4, channels=channels)

    assert history == {
        "a": {"writes": [("t1", "a", 1), ("tB", "a", 2), ("tA", "a", 3)], "seed": 5},
        "b": {"writes": [("t1", "b", ["x"])], "seed": ["seed"]},
        "c": {"writes": [("t1", "c", "c1")]},
        "missing": {"writes": []},
    }
    for target in (c1, c2, c3, fork, c4, root, config("absent", "01")):
        assert await ours_full.aget_delta_channel_history(
            config=target, channels=channels
        ) == await upstream.aget_delta_channel_history(config=target, channels=channels)


async def test_delta_history_stops_at_an_ancestor_newer_than_the_target_like_upstream(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    # c1 names c3 as its parent before c3 exists (a thread deleted and written again
    # reuses ids this way): c3 -> c2 -> c1 -> c3 is a loop
    c1 = await _put(ours_full, config("t", "03"), "01", {}, {"a": "1"})
    c2 = await _put(ours_full, c1, "02", {}, {"a": "2"})
    await ours_full.aput_writes(c2, [("a", 2)], "t2")
    c3 = await _put(ours_full, c2, "03", {}, {"a": "3"})
    await ours_full.aput_writes(c3, [("a", 3)], "t3")
    c4 = await _put(ours_full, c3, "04", {}, {"a": "4"})

    # from c2 the walk reaches c1, whose parent c3 is newer than c2: it stops there
    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        from_c2 = await ours_full.aget_delta_channel_history(config=c2, channels=["a"])
    assert from_c2 == await upstream.aget_delta_channel_history(
        config=c2, channels=["a"]
    )
    # from c4 every ancestor is older, and the loop comes back to c3: upstream's walk
    # never returns here; ours ends at the loop
    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        history = await ours_full.aget_delta_channel_history(config=c4, channels=["a"])
    assert history == {"a": {"writes": [("t2", "a", 2), ("t3", "a", 3)]}}


async def test_delta_history_reads_each_checkpoint_of_a_loop_once(
    ours_full: AsyncOpenPostgresCheckpointer,
) -> None:
    # c1 names c2 as its parent before c2 exists: c2 -> c1 -> c2, a loop through every
    # checkpoint of the thread, back to the target itself
    c1 = await _put(ours_full, config("t", "02"), "01", {}, {"a": "1"})
    await ours_full.aput_writes(c1, [("a", 1)], "t1")
    c2 = await _put(ours_full, c1, "02", {}, {"a": "2"})
    await ours_full.aput_writes(c2, [("a", 2)], "t2")  # the target's own: pending

    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        history = await ours_full.aget_delta_channel_history(config=c2, channels=["a"])

    # upstream's walk never returns here; ours ends at the loop, before c2 comes round
    assert history == {"a": {"writes": [("t1", "a", 1)]}}


@pytest.mark.parametrize(
    "way",
    [
        pytest.param(["3", "1", "2", "3"], id="back to the start"),
        # not even back to the first checkpoint that was newer than its child, 2
        pytest.param(["5", "1", "2", "3", "4", "3"], id="between later checkpoints"),
        pytest.param(["5", "1", "3", "2", "4", "1"], id="with two newer parents"),
    ],
)
async def test_a_loop_of_parents_ends_and_finds_no_value_at_the_start(
    ours_full: AsyncOpenPostgresCheckpointer, way: list[str]
) -> None:
    start = way[0]
    for child, parent in dict(itertools.pairwise(way)).items():
        values = {"a": 5} if child == start else {}
        await _put(ours_full, config("t", parent), child, values, {"a": child})

    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        history = await ours_full.aget_delta_channel_history(
            config=config("t", start), channels=["a"]
        )

    # a history is what came before the start
    assert history == {"a": {"writes": []}}


async def test_an_inline_value_without_a_version_stops_the_walk_but_seeds_nothing(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    # upstream's rule (base.py:671, 756): the walk ends at c1, and no seed is returned
    c1 = await _put(ours_full, config("t"), "01", {"a": 5}, {})
    c2 = await _put(ours_full, c1, "02", {}, {"a": "2"})
    await ours_full.aput_writes(c2, [("a", 1)], "t1", "~0")
    c3 = await _put(ours_full, c2, "03", {}, {"a": "3"})

    history = await ours_full.aget_delta_channel_history(config=c3, channels=["a"])

    assert history == {"a": {"writes": [("t1", "a", 1)]}}
    assert history == await upstream.aget_delta_channel_history(
        config=c3, channels=["a"]
    )


async def test_delta_history_walks_past_an_empty_stored_value_like_upstream(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver, db: str
) -> None:
    """Older upstream versions stored an ``empty`` row for a channel with a version and no
    value; it is no seed, so the walk goes on to the value behind it."""
    c1 = await _put(ours_full, config("t"), "01", {"a": ["seed"]}, {"a": "1"})
    await ours_full.aput_writes(c1, [("a", "w1")], "t1")
    c2 = await _put(ours_full, c1, "02", {}, {"a": "2"})
    await execute(
        db,
        """INSERT INTO checkpoint_blobs
           (thread_id, checkpoint_ns, channel, version, type)
           VALUES ('t', '', 'a', '2', 'empty')""",
    )
    await ours_full.aput_writes(c2, [("a", "w2")], "t2")
    c3 = await _put(ours_full, c2, "03", {}, {"a": "3"})

    history = await ours_full.aget_delta_channel_history(config=c3, channels=["a"])

    assert history == {
        "a": {"writes": [("t1", "a", "w1"), ("t2", "a", "w2")], "seed": ["seed"]}
    }
    assert history == await upstream.aget_delta_channel_history(
        config=c3, channels=["a"]
    )


async def test_a_forked_delta_channel_graph_reads_back_as_through_upstream(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    app = _chat_graph(_DeltaChat).compile(checkpointer=ours_full)
    thread = config("fork")
    for turn in range(4):
        await app.ainvoke(
            {"messages": [{"role": "user", "content": f"t{turn}"}]}, thread
        )
    older = [s async for s in app.aget_state_history(thread)][3].config
    forked = await app.aupdate_state(
        older, {"messages": [{"role": "user", "content": "f"}]}
    )
    await app.ainvoke({"messages": [{"role": "user", "content": "after"}]}, forked)
    via_upstream = _chat_graph(_DeltaChat).compile(checkpointer=upstream)

    configs = [t.config async for t in ours_full.alist(thread)]
    parents = [t.parent_config async for t in ours_full.alist(thread)]

    # a fork: two checkpoints share a parent
    assert len({repr(p) for p in parents if p}) < len([p for p in parents if p])
    for c in configs:
        assert await ours_full.aget_delta_channel_history(
            config=c, channels=["messages"]
        ) == await upstream.aget_delta_channel_history(config=c, channels=["messages"])
        assert without_token(await app.aget_state(c)) == await via_upstream.aget_state(
            c
        )


# ── reads of rows only older upstream versions wrote ─────────────────────────


async def test_a_v4_checkpoint_does_not_read_its_parents_sends_as_its_own(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    """Since format v4 the sends are a stored channel; the parent's writes are done."""
    parent = await _put(ours_full, config("t"), "01", {"m": ["a"]}, {"m": "1"})
    await ours_full.aput_writes(parent, [(TASKS, "send")], "task")
    child = await _put(ours_full, parent, "02", {}, {"m": "1"})

    got, theirs = await ours_full.aget_tuple(child), await upstream.aget_tuple(child)

    assert got is not None
    assert theirs is not None
    assert got.checkpoint == theirs.checkpoint
    assert TASKS not in got.checkpoint["channel_values"]


async def test_a_pre_v4_checkpoint_reads_its_parents_pending_sends_like_upstream(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    parent = await _put(ours_full, config("t"), "01", {"m": ["a"]}, {"m": "1"})
    # by task path, which here is not the order of the task ids
    await ours_full.aput_writes(parent, [(TASKS, "send-b")], "ta", "~1")
    await ours_full.aput_writes(parent, [(TASKS, "send-a")], "tb", "~0")
    await ours_full.aput_writes(parent, [("m", ["not a send"])], "tc")
    # `__pregel_tasks` gets the highest version, so two channels with different ones
    old = new_checkpoint("02", {}, {"m": "1", "n": "2"})
    old["v"] = 3
    child = await ours_full.aput(parent, old, META, {})

    ours_tuple = await ours_full.aget_tuple(child)

    assert ours_tuple is not None
    assert ours_tuple.checkpoint["channel_values"][TASKS] == ["send-a", "send-b"]
    assert without_token(ours_tuple) == await upstream.aget_tuple(child)
    assert [without_token(t) async for t in ours_full.alist(config("t"))] == [
        t async for t in upstream.alist(config("t"))
    ]


# ── a parallel step that stops part-way resumes from its saved writes ─────────


class _Boom(Exception):
    """The failing sibling's error."""


def _append(state: list[str], writes: Sequence[list[str]]) -> list[str]:
    return [*state, *(x for w in writes for x in w)]


class _FanOut(TypedDict):
    out: Annotated[list[str], operator.add]


class _DeltaFanOut(TypedDict):
    out: Annotated[list[str], DeltaChannel(_append)]


def _fan_out(delta: bool, calls: Counter[str], stop: str) -> Any:
    """Three siblings in one step; ``c`` stops (raises or interrupts) on its first call,
    once ``a`` and ``b`` have finished, so their writes are the step's saved ones."""

    def finished(name: str) -> Any:
        async def node(state: dict[str, Any]) -> dict[str, list[str]]:
            calls[name] += 1
            return {"out": [name]}

        return node

    async def c(state: dict[str, Any]) -> dict[str, list[str]]:
        calls["c"] += 1
        if calls["c"] == 1:
            async with asyncio.timeout(30):  # a hang guard, not a latency claim
                while calls["a"] < 1 or calls["b"] < 1:
                    await asyncio.sleep(0)
            for _ in range(20):  # let the runner commit the siblings' writes
                await asyncio.sleep(0)
            if stop == "error":
                raise _Boom
        answer = interrupt("go on?") if stop == "interrupt" else "retried"
        return {"out": [f"c-{answer}"]}

    g: Any = StateGraph(_DeltaFanOut if delta else _FanOut)
    for name in ("a", "b"):
        g.add_node(name, finished(name))
        g.add_edge(START, name)
        g.add_edge(name, END)
    g.add_node("c", c)
    g.add_edge(START, "c")
    g.add_edge("c", END)
    return g


async def _stop_and_resume(
    checkpointer: BaseCheckpointSaver[Any], delta: bool, stop: str
) -> tuple[Counter[str], dict[str, Any], list[tuple[str, Any]]]:
    """Run the fan-out until ``c`` stops, then resume it: the calls each node took, the
    final values, and the writes saved against the step's checkpoint when it stopped."""
    calls: Counter[str] = Counter()
    app = _fan_out(delta, calls, stop).compile(checkpointer=checkpointer)
    thread = config("fan")
    if stop == "error":
        with pytest.raises(_Boom):
            await app.ainvoke({"out": []}, thread)
    else:
        await app.ainvoke({"out": []}, thread)
    stopped = await checkpointer.aget_tuple(thread)
    assert stopped is not None
    saved = [(channel, value) for _, channel, value in stopped.pending_writes or ()]
    await app.ainvoke(None if stop == "error" else Command(resume="ok"), thread)
    return calls, (await app.aget_state(thread)).values, saved


@pytest.mark.parametrize("stop", ["error", "interrupt"])
@pytest.mark.parametrize("delta", [False, True], ids=["plain", "delta"])
async def test_a_failed_parallel_step_resumes_without_rerunning_finished_siblings(
    saver: AsyncOpenPostgresCheckpointer, delta: bool, stop: str
) -> None:
    calls, values, saved = await _stop_and_resume(saver, delta, stop)
    _, in_memory, _ = await _stop_and_resume(InMemorySaver(), delta, stop)

    assert calls == {"a": 1, "b": 1, "c": 2}
    assert values == in_memory
    resumed = {"error": "c-retried", "interrupt": "c-ok"}[stop]
    assert sorted(values["out"]) == ["a", "b", resumed]
    assert ("out", ["a"]) in saved
    assert ("out", ["b"]) in saved
    assert ("__error__" if stop == "error" else "__interrupt__") in {
        c for c, _ in saved
    }


# ── odd strings and typed metadata ───────────────────────────────────────────


# Thread ids a caller might pass: emoji, right-to-left text, LIKE's wildcards, a quote and
# a backslash, LangGraph's namespace separators, surrounding spaces, the empty id, and one
# accented letter composed and decomposed (two different ids). No NUL: Postgres text
# refuses it.
_ODD_THREADS = (
    "emoji-😀🧵",
    "rtl-שלום-مرحبا",
    "pct%_under",
    "q'uote\\back",
    "colon:pipe|semi;",
    " spaced ",
    "",
    "café",
    "café",
)


# A subgraph call's namespace is `node:task`; a node name holds no `|` or `:`
# (LangGraph's NS_SEP and NS_END), the rest may be anything
_ODD_NS = "nödé😀%_'\\:task-ü"


_ODD_META: dict[str, Any] = {
    "ключ": "значение",
    "emoji😀": "🎉",
    "q'uote": "back\\slash",
    "rtl": "שלום",
}


def _odd_checkpoint(checkpoint_id: str) -> Any:
    return new_checkpoint(
        checkpoint_id, {"m": [checkpoint_id, "ü😀"]}, {"m": checkpoint_id}
    )


async def test_unicode_and_odd_strings_round_trip_through_every_operation(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    meta: Any = {**META, **_ODD_META}
    for thread in _ODD_THREADS:
        await saver.aput(config(thread), _odd_checkpoint("01"), meta, {"m": "01"})
        read = await saver.aget_tuple(config(thread))
        assert read is not None
        assert {k: read.metadata.get(k) for k in _ODD_META} == _ODD_META
        assert read.config.get("configurable", {})["thread_id"] == thread
        # the read's token admits the put that continues from it ...
        await saver.aput(read.config, _odd_checkpoint("02"), meta, {"m": "02"})
        # ... and refuses a second put from the same read, the head having moved
        with pytest.raises(ThreadConflictError):
            await saver.aput(read.config, _odd_checkpoint("02b"), meta, {"m": "02b"})
        await saver.aput(
            config(thread, checkpoint_ns=_ODD_NS),
            _odd_checkpoint("03"),
            {**meta, "parents": {"": "02"}},  # pyright: ignore[reportArgumentType]
            {"m": "03"},
        )

        listed = [t async for t in saver.alist({"configurable": {"thread_id": thread}})]
        assert [checkpoint_key(t) for t in listed] == [
            (thread, _ODD_NS, "03"),
            (thread, "", "02"),
            (thread, "", "01"),
        ]
        assert [t.checkpoint["channel_values"]["m"] for t in listed] == [
            ["03", "ü😀"],
            ["02", "ü😀"],
            ["01", "ü😀"],
        ]
        # a subgraph namespace is not fenced: its configs carry no token
        assert HEAD_TOKEN_KEY not in listed[0].config.get("configurable", {})
        assert [
            checkpoint_key(t)
            async for t in saver.alist(config(thread), filter={"ключ": "значение"})
        ] == [(thread, "", "02"), (thread, "", "01")]

    # every thread's latest root checkpoint has id 02: pages break the ties by thread id
    unpaged = [i.config async for i in alist_threads(saver)]
    paged: list[RunnableConfig] = []
    before: RunnableConfig | None = None
    while page := [
        i.config async for i in alist_threads(saver, before=before, limit=1)
    ]:
        paged += page
        before = page[-1]
    assert paged == unpaged
    assert sorted(c.get("configurable", {})["thread_id"] for c in paged) == sorted(
        _ODD_THREADS
    )

    for thread in _ODD_THREADS:
        await saver.acopy_thread(thread, f"{thread}→copy")
        source = [
            without_token(t)
            async for t in saver.alist({"configurable": {"thread_id": thread}})
        ]
        copied = [
            without_token(t)
            async for t in saver.alist(
                {"configurable": {"thread_id": f"{thread}→copy"}}
            )
        ]
        assert [(t.checkpoint, t.metadata) for t in copied] == [
            (t.checkpoint, t.metadata) for t in source
        ]

    report = await saver.asweep_expired(timedelta(0))
    assert report.swept == 2 * len(_ODD_THREADS)
    assert [t async for t in saver.alist(None)] == []


async def _put_typed(saver: BaseCheckpointSaver[Any], thread: str) -> None:
    for i, extra in enumerate(TYPED_METADATA):
        cp = new_checkpoint(f"{i:02}", {}, {})
        meta: Any = {**META, **extra}
        await saver.aput(config(thread), cp, meta, {})


async def test_typed_metadata_filters_match_upstream(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    await _put_typed(ours_full, "ours")
    await _put_typed(upstream, "theirs")

    matched: list[list[str]] = []
    for f in TYPED_FILTERS:
        ours = [
            without_token(t) async for t in ours_full.alist(config("ours"), filter=f)
        ]
        assert ours == [t async for t in upstream.alist(config("ours"), filter=f)], f
        # and the rows upstream wrote match the same checkpoints
        theirs = [
            checkpoint_key(t)[2]
            async for t in ours_full.alist(config("theirs"), filter=f)
        ]
        assert theirs == [checkpoint_key(t)[2] for t in ours], f
        matched.append(theirs)

    # the filters split the checkpoints: neither all nor none match most of them
    assert sum(0 < len(m) < len(TYPED_METADATA) for m in matched) >= 8
    assert matched[TYPED_FILTERS.index({"f": True})] == ["01"]
    assert matched[TYPED_FILTERS.index({"n": 1})] == ["01", "00"]


# ── reads that find nothing, and list's bounds ───────────────────────────────


async def test_reads_of_a_missing_thread_checkpoint_or_namespace_find_nothing_like_upstream(
    ours_full: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    await _put(ours_full, config("t"), "01", {"m": [1]}, {"m": "1"})
    misses: list[RunnableConfig] = [
        config("absent"),
        config("t", "02"),
        config("t", checkpoint_ns="child:1"),
        config("t", "01", checkpoint_ns="child:1"),
    ]
    for miss in misses:
        assert await ours_full.aget_tuple(miss) is None, miss
        assert await upstream.aget_tuple(miss) is None, miss
        assert [t async for t in ours_full.alist(miss)] == [], miss
        assert [t async for t in upstream.alist(miss)] == [], miss


async def test_list_before_and_limit_at_their_bounds_match_upstream(
    ours_full: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_LIST_PAGE_ATTR, 4)
    for i in range(1, 9):  # 8: exactly two pages
        await _put(ours_full, config("t"), f"{i:02}", {"m": [i]}, {"m": f"{i}"})
    cases: list[dict[str, Any]] = [
        {"limit": 1},
        {"limit": 4},  # one page exactly
        {"limit": 5},  # one past a page
        {"limit": 8},  # every checkpoint
        {"limit": 9},  # more than there are
        {"before": config("t", "08")},  # the newest: all but it
        {"before": config("t", "01")},  # the oldest: nothing
        {"before": config("t", "045")},  # an id between two
        {"before": config("t", "99")},  # past the newest: all
        {"before": config("t", "05"), "limit": 4},
        {"filter": {}},
    ]
    for kwargs in cases:
        ours = [without_token(t) async for t in ours_full.alist(config("t"), **kwargs)]
        theirs = [t async for t in upstream.alist(config("t"), **kwargs)]
        assert ours == theirs, kwargs
    assert len([t async for t in ours_full.alist(config("t"), limit=9)]) == 8


async def test_a_put_with_hundreds_of_channels_is_one_statement(
    db: str, full_copies: bool
) -> None:
    """Every channel's value goes in the put's one statement, the warm child's patches
    included: its bases are the parent's, held since the parent's put."""
    stored = {f"ch{i:03}": messages(8) for i in range(300)}
    inline = {f"n{i:03}": i for i in range(100)}
    grown = {k: messages(9) for k in stored}
    versions1: dict[str, str | int | float] = dict.fromkeys([*stored, *inline], "1")
    versions2: dict[str, str | int | float] = dict.fromkeys(stored, "2")
    async with counted_saver(db) as (saver, statements):
        if full_copies:
            saver.full_copies_only = True
        parent = await _put(saver, config("t"), "01", {**stored, **inline}, versions1)
        child = await _put(saver, parent, "02", {**grown, **inline}, versions2)
        per_put = list(statements.rowcounts)
        read_parent = await saver.aget_tuple(parent)
        read_child = await saver.aget_tuple(child)

    assert len(per_put) == 2
    assert read_parent is not None
    assert read_child is not None
    assert read_parent.checkpoint["channel_values"] == {**stored, **inline}
    assert read_child.checkpoint["channel_values"] == {**grown, **inline}
    assert await fetch(
        db, "SELECT count(*) FROM opc_blob_patch WHERE thread_id = 't'"
    ) == [(0 if full_copies else 300,)]


#: :data:`TABLES` and our head rows: every table a thread has rows in.
_TABLES = (*TABLES, "opc_thread_head")


async def _rows_per_thread(uri: str) -> dict[tuple[str, str], int]:
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        counts: dict[tuple[str, str], int] = {}
        for table in _TABLES:
            cur = await conn.execute(
                f"SELECT thread_id, count(*) FROM {table} GROUP BY thread_id"  # noqa: S608
            )
            counts.update({(table, t): n for t, n in await cur.fetchall()})
        return counts


async def test_delete_thread_removes_that_thread_from_every_table_and_nothing_else(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.setup()
        # threads we write have rows in our own tables too: a head, and patches
        for thread in ("ours-gone", "ours-kept"):
            await run_turns(
                big_graph(delta=False).compile(checkpointer=saver), thread, 3
            )
    before = await _rows_per_thread(uri)
    assert all(before.get((table, "ours-gone"), 0) > 0 for table in _TABLES)
    assert all(before.get((table, "seed-plain"), 0) > 0 for table in _TABLES[:3])

    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.adelete_thread("seed-plain")
        await saver.adelete_thread("ours-gone")

    gone = {"seed-plain", "ours-gone"}
    expected = {k: n for k, n in before.items() if k[1] not in gone}
    assert await _rows_per_thread(uri) == expected


# ── full-copies mode (ADR-0009) ───────────────────────────────────────────────


@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_upstream_reads_every_checkpoint_a_full_copies_saver_wrote(
    db: str, schema: type[Any]
) -> None:
    config: RunnableConfig = {"configurable": {"thread_id": "g"}}
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=True
        ) as saver,
        AsyncPostgresSaver.from_conn_string(db) as upstream,
    ):
        app = _chat_graph(schema).compile(checkpointer=saver)
        for turn in range(6):
            await app.ainvoke(
                {
                    "messages": [
                        {"role": "user", "content": f"turn-{turn} " + "x" * 400}
                    ]
                },
                config,
            )
        ours_listed = [without_token(t) async for t in saver.alist(None)]
        upstream_listed = [t async for t in upstream.alist(None)]
        via_upstream = _chat_graph(schema).compile(checkpointer=upstream)
        ours_states = [s.values async for s in app.aget_state_history(config)]
        upstream_states = [
            s.values async for s in via_upstream.aget_state_history(config)
        ]

    assert len(upstream_listed) >= 18
    assert upstream_listed == ours_listed
    assert upstream_states == ours_states
    assert {t for _, t, _ in await stored_forms(db, "g")} == {"msgpack"}
