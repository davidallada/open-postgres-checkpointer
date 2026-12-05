"""The core operations (docs/architecture.md §2) against real Postgres, with upstream's saver as the reference reader.

In full-copies mode our saver writes rows exactly as upstream does, so upstream's
``AsyncPostgresSaver`` can read a database it wrote; where a test compares reads, it compares
ours with upstream's on the same database. ``test_patch_storage.py`` covers the same reads
with patches on.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import TASKS
from psycopg import AsyncClientCursor, AsyncConnection, AsyncCursor
from psycopg.errors import InvalidRowCountInLimitClause

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

from ._lifecycle import META, config, new_checkpoint
from .conftest import (
    Statements,
    _chat_graph,
    _DeltaChat,
    checkpoint_key,
    counted_saver,
    saver_with_cursor,
    without_token,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import ChannelVersions

pytestmark = pytest.mark.integration

# our saver's list page, read at call time; patched down so a few puts cross pages
_LIST_PAGE_ATTR = "open_postgres_checkpointer.aio._LIST_PAGE_SIZE"


@pytest.fixture
async def ours_full_copies(
    fresh_db: str,
) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    """Full copies only: these tests compare our reads with upstream's of the same rows."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        fresh_db, full_copies_only=True
    ) as saver:
        await saver.setup()
        yield saver


@pytest.fixture
async def upstream(fresh_db: str) -> AsyncIterator[AsyncPostgresSaver]:
    """Upstream's saver reading the same database as ``ours_full_copies``."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as saver:
        yield saver


@pytest.fixture
async def counted(
    fresh_db: str, ours_full_copies: AsyncOpenPostgresCheckpointer
) -> AsyncIterator[tuple[AsyncOpenPostgresCheckpointer, Statements]]:
    """A second saver on the set-up database whose statements are counted; warmed up. Its
    patches are on: it takes ``ours_full_copies`` only for the database's setup()."""
    async with counted_saver(fresh_db) as pair:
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


async def test_each_operation_is_one_statement(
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

    # delete_thread locks the head row, then deletes: one statement would miss a racing
    # writer's rows
    assert per_call == [1, 1, 1, 1, 1, 2]


async def test_empty_put_writes_sends_no_statements_and_creates_no_head_row(
    db: str, counted: tuple[AsyncOpenPostgresCheckpointer, Statements]
) -> None:
    saver, statements = counted
    statements.rowcounts.clear()

    await saver.aput_writes(config("empty-w", "01"), [], "task")

    assert statements.rowcounts == []
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT count(*) FROM opc_thread_head WHERE thread_id = 'empty-w'"
        )
        assert await cur.fetchone() == (0,)


async def test_a_retried_put_and_put_writes_change_nothing(
    fresh_db: str, ours_full_copies: AsyncOpenPostgresCheckpointer
) -> None:
    checkpoint = new_checkpoint("01", {"m": ["a"]}, {"m": "1"})
    writes = [("m", ["b"]), ("__interrupt__", "i")]
    written = await ours_full_copies.aput(config("t"), checkpoint, META, {"m": "1"})
    await ours_full_copies.aput_writes(written, writes, "task", "~0")
    once = await _table_rows(fresh_db)

    await ours_full_copies.aput(config("t"), checkpoint, META, {"m": "1"})
    await ours_full_copies.aput_writes(written, writes, "task", "~0")

    assert await _table_rows(fresh_db) == once


# ── feature 3: list pages, and reads each stored value once per page ─────────


async def test_list_pages_match_upstreams_listing_across_threads_and_namespaces(
    ours_full_copies: AsyncOpenPostgresCheckpointer,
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
                    ours_full_copies,
                    config(thread, checkpoint_ns=ns),
                    f"{i:04}",
                    {"m": [i]},
                    {"m": f"{i}"},
                )

    ours_all = [t async for t in ours_full_copies.alist(None)]
    theirs_all = [t async for t in upstream.alist(None)]
    ids = [t.config.get("configurable", {})["checkpoint_id"] for t in ours_all]

    assert len(ours_all) == 60
    assert ids == sorted(ids, reverse=True)
    assert {checkpoint_key(t): without_token(t) for t in ours_all} == {
        checkpoint_key(t): t for t in theirs_all
    }


async def test_list_honours_limit_before_filter_and_id_like_upstream(
    ours_full_copies: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_LIST_PAGE_ATTR, 4)
    for i in range(15):
        cp = new_checkpoint(f"{i:04}", {"m": [i]}, {"m": f"{i}"})
        await ours_full_copies.aput(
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
        assert [
            without_token(t) async for t in ours_full_copies.alist(where, **kwargs)
        ] == [t async for t in upstream.alist(where, **kwargs)], (where, kwargs)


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
    ours_full_copies: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    await _put(ours_full_copies, config("t"), "01", {"m": [1]}, {"m": "1"})

    with pytest.raises(InvalidRowCountInLimitClause):
        _ = [t async for t in upstream.alist(config("t"), limit=-1)]
    with pytest.raises(InvalidRowCountInLimitClause):
        _ = [t async for t in ours_full_copies.alist(config("t"), limit=-1)]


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
    ours_full_copies: AsyncOpenPostgresCheckpointer,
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
                await ours_full_copies.aput(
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
        unpaged = [t async for t in ours_full_copies.alist(where, **kwargs)]
        monkeypatch.setattr(_LIST_PAGE_ATTR, 4)
        paged = [t async for t in ours_full_copies.alist(where, **kwargs)]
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
    fresh_db: str,
    ours_full_copies: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No index orders a thread's checkpoints across namespaces, so a listing that pages
    with a keyset cursor re-reads every row below the cursor on every page."""
    page, per_ns = 10, 200
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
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
        saver_with_cursor(fresh_db, Recording) as saver,
        await AsyncConnection.connect(fresh_db, autocommit=True) as plain,
    ):
        await saver.adelete_thread("warm-up")  # pays the one-time head check
        shapes: list[tuple[RunnableConfig | None, int]] = [
            ({"configurable": {"thread_id": "t"}}, 3 * per_ns),
            (None, 6 * per_ns),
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
                read += _checkpoint_rows_read(explained[0][0]["Plan"])
            # one pass for the keys and one probe per row listed; paging with the
            # cursor reads about rows * rows / (2 * page): 32,680 for the thread
            assert read <= 2 * rows, (where, read)


def _checkpoint_rows_read(plan: dict[str, Any]) -> int:
    """Rows the plan's scans of ``checkpoints`` read: returned or removed by a filter."""
    own = 0
    if plan.get("Relation Name") == "checkpoints":
        own = (plan["Actual Rows"] + plan.get("Rows Removed by Filter", 0)) * plan[
            "Actual Loops"
        ]
    return own + sum(_checkpoint_rows_read(p) for p in plan.get("Plans", []))


# ── feature 4: delta history along the real parent chain ────────────────────


async def test_delta_history_follows_the_parent_chain_and_skips_a_fork(
    ours_full_copies: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    # As a DeltaChannel does: a value stored at c1 (`a` inline, `b` as a blob), then only
    # new versions with no stored value, the updates kept as writes.
    root = config("t")
    c1 = await _put(
        ours_full_copies, root, "01", {"a": 5, "b": ["seed"]}, {"a": "1", "b": "1"}
    )
    c2 = await _put(ours_full_copies, c1, "02", {}, {"a": "2", "b": "2"})
    await ours_full_copies.aput_writes(
        c2, [("a", 1), ("b", ["x"]), ("c", "c1")], "t1", "~0"
    )
    c3 = await _put(ours_full_copies, c2, "03", {}, {"a": "3", "b": "3"})
    await ours_full_copies.aput_writes(c3, [("a", 3)], "tA", "~1")
    await ours_full_copies.aput_writes(c3, [("a", 2)], "tB", "~0")
    fork = await _put(ours_full_copies, c2, "03b", {}, {"a": "3", "b": "3"})
    await ours_full_copies.aput_writes(fork, [("a", 99)], "tF", "~0")
    c4 = await _put(ours_full_copies, c3, "04", {}, {"a": "4", "b": "4"})
    await ours_full_copies.aput_writes(
        c4, [("a", 100)], "tT", "~0"
    )  # the target's own: pending
    channels = ["a", "b", "c", "missing"]

    history = await ours_full_copies.aget_delta_channel_history(
        config=c4, channels=channels
    )

    assert history == {
        "a": {"writes": [("t1", "a", 1), ("tB", "a", 2), ("tA", "a", 3)], "seed": 5},
        "b": {"writes": [("t1", "b", ["x"])], "seed": ["seed"]},
        "c": {"writes": [("t1", "c", "c1")]},
        "missing": {"writes": []},
    }
    for target in (c1, c2, c3, fork, c4, root, config("absent", "01")):
        assert await ours_full_copies.aget_delta_channel_history(
            config=target, channels=channels
        ) == await upstream.aget_delta_channel_history(config=target, channels=channels)


async def test_delta_history_stops_at_an_ancestor_newer_than_the_target_like_upstream(
    ours_full_copies: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    # c1 names c3 as its parent before c3 exists (a thread deleted and written again
    # reuses ids this way): c3 -> c2 -> c1 -> c3 is a loop
    c1 = await _put(ours_full_copies, config("t", "03"), "01", {}, {"a": "1"})
    c2 = await _put(ours_full_copies, c1, "02", {}, {"a": "2"})
    await ours_full_copies.aput_writes(c2, [("a", 2)], "t2")
    c3 = await _put(ours_full_copies, c2, "03", {}, {"a": "3"})
    await ours_full_copies.aput_writes(c3, [("a", 3)], "t3")
    c4 = await _put(ours_full_copies, c3, "04", {}, {"a": "4"})

    # from c2 the walk reaches c1, whose parent c3 is newer than c2: it stops there
    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        from_c2 = await ours_full_copies.aget_delta_channel_history(
            config=c2, channels=["a"]
        )
    assert from_c2 == await upstream.aget_delta_channel_history(
        config=c2, channels=["a"]
    )
    # from c4 every ancestor is older, and the loop comes back to c3: upstream's walk
    # never returns here; ours ends at the loop
    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        history = await ours_full_copies.aget_delta_channel_history(
            config=c4, channels=["a"]
        )
    assert history == {"a": {"writes": [("t2", "a", 2), ("t3", "a", 3)]}}


async def test_delta_history_reads_each_checkpoint_of_a_loop_once(
    ours_full_copies: AsyncOpenPostgresCheckpointer,
) -> None:
    # c1 names c2 as its parent before c2 exists: c2 -> c1 -> c2, a loop through every
    # checkpoint of the thread, back to the target itself
    c1 = await _put(ours_full_copies, config("t", "02"), "01", {}, {"a": "1"})
    await ours_full_copies.aput_writes(c1, [("a", 1)], "t1")
    c2 = await _put(ours_full_copies, c1, "02", {}, {"a": "2"})
    await ours_full_copies.aput_writes(
        c2, [("a", 2)], "t2"
    )  # the target's own: pending

    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        history = await ours_full_copies.aget_delta_channel_history(
            config=c2, channels=["a"]
        )

    # upstream's walk never returns here; ours ends at the loop, before c2 comes round
    assert history == {"a": {"writes": [("t1", "a", 1)]}}


async def test_an_inline_value_without_a_version_stops_the_walk_but_seeds_nothing(
    ours_full_copies: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    # upstream's rule (base.py:671, 756): the walk ends at c1, and no seed is returned
    c1 = await _put(ours_full_copies, config("t"), "01", {"a": 5}, {})
    c2 = await _put(ours_full_copies, c1, "02", {}, {"a": "2"})
    await ours_full_copies.aput_writes(c2, [("a", 1)], "t1", "~0")
    c3 = await _put(ours_full_copies, c2, "03", {}, {"a": "3"})

    history = await ours_full_copies.aget_delta_channel_history(
        config=c3, channels=["a"]
    )

    assert history == {"a": {"writes": [("t1", "a", 1)]}}
    assert history == await upstream.aget_delta_channel_history(
        config=c3, channels=["a"]
    )


async def test_a_forked_delta_channel_graph_reads_back_as_through_upstream(
    ours_full_copies: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    app = _chat_graph(_DeltaChat).compile(checkpointer=ours_full_copies)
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

    configs = [t.config async for t in ours_full_copies.alist(thread)]
    parents = [t.parent_config async for t in ours_full_copies.alist(thread)]

    # a fork: two checkpoints share a parent
    assert len({repr(p) for p in parents if p}) < len([p for p in parents if p])
    for c in configs:
        assert await ours_full_copies.aget_delta_channel_history(
            config=c, channels=["messages"]
        ) == await upstream.aget_delta_channel_history(config=c, channels=["messages"])
        assert without_token(await app.aget_state(c)) == await via_upstream.aget_state(
            c
        )


# ── reads of rows only older upstream versions wrote ─────────────────────────


async def test_a_pre_v4_checkpoint_reads_its_parents_pending_sends_like_upstream(
    ours_full_copies: AsyncOpenPostgresCheckpointer, upstream: AsyncPostgresSaver
) -> None:
    parent = await _put(ours_full_copies, config("t"), "01", {"m": ["a"]}, {"m": "1"})
    await ours_full_copies.aput_writes(parent, [(TASKS, "send-b")], "tb", "~1")
    await ours_full_copies.aput_writes(parent, [(TASKS, "send-a")], "ta", "~0")
    old = new_checkpoint("02", {}, {"m": "1"})
    old["v"] = 3
    child = await ours_full_copies.aput(parent, old, META, {})

    ours_tuple = await ours_full_copies.aget_tuple(child)

    assert ours_tuple is not None
    assert ours_tuple.checkpoint["channel_values"][TASKS] == ["send-a", "send-b"]
    assert without_token(ours_tuple) == await upstream.aget_tuple(child)
    assert [without_token(t) async for t in ours_full_copies.alist(config("t"))] == [
        t async for t in upstream.alist(config("t"))
    ]
