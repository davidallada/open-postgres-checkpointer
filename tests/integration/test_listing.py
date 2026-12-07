# pyright: reportPrivateUsage=false
"""Thread listing (docs/design/thread-listing.md §6) equals the answer the graph's own
``aget_state`` gives, thread by thread.

A seeded fuzz rather than Hypothesis, which this project does not depend on. Each seed
writes a fleet whose threads vary in metadata from run to run: by upstream's
``AsyncPostgresSaver`` (after our ``setup()``, so those threads have no head row), by ours
with patches, by ours in full-copies mode, and adopted mid-thread (upstream's turns after
our ``setup()``, then ours: the rolling-deploy path); on the plain graph, the
``DeltaChannel`` graph, a subgraph graph and a subgraph left at an interrupt (its
namespace's checkpoints are newer than the root's latest); plus a copy (its latest checkpoint id ties with its source's), a thread
with only writes and one with only a subgraph checkpoint. The oracle is built in Python
from ``aget_state`` of every thread: its metadata, a containment check on flat keys, and
its checkpoint id for the order. It never reads the SQL.
"""

from __future__ import annotations

import itertools
import random
from typing import TYPE_CHECKING, Any

import pytest
from langchain_core.messages import AIMessage
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from psycopg import AsyncConnection
from psycopg.errors import InvalidRowCountInLimitClause

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    ThreadInfo,
    aio,
    alist_threads,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from .conftest import _Chat, _chat_graph, _DeltaChat, _subgraph_graph
from .test_core_ops import _TYPED_FILTERS, _TYPED_METADATA

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration

_TENANTS = ("acme", "globex", "initech")
_TIERS = ("free", "paid")
_USERS = ("u1", "u2")
_UNLISTED = {"only-writes", "only-subgraph"}
_Entry = tuple[str, str, dict[str, Any], str]


async def _inner(state: dict[str, Any]) -> dict[str, list[AIMessage]]:
    answer = interrupt("sub?")
    return {"messages": [AIMessage(content=f"inner-{answer}")]}


# A subgraph that interrupts: the root's latest checkpoint is then older than the
# subgraph namespace's checkpoints.
_paused_sub: Any = StateGraph(_Chat)
_paused_sub.add_node("inner", _inner)
_paused_sub.add_edge(START, "inner")
_paused_sub.add_edge("inner", END)
_paused: Any = StateGraph(_Chat)
_paused.add_node("child", _paused_sub.compile())
_paused.add_edge(START, "child")
_paused.add_edge("child", END)

_GRAPHS: dict[str, Any] = {
    "plain": _chat_graph(_Chat),
    "delta": _chat_graph(_DeltaChat),
    "subgraph": _subgraph_graph(),
    "paused": _paused,
}
_WRITERS = ("upstream", "ours", "full", "adopted")


def _run_config(rng: random.Random, thread: str) -> RunnableConfig:
    """One run's config: ``user_id`` rides in ``configurable``, the rest in ``metadata``;
    LangGraph copies both into every checkpoint's metadata. Each run picks afresh, so a
    thread's latest checkpoint need not carry what its earlier ones did."""
    conf: dict[str, Any] = {
        "configurable": {"thread_id": thread, "user_id": rng.choice(_USERS)},
        "metadata": {"tenant": rng.choice(_TENANTS), "tier": rng.choice(_TIERS)},
    }
    return conf  # pyright: ignore[reportReturnType]


async def _turns(app: Any, rng: random.Random, thread: str, n: int) -> None:
    for turn in range(n):
        await app.ainvoke(
            {"messages": [{"role": "user", "content": f"turn-{turn}"}]},
            _run_config(rng, thread),
        )


async def _start(app: Any, rng: random.Random, kind: str, thread: str) -> None:
    """A thread's first writer's turns: one run that stops at the interrupt on the
    paused graph, one to three turns on the others."""
    if kind == "paused":
        await app.ainvoke(
            {"messages": [{"role": "user", "content": "go"}]}, _run_config(rng, thread)
        )
    else:
        await _turns(app, rng, thread, rng.randint(1, 3))


@pytest.fixture(params=range(3), ids=lambda s: f"seed{s}")
async def fleet(fresh_db: str, request: Any) -> dict[str, Any]:
    """The fleet on ``fresh_db``; maps each thread to the graph it is read through.

    Every thread is started after our ``setup()``. Adopted threads get upstream's turns
    first, so ours meets them with no head row, as on a rolling deploy.
    """
    rng = random.Random(request.param)
    graphs: dict[str, Any] = {}
    async with (
        AsyncPostgresSaver.from_conn_string(fresh_db) as upstream,
        AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours,
        AsyncOpenPostgresCheckpointer.from_conn_string(
            fresh_db, full_copies_only=True
        ) as full,
    ):
        await ours.setup()
        savers: dict[str, Any] = {"upstream": upstream, "ours": ours, "full": full}
        for kind, builder in _GRAPHS.items():
            for writer in _WRITERS:
                thread = f"{writer}-{kind}"
                graphs[thread] = builder
                if writer != "adopted":
                    app = builder.compile(checkpointer=savers[writer])
                    await _start(app, rng, kind, thread)
                    continue
                await _start(builder.compile(checkpointer=upstream), rng, kind, thread)
                later = builder.compile(checkpointer=ours)
                if kind == "paused":
                    await later.ainvoke(Command(resume="ok"), _run_config(rng, thread))
                else:
                    await _turns(later, rng, thread, rng.randint(1, 2))
        # a copy keeps checkpoint ids: its latest ties with its source's
        await ours.acopy_thread("ours-plain", "ours-plain-copy")
        graphs["ours-plain-copy"] = _GRAPHS["plain"]
        # never listed: a thread with only writes, and one with only a subgraph checkpoint
        await ours.aput_writes(
            {
                "configurable": {
                    "thread_id": "only-writes",
                    "checkpoint_ns": "",
                    "checkpoint_id": "1ef00000-0000-6000-8000-000000000000",
                }
            },
            [("messages", "orphan")],
            "task",
        )
        await ours.aput(
            {
                "configurable": {
                    "thread_id": "only-subgraph",
                    "checkpoint_ns": "child:x",
                }
            },
            empty_checkpoint(),
            {"source": "loop", "step": 0, "parents": {}},
            {},
        )
        graphs.update(dict.fromkeys(_UNLISTED, _GRAPHS["plain"]))
    return graphs


def _entry(info: ThreadInfo) -> _Entry:
    """``info`` as an oracle entry, once its config is checked to be exactly a thread's
    root checkpoint with no fence token."""
    conf = info.config.get("configurable", {})
    assert set(conf) == {"thread_id", "checkpoint_ns", "checkpoint_id"}
    assert aio.HEAD_TOKEN_KEY not in conf
    assert conf["checkpoint_ns"] == ""
    assert set(info.config) == {"configurable"}
    return (
        conf["checkpoint_id"],
        conf["thread_id"],
        dict(info.metadata),
        info.created_at,
    )


async def _listing(
    saver: AsyncOpenPostgresCheckpointer,
    filter: dict[str, Any] | None,  # noqa: A002
    page: int | None,
) -> list[_Entry]:
    """Every entry, read ``page`` at a time with ``before`` (one call when ``page`` is None)."""
    out: list[_Entry] = []
    before: RunnableConfig | None = None
    while True:
        got = [
            info
            async for info in alist_threads(
                saver, filter=filter, before=before, limit=page
            )
        ]
        out.extend(_entry(i) for i in got)
        if page is None or len(got) < page:
            return out
        before = got[-1].config


async def test_listing_equals_aget_state_for_every_filter_and_page_size(
    fleet: dict[str, Any],
    fresh_db: str,
    request: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver,
        await AsyncConnection.connect(fresh_db, autocommit=True) as conn,
    ):
        # the oracle: each thread's root aget_state, newest first
        oracle: list[_Entry] = []
        for thread, builder in fleet.items():
            snap = await builder.compile(checkpointer=saver).aget_state(
                {"configurable": {"thread_id": thread}}
            )
            if snap.metadata is not None:  # None: no root checkpoint
                checkpoint_id = snap.config.get("configurable", {})["checkpoint_id"]
                oracle.append(
                    (checkpoint_id, thread, dict(snap.metadata), snap.created_at)
                )
        oracle.sort(key=lambda e: (e[0], e[1]), reverse=True)

        # the fleet reaches every state the gate is about
        cur = await conn.execute("SELECT thread_id FROM opc_thread_head")
        heads = {r[0] for r in await cur.fetchall()}
        cur = await conn.execute(
            """SELECT count(*) FROM checkpoints c WHERE c.checkpoint_ns <> ''
               AND c.checkpoint_id > (SELECT max(r.checkpoint_id) FROM checkpoints r
                                      WHERE r.thread_id = c.thread_id
                                        AND r.checkpoint_ns = '')"""
        )
        newer_subgraph = await cur.fetchone()
        listed = {e[1] for e in oracle}
        assert listed == set(fleet) - _UNLISTED
        assert {t for t in listed if t.startswith("upstream-")}.isdisjoint(heads)
        assert any(a[0] == b[0] for a, b in itertools.pairwise(oracle)), "no tie"
        assert newer_subgraph is not None
        assert newer_subgraph[0] > 0, "no subgraph checkpoint newer than its root's"

        rng = random.Random(1000 + request.node.callspec.params["fleet"])
        partial = 0
        for _ in range(12):
            keys = {
                "tenant": rng.choice(_TENANTS),
                "tier": rng.choice(_TIERS),
                "user_id": rng.choice(_USERS),
                "source": rng.choice(("loop", "input")),
            }
            picked = rng.sample(sorted(keys), rng.randint(0, 2))
            empty: dict[str, Any] = {}
            wanted = (
                {k: keys[k] for k in picked} if picked else rng.choice((None, empty))
            )
            want = [
                e
                for e in oracle
                if all(k in e[2] and e[2][k] == v for k, v in (wanted or {}).items())
            ]
            partial += 0 < len(want) < len(oracle)
            for page in (None, 1, 2, 3, 7):
                assert await _listing(saver, wanted, page) == want, (wanted, page)
        # a filter that matches some threads but not all, often enough to tell
        assert partial >= 4

        # pages within one call: alist's page size, shrunk so a call spans many statements
        monkeypatch.setattr(aio, "_LIST_PAGE_SIZE", 2)
        assert await _listing(saver, None, None) == oracle
        assert [_entry(i) async for i in alist_threads(saver, limit=5)] == oracle[:5]


async def test_a_write_between_pages_is_never_listed_twice(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """§3.3: a thread written between two pages moves above the cursor, so it is not
    listed again if it was listed, and is missed in this pass if it was not."""
    app = _chat_graph(_Chat).compile(checkpointer=ours)
    threads = [f"t{i}" for i in range(6)]
    for t in threads:  # one after another, so t5 is the newest
        await app.ainvoke(
            {"messages": [{"role": "user", "content": "hi"}]},
            {"configurable": {"thread_id": t}},
        )
    first = [info async for info in alist_threads(ours, limit=2)]
    assert [i.config.get("configurable", {})["thread_id"] for i in first] == [
        "t5",
        "t4",
    ]

    for t in ("t5", "t1"):  # one already listed, one not yet
        await app.ainvoke(
            {"messages": [{"role": "user", "content": "again"}]},
            {"configurable": {"thread_id": t}},
        )
    rest = [info async for info in alist_threads(ours, before=first[-1].config)]

    names = [i.config.get("configurable", {})["thread_id"] for i in [*first, *rest]]
    assert len(names) == len(set(names))
    assert [i.config.get("configurable", {})["thread_id"] for i in rest] == [
        "t3",
        "t2",
        "t0",
    ]
    # and the next pass, from the top, lists the moved threads first
    again = [info async for info in alist_threads(ours, limit=2)]
    assert [i.config.get("configurable", {})["thread_id"] for i in again] == [
        "t1",
        "t5",
    ]


async def _index_valid(db: str) -> bool | None:
    """Whether the listing index is valid; None when it does not exist."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            """SELECT i.indisvalid FROM pg_index i
               WHERE i.indexrelid = to_regclass('opc_checkpoints_root_latest')"""
        )
        row = await cur.fetchone()
    return None if row is None else row[0]


async def test_setup_rebuilds_a_listing_index_an_interrupted_build_left_invalid(
    db: str,
) -> None:
    """An interrupted ``CREATE INDEX CONCURRENTLY`` leaves an invalid index and no ledger
    row; ``IF NOT EXISTS`` alone would keep it (design §5 item 5)."""
    assert await _index_valid(db) is True
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            """UPDATE pg_index SET indisvalid = false
               WHERE indexrelid = 'opc_checkpoints_root_latest'::regclass"""
        )
        await conn.execute("DELETE FROM opc_migrations WHERE v = 8")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await saver.setup()

    assert await _index_valid(db) is True


async def test_rehydrate_leaves_the_listing_index(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """docs/compatibility.md: the index stays after a rollback, dropped by hand with our tables."""
    app = _chat_graph(_Chat).compile(checkpointer=ours)
    await app.ainvoke(
        {"messages": [{"role": "user", "content": "hi"}]},
        {"configurable": {"thread_id": "t"}},
    )
    await rehydrate(db)

    assert await _index_valid(db) is True


async def test_alist_threads_with_limit_zero_sends_no_statements(
    db: str,
) -> None:
    from .conftest import counted_saver

    async with counted_saver(db) as (saver, statements):
        await saver.aput(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}},
            empty_checkpoint(),
            {},
            {},
        )
        statements.rowcounts.clear()
        assert [t async for t in alist_threads(saver, limit=0)] == []
        assert statements.rowcounts == []


def _root(thread: str, checkpoint_id: str | None = None) -> RunnableConfig:
    configurable: dict[str, Any] = {"thread_id": thread, "checkpoint_ns": ""}
    if checkpoint_id is not None:
        configurable["checkpoint_id"] = checkpoint_id
    return {"configurable": configurable}


async def _put_root(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    checkpoint_id: str,
    metadata: dict[str, Any] | None = None,
) -> None:
    cp = empty_checkpoint()
    cp["id"] = checkpoint_id
    meta: Any = {"source": "loop", "step": 1, "parents": {}, **(metadata or {})}
    await saver.aput(_root(thread), cp, meta, {})


def _names(infos: list[ThreadInfo]) -> list[tuple[str, str]]:
    return [
        (
            i.config.get("configurable", {})["thread_id"],
            i.config.get("configurable", {})["checkpoint_id"],
        )
        for i in infos
    ]


async def test_listing_with_typed_filters_equals_upstreams_filter_on_each_latest_checkpoint(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The oracle: each thread's latest root checkpoint (``aget_tuple``), listed when
    upstream's ``alist`` with the same filter returns it. Each thread's older checkpoint
    holds another thread's metadata, so a filter matching only it must not list the
    thread."""
    n = len(_TYPED_METADATA)
    for i, meta in enumerate(_TYPED_METADATA):
        await _put_root(ours, f"t{i}", "00", _TYPED_METADATA[(i + 1) % n])
        await _put_root(ours, f"t{i}", "01", meta)

    partial = 0
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        for f in _TYPED_FILTERS:
            want: list[tuple[str, str]] = []
            for thread in sorted((f"t{i}" for i in range(n)), reverse=True):
                latest = await ours.aget_tuple(_root(thread))
                assert latest is not None
                checkpoint_id = latest.config.get("configurable", {})["checkpoint_id"]
                matching = [
                    t.config.get("configurable", {})["checkpoint_id"]
                    async for t in upstream.alist(_root(thread), filter=f)
                ]
                if checkpoint_id in matching:
                    want.append((thread, checkpoint_id))
            got = _names([i async for i in alist_threads(ours, filter=f)])
            assert got == want, f
            partial += 0 < len(want) < n
    assert partial >= 8


async def test_a_negative_limit_fails_in_postgres_as_upstreams_list_does(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _put_root(ours, "t", "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        with pytest.raises(InvalidRowCountInLimitClause):
            _ = [t async for t in upstream.alist(_root("t"), limit=-1)]
    with pytest.raises(InvalidRowCountInLimitClause):
        _ = [i async for i in alist_threads(ours, limit=-1)]


async def test_an_empty_database_lists_no_threads(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    assert [i async for i in alist_threads(ours)] == []
    assert [i async for i in alist_threads(ours, filter={"a": 1}, limit=3)] == []


async def test_limit_and_before_at_their_bounds(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(aio, "_LIST_PAGE_SIZE", 2)
    for i in range(4):  # 4: exactly two pages
        await _put_root(ours, f"t{i}", f"{i:02}")
    every = [("t3", "03"), ("t2", "02"), ("t1", "01"), ("t0", "00")]

    assert _names([i async for i in alist_threads(ours)]) == every
    assert _names([i async for i in alist_threads(ours, filter={})]) == every
    for limit in (1, 2, 3, 4, 5):
        assert (
            _names([i async for i in alist_threads(ours, limit=limit)]) == every[:limit]
        )
    # after the last entry: nothing; after the first: the rest
    assert [i async for i in alist_threads(ours, before=_root("t0", "00"))] == []
    assert (
        _names([i async for i in alist_threads(ours, before=_root("t3", "03"))])
        == every[1:]
    )
    # a cursor names no row: one between two entries, and one past the newest
    assert (
        _names([i async for i in alist_threads(ours, before=_root("t", "015"))])
        == every[2:]
    )
    assert (
        _names([i async for i in alist_threads(ours, before=_root("t", "99"))]) == every
    )
    # a tie on the id goes by thread id, so a cursor at (02, t9) keeps t2 and (02, t0) drops it
    assert (
        _names([i async for i in alist_threads(ours, before=_root("t9", "02"))])
        == every[1:]
    )
    assert (
        _names([i async for i in alist_threads(ours, before=_root("t0", "02"))])
        == every[2:]
    )


async def test_lifecycle_operations_move_or_drop_a_threads_entry(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """A deleted thread is not listed; a pruned one is listed at the checkpoint prune
    kept; one whose latest root checkpoint a deleted run held is listed at its newest
    remaining one; an untouched one, once, at its latest."""
    for thread in ("deleted", "pruned", "run-deleted", "untouched"):
        await _put_root(ours, thread, "01", {"run_id": f"{thread}-old"})
        await _put_root(ours, thread, "02", {"run_id": f"{thread}-new"})

    await ours.adelete_thread("deleted")
    await ours.aprune(["pruned"])
    await ours.adelete_for_runs(["run-deleted-new"])

    listed = [i async for i in alist_threads(ours)]
    assert _names(listed) == [
        ("untouched", "02"),
        ("pruned", "02"),
        ("run-deleted", "01"),
    ]
    assert listed[2].metadata.get("run_id") == "run-deleted-old"
