"""Integration tests for ``open_postgres_checkpointer.ext`` reads and thread forking."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.base import CheckpointMetadata, empty_checkpoint
from langgraph.graph import END, START, StateGraph
from psycopg import AsyncConnection

if TYPE_CHECKING:
    from langgraph.checkpoint.base import ChannelVersions

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer.ext import (
    afork_thread,
    aget_channel_values,
    aget_latest_tuples,
    fork_thread,
    get_channel_values,
    get_latest_tuples,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    _content,
    barrier,
    big_graph,
    config,
    counts,
    install_barrier,
    read_back,
    run_turns,
)
from .conftest import _Chat, _chat_graph, _DeltaChat, _subgraph_graph

pytestmark = pytest.mark.integration

_META: CheckpointMetadata = {"source": "loop", "step": 0, "parents": {}}


async def _put_values(
    saver: AsyncOpenPostgresCheckpointer,
    thread_id: str,
    checkpoint_id: str,
    values: dict[str, Any],
    *,
    parent_id: str | None = None,
    checkpoint_ns: str = "",
) -> None:
    cp = empty_checkpoint()
    cp["id"] = checkpoint_id
    cp["channel_values"] = values
    versions: ChannelVersions = {k: f"v-{checkpoint_id}-{k}" for k in values}
    cp["channel_versions"] = versions
    configurable: dict[str, Any] = {
        "thread_id": thread_id,
        "checkpoint_ns": checkpoint_ns,
    }
    if parent_id is not None:
        configurable["checkpoint_id"] = parent_id
    await saver.aput({"configurable": configurable}, cp, _META, versions)


def _own_history_graph(schema: type[Any]) -> Any:
    """A parent whose subgraph keeps one history per thread (``checkpointer=True``)."""
    g: Any = StateGraph(_Chat)
    g.add_node("child", _chat_graph(schema).compile(checkpointer=True))
    g.add_edge(START, "child")
    g.add_edge("child", END)
    return g


async def _run_exit_turns(app: Any, thread: str, turns: int) -> None:
    """``turns`` invocations that store only each run's last checkpoint."""
    for turn in range(turns):
        await app.ainvoke(
            {"messages": [{"role": "user", "content": f"turn-{turn}"}]},
            config(thread),
            durability="exit",
        )


# ── aget_latest_tuples ──────────────────────────────────────────────────────────────────


async def test_aget_latest_tuples_matches_aget_tuple_and_skips_missing(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await _put_values(saver, "t1", "01", {"big": ["a" * 2048], "n": 1})
    await _put_values(
        saver, "t1", "02", {"big": ["a" * 2048, "b" * 128], "n": 2}, parent_id="01"
    )
    await _put_values(saver, "t2", "01", {"big": ["c" * 2048], "n": 10})
    await saver.aput_writes(config("t2", "01"), [("pw", {"k": "v"})], "task-1")
    saver._base_cache.clear()

    got = await aget_latest_tuples(saver, ["t2", "missing", "t1", "t2"])

    assert list(got) == ["t2", "t1"]
    assert got["t1"] == await saver.aget_tuple(config("t1"))
    assert got["t2"] == await saver.aget_tuple(config("t2"))
    # Batch read does not prime the base cache (unlike aget_tuple above, which ran after).
    saver._base_cache.clear()
    await aget_latest_tuples(saver, ["t1", "t2"])
    assert saver._base_cache.held == 0


async def test_aget_latest_tuples_reads_non_root_namespace(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await _put_values(saver, "t1", "01", {"x": 1}, checkpoint_ns="sub:1")
    await _put_values(
        saver, "t1", "02", {"x": 2}, parent_id="01", checkpoint_ns="sub:1"
    )

    got = await aget_latest_tuples(saver, ["t1"], checkpoint_ns="sub:1")

    assert list(got) == ["t1"]
    assert got["t1"].checkpoint["channel_values"] == {"x": 2}


# ── aget_channel_values ─────────────────────────────────────────────────────────────────


async def test_aget_channel_values_reads_inline_and_patched_without_touching_others(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    base = [_content(i) for i in range(20)]
    patched = [*base, _content(20)]
    await _put_values(
        saver,
        "t",
        "01",
        {
            "patched": base,
            "other": ["other-" + "y" * 2048],
            "flag_true": True,
            "flag_false": False,
            "zero": 0,
            "empty_str": "",
            "explicit_none": None,
        },
    )
    await _put_values(
        saver,
        "t",
        "02",
        {
            "patched": patched,
            "other": ["other-" + "y" * 2048, "delta2"],
            "flag_true": True,
            "flag_false": False,
            "zero": 0,
            "empty_str": "",
            "explicit_none": None,
        },
        parent_id="01",
    )
    # the fixture reaches what the read must decode: a patch (when patching is on)
    assert ((await counts(db, "t"))["opc_blob_patch"] > 0) is not saver.full_copies_only
    # Corrupt the unrequested channel's blob; aget_channel_values must never read it.
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            """UPDATE checkpoint_blobs SET type = 'opc:zstd:msgpack', blob = '\\xdeadbeef'
               WHERE thread_id = 't' AND channel = 'other'"""
        )

    latest = await aget_channel_values(
        saver,
        config("t"),
        [
            "patched",
            "flag_true",
            "flag_false",
            "zero",
            "empty_str",
            "explicit_none",
            "absent",
        ],
    )
    assert latest == {
        "patched": patched,
        "flag_true": True,
        "flag_false": False,
        "zero": 0,
        "empty_str": "",
        "explicit_none": None,
    }

    earlier = await aget_channel_values(saver, config("t", "01"), ["patched"])
    assert earlier == {"patched": base}
    assert await aget_channel_values(saver, config("no-such"), ["patched"]) == {}


async def test_aget_channel_values_refuses_delta_channel(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = big_graph().compile(checkpointer=saver)
    # Snapshot frequency in big_graph is 3; 4 turns exercises both snapshot and post-snapshot states.
    await run_turns(app, "t", 4)
    history = [s async for s in app.aget_state_history(config("t"))]

    # history[0] names the channel in its delta counters; history[3] holds a
    # snapshot of it and no counter. Each refuses on a different path.
    counted, snapshot = history[0], history[3]
    assert "messages" in counted.metadata["counters_since_delta_snapshot"]
    assert "messages" not in snapshot.metadata["counters_since_delta_snapshot"]
    with pytest.raises(ValueError, match="DeltaChannel"):
        await aget_channel_values(saver, counted.config, ["messages"])
    with pytest.raises(ValueError, match="DeltaChannel"):
        await aget_channel_values(saver, snapshot.config, ["messages"])

    notes = await aget_channel_values(saver, config("t"), ["notes"])
    assert notes == {"notes": (await app.aget_state(config("t"))).values["notes"]}


async def test_aget_channel_values_reads_a_subgraph_namespace_where_versions_coincide(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """Same thread, ids and so version strings in the root and a subgraph namespace."""
    base = [_content(i) for i in range(20)]
    want: dict[str, list[str]] = {}
    for ns in ("", "sub"):
        await _put_values(saver, "t", "01", {"big": base}, checkpoint_ns=ns)
        want[ns] = [*base, f"{ns or 'root'}-tail"]
        await _put_values(
            saver, "t", "02", {"big": want[ns]}, parent_id="01", checkpoint_ns=ns
        )

    got = {
        ns: await aget_channel_values(saver, config("t", checkpoint_ns=ns), ["big"])
        for ns in want
    }

    assert got == {ns: {"big": v} for ns, v in want.items()}


async def test_aget_channel_values_at_a_checkpoint_id_that_does_not_exist_is_empty(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await _put_values(saver, "t", "01", {"big": ["a" * 2048], "k": 1})

    assert await aget_channel_values(saver, config("t", "00"), ["big", "k"]) == {}


# ── afork_thread ────────────────────────────────────────────────────────────────────────


async def test_afork_thread_copies_only_lineage_and_can_continue(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 6)
    history = [s async for s in app.aget_state_history(config("src"))]
    # Fork off a mid-thread checkpoint (after several turns so patches exist), creating a
    # sibling branch on src too.
    fork_cp = history[4].config["configurable"]["checkpoint_id"]
    await app.ainvoke(
        {"messages": [{"role": "user", "content": "sibling-branch"}]},
        config("src", fork_cp),
    )

    src_before = await read_back(saver, "src")
    await afork_thread(saver, "src", "forked", checkpoint_id=fork_cp)
    # The fork left the source thread as it was.
    assert await read_back(saver, "src") == src_before

    # Target head is the forked checkpoint; newer steps and the sibling branch are gone.
    forked_head = await saver.aget_tuple(config("forked"))
    assert forked_head is not None
    assert forked_head.config.get("configurable", {})["checkpoint_id"] == fork_cp
    forked_ids = [
        t.config.get("configurable", {})["checkpoint_id"]
        async for t in saver.alist(config("forked"))
    ]
    src_ids = [
        t.config.get("configurable", {})["checkpoint_id"]
        async for t in saver.alist(config("src"))
    ]
    assert len(forked_ids) < len(src_ids)
    assert forked_ids[0] == fork_cp

    # State at every copied checkpoint matches source (including DeltaChannel replay).
    for cid in forked_ids:
        assert (await app.aget_state(config("forked", cid))).values == (
            await app.aget_state(config("src", cid))
        ).values

    # Patches were preserved as patches when patching is enabled.
    if not saver.full_copies_only:
        assert (await counts(db, "forked"))["opc_blob_patch"] > 0

    # Continuing execution on the forked thread succeeds cleanly.
    await app.ainvoke(
        {"messages": [{"role": "user", "content": "after-fork"}]}, config("forked")
    )
    continued = await app.aget_state(config("forked"))
    assert any(
        getattr(m, "content", None) == "after-fork"
        for m in continued.values["messages"]
    )


async def test_afork_thread_subgraph_inclusion_and_exclusion(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _subgraph_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 2)
    nss_at_fork = await _namespaces(saver, "src")
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    mid_cp = head.config.get("configurable", {})["checkpoint_id"]
    # turn 3's subgraph call comes after the fork point, so it is excluded
    await run_turns(app, "src", 1)

    await afork_thread(
        saver, "src", "with-sub", checkpoint_id=mid_cp, include_subgraphs=True
    )
    await afork_thread(
        saver, "src", "no-sub", checkpoint_id=mid_cp, include_subgraphs=False
    )

    # one subgraph namespace per turn: two at the fork point, a third after it
    assert len(nss_at_fork - {""}) == 2
    assert len(await _namespaces(saver, "src") - nss_at_fork) == 1
    assert await _namespaces(saver, "with-sub") == nss_at_fork
    assert await _namespaces(saver, "no-sub") == {""}


async def _namespaces(saver: AsyncOpenPostgresCheckpointer, thread: str) -> set[str]:
    return {
        t.config.get("configurable", {})["checkpoint_ns"]
        async for t in saver.alist({"configurable": {"thread_id": thread}})
    }


async def test_afork_thread_copies_own_history_subgraph_only_up_to_fork(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _own_history_graph(_Chat).compile(checkpointer=saver)
    await run_turns(app, "src", 2)
    at_fork = await read_back(saver, "src")
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    await run_turns(app, "src", 2)

    await afork_thread(
        saver,
        "src",
        "forked",
        checkpoint_id=head.config.get("configurable", {})["checkpoint_id"],
    )

    assert {ns for ns, _ in at_fork} == {"", "child"}
    assert await read_back(saver, "forked") == at_fork


async def test_afork_thread_copies_own_history_subgraph_written_at_exit(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _own_history_graph(_Chat).compile(checkpointer=saver)
    await _run_exit_turns(app, "src", 2)
    at_fork = await read_back(saver, "src")
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    await _run_exit_turns(app, "src", 2)

    await afork_thread(
        saver,
        "src",
        "forked",
        checkpoint_id=head.config.get("configurable", {})["checkpoint_id"],
    )

    assert {ns for ns, _ in at_fork} == {"", "child"}
    assert await read_back(saver, "forked") == at_fork


async def test_afork_thread_copies_exit_delta_subgraph_with_its_stub(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _own_history_graph(_DeltaChat).compile(checkpointer=saver)
    await _run_exit_turns(app, "src", 2)
    at_fork = await read_back(saver, "src")
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    # Default durability: an exit-mode run would store its delta writes on the fork point.
    await run_turns(app, "src", 2)

    await afork_thread(
        saver,
        "src",
        "forked",
        checkpoint_id=head.config.get("configurable", {})["checkpoint_id"],
    )

    assert {ns for ns, _ in at_fork} == {"", "child"}
    assert await read_back(saver, "forked") == at_fork


async def test_afork_thread_copies_subgraph_ancestors_outside_the_root_lineage(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _own_history_graph(_DeltaChat).compile(checkpointer=saver)
    await run_turns(app, "src", 1)
    first_turn_end = await saver.aget_tuple(config("src"))
    assert first_turn_end is not None
    await run_turns(app, "src", 1)
    # A new input at an earlier root checkpoint: the subgraph still continues from its
    # latest checkpoint, so its parent chain leaves the new root branch.
    await app.ainvoke(
        {"messages": [{"role": "user", "content": "branch"}]},
        config("src", first_turn_end.config.get("configurable", {})["checkpoint_id"]),
    )
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    want = (await app.aget_state(config("src", checkpoint_ns="child"))).values

    await afork_thread(
        saver,
        "src",
        "forked",
        checkpoint_id=head.config.get("configurable", {})["checkpoint_id"],
    )

    assert len(want["messages"]) == 6
    forked = await app.aget_state(config("forked", checkpoint_ns="child"))
    assert forked.values == want


async def test_afork_thread_stops_at_an_ancestor_newer_than_the_fork_point(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    # The base lineage walk's rule: an overwritten checkpoint can name a newer one as its
    # parent, and upstream's walk pages downwards from the target, so it never reaches it.
    await _put_values(saver, "src", "03", {"tag": "c"})
    await _put_values(saver, "src", "01", {"tag": "a"}, parent_id="03")
    await _put_values(saver, "src", "02", {"tag": "b"}, parent_id="01")

    await afork_thread(saver, "src", "forked", checkpoint_id="02")

    forked_ids = [
        t.config.get("configurable", {})["checkpoint_id"]
        async for t in saver.alist(config("forked"))
    ]
    assert forked_ids == ["02", "01"]


async def _two_step_source(saver: AsyncOpenPostgresCheckpointer) -> None:
    await _put_values(saver, "src", "01", {"big": ["a" * 2048]})
    await _put_values(saver, "src", "02", {"big": ["a" * 2048, "b"]}, parent_id="01")


@pytest.mark.parametrize(
    ("source", "checkpoint_id"),
    [("src", "missing"), ("src", "05"), ("absent", "01")],
    ids=["missing-checkpoint", "subgraph-only-checkpoint", "missing-source"],
)
async def test_afork_thread_from_a_missing_checkpoint_raises_and_writes_nothing(
    saver: AsyncOpenPostgresCheckpointer, db: str, source: str, checkpoint_id: str
) -> None:
    """A fork point is a root checkpoint of the source: one that exists only in a
    subgraph namespace is as missing as one that does not exist."""
    await _two_step_source(saver)
    await _put_values(saver, "src", "05", {"x": 1}, checkpoint_ns="sub")

    with pytest.raises(LookupError, match="not found"):
        await afork_thread(saver, source, "dst", checkpoint_id=checkpoint_id)

    assert set((await counts(db, "dst")).values()) == {0}


async def test_afork_thread_onto_its_own_source_is_refused(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await _two_step_source(saver)
    before = await read_back(saver, "src")

    with pytest.raises(ValueError, match="already exists"):
        await afork_thread(saver, "src", "src", checkpoint_id="01")

    assert await read_back(saver, "src") == before


async def test_afork_thread_onto_an_occupied_target_is_refused(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await _two_step_source(saver)
    await afork_thread(saver, "src", "dst", checkpoint_id="01")
    before = await read_back(saver, "dst")

    with pytest.raises(ValueError, match="already exists"):
        await afork_thread(saver, "src", "dst", checkpoint_id="02")

    assert await read_back(saver, "dst") == before


async def test_two_forks_racing_onto_one_target_admit_exactly_one(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The barrier holds the first fork's insert uncommitted until the second waits too:
    the second is refused (by the copy lock, else by the unique key) and writes nothing."""
    await _two_step_source(saver)
    await install_barrier(db, "checkpoints", "dst")
    async with barrier(db) as gate:
        forks = [
            asyncio.create_task(afork_thread(saver, "src", "dst", checkpoint_id=c))
            for c in ("01", "02")
        ]
        await gate.reached(waiting=2)
        await gate.release()
        results = await asyncio.gather(*forks, return_exceptions=True)

    assert sorted(type(r).__name__ for r in results) == ["NoneType", "ValueError"]
    won = "01" if results[0] is None else "02"
    head = await saver.aget_tuple(config("dst"))
    assert head is not None
    assert head.checkpoint["id"] == won


async def test_a_put_committed_onto_the_fork_target_mid_fork_refuses_the_fork(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The barrier holds a put's new head row uncommitted; the fork, whose snapshot saw
    an empty target, waits on that row, then recounts the target and refuses."""
    await _two_step_source(saver)
    await install_barrier(db, "opc_thread_head", "dst")
    async with barrier(db) as gate:
        put = asyncio.create_task(
            saver.aput(config("dst"), _checkpoint("ff"), _META, {})
        )
        await gate.reached()
        fork = asyncio.create_task(
            afork_thread(saver, "src", "dst", checkpoint_id="02")
        )
        await gate.reached(waiting=2)
        await gate.release()
        await put
        with pytest.raises(ValueError, match="already exists"):
            await fork

    assert [t.checkpoint["id"] async for t in saver.alist(config("dst"))] == ["ff"]
    assert await counts(db, "dst") == {
        "checkpoints": 1,
        "checkpoint_blobs": 0,
        "checkpoint_writes": 0,
        "opc_blob_patch": 0,
    }


def _checkpoint(checkpoint_id: str) -> Any:
    cp = empty_checkpoint()
    cp["id"] = checkpoint_id
    return cp


async def test_afork_thread_refuses_mid_rehydrate_then_succeeds_after(
    fresh_db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await _put_values(saver, "src", "01", {"big": ["a" * 2048]})
        await _put_values(
            saver, "src", "02", {"big": ["a" * 2048, "delta"]}, parent_id="01"
        )
        # Flip patching off without rewriting yet (simulates mid-rehydrate).
        async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
            await conn.execute("INSERT INTO opc_patching_off DEFAULT VALUES")

        with pytest.raises(CheckpointerError, match="rehydrate"):
            await afork_thread(saver, "src", "dst", checkpoint_id="02")
        assert set((await counts(fresh_db, "dst")).values()) == {0}

        await rehydrate(fresh_db)
        await afork_thread(saver, "src", "dst", checkpoint_id="02")
        assert await saver.aget_tuple(config("dst")) is not None


# ── sync wrappers ───────────────────────────────────────────────────────────────────────


async def _parity_source(db: str) -> tuple[str, str]:
    """Thread ``t1`` with a subgraph call per turn, and thread ``t2`` whose ``big`` value
    patches; returns one subgraph namespace of ``t1`` and a mid root checkpoint."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await run_turns(_subgraph_graph().compile(checkpointer=saver), "t1", 3)
        sub_nss = await _namespaces(saver, "t1") - {""}
        roots = [
            t.config.get("configurable", {})["checkpoint_id"]
            async for t in saver.alist(config("t1"))
        ]
        base = [_content(i) for i in range(20)]
        await _put_values(saver, "t2", "01", {"big": base, "k": "v1"})
        await _put_values(
            saver, "t2", "02", {"big": [*base, _content(20)], "k": "v2"}, parent_id="01"
        )
    return min(sub_nss), roots[len(roots) // 2]


async def test_get_latest_tuples_sync_parity(db: str) -> None:
    sub_ns, _ = await _parity_source(db)
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        got = [
            get_latest_tuples(saver, ["t2", "absent", "t1"]),
            get_latest_tuples(saver, ["t1", "t2"], checkpoint_ns=sub_ns),
        ]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        want = [
            await aget_latest_tuples(async_saver, ["t2", "absent", "t1"]),
            await aget_latest_tuples(async_saver, ["t1", "t2"], checkpoint_ns=sub_ns),
        ]

    assert got == want
    assert [list(g) for g in got] == [["t2", "t1"], ["t1"]]


async def test_get_channel_values_sync_parity(db: str) -> None:
    await _parity_source(db)
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        got = [
            get_channel_values(saver, config("t2"), ["k", "big", "absent"]),
            get_channel_values(saver, config("t2", "01"), ["k", "big"]),
            get_channel_values(saver, config("no-such"), ["big"]),
        ]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        want = [
            await aget_channel_values(
                async_saver, config("t2"), ["k", "big", "absent"]
            ),
            await aget_channel_values(async_saver, config("t2", "01"), ["k", "big"]),
            await aget_channel_values(async_saver, config("no-such"), ["big"]),
        ]

    assert got == want
    assert [sorted(g) for g in got] == [["big", "k"], ["big", "k"], []]
    assert got[0]["big"] != got[1]["big"]


@pytest.mark.parametrize("include_subgraphs", [True, False])
async def test_fork_thread_sync_parity(db: str, include_subgraphs: bool) -> None:
    _, mid = await _parity_source(db)
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        fork_thread(
            saver,
            "t1",
            "sync-fork",
            checkpoint_id=mid,
            include_subgraphs=include_subgraphs,
        )
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        await afork_thread(
            async_saver,
            "t1",
            "async-fork",
            checkpoint_id=mid,
            include_subgraphs=include_subgraphs,
        )
        got = await read_back(async_saver, "sync-fork")
        want = await read_back(async_saver, "async-fork")

    assert got == want
    assert ({ns for ns, _ in got} != {""}) is include_subgraphs
