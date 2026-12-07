"""Integration tests for ``open_postgres_checkpointer.ext`` reads and thread forking."""

from __future__ import annotations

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
    big_graph,
    config,
    counts,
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
    assert "notes" in notes
    assert len(notes["notes"]) > 0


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
    await run_turns(app, "src", 3)
    src_root = [
        t.config.get("configurable", {})["checkpoint_id"]
        async for t in saver.alist(
            {"configurable": {"thread_id": "src", "checkpoint_ns": ""}}
        )
    ]
    # Pick the middle root checkpoint so turn 3's subgraph call is excluded.
    mid_cp = src_root[len(src_root) // 2]

    await afork_thread(
        saver, "src", "with-sub", checkpoint_id=mid_cp, include_subgraphs=True
    )
    await afork_thread(
        saver, "src", "no-sub", checkpoint_id=mid_cp, include_subgraphs=False
    )

    with_sub_nss = {
        t.config.get("configurable", {})["checkpoint_ns"]
        async for t in saver.alist({"configurable": {"thread_id": "with-sub"}})
    }
    no_sub_nss = {
        t.config.get("configurable", {})["checkpoint_ns"]
        async for t in saver.alist({"configurable": {"thread_id": "no-sub"}})
    }
    all_src_nss = {
        t.config.get("configurable", {})["checkpoint_ns"]
        async for t in saver.alist({"configurable": {"thread_id": "src"}})
    }
    assert "" in with_sub_nss
    assert len(with_sub_nss) > 1
    assert len(with_sub_nss) < len(all_src_nss)
    assert no_sub_nss == {""}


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


async def test_afork_thread_error_paths(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _put_values(saver, "src", "01", {"big": ["a" * 2048]})
    await _put_values(saver, "src", "02", {"big": ["a" * 2048, "b"]}, parent_id="01")

    with pytest.raises(LookupError, match="not found"):
        await afork_thread(saver, "src", "dst", checkpoint_id="missing")
    assert set((await counts(db, "dst")).values()) == {0}

    with pytest.raises(ValueError, match="already exists"):
        await afork_thread(saver, "src", "src", checkpoint_id="01")

    await afork_thread(saver, "src", "dst", checkpoint_id="01")
    with pytest.raises(ValueError, match="already exists"):
        await afork_thread(saver, "src", "dst", checkpoint_id="02")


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


def test_ext_sync_wrappers_parity(fresh_db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        saver.setup()
        cp1 = empty_checkpoint()
        cp1["id"] = "01"
        cp1["channel_values"] = {"big": ["x" * 2048], "k": "v1"}
        cp1["channel_versions"] = {"big": "1", "k": "1"}
        saver.put(config("t1"), cp1, _META, cp1["channel_versions"])

        cp2 = empty_checkpoint()
        cp2["id"] = "02"
        cp2["channel_values"] = {"big": ["x" * 2048, "y"], "k": "v2"}
        cp2["channel_versions"] = {"big": "2", "k": "2"}
        saver.put(config("t1", "01"), cp2, _META, cp2["channel_versions"])

        batch = get_latest_tuples(saver, ["t1", "absent"])
        assert list(batch) == ["t1"]
        assert batch["t1"].checkpoint["id"] == "02"

        vals = get_channel_values(saver, config("t1"), ["k", "big"])
        assert vals == {"k": "v2", "big": ["x" * 2048, "y"]}

        fork_thread(saver, "t1", "t1-fork", checkpoint_id="01")
        forked = saver.get_tuple(config("t1-fork"))
        assert forked is not None
        assert forked.checkpoint["id"] == "01"
        assert forked.checkpoint["channel_values"] == {"big": ["x" * 2048], "k": "v1"}
