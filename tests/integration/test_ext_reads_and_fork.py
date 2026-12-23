"""Integration tests for ``open_postgres_checkpointer.ext`` reads and thread forking."""

from __future__ import annotations

import asyncio
import json
import threading
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.graph import END, START, StateGraph

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
    ThreadConflictError,
)
from open_postgres_checkpointer.aio import HEAD_TOKEN_KEY
from open_postgres_checkpointer.ext import (
    aexport_thread,
    afork_thread,
    aget_channel_values,
    aget_latest_channel_values,
    aget_latest_tuples,
    fork_thread,
    get_channel_values,
    get_latest_channel_values,
    get_latest_tuples,
    portability,
    reads,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    META,
    _content,
    barrier,
    big_graph,
    config,
    counts,
    execute,
    install_barrier,
    long_chain,
    namespaces,
    put_values,
    read_back,
    run_turns,
)
from .conftest import _Chat, _chat_graph, _DeltaChat, _subgraph_graph, without_token

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

pytestmark = pytest.mark.integration


def _own_history_graph(schema: type[Any]) -> Any:
    """A parent whose subgraph keeps one history per thread (``checkpointer=True``)."""
    g: Any = StateGraph(_Chat)
    g.add_node("child", _chat_graph(schema).compile(checkpointer=True))
    g.add_edge(START, "child")
    g.add_edge("child", END)
    return g


async def _latest_big(
    saver: AsyncOpenPostgresCheckpointer, threads: list[str]
) -> dict[str, dict[str, Any]]:
    return await aget_latest_channel_values(saver, threads, ["big"])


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
    saver: AsyncOpenPostgresCheckpointer, db: str, full_copies: bool
) -> None:
    big = [_content(i) for i in range(20)]  # does not compress away, so it patches
    await put_values(saver, "t1", "01", {"big": big, "n": 1})
    await put_values(
        saver, "t1", "02", {"big": [*big, _content(20)], "n": 2}, parent="01"
    )
    assert (await counts(db, "t1"))["opc_blob_patch"] == (0 if full_copies else 1)
    await put_values(saver, "t2", "01", {"big": ["c" * 2048], "n": 10})
    await saver.aput_writes(config("t2", "01"), [("pw", {"k": "v"})], "task-1")
    saver._base_cache.clear()

    got = await aget_latest_tuples(saver, ["t2", "missing", "t1", "t2"])

    assert list(got) == ["t2", "t1"]
    t1 = await saver.aget_tuple(config("t1"))
    t2 = await saver.aget_tuple(config("t2"))
    assert t1 is not None
    assert t2 is not None
    assert without_token(got["t1"]) == without_token(t1)
    assert without_token(got["t2"]) == without_token(t2)
    # Batch read does not prime the base cache (unlike aget_tuple above, which ran after).
    saver._base_cache.clear()
    await aget_latest_tuples(saver, ["t1", "t2"])
    assert saver._base_cache.held == 0


async def test_aget_latest_tuples_reads_non_root_namespace(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await put_values(saver, "t1", "01", {"x": 1}, ns="sub:1")
    await put_values(saver, "t1", "02", {"x": 2}, parent="01", ns="sub:1")

    got = await aget_latest_tuples(saver, ["t1"], checkpoint_ns="sub:1")

    assert list(got) == ["t1"]
    assert got["t1"].checkpoint["channel_values"] == {"x": 2}
    assert HEAD_TOKEN_KEY not in got["t1"].config.get("configurable", {})


async def test_aget_latest_tuples_root_tokens_carry_a_claim_that_fences_aput_writes(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await put_values(saver, "t1", "01", {"n": 1})
    await put_values(saver, "t2", "01", {"n": 2})

    read_a = await aget_latest_tuples(saver, ["t1", "t2"])
    read_b = await aget_latest_tuples(saver, ["t1"])

    tokens = {
        tid: json.loads(t.config.get("configurable", {})[HEAD_TOKEN_KEY])
        for tid, t in read_a.items()
    }
    assert [len(tok) for tok in tokens.values()] == [4, 4]
    # each thread in one page gets its own read id
    assert tokens["t1"][3] != tokens["t2"][3]
    # as with two aget_tuple reads (ADR-0047), the first read's claim fences the second
    await saver.aput_writes(read_a["t1"].config, [("m", "a")], "task-a")
    with pytest.raises(ThreadConflictError):
        await saver.aput_writes(read_b["t1"].config, [("m", "b")], "task-b")


@pytest.mark.parametrize(
    ("owner", "name", "read", "arg"),
    [
        pytest.param(
            portability, "_build_export", aexport_thread, "bulk", id="aexport_thread"
        ),
        pytest.param(
            AsyncOpenPostgresCheckpointer,
            "_load_page",
            aget_latest_tuples,
            ["bulk"],
            id="aget_latest_tuples",
        ),
        pytest.param(
            reads,
            "_decode_channel_values",
            _latest_big,
            ["bulk"],
            id="aget_latest_channel_values",
        ),
    ],
)
async def test_a_put_is_not_held_behind_a_bulk_ext_decode(
    saver: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    owner: object,
    name: str,
    read: Callable[[AsyncOpenPostgresCheckpointer, Any], Coroutine[Any, Any, object]],
    arg: Any,
) -> None:
    await put_values(saver, "bulk", "01", {"big": ["a" * 2048]})
    decoding = threading.Event()
    release = threading.Event()
    decode = getattr(owner, name)

    def parked_decode(*args: Any, **kwargs: Any) -> Any:
        decoding.set()
        release.wait(30)
        return decode(*args, **kwargs)

    monkeypatch.setattr(owner, name, parked_decode)
    bulk = asyncio.create_task(read(saver, arg))
    try:
        assert await asyncio.to_thread(decoding.wait, 30)
        # On the codec thread this put's serialize step would wait for the parked decode.
        await asyncio.wait_for(put_values(saver, "other", "01", {"big": ["b"]}), 10)
    finally:
        release.set()
    assert await bulk


# ── aget_channel_values ─────────────────────────────────────────────────────────────────


async def test_aget_channel_values_reads_inline_and_patched_without_touching_others(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    base = [_content(i) for i in range(20)]
    patched = [*base, _content(20)]
    await put_values(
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
    await put_values(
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
        parent="01",
    )
    # the fixture reaches what the read must decode: a patch (when patching is on)
    assert ((await counts(db, "t"))["opc_blob_patch"] > 0) is not saver.full_copies_only
    # Corrupt the unrequested channel's blob; aget_channel_values must never read it.
    await execute(
        db,
        """UPDATE checkpoint_blobs SET type = 'opc:zstd:msgpack', blob = '\\xdeadbeef'
           WHERE thread_id = 't' AND channel = 'other'""",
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
        await put_values(saver, "t", "01", {"big": base}, ns=ns)
        want[ns] = [*base, f"{ns or 'root'}-tail"]
        await put_values(saver, "t", "02", {"big": want[ns]}, parent="01", ns=ns)

    got = {
        ns: await aget_channel_values(saver, config("t", checkpoint_ns=ns), ["big"])
        for ns in want
    }

    assert got == {ns: {"big": v} for ns, v in want.items()}


async def test_aget_channel_values_at_a_checkpoint_id_that_does_not_exist_is_empty(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await put_values(saver, "t", "01", {"big": ["a" * 2048], "k": 1})

    assert await aget_channel_values(saver, config("t", "00"), ["big", "k"]) == {}


# ── aget_latest_channel_values ──────────────────────────────────────────────────────────


@pytest.mark.parametrize("ns", ["", "sub"])
async def test_aget_latest_channel_values_match_aget_channel_values_of_each_thread(
    saver: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch, ns: str
) -> None:
    """Every thread and both namespaces share checkpoint ids, and so version strings."""
    for thread in ("t1", "t2"):
        for at in ("", "sub"):
            base = [f"{thread}-{at}-{_content(i)}" for i in range(20)]
            values = {"big": base, "flag": False, "none": None, "other": ["y" * 2048]}
            await put_values(saver, thread, "01", values, ns=at)
            values = {**values, "big": [*base, "tail"], "flag": thread == "t1"}
            await put_values(saver, thread, "02", values, parent="01", ns=at)
    await put_values(saver, "none-of-them", "01", {"other": 1}, ns=ns)
    channels = ["none", "big", "flag", "absent", "big"]
    want = {
        thread: await aget_channel_values(
            saver, config(thread, checkpoint_ns=ns), channels
        )
        for thread in ("t2", "none-of-them", "t1")
    }
    statements: list[Any] = []
    fetch = saver._fetch

    async def counted(query: Any, params: Any) -> Any:
        statements.append(query)
        return await fetch(query, params)

    monkeypatch.setattr(saver, "_fetch", counted)

    got = await aget_latest_channel_values(
        saver,
        ["t2", "no-such", "none-of-them", "t1", "t2"],
        channels,
        checkpoint_ns=ns,
    )

    assert got == want
    assert list(got) == ["t2", "none-of-them", "t1"]
    assert got["none-of-them"] == {}
    assert got["t1"]["big"][-1] == "tail"
    assert len(statements) == 1


@pytest.mark.parametrize("turns", [3, 4], ids=["snapshot", "counted"])
async def test_aget_latest_channel_values_refuse_a_delta_channel(
    saver: AsyncOpenPostgresCheckpointer, turns: int
) -> None:
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "t", turns)
    await put_values(saver, "plain", "01", {"messages": ["m"], "notes": ["n"]})

    with pytest.raises(ValueError, match=r"'messages' of thread 't' is a DeltaChannel"):
        await aget_latest_channel_values(saver, ["plain", "t"], ["messages"])

    notes = (await app.aget_state(config("t"))).values["notes"]
    assert await aget_latest_channel_values(saver, ["plain", "t"], ["notes"]) == {
        "plain": {"notes": ["n"]},
        "t": {"notes": notes},
    }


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
    saver: AsyncOpenPostgresCheckpointer, db: str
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
    # every table: an excluded subgraph's blobs or writes would not show in a listing
    assert await namespaces(db, "with-sub") == nss_at_fork
    assert await namespaces(db, "no-sub") == {""}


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
    await put_values(saver, "src", "03", {"tag": "c"})
    await put_values(saver, "src", "01", {"tag": "a"}, parent="03")
    await put_values(saver, "src", "02", {"tag": "b"}, parent="01")

    await afork_thread(saver, "src", "forked", checkpoint_id="02")

    forked_ids = [
        t.config.get("configurable", {})["checkpoint_id"]
        async for t in saver.alist(config("forked"))
    ]
    assert forked_ids == ["02", "01"]


async def _two_step_source(saver: AsyncOpenPostgresCheckpointer) -> None:
    await put_values(saver, "src", "01", {"big": ["a" * 2048]})
    await put_values(saver, "src", "02", {"big": ["a" * 2048, "b"]}, parent="01")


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
    await put_values(saver, "src", "05", {"x": 1}, ns="sub")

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
            saver.aput(config("dst"), _checkpoint("ff"), META, {})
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


@pytest.mark.parametrize("include_history", [True, False])
async def test_afork_thread_refuses_mid_rehydrate_then_succeeds_after(
    fresh_db: str, include_history: bool
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await put_values(saver, "src", "01", {"big": ["a" * 2048]})
        await put_values(
            saver, "src", "02", {"big": ["a" * 2048, "delta"]}, parent="01"
        )
        # Flip patching off without rewriting yet (simulates mid-rehydrate).
        await execute(fresh_db, "INSERT INTO opc_patching_off DEFAULT VALUES")

        with pytest.raises(CheckpointerError, match="rehydrate"):
            await afork_thread(
                saver,
                "src",
                "dst",
                checkpoint_id="02",
                include_history=include_history,
            )
        assert set((await counts(fresh_db, "dst")).values()) == {0}

        await rehydrate(fresh_db)
        await afork_thread(
            saver, "src", "dst", checkpoint_id="02", include_history=include_history
        )
        assert await saver.aget_tuple(config("dst")) is not None


async def test_afork_thread_refuses_compressed_pending_writes_mid_rehydrate(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The pending writes alone are in this saver's format: copied behind ``rehydrate``'s
    back, they would stay so in the fork."""
    at = await put_values(ours, "src", "01", {})
    await ours.aput_writes(at, [("m", "x" * 2000)], "task")
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")

    with pytest.raises(CheckpointerError, match="compressed pending writes"):
        await afork_thread(ours, "src", "dst", checkpoint_id="01")

    assert set((await counts(db, "dst")).values()) == {0}


async def test_afork_thread_copies_a_history_of_hundreds_of_checkpoints_whole(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Past 256 hops the walk checks for a loop; a long chain is none, so it goes on."""
    await long_chain(db, "src", 300)

    await afork_thread(ours, "src", "dst", checkpoint_id="0299")

    assert (await counts(db, "dst"))["checkpoints"] == 299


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
        await put_values(saver, "t2", "01", {"big": base, "k": "v1"})
        await put_values(
            saver, "t2", "02", {"big": [*base, _content(20)], "k": "v2"}, parent="01"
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

    # every read mints its own claim id (ADR-0047), so compare without the token
    assert [{k: without_token(v) for k, v in g.items()} for g in got] == [
        {k: without_token(v) for k, v in w.items()} for w in want
    ]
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


async def test_get_latest_channel_values_sync_parity(db: str) -> None:
    sub_ns, _ = await _parity_source(db)
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        got = [
            get_latest_channel_values(saver, ["t2", "absent", "t1"], ["big", "k"]),
            get_latest_channel_values(
                saver, ["t1", "t2"], ["messages"], checkpoint_ns=sub_ns
            ),
        ]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        want = [
            await aget_latest_channel_values(
                async_saver, ["t2", "absent", "t1"], ["big", "k"]
            ),
            await aget_latest_channel_values(
                async_saver, ["t1", "t2"], ["messages"], checkpoint_ns=sub_ns
            ),
        ]

    assert got == want
    assert [{t: sorted(v) for t, v in g.items()} for g in got] == [
        {"t2": ["big", "k"], "t1": []},
        {"t1": ["messages"]},
    ]


@pytest.mark.parametrize("include_history", [True, False])
@pytest.mark.parametrize("include_subgraphs", [True, False])
async def test_fork_thread_sync_parity(
    db: str, include_subgraphs: bool, include_history: bool
) -> None:
    _, mid = await _parity_source(db)
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        fork_thread(
            saver,
            "t1",
            "sync-fork",
            checkpoint_id=mid,
            include_subgraphs=include_subgraphs,
            include_history=include_history,
        )
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        await afork_thread(
            async_saver,
            "t1",
            "async-fork",
            checkpoint_id=mid,
            include_subgraphs=include_subgraphs,
            include_history=include_history,
        )
        got = await read_back(async_saver, "sync-fork")
        want = await read_back(async_saver, "async-fork")

    assert got == want
    assert ({ns for ns, _ in got} != {""}) is include_subgraphs
