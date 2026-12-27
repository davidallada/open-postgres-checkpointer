"""Integration tests for ``open_postgres_checkpointer.ext.aget_channel_history`` (ADR-0034)."""

from __future__ import annotations

import asyncio
import threading
from typing import TYPE_CHECKING, Annotated, Any, TypedDict, cast

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.base import get_checkpoint_id
from langgraph.checkpoint.serde.types import _DeltaSnapshot
from langgraph.graph import END, START, StateGraph

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer.ext import (
    ChannelVersion,
    aget_channel_history,
    get_channel_history,
)

from ._lifecycle import (
    META,
    _content,
    big_graph,
    blob_rows,
    config,
    flatten_writes,
    long_chain,
    new_checkpoint,
    put_values,
    run_turns,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence


pytestmark = pytest.mark.integration


async def test_plain_channel_history_emits_only_changed_versions_newest_first(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    v1 = ["base-" + "x" * 2048]
    v2 = ["base-" + "x" * 2048, "turn-2"]
    v3 = ["base-" + "x" * 2048, "turn-2", "turn-3"]

    await put_values(
        saver,
        "t",
        "01",
        {"notes": v1, "step_tag": "a"},
        versions={"notes": "1", "step_tag": "1"},
    )
    # Checkpoint 02 does NOT change `notes` (version stays "1").
    await put_values(
        saver,
        "t",
        "02",
        {"notes": v1, "step_tag": "b"},
        versions={"notes": "1", "step_tag": "2"},
        new_versions={"step_tag": "2"},
        parent="01",
    )
    await put_values(
        saver,
        "t",
        "03",
        {"notes": v2, "step_tag": "c"},
        versions={"notes": "2", "step_tag": "3"},
        parent="02",
    )
    await put_values(
        saver,
        "t",
        "04",
        {"notes": v3, "step_tag": "d"},
        versions={"notes": "3", "step_tag": "4"},
        parent="03",
    )

    entries = [e async for e in aget_channel_history(saver, config("t"), "notes")]
    assert [e.config.get("configurable", {})["checkpoint_id"] for e in entries] == [
        "04",
        "03",
        "01",
    ]
    assert [e.version for e in entries] == ["3", "2", "1"]
    assert [e.value for e in entries] == [v3, v2, v1]
    assert all(isinstance(e, ChannelVersion) for e in entries)
    # Configs carry no fence token.
    assert all("__opc_head" not in e.config.get("configurable", {}) for e in entries)

    # Limit returns newest N only.
    limited = [
        e async for e in aget_channel_history(saver, config("t"), "notes", limit=2)
    ]
    assert [e.version for e in limited] == ["3", "2"]

    # Starting from an earlier checkpoint ignores newer ones.
    mid = [e async for e in aget_channel_history(saver, config("t", "03"), "notes")]
    assert [e.version for e in mid] == ["2", "1"]

    # Inline primitive channel works too; missing channel/thread yields empty.
    tags = [e async for e in aget_channel_history(saver, config("t"), "step_tag")]
    assert [e.value for e in tags] == ["d", "c", "b", "a"]
    assert [e async for e in aget_channel_history(saver, config("t"), "nope")] == []
    assert [e async for e in aget_channel_history(saver, config("gone"), "notes")] == []


async def test_a_plain_history_decodes_no_more_than_the_caller_reads(
    saver: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    values = [["x" * 2048, *range(step)] for step in range(1, 9)]
    for step, value in enumerate(values, start=1):
        await put_values(
            saver,
            "t",
            f"{step:02}",
            {"notes": value},
            versions={"notes": f"{step:02}"},
            parent=f"{step - 1:02}" if step > 1 else None,
        )
    decoded: list[Any] = []
    loads_typed = saver.serde.loads_typed

    def record(data: tuple[str, bytes]) -> Any:
        decoded.append(loads_typed(data))
        return decoded[-1]

    monkeypatch.setattr(saver.serde, "loads_typed", record)

    history = aget_channel_history(saver, config("t"), "notes")
    assert (await anext(history)).value == values[-1]
    assert decoded == [values[-1]]
    await cast("AsyncGenerator[ChannelVersion]", history).aclose()

    decoded.clear()
    whole = [e.value async for e in aget_channel_history(saver, config("t"), "notes")]
    assert whole == decoded == values[::-1]


async def test_a_history_raises_for_an_old_value_only_when_it_is_reached(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As its docstring says: "an old value that cannot be read raises when it is
    reached". The unreadable value is not the first of its batch."""
    parent = None
    for step in range(1, 5):
        await put_values(ours, "t", f"0{step}", {"v": [step]}, parent=parent)
        parent = f"0{step}"
    loads_typed = ours.serde.loads_typed

    def loads(data: tuple[str, bytes]) -> Any:
        if (value := loads_typed(data)) == [2]:
            msg = "this value cannot be read"
            raise ValueError(msg)
        return value

    monkeypatch.setattr(ours.serde, "loads_typed", loads)
    got: list[list[int]] = []

    async def read() -> None:
        async for entry in aget_channel_history(ours, config("t"), "v"):
            got.append(entry.value)

    with pytest.raises(ValueError, match="cannot be read"):
        await read()
    assert got == [[4], [3]]


async def test_history_replays_when_only_an_older_value_is_a_snapshot(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """A channel that was a ``DeltaChannel`` with a snapshot at every step and is a plain
    list now: nothing but the older value itself says that its history is a replay, and
    without a spec that is refused before the first entry."""
    old, new = ["a"], ["a", "b"]
    await put_values(
        saver, "t", "01", {"log": _DeltaSnapshot(old)}, versions={"log": "1"}
    )
    await put_values(saver, "t", "02", {"log": new}, versions={"log": "2"}, parent="01")
    spec = big_graph().compile().channels["log"]

    with pytest.raises(ValueError, match="channel_spec"):
        await anext(aget_channel_history(saver, config("t"), "log"))
    got = [
        e.value
        async for e in aget_channel_history(
            saver, config("t"), "log", channel_spec=spec
        )
    ]
    assert got == [new, old]


async def _expected_history(
    app: Any, saver: AsyncOpenPostgresCheckpointer, thread: str, channel: str
) -> list[tuple[str, Any]]:
    """Ground truth from LangGraph's own ``aget_state_history``, newest first: each
    checkpoint whose version of ``channel`` differs from its parent's (or whose parent is
    gone), with the value the graph reads there."""
    state_history = [s async for s in app.aget_state_history(config(thread))]
    tuples_by_id = {
        t.config.get("configurable", {})["checkpoint_id"]: t
        async for t in saver.alist(config(thread))
    }
    expected: list[tuple[str, Any]] = []
    for snap in state_history:
        cid = snap.config.get("configurable", {})["checkpoint_id"]
        tup = tuples_by_id[cid]
        ver = tup.checkpoint["channel_versions"].get(channel)
        parent_cid = (
            tup.parent_config.get("configurable", {})["checkpoint_id"]
            if tup.parent_config
            else None
        )
        parent_ver = (
            tuples_by_id[parent_cid].checkpoint["channel_versions"].get(channel)
            if parent_cid and parent_cid in tuples_by_id
            else None
        )
        if ver is not None and ver != parent_ver:
            expected.append((cid, snap.values[channel]))
    return expected


async def test_delta_channel_history_matches_aget_state_history_across_snapshots(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = big_graph().compile(checkpointer=saver)
    # 7 turns crosses multiple snapshots for both `messages` (freq=3) and `log` (freq=5).
    await run_turns(app, "t", 7)

    # Without channel_spec, DeltaChannel refuses loudly.
    with pytest.raises(ValueError, match="channel_spec"):
        _ = [e async for e in aget_channel_history(saver, config("t"), "messages")]

    for channel_name in ("messages", "log", "notes"):
        spec = app.channels[channel_name]
        expected_pairs = await _expected_history(app, saver, "t", channel_name)

        got = [
            e
            async for e in aget_channel_history(
                saver,
                config("t"),
                channel_name,
                channel_spec=spec if channel_name != "notes" else None,
            )
        ]
        assert [
            (e.config.get("configurable", {})["checkpoint_id"], e.value) for e in got
        ] == expected_pairs

        # Verify `limit` on DeltaChannel replays accurately from an intermediate snapshot.
        got_limited = [
            e
            async for e in aget_channel_history(
                saver,
                config("t"),
                channel_name,
                channel_spec=spec if channel_name != "notes" else None,
                limit=3,
            )
        ]
        assert [
            (e.config.get("configurable", {})["checkpoint_id"], e.value)
            for e in got_limited
        ] == expected_pairs[:3]


async def test_get_channel_history_sync_parity(db: str) -> None:
    """The sync wrapper returns what the async function returns on the same rows, with
    every argument passed through."""
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = big_graph().compile(checkpointer=saver)
        for turn in range(4):
            app.invoke(
                {"messages": [{"role": "user", "content": f"sync-{turn}"}]},
                config("t"),
            )
        mid = list(saver.list(config("t")))[2].config.get("configurable", {})[
            "checkpoint_id"
        ]
        cases: list[tuple[Any, str, Any, int | None, Any]] = [
            (config("t"), "notes", None, None, None),
            (config("t"), "notes", None, 2, None),
            (config("t"), "notes", None, 2, config("t", mid)),
            (config("t", mid), "notes", None, None, None),
            (config("t"), "messages", app.channels["messages"], None, None),
            (config("t"), "messages", app.channels["messages"], 2, None),
            (config("t"), "absent", None, None, None),
            (config("gone"), "notes", None, None, None),
        ]
        got = [
            list(
                get_channel_history(
                    saver, c, ch, channel_spec=spec, before=before, limit=lim
                )
            )
            for c, ch, spec, lim, before in cases
        ]

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        want = [
            [
                e
                async for e in aget_channel_history(
                    async_saver, c, ch, channel_spec=spec, before=before, limit=lim
                )
            ]
            for c, ch, spec, lim, before in cases
        ]

    assert got == want
    # not a comparison of empty lists: notes changes once a turn, messages twice (input,
    # reply); checkpoint `mid` is turn 4's input, before its notes change
    assert [len(g) for g in got] == [4, 2, 2, 3, 8, 2, 0, 0]


def _mutate_nested(
    state: dict[str, dict[str, int]], writes: Sequence[int]
) -> dict[str, dict[str, int]]:
    nested = state.setdefault("nested", {"count": 0})
    for delta in writes:
        nested["count"] += delta
    return state


class _NestedState(TypedDict):
    stats: Annotated[dict[str, dict[str, int]], DeltaChannel(_mutate_nested, dict)]


async def test_delta_channel_history_isolates_nested_in_place_mutations(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    def bump(_state: Any) -> dict[str, int]:
        return {"stats": 1}

    g: Any = StateGraph(_NestedState)
    g.add_node("bump", bump)
    g.add_edge(START, "bump")
    g.add_edge("bump", END)
    app: Any = g.compile(checkpointer=saver)

    for _ in range(3):
        await app.ainvoke({}, config("nested-t"))

    entries = [
        e
        async for e in aget_channel_history(
            saver, config("nested-t"), "stats", channel_spec=app.channels["stats"]
        )
    ]
    assert [e.value["nested"]["count"] for e in entries] == [3, 2, 1]


async def test_history_goes_on_past_an_ancestor_newer_than_the_target(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """The base lineage walk's rule: ids of two hosts are in the order of their clocks, so a
    parent can have the higher one."""
    await put_values(saver, "t", "03", {"tag": "c"}, versions={"tag": "3"})
    await put_values(saver, "t", "01", {"tag": "a"}, versions={"tag": "1"}, parent="03")
    await put_values(saver, "t", "02", {"tag": "b"}, versions={"tag": "2"}, parent="01")

    entries = [e async for e in aget_channel_history(saver, config("t", "02"), "tag")]
    assert [e.value for e in entries] == ["b", "a", "c"]


@pytest.mark.parametrize("size", [1, 2, 3, 4])
@pytest.mark.parametrize("latest", [False, True], ids=["checkpoint", "thread"])
async def test_pages_join_into_a_history_with_a_newer_ancestor(
    saver: AsyncOpenPostgresCheckpointer, size: int, latest: bool
) -> None:
    """The next page starts after the last entry, whose id can be the higher one."""
    parent = None
    for i in ("01", "02", "06", "04", "05", "08", "07"):
        await put_values(saver, "t", i, {"tag": i}, versions={"tag": i}, parent=parent)
        parent = i
    start = config("t") if latest else config("t", "07")
    whole = [e.value async for e in aget_channel_history(saver, start, "tag")]

    paged: list[Any] = []
    before = None
    for _ in range(10):
        page = [
            e
            async for e in aget_channel_history(
                saver, start, "tag", before=before, limit=size
            )
        ]
        paged += [e.value for e in page]
        if len(page) < size:
            break
        before = page[-1].config

    chain = ["07", "08", "05", "04", "06", "02", "01"]
    assert whole == (chain[1:] if latest else chain)
    assert paged == whole


@pytest.mark.parametrize(
    ("before", "rest"),
    [("055", ["05", "03", "06"]), ("04", ["03", "06"]), ("01", [])],
)
@pytest.mark.parametrize("limit", [None, 1, 3])
async def test_a_place_the_history_does_not_pass_is_before_its_first_older_checkpoint(
    saver: AsyncOpenPostgresCheckpointer,
    before: str,
    rest: list[str],
    limit: int | None,
) -> None:
    parent = None
    for i in ("06", "03", "05", "07"):
        await put_values(saver, "t", i, {"tag": i}, versions={"tag": i}, parent=parent)
        parent = i

    entries = aget_channel_history(
        saver, config("t", "07"), "tag", before=config("t", before), limit=limit
    )
    assert [e.value async for e in entries] == rest[:limit]


async def _pages(
    saver: AsyncOpenPostgresCheckpointer, size: int, spec: Any = None
) -> list[tuple[str, Any]]:
    """Each entry's checkpoint id and value, read in pages of ``size`` of the latest history."""
    got: list[tuple[str, Any]] = []
    before = None
    for _ in range(10):
        page = [
            e
            async for e in aget_channel_history(
                saver,
                config("t"),
                "tag",
                channel_spec=spec,
                before=before,
                limit=size,
            )
        ]
        got += [(get_checkpoint_id(e.config) or "", e.value) for e in page]
        if len(page) < size:
            return got
        before = page[-1].config
    pytest.fail(f"no last page: {got}")


@pytest.mark.parametrize("size", [1, 2, 3, 5])
@pytest.mark.parametrize("delta", [False, True])
async def test_pages_of_a_loop_join_and_end(
    saver: AsyncOpenPostgresCheckpointer, size: int, delta: bool
) -> None:
    """A page starts at the last entry of the one before, so in a loop its walk comes back
    to entries that were read. The last hop to replay from can be among them: it then gives
    ``01`` the snapshot of its parent, which a walk that ends at ``01`` does not reach."""
    ids = ["01", "02", "03", "04", "05"]
    for i, parent in zip(ids, ["04", *ids], strict=False):
        if not delta:
            await put_values(
                saver, "t", i, {"tag": i}, versions={"tag": i}, parent=parent
            )
            continue
        values = {"tag": _DeltaSnapshot([i])} if i == "04" else {}
        conf = await saver.aput(
            config("t", parent),
            new_checkpoint(i, values, {"tag": i}),
            {**META, "counters_since_delta_snapshot": {"tag": (1, 1)}},
            {"tag": i},
        )
        await saver.aput_writes(conf, [("tag", [f"after {i}"])], "task")
    spec = cast("Any", DeltaChannel(flatten_writes, list) if delta else None)

    whole = await _pages(saver, 100, spec)
    assert [i for i, _ in whole] == ["05", "04", "03", "02", "01"]
    paged = await _pages(saver, size, spec)
    assert paged == whole if not delta else [i for i, _ in paged] == ids[::-1]


@pytest.mark.parametrize("size", [1, 2, 3])
async def test_pages_of_a_loop_in_any_order_come_to_an_end(
    saver: AsyncOpenPostgresCheckpointer, size: int
) -> None:
    loop = ["05", "04", "06", "03"]
    for i, parent in zip(loop, [loop[-1], *loop], strict=False):
        await put_values(saver, "t", i, {"tag": i}, versions={"tag": i}, parent=parent)

    await _pages(saver, size)


async def test_an_entry_before_which_a_loop_ends_is_not_read(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """``01`` holds no value, so its hop is not the last one the statement reads."""
    for i, parent in (("01", "03"), ("02", "01"), ("03", "02")):
        value = {} if i == "01" else {"tag": i}
        await put_values(saver, "t", i, value, versions={"tag": i}, parent=parent)

    got = aget_channel_history(saver, config("t"), "tag", before=config("t", "02"))
    assert [e.value async for e in got] == []


async def test_history_reads_each_checkpoint_of_a_loop_once(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """``01`` names ``02`` as its parent before ``02`` exists, so the chain never ends."""
    await put_values(saver, "t", "01", {"tag": "a"}, versions={"tag": "1"}, parent="02")
    await put_values(saver, "t", "02", {"tag": "b"}, versions={"tag": "2"}, parent="01")

    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        entries = [e async for e in aget_channel_history(saver, config("t"), "tag")]

    assert [e.value for e in entries] == ["b", "a"]


async def test_history_of_hundreds_of_checkpoints_is_whole(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Past 256 hops the walk checks for a loop; a long chain is none, so it goes on."""
    await long_chain(db, "t", 300)

    entries = [e async for e in aget_channel_history(ours, config("t"), "n")]

    assert [e.value for e in entries] == list(range(300, 0, -1))


async def test_a_replay_starts_from_an_inline_value_and_applies_writes_by_task_path(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """The channel held a plain string before it became a ``DeltaChannel``. Its step's two
    tasks finished in the other order than the live run applied them in."""
    spec: Any = DeltaChannel(lambda state, writes: state + "".join(writes), str)
    first = await put_values(saver, "t", "01", {"log": "s"}, versions={"log": "1"})
    await saver.aput_writes(first, [("log", "2")], "task-a", "~pull~2")
    await saver.aput_writes(first, [("log", "1")], "task-b", "~pull~1")
    metadata: Any = {**META, "counters_since_delta_snapshot": {"log": [1, 1]}}
    await saver.aput(first, new_checkpoint("02", {}, {"log": "2"}), metadata, {})

    entries = [
        e
        async for e in aget_channel_history(
            saver, config("t"), "log", channel_spec=spec
        )
    ]

    assert [e.value for e in entries] == ["s12", "s"]


_replay_started = threading.Event()
_replay_may_finish = threading.Event()
_replay_may_finish.set()


def _gated_sum(state: list[int], writes: Sequence[int]) -> list[int]:
    _replay_started.set()
    assert _replay_may_finish.wait(30)
    return [*state, *writes]


class _GatedState(TypedDict):
    items: Annotated[list[int], DeltaChannel(_gated_sum, list)]


async def test_base_put_and_get_complete_while_a_history_replay_is_in_progress(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """History decodes and replays off the saver's single codec thread, so a long replay
    (here: a reducer held open) does not hold up the base saver's puts and reads."""
    g: Any = StateGraph(_GatedState)
    g.add_node("add", lambda _state: {"items": 1})  # pyright: ignore[reportUnknownLambdaType]
    g.add_edge(START, "add")
    g.add_edge("add", END)
    app: Any = g.compile(checkpointer=saver)
    for _ in range(3):
        await app.ainvoke({}, config("t"))

    async def history() -> list[ChannelVersion]:
        return [
            e
            async for e in aget_channel_history(
                saver, config("t"), "items", channel_spec=app.channels["items"]
            )
        ]

    _replay_started.clear()
    _replay_may_finish.clear()
    task = asyncio.create_task(history())
    try:
        assert await asyncio.to_thread(_replay_started.wait, 30)
        async with asyncio.timeout(10):
            await put_values(
                saver, "other", "01", {"n": "x" * 2048}, versions={"n": "1"}
            )
            assert await saver.aget_tuple(config("other")) is not None
    finally:
        _replay_may_finish.set()
    assert [e.value for e in await task] == [[1, 1, 1], [1, 1], [1]]


async def test_history_of_a_subgraph_namespace_reads_its_own_values_where_versions_coincide(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The root and a subgraph namespace of one thread hold the same channel at the same
    version strings with different contents, patched against different versions."""
    root = [_content(i) for i in range(20)]
    sub = [_content(i) for i in range(100, 120)]
    steps = {
        "": [root, [*root, "root-2"], [*root, "root-2", "root-3"]],
        # too small to patch against, so the second step is the full copy
        "sub": [["sub-1"], sub, [*sub, "sub-3"]],
    }
    for ns, values in steps.items():
        parent: str | None = None
        for step, value in enumerate(values, 1):
            await put_values(
                ours,
                "t",
                f"0{step}",
                {"notes": value},
                versions={"notes": str(step)},
                parent=parent,
                ns=ns,
            )
            parent = f"0{step}"

    patched = {(r[0], r[2]): r[4] for r in await blob_rows(db, "t")}
    assert patched == {
        ("", "1"): None,
        ("", "2"): "1",
        ("", "3"): "1",
        ("sub", "1"): None,
        ("sub", "2"): None,
        ("sub", "3"): "2",
    }
    got = {
        ns: [
            e.value
            async for e in aget_channel_history(
                ours, config("t", checkpoint_ns=ns), "notes"
            )
        ]
        for ns in steps
    }

    assert got == {ns: values[::-1] for ns, values in steps.items()}


async def test_history_from_a_checkpoint_id_that_does_not_exist_is_empty(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await put_values(saver, "t", "01", {"tag": "a"}, versions={"tag": "1"})

    assert [
        e async for e in aget_channel_history(saver, config("t", "00"), "tag")
    ] == []


@pytest.mark.parametrize(
    ("delta", "keep_last", "kept"),
    [(True, None, 5), (False, None, 1), (False, 4, 4)],
    ids=["delta-keep_latest", "plain-keep_latest", "plain-keep_last_4"],
)
async def test_history_after_a_prune_matches_aget_state_history(
    saver: AsyncOpenPostgresCheckpointer, delta: bool, keep_last: int | None, kept: int
) -> None:
    """A prune keeps the latest checkpoint's DeltaChannel ancestors and cuts the parent
    link below them: history reads back as the graph's own state history does, and the
    latest value as it read before the prune."""
    app = big_graph(delta=delta).compile(checkpointer=saver)
    await run_turns(app, "t", 7)
    channels = ("messages", "log", "notes")

    async def history(channel: str) -> list[tuple[str, Any]]:
        return [
            (e.config.get("configurable", {})["checkpoint_id"], e.value)
            async for e in aget_channel_history(
                saver,
                config("t"),
                channel,
                channel_spec=app.channels[channel]
                if delta and channel != "notes"
                else None,
            )
        ]

    before = {ch: (await history(ch))[0] for ch in channels}
    await saver.aprune(["t"], strategy="keep_latest", keep_last=keep_last)
    assert len([t async for t in saver.alist(config("t"))]) == kept

    for channel in channels:
        got = await history(channel)
        assert got == await _expected_history(app, saver, "t", channel), channel
        assert got[0] == before[channel], channel
