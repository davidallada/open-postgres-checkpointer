"""Integration tests for ``open_postgres_checkpointer.ext.aget_channel_history`` (ADR-0034)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.base import CheckpointMetadata, empty_checkpoint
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

from ._lifecycle import big_graph, config, run_turns

if TYPE_CHECKING:
    from collections.abc import Sequence

    from langgraph.checkpoint.base import ChannelVersions

pytestmark = pytest.mark.integration

_META: CheckpointMetadata = {"source": "loop", "step": 0, "parents": {}}


async def _put_step(
    saver: AsyncOpenPostgresCheckpointer,
    thread_id: str,
    checkpoint_id: str,
    values: dict[str, Any],
    versions: ChannelVersions,
    new_versions: ChannelVersions,
    *,
    parent_id: str | None = None,
) -> None:
    cp = empty_checkpoint()
    cp["id"] = checkpoint_id
    cp["channel_values"] = values
    cp["channel_versions"] = versions
    await saver.aput(config(thread_id, parent_id), cp, _META, new_versions)


async def test_plain_channel_history_emits_only_changed_versions_newest_first(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    v1 = ["base-" + "x" * 2048]
    v2 = ["base-" + "x" * 2048, "turn-2"]
    v3 = ["base-" + "x" * 2048, "turn-2", "turn-3"]

    await _put_step(
        saver,
        "t",
        "01",
        {"notes": v1, "step_tag": "a"},
        {"notes": "1", "step_tag": "1"},
        {"notes": "1", "step_tag": "1"},
    )
    # Checkpoint 02 does NOT change `notes` (version stays "1").
    await _put_step(
        saver,
        "t",
        "02",
        {"notes": v1, "step_tag": "b"},
        {"notes": "1", "step_tag": "2"},
        {"step_tag": "2"},
        parent_id="01",
    )
    await _put_step(
        saver,
        "t",
        "03",
        {"notes": v2, "step_tag": "c"},
        {"notes": "2", "step_tag": "3"},
        {"notes": "2", "step_tag": "3"},
        parent_id="02",
    )
    await _put_step(
        saver,
        "t",
        "04",
        {"notes": v3, "step_tag": "d"},
        {"notes": "3", "step_tag": "4"},
        {"notes": "3", "step_tag": "4"},
        parent_id="03",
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


async def test_delta_channel_history_matches_aget_state_history_across_snapshots(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = big_graph().compile(checkpointer=saver)
    # 7 turns crosses multiple snapshots for both `messages` (freq=3) and `log` (freq=5).
    await run_turns(app, "t", 7)

    # Without channel_spec, DeltaChannel refuses loudly.
    with pytest.raises(ValueError, match="channel_spec"):
        _ = [e async for e in aget_channel_history(saver, config("t"), "messages")]

    # Build ground truth from LangGraph's own aget_state_history (changed versions only).
    state_history = [s async for s in app.aget_state_history(config("t"))]
    # state_history is newest-first; identify checkpoints where channel_versions changed
    # compared to the checkpoint's parent.
    tuples_by_id = {
        t.config.get("configurable", {})["checkpoint_id"]: t
        async for t in saver.alist(config("t"))
    }

    for channel_name in ("messages", "log", "notes"):
        spec = app.channels[channel_name]
        expected_pairs: list[tuple[str, Any]] = []
        for snap in state_history:
            cid = snap.config.get("configurable", {})["checkpoint_id"]
            tup = tuples_by_id[cid]
            ver = tup.checkpoint["channel_versions"].get(channel_name)
            parent_cid = (
                tup.parent_config.get("configurable", {})["checkpoint_id"]
                if tup.parent_config
                else None
            )
            parent_ver = (
                tuples_by_id[parent_cid]
                .checkpoint["channel_versions"]
                .get(channel_name)
                if parent_cid and parent_cid in tuples_by_id
                else None
            )
            if ver is not None and ver != parent_ver:
                expected_pairs.append((cid, snap.values[channel_name]))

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


def test_get_channel_history_sync_parity(fresh_db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        saver.setup()
        app = big_graph().compile(checkpointer=saver)
        for turn in range(4):
            app.invoke(
                {"messages": [{"role": "user", "content": f"sync-{turn}"}]},
                config("t"),
            )

        plain = list(get_channel_history(saver, config("t"), "notes"))
        assert len(plain) >= 4
        assert len(plain[0].value) > len(plain[-1].value)

        delta = list(
            get_channel_history(
                saver, config("t"), "messages", channel_spec=app.channels["messages"]
            )
        )
        assert len(delta) >= 4
        assert len(delta[0].value) > len(delta[-1].value)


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
