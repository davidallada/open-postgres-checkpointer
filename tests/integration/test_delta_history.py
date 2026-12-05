# pyright: reportPrivateUsage=false
"""Delta history before and after prune and thinning.

The differential, fork-exact, nearest-seed and no-seed scenarios, each re-run after
keep_latest; the differential and nearest-seed chains also after thinning. The oracle is ``BaseCheckpointSaver``'s own walk over
``aget_tuple``, which shares no SQL with ours. The chains are built the way LangGraph writes
them: versions carried forward, a ``_DeltaSnapshot`` every few steps, and the update counters
since each channel's snapshot in metadata. Every test runs with patches on and in full-copies
mode.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.base import CheckpointMetadata, empty_checkpoint
from langgraph.checkpoint.base.id import uuid6
from langgraph.checkpoint.serde.types import _DeltaSnapshot

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

from ._lifecycle import config, messages

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

pytestmark = pytest.mark.integration


async def _chain(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    steps: int,
    snapshot_every: Mapping[str, int],
    *,
    parent: str | None = None,
    start: int = 0,
    marker: int = 0,
) -> list[str]:
    """``steps`` checkpoints from ``parent``, oldest first. Channel ``ch`` stores a
    ``_DeltaSnapshot`` at each step a multiple of ``snapshot_every[ch]`` (0: never) and is
    counted in ``counters_since_delta_snapshot`` at every other; every step writes
    ``marker + step`` to every channel."""
    ids: list[str] = []
    versions: dict[str, str] = {}
    for step in range(start, start + steps):
        snapshots = {
            ch: _DeltaSnapshot(messages(20 + step))
            for ch, every in snapshot_every.items()
            if every and step % every == 0
        }
        versions |= dict.fromkeys(snapshot_every, f"{step + 1:08}.{marker}")
        cp = empty_checkpoint()
        cp["id"] = str(uuid6(clock_seq=-1))  # time-ordered, as LangGraph's
        cp["channel_values"] = dict(snapshots)
        cp["channel_versions"] = dict(versions)
        counters = {ch: (1, 1) for ch in snapshot_every if ch not in snapshots}
        metadata: CheckpointMetadata = {
            "source": "loop",
            "step": step,
            "counters_since_delta_snapshot": counters,
        }
        stored = await saver.aput(config(thread, parent), cp, metadata, dict(versions))
        parent = cast("str", stored.get("configurable", {})["checkpoint_id"])
        ids.append(parent)
        await saver.aput_writes(
            stored, [(ch, marker + step) for ch in snapshot_every], str(uuid.uuid4())
        )
    return ids


async def _histories(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    ids: Sequence[str],
    channels: list[str],
) -> dict[str, Any]:
    """Each checkpoint's history by our walk, checked against the generic one."""
    out: dict[str, Any] = {}
    for cid in ids:
        ours = await saver.aget_delta_channel_history(
            config=config(thread, cid), channels=channels
        )
        # the base class's walk over aget_tuple
        generic = await super(
            AsyncOpenPostgresCheckpointer, saver
        ).aget_delta_channel_history(config=config(thread, cid), channels=channels)
        assert ours == generic, cid
        out[cid] = ours
    return out


async def _left(saver: AsyncOpenPostgresCheckpointer, thread: str) -> set[str]:
    return {t.checkpoint["id"] async for t in saver.alist(config(thread))}


_CHANNELS = {"messages": 7, "river": 11, "never": 0}


async def test_history_matches_the_generic_walk_everywhere_and_survives_keep_latest(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    ids = await _chain(saver, "t", 30, _CHANNELS)
    before = await _histories(saver, "t", ids, list(_CHANNELS))

    await saver.aprune(["t"])

    after = await _histories(saver, "t", [ids[-1]], list(_CHANNELS))
    assert after[ids[-1]] == before[ids[-1]]
    # the unseeded channel's whole chain
    assert len(after[ids[-1]]["never"]["writes"]) == 29


async def test_history_survives_thinning_at_every_kept_checkpoint(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    ids = await _chain(saver, "t", 30, {"messages": 7, "river": 11})
    before = await _histories(saver, "t", ids, ["messages", "river"])

    await saver.aprune(["t"], keep_last=5)

    kept = ids[-5:]
    assert await _histories(saver, "t", kept, ["messages", "river"]) == {
        cid: before[cid] for cid in kept
    }
    assert len(await _left(saver, "t")) < len(ids)


async def test_a_chain_with_no_seed_keeps_every_write_after_prune(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    ids = await _chain(saver, "t", 24, {"messages": 0})
    before = await _histories(saver, "t", [ids[-1]], ["messages"])

    await saver.aprune(["t"])

    after = await _histories(saver, "t", [ids[-1]], ["messages"])
    assert after == before
    assert "seed" not in after[ids[-1]]["messages"]
    assert [w[2] for w in after[ids[-1]]["messages"]["writes"]] == list(range(23))


async def test_keep_latest_keeps_exactly_the_walk_to_the_nearest_seed(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """Snapshots every 10 steps over 47: the head (step 46) replays from step 40, so
    keep_latest keeps steps 40-46 and nothing else."""
    ids = await _chain(saver, "t", 47, {"messages": 10})
    before = await _histories(saver, "t", [ids[-1]], ["messages"])

    await saver.aprune(["t"])

    assert await _left(saver, "t") == set(ids[40:])
    assert await _histories(saver, "t", [ids[-1]], ["messages"]) == before


async def test_thinning_keeps_exactly_each_kept_checkpoints_walk(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """keep_last=4 over 47 steps snapshotting every 10: steps 43-46, back to 40."""
    ids = await _chain(saver, "t", 47, {"messages": 10})

    await saver.aprune(["t"], keep_last=4)

    assert await _left(saver, "t") == set(ids[40:])


async def test_a_forked_chain_is_fork_exact_before_and_after_prune(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """Two branches off one snapshot: neither tip sees the other's writes, and keep_latest
    keeps the newer tip's branch and the shared root only."""
    root = await _chain(saver, "t", 1, {"messages": 1})
    branches = [
        await _chain(
            saver, "t", 2, {"messages": 0}, parent=root[0], start=1, marker=1000 * b
        )
        for b in (1, 2)
    ]
    tips = [ids[-1] for ids in branches]
    before = await _histories(saver, "t", tips, ["messages"])
    for b, tip in zip((1, 2), tips, strict=True):
        # the shared root's own write, then this branch's first step's
        assert [w[2] for w in before[tip]["messages"]["writes"]] == [0, 1000 * b + 1]

    await saver.aprune(["t"])

    assert await _left(saver, "t") == {root[0], *branches[1]}
    assert await _histories(saver, "t", [tips[1]], ["messages"]) == {
        tips[1]: before[tips[1]]
    }
