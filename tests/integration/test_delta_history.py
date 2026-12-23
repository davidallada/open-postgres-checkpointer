# pyright: reportPrivateUsage=false
"""Delta history before and after prune and thinning.

The differential, fork-exact, nearest-seed and no-seed scenarios, each re-run after
keep_latest; the differential and nearest-seed chains also after thinning. The oracle is ``BaseCheckpointSaver``'s own walk over
``aget_tuple``, which shares no SQL with ours. The chains are built the way LangGraph writes
them: versions carried forward, a ``_DeltaSnapshot`` every few steps, and the update counters
since each channel's snapshot in metadata. Every test runs with patches on and in full-copies
mode.

Time travel to a ``DeltaChannel`` checkpoint more than one history page behind the head.

A finding against upstream 3.1.2: the delta history read paged the thread newest-first from
the head, 1,024 rows a page, and a target outside the first page left its walk cursor at
``None``, so the channel came back empty with no error. Upstream 3.2.0 starts the first page
at the target itself (``checkpoint_id <= target``) and does not seed a walk until the
target's row is seen. The time-travel test settles the behaviour on the installed upstream and on our
saver with a real graph: one ``DeltaChannel`` thread of more than one page of checkpoints,
read through the graph's own ``aget_state`` at old checkpoints. Upstream's page is patched
down to 64 rows, so the thread needs ~270 checkpoints rather than over 1,024. Both savers
read the right value; with upstream's walk reverted to the 3.1.2 shape, the unseeded deep
target fails.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.base import CheckpointMetadata, empty_checkpoint
from langgraph.checkpoint.base.id import uuid6
from langgraph.checkpoint.serde.types import _DeltaSnapshot

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

from ._lifecycle import config, fetch, long_chain, messages
from .conftest import _chat_graph, _DeltaChat

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from langgraph.checkpoint.base import BaseCheckpointSaver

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


# upstream's history page, patched down from 1,024 (our saver does not page)
_PAGE = 64


# A turn writes three checkpoints (input, start, model): 90 turns is ~270 checkpoints.
_TURNS = 90


# Turn 2 ends before the channel's first snapshot (every 100 updates, two per turn), so its
# walk goes to the root unseeded; turn 60 replays from the turn-50 snapshot. Both end more
# than one page behind the head. The control ends a few checkpoints behind the head.
_DEEP_UNSEEDED, _DEEP_SEEDED, _CONTROL = 2, 60, _TURNS - 5


async def _newer_rows(uri: str, thread: str, checkpoint_id: str) -> int:
    ((newer,),) = await fetch(
        uri,
        """SELECT count(*) FROM checkpoints
        WHERE thread_id = %s AND checkpoint_ns = '' AND checkpoint_id > %s""",
        (thread, checkpoint_id),
    )
    return int(newer)


def _messages(values: dict[str, Any]) -> list[tuple[str | None, Any]]:
    return [(m.id, m.content) for m in values["messages"]]


async def test_time_travel_more_than_a_page_behind_the_head(
    upstream_or_ours: BaseCheckpointSaver[Any],
    fresh_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # upstream's aio reads the module global at call time; raising (the default) fails
    # loudly if upstream renames it, instead of silently testing a 1,024-row page
    monkeypatch.setattr("langgraph.checkpoint.postgres.aio._DELTA_PAGE_SIZE", _PAGE)
    app = _chat_graph(_DeltaChat).compile(checkpointer=upstream_or_ours)
    thread = "t"
    # the turn's last checkpoint -> the messages ainvoke returned there, held in memory
    expected: dict[str, list[tuple[str | None, Any]]] = {}
    ends: dict[int, str] = {}
    for turn in range(_TURNS):
        out = await app.ainvoke(
            {"messages": [{"role": "user", "content": f"turn-{turn}"}]}, config(thread)
        )
        if turn in (_DEEP_UNSEEDED, _DEEP_SEEDED, _CONTROL):
            head = await upstream_or_ours.aget_tuple(config(thread))
            assert head is not None
            ends[turn] = head.checkpoint["id"]
            expected[ends[turn]] = _messages(out)

    async def time_travel(turn: int) -> tuple[bool, bool, bool]:
        """(beyond the head's first page, replays from a seed, read == ainvoke's value)."""
        cid = ends[turn]
        assert len(expected[cid]) == 2 * (turn + 1)  # non-empty, distinct per turn
        history = await upstream_or_ours.aget_delta_channel_history(
            config=config(thread, cid), channels=["messages"]
        )
        state = await app.aget_state(config(thread, cid))
        return (
            await _newer_rows(fresh_db, thread, cid) > _PAGE,
            "seed" in history["messages"],
            _messages(state.values) == expected[cid],
        )

    assert await time_travel(_DEEP_UNSEEDED) == (True, False, True)
    assert await time_travel(_DEEP_SEEDED) == (True, True, True)
    assert await time_travel(_CONTROL) == (False, True, True)


async def test_history_reaches_a_seed_hundreds_of_checkpoints_back(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Past 256 hops the walk checks for a loop; a long chain is none, so it goes on."""
    await long_chain(db, "t", 300)

    history = await ours.aget_delta_channel_history(
        config=config("t"), channels=["log"]
    )

    assert history == {"log": {"writes": [], "seed": "seed"}}
