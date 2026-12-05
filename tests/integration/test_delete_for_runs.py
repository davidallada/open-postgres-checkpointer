# pyright: reportPrivateUsage=false
"""``adelete_for_runs`` (docs/architecture.md §7): a run's checkpoints go, everything another run's
checkpoints read stays (ADR-0012 and ADR-0013: no erasure guarantee, chains kept, never refused).

Survivors are compared on values, metadata and writes; a parent in the deleted run is
severed, as upstream's prune severs. Every test runs with patches on and in full-copies
mode.
"""

from __future__ import annotations

import asyncio
import logging
import uuid

import pytest
from langgraph.checkpoint.base import empty_checkpoint

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _sql

from ._lifecycle import (
    big_graph,
    config,
    counts,
    messages,
    paused_before,
    read_back,
    run_turns,
)
from .conftest import _subgraph_graph
from .test_prune import _blobs, _namespaces, _reads

pytestmark = pytest.mark.integration


class _Runs:
    """Hand-built checkpoints of one thread, each in a run, holding a growing list ``m``."""

    def __init__(self, saver: AsyncOpenPostgresCheckpointer, thread: str) -> None:
        self.saver = saver
        self.thread = thread
        self.versions: dict[tuple[str, str], dict[str, str]] = {}

    async def put(self, run: str, n_messages: int, parent: str | None) -> str:
        cp = empty_checkpoint()
        cp["id"] = f"{len(self.versions):03}"  # ordered: the latest is the largest
        version = f"{len(self.versions):04}"
        cp["channel_values"] = {"m": messages(n_messages)}
        cp["channel_versions"] = {"m": version}
        await self.saver.aput(
            config(self.thread, parent),
            cp,
            {"source": "loop", "step": len(self.versions), "run_id": run},
            {"m": version},
        )
        self.versions["", cp["id"]] = {"m": version}
        return cp["id"]


async def _severed_thread(
    saver: AsyncOpenPostgresCheckpointer,
) -> tuple[_Runs, set[str]]:
    """Run A (5 checkpoints), run B stacked on A's head (3), a fork of run C rooted inside
    A, then run D at the head; pending writes on B's last. Returns A's ids."""
    t = _Runs(saver, "t")
    parent = None
    a: list[str] = []
    for i in range(5):
        parent = await t.put("A", 20 + i, parent)
        a.append(parent)
    for i in range(3):
        parent = await t.put("B", 25 + i, parent)
    await saver.aput_writes(config("t", parent), [("m", ["survives"])], "task-b")
    await t.put("C", 22, a[1])
    await t.put("D", 29, parent)
    return t, set(a)


async def test_survivors_of_a_deleted_run_read_back_their_values_and_writes(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    t, run_a = await _severed_thread(saver)
    before = await read_back(saver, "t")
    stored, bases = await _blobs(db, "t")
    survivors = {k for k in before if k[1] not in run_a}

    await saver.adelete_for_runs(["A"])

    after = await read_back(saver, "t")
    assert after == {k: before[k] for k in survivors}
    assert (await _blobs(db, "t"))[0] == _reads(survivors, t.versions, stored, bases)


async def test_a_deleted_runs_full_copy_stays_while_a_survivors_patch_rests_on_it(
    saver: AsyncOpenPostgresCheckpointer, db: str, full_copies: bool
) -> None:
    """ADR-0012: no erasure guarantee. With patches, a survivor's value is a
    patch on a full copy run A wrote, so that row outlives run A."""
    t, run_a = await _severed_thread(saver)
    a_versions = {("", "m", t.versions["", cid]["m"]) for cid in run_a}

    await saver.adelete_for_runs(["A"])

    left, _ = await _blobs(db, "t")
    assert bool(left & a_versions) is not full_copies


async def test_deleting_an_older_run_keeps_the_chain_a_newer_runs_delta_history_walks(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """ADR-0013 keeps the chain rather than refusing the delete: the newer runs replay
    their `DeltaChannel`s from writes the older runs made."""
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "t", 6, run_id="r")
    before = await read_back(saver, "t")
    state = await app.aget_state(config("t"))
    newer = {k for k, v in before.items() if v[1].get("run_id") not in ("r-0", "r-1")}

    await saver.adelete_for_runs(["r-0", "r-1"])

    after = await read_back(saver, "t")
    assert {k: after[k] for k in newer} == {k: before[k] for k in newer}
    assert (await app.aget_state(config("t"))).values == state.values
    assert after.keys() > newer  # some of the older runs' checkpoints were kept


async def test_deleting_a_run_reaches_its_copies(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A copy carries its source's run ids, so deleting the run takes both threads'
    checkpoints and writes; each keeps only its deleted head's stored values (docs/architecture.md §7)."""
    t = _Runs(saver, "src")
    parent = None
    for i in range(4):
        parent = await t.put("only", 20 + i, parent)
    await saver.aput_writes(config("src", parent), [("m", ["pending"])], "task")
    await saver.acopy_thread("src", "dst")
    assert await counts(db, "dst") == await counts(db, "src")

    await saver.adelete_for_runs(["only"])

    src = await counts(db, "src")
    assert await counts(db, "dst") == src
    assert (src["checkpoints"], src["checkpoint_writes"]) == (0, 0)


async def test_a_deleted_runs_subgraph_call_goes_with_it_in_the_thread_and_its_copy(
    saver: AsyncOpenPostgresCheckpointer, db: str, full_copies: bool
) -> None:
    """LangGraph stamps a subgraph call's checkpoints with the invoke's run id, so each
    turn's call namespace goes with its run, every row of it, patches included; the other
    runs' calls read back unchanged, in the thread and in a copy of it."""
    app = _subgraph_graph().compile(checkpointer=saver)
    await run_turns(app, "t", 3, run_id="r")
    await saver.acopy_thread("t", "dst")
    before = await read_back(saver, "t")
    kept = {k for k, v in before.items() if v[1]["run_id"] != "r-1"}
    assert len({ns for ns, _ in before if ns}) == 3  # a call namespace per turn
    patched = {ns for ns, _, _ in (await _blobs(db, "t"))[1]}
    assert bool(patched - {""}) is not full_copies  # the calls hold patches, when on

    await saver.adelete_for_runs(["r-1"])

    for thread in ("t", "dst"):
        assert await read_back(saver, thread) == {k: before[k] for k in kept}, thread
        assert await _namespaces(db, thread) == {ns for ns, _ in kept}, thread


async def test_unmatched_runs_and_other_threads_are_untouched(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = big_graph(delta=False).compile(checkpointer=saver)
    await run_turns(app, "t", 2, run_id="keep")
    await run_turns(app, "other", 1, run_id="gone")
    before = await read_back(saver, "t")

    await saver.adelete_for_runs(["gone-0", str(uuid.uuid4())])

    assert await read_back(saver, "t") == before
    assert await read_back(saver, "other") == {}


async def test_a_checkpoint_committed_from_the_deleted_head_inside_the_snapshot_reads_its_values(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A run continues from the deleted run's head after the delete took its snapshot. Its
    channel did not change, so its checkpoint names the head's stored value and writes none;
    the delete must keep that value (docs/architecture.md §7), or the channel silently reads as missing."""
    t = _Runs(saver, "t")
    head = await t.put("A", 20, None)
    for n_messages in (21, 22):
        head = await t.put("A", n_messages, head)
    async with paused_before(db, _sql.RETAIN_DELETE_SQL) as (deleter, arrived, go):
        delete = asyncio.create_task(deleter.adelete_for_runs(["A"]))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        cp = empty_checkpoint()
        cp["id"] = "next"
        cp["channel_values"] = {"m": messages(22)}
        cp["channel_versions"] = {"m": t.versions["", head]["m"]}
        await saver.aput(config("t", head), cp, {"source": "loop", "run_id": "B"}, {})
        go.set()
        await delete

    after = await saver.aget_tuple(config("t", "next"))
    assert after is not None
    assert after.checkpoint["channel_values"] == {"m": messages(22)}


async def test_the_matched_and_deleted_counts_are_logged(
    saver: AsyncOpenPostgresCheckpointer, caplog: pytest.LogCaptureFixture
) -> None:
    await _severed_thread(saver)

    with caplog.at_level(logging.INFO, logger="open_postgres_checkpointer.aio"):
        await saver.adelete_for_runs(["A", "C"])

    assert "6 checkpoints of 2 runs matched in 1 threads; 6 checkpoints deleted" in (
        caplog.text
    )


async def test_delete_for_runs_with_empty_run_ids_is_a_silent_noop(
    db: str, caplog: pytest.LogCaptureFixture
) -> None:
    from .conftest import counted_saver

    with caplog.at_level(logging.INFO, logger="open_postgres_checkpointer.aio"):
        async with counted_saver(db) as (saver, statements):
            await saver.adelete_for_runs([])

    assert statements.rowcounts == []
    assert caplog.text == ""
