# pyright: reportPrivateUsage=false
"""``adelete_for_runs`` (docs/architecture.md §7): a run's checkpoints go, everything another run's
checkpoints read stays (ADR-0012 and ADR-0013: no erasure guarantee, chains kept, never refused).

Survivors are compared on values, metadata and writes; a parent in the deleted run is
severed, as upstream's prune severs. Every test on our own writes runs with patches on and
in full-copies mode; on threads only upstream wrote, which a delete writes nothing to, they
are read back through upstream's saver.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import TASKS
from psycopg import AsyncConnection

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
from .conftest import _subgraph_graph, checkpoint_key, without_token
from .test_prune import _HEAD, _blobs, _namespaces, _pre_v4_head, _reads

if TYPE_CHECKING:
    from .conftest import UpstreamWrittenDb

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


# ── threads only upstream wrote ─────────────────────────────────────────────────────
async def _upstream_runs(uri: str, turns: int, *, delta: bool) -> Any:
    """``turns`` runs, ``r-0`` on, of :func:`big_graph` on thread ``runs``, written by
    upstream's saver: LangGraph stamps each run's checkpoints with its ``run_id``. Returns
    the uncompiled graph."""
    builder = big_graph(delta=delta)
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        await run_turns(
            builder.compile(checkpointer=upstream), "runs", turns, run_id="r"
        )
    return builder


async def _upstream_reads(
    upstream: AsyncPostgresSaver, thread: str
) -> dict[tuple[str, str], Any]:
    """Each checkpoint's values, metadata and writes as upstream's ``alist`` reads them,
    keyed as :func:`read_back` keys them. Not ``read_back``: upstream holds its lock across
    ``alist``, so a history read inside the loop never gets it."""
    return {
        checkpoint_key(t)[1:]: (t.checkpoint, t.metadata, t.pending_writes)
        async for t in upstream.alist(config(thread))
    }


async def test_a_run_upstream_wrote_goes_and_the_rest_reads_back_through_upstream_unchanged(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """The survivors read back through upstream's saver as before, and through ours as
    upstream reads them (a severed parent included); no other thread loses a row."""
    uri = upstream_written_db.uri
    await _upstream_runs(uri, 3, delta=False)
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        before = await _upstream_reads(upstream, "runs")
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
            await ours.setup()
            await ours.adelete_for_runs(["r-0"])
            mine = [without_token(t) async for t in ours.alist(config("runs"))]
        after = await _upstream_reads(upstream, "runs")
        theirs = [t async for t in upstream.alist(config("runs"))]
        rest = {
            checkpoint_key(t): t
            async for t in upstream.alist(None)
            if checkpoint_key(t)[0] != "runs"
        }
    survivors = {k for k, v in before.items() if v[1]["run_id"] != "r-0"}

    assert 0 < len(survivors) < len(before)  # r-0 matched some checkpoints, not all
    assert after == {k: before[k] for k in survivors}
    assert mine == theirs
    assert rest == upstream_written_db.checkpoints


async def test_older_runs_upstream_wrote_on_a_delta_thread_keep_the_chain_newer_runs_replay(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """ADR-0013 on upstream's rows: each newer run's checkpoint reads back through
    upstream's saver, and the graph on upstream's saver rebuilds the same state there."""
    uri = upstream_written_db.uri
    older = [f"r-{turn}" for turn in range(6)]
    builder = await _upstream_runs(uri, 12, delta=True)
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        app = builder.compile(checkpointer=upstream)
        before = await _upstream_reads(upstream, "runs")
        newer = {k for k, v in before.items() if v[1]["run_id"] not in older}
        states = {k: (await app.aget_state(config("runs", k[1]))).values for k in newer}
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
            await ours.setup()
            await ours.adelete_for_runs(older)
        after = await _upstream_reads(upstream, "runs")
        states_after = {
            k: (await app.aget_state(config("runs", k[1]))).values for k in newer
        }

    assert {k: after[k] for k in newer} == {k: before[k] for k in newer}
    assert states_after == states
    assert before.keys() > after.keys() > newer  # some older checkpoints kept, not all


async def test_a_pre_v4_heads_sends_parent_in_a_deleted_run_stays_for_upstreams_read(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """A pre-v4 head reads its pending sends from its parent's writes, so the parent stays
    when its run is deleted, as upstream's prune keeps it: the head reads back through
    upstream unchanged, its parent included."""
    uri = upstream_written_db.uri
    await _pre_v4_head(uri)
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(
            """UPDATE checkpoints SET metadata = metadata || jsonb_build_object(
                   'run_id', CASE WHEN checkpoint_id = %s THEN 'new' ELSE 'old' END)
               WHERE thread_id = 'pregel-tasks-01'""",
            (_HEAD,),
        )
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        before = await upstream.aget_tuple(config("pregel-tasks-01"))
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
            await ours.setup()
            await ours.adelete_for_runs(["old"])
            mine = await ours.aget_tuple(config("pregel-tasks-01"))
        after = await upstream.aget_tuple(config("pregel-tasks-01"))
        left = [t async for t in upstream.alist(config("pregel-tasks-01"))]

    assert before is not None
    assert before.checkpoint["channel_values"][TASKS]  # the head has sends
    assert after == before
    assert mine is not None
    assert without_token(mine) == after
    assert len(left) == 2  # the head and the parent holding its sends
