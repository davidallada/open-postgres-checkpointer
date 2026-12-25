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
import operator
import uuid
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import TASKS
from langgraph.graph import END, START, StateGraph
from psycopg.errors import SerializationFailure

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    ThreadConflictError,
    _sql,
)

from ._lifecycle import (
    META,
    PRE_V4_HEAD,
    HandBuiltThread,
    barrier,
    big_graph,
    blobs,
    blobs_read,
    config,
    counts,
    execute,
    head_row,
    install_barrier,
    messages,
    namespaces,
    new_checkpoint,
    paused_before,
    pre_v4_head,
    put_checkpoint,
    read_back,
    read_config,
    root_ids,
    run_turns,
    user_message,
    wait_for_lock,
)
from .conftest import (
    _Chat,
    _chat_graph,
    _DeltaChat,
    _subgraph_graph,
    checkpoint_key,
    counted_saver,
    without_token,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
    )

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


def _extend(state: Any, writes: Sequence[Any]) -> Any:
    return [*state, *(line for write in writes for line in write)]


@asynccontextmanager
async def _delete_paused_before(
    db: str, statement: str, run: str
) -> AsyncGenerator[tuple[asyncio.Task[None], asyncio.Event]]:
    """``adelete_for_runs([run])`` in a task, stopped where it is about to send
    ``statement``, and the event that lets it go on."""
    async with paused_before(db, statement) as (deleter, arrived, go):
        delete = asyncio.create_task(deleter.adelete_for_runs([run]))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        yield delete, go


async def _severed_thread(
    saver: AsyncOpenPostgresCheckpointer,
) -> tuple[HandBuiltThread, set[str]]:
    """Run A (5 checkpoints), run B stacked on A's head (3), a fork of run C rooted inside
    A, then run D at the head; pending writes on B's last. Returns A's ids, which like
    every id here are in order: the latest is the largest."""
    t = HandBuiltThread(saver, "t")
    parent = None
    a: list[str] = []
    for i in range(5):
        parent = await t.put(20 + i, parent=parent, checkpoint_id=f"{i:03}", run_id="A")
        a.append(parent)
    for i in range(3):
        parent = await t.put(
            25 + i, parent=parent, checkpoint_id=f"{5 + i:03}", run_id="B"
        )
    await saver.aput_writes(config("t", parent), [("m", ["survives"])], "task-b")
    await t.put(22, parent=a[1], checkpoint_id="008", run_id="C")
    await t.put(29, parent=parent, checkpoint_id="009", run_id="D")
    return t, set(a)


async def test_survivors_of_a_deleted_run_read_back_their_values_and_writes(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    t, run_a = await _severed_thread(saver)
    before = await read_back(saver, "t")
    stored, bases = await blobs(db, "t")
    survivors = {k for k in before if k[1] not in run_a}

    await saver.adelete_for_runs(["A"])

    after = await read_back(saver, "t")
    assert after == {k: before[k] for k in survivors}
    assert (await blobs(db, "t"))[0] == blobs_read(survivors, t.versions, stored, bases)


async def test_a_deleted_runs_full_copy_stays_while_a_survivors_patch_rests_on_it(
    saver: AsyncOpenPostgresCheckpointer, db: str, full_copies: bool
) -> None:
    """ADR-0012: no erasure guarantee. With patches, a survivor's value is a
    patch on a full copy run A wrote, so that row outlives run A."""
    t, run_a = await _severed_thread(saver)
    a_versions = {("", "m", t.versions["", cid]["m"]) for cid in run_a}

    await saver.adelete_for_runs(["A"])

    left, _ = await blobs(db, "t")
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
    t = HandBuiltThread(saver, "src")
    parent = None
    for i in range(4):
        parent = await t.put(
            20 + i, parent=parent, checkpoint_id=f"{i:03}", run_id="only"
        )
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
    patched = {ns for ns, _, _ in (await blobs(db, "t"))[1]}
    assert bool(patched - {""}) is not full_copies  # the calls hold patches, when on

    await saver.adelete_for_runs(["r-1"])

    for thread in ("t", "dst"):
        assert await read_back(saver, thread) == {k: before[k] for k in kept}, thread
        assert await namespaces(db, thread) == {ns for ns, _ in kept}, thread


class _Memory(TypedDict):
    plain: Annotated[list[str], operator.add]
    delta: Annotated[list[str], DeltaChannel(_extend)]


class _Told(TypedDict):
    told: str


def _remembering_app(saver: AsyncOpenPostgresCheckpointer) -> Any:
    """A graph whose subgraph notes each run told to ``"remember"``, in a history of its own
    (``checkpointer=True``)."""

    def note(state: _Memory) -> _Memory:
        line = f"note-{len(state['plain'])}"
        return {"plain": [line], "delta": [line]}

    memory: Any = StateGraph(_Memory)
    memory.add_node("note", note)
    memory.add_edge(START, "note")
    memory.add_edge("note", END)
    subgraph = memory.compile(checkpointer=True)

    async def call(state: _Told) -> dict[str, Any]:
        if state["told"] == "remember":
            await subgraph.ainvoke({"plain": [], "delta": []})
        return {}

    app: Any = StateGraph(_Told)
    app.add_node("call", call)
    app.add_edge(START, "call")
    app.add_edge("call", END)
    return app.compile(checkpointer=saver)


async def _run(
    app: Any, run_id: str, told: str = "remember", durability: str = "sync"
) -> None:
    await app.ainvoke({"told": told}, config("t", run_id=run_id), durability=durability)


async def _notes(app: Any) -> _Memory:
    return (await app.aget_state(config("t", checkpoint_ns="call"))).values


async def test_a_subgraph_goes_on_from_its_own_history_when_the_run_that_stored_it_goes(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _remembering_app(saver)
    await _run(app, "A")
    await _run(app, "B", told="nothing")

    await saver.adelete_for_runs(["A"])

    await _run(app, "C")
    assert await _notes(app) == {
        "plain": ["note-0", "note-1"],
        "delta": ["note-0", "note-1"],
    }


class _DeletesARun(AsyncOpenPostgresCheckpointer):
    """Deletes the run named in ``victim`` before the next subgraph put: the subgraph has read
    its newest checkpoint and stored nothing yet."""

    victim: str | None = None

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        if self.victim and config.get("configurable", {})["checkpoint_ns"]:
            victim, self.victim = self.victim, None
            await self.adelete_for_runs([victim])
        return await super().aput(config, checkpoint, metadata, new_versions)


async def test_a_subgraph_of_a_live_run_keeps_the_history_it_read_when_that_run_goes(
    db: str,
) -> None:
    async with _DeletesARun.from_conn_string(db) as saver:
        app = _remembering_app(saver)
        await _run(app, "A")
        saver.victim = "A"

        await _run(app, "B")

        assert saver.victim is None
        assert await _notes(app) == {
            "plain": ["note-0", "note-1"],
            "delta": ["note-0", "note-1"],
        }


async def test_state_younger_than_the_newest_root_checkpoint_stays_for_a_run_that_read_it(
    db: str,
) -> None:
    """As a run leaves it that the fence refused, or that stopped at an interrupt again: its
    subgraph stored a checkpoint, and no root one followed. The run that read it has saved no
    root checkpoint either (``durability="exit"``)."""
    async with _DeletesARun.from_conn_string(db) as saver:
        app = _remembering_app(saver)
        await _run(app, "A")
        late = config("t", checkpoint_ns="call", run_id="stopped")
        await app.aupdate_state(late, {"plain": ["late"], "delta": ["late"]})
        saver.victim = "stopped"

        await _run(app, "B", durability="exit")

        assert saver.victim is None
        assert await _notes(app) == {
            "plain": ["note-0", "late", "note-2"],
            "delta": ["note-0", "late", "note-2"],
        }


async def test_a_subgraphs_own_history_goes_back_with_the_thread_when_the_newest_run_goes(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = _remembering_app(saver)
    await _run(app, "A")
    await _run(app, "B")

    await saver.adelete_for_runs(["B"])

    assert await _notes(app) == {"plain": ["note-0"], "delta": ["note-0"]}


async def test_a_run_left_only_in_a_subgraphs_namespace_is_still_deleted(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A subgraph with its own history can outlast the root checkpoints of its run, as
    after an earlier prune, so the run cannot be looked for in root checkpoints alone."""
    for ns, checkpoint_id, run, version in (
        ("sub", "01", "A", "1"),
        ("sub", "02", "B", "2"),
        ("", "03", "B", "2"),
    ):
        await saver.aput(
            config("t", run_id=run, checkpoint_ns=ns),
            new_checkpoint(checkpoint_id, {"m": [run]}, {"m": version}),
            META,
            {"m": version},
        )
    before = await read_back(saver, "t")

    await saver.adelete_for_runs(["A"])

    after = await read_back(saver, "t")
    assert after == {k: before[k] for k in (("sub", "02"), ("", "03"))}
    assert (await blobs(db, "t"))[0] == {("sub", "m", "2"), ("", "m", "2")}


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


async def test_an_unfenced_put_from_the_deleted_head_that_waited_on_the_delete_reads_its_values(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A put without a token goes on from the deleted run's head after the delete took its
    snapshot. Its channel did not change, so its checkpoint names the head's stored value and
    writes none; the delete must keep that value (docs/architecture.md §7), or the channel
    silently reads as missing."""
    t = HandBuiltThread(saver, "t")
    head = await t.put(20, checkpoint_id="000", run_id="A")
    for i, n_messages in enumerate((21, 22), start=1):
        head = await t.put(n_messages, parent=head, checkpoint_id=f"{i:03}", run_id="A")
    cp = new_checkpoint("next", {"m": messages(22)}, dict(t.versions["", head]))
    async with _delete_paused_before(db, _sql.RETAIN_DELETE_SQL, "A") as (delete, go):
        put = asyncio.create_task(saver.aput(config("t", head), cp, META, {}))
        await wait_for_lock(db, marker="opc_thread_head")
        go.set()
        await delete
        await put

    after = await saver.aget_tuple(config("t", "next"))
    assert after is not None
    assert after.checkpoint["channel_values"] == {"m": messages(22)}


@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_a_run_from_the_deleted_head_that_waited_on_the_delete_is_refused(
    saver: AsyncOpenPostgresCheckpointer, db: str, schema: type[Any]
) -> None:
    """Run B read run A's head before the delete committed, and its first put comes while the
    delete holds the thread. The put's own snapshot still shows A's checkpoint. Admitted, B's
    `DeltaChannel` would replay a history that is gone (ADR-0076)."""
    app = _chat_graph(schema).compile(checkpointer=saver)
    await app.ainvoke(user_message("one"), config("t", run_id="A"))
    async with _delete_paused_before(db, _sql.RETAIN_DELETE_SQL, "A") as (delete, go):
        run = asyncio.create_task(
            app.ainvoke(user_message("two"), config("t", run_id="B"))
        )
        await wait_for_lock(db, marker="opc_thread_head")
        go.set()
        await delete
        with pytest.raises(ThreadConflictError):
            await run

    assert await root_ids(db, "t") == []


@pytest.mark.parametrize("schema", [_Chat, _DeltaChat], ids=["plain", "delta"])
async def test_a_delete_a_run_from_its_head_overtook_deletes_nothing_until_it_is_retried(
    saver: AsyncOpenPostgresCheckpointer, db: str, schema: type[Any]
) -> None:
    """Run B goes on from run A's head and commits after the delete took its snapshot, which
    does not show B. The delete fails instead of cutting what B reads, and a retry sees B."""
    app = _chat_graph(schema).compile(checkpointer=saver)
    await app.ainvoke(user_message("one"), config("t", run_id="A"))
    async with _delete_paused_before(db, _sql.RETAIN_HEAD_SQL, "A") as (delete, go):
        returned = await app.ainvoke(user_message("two"), config("t", run_id="B"))
        before = await read_back(saver, "t")
        go.set()
        with pytest.raises(SerializationFailure):
            await delete
    assert await read_back(saver, "t") == before

    await saver.adelete_for_runs(["A"])

    state = await app.aget_state(config("t"))
    assert state.values["messages"] == returned["messages"]


async def test_a_put_under_way_when_its_head_is_deleted_reads_back_after_another_delete(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A put that goes on from the head is uncommitted when a delete of that head comes, and
    a delete of an older run follows. The first must wait for the put. If it did not, it
    would keep the values that head names, and the second, seeing neither the head nor the
    put, would take them."""
    t = HandBuiltThread(saver, "t")
    parent = await t.put(20, checkpoint_id="000", run_id="old")
    parent = await t.put(21, parent=parent, checkpoint_id="001", run_id="kept")
    head = await t.put(22, parent=parent, checkpoint_id="002", run_id="newest")
    read = await read_config(saver, "t")
    cp = new_checkpoint("003", {"m": messages(22)}, dict(t.versions["", head]))
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(saver.aput(read, cp, META, {}))
        await held.reached()
        delete = asyncio.create_task(saver.adelete_for_runs(["newest"]))
        await held.reached(waiting=2)
        await held.release()
        await put
        with pytest.raises(SerializationFailure):
            await delete
    await saver.adelete_for_runs(["newest"])
    await saver.adelete_for_runs(["old"])

    after = await saver.aget_tuple(config("t", "003"))
    assert after is not None
    assert after.checkpoint["channel_values"] == {"m": messages(22)}


async def test_deleting_an_older_run_leaves_the_head_row_so_a_live_run_goes_on(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _severed_thread(saver)
    before = await head_row(db, "t")
    read = await read_config(saver, "t")

    await saver.adelete_for_runs(["A", "B"])

    assert await head_row(db, "t") == before
    await put_checkpoint(saver, read, "010", ["goes on"])
    assert (await root_ids(db, "t"))[-1] == "010"


async def test_our_first_put_to_upstreams_thread_is_refused_by_a_delete_under_way(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The thread has no head row (ADR-0020), so the put waits on the checkpoint it goes on
    from (ADR-0078)."""
    first = new_checkpoint("01", {"m": ["v"]}, {"m": "01"})
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput(config("t"), first, {**META, "run_id": "A"}, {"m": "01"})
    read = await read_config(saver, "t")
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        deleting = asyncio.create_task(saver.adelete_for_runs(["A"]))
        await held.reached()
        put = asyncio.create_task(put_checkpoint(saver, read, "02", ["v"]))
        await held.reached(2)
        await held.release()
        await deleting

        with pytest.raises(ThreadConflictError):
            await put

    assert await root_ids(db, "t") == []


@pytest.mark.parametrize(
    ("first_run", "left"), [("kept", ["01"]), ("A", [])], ids=["one-left", "none-left"]
)
async def test_a_retry_of_the_put_that_stored_a_deleted_head_does_not_bring_it_back(
    saver: AsyncOpenPostgresCheckpointer, db: str, first_run: str, left: list[str]
) -> None:
    first = new_checkpoint("01", {"m": ["first"]}, {"m": "01"})
    await saver.aput(config("t"), first, {**META, "run_id": first_run}, {"m": "01"})
    read = await read_config(saver, "t")
    second = new_checkpoint("02", {"m": ["gone"]}, {"m": "02"})
    await saver.aput(read, second, {**META, "run_id": "A"}, {"m": "02"})
    await saver.adelete_for_runs(["A"])

    with pytest.raises(ThreadConflictError):
        await saver.aput(read, second, {**META, "run_id": "A"}, {"m": "02"})

    assert await root_ids(db, "t") == left


async def test_a_run_that_reads_after_its_head_was_deleted_goes_on_from_the_newest_left(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _severed_thread(saver)
    await saver.adelete_for_runs(["D"])
    head = await head_row(db, "t")
    assert head is not None
    assert head[0] == "008"

    read = await read_config(saver, "t")
    await put_checkpoint(saver, read, "010", ["goes on"])

    after = await saver.aget_tuple(config("t"))
    assert after is not None
    assert without_token(after).parent_config == config("t", "008", checkpoint_ns="")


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
    await pre_v4_head(uri)
    await execute(
        uri,
        """UPDATE checkpoints SET metadata = metadata || jsonb_build_object(
               'run_id', CASE WHEN checkpoint_id = %s THEN 'new' ELSE 'old' END)
           WHERE thread_id = 'pregel-tasks-01'""",
        (PRE_V4_HEAD,),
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
