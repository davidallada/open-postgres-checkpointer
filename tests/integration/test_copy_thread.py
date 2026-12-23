"""``acopy_thread`` (docs/architecture.md §7): the copy reads back as its source does, in one snapshot.

Sources carry patches and ``DeltaChannel``s; the races hold a put or the copy inside its
statement to pin which side of the copy's snapshot the put lands. Tests on the ``saver``
fixture run with patches on and in full-copies mode; the refusals while rehydrate has
patching off run with patches.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import TASKS
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer._errors import CheckpointerError

from ._lifecycle import (
    backdate,
    barrier,
    big_graph,
    blobs,
    config,
    counts,
    execute,
    fetch,
    head_row,
    install_barrier,
    messages,
    pre_v4_head,
    put_checkpoint,
    read_back,
    root_ids,
    run_turns,
)
from .conftest import _subgraph_graph

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

    from langgraph.checkpoint.base import CheckpointTuple
    from psycopg import AsyncConnection

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


async def _source(saver: AsyncOpenPostgresCheckpointer, thread: str) -> Any:
    """A thread of 6 runs of :func:`big_graph`, a fork off its second run, and pending
    writes on its head; returns the compiled graph."""
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, thread, 6)
    history = [s async for s in app.aget_state_history(config(thread))]
    fork_at = history[-4].config  # an early checkpoint: the fork's branch is long
    await app.ainvoke({"messages": [{"role": "user", "content": "fork"}]}, fork_at)
    head = await saver.aget_tuple(config(thread))
    assert head is not None
    await saver.aput_writes(head.config, [("notes", ["pending"])], "task-pw")
    return app


async def _ids_and_parents(
    saver: AsyncOpenPostgresCheckpointer, thread: str
) -> list[tuple[str, str | None]]:
    return [
        (
            t.config.get("configurable", {})["checkpoint_id"],
            t.parent_config.get("configurable", {})["checkpoint_id"]
            if t.parent_config
            else None,
        )
        async for t in saver.alist(config(thread))
    ]


async def test_copy_reads_back_as_its_source_with_patches_and_delta_channels(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = await _source(saver, "src")
    source = await read_back(saver, "src")

    await saver.acopy_thread("src", "dst")

    assert await read_back(saver, "dst") == source
    assert await _ids_and_parents(saver, "dst") == await _ids_and_parents(saver, "src")
    for _, checkpoint_id in source:
        copied = await app.aget_state(config("dst", checkpoint_id))
        original = await app.aget_state(config("src", checkpoint_id))
        assert copied.values == original.values
    # the fixture reaches what the copy must carry: patches (when on) and delta replays
    assert (
        (await counts(db, "src"))["opc_blob_patch"] > 0
    ) is not saver.full_copies_only
    assert sum(1 for *_, history in source.values() if history) >= 10
    assert await counts(db, "dst") == await counts(db, "src")


async def test_copy_reads_back_subgraph_calls_and_their_patches(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = _subgraph_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 3)
    source = await read_back(saver, "src")

    await saver.acopy_thread("src", "dst")

    assert await read_back(saver, "dst") == source
    assert await counts(db, "dst") == await counts(db, "src")
    assert len({ns for ns, _ in source if ns}) == 3  # a call namespace per turn
    patched = {ns for ns, _, _ in (await blobs(db, "src"))[1]}
    # the calls hold patches, when on
    assert bool(patched - {""}) is not saver.full_copies_only


async def test_a_writes_only_source_gives_its_copy_its_writes_and_a_new_generation(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Writes land before their checkpoint's put, so a source can hold only writes: the
    copy carries them, and a head row (no head, a new generation) a sweep finds them by."""
    await saver.aput_writes(config("src", "01"), [("notes", ["pending"])], "task")

    await saver.acopy_thread("src", "dst")

    assert await counts(db, "dst") == await counts(db, "src")
    (_, dst_head, dst_seq), (_, _, src_seq) = await fetch(
        db, "SELECT thread_id, head_id, seq FROM opc_thread_head ORDER BY thread_id"
    )
    assert dst_head is None
    assert dst_seq != src_seq


async def test_copy_of_a_missing_source_leaves_the_destination_empty(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await saver.acopy_thread("no-such-thread", "dst")

    assert set((await counts(db, "dst")).values()) == {0}


async def test_copy_of_a_missing_source_leaves_a_stale_destination_head_row_as_it_was(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await run_turns(big_graph().compile(checkpointer=saver), "dst", 1)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("dst")  # leaves our head row
    before = await head_row(db, "dst")

    await saver.acopy_thread("no-such-thread", "dst")

    assert before is not None
    assert await head_row(db, "dst") == before


async def test_a_copy_over_a_stale_head_row_is_not_swept_as_idle(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Upstream's delete leaves the target's head row, last touched long ago: the copy is a
    new thread, so it expires a whole idle period from now."""
    await put_checkpoint(saver, config("dst"), "01")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("dst")
    await backdate(db, "dst")
    await put_checkpoint(saver, config("src"), "02")

    await saver.acopy_thread("src", "dst")
    await saver.asweep_expired(timedelta(hours=1))

    assert await root_ids(db, "dst") == ["02"]


async def test_a_copys_head_is_the_newest_root_checkpoint_not_a_subgraphs(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A run stopped inside a subgraph leaves its newest checkpoint there."""
    await put_checkpoint(saver, config("src"), "01")
    await put_checkpoint(saver, config("src", checkpoint_ns="child:1"), "02")

    await saver.acopy_thread("src", "dst")

    assert (await head_row(db, "dst") or (None,))[0] == "01"


async def _a_checkpoint(saver: AsyncOpenPostgresCheckpointer, db: str) -> str:
    await run_turns(big_graph().compile(checkpointer=saver), "dst", 1)
    return "dst"


async def _writes_only(saver: AsyncOpenPostgresCheckpointer, db: str) -> str:
    await saver.aput_writes(config("dst", "01"), [("notes", ["pending"])], "task")
    return "dst"


async def _blobs_only(saver: AsyncOpenPostgresCheckpointer, db: str) -> str:
    """A thread whose only run was deleted keeps its newest checkpoint's values."""
    await run_turns(big_graph().compile(checkpointer=saver), "dst", 1, run_id="r")
    await saver.adelete_for_runs(["r-0"])
    left = await counts(db, "dst")
    assert (left["checkpoints"], left["checkpoint_writes"]) == (0, 0)
    assert left["checkpoint_blobs"] > 0
    return "dst"


async def _itself(saver: AsyncOpenPostgresCheckpointer, db: str) -> str:
    return "src"


@pytest.mark.parametrize(
    "occupy",
    [_a_checkpoint, _writes_only, _blobs_only, _itself],
    ids=["checkpoint", "writes-only", "blobs-only", "itself"],
)
async def test_a_refused_copy_leaves_the_destination_untouched(
    saver: AsyncOpenPostgresCheckpointer,
    db: str,
    occupy: Callable[[AsyncOpenPostgresCheckpointer, str], Awaitable[str]],
) -> None:
    await _source(saver, "src")
    target = await occupy(saver, db)
    before = await counts(db, target)

    with pytest.raises(ValueError, match="already exists"):
        await saver.acopy_thread("src", target)

    assert await counts(db, target) == before


async def test_concurrent_copies_to_one_destination_one_wins_the_loser_gets_value_error(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """From two different sources, so their checkpoint ids differ and only the copies'
    serialization, not a key collision, can stop both from landing. The overlap is
    pinned: the first copy is held inside its statement, rows written but not
    committed, until the second has started and waits."""
    await _source(saver, "src-a")
    await _source(saver, "src-b")
    a_rows = await counts(db, "src-a")
    await install_barrier(db, "checkpoints", "dst")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as other,
        barrier(db) as held,
    ):
        first = asyncio.create_task(saver.acopy_thread("src-a", "dst"))
        await held.reached()
        second = asyncio.create_task(other.acopy_thread("src-b", "dst"))
        await held.reached(2)
        # the second waits on the copy lock (`_sql.COPY_LOCK_SQL`'s two-key advisory lock)
        assert await fetch(
            db,
            """SELECT count(*) FROM pg_locks
               WHERE locktype = 'advisory' AND NOT granted
                 AND classid = 1869636468 AND objsubid = 2""",
        ) == [(1,)]
        await held.release()
        await first
        with pytest.raises(ValueError, match="already exists"):
            await second

    assert await counts(db, "dst") == a_rows


async def test_a_copy_cancelled_inside_its_statement_leaves_the_destination_empty(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Cancelled with its rows written but not committed: the statement is cancelled on
    the server and rolled back, so the copy lock is free and a copy run again lands."""
    await _source(saver, "src")
    rows = await counts(db, "src")
    await install_barrier(db, "checkpoints", "dst")
    async with barrier(db) as held:
        copy = asyncio.create_task(saver.acopy_thread("src", "dst"))
        await held.reached()
        copy.cancel()
        with pytest.raises(asyncio.CancelledError):
            await copy
        assert set((await counts(db, "dst")).values()) == {0}
        await held.release()

    await saver.acopy_thread("src", "dst")

    assert await counts(db, "dst") == rows


async def test_a_put_to_the_source_after_the_copys_snapshot_is_not_copied(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The copy's statement is held inside, after its snapshot, while a run on the source
    commits a checkpoint: the copy is the source as it was, every row of it."""
    app = await _source(saver, "src")
    before = await read_back(saver, "src")
    before_rows = await counts(db, "src")
    await install_barrier(db, "checkpoints", "dst")
    async with barrier(db) as held:
        copy = asyncio.create_task(saver.acopy_thread("src", "dst"))
        await held.reached()
        await run_turns(app, "src", 1)
        await held.release()
        await copy

    assert await read_back(saver, "dst") == before
    assert await counts(db, "dst") == before_rows
    assert len(await read_back(saver, "src")) > len(before)


async def test_a_put_to_the_source_committing_during_the_copy_is_not_copied(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The other order: a put on the source is held inside its statement, written but not
    committed, while the copy runs; the copy neither waits for it nor sees any of it."""
    await _source(saver, "src")
    before = await read_back(saver, "src")
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    await install_barrier(db, "checkpoints", "src")
    async with barrier(db) as held:
        put = asyncio.create_task(
            saver.aput(
                head.config,
                {**head.checkpoint, "id": str(uuid.uuid1())},
                head.metadata,
                {},
            )
        )
        await held.reached()
        # a hang guard, not a latency claim: a copy that waited would wait on the barrier
        async with asyncio.timeout(30):
            await saver.acopy_thread("src", "dst")
        await held.release()
        await put

    assert await read_back(saver, "dst") == before


async def _head_is_newest(db: str, thread: str) -> bool:
    """Whether ``thread``'s head row names its newest root checkpoint, as every put leaves
    it: a head behind it fences the run that wrote the newer one, and the sweeper reads a
    newer checkpoint as upstream's activity and never expires the thread."""
    rows = await fetch(
        db,
        """SELECT h.head_id = (SELECT max(checkpoint_id) FROM checkpoints
                              WHERE thread_id = h.thread_id AND checkpoint_ns = '')
           FROM opc_thread_head h WHERE h.thread_id = %s""",
        (thread,),
    )
    return bool(rows) and rows[0][0] is True


async def test_a_put_to_the_destination_committing_during_the_copy_makes_it_refuse(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A put to the empty destination is held inside its statement, written but not
    committed, when the copy starts: the copy waits for it, then refuses, as if the put had
    come first, and the put's head row stands."""
    await _source(saver, "src")
    await install_barrier(db, "checkpoints", "dst")
    async with barrier(db) as held:
        put = asyncio.create_task(saver.aput(config("dst"), empty_checkpoint(), {}, {}))
        await held.reached()
        copy = asyncio.create_task(saver.acopy_thread("src", "dst"))
        await held.reached(waiting=2)
        await held.release()
        await put
        with pytest.raises(ValueError, match="already exists"):
            await copy

    assert (await counts(db, "dst"))["checkpoints"] == 1
    assert await _head_is_newest(db, "dst")


async def test_a_put_to_the_destination_colliding_with_the_copys_rows_makes_it_refuse(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The same race with the source's own head put to the destination: the copy's rows
    collide with the put's on their keys, and the copy refuses with ValueError, not the
    database's unique violation."""
    await _source(saver, "src")
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    await install_barrier(db, "checkpoints", "dst")
    async with barrier(db) as held:
        put = asyncio.create_task(
            saver.aput(
                config("dst"),
                head.checkpoint,
                head.metadata,
                head.checkpoint["channel_versions"],
            )
        )
        await held.reached()
        copy = asyncio.create_task(saver.acopy_thread("src", "dst"))
        await held.reached(waiting=2)
        await held.release()
        await put
        with pytest.raises(ValueError, match="already exists"):
            await copy

    assert (await counts(db, "dst"))["checkpoints"] == 1


async def test_a_put_to_the_destination_arriving_during_the_copy_lands_after_it(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The other order: the copy is held inside its statement when a put to the
    destination arrives; the put waits for the copy, lands on top of it, and its
    checkpoint becomes the head."""
    await _source(saver, "src")
    source_rows = await counts(db, "src")
    await install_barrier(db, "checkpoints", "dst")
    async with barrier(db) as held:
        copy = asyncio.create_task(saver.acopy_thread("src", "dst"))
        await held.reached()
        put = asyncio.create_task(saver.aput(config("dst"), empty_checkpoint(), {}, {}))
        await held.reached(waiting=2)
        await held.release()
        await copy
        await put

    assert (await counts(db, "dst"))["checkpoints"] == source_rows["checkpoints"] + 1
    assert await _head_is_newest(db, "dst")


async def test_copy_refuses_a_patched_source_while_rehydrate_has_patching_off(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await _source(saver, "src")
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(CheckpointerError, match="rehydrate"):
            await saver.acopy_thread("src", "dst")

    assert set((await counts(db, "dst")).values()) == {0}


async def test_copy_refuses_a_source_with_compressed_writes_while_rehydrate_has_patching_off(
    db: str, ours_full: AsyncOpenPostgresCheckpointer
) -> None:
    last = await ours_full.aput(config("src"), empty_checkpoint(), {}, {})
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await saver.aput_writes(last, [("m", "x" * 2000)], "task")
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(CheckpointerError, match="compressed pending writes"):
            await saver.acopy_thread("src", "dst")

    assert set((await counts(db, "dst")).values()) == {0}


async def test_copy_refuses_a_source_with_only_compressed_values_while_rehydrate_has_patching_off(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await put_checkpoint(saver, config("src"), "01", messages(20))
    assert (await counts(db, "src"))["checkpoint_writes"] == 0
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        with pytest.raises(CheckpointerError, match="compressed values"):
            await saver.acopy_thread("src", "dst")

    assert set((await counts(db, "dst")).values()) == {0}


async def test_copying_an_absent_thread_onto_itself_is_a_noop(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await saver.acopy_thread("absent", "absent")
    assert set((await counts(db, "absent")).values()) == {0}


@pytest.fixture
async def dict_row_saver(db: str) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db,
        kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
        open=False,
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        yield saver


async def test_copy_thread_on_a_dict_row_pool_copies_the_source(
    dict_row_saver: AsyncOpenPostgresCheckpointer,
) -> None:
    written = await dict_row_saver.aput(config("src"), empty_checkpoint(), {}, {})

    await dict_row_saver.acopy_thread("src", "dst")

    copied = [t.config async for t in dict_row_saver.alist(config("dst"))]
    assert [c.get("configurable", {})["checkpoint_id"] for c in copied] == [
        written.get("configurable", {})["checkpoint_id"]
    ]


async def test_copy_thread_on_a_dict_row_pool_refuses_an_occupied_target(
    dict_row_saver: AsyncOpenPostgresCheckpointer,
) -> None:
    await dict_row_saver.aput(config("src"), empty_checkpoint(), {}, {})
    await dict_row_saver.aput(config("dst"), empty_checkpoint(), {}, {})

    with pytest.raises(ValueError, match="already exists"):
        await dict_row_saver.acopy_thread("src", "dst")


def _renamed(t: CheckpointTuple, thread: str) -> CheckpointTuple:
    """``t`` as it would read on ``thread``: only the configs name the thread."""

    def rename(conf: Any) -> Any:
        if conf is None:
            return None
        return {**conf, "configurable": {**conf["configurable"], "thread_id": thread}}

    return t._replace(config=rename(t.config), parent_config=rename(t.parent_config))


async def test_copies_of_adopted_upstream_threads_read_back_as_their_sources(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """Threads only upstream wrote, the corpus's included and one whose head is a pre-v4
    checkpoint reading its sends from its parent's writes: each copy reads back, through
    upstream's saver and through a graph on ours, as its source does."""
    uri = upstream_written_db.uri
    await pre_v4_head(uri)
    threads = sorted({key[0] for key in upstream_written_db.checkpoints})
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
        await ours.setup()
        for thread in threads:
            await ours.acopy_thread(thread, f"copy-{thread}")
        sends = await ours.aget_tuple(config("copy-pregel-tasks-01"))
        states = {
            thread: (
                await builder.compile(checkpointer=ours).aget_state(
                    config(f"copy-{thread}")
                )
            ).values
            for thread, (builder, _) in upstream_written_db.states.items()
        }

    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        sources = {
            thread: [
                _renamed(t, f"copy-{thread}")
                async for t in upstream.alist({"configurable": {"thread_id": thread}})
            ]
            for thread in threads
        }
        copies = {
            thread: [
                t
                async for t in upstream.alist(
                    {"configurable": {"thread_id": f"copy-{thread}"}}
                )
            ]
            for thread in threads
        }
        pre_v4 = await upstream.aget_tuple(config("pregel-tasks-01"))

    assert "pregel-tasks-01" in threads
    assert copies == sources
    assert states == {
        thread: snapshot.values
        for thread, (_, snapshot) in upstream_written_db.states.items()
    }
    assert sends is not None
    assert pre_v4 is not None
    assert pre_v4.checkpoint["channel_values"][TASKS]  # the head has sends
    assert (
        sends.checkpoint["channel_values"][TASKS]
        == (pre_v4.checkpoint["channel_values"][TASKS])
    )
