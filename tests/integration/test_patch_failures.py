"""Patch storage (docs/architecture.md §4-§5) under failure and concurrency against real
Postgres: upstream's prune and a base pruned under a writer, version strings that
coincide, a failure at each statement, cancellation, concurrent runs and readers, and a
corrupted patch or missing side row raising ``PatchError``.

Values are message lists that grow by one message per checkpoint, as in
``test_patch_storage.py``.
"""

from __future__ import annotations

import asyncio
import itertools
import random
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Literal, LiteralString, TypedDict

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph
from psycopg import AsyncConnection, sql
from psycopg.errors import ForeignKeyViolation

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    PatchError,
    _sql,
)
from open_postgres_checkpointer.ext import (
    aexport_thread,
    aget_channel_history,
    aget_channel_values,
    aimport_thread,
)

from ._lifecycle import (
    FULL_TYPE,
    META,
    PATCH_TYPE,
    all_read_back,
    config,
    execute,
    fetch,
    grow,
    messages,
    put_step,
    put_values,
    run_value,
    step_value,
    stored_forms,
    versioned_checkpoint,
    wait_for_lock,
)

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration


# ── upstream's prune, a base pruned under a writer, coinciding versions ──────


async def test_an_upstream_prune_that_would_drop_a_kept_patchs_base_fails_whole(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    await grow(ours, "t", 6)  # the latest value is a patch on checkpoint 1's full copy
    before = await stored_forms(db, "t")

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        with pytest.raises(ForeignKeyViolation):
            await upstream.aprune(["t"], strategy="keep_latest")

    assert await stored_forms(db, "t") == before
    assert await all_read_back(fresh_reader, "t") == 6


async def test_a_writer_whose_base_was_pruned_by_another_process_writes_a_full_copy(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    # `ours` holds checkpoint 1's full copy as its base
    last = await grow(ours, "t", 5)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as other:
        handed = await put_step(other, last, 6, step_value(6))
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aprune(["t"], strategy="keep_latest")  # takes 1-5 and their rows

    await put_step(ours, handed, 7, step_value(7))

    assert [(v, t) for v, t, _ in await stored_forms(db, "t")] == [
        ("06", "msgpack"),
        ("07", FULL_TYPE),
    ]
    assert await all_read_back(ours, "t") == 2
    assert await all_read_back(fresh_reader, "t") == 2


async def test_a_put_with_one_of_its_two_bases_pruned_is_stored(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """The base that is left does not stand in for the one that is gone."""
    a, b = random.Random(1).randbytes(6000), random.Random(2).randbytes(6000)
    await put_values(ours, "t", "01", {"a": a, "b": b})
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        rewritten = {"a": random.Random(3).randbytes(6000), "b": b + b"1"}
        await put_values(other, "t", "02", rewritten, parent="01")
        await other.aprune(["t"])
    assert await fetch(
        db, "SELECT channel FROM checkpoint_blobs WHERE version LIKE 'v-01-%%'"
    ) == [("b",)]
    values = {"a": a + b"2", "b": b + b"2"}

    # `ours` still holds both of checkpoint 1's copies as its bases
    await put_values(ours, "t", "03", values, parent="02")

    read = await fresh_reader.aget_tuple(config("t"))
    assert read is not None
    assert read.checkpoint["channel_values"] == values


async def test_threads_whose_version_strings_coincide_read_their_own_values(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    configs = {"t1": config("t1"), "t2": config("t2")}
    for step in range(1, 6):
        for thread, run in (("t1", ""), ("t2", "x")):
            # the same version strings in both threads, different contents
            value = run_value(run, step) if run else step_value(step)
            configs[thread] = await ours.aput(
                configs[thread],
                versioned_checkpoint(f"c{run}{step:02}", value, f"{step:02}"),
                META,
                {"m": f"{step:02}"},
            )

    for reader in (ours, fresh_reader):
        for thread in ("t1", "t2"):
            assert await all_read_back(reader, thread) == 5
    for thread in ("t1", "t2"):
        assert any(t == PATCH_TYPE for _, t, _ in await stored_forms(db, thread))


async def _put_coinciding(
    saver: AsyncOpenPostgresCheckpointer,
    parent: RunnableConfig,
    step: int,
    run: str,
) -> RunnableConfig:
    """Checkpoint ``c{run}{step}`` holding ``run_value(run, step)`` (``step_value(step)``
    with no run) at version ``{step}``, the same string whatever the run."""
    value = run_value(run, step) if run else step_value(step)
    return await saver.aput(
        parent,
        versioned_checkpoint(f"c{run}{step:02}", value, f"{step:02}"),
        META,
        {"m": f"{step:02}"},
    )


async def _patched_on(db: str, thread: str) -> dict[str, str]:
    """The base version of each patch in ``thread``, by the patch's version."""
    return dict(
        await fetch(
            db,
            "SELECT version, base_version FROM opc_blob_patch WHERE thread_id = %s",
            (thread,),
        )
    )


async def test_a_warm_saver_reads_back_a_deleted_and_recreated_thread_with_coinciding_versions(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """Deleting a thread forgets its cached bases. Another saver recreates the thread with
    the same version strings, so a base kept from before the delete would carry the
    version of the new full copy but the deleted content: the database would refuse the next
    patch, and the value would be stored whole."""
    await grow(ours, "t", 5)
    await ours.adelete_thread("t")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        last = await _put_coinciding(other, config("t"), 1, "x")

    for step in range(2, 6):
        last = await _put_coinciding(ours, last, step, "x")

    assert await all_read_back(ours, "t") == 5
    assert await all_read_back(fresh_reader, "t") == 5
    assert await stored_forms(db, "t") == [
        ("01", FULL_TYPE, None),
        *[(f"{i:02}", PATCH_TYPE, "01") for i in range(2, 6)],
    ]


@pytest.mark.parametrize("ns", ["", "sub"])
async def test_a_warm_saver_goes_on_with_a_thread_another_process_recreated(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    ns: str,
) -> None:
    """Another process deletes and recreates the thread, so nothing drops the base ``ours``
    holds: version 01's deleted bytes. The run's opening read is sent version 01's new bytes,
    so the next put must not patch against the old ones."""
    conf = config("t", checkpoint_ns=ns)
    await _put_coinciding(ours, conf, 1, "")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        await other.adelete_thread("t")
        await _put_coinciding(other, conf, 1, "x")

    read = await ours.aget_tuple(conf)
    assert read is not None
    await _put_coinciding(ours, read.config, 2, "x")

    assert await all_read_back(fresh_reader, "t", ns) == 2
    # the read had the new base in hand, so the put was not refused
    assert ours.stats().fk_retries == 0
    assert await _patched_on(db, "t") == {"02": "01"}


@pytest.mark.parametrize("ns", ["", "sub"])
async def test_a_put_on_a_thread_recreated_since_the_last_read_is_no_patch_on_the_old_base(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    ns: str,
) -> None:
    """As above without the read, so only the put can find out. The fence admits it: it
    carries no token, or is a subgraph's."""
    conf = config("t", checkpoint_ns=ns)
    await _put_coinciding(ours, conf, 1, "")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        await other.adelete_thread("t")
        last = await _put_coinciding(other, conf, 1, "x")

    last = await _put_coinciding(ours, last, 2, "x")
    await _put_coinciding(ours, last, 3, "x")

    assert await all_read_back(fresh_reader, "t", ns) == 3
    assert ours.stats().fk_retries == 1
    assert await _patched_on(db, "t") == {"03": "02"}


@pytest.mark.parametrize("ns", ["", "sub"])
async def test_a_held_full_copy_another_process_replaced_with_a_patch_is_no_base(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    ns: str,
) -> None:
    """An imported thread holds only full copies; a copied one keeps its source's patches.
    Another process replaces the import with a copy of the same source between a read and a
    put the fence does not cover. The version and the value ``ours`` holds are still right,
    but the stored row is now a patch, and a patch on a patch cannot be read."""
    last = config("source", checkpoint_ns=ns)
    for step in range(1, 6):
        last = await put_step(ours, last, step, step_value(step))
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        bundle = await aexport_thread(other, "source")
        assert bundle is not None
        await aimport_thread(other, bundle, target_thread_id="t")
        # holds version 05, a full copy
        assert await ours.aget_tuple(config("t", checkpoint_ns=ns)) is not None
        await other.adelete_thread("t")
        await other.acopy_thread("source", "t")  # version 05 is a patch on 01

    await put_step(ours, config("t", "c05", checkpoint_ns=ns), 6, step_value(6))

    assert await all_read_back(fresh_reader, "t", ns) == 6
    assert "06" not in await _patched_on(db, "t")


@pytest.mark.parametrize("ns", ["", "sub"])
async def test_a_put_that_waited_for_its_threads_replacement_does_not_trust_its_snapshot(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    ns: str,
) -> None:
    """The put starts while one transaction deletes the thread and stores another in its
    place, and waits for the head row. Its snapshot still shows the base it holds, so the
    row it looks up there is the right one; the stored one no longer is."""
    conf = config("t", checkpoint_ns=ns)
    last = await _put_coinciding(ours, conf, 1, "")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        await _put_coinciding(other, config("new", checkpoint_ns=ns), 1, "x")

    async with (
        await AsyncConnection.connect(db, autocommit=True) as conn,
        conn.transaction(),
    ):
        for table in ("opc_thread_head", "checkpoints", "checkpoint_blobs"):
            await conn.execute(
                sql.SQL("DELETE FROM {} WHERE thread_id = 't'").format(
                    sql.Identifier(table)
                )
            )
            await conn.execute(
                sql.SQL("UPDATE {} SET thread_id = 't' WHERE thread_id = 'new'").format(
                    sql.Identifier(table)
                )
            )
        put = asyncio.create_task(_put_coinciding(ours, last, 2, "x"))
        await wait_for_lock(db, marker="opc_patching_off")
    await put

    assert await all_read_back(fresh_reader, "t", ns) == 2
    assert await _patched_on(db, "t") == {}


async def test_a_base_replaced_again_while_its_put_is_sent_again_gets_a_full_copy(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The base's row was replaced by one with the same value, so the refused put sends the
    same patch again. By then the row has been replaced once more."""
    replace = "UPDATE checkpoint_blobs SET blob = blob WHERE thread_id = 't'"
    last = await put_step(ours, config("t"), 1, step_value(1))
    await execute(db, replace)
    fetch_rows = ours._fetch

    async def then_replaced(query: LiteralString, params: Any) -> Any:
        rows = await fetch_rows(query, params)
        if query == _sql.HELD_BASES_SQL:
            await execute(db, replace)
        return rows

    monkeypatch.setattr(ours, "_fetch", then_replaced)
    last = await put_step(ours, last, 2, step_value(2))
    await put_step(ours, last, 3, step_value(3))

    assert await all_read_back(fresh_reader, "t") == 3
    assert await _patched_on(db, "t") == {"03": "02"}  # 02 is stored whole


async def _thread_to_copy(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    content: str,
    values: dict[str, Any],
) -> None:
    """Three checkpoints in the root and in ``sub``, at versions ``01`` to ``03`` in every
    such thread. Records the value of each checkpoint id in ``values``."""
    for ns in ("", "sub"):
        last = config(thread, checkpoint_ns=ns)
        for step in range(1, 4):
            checkpoint_id, version = f"c{thread}{ns}{step:02}", f"{step:02}"
            values[checkpoint_id] = run_value(content, step)[::-1]
            last = await saver.aput(
                last,
                versioned_checkpoint(checkpoint_id, values[checkpoint_id], version),
                META,
                {"m": version},
            )


async def test_a_warm_writer_racing_deletes_and_copies_leaves_every_value_readable(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """``ours`` reads and puts on a thread while another saver deletes it and puts a copy of
    another thread in its place, again and again. The copies hold the same versions, as the
    same values stored whole (``full``) or as patches (``patched``), or as other values."""
    rng = random.Random(0)
    values: dict[str, Any] = {}
    names = itertools.count()
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as other,
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=True
        ) as plain,
    ):
        await _thread_to_copy(other, "patched", "x", values)
        await _thread_to_copy(plain, "full", "x", values)
        await _thread_to_copy(other, "different", "y", values)

        async def replace_it() -> None:
            for _ in range(rng.randint(1, 3)):
                await asyncio.sleep(rng.random() * 0.01)
                await other.adelete_thread("t")
                with suppress(ValueError):  # a put to the thread came first
                    await other.acopy_thread(
                        rng.choice(["patched", "full", "different"]), "t"
                    )

        async def write() -> None:
            conf = config("t", checkpoint_ns=rng.choice(["", "sub"]))
            value: Any = []
            for _ in range(rng.randint(2, 5)):
                if not value or rng.random() < 0.4:
                    read = await ours.aget_tuple(conf)
                    if read is None:
                        continue
                    value = read.checkpoint["channel_values"]["m"]
                await asyncio.sleep(rng.random() * 0.005)
                value = [*value, *messages(1)]
                n = f"w{next(names):05}"  # its own version, above every copied one
                values[n] = value
                # no token, so the fence lets it in whatever happened to the thread
                await ours.aput(conf, versioned_checkpoint(n, value, n), META, {"m": n})

        for _ in range(40):
            await asyncio.gather(replace_it(), write())
            for ns in ("", "sub"):
                conf = config("t", checkpoint_ns=ns)
                async for t in fresh_reader.alist(conf):
                    checkpoint_id = t.config.get("configurable", {})["checkpoint_id"]
                    assert t.checkpoint["channel_values"]["m"] == values[checkpoint_id]

    stats = ours.stats()
    # puts did meet replaced bases, and most of them still patched
    assert stats.fk_retries > 0
    assert stats.patch_writes > stats.full_copy_writes


async def test_an_ext_read_that_meets_a_stale_base_forgets_it(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """``aget_tuple`` drops a held base whose bytes are not the stored ones, because a put
    that patches against it stores a value no other saver can read. An ``ext`` read that
    finds the same must drop it too."""
    await grow(ours, "t", 5)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        await other.adelete_thread("t")
        last = await _put_coinciding(other, config("t"), 1, "x")
        last = await _put_coinciding(other, last, 2, "x")  # a patch on version 01

    read = await aget_channel_values(ours, config("t"), ["m"])
    assert read == {"m": run_value("x", 2)}
    await _put_coinciding(ours, last, 3, "x")

    assert await all_read_back(fresh_reader, "t") == 3


async def test_an_ext_read_sent_other_bytes_than_the_held_base_forgets_it(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """The value read is the base's own version, so no patch fails against the held one."""
    await grow(ours, "t", 5)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        await other.adelete_thread("t")
        last = await _put_coinciding(other, config("t"), 1, "x")

    read = await aget_channel_values(ours, config("t"), ["m"])
    assert read == {"m": run_value("x", 1)}
    await _put_coinciding(ours, last, 2, "x")

    assert await all_read_back(fresh_reader, "t") == 2


async def test_a_channel_history_that_meets_a_stale_base_forgets_it(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """The whole history also yields the base's own version, so the database sends its bytes
    and the read is right whatever ``ours`` holds. The held base is stale all the same."""
    await grow(ours, "t", 5)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        await other.adelete_thread("t")
        last = await _put_coinciding(other, config("t"), 1, "x")
        last = await _put_coinciding(other, last, 2, "x")  # a patch on version 01

    history = [e.value async for e in aget_channel_history(ours, config("t"), "m")]
    assert history == [run_value("x", 2), run_value("x", 1)]
    await _put_coinciding(ours, last, 3, "x")

    assert await all_read_back(fresh_reader, "t") == 3


async def test_a_channel_history_yields_a_value_newer_than_a_damaged_held_base(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """A stored base that no longer decompresses says nothing about the held one, which the
    newer patches still fit. The history raises only once it comes to the damaged value."""
    await grow(ours, "t", 3)
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            "UPDATE checkpoint_blobs SET blob = 'x' WHERE thread_id = 't' AND version = '01'"
        )

    history = aget_channel_history(ours, config("t"), "m")
    assert (await anext(history)).value == step_value(3)
    with pytest.raises(PatchError, match="version='01'"):
        _ = [entry async for entry in history]


class _Recording(TypedDict):
    audio: bytearray


async def test_a_bytearray_a_node_grows_while_its_checkpoint_is_stored_reads_back(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under LangGraph's default ``durability="async"`` a node runs while the checkpoint
    before it is still being stored. LangGraph's serde hands a ``bytearray`` over as the
    state's own object, so a node that grows it in place changes the bytes the put has yet
    to send, but not the base the saver keeps from them."""
    noise = random.Random(0)  # zstd cannot shrink it, so the saver stores it as it is
    real = ours._fetch
    sending, grown = asyncio.Event(), asyncio.Event()

    async def hold_the_first_audio(query: Any, params: Any) -> Any:
        if query is _sql.PUT_SQL and "audio" in params["channels"]:
            sending.set()
            await grown.wait()
        return await real(query, params)

    async def record(state: _Recording) -> _Recording:
        await sending.wait()
        state["audio"].extend(noise.randbytes(200))
        grown.set()
        return {"audio": state["audio"]}

    graph: Any = StateGraph(_Recording)
    graph.add_node("record", record)
    graph.add_edge(START, "record")
    graph.add_edge("record", END)
    monkeypatch.setattr(ours, "_fetch", hold_the_first_audio)
    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        final = await graph.compile(checkpointer=ours).ainvoke(
            {"audio": bytearray(noise.randbytes(4000))}, config("t")
        )

    read = await fresh_reader.aget_tuple(config("t"))
    assert read is not None
    assert read.checkpoint["channel_values"]["audio"] == final["audio"]


def _noise(size: int) -> bytes:
    """Bytes zstd cannot shrink, so the saver stores them as the serde returned them."""
    return random.Random(size).randbytes(size)


@pytest.mark.parametrize("size", [100, 100_000], ids=["small", "on-codec-thread"])
@pytest.mark.parametrize("full_copies_only", [False, True])
async def test_a_bytearray_write_that_grows_while_it_is_stored_is_the_one_the_task_returned(
    db: str,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    full_copies_only: bool,
    size: int,
) -> None:
    """A resumed run replays a pending write, so it must hold what the task returned."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=full_copies_only
    ) as saver:
        stored = await put_step(saver, config("t"), 1, step_value(1))
        value = bytearray(_noise(size))
        real = saver._fetch

        async def grow_it_first(query: Any, params: Any) -> Any:
            value.extend(b"grown")
            return await real(query, params)

        monkeypatch.setattr(saver, "_fetch", grow_it_first)
        await saver.aput_writes(stored, [("audio", value)], "task")

    read = await fresh_reader.aget_tuple(stored)
    assert read is not None
    assert read.pending_writes == [("task", "audio", bytearray(_noise(size)))]


class _ViewSerializer(JsonPlusSerializer):
    """Returns a view of one buffer that it fills again for each value."""

    def __init__(self) -> None:
        super().__init__()
        self.buffer = bytearray()

    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        typ, raw = super().dumps_typed(obj)
        self.buffer[: len(raw)] = raw
        return typ, memoryview(self.buffer)[: len(raw)]  # pyright: ignore[reportReturnType]


async def test_a_serde_that_reuses_its_buffer_stores_each_value(
    db: str, fresh_reader: AsyncOpenPostgresCheckpointer
) -> None:
    """The saver serializes every value of a put before it sends the first one."""
    values = {"a": b"a" * 100, "b": b"b" * 100}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=_ViewSerializer()
    ) as saver:
        cp = empty_checkpoint()
        cp["channel_values"] = dict(values)
        cp["channel_versions"] = dict.fromkeys(values, "01")
        stored = await saver.aput(config("t"), cp, META, dict.fromkeys(values, "01"))
        await saver.aput_writes(stored, list(values.items()), "task")

    read = await fresh_reader.aget_tuple(stored)
    assert read is not None
    assert read.checkpoint["channel_values"] == values
    assert read.pending_writes == [("task", k, v) for k, v in values.items()]


def test_a_bytearray_another_thread_grows_during_a_sync_put_reads_back(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sync saver's ``put`` blocks its own thread only; a sync graph runs the next node
    on another one."""
    value = bytearray(_noise(4000))

    def put(saver: OpenPostgresCheckpointer, last: RunnableConfig, n: int) -> Any:
        cp = versioned_checkpoint(f"c{n:02}", value, f"{n:02}")
        return saver.put(last, cp, META, {"m": f"{n:02}"})

    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        real = saver._saver._fetch
        sending, grown = threading.Event(), threading.Event()

        async def hold(query: Any, params: Any) -> Any:
            sending.set()
            await asyncio.to_thread(grown.wait, 30)
            return await real(query, params)

        monkeypatch.setattr(saver._saver, "_fetch", hold)
        with ThreadPoolExecutor(1) as other:
            first = other.submit(put, saver, config("t"), 1)
            assert sending.wait(30)
            value.extend(b"grown")
            grown.set()
            put(saver, first.result(30), 2)

    with OpenPostgresCheckpointer.from_conn_string(db) as reader:
        read = [t.checkpoint["channel_values"]["m"] for t in reader.list(config("t"))]
    assert read == [value, bytearray(_noise(4000))]


async def test_root_and_subgraph_namespaces_with_coinciding_versions_read_their_own_values(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """One thread, one channel, equal versions in the root and a subgraph namespace: each
    namespace patches against, and reads, its own base (rule 5)."""
    root, sub = config("t"), config("t", checkpoint_ns="sub")
    for step in range(1, 6):
        root = await _put_coinciding(ours, root, step, "")
        sub = await _put_coinciding(ours, sub, step, "x")

    for reader in (ours, fresh_reader):
        assert await all_read_back(reader, "t") == 5
        assert await all_read_back(reader, "t", "sub") == 5
    assert await fetch(
        db,
        """SELECT checkpoint_ns, count(*) FROM opc_blob_patch WHERE thread_id = 't'
           GROUP BY checkpoint_ns ORDER BY checkpoint_ns""",
    ) == [("", 4), ("sub", 4)]


# ── failures, retries and cancellation ───────────────────────────────────────


class _Crash(Exception):
    """A connection lost before or after one statement ran."""


async def _run_failing_at(
    db: str,
    thread: str,
    k: int,
    when: Literal["before", "after"],
    recovery: Literal["retry", "restart"],
    monkeypatch: pytest.MonkeyPatch,
) -> bool:
    """Puts 4-7 on ``thread`` through a fresh saver whose ``k``-th statement fails, then
    the recovery; returns whether the failure fired."""
    fired = False
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        real = saver._fetch
        sent = 0

        async def fail_at_k(query: Any, params: Any) -> Any:
            nonlocal sent, fired
            sent += 1
            if sent - 1 == k and when == "before":
                fired = True
                raise _Crash
            rows = await real(query, params)
            if sent - 1 == k:
                fired = True
                raise _Crash
            return rows

        monkeypatch.setattr(saver, "_fetch", fail_at_k)
        parent, step = config(thread, "c03"), 4
        while step < 8:
            try:
                parent = await put_step(saver, parent, step, step_value(step))
                step += 1
            except _Crash:
                if recovery == "restart":
                    break  # `retry` sends the same put again
        monkeypatch.undo()
    if step < 8:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as restarted:
            latest = await restarted.aget_tuple(config(thread))
            assert latest is not None
            parent = latest.config
            step = int(parent.get("configurable", {})["checkpoint_id"][-2:]) + 1
            while step < 8:
                parent = await put_step(restarted, parent, step, step_value(step))
                step += 1
    return fired


@pytest.mark.parametrize("recovery", ["retry", "restart"])
@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize("k", range(5))
async def test_a_failure_at_any_statement_of_a_run_leaves_every_value_readable(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    k: int,
    when: Literal["before", "after"],
    recovery: Literal["retry", "restart"],
) -> None:
    """The crash test, at statement ``k`` of a run on a fresh saver.

    The run (puts 4-7 on a 3-checkpoint thread) sends 5 statements: put 4 fetches its
    base first. ``after`` loses the reply of a statement that committed. ``retry`` repeats
    the failed put on the same saver, as a client does after a lost reply; ``restart``
    resumes from the thread's latest checkpoint in a new saver, as a restarted process does.
    """
    await grow(ours, "t", 3)

    fired = await _run_failing_at(db, "t", k, when, recovery, monkeypatch)

    assert fired
    assert await all_read_back(fresh_reader, "t") == 7
    assert any(t == PATCH_TYPE for _, t, _ in await stored_forms(db, "t"))


async def test_a_put_cancelled_between_dump_and_execute_leaves_the_next_put_working(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    last = await grow(ours, "t", 3)
    real = ours._fetch
    stalled = asyncio.Event()

    async def stall_the_put(query: Any, params: Any) -> Any:
        if query is _sql.PUT_SQL:
            stalled.set()
            await asyncio.Event().wait()  # values serialized and encoded, never sent
        return await real(query, params)

    monkeypatch.setattr(ours, "_fetch", stall_the_put)
    task = asyncio.create_task(put_step(ours, last, 4, step_value(4)))
    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        await stalled.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    monkeypatch.undo()

    fourth = await put_step(ours, last, 4, step_value(4))
    await put_step(ours, fourth, 5, step_value(5))

    assert await all_read_back(fresh_reader, "t") == 5
    assert any(t == PATCH_TYPE for _, t, _ in await stored_forms(db, "t"))


# ── concurrency ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize("savers", ["one-saver", "two-savers"])
async def test_two_concurrent_runs_on_one_thread_both_read_back(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    savers: str,
) -> None:
    """Two runs fork one thread at the same checkpoint (docs/architecture.md §6)."""
    last = await grow(ours, "t", 3)

    async def run(saver: AsyncOpenPostgresCheckpointer, tag: str) -> None:
        parent = last
        for step in range(4, 12):
            parent = await put_step(saver, parent, step, run_value(tag, step), run=tag)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as second:
        other = ours if savers == "one-saver" else second
        await asyncio.gather(run(ours, "a"), run(other, "b"))

    assert await all_read_back(fresh_reader, "t") == 3 + 2 * 8


async def test_readers_on_other_savers_read_one_bases_patches_while_a_run_writes(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """Lockstep, not timing: after each put the writer waits until every reader has
    finished a pass that started after it, while readers keep reading into the next put."""
    last = await grow(ours, "t", 2)
    puts = 0  # puts done so far
    seen = [0, 0, 0]  # per reader: puts done when its latest finished pass started
    passes = 0
    progress = asyncio.Condition()

    async def write() -> None:
        nonlocal puts, last
        for step in range(3, 15):
            last = await put_step(ours, last, step, step_value(step))
            async with progress:
                puts += 1
                await progress.wait_for(lambda done=puts: min(seen) >= done)
        async with progress:
            puts = -1  # done
            progress.notify_all()

    async def read(reader: AsyncOpenPostgresCheckpointer, i: int) -> None:
        nonlocal passes
        while (started := puts) >= 0:
            await all_read_back(reader, "t")
            async with progress:
                seen[i] = started
                passes += 1
                progress.notify_all()

    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as r1,
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as r2,
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as r3,
    ):
        await asyncio.gather(write(), read(r1, 0), read(r2, 1), read(r3, 2))

    assert any(t == PATCH_TYPE for _, t, _ in await stored_forms(db, "t"))
    assert passes >= 3 * 12  # each reader read after every one of the 12 puts


async def test_corrupted_patch_or_missing_side_row_raises_patch_error_across_all_reads(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
) -> None:
    """End-to-end PatchError coverage on aget_tuple, alist, and aget_delta_channel_history."""
    last = await grow(ours, "t", 3)
    # Also attach a child checkpoint whose delta-history walk reads checkpoint '03' as seed.
    child_cp = empty_checkpoint()
    child_cp["id"] = "c04"
    child_cp["channel_versions"] = {"m": "03"}
    child = await ours.aput(last, child_cp, {"source": "loop", "step": 4}, {})

    # 1. Corrupt the patch's blob bytes -> PatchError on all 3 read paths.
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT blob FROM checkpoint_blobs WHERE thread_id = 't' AND version = '03'"
        )
        orig_row = await cur.fetchone()
        assert orig_row is not None
        orig_patch = bytes(orig_row[0])
        damaged = bytearray(orig_patch)
        damaged[-1] ^= 0xFF
        await conn.execute(
            "UPDATE checkpoint_blobs SET blob = %s WHERE thread_id = 't' AND version = '03'",
            (bytes(damaged),),
        )
    with pytest.raises(PatchError, match="does not apply"):
        await fresh_reader.aget_tuple(last)
    with pytest.raises(PatchError, match="does not apply"):
        _ = [t async for t in fresh_reader.alist(config("t"))]
    with pytest.raises(PatchError, match="does not apply"):
        await fresh_reader.aget_delta_channel_history(config=child, channels=["m"])

    # 2. Restore patch and delete its opc_blob_patch side row -> PatchError naming side row.
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            "UPDATE checkpoint_blobs SET blob = %s WHERE thread_id = 't' AND version = '03'",
            (orig_patch,),
        )
        await conn.execute(
            "DELETE FROM opc_blob_patch WHERE thread_id = 't' AND version = '03'"
        )
    with pytest.raises(PatchError, match="opc_blob_patch names no base"):
        await fresh_reader.aget_tuple(last)
    with pytest.raises(PatchError, match="opc_blob_patch names no base"):
        _ = [t async for t in fresh_reader.alist(config("t"))]
    with pytest.raises(PatchError, match="opc_blob_patch names no base"):
        await fresh_reader.aget_delta_channel_history(config=child, channels=["m"])
