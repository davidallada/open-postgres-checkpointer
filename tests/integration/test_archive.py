"""``ext.aarchive_expired`` and ``opc archive``: an idle thread is deleted only once its
bundle is stored, and only if every row deleted is one the bundle holds."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection, AsyncCursor, OperationalError
from psycopg.conninfo import make_conninfo
from psycopg.errors import QueryCanceled

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    PatchError,
)
from open_postgres_checkpointer import cli as cli_module
from open_postgres_checkpointer.ext import (
    ArchiveReport,
    aarchive_expired,
    aexport_thread,
    aimport_thread_stream,
    archive_expired,
    athread_digest,
    portability,
)
from open_postgres_checkpointer.ext import _sql as ext_sql

from ._lifecycle import (
    LEFTOVER_SIDE_ROWS,
    META,
    backdate,
    big_graph,
    config,
    counts,
    duplicate_a_row,
    execute,
    fail_checkpoint_deletes,
    fetch,
    grow,
    id_versioned_checkpoint,
    put_checkpoint,
    read_back,
    read_config,
    restore_blobs_table,
    root_ids,
    run_turns,
    tagged,
    wait_for_lock,
)
from .conftest import _new_database, _subgraph_graph, saver_with_cursor, without_token

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
    from pathlib import Path

pytestmark = pytest.mark.integration

HOUR = timedelta(hours=1)


class Store:
    """Bundles in memory; ``then`` runs once a bundle is whole, before ``write`` returns."""

    def __init__(self, then: Callable[[], Awaitable[None]] | None = None) -> None:
        self.bundles: dict[str, bytes] = {}
        self.discarded: list[str] = []
        self._then = then

    async def write(self, thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        self.bundles[thread_id] = b"".join([c async for c in chunks])
        if self._then is not None:
            await self._then()

    async def discard(self, thread_id: str, /) -> None:
        del self.bundles[thread_id]
        self.discarded.append(thread_id)


async def _states(saver: Any, thread: str, graph: Any) -> list[Any]:
    """What LangGraph reads at each step of the thread, newest first: values (each
    ``DeltaChannel`` replayed), pending writes as tasks, and metadata."""
    app = graph.compile(checkpointer=saver)
    return [
        without_token(state) async for state in app.aget_state_history(config(thread))
    ]


# ── the archive holds the thread ────────────────────────────────────────────────────────


async def test_an_archived_thread_reads_back_the_same_from_its_bundle(
    saver: AsyncOpenPostgresCheckpointer, db: str, postgres_uri: str
) -> None:
    """Patches, ``DeltaChannel`` lists, subgraph namespaces and pending writes: every
    checkpoint through our saver, and LangGraph's states through upstream's, which shares
    no code with the export."""
    graphs = {"big": big_graph(), "sub": _subgraph_graph()}
    await run_turns(graphs["big"].compile(checkpointer=saver), "big", 6)
    await run_turns(graphs["sub"].compile(checkpointer=saver), "sub", 2)
    head = await saver.aget_tuple(config("big"))
    assert head is not None
    await saver.aput_writes(head.config, [("notes", ["p" * 2000]), ("n", 1)], "pw")
    before = {t: await read_back(saver, t) for t in graphs}
    states = {t: await _states(saver, t, g) for t, g in graphs.items()}
    assert any(ns for ns, _ in before["sub"])
    assert all(states.values())
    for thread in graphs:
        await backdate(db, thread)
    store = Store()

    report = await aarchive_expired(saver, HOUR, store.write, discard=store.discard)

    assert sorted(report.thread_ids) == ["big", "sub"]
    assert (report.kept, report.failed, report.more) == ((), (), False)
    for thread in graphs:
        assert not any((await counts(db, thread)).values())
    async with (
        _new_database(postgres_uri, "restored") as other,
        AsyncOpenPostgresCheckpointer.from_conn_string(other) as restored,
    ):
        await restored.setup()
        for data in store.bundles.values():
            await aimport_thread_stream(restored, [data])
        async with AsyncPostgresSaver.from_conn_string(other) as upstream:
            for thread, graph in graphs.items():
                assert await read_back(restored, thread) == before[thread]
                assert await _states(upstream, thread, graph) == states[thread]


async def test_only_idle_matching_threads_go_up_to_max_threads(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread, tenant in (("a1", "a"), ("a2", "a"), ("b1", "b"), ("busy", "a")):
        await put_checkpoint(ours, tagged(thread, tenant=tenant), "01", ["v"])
        if thread != "busy":
            await backdate(db, thread)
    store = Store()

    async def archive() -> ArchiveReport:
        return await aarchive_expired(
            ours,
            HOUR,
            store.write,
            discard=store.discard,
            filter={"tenant": "a"},
            max_threads=1,
        )

    assert await archive() == ArchiveReport(("a1",), (), (), more=True)
    assert await archive() == ArchiveReport(("a2",), (), (), more=False)
    assert sorted(store.bundles) == ["a1", "a2"]
    left = await fetch(db, "SELECT thread_id FROM opc_thread_head ORDER BY 1")
    assert left == [("b1",), ("busy",)]


async def test_the_largest_max_threads_takes_every_thread(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    await grow(ours, "t", 1)
    store = Store()

    report = await aarchive_expired(
        ours,
        timedelta(0),
        store.write,
        discard=store.discard,
        max_threads=sys.maxsize,
    )

    assert (report.thread_ids, report.more) == (("t",), False)


async def test_a_frozen_thread_is_archived(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Vacuum freezing a row between the two reads leaves the ``xmin`` they compare."""
    await grow(ours, "t", 3)
    await backdate(db, "t")

    async def freeze() -> None:
        await execute(
            db, "VACUUM (FREEZE) checkpoints, checkpoint_blobs, checkpoint_writes"
        )

    store = Store(freeze)
    report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)
    assert report.thread_ids == ("t",)


async def test_a_head_row_without_rows_goes_without_a_bundle(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 1)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("t")
    await backdate(db, "t")
    store = Store()

    report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert report == ArchiveReport((), (), (), more=False)
    assert store.bundles == {}
    assert await fetch(db, "SELECT 1 FROM opc_thread_head") == []


# ── a write between the export and the delete ───────────────────────────────────────────

_Mutation = tuple[str, "Callable[[AsyncOpenPostgresCheckpointer, str], Awaitable[Any]]"]


async def _upstream(
    uri: str, op: Callable[[AsyncPostgresSaver], Awaitable[Any]]
) -> None:
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        await op(upstream)


_MUTATIONS: list[_Mutation] = [
    ("root put", lambda s, _: put_checkpoint(s, config("t"), "zz", ["new"])),
    (
        "subgraph put",
        lambda s, _: put_checkpoint(s, config("t", checkpoint_ns="sub:1"), "01", ["n"]),
    ),
    (
        "unfenced write",
        lambda s, _: s.aput_writes(config("t", "c01"), [("m", ["w"])], "late"),
    ),
    (
        "subgraph write",
        lambda s, _: s.aput_writes(
            config("t", "c01", checkpoint_ns="sub:1"), [("m", ["w"])], "late"
        ),
    ),
    (
        "overwritten write",
        lambda s, _: s.aput_writes(config("t", "c01"), [("__error__", "new")], "task"),
    ),
    (
        "upstream put",
        lambda _, uri: _upstream(
            uri,
            lambda u: u.aput(config("t"), id_versioned_checkpoint("zz"), META, {}),
        ),
    ),
    (
        "upstream put retried",  # updates a row in place: no new key, no newer root
        lambda _, uri: _upstream(
            uri,
            lambda u: u.aput(config("t"), id_versioned_checkpoint("c01"), META, {}),
        ),
    ),
    (
        "upstream write",
        lambda _, uri: _upstream(
            uri, lambda u: u.aput_writes(config("t", "c01"), [("m", ["w"])], "late")
        ),
    ),
    ("prune", lambda s, _: s.aprune(["t"])),
]


async def _thread_with_writes(saver: AsyncOpenPostgresCheckpointer, uri: str) -> None:
    await grow(saver, "t", 3)
    await saver.aput_writes(config("t", "c01"), [("__error__", "old")], "task")
    await backdate(uri, "t")


@pytest.mark.parametrize(
    "mutate", [m for _, m in _MUTATIONS], ids=[n for n, _ in _MUTATIONS]
)
async def test_a_thread_changed_after_its_export_is_kept_and_its_bundle_discarded(
    ours: AsyncOpenPostgresCheckpointer, db: str, mutate: Any
) -> None:
    await _thread_with_writes(ours, db)
    changed = None

    async def change() -> None:
        nonlocal changed
        await mutate(ours, db)
        changed = await aexport_thread(ours, "t")

    store = Store(change)
    report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert report == ArchiveReport((), ("t",), (), more=False)
    assert store.discarded == ["t"]
    assert changed is not None
    assert await aexport_thread(ours, "t") == changed


async def test_a_running_write_of_ours_keeps_the_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _thread_with_writes(ours, db)
    async with await AsyncConnection.connect(db) as holder:

        async def hold() -> None:  # what a subgraph put or an unfenced write holds
            await holder.execute(
                "SELECT FROM opc_thread_head WHERE thread_id = 't' FOR KEY SHARE"
            )

        store = Store(hold)
        report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert report.kept == ("t",)
    assert store.discarded == ["t"]


async def test_an_update_the_delete_waited_on_keeps_the_thread(db: str) -> None:
    """Upstream's saver takes no lock on the head row, so its update can be uncommitted
    when the delete runs. The delete waits, then finds the updated row, which no bundle
    holds."""
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver,
        await AsyncConnection.connect(db) as writer,
    ):
        await _thread_with_writes(saver, db)

        async def update() -> None:
            await writer.execute(
                "UPDATE checkpoints SET metadata = '{\"late\": 1}' WHERE checkpoint_id = 'c01'"
            )

        store = Store(update)
        task = asyncio.create_task(
            aarchive_expired(saver, HOUR, store.write, discard=store.discard)
        )
        await wait_for_lock(db, marker="del_checkpoints")
        await writer.commit()
        report = await task

    assert report.kept == ("t",)
    late = "SELECT metadata FROM checkpoints WHERE checkpoint_id = 'c01'"
    assert await fetch(db, late) == [({"late": 1},)]
    assert len(await root_ids(db, "t")) == 3


async def test_an_insert_just_before_the_delete_statement_keeps_the_thread(
    db: str,
) -> None:
    """After the head row is locked, upstream can still commit a row."""
    from psycopg import AsyncCursor

    class Racing(AsyncCursor[Any]):
        async def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
            if query is ext_sql.ARCHIVE_DELETE_SQL:
                await _upstream(
                    db,
                    lambda u: u.aput_writes(config("t", "c01"), [("m", ["w"])], "late"),
                )
            return await super().execute(query, *args, **kwargs)

    async with saver_with_cursor(db, Racing) as saver:
        await _thread_with_writes(saver, db)
        store = Store()
        report = await aarchive_expired(saver, HOUR, store.write, discard=store.discard)

    assert report.kept == ("t",)
    rows = "SELECT count(*) FROM checkpoint_writes WHERE task_id = 'late'"
    assert await fetch(db, rows) == [(1,)]
    assert len(await root_ids(db, "t")) == 3


async def test_a_thread_upstream_went_on_with_is_kept_and_counted_idle_from_now(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 2)
    await _upstream(
        db, lambda u: u.aput(config("t"), id_versioned_checkpoint("zz"), META, {})
    )
    await backdate(db, "t")
    store = Store()

    first = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)
    again = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert first == ArchiveReport((), ("t",), (), more=False)
    assert again == ArchiveReport((), (), (), more=False)
    assert (store.bundles, store.discarded) == ({}, [])
    assert len(await root_ids(db, "t")) == 3


async def test_a_run_goes_on_after_an_archive_pass_that_kept_its_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """As in a sweep: the pass moves the head to upstream's checkpoint, which the run read
    before it claimed the thread with a task's writes."""
    await grow(ours, "t", 2)
    await _upstream(
        db, lambda u: u.aput(config("t"), id_versioned_checkpoint("zy"), META, {})
    )
    run = await read_config(ours, "t")
    await ours.aput_writes(run, [("m", "v")], "task")
    await backdate(db, "t")
    store = Store()
    kept = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)
    assert kept == ArchiveReport((), ("t",), (), more=False)

    await put_checkpoint(ours, run, "zz")

    assert (await root_ids(db, "t"))[-2:] == ["zy", "zz"]


class _BusyStore(Store):
    """Each thread in ``busy`` is written to while its bundle is stored, in every call."""

    def __init__(self, saver: AsyncOpenPostgresCheckpointer, busy: str) -> None:
        super().__init__()
        self._saver, self._busy = saver, busy

    async def write(self, thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        await super().write(thread_id, chunks)
        if thread_id in self._busy:
            await _put_in_a_subgraph(self._saver, thread_id)


async def _put_in_a_subgraph(
    saver: AsyncOpenPostgresCheckpointer, thread_id: str
) -> None:
    """The archive keeps the thread, which stays the longest idle: no such put moves the
    idle clock."""
    subgraph = config(thread_id, checkpoint_ns="sub:1")
    await put_checkpoint(saver, subgraph, uuid4().hex, ["n"])


async def test_threads_kept_by_every_call_leave_max_threads_to_the_others(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Counted, ``a`` and ``b`` would take both places of every call."""
    for thread in "abcde":  # the longest idle first
        await grow(ours, thread, 1)
        await backdate(db, thread)
    store = _BusyStore(ours, "ab")

    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        reports = [
            await aarchive_expired(
                ours, HOUR, store.write, discard=store.discard, max_threads=2
            )
            for _ in range(3)
        ]

    assert reports == [
        ArchiveReport(("c", "d"), ("a", "b"), (), more=True),
        ArchiveReport(("e",), ("a", "b"), (), more=False),
        ArchiveReport((), ("a", "b"), (), more=False),
    ]
    assert sorted(store.bundles) == ["c", "d", "e"]
    assert store.discarded == ["a", "b"] * 3


async def test_a_call_that_keeps_every_idle_thread_tries_each_once_and_ends(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in "abc":
        await grow(ours, thread, 1)
        await backdate(db, thread)
    store = _BusyStore(ours, "abc")

    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        report = await aarchive_expired(
            ours, HOUR, store.write, discard=store.discard, max_threads=1
        )

    assert report == ArchiveReport((), ("a", "b", "c"), (), more=False)
    assert (store.bundles, store.discarded) == ({}, ["a", "b", "c"])


# ── failures ────────────────────────────────────────────────────────────────────────────


async def test_a_failed_delete_and_an_unreadable_thread_are_counted_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("locked", "damaged", "good"):
        await grow(ours, thread, 2)
        await backdate(db, thread)
    await fail_checkpoint_deletes(db, "locked", "40P01")
    await execute(
        db,
        "UPDATE checkpoint_blobs SET type = 'opc:zstd:x', blob = 'x' WHERE thread_id = 'damaged'",
    )
    store = Store()

    report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert report.thread_ids == ("good",)
    assert sorted(report.failed) == ["damaged", "locked"]
    assert store.discarded == ["locked"]
    assert len(await root_ids(db, "damaged")) == len(await root_ids(db, "locked")) == 2


@pytest.mark.parametrize("sqlstate", ["23503", "23001"], ids=["fk", "restrict"])
async def test_a_thread_an_applications_key_holds_fails_alone_with_its_reason(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    sqlstate: str,
) -> None:
    """A key to ``checkpoints`` of the application's own: Postgres 18 raises 23001 for
    ``ON DELETE RESTRICT``."""
    for thread in ("held", "good"):  # "held" is the longest idle
        await grow(ours, thread, 2)
        await backdate(db, thread)
    await fail_checkpoint_deletes(db, "held", sqlstate)
    store = Store()

    report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert report == ArchiveReport(("good",), (), ("held",), more=False)
    assert store.discarded == ["held"]
    assert "thread 'held' was not archived: injected" in caplog.text
    assert len(await root_ids(db, "held")) == 2


@pytest.mark.parametrize("how", ["raises", "stops early"])
async def test_a_write_that_does_not_store_the_whole_bundle_deletes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str, how: str
) -> None:
    await grow(ours, "t", 3)
    await backdate(db, "t")

    async def write(_thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        await anext(chunks)
        if how == "raises":
            msg = "disk full"
            raise OSError(msg)

    with pytest.raises(
        (OSError, ValueError), match=r"disk full|before it read the whole"
    ):
        await aarchive_expired(ours, HOUR, write, discard=Store().discard)
    assert len(await root_ids(db, "t")) == 3


async def _bad_is_longest_idle(saver: AsyncOpenPostgresCheckpointer, uri: str) -> None:
    for thread in ("bad", "b", "c"):
        await grow(saver, thread, 3)
        await backdate(uri, thread)


_HOLD_BAD = "SELECT FROM checkpoints WHERE thread_id = 'bad' FOR UPDATE"


@pytest.mark.parametrize("where", ["statement_timeout", "lock_timeout", "commit"])
async def test_a_thread_whose_delete_times_out_fails_alone_and_loses_its_bundle(
    ours: AsyncOpenPostgresCheckpointer, db: str, where: str
) -> None:
    """It stays the longest idle, so a call that ended here would end here every time, and
    leave one more bundle of a thread that still exists."""
    await _bad_is_longest_idle(ours, db)
    setting, hold = where, _HOLD_BAD
    if where == "commit":  # statement_timeout does not run during a commit
        setting, hold = "lock_timeout", "LOCK TABLE test_gate"
        await execute(db, "CREATE TABLE test_gate ()")
        await execute(
            db,
            """CREATE FUNCTION test_wait() RETURNS trigger AS $$
               BEGIN LOCK TABLE test_gate; RETURN NULL; END $$ LANGUAGE plpgsql""",
        )
        await execute(
            db,
            """CREATE CONSTRAINT TRIGGER test_wait AFTER DELETE ON checkpoints
               DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
               WHEN (OLD.thread_id = 'bad') EXECUTE FUNCTION test_wait()""",
        )
    uri = make_conninfo(db, options=f"-c {setting}=1s")
    store = Store()
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
        await AsyncConnection.connect(db) as holder,
    ):
        await holder.execute(hold)
        report = await aarchive_expired(
            saver, HOUR, store.write, discard=store.discard, max_threads=2
        )

    assert report == ArchiveReport(("b", "c"), (), ("bad",), more=False)
    assert (sorted(store.bundles), store.discarded) == (["b", "c"], ["bad"])
    assert len(await read_back(ours, "bad")) == 3


@pytest.mark.parametrize("where", ["rows", "export", "export, sync"])
async def test_a_thread_whose_reads_time_out_fails_alone(
    ours: AsyncOpenPostgresCheckpointer,
    ours_full: AsyncOpenPostgresCheckpointer,
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    where: str,
) -> None:
    for thread in ("bad", "good"):
        for checkpoint_id in ("01", "02"):
            # in full copies, so that the text stays in the checkpoint's own row (ADR-0096)
            value = os.urandom(300_000).hex()
            await put_checkpoint(ours_full, config(thread), checkpoint_id, value)
        await backdate(db, thread)
    if where == "rows":
        monkeypatch.setattr(
            ext_sql,
            "ARCHIVE_ROWS_SQL",
            f"""SELECT CASE WHEN %(thread_id)s::text = 'bad' THEN pg_sleep(60)::text
                ELSE ({ext_sql.ARCHIVE_ROWS_SQL}) END""",
        )
    else:  # at the second checkpoint, when `write` already has a chunk
        monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1)
        fetch_batch = portability._fetch_batch

        async def slow(cur: Any, table: Any, thread: str, batch: Any) -> Any:
            if thread == "bad" and batch[0]["checkpoint_id"] == "02":
                await cur.execute("SELECT pg_sleep(60)")
            return await fetch_batch(cur, table, thread, batch)

        monkeypatch.setattr(portability, "_fetch_batch", slow)
    uri = make_conninfo(db, options="-c statement_timeout=1s")
    taken: list[str] = []

    async def write(thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        async for _ in chunks:
            taken.append(thread_id)

    def write_sync(thread_id: str, chunks: Iterator[bytes]) -> None:
        for _ in chunks:
            taken.append(thread_id)

    def archive_sync() -> ArchiveReport:
        with OpenPostgresCheckpointer.from_conn_string(uri) as saver:
            return archive_expired(saver, HOUR, write_sync, discard=pytest.fail)

    if where == "export, sync":
        report = await asyncio.to_thread(archive_sync)
    else:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
            # `write` raised for "bad", so it stored nothing to discard
            report = await aarchive_expired(saver, HOUR, write, discard=Store().discard)

    assert report == ArchiveReport(("good",), (), ("bad",), more=False)
    assert ("bad" in taken) == (where != "rows")
    assert await root_ids(db, "bad") == ["01", "02"]


async def test_a_delete_that_is_cancelled_on_the_server_ends_the_call(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``pg_cancel_backend`` has the SQLSTATE of a statement timeout."""
    await _bad_is_longest_idle(ours, db)
    store = Store()
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(_HOLD_BAD)
        archive = asyncio.create_task(
            aarchive_expired(ours, HOUR, store.write, discard=store.discard)
        )
        await wait_for_lock(db, marker="checkpoints")
        cancelled = await fetch(
            db,
            """SELECT pg_cancel_backend(pid) FROM pg_stat_activity
               WHERE wait_event_type = 'Lock' AND datname = current_database()""",
        )
        assert cancelled == [(True,)]
        with pytest.raises(QueryCanceled, match="user request"):
            await archive

    assert [len(await root_ids(db, t)) for t in ("bad", "b", "c")] == [3, 3, 3]


async def test_a_timeout_of_the_callers_own_write_ends_the_call(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A store that is too slow is no fault of the thread."""
    await _bad_is_longest_idle(ours, db)
    asked: list[str] = []

    async def write(thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        asked.append(thread_id)
        async for _ in chunks:
            pass
        uri = make_conninfo(db, options="-c statement_timeout=50ms")
        await fetch(uri, "SELECT pg_sleep(60)")

    with pytest.raises(QueryCanceled, match="statement timeout"):
        await aarchive_expired(ours, HOUR, write, discard=Store().discard)

    assert asked == ["bad"]
    assert [len(await root_ids(db, t)) for t in ("bad", "b", "c")] == [3, 3, 3]


@pytest.mark.parametrize("sync", [False, True], ids=["async", "sync"])
async def test_a_patch_error_of_the_callers_own_write_ends_the_call(
    ours: AsyncOpenPostgresCheckpointer, db: str, sync: bool
) -> None:
    """As any other error of ``write`` does. Only the export's says that the thread cannot be
    read, and ``write`` can raise one too, such as from a read of another thread."""
    for thread in ("a", "b", "c"):
        await grow(ours, thread, 3)
        await backdate(db, thread)
    asked: list[str] = []

    def store(thread_id: str) -> None:
        asked.append(thread_id)
        if thread_id == "b":
            msg = "of the store"
            raise PatchError(msg)

    async def write(thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        async for _ in chunks:
            pass
        store(thread_id)

    def write_sync(thread_id: str, chunks: Iterator[bytes]) -> None:
        for _ in chunks:
            pass
        store(thread_id)

    def archive_sync() -> None:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            archive_expired(saver, HOUR, write_sync, discard=pytest.fail)

    archive = (
        asyncio.to_thread(archive_sync)
        if sync
        else aarchive_expired(ours, HOUR, write, discard=Store().discard)
    )
    with pytest.raises(PatchError, match="of the store"):
        await archive

    assert asked == ["a", "b"]
    assert [len(await root_ids(db, t)) for t in ("a", "b", "c")] == [0, 3, 3]


async def test_a_connection_lost_in_the_delete_keeps_the_bundle(db: str) -> None:
    """The delete may have committed, so the bundle may be the only copy."""

    class Lost(AsyncCursor[Any]):
        async def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
            got = await super().execute(query, *args, **kwargs)
            if query is ext_sql.ARCHIVE_DELETE_SQL:
                msg = "connection lost"
                raise OperationalError(msg)
            return got

    async with saver_with_cursor(db, Lost) as saver:
        await grow(saver, "t", 1)
        await backdate(db, "t")
        store = Store()
        with pytest.raises(OperationalError, match="connection lost"):
            await aarchive_expired(saver, HOUR, store.write, discard=store.discard)
    assert (list(store.bundles), store.discarded) == (["t"], [])


async def test_a_connection_lost_while_a_changed_thread_is_put_back_keeps_it_and_goes_on(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """psycopg then raises the ``Rollback`` that it otherwise takes for itself. It is no
    ``psycopg.Error``."""

    class Killed(AsyncCursor[Any]):
        async def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
            got = await super().execute(query, *args, **kwargs)
            if query is ext_sql.ARCHIVE_DELETE_SQL and not killed:
                killed.append(self.connection.info.backend_pid)
                await execute(db, "SELECT pg_terminate_backend(%s, 5000)", killed)
            return got

    killed: list[int] = []
    for thread in ("next", "changed"):
        await grow(ours, thread, 1)
        await backdate(db, thread)
    await execute(
        db,
        """UPDATE opc_thread_head SET touched_at = touched_at - interval '1 hour'
           WHERE thread_id = 'changed'""",
    )

    async def change() -> None:
        if not killed:
            await ours.aput_writes(config("changed", "c01"), [("m", ["w"])], "late")

    store = Store(change)
    async with saver_with_cursor(db, Killed) as saver:
        report = await aarchive_expired(saver, HOUR, store.write, discard=store.discard)

    assert killed
    assert report == ArchiveReport(("next",), ("changed",), (), more=False)
    assert store.discarded == ["changed"]
    assert await root_ids(db, "changed") == ["c01"]


async def test_the_sync_twin_archives_and_discards(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    tenants = {"a": "x", "b": "y", "c": "x", "d": "x", "e": "x"}
    for thread, tenant in tenants.items():
        await put_checkpoint(ours, tagged(thread, tenant=tenant), "01", ["v"])
        await backdate(db, thread)
    bundles: dict[str, bytes] = {}

    def archive() -> ArchiveReport:
        with OpenPostgresCheckpointer.from_conn_string(db) as sync_saver:

            def write(thread_id: str, chunks: Iterator[bytes]) -> None:
                bundles[thread_id] = b"".join(chunks)
                if thread_id == "c":
                    sync_saver.put_writes(config("c", "01"), [("m", ["w"])], "late")

            return archive_expired(
                sync_saver,
                HOUR,
                write,
                discard=lambda t: bundles.update({t: b"discarded"}),
                filter={"tenant": "x"},
                max_threads=2,
            )

    report = await asyncio.to_thread(archive)

    assert report == ArchiveReport(("a", "d"), ("c",), (), more=True)
    assert bundles.pop("c") == b"discarded"
    assert list(bundles) == ["a", "d"]
    await aimport_thread_stream(ours, [bundles["a"]])
    assert await root_ids(db, "a") == ["01"]


# ── opc archive ─────────────────────────────────────────────────────────────────────────


def _opc(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", "open_postgres_checkpointer", *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )


async def test_opc_archive_writes_importable_files_then_deletes(
    ours: AsyncOpenPostgresCheckpointer, db: str, tmp_path: Path
) -> None:
    # they differ in case only, climb out, are too long for a name, and have no safe part
    threads = ["Tenant/A", "tenant/a", "../../etc/x", "n" * 1000, "日本"]
    for thread in threads:
        await put_checkpoint(ours, tagged(thread, tenant="a"), "01", ["v", thread])
        await backdate(db, thread)
    await put_checkpoint(ours, tagged("other", tenant="b"), "01")
    await backdate(db, "other")
    before = {t: await read_back(ours, t) for t in threads}
    out = tmp_path / "out"
    out.mkdir()

    proc = _opc(
        *("archive", db, "--older-than=1h", f"--output-dir={out}", "--json"),
        '--filter={"tenant": "a"}',
    )

    assert proc.returncode == 0, proc.stderr
    summary = json.loads(proc.stdout)
    assert (summary["kept"], summary["failed"], summary["more"]) == ([], [], False)
    files = {a["thread_id"]: a["file"] for a in summary["archived"]}
    assert sorted(files) == sorted(threads)
    assert sorted(p.name for p in out.iterdir()) == sorted(files.values())
    assert len({name.casefold() for name in files.values()}) == len(threads)
    assert [p.name for p in tmp_path.iterdir()] == ["out"]
    left = await fetch(db, "SELECT DISTINCT thread_id FROM checkpoints")
    assert left == [("other",)]
    for thread, name in files.items():
        assert stat.S_IMODE((out / name).stat().st_mode) == 0o600
        restored = _opc("import", db, f"--input={out / name}")
        assert restored.returncode == 0, restored.stderr
        assert await read_back(ours, thread) == before[thread]

    # the same id archived again gets a file of its own
    await backdate(db, "tenant/a")
    old = {p.name: p.read_bytes() for p in out.iterdir()}
    again = _opc(
        "archive", db, "--older-than=1h", f"--output-dir={out}", "--max-threads=9"
    )
    assert again.returncode == 0, again.stderr
    assert "Archived 2 thread(s)" in again.stdout  # it and "other"
    assert old.items() <= {p.name: p.read_bytes() for p in out.iterdir()}.items()
    assert len(list(out.iterdir())) == len(old) + 2


async def test_opc_archive_refuses_a_missing_directory(
    ours: AsyncOpenPostgresCheckpointer, db: str, tmp_path: Path
) -> None:
    await grow(ours, "t", 1)
    await backdate(db, "t")
    proc = _opc("archive", db, "--older-than=1h", f"--output-dir={tmp_path / 'no'}")
    assert proc.returncode == 1
    assert "not an existing directory" in proc.stderr
    assert await root_ids(db, "t") == ["c01"]


async def test_opc_archive_syncs_the_file_and_the_directory_before_the_delete(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await grow(ours, "t", 1)
    await backdate(db, "t")
    seen: list[tuple[str, list[str]]] = []
    real_fsync = os.fsync

    def fsync(fd: int) -> None:
        kind = "dir" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file"
        seen.append((kind, [p.suffix for p in tmp_path.iterdir()]))
        real_fsync(fd)

    real_write = cli_module._BundleDir.write

    async def write(self: Any, thread_id: str, chunks: Any) -> None:
        await real_write(self, thread_id, chunks)
        assert await root_ids(db, "t") == ["c01"]  # not deleted before write returned
        seen.append(("returned", []))

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(cli_module._BundleDir, "write", write)
    await _archive(db, tmp_path)

    assert seen == [("file", [".partial"]), ("dir", [".bundle"]), ("returned", [])]
    assert await root_ids(db, "t") == []


async def _archive(
    uri: str, path: Path, max_threads: int | None = None
) -> dict[str, Any]:
    return await cli_module._archive(
        uri,
        older_than=HOUR,
        output_dir=str(path),
        metadata_filter=None,
        max_threads=max_threads,
        conn_kwargs=None,
    )


@pytest.mark.parametrize("max_threads", [None, 3])
async def test_opc_archive_tries_a_thread_it_cannot_delete_once_and_leaves_no_file(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    max_threads: int | None,
) -> None:
    for thread in ("t0", "t1", "t2", "t3", "t4"):  # t0 is the longest idle
        await grow(ours, thread, 1)
        await backdate(db, thread)
    await fail_checkpoint_deletes(db, "t0", "40001")
    monkeypatch.setattr(cli_module, "DEFAULT_SWEEP_BATCH_SIZE", 2)

    summary = await _archive(db, tmp_path, max_threads)

    # t0 stays the longest idle: counted, it would take a place in every run
    archived = ["t1", "t2", "t3", "t4"] if max_threads is None else ["t1", "t2", "t3"]
    assert [a["thread_id"] for a in summary["archived"]] == archived
    assert (summary["failed"], summary["kept"]) == (["t0"], [])
    assert summary["more"] is (max_threads is not None)
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(
        a["file"] for a in summary["archived"]
    )


async def test_opc_archive_tries_each_thread_once_when_all_fail(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    threads = ["t0", "t1", "t2", "t3", "t4"]
    for thread in threads:
        await grow(ours, thread, 1)
        await backdate(db, thread)
    await execute(db, "UPDATE checkpoint_blobs SET type = 'opc:zstd:x', blob = 'x'")
    monkeypatch.setattr(cli_module, "DEFAULT_SWEEP_BATCH_SIZE", 2)

    summary = await _archive(db, tmp_path, max_threads=1)

    assert summary["failed"] == threads
    assert (summary["archived"], summary["more"]) == ([], False)


@pytest.mark.parametrize("busy", ["ab", "abc"], ids=["two-kept", "all-kept"])
async def test_opc_archive_max_threads_does_not_count_a_kept_thread(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    busy: str,
) -> None:
    """The threads in ``busy`` are written to during each export, so every run keeps them."""
    for thread in "abc":  # the longest idle first
        await grow(ours, thread, 1)
        await backdate(db, thread)
    write = cli_module._BundleDir.write

    async def write_to_a_busy_thread(
        self: cli_module._BundleDir, thread_id: str, chunks: AsyncIterator[bytes], /
    ) -> None:
        await write(self, thread_id, chunks)
        if thread_id in busy:
            await _put_in_a_subgraph(ours, thread_id)

    monkeypatch.setattr(cli_module._BundleDir, "write", write_to_a_busy_thread)

    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        first = await _archive(db, tmp_path, max_threads=2)
        again = await _archive(db, tmp_path, max_threads=2)

    archived = [t for t in "abc" if t not in busy]
    assert [a["thread_id"] for a in first["archived"]] == archived
    assert again["archived"] == []
    assert first["kept"] == again["kept"] == list(busy)
    assert first["more"] is again["more"] is False
    assert [p.name for p in tmp_path.iterdir()] == [
        a["file"] for a in first["archived"]
    ]


async def test_opc_archive_leaves_no_file_of_a_failed_export(
    ours: AsyncOpenPostgresCheckpointer, db: str, tmp_path: Path
) -> None:
    await grow(ours, "t", 2)
    await backdate(db, "t")
    await execute(db, "UPDATE checkpoint_blobs SET type = 'opc:zstd:x', blob = 'x'")
    summary = await _archive(db, tmp_path)
    assert summary["failed"] == ["t"]
    assert list(tmp_path.iterdir()) == []
    assert len(await root_ids(db, "t")) == 2


async def test_a_thread_with_leftover_side_rows_is_archived(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``checkpoint_blobs`` restored without our keys, then pruned."""
    await grow(ours, "t", 5)
    await restore_blobs_table(db)
    await ours.aprune(["t"])
    ((leftovers,),) = await fetch(db, LEFTOVER_SIDE_ROWS)
    assert leftovers > 0
    digest = await athread_digest(ours, "t")
    await backdate(db, "t")
    store = Store()

    report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert report == ArchiveReport(("t",), (), (), more=False)
    await aimport_thread_stream(ours, [store.bundles["t"]], target_thread_id="back")
    assert await athread_digest(ours, "back") == digest is not None


@pytest.mark.parametrize("damaged", portability._STREAM_TABLES, ids=lambda t: t.key[-1])
@pytest.mark.parametrize("by_key", [True, False], ids=["read-by-key", "scan"])
async def test_a_thread_with_a_row_that_a_damaged_index_misses_is_kept(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    damaged: portability._StreamTable,
    by_key: bool,
) -> None:
    """As a change of the server's collation leaves the primary keys. The export's scan of
    the thread, or its read of a row the scan found, goes by such an index."""
    last = await grow(ours, "t", 2)
    await ours.aput_writes(last, [("m", "w")], "task")
    before = await counts(db, "t")
    await backdate(db, "t")
    fetch_batch, key_batches = portability._fetch_batch, portability._key_batches

    async def fetch_less(cur: Any, table: Any, thread: str, batch: Any) -> Any:
        rows = await fetch_batch(cur, table, thread, batch)
        if table.rows_sql == damaged.rows_sql:
            del rows[tuple(batch[-1][c] for c in table.key)]
        return rows

    async def scan_less(conn: Any, table: Any, thread: str) -> Any:
        async for batch in key_batches(conn, table, thread):
            less = batch[:-1] if table.rows_sql == damaged.rows_sql else batch
            if less:
                yield less

    if by_key:
        monkeypatch.setattr(portability, "_fetch_batch", fetch_less)
    else:
        monkeypatch.setattr(portability, "_key_batches", scan_less)
    store = Store()

    report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert report == ArchiveReport((), (), ("t",), more=False)
    assert await counts(db, "t") == before
    if by_key:
        assert "is not found by its key" in caplog.text
        with pytest.raises(PatchError, match="is not found by its key"):
            await athread_digest(ours, "t")
    else:
        assert "its bundle holds 4 of 5 stored rows" in caplog.text
        assert store.discarded == ["t"]


async def test_a_thread_with_two_rows_of_one_key_is_kept(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A damaged unique index lets the second one in. In two batches, each read by key finds
    the same row: the bundle has the right number of rows, and an import refuses it."""
    await grow(ours, "t", 2)
    await duplicate_a_row(db, "checkpoints")
    before = await counts(db, "t")
    await backdate(db, "t")
    monkeypatch.setattr(portability, "_STREAM_KEYS", 1)
    store = Store()

    report = await aarchive_expired(ours, HOUR, store.write, discard=store.discard)

    assert report == ArchiveReport((), (), ("t",), more=False)
    assert "has the key of another row" in caplog.text
    assert await counts(db, "t") == before


async def test_opc_archive_says_on_stderr_why_a_thread_was_not_archived(
    ours: AsyncOpenPostgresCheckpointer, db: str, tmp_path: Path
) -> None:
    for thread in ("damaged", "locked"):
        await grow(ours, thread, 2)
        await backdate(db, thread)
    await execute(
        db,
        "UPDATE checkpoint_blobs SET type = 'opc:zstd:x', blob = 'x' WHERE thread_id = 'damaged'",
    )
    await fail_checkpoint_deletes(db, "locked", "40P01")

    result = await asyncio.to_thread(
        _opc,
        "archive",
        db,
        "--older-than",
        "1h",
        "--output-dir",
        str(tmp_path),
        "--json",
    )

    assert result.returncode == 0, result.stderr
    summary = json.loads(result.stdout)
    assert set(summary) == {"archived", "kept", "failed", "more", "batches"}
    assert sorted(summary["failed"]) == ["damaged", "locked"]
    assert "opc archive: thread 'damaged' was not archived: " in result.stderr
    assert "opc archive: thread 'locked' was not archived: injected" in result.stderr
    assert "Traceback" not in result.stderr
