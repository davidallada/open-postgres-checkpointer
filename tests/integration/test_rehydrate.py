# pyright: reportPrivateUsage=false
"""``rehydrate`` (docs/compatibility.md, ADR-0010): every row of ours becomes a row upstream reads.

The rehearsal test is the CI rehearsal ADR-0010 asks for: real graph threads and a patched
thread, rehydrated in many small batches, then read through upstream's own saver.
"""

from __future__ import annotations

import ast
import asyncio
import logging
import random
import re
import textwrap
import threading
import uuid
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, LiteralString, cast

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import LockNotAvailable, SerializationFailure
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row, tuple_row

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    PatchError,
    _patch,
    _sql,
)
from open_postgres_checkpointer import rehydrate as rehydrate_module
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    PATCH_TYPE,
    all_read_back,
    config,
    execute,
    fetch,
    grow,
    listing_index_valid,
    messages,
    partition,
    put_step,
    put_values,
    rows_scanned,
    step_value,
    stored_forms,
    wait_for_lock,
)
from .conftest import (
    _Chat,
    _chat_graph,
    _DeltaChat,
    _new_database,
    _subgraph_graph,
    checkpoint_key,
    without_token,
)

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import CheckpointTuple

pytestmark = pytest.mark.integration


_GRAPHS: dict[str, Any] = {
    "g-plain": _chat_graph(_Chat),
    "g-delta": _chat_graph(_DeltaChat),
    "g-sub": _subgraph_graph(),
}


async def _ours_left(uri: str) -> tuple[int, int]:
    """Side rows, and stored values and pending writes under a tag of ours."""
    ((patches, tagged),) = await fetch(
        uri,
        """SELECT (SELECT count(*) FROM opc_blob_patch),
                  (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')
                  + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%%')""",
    )
    return patches, tagged


# every head row, in a form one comparison checks whole
_HEADS = """SELECT count(*), array_agg(array[thread_id, head_id, seq::text]
                                ORDER BY thread_id)
           FROM opc_thread_head"""


async def _histories(
    saver: AsyncOpenPostgresCheckpointer | AsyncPostgresSaver,
    listed: list[CheckpointTuple],
) -> dict[tuple[str, str, str], Any]:
    return {
        checkpoint_key(t): await saver.aget_delta_channel_history(
            config=t.config, channels=sorted(t.checkpoint["channel_versions"])
        )
        for t in listed
    }


async def test_after_rehydrate_upstream_reads_every_checkpoint_state_and_history(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    for thread, builder in _GRAPHS.items():
        app = builder.compile(checkpointer=ours)
        config: RunnableConfig = {"configurable": {"thread_id": thread}}
        for turn in range(5):
            content = f"turn-{turn} " + "x" * 400
            await app.ainvoke(
                {"messages": [{"role": "user", "content": content}]}, config
            )
    await grow(ours, "t", 12)
    listed = [t async for t in ours.alist(None)]
    states = {
        thread: [
            s.values
            async for s in builder.compile(checkpointer=ours).aget_state_history(
                {"configurable": {"thread_id": thread}}
            )
        ]
        for thread, builder in _GRAPHS.items()
    }
    histories = await _histories(ours, listed)
    patches, tagged = await _ours_left(db)
    assert patches > 10
    assert tagged > patches  # full copies of ours too
    heads = await fetch(db, _HEADS)
    assert heads[0][0] == len(_GRAPHS) + 1  # the graph threads and "t"

    report = await rehydrate(db, batch_bytes=16 * 1024)

    assert report.writes > 0  # the graphs' large pending writes are ours too
    assert (report.patches, report.full_copies + report.writes) == (
        patches,
        tagged - patches,
    )
    assert report.batches > 5  # the byte bound split the work
    assert await _ours_left(db) == (0, 0)
    # head rows stay (ADR-0021): a running saver's tokens still match
    assert await fetch(db, _HEADS) == heads
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        assert [t async for t in upstream.alist(None)] == [
            without_token(t) for t in listed
        ]
        for thread, builder in _GRAPHS.items():
            via_upstream = builder.compile(checkpointer=upstream)
            assert [
                s.values
                async for s in via_upstream.aget_state_history(
                    {"configurable": {"thread_id": thread}}
                )
            ] == states[thread]
        assert await _histories(upstream, listed) == histories
        # with no side row left, our key holds back none of upstream's deletes
        await upstream.aprune(["t", "g-plain"], strategy="keep_latest")
        await upstream.adelete_thread("g-sub")


async def test_rehydrate_on_dict_row_connections_restores_every_checkpoint(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """``dict_row`` is what upstream's saver asks of a caller's connections."""
    await grow(ours, "t", 12)
    listed = [t async for t in ours.alist(None)]
    assert await _ours_left(db) != (0, 0)

    report = await rehydrate(db, conn_kwargs={"row_factory": dict_row})

    assert report.patches > 0
    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        assert [t async for t in upstream.alist(None)] == [
            without_token(t) for t in listed
        ]


async def test_a_base_many_patches_share_is_fetched_once_per_batch(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    await grow(ours, "t", 12)
    ((shared,),) = await fetch(
        db,
        "SELECT count(*) - count(DISTINCT base_version) FROM opc_blob_patch",
    )
    assert shared > 0  # several patches rest on one base
    real = AsyncCursor.execute
    fetched: list[list[Any]] = []

    async def record(cur: Any, query: Any, params: Any = None, **kw: Any) -> Any:
        if query is _sql.REHYDRATE_FETCH_SQL:
            fetched.append(list(zip(*params, strict=True)))
        return await real(cur, query, params, **kw)

    monkeypatch.setattr(AsyncCursor, "execute", record)
    await rehydrate(db)

    assert fetched
    assert all(len(keys) == len(set(keys)) for keys in fetched)
    assert await _ours_left(db) == (0, 0)


class _Interrupted(Exception):
    pass


async def test_an_interrupted_rehydrate_resumes_and_every_value_reads_throughout(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    await grow(ours, "t", 12)
    real = rehydrate_module._rewrite
    calls = 0

    async def interrupt_the_third(conn: Any, batch: Any) -> None:
        nonlocal calls
        calls += 1
        if calls == 3:
            raise _Interrupted
        await real(conn, batch)

    monkeypatch.setattr(rehydrate_module, "_rewrite", interrupt_the_third)
    with pytest.raises(_Interrupted):
        await rehydrate(db, batch_bytes=1)  # one value per batch
    monkeypatch.undo()
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as reader:
        assert await all_read_back(reader, "t") == 12  # half rewritten
    assert 0 < (await _ours_left(db))[1] < 12

    await rehydrate(db, batch_bytes=1)

    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        values = [
            t.checkpoint["channel_values"]["m"]
            async for t in upstream.alist(config("t"))
        ]
    assert values == [step_value(i) for i in range(12, 0, -1)]


async def test_a_dry_run_reports_what_the_rewrite_takes_and_changes_nothing(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 12)
    rows = "SELECT md5(string_agg(row_to_json(b)::text, ',' ORDER BY version)) FROM checkpoint_blobs b"
    before = await fetch(db, rows)
    (ours_now,) = await fetch(
        db,
        """SELECT count(*) FILTER (WHERE type LIKE 'opc:zstd-patch:%%'),
                  count(*) FILTER (WHERE type LIKE 'opc:zstd:%%'),
                  sum(octet_length(blob)) FILTER (WHERE type LIKE 'opc:%%'),
                  array_agg(version) FILTER (WHERE type LIKE 'opc:%%')
           FROM checkpoint_blobs""",
    )

    report = await rehydrate(db, dry_run=True)

    assert await fetch(db, rows) == before
    assert await fetch(db, "SELECT count(*) FROM opc_patching_off") == [(0,)]
    assert (report.patches, report.full_copies, report.stored_bytes) == ours_now[:3]
    await rehydrate(db)
    assert await fetch(
        db,
        "SELECT sum(octet_length(blob)) FROM checkpoint_blobs WHERE version = ANY (%s)",
        (ours_now[3],),
    ) == [(report.rewritten_bytes,)]
    assert report.rewritten_bytes > report.stored_bytes


async def test_a_running_saver_writes_upstreams_rows_once_patching_is_off(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    # `ours` holds a base and would patch the next value
    last = await grow(ours, "t", 5)
    await rehydrate(db)

    sixth = await put_step(ours, last, 6, step_value(6))
    await put_step(ours, sixth, 7, step_value(7))

    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        read = await upstream.aget_tuple(config("t", "c07"))
    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == step_value(7)


async def test_a_saver_that_finds_patching_off_in_a_put_holds_no_base(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 5)
    await rehydrate(db)

    await put_step(ours, last, 6, step_value(6))

    # no later put patches, so a held base is memory spent for nothing
    assert ours._base_cache.held == 0


async def test_rehydrate_rewrites_compressed_pending_writes_as_upstreams(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 2)
    for task in ("a", "b", "c"):
        await ours.aput_writes(last, [("m", messages(10)), ("n", task)], task)
    tagged = "SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:zstd:%%'"
    assert await fetch(db, tagged) == [(3,)]

    dry = await rehydrate(db, dry_run=True)
    report = await rehydrate(db, batch_bytes=1)

    assert (dry.writes, report.writes) == (3, 3)
    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        read = await upstream.aget_tuple(last)
    assert read is not None
    assert read.pending_writes is not None
    assert [v for _, c, v in read.pending_writes if c == "m"] == [messages(10)] * 3


async def test_rehydrate_names_the_pending_write_it_cannot_decode(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 2)
    await ours.aput_writes(last, [("m", messages(10))], "task")
    await execute(
        db,
        # keep the frame header, which the scan reads; the decode is what fails
        """UPDATE checkpoint_writes SET blob = substring(blob FROM 1 FOR 12)
           WHERE type LIKE 'opc:%%'""",
    )

    with pytest.raises(PatchError, match="task_id="):
        await rehydrate(db)


async def test_a_running_saver_writes_plain_pending_writes_once_patching_is_off(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 2)
    await rehydrate(db)

    await ours.aput_writes(last, [("m", messages(10))], "task")

    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        read = await upstream.aget_tuple(last)
    assert read is not None
    assert read.pending_writes is not None
    assert [v for _, _, v in read.pending_writes] == [messages(10)]


async def test_a_saver_that_finds_patching_off_in_put_writes_holds_no_base(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    last = await grow(ours, "t", 5)
    assert ours._base_cache.held > 0
    await rehydrate(db)

    await ours.aput_writes(last, [("m", messages(10))], "task")

    assert ours._base_cache.held == 0


class _CountingPolls:
    """The connection ``_wait_for_older_transactions`` polls on; sets ``looping`` at its
    third poll, which it sends only after its second found a transaction of its first
    still running."""

    def __init__(self, conn: AsyncConnection[Any], looping: asyncio.Event) -> None:
        self._conn = conn
        self._looping = looping
        self._polls = 0

    def cursor(self, **kwargs: Any) -> Any:
        self._polls += 1  # one cursor per poll
        if self._polls == 3:
            self._looping.set()
        return self._conn.cursor(**kwargs)


async def _rehydrate_around(
    open_txn: AsyncConnection[Any],
    uri: str,
    monkeypatch: pytest.MonkeyPatch,
    conn_kwargs: dict[str, Any] | None = None,
) -> bool:
    """Run ``rehydrate(uri)`` while ``open_txn`` holds a transaction open, and commit it
    once rehydrate is either seen polling again for older transactions or scanning. True
    if no pass started before that commit, which is what rehydrate's wait must ensure."""
    real_blocks, real_wait = (
        rehydrate_module._blocks,  # what each pass asks first
        rehydrate_module._wait_for_older_transactions,
    )
    scanned_while_open: list[bool] = []
    scanned, looping = asyncio.Event(), asyncio.Event()

    async def blocks(*args: Any) -> Any:
        scanned_while_open.append(
            open_txn.info.transaction_status is TransactionStatus.INTRANS
        )
        scanned.set()
        return await real_blocks(*args)

    async def wait(conn: AsyncConnection[Any]) -> None:
        await real_wait(cast("AsyncConnection[Any]", _CountingPolls(conn, looping)))

    monkeypatch.setattr(rehydrate_module, "_blocks", blocks)
    monkeypatch.setattr(rehydrate_module, "_wait_for_older_transactions", wait)
    task = asyncio.create_task(rehydrate(uri, conn_kwargs=conn_kwargs))
    signals = [asyncio.create_task(e.wait()) for e in (scanned, looping)]
    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        await asyncio.wait([task, *signals], return_when=asyncio.FIRST_COMPLETED)
    for signal in signals:
        signal.cancel()
    await open_txn.commit()
    await task
    return not scanned_while_open[0]


async def test_rehydrate_run_by_another_role_waits_for_the_apps_transaction(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The operator's role need not see the application's sessions in full
    (``pg_read_all_stats``): rehydrate still waits for their transactions."""
    suffix = uuid.uuid4().hex[:8]
    app, ops = f"app_{suffix}", f"ops_{suffix}"
    async with await AsyncConnection.connect(db, autocommit=True) as admin:
        for role in (app, ops):
            await admin.execute(
                sql.SQL("CREATE ROLE {} LOGIN PASSWORD 'pw'").format(
                    sql.Identifier(role)
                )
            )
        await admin.execute(
            sql.SQL("GRANT ALL ON ALL TABLES IN SCHEMA public TO {}").format(
                sql.Identifier(ops)
            )
        )
        try:
            async with await AsyncConnection.connect(
                make_conninfo(db, user=app, password="pw")
            ) as app_txn:
                await app_txn.execute("SELECT 1")  # a transaction, holding its vxid
                waited = await _rehydrate_around(
                    app_txn, make_conninfo(db, user=ops, password="pw"), monkeypatch
                )
        finally:
            for role in (app, ops):
                await admin.execute(
                    sql.SQL("DROP OWNED BY {}; DROP ROLE {}").format(
                        sql.Identifier(role), sql.Identifier(role)
                    )
                )

    assert waited


async def test_rehydrate_names_the_sessions_it_waits_for(
    db: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async with await AsyncConnection.connect(
        make_conninfo(db, application_name="report-job")
    ) as idle:
        await idle.execute("SELECT 1")  # left idle in a transaction
        pid = idle.info.backend_pid
        monkeypatch.setattr(rehydrate_module, "_WARN_EVERY_S", 0)
        with caplog.at_level(logging.WARNING, logger=rehydrate_module.__name__):
            await _rehydrate_around(idle, db, monkeypatch)

    assert f"pid {pid} (report-job)" in caplog.text


@pytest.mark.parametrize("row_factory", [tuple_row, dict_row])
async def test_rehydrate_waits_for_a_put_that_started_before_patching_was_off(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    row_factory: Any,
) -> None:
    await grow(ours, "t", 3)
    # a put of ours in flight: its transaction began before the switch and has not ended
    async with await AsyncConnection.connect(db) as late:
        await late.execute(
            """INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version,
                                             type, blob)
               VALUES ('t', '', 'late', '01', 'opc:zstd:msgpack', %s)""",
            (_patch.compress(b"x" * 1000),),
        )
        waited = await _rehydrate_around(
            late, db, monkeypatch, {"row_factory": row_factory}
        )

    assert waited
    assert await _ours_left(db) == (0, 0)


async def test_rehydrate_does_not_wait_for_a_transaction_in_another_database(
    db: str, postgres_uri: str
) -> None:
    """A long transaction elsewhere on the server holds no row of this database."""
    async with (
        _new_database(postgres_uri, "other") as other,
        await AsyncConnection.connect(other) as elsewhere,
    ):
        await elsewhere.execute("SELECT 1")  # left idle in a transaction
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await rehydrate(db)


async def test_rehydrate_ends_though_the_database_is_never_without_a_transaction(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only transactions older than the switch can write a patch, so one that starts
    later must not be waited for: a busy application always has one open."""
    real = AsyncCursor.execute
    async with (
        await AsyncConnection.connect(db) as older,
        await AsyncConnection.connect(db) as newer,
    ):
        await older.execute("SELECT 1")  # left idle in a transaction
        handed_over = False

        async def hand_over(cur: Any, query: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal handed_over
            result = await real(cur, query, *args, **kwargs)
            if query is _sql.OLDER_TRANSACTIONS_SQL and not handed_over:
                handed_over = True
                # the next transaction starts before the one rehydrate saw ends
                await newer.execute("SELECT 1")
                await older.commit()
            return result

        monkeypatch.setattr(AsyncCursor, "execute", hand_over)
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await rehydrate(db)

        assert handed_over
        assert newer.info.transaction_status is TransactionStatus.INTRANS


class _Held(JsonPlusSerializer):
    """Serializing a list that starts with "slow" waits until ``go`` is set."""

    def __init__(self) -> None:
        super().__init__()
        self.reached, self.go = threading.Event(), threading.Event()

    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        if isinstance(obj, list) and obj and obj[0] == "slow":
            self.reached.set()
            self.go.wait(30)  # a hang guard, not a latency claim
        return super().dumps_typed(obj)


async def test_a_put_that_is_serializing_when_another_chat_meets_the_switch_is_stored(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The put meant to fetch its parent's base, and by the time its value is serialized
    this process no longer patches."""
    await put_values(ours, "a", "01", {"m": messages(20)})
    b = await put_values(ours, "b", "01", {"m": messages(20)})
    value = ["slow", *messages(21)]
    serde = _Held()
    # a saver that holds no base
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=serde) as saver:
        await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
        slow = asyncio.create_task(
            put_values(saver, "a", "02", {"m": value}, parent="01")
        )
        try:
            assert await asyncio.to_thread(serde.reached.wait, 30)
            # small enough to compress on the event loop, so it does not wait for `slow`
            await saver.aput_writes(b, [("m", messages(10))], "task")
            assert saver._codec_state.patching_off
        finally:
            serde.go.set()
        await slow

        read = await saver.aget_tuple(config("a"))
    assert read is not None
    assert read.checkpoint["channel_values"]["m"] == value


async def test_the_command_line_runs_a_dry_run(
    db: str, capsys: pytest.CaptureFixture[str]
) -> None:
    await asyncio.to_thread(rehydrate_module.main, [db, "--dry-run"])

    assert capsys.readouterr().out.startswith("RehydrateReport(patches=0,")
    # a real run sets the switch even on an empty database
    assert await fetch(db, "SELECT count(*) FROM opc_patching_off") == [(0,)]


async def test_the_command_line_reports_rows_it_left_without_a_traceback(
    db: str, capsys: pytest.CaptureFixture[str]
) -> None:
    # a patch-tagged value with no side row: no pass selects it, so it is left
    await execute(
        db,
        """INSERT INTO checkpoint_blobs VALUES ('t', '', 'm', '01', 'opc:zstd-patch:msgpack', 'x')
           RETURNING 1""",
    )
    # nor a pending write under such a tag
    await execute(
        db,
        """INSERT INTO checkpoint_writes
           VALUES ('t', '', '01', 'task', 0, 'm', 'opc:zstd-patch:msgpack', 'x')
           RETURNING 1""",
    )

    with pytest.raises(SystemExit) as exited:
        await asyncio.to_thread(rehydrate_module.main, [db])

    assert exited.value.code == 1
    assert capsys.readouterr().err.startswith(
        "rehydrate: 0 patch side rows and 2 values or pending writes are still in"
    )


def _racing(conn: AsyncConnection[Any], race: Any) -> AsyncConnection[Any]:
    """``conn``, now running ``race`` just before a batch's rewriting statement: a put or a
    delete landing between the batch's fetch and its update."""
    batches = [
        statement.format(locked="SKIP LOCKED")
        for statement in (_sql.REHYDRATE_REWRITE_SQL, _sql.REHYDRATE_REWRITE_WRITES_SQL)
    ]

    class Racing(AsyncCursor[Any]):
        async def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
            if query in batches:
                await race()
            return await super().execute(query, *args, **kwargs)

    conn.cursor_factory = Racing
    return conn


async def test_a_row_rewritten_meanwhile_as_upstreams_keeps_its_new_bytes(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    await grow(ours, "t", 3)
    real = rehydrate_module._rewrite
    replaced: list[tuple[str, ...]] = []

    async def replace_first(conn: Any, batch: Any) -> None:
        async def race() -> None:
            if not replaced:
                key = tuple(
                    batch[0][c]
                    for c in ("thread_id", "checkpoint_ns", "channel", "version")
                )
                await execute(
                    db,
                    """WITH gone AS (
                           DELETE FROM checkpoint_blobs WHERE (thread_id, checkpoint_ns,
                               channel, version) = (%s, %s, %s, %s) RETURNING 1)
                       SELECT count(*) FROM gone""",
                    key,
                )
                await execute(
                    db,
                    """INSERT INTO checkpoint_blobs VALUES (%s, %s, %s, %s, 'msgpack', 'new')
                       RETURNING 1""",
                    key,
                )
                replaced.append(key)

        await real(_racing(conn, race), batch)

    monkeypatch.setattr(rehydrate_module, "_rewrite", replace_first)
    await rehydrate(db, batch_bytes=1)

    assert await fetch(
        db,
        """SELECT type, blob FROM checkpoint_blobs
           WHERE (thread_id, checkpoint_ns, channel, version) = (%s, %s, %s, %s)""",
        replaced[0],
    ) == [("msgpack", b"new")]
    assert await _ours_left(db) == (0, 0)


async def test_a_pending_write_replaced_meanwhile_keeps_its_new_bytes(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A task's ``__error__`` is overwritten by its next one, which may commit between the
    batch's fetch and its update."""
    await ours.aput_writes(config("t", "01"), [("__error__", "old" * 1000)], "task")
    assert await _ours_left(db) == (0, 1)
    real = rehydrate_module._rewrite_writes

    async def race() -> None:
        async with AsyncPostgresSaver.from_conn_string(db) as upstream:
            await upstream.aput_writes(
                config("t", "01"), [("__error__", "new")], "task"
            )

    async def racing(conn: Any, batch: Any) -> None:
        await real(_racing(conn, race), batch)

    monkeypatch.setattr(rehydrate_module, "_rewrite_writes", racing)
    await rehydrate(db)

    ((typ, blob),) = await fetch(db, "SELECT type, blob FROM checkpoint_writes")
    assert ours.serde.loads_typed((typ, blob)) == "new"


async def test_a_thread_deleted_during_rehydrate_is_skipped(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    await grow(ours, "gone", 3)
    await grow(ours, "t", 3)
    real = rehydrate_module._rewrite

    async def delete_first(conn: Any, batch: Any) -> None:
        await ours.adelete_thread("gone")  # after the scan, before the batch's fetch
        await real(conn, batch)

    monkeypatch.setattr(rehydrate_module, "_rewrite", delete_first)
    report = await rehydrate(db)

    assert report.patches + report.full_copies > 0
    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        assert await upstream.aget_tuple(config("gone")) is None
        assert await upstream.aget_tuple(config("t")) is not None


async def test_rehydrate_skips_a_value_deleted_between_its_scan_and_its_fetch(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One row a batch, so a batch of the deleted thread's fetches nothing at all:
    rehydrate skips it without a rewrite and goes on to the other thread."""
    await grow(ours, "gone", 3)
    await grow(ours, "t", 3)
    real = rehydrate_module._rewrite
    emptied: list[str] = []

    async def delete_before_fetch(conn: Any, batch: Any) -> None:
        if batch[0]["thread_id"] == "gone":
            await ours.adelete_thread("gone")  # after the scan, just before the fetch
            emptied.append(batch[0]["channel"])
        await real(conn, batch)

    monkeypatch.setattr(rehydrate_module, "_rewrite", delete_before_fetch)
    report = await rehydrate(db, batch_bytes=1)

    assert emptied  # a batch of the deleted thread's reached its fetch
    assert report.batches == report.patches + report.full_copies + report.writes
    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        assert await upstream.aget_tuple(config("gone")) is None
        assert await upstream.aget_tuple(config("t")) is not None


async def test_the_rollback_guides_python_call_rehydrates_as_written(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 3)
    guide = (Path(__file__).parents[2] / "docs" / "rollback.md").read_text(
        encoding="utf-8"
    )
    snippet = textwrap.dedent(guide.split("```python\n", 1)[1].split("```", 1)[0])
    scope: dict[str, Any] = {"DB_URI": db}

    await eval(  # noqa: S307 -- the guide's own snippet
        compile(snippet, "rollback.md", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT),
        scope,
    )

    assert isinstance(scope["report"], rehydrate_module.RehydrateReport)
    assert await _ours_left(db) == (0, 0)


async def test_rehydrate_is_idempotent_on_already_rehydrated_db(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 4)
    first = await rehydrate(db)
    assert first.patches + first.full_copies > 0

    second = await rehydrate(db)
    assert second == rehydrate_module.RehydrateReport()
    assert await fetch(db, "SELECT count(*) FROM opc_patching_off") == [(1,)]


async def test_rehydrate_accounts_for_plain_base_bytes_in_batch_budget(
    db: str, ours_full: AsyncOpenPostgresCheckpointer
) -> None:
    """When patches rest on distinct plain (uncompressed) full copies, _batch adds each
    base's ``base_stored`` to the batch budget so two patches split into two batches."""
    first1 = await put_step(ours_full, config("t1"), 1, step_value(1))
    first2 = await put_step(ours_full, config("t2"), 1, step_value(1))
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await put_step(saver, first1, 2, step_value(2))
        await put_step(saver, first2, 2, step_value(2))

    # Measure exact decoded patch sizes (p1, p2) and plain base sizes (b1, b2).
    # Setting budget = p1 + p2 + b1 fits both patches WITHOUT base_stored (1 batch) and
    # fits patch 1 + base 1, but exceeds budget when base 2's base_stored is included (2 batches).
    rows = await fetch(
        db,
        """SELECT p.thread_id, substring(b.blob FROM 1 FOR 18), octet_length(f.blob)
           FROM opc_blob_patch p
           JOIN checkpoint_blobs b
             ON b.thread_id = p.thread_id AND b.checkpoint_ns = p.checkpoint_ns
            AND b.channel = p.channel AND b.version = p.version
           JOIN checkpoint_blobs f
             ON f.thread_id = p.thread_id AND f.checkpoint_ns = p.checkpoint_ns
            AND f.channel = p.channel AND f.version = p.base_version
           ORDER BY p.thread_id""",
    )
    assert len(rows) == 2

    p1 = _patch.frame_len(bytes(rows[0][1]))
    p2 = _patch.frame_len(bytes(rows[1][1]))
    b1 = int(rows[0][2])
    b2 = int(rows[1][2])
    assert b1 > 0
    assert b2 > 0
    budget = p1 + p2 + b1
    assert p1 + b1 <= budget < p1 + b1 + p2 + b2

    report = await rehydrate(db, batch_bytes=budget)
    assert report.patches == 2
    assert report.full_copies == 0
    assert report.batches == 2
    assert await _ours_left(db) == (0, 0)


async def test_rehydrate_skips_pending_writes_deleted_between_scan_and_fetch(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = await put_step(ours, config("t"), 1, step_value(1))
    await ours.aput_writes(last, [("m", "x" * 2000)], "task1")
    real_rewrite_writes = rehydrate_module._rewrite_writes

    async def delete_then_rewrite(conn: AsyncConnection[Any], batch: Any) -> None:
        await conn.execute("DELETE FROM checkpoint_writes WHERE thread_id = 't'")
        await real_rewrite_writes(conn, batch)

    monkeypatch.setattr(rehydrate_module, "_rewrite_writes", delete_then_rewrite)
    report = await rehydrate(db)
    assert report.writes == 1
    assert await _ours_left(db) == (0, 0)


async def test_rehydrate_cli_reports_migration_error_on_uninitialized_db(
    fresh_db: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exited:
        await asyncio.to_thread(rehydrate_module.main, [fresh_db])
    assert exited.value.code == 1
    assert "rehydrate:" in capsys.readouterr().err


async def test_rehydrate_cli_reports_patch_error_cleanly(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    capsys: pytest.CaptureFixture[str],
) -> None:
    await grow(ours, "t", 2)
    await execute(
        db,
        """UPDATE checkpoint_blobs SET blob = '\\xdeadbeef'
           WHERE thread_id = 't' AND type LIKE 'opc:%%'""",
    )
    with pytest.raises(PatchError):
        await rehydrate(db)
    with pytest.raises(SystemExit) as exited:
        await asyncio.to_thread(rehydrate_module.main, [db])
    assert exited.value.code == 1
    assert "rehydrate:" in capsys.readouterr().err


async def _drop_as_the_rollback_guide_says(uri: str) -> None:
    """docs/rollback.md's SQL, run as written."""
    guide = (Path(__file__).parents[2] / "docs" / "rollback.md").read_text(
        encoding="utf-8"
    )
    sql = guide.split("```sql\n", 1)[1].split("```", 1)[0]
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        for statement in filter(str.strip, sql.split(";")):
            await conn.execute(cast("LiteralString", statement))


async def test_the_rollback_guides_drop_leaves_no_relation_of_ours_and_upstream_works(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """docs/rollback.md's SQL, run as written once no saver of ours runs, drops every
    relation our migrations made: a table a later migration adds fails this until the
    guide names it."""
    await grow(ours, "t", 6)
    listed = [t async for t in ours.alist(None)]
    await rehydrate(db)

    await _drop_as_the_rollback_guide_says(db)

    left = await fetch(db, "SELECT count(*) FROM pg_class WHERE relname LIKE 'opc%%'")
    assert left == [(0,)]
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        assert [t async for t in upstream.alist(None)] == [
            without_token(t) for t in listed
        ]
        await upstream.adelete_thread("t")
        assert [t async for t in upstream.alist(None)] == []


async def test_rehydrate_sync_dry_run_and_rollback(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "t", 4)
    before = await _ours_left(db)
    assert before[0] > 0

    preview = await asyncio.to_thread(rehydrate_module.rehydrate_sync, db, dry_run=True)
    assert preview.patches == before[0]
    assert preview.batches == 0
    assert await _ours_left(db) == before

    report = await asyncio.to_thread(rehydrate_module.rehydrate_sync, db)
    assert report.patches == preview.patches
    assert report.full_copies == preview.full_copies
    assert report.batches > 0
    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        assert await upstream.aget_tuple(config("t")) is not None


async def test_after_a_full_rollback_our_setup_adopts_the_database_again(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """rehydrate, then the guide's drop, then our setup() again: the threads get head
    rows back, read as before, and a put on them patches again."""
    await grow(ours, "t", 6)
    listed = [without_token(t) async for t in ours.alist(None)]
    await rehydrate(db)
    await _drop_as_the_rollback_guide_says(db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as again:
        await again.setup()
        heads = await fetch(db, _HEADS)
        assert [without_token(t) async for t in again.alist(None)] == listed
        head = await again.aget_tuple(config("t"))
        assert head is not None
        await put_step(again, head.config, 7, step_value(7))

    assert heads == [(1, [["t", "c06", "0"]])]
    assert (await _ours_left(db))[0] == 1  # the new put's patch


async def test_a_saver_started_after_rehydrate_writes_no_patch(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """It finds the switch on at its first put that would patch, and writes upstream's
    rows from then on, as a saver running through the rehydrate does."""
    await grow(ours, "t", 3)
    await rehydrate(db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as late:
        await grow(late, "u", 6)
        await late.aput_writes(config("u", "c06"), [("m", messages(30))], "task")

    assert await _ours_left(db) == (0, 0)


async def test_rehydrate_leaves_the_listing_index(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """docs/compatibility.md: the index stays after a rollback, dropped by hand with our tables."""
    app = _chat_graph(_Chat).compile(checkpointer=ours)
    await app.ainvoke(
        {"messages": [{"role": "user", "content": "hi"}]},
        {"configurable": {"thread_id": "t"}},
    )
    await rehydrate(db)

    assert await listing_index_valid(db) is True


@pytest.mark.parametrize("rows", ["values", "writes"])
@pytest.mark.parametrize("by", ["delete", "upstream's delete", "prune"])
async def test_a_batch_and_a_delete_of_its_thread_never_wait_for_each_other(
    db: str, monkeypatch: pytest.MonkeyPatch, by: str, rows: str
) -> None:
    """Savers may keep running (docs/rollback.md). Each side locks the thread's rows in the
    order its plan reads them. Here the delete has the first and waits for the second, while
    the batch locks the third first and then wants the other two."""
    name, table, second = {
        "values": ("_rewrite", "checkpoint_blobs", "version = 'v-c2-m'"),
        "writes": ("_rewrite_writes", "checkpoint_writes", "checkpoint_id = 'c2'"),
    }[rows]
    real = getattr(rehydrate_module, name)
    # so a prune locks its rows as they are stored, and the batch in the order it is given
    in_order = {
        "options": "-c enable_seqscan=off -c enable_hashjoin=off -c enable_mergejoin=off"
    }
    outcomes: list[Any] = []

    async def beside_a_delete(conn: AsyncConnection[Any], batch: Any) -> None:
        async with await AsyncConnection.connect(db) as pace:
            await pace.execute(
                sql.SQL("SELECT 1 FROM {} WHERE {} FOR UPDATE").format(
                    sql.Identifier(table), sql.SQL(cast("LiteralString", second))
                )
            )
            delete = asyncio.create_task(
                {
                    "delete": lambda: saver.adelete_thread("t"),
                    "upstream's delete": lambda: upstream.adelete_thread("t"),
                    "prune": lambda: saver.aprune(["t"]),
                }[by]()
            )
            # a prune's statement names the table too late for pg_stat_activity to show
            marker = "WITH kept AS" if by == "prune" else f"DELETE FROM {table}"  # noqa: S608 -- a fixed name
            await wait_for_lock(db, marker=marker)
            rewrite = asyncio.create_task(real(conn, batch[::-1]))
            await wait_for_lock(db, marker=f"UPDATE {table}")
            await pace.commit()
            outcomes.extend(
                await asyncio.gather(rewrite, delete, return_exceptions=True)
            )

    monkeypatch.setattr(rehydrate_module, name, beside_a_delete)
    async with (
        AsyncPostgresSaver.from_conn_string(db) as upstream,
        # no base in memory, so every value is a compressed full copy
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, base_cache_bytes=0, conn_kwargs=in_order
        ) as saver,
    ):
        for i in (1, 2, 3, 4):
            # the newest, which a prune keeps, has nothing for rehydrate to rewrite
            value = b"" if i == 4 else bytes([i]) * 2000
            at = await put_values(saver, "t", f"c{i}", {"m": value})
            await saver.aput_writes(at, [("m", value)], "task")
        await rehydrate(db, conn_kwargs=in_order)

    rewritten, deleted = outcomes
    assert rewritten is None
    if by == "prune":
        # its snapshot is older than the batch: it raises what its docstring says
        assert isinstance(deleted, SerializationFailure)
    else:
        assert deleted is None


async def test_a_batch_bound_past_one_statements_limit_still_rehydrates(
    db: str,
) -> None:
    """The guide sizes ``--batch-bytes`` by the job's memory, and Postgres closes the
    connection on a message of 1 GiB: a rerun would stop at the same batch every time."""
    size = 128 * 1024 * 1024
    stored = _patch.compress(bytes(size))
    for i in range(9):
        await execute(
            db,
            """INSERT INTO checkpoint_blobs
               VALUES ('t', '', 'm', %s, 'opc:zstd:bytes', %s)""",
            (f"{i}", stored),
        )

    report = await rehydrate(db, batch_bytes=2 * 1024**3)

    assert report.rewritten_bytes == 9 * size > 1024**3
    assert await _ours_left(db) == (0, 0)


async def test_partitions_share_the_blocks_of_one_scan(fresh_db: str) -> None:
    """A scan reads its range of blocks in every partition, and holds all the rows it finds."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
    await partition(fresh_db, "checkpoint_blobs")

    async with await AsyncConnection.connect(fresh_db) as conn:
        blocks = await rehydrate_module._blocks(conn, "checkpoint_blobs")

    parent_and_partitions = 5
    assert blocks.step == rehydrate_module._SCAN_BLOCKS // parent_and_partitions


@pytest.mark.parametrize(
    ("ours", "scan_blocks"),
    [
        ("patches", rehydrate_module._SCAN_BLOCKS),
        ("patches, full copies and writes", rehydrate_module._SCAN_BLOCKS),
        # fewer blocks in a scan than the parent and its four partitions
        ("patches", 4),
    ],
)
async def test_rehydrate_of_partitioned_tables_rewrites_each_row_of_ours_and_no_other(
    fresh_db: str, ours: str, scan_blocks: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An adopter's own partitions: each has a row at the ``ctid`` of the row a batch
    rewrites, and the parent that rehydrate names has no blocks."""
    monkeypatch.setattr(rehydrate_module, "_SCAN_BLOCKS", scan_blocks)
    rng = random.Random(1)

    def body() -> bytes:
        if ours == "patches":  # their bases do not compress, so they stay upstream's
            return rng.randbytes(3000)
        return " ".join(rng.choices(["lorem", "ipsum", "dolor", "sit"], k=600)).encode()

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await partition(fresh_db, "checkpoint_blobs")
        await partition(fresh_db, "checkpoint_writes")
        for i in range(6):
            value = rng.randbytes(300)
            at = await put_values(upstream, "plain", f"c{i}", {"m": value})
            await upstream.aput_writes(at, [("m", value)], "task")
    plain = """SELECT b, w FROM checkpoint_blobs b FULL JOIN checkpoint_writes w
               ON w.thread_id = b.thread_id AND w.checkpoint_id = split_part(version, '-', 2)
               WHERE b.thread_id = 'plain' ORDER BY version"""
    plain_rows = await fetch(fresh_db, plain)
    assert len(plain_rows) == 6
    threads = [f"t{i}" for i in range(8)]
    saved: dict[str, bytes] = {}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        for thread in threads:
            base = body()
            for i in range(5):
                value = saved[f"{thread} c{i}"] = base + b" step %d" % i
                parent = f"c{i - 1}" if i else None
                at = await put_values(
                    saver, thread, f"c{i}", {"m": value}, parent=parent
                )
                if ours != "patches":
                    await saver.aput_writes(at, [("m", value)], "task")

    dry_run = await rehydrate(fresh_db, dry_run=True)
    report = await rehydrate(fresh_db)

    assert await fetch(fresh_db, plain) == plain_rows
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        read = {
            f"{thread} {tup.checkpoint['id']}": tup
            for thread in threads
            async for tup in upstream.alist(config(thread))
        }
    values = {k: tup.checkpoint["channel_values"]["m"] for k, tup in read.items()}
    assert values == saved
    counts = (8 * 4, 0, 0)
    if ours != "patches":
        counts = (8 * 4, 8, 8 * 5)
        writes = {k: (tup.pending_writes or [])[0][2] for k, tup in read.items()}
        assert writes == saved
    assert (report.patches, report.full_copies, report.writes) == counts
    assert dry_run == replace(report, batches=0)


async def test_a_batch_locks_a_bounded_number_of_small_rows(db: str) -> None:
    """A delete waits for the batch that has its rows, so the bytes alone, which let one
    batch hold tens of thousands of small rows, do not bound a batch."""
    await execute(
        db,
        """INSERT INTO checkpoint_blobs
           SELECT 't', '', 'm', i::text, 'opc:zstd:bytes', %s
           FROM generate_series(1, 1200) i""",
        (_patch.compress(b"x" * 600),),
    )

    report = await rehydrate(db)

    assert (report.full_copies, report.batches) == (1200, 3)


@pytest.mark.parametrize("analysed", [True, False])
@pytest.mark.parametrize(
    ("table", "key", "values"),
    [
        ("checkpoint_blobs", "version", "i::text"),
        ("checkpoint_writes", "checkpoint_id, task_id, idx", "i::text, 'task', 0"),
    ],
    ids=["values", "writes"],
)
async def test_rehydrate_reads_a_mostly_upstream_table_once(
    db: str,
    table: LiteralString,
    key: LiteralString,
    values: LiteralString,
    analysed: bool,
) -> None:
    """An adopted database: few rows are ours, and the statistics still say none is, since
    autovacuum analyses a table only once a tenth of it has changed. Thread ids are
    random, as uuids are, so the table is not stored in key order."""
    insert: LiteralString = f"""INSERT INTO {table} (thread_id, channel, {key}, type, blob)
        SELECT md5(%s || i / 20), 'm', {values}, %s, %s
        FROM generate_series(1, %s) i"""  # noqa: S608 -- fixed names
    value = b"x" * 600
    await execute(db, insert, ("upstream", "msgpack", value, 20_000))
    if analysed:
        await execute(db, "ANALYZE")
    ours_row = ("ours", "opc:zstd:msgpack", _patch.compress(value), 1_900)
    await execute(db, insert, ours_row)
    before = await rows_scanned(db, table)

    report = await rehydrate(db, dry_run=True)

    assert report.full_copies + report.writes == 1_900
    assert await rows_scanned(db, table) - before <= 1.5 * (20_000 + 1_900)


async def test_rehydrate_reads_the_patch_rows_once(db: str) -> None:
    """Threads that grew since the statistics were gathered: the planner expects a few
    hundred rows past any key among them, and there are many pages of them."""
    # 200 threads that save a step each in turn, each patch against its thread's first value
    blobs: LiteralString = """INSERT INTO checkpoint_blobs
            (thread_id, channel, version, type, blob)
        SELECT %s || md5((i %% 200)::text), 'm', lpad(i::text, 32, '0'),
               'opc:zstd-patch:msgpack', %s
        FROM generate_series(%s::int, %s::int) i"""
    patches: LiteralString = """INSERT INTO opc_blob_patch
            (thread_id, checkpoint_ns, channel, version, base_version)
        SELECT %s || md5((i %% 200)::text), '', 'm', lpad(i::text, 32, '0'),
               lpad((i %% 200)::text, 32, '0')
        FROM generate_series(greatest(%s::int, 200), %s::int) i"""
    frame = _patch.compress(b"x" * 600)
    for prefix, first, last in (("a", 0, 4_999), ("b", 0, 299), ("b", 300, 19_999)):
        if first:
            await execute(db, "ANALYZE")
        await execute(db, blobs, (prefix, frame, first, last))
        await execute(db, patches, (prefix, first, last))
    before = await rows_scanned(db, "opc_blob_patch")

    report = await rehydrate(db, dry_run=True)

    assert report.patches == 4_800 + 19_800
    assert await rows_scanned(db, "opc_blob_patch") - before <= 1.5 * report.patches


# ── rows that do not decode (ADR-0093) ──────────────────────────────────────

_FLIP = "blob = set_byte(blob, length(blob) / 2, get_byte(blob, length(blob) / 2) # 1)"
_NO_HEADER = "blob = overlay(blob PLACING '\\x0011'::bytea FROM 1)"


def _hurt(version: LiteralString, change: LiteralString) -> LiteralString:
    return f"UPDATE checkpoint_blobs SET {change} WHERE thread_id = 'bad' AND version = '{version}'"  # noqa: S608 -- fixed text


# The full copy put in the place of a patch, whose side row stays.
_FULL_COPY_AT_03: LiteralString = """UPDATE checkpoint_blobs b SET type = o.type, blob = o.blob
    FROM checkpoint_blobs o WHERE (b.thread_id, b.version) = ('bad', '03')
    AND (o.thread_id, o.version) = ('bad', '01')"""

# What is done to thread "bad", whose version 01 is a full copy and 02 to 04 patches on it,
# and the versions that no longer decode.
_DAMAGE: dict[str, tuple[LiteralString, list[str]]] = {
    "a full copy": (_hurt("01", _FLIP), ["01", "02", "03", "04"]),
    "a full copy's header": (_hurt("01", _NO_HEADER), ["01", "02", "03", "04"]),
    "a patch": (_hurt("03", _FLIP), ["03"]),
    "a patch's header": (_hurt("03", _NO_HEADER), ["03"]),
    "a patch emptied": (_hurt("03", "blob = NULL"), ["03"]),
    "a base now a short plain value": (
        _hurt("01", "type = 'msgpack', blob = '\\x01'"),
        ["02", "03", "04"],
    ),
    "a base now plain and empty": (
        _hurt("01", "type = 'msgpack', blob = NULL"),
        ["02", "03", "04"],
    ),
    "a base deleted": (
        """SET session_replication_role = replica;  -- past the foreign key
           DELETE FROM checkpoint_blobs WHERE thread_id = 'bad' AND version = '01'""",
        ["02", "03", "04"],
    ),
    "a side row naming a patch as base": (
        """UPDATE opc_blob_patch SET base_version = '02'
           WHERE thread_id = 'bad' AND version = '03'""",
        ["03"],
    ),
    "a full copy under a side row": (
        f"{_FULL_COPY_AT_03}; {_hurt('03', _FLIP)}",
        ["03"],
    ),
}


async def _values_of_ours(uri: str) -> list[tuple[Any, ...]]:
    """Every stored value still in our format, whole, with the base its side row names."""
    return await fetch(
        uri,
        """SELECT thread_id, version, type, blob, p.base_version
           FROM checkpoint_blobs LEFT JOIN opc_blob_patch p
               USING (thread_id, checkpoint_ns, channel, version)
           WHERE type LIKE 'opc:%' ORDER BY thread_id, version""",
    )


def _named(error: object) -> list[tuple[str, str]]:
    """The thread and version of each stored value the message lists, a line for each."""
    row = r"^  stored value \(thread_id='(\w+)', checkpoint_ns='', channel='m', version='(\w+)'\)"
    return sorted(re.findall(row, str(error), re.MULTILINE))


def _in_all(error: object) -> tuple[int, int]:
    """The side rows, and the values and pending writes, the message says are left."""
    last = str(error).splitlines()[-1]
    counts = re.fullmatch(
        r"In all, (\d+) patch side rows and (\d+) values or pending writes are still in "
        r"this saver's format, counting any row that is not named here\.",
        last,
    )
    assert counts is not None, last
    return int(counts[1]), int(counts[2])


@pytest.mark.parametrize("batch_bytes", [rehydrate_module.DEFAULT_BATCH_BYTES, 1])
@pytest.mark.parametrize("damage", _DAMAGE)
async def test_a_row_that_does_not_decode_stays_and_every_other_one_is_rewritten(
    db: str, ours: AsyncOpenPostgresCheckpointer, damage: str, batch_bytes: int
) -> None:
    for thread in ("a", "bad", "z"):
        last = await grow(ours, thread, 4)
        await ours.aput_writes(last, [("m", messages(9))], "task")
    assert [t for _, t, _ in await stored_forms(db, "bad")][1:] == [PATCH_TYPE] * 3
    statement, stay = _DAMAGE[damage]
    await execute(db, statement)
    left = [r for r in await _values_of_ours(db) if r[0] == "bad" and r[1] in stay]
    assert len(left) == len(stay)

    for _run in ("the first", "a rerun"):
        with pytest.raises(PatchError) as raised:
            await rehydrate(db, batch_bytes=batch_bytes)

        assert str(raised.value).startswith(f"{len(stay)} row(s) do not decode")
        assert _named(raised.value) == [("bad", version) for version in stay]
        of_base = [] if stay == ["03"] else [v for v in stay if v != "01"]
        assert str(raised.value).count("): its base") == len(of_base)
        # the heading, what to do and the totals: no line for rows it did not name
        assert len(str(raised.value).splitlines()) == len(stay) + 3
        assert await _values_of_ours(db) == left  # byte for byte
        patches = sum(base is not None for *_, base in left)
        assert await _ours_left(db) == (patches, len(left))  # so no pending write
        assert _in_all(raised.value) == (patches, len(left))

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        for thread in ("a", "bad", "z"):
            for step in (1, 2, 3, 4):
                version = f"{step:02}"
                read = upstream.aget_tuple(config(thread, f"c{version}"))
                if thread == "bad" and version in stay:
                    # loud, and only for the checkpoints that name the row
                    with pytest.raises(NotImplementedError, match="opc:zstd"):
                        await read
                elif thread != "bad" or version != "01" or stay == ["03"]:
                    tup = await read
                    assert tup is not None
                    assert tup.checkpoint["channel_values"]["m"] == step_value(step)
                else:
                    read.close()


@pytest.mark.parametrize("change", [_FLIP, _NO_HEADER], ids=["bytes", "header"])
async def test_a_pending_write_that_does_not_decode_stays_and_the_others_are_rewritten(
    db: str, ours: AsyncOpenPostgresCheckpointer, change: LiteralString
) -> None:
    last = await grow(ours, "t", 2)
    for task in ("a", "b", "c"):
        await ours.aput_writes(last, [("m", messages(9)), ("n", messages(8))], task)
    await execute(
        db,
        f"UPDATE checkpoint_writes SET {change} WHERE task_id = 'b' AND idx = 1",  # noqa: S608 -- fixed text
    )
    of_ours = (
        "SELECT task_id, idx, type, blob FROM checkpoint_writes WHERE type LIKE 'opc:%'"
    )
    left = [r for r in await fetch(db, of_ours) if r[:2] == ("b", 1)]

    for _run in ("the first", "a rerun"):
        with pytest.raises(PatchError) as raised:
            await rehydrate(db)

        named = [line for line in str(raised.value).splitlines() if line[:2] == "  "]
        assert len(named) == 1
        assert named[0].startswith(
            "  pending write (thread_id='t', checkpoint_ns='', checkpoint_id='c02', "
            "task_id='b', idx=1): "
        )
        assert await fetch(db, of_ours) == left
        assert await _ours_left(db) == _in_all(raised.value) == (0, 1)

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        with pytest.raises(NotImplementedError, match="opc:zstd"):  # loud
            await upstream.aget_tuple(last)
        assert await upstream.aget_tuple(config("t", "c01")) is not None


async def test_a_plain_value_under_a_side_row_is_named_and_not_touched(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """As a row restored from upstream's copy leaves it. docs/rollback.md: delete the side row."""
    await grow(ours, "bad", 4)
    await execute(db, _hurt("03", "type = 'msgpack', blob = '\\x01'"))

    with pytest.raises(PatchError) as raised:
        await rehydrate(db)

    assert _named(raised.value) == [("bad", "03")]
    assert [(v, t) for v, t, _ in await stored_forms(db, "bad")] == [
        (f"{i:02}", "msgpack") for i in (1, 2, 3, 4)
    ]
    await execute(db, "DELETE FROM opc_blob_patch WHERE version = '03'")
    await rehydrate(db)
    assert await _ours_left(db) == (0, 0)


async def test_each_row_beside_a_damaged_one_is_written_once(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = await grow(ours, "bad", 4)
    for task in ("a", "b", "c"):
        await ours.aput_writes(last, [("m", messages(9))], task)
    await execute(db, _hurt("03", _FLIP))
    await execute(db, f"UPDATE checkpoint_writes SET {_FLIP} WHERE task_id = 'b'")  # noqa: S608 -- fixed text
    statements = {
        statement.format(locked=locked): key
        for statement, key in (
            (_sql.REHYDRATE_REWRITE_SQL, 3),  # its version
            (_sql.REHYDRATE_REWRITE_WRITES_SQL, 3),  # its task
        )
        for locked in ("SKIP LOCKED", "")
    }
    written: list[str] = []
    real = AsyncCursor.execute

    async def record(cur: Any, query: Any, params: Any = None, **kw: Any) -> Any:
        if query in statements:
            written.extend(params[statements[query]])
        return await real(cur, query, params, **kw)

    monkeypatch.setattr(AsyncCursor, "execute", record)
    with pytest.raises(PatchError):
        await rehydrate(db)

    assert sorted(written) == ["01", "02", "04", "a", "c"]


@pytest.mark.parametrize("scan_blocks", [1, rehydrate_module._SCAN_BLOCKS])
async def test_damaged_rows_in_many_batches_and_scans_are_all_counted_and_some_named(
    db: str, monkeypatch: pytest.MonkeyPatch, scan_blocks: int
) -> None:
    # damaged as inserted: an UPDATE would move all of them to the table's last block
    good = _patch.compress(b"x" * 600)
    await execute(
        db,
        """INSERT INTO checkpoint_blobs
           SELECT 'bad', '', 'm', lpad(i::text, 4, '0'), 'opc:zstd:bytes',
                  CASE WHEN i %% 40 = 0 THEN %s ELSE %s END
           FROM generate_series(1, 1200) i""",
        (good[:-1] + bytes([good[-1] ^ 1]), good),
    )
    ((blocks,),) = await fetch(
        db,
        """SELECT count(DISTINCT (ctid::text::point)[0]) FROM checkpoint_blobs
           WHERE version::int % 40 = 0""",
    )
    assert blocks > 2
    left = [r for r in await _values_of_ours(db) if int(r[1]) % 40 == 0]
    assert len(left) == 30
    monkeypatch.setattr(rehydrate_module, "_SCAN_BLOCKS", scan_blocks)

    with pytest.raises(PatchError) as raised:
        await rehydrate(db, batch_bytes=6_000)  # ten rows a batch

    assert await _values_of_ours(db) == left
    named = _named(raised.value)
    assert len(named) == rehydrate_module._NAMED_ROWS == 20
    assert set(named) <= {(r[0], r[1]) for r in left}
    assert str(raised.value).startswith("30 row(s) ")
    assert "\n  and 10 more\n" in str(raised.value)
    assert _in_all(raised.value) == (0, 30)


@pytest.mark.parametrize(
    ("version", "change"),
    [
        ("03", _FLIP),
        ("01", _FLIP),
        # it decodes, and only the patches on it do not: docs/rollback.md
        (
            "01",
            "blob = (SELECT blob FROM checkpoint_blobs WHERE thread_id = 'z' AND version = '01')",
        ),
    ],
    ids=["a patch", "a base", "a base that holds another value"],
)
async def test_a_damaged_row_restored_after_the_run_reads_and_a_rerun_finishes(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    version: LiteralString,
    change: LiteralString,
) -> None:
    """The run rewrites a healthy base under the damaged patch it leaves: the patch must
    apply to it as before."""
    await grow(ours, "bad", 4)
    await put_values(ours, "z", "c01", {"m": messages(3)}, versions={"m": "01"})
    ((typ, backup),) = await fetch(
        db,
        "SELECT type, blob FROM checkpoint_blobs WHERE thread_id = 'bad' AND version = %s",
        (version,),
    )
    await execute(db, _hurt(version, change))
    with pytest.raises(PatchError):
        await rehydrate(db)
    assert {r[0] for r in await _values_of_ours(db)} == {"bad"}
    if version == "03":
        assert await stored_forms(db, "bad") == [
            ("01", "msgpack", None),
            ("02", "msgpack", None),
            ("03", PATCH_TYPE, "01"),
            ("04", "msgpack", None),
        ]

    await execute(
        db,
        "UPDATE checkpoint_blobs SET type = %s, blob = %s WHERE thread_id = 'bad' AND version = %s",
        (typ, backup, version),
    )

    assert await all_read_back(fresh_reader, "bad") == 4
    await rehydrate(db)
    assert await _ours_left(db) == (0, 0)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        values = [
            t.checkpoint["channel_values"]["m"]
            async for t in upstream.alist(config("bad"))
        ]
    assert values == [step_value(i) for i in (4, 3, 2, 1)]


async def test_a_rerun_rewrites_what_is_new_and_names_the_same_rows(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await grow(ours, "bad", 4)
    await execute(db, _hurt("03", _FLIP))
    with pytest.raises(PatchError) as first:
        await rehydrate(db)
    # as a row restored from a backup is
    await execute(
        db,
        "INSERT INTO checkpoint_blobs VALUES ('new', '', 'm', '01', 'opc:zstd:bytes', %s)",
        (_patch.compress(b"x" * 600),),
    )

    with pytest.raises(PatchError) as second:
        await rehydrate(db)

    assert str(second.value) == str(first.value)
    assert [r[:2] for r in await _values_of_ours(db)] == [("bad", "03")]
    assert await fetch(
        db, "SELECT type, blob FROM checkpoint_blobs WHERE thread_id = 'new'"
    ) == [("bytes", b"x" * 600)]


async def _add_orphan(uri: str) -> None:
    """A patch with no side row, which no pass selects."""
    await execute(
        uri,
        "INSERT INTO checkpoint_blobs VALUES ('orphan', '', 'm', '01', %s, 'x')",
        (PATCH_TYPE,),
    )


@pytest.mark.parametrize(
    ("damage", "in_all"),
    [
        (_hurt("03", _FLIP), (1, 2)),
        (_hurt("03", "type = 'msgpack', blob = '\\x01'"), (1, 1)),
        (f"{_FULL_COPY_AT_03}; {_hurt('03', _FLIP)}", (1, 2)),
    ],
    ids=["a patch", "a plain value under a side row", "a full copy under a side row"],
)
async def test_the_error_counts_a_row_left_beside_the_ones_it_names(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    damage: LiteralString,
    in_all: tuple[int, int],
) -> None:
    await grow(ours, "bad", 4)
    await execute(db, damage)
    await _add_orphan(db)

    with pytest.raises(PatchError) as raised:
        await rehydrate(db)

    assert _named(raised.value) == [("bad", "03")]
    assert _in_all(raised.value) == await _ours_left(db) == in_all


@pytest.mark.parametrize("orphan", [False, True])
async def test_a_damaged_thread_deleted_during_the_run_does_not_hide_what_is_left(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    orphan: bool,
) -> None:
    await grow(ours, "bad", 4)
    await execute(db, _hurt("03", _FLIP))
    if orphan:
        await _add_orphan(db)
    real = rehydrate_module._rewrite

    async def then_delete(conn: Any, batch: Any) -> None:
        await real(conn, batch)
        await ours.adelete_thread("bad")

    monkeypatch.setattr(rehydrate_module, "_rewrite", then_delete)
    if orphan:
        with pytest.raises(PatchError) as raised:
            await rehydrate(db)
        assert _in_all(raised.value) == (0, 1)
    else:
        await rehydrate(db)  # nothing is left, so nothing failed

    assert await _ours_left(db) == (0, int(orphan))


async def test_a_full_copy_under_a_side_row_is_rewritten_though_that_base_is_damaged(
    db: str, ours: AsyncOpenPostgresCheckpointer, caplog: pytest.LogCaptureFixture
) -> None:
    """It needs no base, so neither run nor dry run may name it, or count it twice."""
    await grow(ours, "bad", 4)
    await execute(db, _FULL_COPY_AT_03)
    await execute(db, _hurt("01", _NO_HEADER))
    stay = [("bad", version) for version in ("01", "02", "04")]

    with caplog.at_level(logging.WARNING, logger=rehydrate_module.__name__):
        sized = await rehydrate(db, dry_run=True)
    with pytest.raises(PatchError) as raised:
        await rehydrate(db)

    assert _named(caplog.messages[0]) == _named(raised.value) == stay
    assert (sized.patches, sized.full_copies) == (0, 1)
    assert [r[:2] for r in await _values_of_ours(db)] == stay
    assert _in_all(raised.value) == await _ours_left(db) == (2, 3)


async def test_a_value_replaced_meanwhile_by_an_empty_channel_stays_null(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    await grow(ours, "t", 2)
    real = rehydrate_module._rewrite

    async def replace_first(conn: Any, batch: Any) -> None:
        if batch[0]["version"] == "02":
            await ours.adelete_thread("t")
            await execute(
                db,
                "INSERT INTO checkpoint_blobs VALUES ('t', '', 'm', '02', 'empty', NULL)",
            )
        await real(conn, batch)

    monkeypatch.setattr(rehydrate_module, "_rewrite", replace_first)
    await rehydrate(db)

    assert await fetch(db, "SELECT version, type, blob FROM checkpoint_blobs") == [
        ("02", "empty", None)
    ]


async def test_an_error_that_is_no_damage_still_ends_the_run(
    db: str, ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    await grow(ours, "bad", 4)
    await grow(ours, "z", 4)
    await execute(db, _hurt("03", _FLIP))
    real = rehydrate_module._rewrite

    async with await AsyncConnection.connect(db) as other:

        async def beside_a_lock(conn: Any, batch: Any) -> None:
            if batch[0]["thread_id"] == "z":
                await other.execute(
                    "SELECT 1 FROM checkpoint_blobs WHERE thread_id = 'z' FOR UPDATE"
                )
            await real(conn, batch)

        monkeypatch.setattr(rehydrate_module, "_rewrite", beside_a_lock)
        with pytest.raises(LockNotAvailable):
            await rehydrate(
                db, batch_bytes=1, conn_kwargs={"options": "-c lock_timeout=100"}
            )

    assert ("z", "02") in [r[:2] for r in await _values_of_ours(db)]


@pytest.mark.parametrize(
    "damage",
    [
        "a full copy's header",
        "a patch's header",
        "a base deleted",
        "a base now plain and empty",
    ],
)
async def test_a_dry_run_sizes_the_rows_a_run_rewrites_and_names_the_ones_it_cannot(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    capsys: pytest.CaptureFixture[str],
    damage: str,
) -> None:
    for thread in ("a", "bad", "z"):
        await grow(ours, thread, 4)
    statement, stay = _DAMAGE[damage]
    await execute(db, statement)
    before = await _values_of_ours(db)
    rewritable = [r for r in before if r[0] != "bad" or r[1] not in stay]

    await asyncio.to_thread(rehydrate_module.main, [db, "--dry-run"])  # does not exit 1

    out, err = capsys.readouterr()
    assert _named(err) == [("bad", version) for version in stay]
    assert await _values_of_ours(db) == before
    assert await fetch(db, "SELECT count(*) FROM opc_patching_off") == [(0,)]
    with pytest.raises(PatchError):
        await rehydrate(db)
    ((plain_bytes,),) = await fetch(
        db,
        """SELECT sum(octet_length(blob)) FROM checkpoint_blobs
           WHERE (thread_id, version) IN (SELECT * FROM unnest(%s::text[], %s::text[]))""",
        ([r[0] for r in rewritable], [r[1] for r in rewritable]),
    )
    sized = rehydrate_module.RehydrateReport(
        patches=sum(r[4] is not None for r in rewritable),
        full_copies=sum(r[4] is None for r in rewritable),
        stored_bytes=sum(len(r[3]) for r in rewritable),
        rewritten_bytes=plain_bytes,
    )
    assert out == f"{sized}\n"
