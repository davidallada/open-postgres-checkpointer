# pyright: reportPrivateUsage=false
"""Integration tests for ``open_postgres_checkpointer.compact`` (ADR-0050)."""

from __future__ import annotations

import asyncio
import json
import random
import subprocess
import sys
from typing import TYPE_CHECKING, Any, LiteralString, cast

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncClientCursor, AsyncConnection, OperationalError, sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import QueryCanceled

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    MigrationError,
    PatchConfig,
    _sql,
    alist_threads,
)
from open_postgres_checkpointer import compact as compact_module
from open_postgres_checkpointer.compact import compact
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    META,
    config,
    execute,
    fetch,
    head_row,
    id_versioned_checkpoint,
    messages,
    put_step,
    put_values,
    rows_read,
    rows_scanned,
    step_value,
    wait_for_lock,
)
from .conftest import (
    _Chat,
    _chat_graph,
    _subgraph_graph,
    checkpoint_key,
    without_token,
)

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration


async def _seed_upstream_chat(
    upstream: AsyncPostgresSaver,
    thread_id: str,
    *,
    turns: int = 6,
    subgraph: bool = False,
) -> None:
    builder = _subgraph_graph() if subgraph else _chat_graph(_Chat)
    app = builder.compile(checkpointer=upstream)
    cfg: RunnableConfig = {"configurable": {"thread_id": thread_id}}
    for turn in range(turns):
        # Grow each turn enough to compress strongly.
        content = f"turn-{turn} " + (f"sentence-{turn}-" + "alpha " * 30) * 3
        await app.ainvoke(
            {"messages": [{"role": "user", "content": content}]},
            cfg,
        )


async def _seed_upstream_steps(
    upstream: AsyncPostgresSaver,
    thread_id: str,
    steps: int,
    *,
    with_writes: bool = True,
    with_internal_blob: bool = False,
) -> RunnableConfig:
    parent: RunnableConfig = config(thread_id)
    for i in range(1, steps + 1):
        val = step_value(i)
        if with_internal_blob and i == 1:
            # Large internal __* channel that must stay untouched by compact().
            cp = {
                "v": 4,
                "id": f"c{i:02d}",
                "ts": f"2026-01-01T00:00:{i:02d}+00:00",
                "channel_values": {"m": val, "__start__": {"seed": "z" * 2048}},
                "channel_versions": {
                    "m": f"{i:032d}.0.0",
                    "__start__": f"{i:032d}.0.1",
                },
                "versions_seen": {},
            }
            parent = await upstream.aput(
                parent,
                cp,  # type: ignore[arg-type]
                {"source": "loop", "step": i, "parents": {}},
                {"m": f"{i:032d}.0.0", "__start__": f"{i:032d}.0.1"},
            )
        else:
            parent = await put_step(cast("Any", upstream), parent, i, val)
    if with_writes:
        await upstream.aput_writes(
            parent,
            [
                ("m", messages(12)),
                ("small", "tiny"),
                ("__start__", {"payload": "w" * 2048}),
            ],
            "task-1",
        )
    return parent


async def test_compact_upstream_history_reads_identically_and_rehydrates_cleanly(
    fresh_db: str,
) -> None:
    # 1. Seed a database written purely by upstream AsyncPostgresSaver.
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_chat(upstream, "chat-1", turns=6)
        await _seed_upstream_chat(upstream, "sub-1", turns=3, subgraph=True)
        await _seed_upstream_steps(
            upstream, "steps-1", 10, with_writes=True, with_internal_blob=True
        )
        upstream_listed = [t async for t in upstream.alist(None)]
        upstream_by_cfg = [await upstream.aget_tuple(t.config) for t in upstream_listed]
        chat_history = [
            s.values
            async for s in _chat_graph(_Chat)
            .compile(checkpointer=upstream)
            .aget_state_history({"configurable": {"thread_id": "chat-1"}})
        ]
        sub_history = [
            s.values
            async for s in _subgraph_graph()
            .compile(checkpointer=upstream)
            .aget_state_history({"configurable": {"thread_id": "sub-1"}})
        ]

    # 2. Adopt in place via setup().
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%'",
    ) == [(0,)]

    # 3. Compact in place.
    report = await compact(fresh_db)

    assert report.dry_run is False
    assert report.has_more is False
    assert report.threads_compacted == 3
    assert report.threads_skipped_locked == 0
    assert report.blobs_compressed > 0
    assert report.writes_compressed > 0
    assert report.bytes_after < report.bytes_before

    # Internal __* channels must be untouched in both blobs and writes.
    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM checkpoint_blobs WHERE left(channel, 2) = '__' AND type LIKE 'opc:%%'",
    ) == [(0,)]
    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM checkpoint_writes WHERE left(channel, 2) = '__' AND type LIKE 'opc:%%'",
    ) == [(0,)]
    # Verify our seeded large __start__ blob and write actually exist and stayed plain.
    assert (
        await fetch(
            fresh_db,
            "SELECT count(*) FROM checkpoint_blobs WHERE channel = '__start__' AND octet_length(blob) >= 1024 AND type NOT LIKE 'opc:%%'",
        )
    )[0][0] >= 1

    # Compaction writes compressed full copies only, never a patch.
    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:zstd-patch:%%'",
    ) == [(0,)]

    # 4. AsyncOpenPostgresCheckpointer reads back identical checkpoints and states.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        ours_listed = [without_token(t) async for t in ours.alist(None)]
        assert ours_listed == upstream_listed
        ours_by_cfg = [
            without_token(t) if t is not None else None
            for t in [await ours.aget_tuple(orig.config) for orig in upstream_listed]
        ]
        assert ours_by_cfg == upstream_by_cfg
        assert [
            s.values
            async for s in _chat_graph(_Chat)
            .compile(checkpointer=ours)
            .aget_state_history({"configurable": {"thread_id": "chat-1"}})
        ] == chat_history
        assert [
            s.values
            async for s in _subgraph_graph()
            .compile(checkpointer=ours)
            .aget_state_history({"configurable": {"thread_id": "sub-1"}})
        ] == sub_history

    # 5. Full round-trip rollback via rehydrate(): upstream reads byte-identical state.
    rehyd = await rehydrate(fresh_db)
    assert rehyd.patches == 0
    assert rehyd.full_copies == report.blobs_compressed
    assert rehyd.writes == report.writes_compressed
    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    assert await fetch(
        fresh_db,
        """SELECT (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')
                + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%%')""",
    ) == [(0,)]

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        assert [t async for t in upstream.alist(None)] == upstream_listed
        assert [
            await upstream.aget_tuple(t.config) for t in upstream_listed
        ] == upstream_by_cfg
        assert [
            s.values
            async for s in _chat_graph(_Chat)
            .compile(checkpointer=upstream)
            .aget_state_history({"configurable": {"thread_id": "chat-1"}})
        ] == chat_history
        assert [
            s.values
            async for s in _subgraph_graph()
            .compile(checkpointer=upstream)
            .aget_state_history({"configurable": {"thread_id": "sub-1"}})
        ] == sub_history


async def test_compact_is_idempotent_on_rerun(fresh_db: str) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-idem", 8, with_writes=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    first = await compact(fresh_db)
    assert first.blobs_compressed > 0
    assert first.writes_compressed > 0

    second = await compact(fresh_db)
    assert second.threads_scanned == 0
    assert second.threads_compacted == 0
    assert second.blobs_compressed == 0
    assert second.writes_compressed == 0
    assert second.bytes_before == 0
    assert second.bytes_after == 0
    assert second.has_more is False

    explicit = await compact(fresh_db, thread_ids=["t-idem"])
    assert explicit.threads_scanned == 1
    assert explicit.threads_compacted == 0
    assert explicit.blobs_compressed == 0
    assert explicit.writes_compressed == 0


async def test_compact_dry_run_reports_exact_savings_and_leaves_db_byte_identical(
    fresh_db: str,
) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-dry", 8, with_writes=True)
        expected = [t async for t in upstream.alist(None)]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    blob_hash_sql = (
        "SELECT md5(string_agg(row_to_json(b)::text, ',' ORDER BY thread_id, checkpoint_ns, channel, version)) "
        "FROM checkpoint_blobs b"
    )
    write_hash_sql = (
        "SELECT md5(string_agg(row_to_json(w)::text, ',' ORDER BY thread_id, checkpoint_ns, checkpoint_id, task_id, idx)) "
        "FROM checkpoint_writes w"
    )
    blobs_before = await fetch(fresh_db, blob_hash_sql)
    writes_before = await fetch(fresh_db, write_hash_sql)

    dry = await compact(fresh_db, dry_run=True)

    assert dry.dry_run is True
    assert dry.threads_compacted == 1
    assert dry.blobs_compressed > 0
    assert dry.writes_compressed > 0
    assert dry.bytes_after < dry.bytes_before
    assert await fetch(fresh_db, blob_hash_sql) == blobs_before
    assert await fetch(fresh_db, write_hash_sql) == writes_before
    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    # Upstream saver still reads the database untouched.
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        assert [t async for t in upstream.alist(None)] == expected

    real = await compact(fresh_db)
    assert (
        real.threads_compacted,
        real.blobs_compressed,
        real.blobs_unchanged,
        real.writes_compressed,
        real.writes_unchanged,
        real.bytes_before,
        real.bytes_after,
    ) == (
        dry.threads_compacted,
        dry.blobs_compressed,
        dry.blobs_unchanged,
        dry.writes_compressed,
        dry.writes_unchanged,
        dry.bytes_before,
        dry.bytes_after,
    )


async def test_compact_refuses_when_opc_patching_off_is_set(fresh_db: str) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-off", 6, with_writes=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    await rehydrate(fresh_db)
    assert await fetch(fresh_db, "SELECT count(*) FROM opc_patching_off") == [(1,)]

    with pytest.raises(CheckpointerError, match="opc_patching_off"):
        await compact(fresh_db)

    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    assert await fetch(
        fresh_db,
        """SELECT (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')
                + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%%')""",
    ) == [(0,)]


async def test_compact_skips_locked_thread_and_compacts_others(fresh_db: str) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-locked", 6, with_writes=True)
        await _seed_upstream_steps(upstream, "t-open", 6, with_writes=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    async with (
        await AsyncConnection.connect(fresh_db, autocommit=True) as holder,
        holder.transaction(),
    ):
        await holder.execute(
            "SELECT 1 FROM opc_thread_head WHERE thread_id = 't-locked' FOR UPDATE"
        )
        report = await compact(fresh_db)

    assert report.threads_scanned == 2
    assert report.threads_compacted == 1
    assert report.threads_skipped_locked == 1
    assert (
        await fetch(
            fresh_db,
            "SELECT count(*) FROM checkpoint_blobs WHERE thread_id = 't-locked' AND type LIKE 'opc:%%'",
        )
    ) == [(0,)]
    assert (
        await fetch(
            fresh_db,
            "SELECT count(*) FROM checkpoint_blobs WHERE thread_id = 't-open' AND type LIKE 'opc:%%'",
        )
    )[0][0] > 0

    # Once the lock is released, the remaining thread compacts cleanly.
    report2 = await compact(fresh_db)
    assert report2.threads_scanned == 1
    assert report2.threads_compacted == 1
    assert report2.threads_skipped_locked == 0


async def _plain_threads(db: str, *threads: str) -> dict[tuple[str, str, str], Any]:
    """Each thread as upstream's saver wrote it, five values long; returns what it read."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.setup()
        for thread in threads:
            await _seed_upstream_steps(upstream, thread, 5)
        read = {checkpoint_key(t): t async for t in upstream.alist(None)}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as ours:
        await ours.setup()
    return read


async def _plain_blobs(db: str) -> list[tuple[Any, ...]]:
    return await fetch(
        db,
        """SELECT thread_id, version FROM checkpoint_blobs
           WHERE type NOT LIKE 'opc:%' ORDER BY 1, 2""",
    )


async def test_compact_goes_through_every_page_of_candidate_threads(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(compact_module, "_THREAD_PAGE_SIZE", 2)
    await _plain_threads(fresh_db, "a", "b", "c", "d", "e")

    report = await compact(fresh_db)

    assert (report.threads_compacted, report.has_more) == (5, False)


#: The third of a thread's five values: with `batch_bytes=1` a batch is one value, so two
#: are committed before the batch that waits for this row.
_HOLD_BAD = """SELECT FROM checkpoint_blobs
               WHERE thread_id = 'bad' AND version = '03' FOR UPDATE"""


@pytest.mark.parametrize("error", ["statement_timeout", "lock_timeout", "deadlock"])
async def test_compact_goes_on_past_a_thread_it_cannot_finish(
    fresh_db: str, caplog: pytest.LogCaptureFixture, error: str
) -> None:
    """A run goes in ``thread_id`` order, so one that ended here would never reach the
    threads after it. What it had rewritten of the thread reads back, and a rerun ends it."""
    read = await _plain_threads(fresh_db, "a", "bad", "c")
    # as in test_sweep.py: the compaction checks for a deadlock once the other side has
    # joined it, and the other side never checks
    setting = "deadlock_timeout=5s" if error == "deadlock" else f"{error}=1s"
    uri = make_conninfo(fresh_db, options=f"-c {setting}")
    async with await AsyncConnection.connect(fresh_db) as holder:
        await holder.execute("SET deadlock_timeout = '10min'")
        await holder.execute(_HOLD_BAD)
        running = asyncio.create_task(compact(uri, batch_bytes=1))
        if error == "deadlock":
            await wait_for_lock(fresh_db, marker="checkpoint_blobs")
            await holder.execute(
                "SELECT FROM opc_thread_head WHERE thread_id = 'bad' FOR UPDATE"
            )
            await holder.rollback()
        report = await running

    assert (report.threads_scanned, report.threads_failed) == (3, 1)
    assert (report.threads_compacted, report.threads_skipped_locked) == (3, 0)
    assert report.last_thread_id == "c"
    (record,) = [r for r in caplog.records if r.name == compact_module.__name__]
    assert "'bad'" in record.getMessage()
    assert await _plain_blobs(fresh_db) == [("bad", v) for v in ("03", "04", "05")]

    async def assert_unchanged() -> None:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
            assert {
                checkpoint_key(t): without_token(t) async for t in ours.alist(None)
            } == read

    await assert_unchanged()
    rest = await compact(fresh_db)
    assert (rest.threads_compacted, rest.threads_failed) == (1, 0)
    assert await _plain_blobs(fresh_db) == []
    await assert_unchanged()


@pytest.mark.parametrize(
    "command",
    [
        ("open_postgres_checkpointer", "compact"),
        ("open_postgres_checkpointer.compact",),
    ],
    ids=["opc", "opc-compact"],
)
async def test_opc_compact_names_a_thread_that_times_out(
    fresh_db: str, command: tuple[str, ...]
) -> None:
    """As the sweeps do: on stderr, and the exit code stays 0."""
    await _plain_threads(fresh_db, "a", "bad", "c")
    uri = make_conninfo(fresh_db, options="-c lock_timeout=1s")
    async with await AsyncConnection.connect(fresh_db) as holder:
        await holder.execute(_HOLD_BAD)
        proc = subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
            [sys.executable, "-m", *command, uri, "--json"],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )

    assert proc.stderr.startswith("compact: thread 'bad' was not fully compacted: ")
    report = json.loads(proc.stdout)
    assert (proc.returncode, report["threads_failed"]) == (0, 1)
    assert {thread for thread, _ in await _plain_blobs(fresh_db)} == {"bad"}


async def test_a_compaction_that_is_cancelled_on_the_server_ends(fresh_db: str) -> None:
    """``pg_cancel_backend`` has the SQLSTATE of a statement timeout."""
    await _plain_threads(fresh_db, "a", "bad", "c")
    async with await AsyncConnection.connect(fresh_db) as holder:
        await holder.execute(_HOLD_BAD)
        running = asyncio.create_task(compact(fresh_db))
        await wait_for_lock(fresh_db, marker="checkpoint_blobs")
        cancelled = await fetch(
            fresh_db,
            """SELECT pg_cancel_backend(pid) FROM pg_stat_activity
               WHERE wait_event_type = 'Lock' AND datname = current_database()""",
        )
        assert cancelled == [(True,)]
        with pytest.raises(QueryCanceled, match="user request"):
            await running

    assert {thread for thread, _ in await _plain_blobs(fresh_db)} == {"bad", "c"}


async def test_compact_max_threads_and_small_batch_bytes_resume_until_done(
    fresh_db: str,
) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        for idx in range(4):
            await _seed_upstream_steps(upstream, f"t-{idx:02d}", 8, with_writes=True)
        upstream_by_key = {checkpoint_key(t): t async for t in upstream.alist(None)}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    passes: list[Any] = []
    while True:
        rep = await compact(fresh_db, max_threads=2, batch_bytes=4096)
        passes.append(rep)
        if not rep.has_more:
            break
        assert len(passes) < 10

    assert len(passes) == 2
    assert passes[0].has_more is True
    assert passes[0].threads_compacted == 2
    assert passes[1].has_more is False
    assert passes[1].threads_compacted == 2
    assert sum(p.blobs_compressed for p in passes) > 0
    assert sum(p.writes_compressed for p in passes) > 0

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        assert {
            checkpoint_key(t): without_token(t) async for t in ours.alist(None)
        } == upstream_by_key


async def test_compact_seeds_missing_head_row_without_breaking_fence_or_listing(
    fresh_db: str,
) -> None:
    # Run setup() BEFORE upstream writes `t-late`, so `t-late` has no opc_thread_head row.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await _seed_upstream_steps(upstream, "t-late", 6, with_writes=False)

    assert await fetch(
        fresh_db,
        "SELECT count(*) FROM opc_thread_head WHERE thread_id = 't-late'",
    ) == [(0,)]

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        # Read before compact: token_seq is 0 because no head row exists yet.
        before_read = await ours.aget_tuple(config("t-late"))
        assert before_read is not None

        report = await compact(fresh_db)
        assert report.threads_compacted == 1
        assert report.blobs_compressed > 0

        # Head row was seeded as migration 6 seeds one: the latest root checkpoint, seq 0.
        assert await fetch(
            fresh_db,
            "SELECT head_id, seq FROM opc_thread_head WHERE thread_id = 't-late'",
        ) == [("c06", 0)]

        # The pre-compact forward reader at head_id is still admitted by aput.
        await put_step(ours, before_read.config, 7, step_value(7))
        after_read = await ours.aget_tuple(config("t-late"))
        assert after_read is not None
        assert after_read.checkpoint["id"] == "c07"
        assert after_read.checkpoint["channel_values"]["m"] == step_value(7)

        threads = [
            t.config.get("configurable", {})["thread_id"]
            async for t in alist_threads(ours)
        ]
        assert threads == ["t-late"]


async def test_compact_seeds_the_head_at_a_root_checkpoint_though_a_subgraphs_is_newer(
    fresh_db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await _seed_upstream_steps(upstream, "t-sub", 6, with_writes=False)
        child = id_versioned_checkpoint("c99")
        await upstream.aput(config("t-sub", checkpoint_ns="child:1"), child, META, {})

    await compact(fresh_db)

    assert await head_row(fresh_db, "t-sub") == ("c06", 0)


async def test_compact_keeps_a_live_patch_and_its_base_readable(
    fresh_db: str,
) -> None:
    """A plain upstream blob a live write after adoption already patched against is
    compressed as a full copy, and the live patch row is left as it was."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-base", 6, with_writes=False)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
        # Live OPC reads c06 (plain version "06") and writes c07 as a patch against "06".
        latest = await ours.aget_tuple(config("t-base"))
        assert latest is not None
        await put_step(ours, latest.config, 7, step_value(7))

        assert await fetch(
            fresh_db,
            "SELECT base_version FROM opc_blob_patch WHERE thread_id = 't-base' AND version = '07'",
        ) == [("06",)]

        report = await compact(fresh_db)
        assert report.blobs_compressed >= 1
        assert await fetch(
            fresh_db,
            "SELECT version, base_version FROM opc_blob_patch WHERE thread_id = 't-base'",
        ) == [("07", "06")]

        # Version "06" must be a full copy (opc:zstd:*), NOT a patch.
        ((v06_type,),) = await fetch(
            fresh_db,
            "SELECT type FROM checkpoint_blobs WHERE thread_id = 't-base' AND channel = 'm' AND version = '06'",
        )
        assert v06_type.startswith("opc:zstd:")
        assert not v06_type.startswith("opc:zstd-patch:")

        # Reading c07 and all earlier steps succeeds cleanly.
        for i in range(1, 8):
            tup = await ours.aget_tuple(config("t-base", f"c{i:02d}"))
            assert tup is not None
            assert tup.checkpoint["channel_values"]["m"] == step_value(i)

    # Full rollback via rehydrate still succeeds.
    await rehydrate(fresh_db)
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        tup = await upstream.aget_tuple(config("t-base", "c07"))
        assert tup is not None
        assert tup.checkpoint["channel_values"]["m"] == step_value(7)


async def test_compact_respects_custom_patch_config_and_requires_setup(
    fresh_db: str,
) -> None:
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-cfg", 4, with_writes=False)

    # Before OPC setup(), compact refuses with MigrationError.
    with pytest.raises(MigrationError):
        await compact(fresh_db)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    # With a very high min_compress_bytes, all rows stay unchanged.
    high = await compact(
        fresh_db,
        patch_config=PatchConfig(
            min_compress_bytes=1_000_000, min_patch_bytes=1_000_000
        ),
    )
    assert high.blobs_compressed == 0
    assert high.threads_compacted == 0

    # With normal thresholds, rows compact.
    normal = await compact(
        fresh_db,
        patch_config=PatchConfig(min_compress_bytes=256),
    )
    assert normal.blobs_compressed >= 1


async def test_compact_aborts_if_opc_patching_off_set_mid_run(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If rehydrate sets opc_patching_off while compact is running, the in-flight write
    CTE refuses without modifying rows and raises CheckpointerError."""
    from open_postgres_checkpointer import compact as compact_module

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-mid", 6, with_writes=False)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    real_apply = compact_module._apply_updates

    async def flip_switch_before_apply(
        conn: Any, table: Any, thread_id: str, updates: Any, tally: Any
    ) -> None:
        # Commit opc_patching_off on a separate connection right before the write CTE runs.
        await execute(
            fresh_db,
            "INSERT INTO opc_patching_off DEFAULT VALUES ON CONFLICT DO NOTHING",
        )
        await real_apply(conn, table, thread_id, updates, tally)

    monkeypatch.setattr(compact_module, "_apply_updates", flip_switch_before_apply)

    with pytest.raises(CheckpointerError, match="opc_patching_off"):
        await compact(fresh_db)

    assert await fetch(fresh_db, "SELECT count(*) FROM opc_blob_patch") == [(0,)]
    assert await fetch(
        fresh_db, "SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%'"
    ) == [(0,)]


async def test_compact_never_fences_a_warm_reader_and_its_put_stays_readable(
    fresh_db: str,
) -> None:
    """A warm saver that read an older checkpoint before compaction (its base cache holds
    that plain version) resumes from it afterwards: the put is admitted, and what it wrote
    reads back, because compaction changed no seq and left every row a full copy."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-tt", 7, with_writes=False)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
        old_read = await ours.aget_tuple(config("t-tt", "c03"))
        assert old_read is not None

        report = await compact(fresh_db)
        assert report.threads_compacted == 1

        await put_step(ours, old_read.config, 8, step_value(8))

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as cold:
        resumed = await cold.aget_tuple(config("t-tt", "c08"))
        assert resumed is not None
        assert resumed.checkpoint["channel_values"]["m"] == step_value(8)


@pytest.mark.parametrize("read_again", [False, True])
async def test_a_run_compaction_overtakes_still_patches_against_its_base(
    fresh_db: str, read_again: bool
) -> None:
    """Compaction rewrites the base row a run holds, with the same value. The run's next put
    is the patch it would have been, also when the run reads the rewritten row first: a
    patch may be up to a quarter of the base's stored size, and compaction shrinks that."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t", 3, with_writes=False)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
        read = await ours.aget_tuple(config("t"))
        assert read is not None
        assert (await compact(fresh_db)).threads_compacted == 1

        if read_again:
            assert await ours.aget_tuple(config("t")) is not None
        value = step_value(10)
        last = await put_step(ours, read.config, 4, value)
        refused = ours.stats().fk_retries
        await put_step(ours, last, 5, step_value(11))
        assert ours.stats().fk_retries == refused  # it now knows the rewritten row

    assert await fetch(
        fresh_db, "SELECT version, base_version FROM opc_blob_patch ORDER BY version"
    ) == [("04", "03"), ("05", "03")]
    [(base_size, patch_size)] = await fetch(
        fresh_db,
        """
        SELECT max(octet_length(blob)) FILTER (WHERE version = '03'),
               max(octet_length(blob)) FILTER (WHERE version = '04')
        FROM checkpoint_blobs
        """,
    )
    assert patch_size > base_size / 4  # a base first read now would get a full copy
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as cold:
        got = await cold.aget_tuple(last)
        assert got is not None
        assert got.checkpoint["channel_values"]["m"] == value


async def test_compact_after_thread_cursor_advances_past_incompressible_threads(
    fresh_db: str,
) -> None:
    """Passing after_thread=report.last_thread_id lets bounded max_threads loops
    advance past incompressible threads and terminate cleanly."""
    rng = random.Random(42)
    # Random high-entropy bytes cannot be compressed by zstd, so thread "t-00" remains a
    # candidate row in checkpoint_blobs after compaction.
    incompressible = rng.randbytes(4096)

    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await upstream.aput(
            config("t-00"),
            {
                "v": 4,
                "id": "c01",
                "ts": "2026-01-01T00:00:00+00:00",
                "channel_values": {"m": incompressible},
                "channel_versions": {"m": "01"},
                "versions_seen": {},
                "updated_channels": ["m"],
            },
            {"source": "loop", "step": 1, "parents": {}},
            {"m": "01"},
        )
        await _seed_upstream_steps(upstream, "t-01", 4, with_writes=False)
        await _seed_upstream_steps(upstream, "t-02", 4, with_writes=False)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    cursor: str | None = None
    seen_last: list[str | None] = []
    total_compacted = 0
    while True:
        rep = await compact(fresh_db, max_threads=1, after_thread=cursor)
        seen_last.append(rep.last_thread_id)
        total_compacted += rep.threads_compacted
        if not rep.has_more:
            break
        cursor = rep.last_thread_id
        assert len(seen_last) < 10

    assert seen_last == ["t-00", "t-01", "t-02"]
    assert total_compacted == 2


async def test_compact_bounds_a_batch_below_one_statements_limit(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Postgres closes the connection on a statement of 1 GiB, which ``batch_bytes`` alone
    would allow. The bound is lowered here: rows of 1 GiB would take minutes."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await _seed_upstream_steps(upstream, "t", 6)
    ((largest,),) = await fetch(
        db, "SELECT max(octet_length(blob)) FROM checkpoint_blobs"
    )
    monkeypatch.setattr(_sql, "MAX_BATCH_BYTES", largest)
    real = compact_module._fetch_rows
    batches: list[int] = []

    async def record(*args: Any) -> Any:
        rows = await real(*args)
        batches.append(sum(len(blob) for _, blob in rows.values()))
        return rows

    monkeypatch.setattr(compact_module, "_fetch_rows", record)
    report = await compact(db, batch_bytes=2 * 1024**3)

    assert report.blobs_compressed == 6
    assert max(batches) <= largest


async def test_compact_candidate_thread_queries_use_index_scans(fresh_db: str) -> None:
    """The combined loose-index-scan candidate query walks primary-key
    indexes to the next thread instead of reading every row, and orders in PostgreSQL's
    collation."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        for tid in ("a", "B", "c", "D"):
            last = await _seed_upstream_steps(upstream, tid, 30, with_writes=True)
            for task in range(2, 11):
                await upstream.aput_writes(last, [("m", messages(12))], f"task-{task}")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()

    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        await conn.execute("ANALYZE checkpoint_blobs, checkpoint_writes")
        # without this a table this small is read whole, whatever the statement
        await conn.execute("SET enable_seqscan = off")
        async with AsyncClientCursor(conn) as cur:
            await cur.execute(
                "EXPLAIN (ANALYZE, FORMAT JSON) "
                + _sql.COMPACT_CANDIDATE_THREADS_SQL.format(after="TRUE"),
                {"min_compress_bytes": 256, "limit": 50},
            )
            explained = await cur.fetchone()
        assert explained is not None
        for table in ("checkpoint_blobs", "checkpoint_writes"):
            count = sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
            (total,) = (await fetch(fresh_db, count))[0]
            read = rows_read(explained[0][0]["Plan"], table)
            # one probe per thread, plus the short values it steps over
            assert 0 < read <= total // 4, (table, read, total)

    # mixed-case thread IDs under en_US.utf8 collation must paginate cleanly via
    # after_thread without skipping or double-counting any thread.
    cursor: str | None = None
    visited: list[str | None] = []
    while True:
        rep = await compact(fresh_db, max_threads=1, after_thread=cursor, dry_run=True)
        visited.append(rep.last_thread_id)
        if not rep.has_more:
            break
        cursor = rep.last_thread_id
        assert len(visited) < 10

    assert len(visited) == 4
    assert set(visited) == {"a", "B", "c", "D"}
    whole = await compact(fresh_db, max_threads=sys.maxsize, dry_run=True)
    assert whole.has_more is False

    # explicit thread_ids truncated by max_threads leaves last_thread_id=None.
    trunc = await compact(fresh_db, thread_ids=["a", "B"], max_threads=1, dry_run=True)
    assert trunc.has_more is True
    assert trunc.last_thread_id is None
    assert "--after-thread" not in trunc.format_text()


@pytest.mark.parametrize(
    ("thread", "threads"),
    [("md5(%s || i / 20)", 51), ("left(%s, 0) || 't'", 1)],
    ids=["many threads", "one thread"],
)
async def test_compact_reads_a_mostly_compacted_table_once(
    db: str, thread: LiteralString, threads: int
) -> None:
    """A rerun, once the statistics say every value is ours: the values it still finds do
    not compress, and stay plain for good."""
    insert: LiteralString = f"""INSERT INTO checkpoint_blobs
            (thread_id, channel, version, type, blob)
        SELECT {thread}, 'm', %s || i, %s, %s FROM generate_series(1, %s) i"""  # noqa: S608 -- fixed expressions
    incompressible = random.Random(1).randbytes(600)
    ours_row = ("ours", "v2-", "opc:zstd:msgpack", incompressible, 20_000)
    await execute(db, insert, ours_row)
    await execute(db, "ANALYZE")
    await execute(db, insert, ("plain", "v1-", "msgpack", incompressible, 1_000))
    before = await rows_scanned(db, "checkpoint_blobs")

    report = await compact(db, dry_run=True)

    assert (report.threads_scanned, report.blobs_unchanged) == (threads, 1_000)
    # once to find the threads, once to read each one's rows
    assert await rows_scanned(db, "checkpoint_blobs") - before <= 2.1 * 21_000


async def test_compact_never_fences_a_live_run(fresh_db: str) -> None:
    """A run that read the head before compaction writes its first root pending writes
    and its next checkpoint afterwards: compaction changes no seq on the head row."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-run", 6, with_writes=False)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
        run_read = await ours.aget_tuple(config("t-run"))
        assert run_read is not None

        report = await compact(fresh_db)
        assert report.threads_compacted == 1

        await ours.aput_writes(
            run_read.config, [("m", step_value(7))], task_id="task-1"
        )
        await put_step(ours, run_read.config, 7, step_value(7))


async def test_compact_leaves_a_parked_claim_as_it_was(fresh_db: str) -> None:
    """A thread parked on a pre-aput write claim keeps its head row unchanged, and the
    parked run goes on to write and commit after compaction."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await upstream.setup()
        await _seed_upstream_steps(upstream, "t-park", 6, with_writes=False)

    head_sql = "SELECT head_id, seq, claim_id, claim_seq FROM opc_thread_head WHERE thread_id = 't-park'"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
        park_read = await ours.aget_tuple(config("t-park"))
        assert park_read is not None
        await ours.aput_writes(
            park_read.config, [("__resume__", "go")], task_id="task-resume"
        )
        head_before = await fetch(fresh_db, head_sql)

        report = await compact(fresh_db)
        assert report.threads_compacted == 1
        assert report.threads_skipped_locked == 0
        assert await fetch(fresh_db, head_sql) == head_before

        await ours.aput_writes(
            park_read.config, [("__interrupt__", "pause")], task_id="task-int"
        )
        await put_step(ours, park_read.config, 7, step_value(7))


async def test_compact_rolls_back_a_seeded_head_row_when_nothing_compresses(
    fresh_db: str,
) -> None:
    """A thread written by upstream after setup() and holding nothing compressible gets
    no head row from compaction: the seeded row is rolled back with its empty batch."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as ours:
        await ours.setup()
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
        await _seed_upstream_steps(upstream, "t-small", 3, with_writes=False)

    report = await compact(
        fresh_db,
        thread_ids=["t-small"],
        patch_config=PatchConfig(
            min_compress_bytes=1_000_000, min_patch_bytes=1_000_000
        ),
    )

    assert report.threads_compacted == 0
    assert await fetch(
        fresh_db, "SELECT count(*) FROM opc_thread_head WHERE thread_id = 't-small'"
    ) == [(0,)]


async def test_compact_raises_the_connections_error_when_it_dies_in_a_rollback(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """psycopg only logs that a rollback failed, here that of a thread's seeded head row."""
    real = compact_module._compact_step

    async def then_the_server_ends_it(
        conn: AsyncConnection[Any], table: Any, *args: Any, **kwargs: Any
    ) -> Any:
        step = await real(conn, table, *args, **kwargs)
        if table is compact_module._WRITES:  # a batch's last statement
            pid = conn.info.backend_pid
            await execute(db, "SELECT pg_terminate_backend(%s, 10000)", (pid,))
        return step

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        for thread in ("t1", "t2"):
            await put_values(upstream, thread, "c1", {"m": b"small"})
    monkeypatch.setattr(compact_module, "_compact_step", then_the_server_ends_it)

    with pytest.raises(OperationalError):
        await compact(db, thread_ids=["t1", "t2"])
