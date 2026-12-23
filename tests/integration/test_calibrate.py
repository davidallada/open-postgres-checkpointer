# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Integration tests for ``PatchConfig`` on real savers and ``calibrate`` against PostgreSQL."""

from __future__ import annotations

import importlib
import json
import sys
import uuid
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import psycopg
import pytest
from langchain_core.messages import AIMessage, AnyMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph, add_messages
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    MigrationError,
    OpenPostgresCheckpointer,
    PatchConfig,
    _migrations,
    _patch,
)
from open_postgres_checkpointer.calibrate import calibrate, main

from ._lifecycle import META, config, execute, fetch, messages, new_checkpoint

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import BaseCheckpointSaver

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


class _LongChat(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


async def _long_reply(state: dict[str, Any]) -> dict[str, list[AIMessage]]:
    turn = len(state["messages"])
    body = f"reply-{turn}: " + ("detailed assistant response text. " * 25)
    return {"messages": [AIMessage(content=body)]}


def _long_reply_graph() -> Any:
    g: Any = StateGraph(_LongChat)
    g.add_node("model", _long_reply)
    g.add_edge(START, "model")
    g.add_edge("model", END)
    return g


async def test_calibrate_on_upstream_written_database_is_read_only(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """Calibration runs directly on an upstream langgraph-checkpoint-postgres database
    without requiring OPC migrations or creating any tables."""
    report = await calibrate(upstream_written_db.uri)

    assert report.corpus.source_format == "upstream"
    assert report.corpus.threads_sampled >= 4
    assert report.corpus.blobs_sampled > 0
    assert report.upstream_bytes > 0
    assert report.recommended_estimate.total_bytes <= report.upstream_bytes
    assert report.recommended_estimate.patched_blobs > 0

    # Confirm no OPC tables were created on the upstream database.
    assert await fetch(
        upstream_written_db.uri, "SELECT to_regclass('opc_migrations')"
    ) == [(None,)]


async def test_calibrate_on_opc_database_and_apply_recommended_config(
    db: str,
) -> None:
    """Calibrate an already-adopted OPC database, then construct both async and sync savers
    using the recommended PatchConfig and base_cache_bytes."""
    app_builder = _long_reply_graph()
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = app_builder.compile(checkpointer=saver)
        for t in range(3):
            cfg = {"configurable": {"thread_id": f"opc-chat-{t}"}}
            for turn in range(6):
                await app.ainvoke(
                    {"messages": [{"role": "user", "content": f"turn-{turn} hello"}]},
                    cfg,
                )

    report = await calibrate(db)
    assert report.corpus.source_format == "opc"
    assert report.corpus.threads_sampled == 3
    assert report.corpus.has_more_threads is False
    assert report.recommended_estimate.patched_blobs > 0
    assert report.recommended_estimate.total_bytes < report.upstream_bytes

    # Sampling caps work as advertised
    capped_threads = await calibrate(db, max_threads=1)
    assert capped_threads.corpus.threads_sampled == 1
    assert capped_threads.corpus.has_more_threads is True
    whole = await calibrate(db, max_threads=sys.maxsize)
    assert whole.corpus.threads_sampled == 3

    capped_bytes = await calibrate(db, max_bytes=1)
    assert capped_bytes.corpus.threads_sampled == 1
    assert capped_bytes.corpus.truncated_by_bytes is True
    assert capped_bytes.corpus.threads_skipped_by_bytes == 2

    explicit = await calibrate(db, thread_ids=["opc-chat-0", "opc-chat-2"])
    assert explicit.corpus.threads_sampled == 2

    # Apply the recommended config directly to both async and sync savers
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db,
        patch_config=report.recommended_config,
        base_cache_bytes=report.recommended_base_cache_bytes,
    ) as tuned:
        assert tuned.patch_config == report.recommended_config
        state = await app_builder.compile(checkpointer=tuned).aget_state(
            {"configurable": {"thread_id": "opc-chat-0"}}
        )
        assert len(state.values["messages"]) == 12

    with OpenPostgresCheckpointer.from_conn_string(
        db,
        patch_config=report.recommended_config,
        base_cache_bytes=report.recommended_base_cache_bytes,
    ) as sync_tuned:
        snap = app_builder.compile(checkpointer=sync_tuned).get_state(
            {"configurable": {"thread_id": "opc-chat-1"}}
        )
        assert len(snap.values["messages"]) == 12


async def test_calibrate_max_bytes_cuts_a_single_large_thread(db: str) -> None:
    """``max_bytes`` bounds a thread larger than the budget: the thread is cut, not read
    whole."""
    tid = "opc-big"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _long_reply_graph().compile(checkpointer=saver)
        cfg = {"configurable": {"thread_id": tid}}
        for turn in range(30):
            await app.ainvoke(
                {"messages": [{"role": "user", "content": f"turn-{turn} hello"}]}, cfg
            )
    whole = await calibrate(db, thread_ids=[tid])
    budget = whole.corpus.raw_blob_bytes // 4

    capped = await calibrate(db, thread_ids=[tid], max_bytes=budget)

    assert capped.corpus.truncated_by_bytes is True
    assert capped.corpus.raw_blob_bytes < budget + capped.corpus.max_blob_bytes


_MIB = 1024 * 1024


@pytest.mark.parametrize("schema", ["ours", "upstream"])
async def test_calibrate_max_bytes_bounds_the_bytes_read_of_large_values(
    fresh_db: str, schema: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Past the cap one value per read is fetched, not the rest of a batch of them."""
    saver_class = (
        AsyncOpenPostgresCheckpointer if schema == "ours" else AsyncPostgresSaver
    )
    async with saver_class.from_conn_string(fresh_db) as saver:
        await saver.setup()
    # 20 blobs and 20 pending writes of 1 MiB, then one small blob after them
    await execute(
        fresh_db,
        """INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
           SELECT 'big', '', 'm', lpad(i::text, 4, '0'), 'bytes',
                  decode(repeat(md5(i::text), 65536), 'hex')
           FROM generate_series(1, 20) i
           UNION ALL SELECT 'big', '', 'm', '9999', 'bytes', 'small'""",
    )
    await execute(
        fresh_db,
        """INSERT INTO checkpoint_writes (thread_id, checkpoint_ns, checkpoint_id,
                                          task_id, idx, channel, type, blob)
           SELECT 'big', '', lpad(i::text, 4, '0'), 'task', 0, 'm', 'bytes',
                  decode(repeat(md5(i::text), 65536), 'hex')
           FROM generate_series(1, 20) i""",
    )
    module = importlib.import_module("open_postgres_checkpointer.calibrate")
    received = 0

    def counting(cursor: Any) -> Any:
        make = dict_row(cursor)

        def row(values: Any) -> Any:
            nonlocal received
            received += sum(len(v) for v in values if isinstance(v, bytes))
            return make(values)

        return row

    monkeypatch.setattr(module, "dict_row", counting)

    whole = await calibrate(fresh_db, thread_ids=["big"], max_bytes=64 * _MIB)

    assert (whole.corpus.blobs_sampled, whole.corpus.writes_sampled) == (21, 20)
    assert whole.corpus.raw_blob_bytes == 20 * _MIB + len("small")
    assert whole.corpus.raw_write_bytes == 20 * _MIB
    received = 0

    capped = await calibrate(fresh_db, thread_ids=["big"], max_bytes=4 * _MIB)

    assert capped.corpus.truncated_by_bytes is True
    # the writes read takes its half, 2 MiB; the blobs read the other
    assert received <= 4 * _MIB


async def test_calibrate_max_bytes_cuts_pending_writes(db: str) -> None:
    """``max_bytes`` also bounds a thread whose bytes are mostly pending writes."""
    tid = "opc-writes"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        largest_write = 0
        for step in range(10):
            writes = [
                (f"c{i}", f"step-{step}-{i} " + "pending write text. " * 200)
                for i in range(4)
            ]
            largest_write = max(
                largest_write, *(len(saver.serde.dumps_typed(v)[1]) for _, v in writes)
            )
            await saver.aput_writes(
                {
                    "configurable": {
                        "thread_id": tid,
                        "checkpoint_ns": "",
                        "checkpoint_id": f"1ef00000-0000-6000-8000-{step:012d}",
                    }
                },
                writes,
                "task",
            )
    whole = await calibrate(db, thread_ids=[tid])
    budget = whole.corpus.raw_write_bytes // 4

    capped = await calibrate(db, thread_ids=[tid], max_bytes=budget)

    assert capped.corpus.truncated_by_bytes is True
    assert capped.corpus.writes_truncated_by_bytes is True
    assert capped.corpus.raw_write_bytes < budget + largest_write


async def test_calibrate_writes_past_an_exactly_spent_budget_are_truncated(
    db: str,
) -> None:
    """Blobs that use the whole budget without a cut still leave the writes cut."""
    tid = "opc-exact"
    cfg: RunnableConfig = {"configurable": {"thread_id": tid}}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _long_reply_graph().compile(checkpointer=saver)
        for turn in range(3):
            await app.ainvoke(
                {"messages": [{"role": "user", "content": f"turn-{turn} hello"}]}, cfg
            )
        latest = await saver.aget_tuple(cfg)
        assert latest is not None
        await saver.aput_writes(
            latest.config,
            [(f"c{i}", "pending write text. " * 50) for i in range(3)],
            "t",
        )
    whole = await calibrate(db, thread_ids=[tid])

    capped = await calibrate(
        db, thread_ids=[tid], max_bytes=whole.corpus.raw_blob_bytes
    )

    assert capped.corpus.truncated_by_bytes is True


async def test_calibrate_capped_sample_still_counts_pending_writes(db: str) -> None:
    """A thread whose blobs alone exceed ``max_bytes`` still has writes in the sample."""
    tid = "opc-blob-heavy"
    cfg: RunnableConfig = {"configurable": {"thread_id": tid}}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _long_reply_graph().compile(checkpointer=saver)
        for turn in range(20):
            await app.ainvoke(
                {"messages": [{"role": "user", "content": f"turn-{turn} hello"}]}, cfg
            )
        latest = await saver.aget_tuple(cfg)
        assert latest is not None
        await saver.aput_writes(
            latest.config,
            [(f"c{i}", "pending write text. " * 50) for i in range(3)],
            "t",
        )
    whole = await calibrate(db, thread_ids=[tid])

    capped = await calibrate(
        db, thread_ids=[tid], max_bytes=whole.corpus.raw_blob_bytes // 2
    )

    assert capped.corpus.writes_sampled > 0
    assert capped.corpus.blobs_truncated_by_bytes is True


async def test_calibrate_reads_a_write_heavy_thread_that_fits_the_cap_whole(
    db: str,
) -> None:
    """Writes past half the cap are read whole when the blobs leave room for them."""
    tid = "opc-write-heavy"
    cfg: RunnableConfig = {"configurable": {"thread_id": tid}}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _long_reply_graph().compile(checkpointer=saver)
        await app.ainvoke({"messages": [{"role": "user", "content": "hello"}]}, cfg)
        latest = await saver.aget_tuple(cfg)
        assert latest is not None
        await saver.aput_writes(
            latest.config,
            [
                (f"c{i}", f"write-{i} " + "pending write text. " * 500)
                for i in range(10)
            ],
            "t",
        )
    whole = await calibrate(db, thread_ids=[tid])
    max_bytes = whole.upstream_bytes + 1024
    assert whole.corpus.raw_write_bytes > max_bytes // 2

    capped = await calibrate(db, thread_ids=[tid], max_bytes=max_bytes)

    assert capped.corpus.writes_sampled == whole.corpus.writes_sampled
    assert capped.corpus.writes_truncated_by_bytes is False
    assert capped.corpus.truncated_by_bytes is False


async def test_calibrate_max_bytes_spreads_across_multiple_large_threads(
    db: str,
) -> None:
    """``max_bytes`` spreads across sampled threads so one long thread does not starve the
    rest of the sample."""
    tids = [f"opc-spread-{i}" for i in range(4)]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _long_reply_graph().compile(checkpointer=saver)
        for tid in tids:
            cfg: RunnableConfig = {"configurable": {"thread_id": tid}}
            for turn in range(12):
                await app.ainvoke(
                    {"messages": [{"role": "user", "content": f"{tid}-turn-{turn}"}]},
                    cfg,
                )
    one_thread = await calibrate(db, thread_ids=[tids[0]])
    # Budget equals one thread's full size: without spreading, thread 0 consumes all of it
    # and skips the other 3 threads.
    capped = await calibrate(db, thread_ids=tids, max_bytes=one_thread.upstream_bytes)

    assert capped.corpus.threads_sampled == len(tids)
    assert capped.corpus.threads_skipped_by_bytes == 0
    assert capped.corpus.truncated_by_bytes is True
    assert capped.corpus.blobs_truncated_by_bytes is True


async def test_calibrate_max_bytes_carries_unused_budget_to_later_threads(
    db: str,
) -> None:
    """Small threads read whole leave their unused share of ``max_bytes`` for larger later
    threads, so a multi-thread corpus fitting under ``max_bytes`` is read whole."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await _chain(saver, "s0", range(2))
        await _chain(saver, "s1", range(2))
        await _chain(saver, "s2", range(2))
        await _chain(saver, "s3", range(10))
    tids = ["s0", "s1", "s2", "s3"]
    whole = await calibrate(db, thread_ids=tids)
    # Large thread s3 alone exceeds max_bytes / 4, so it fits uncut only because s0..s2
    # leave their unused budget for it.
    s3_only = await calibrate(db, thread_ids=["s3"])
    max_bytes = whole.upstream_bytes + 1024
    assert s3_only.upstream_bytes > max_bytes // len(tids)

    report = await calibrate(db, thread_ids=tids, max_bytes=max_bytes)

    assert report.corpus.threads_sampled == len(tids)
    assert report.corpus.truncated_by_bytes is False
    assert report.corpus.blobs_truncated_by_bytes is False
    assert report.corpus.writes_truncated_by_bytes is False
    assert report.corpus.threads_skipped_by_bytes == 0
    assert report.upstream_bytes == whole.upstream_bytes


async def test_calibrate_max_bytes_reads_large_thread_first_corpus_whole(
    db: str,
) -> None:
    """A corpus fitting under ``max_bytes`` is read whole even when its largest thread is
    visited first and exceeds the initial ``max_bytes / N`` per-thread share."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await _chain(saver, "b0", range(12))
        await _chain(saver, "s1", range(2))
        await _chain(saver, "s2", range(2))
        await _chain(saver, "s3", range(2))
    tids = ["b0", "s1", "s2", "s3"]
    whole = await calibrate(db, thread_ids=tids)
    big_only = await calibrate(db, thread_ids=["b0"])
    max_bytes = whole.upstream_bytes + 1024
    assert big_only.upstream_bytes > max_bytes // len(tids)

    report = await calibrate(db, thread_ids=tids, max_bytes=max_bytes)

    assert report.corpus.threads_sampled == len(tids)
    assert report.corpus.truncated_by_bytes is False
    assert report.corpus.blobs_truncated_by_bytes is False
    assert report.corpus.writes_truncated_by_bytes is False
    assert report.corpus.threads_skipped_by_bytes == 0
    assert report.upstream_bytes == whole.upstream_bytes


async def test_calibrate_max_bytes_balances_large_threads_around_small_threads(
    db: str,
) -> None:
    """Pass 1 counts deferred cut threads in the denominator so a later large thread
    cannot grab the budget reserved for earlier deferred threads and overshoot ``max_bytes``."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await _chain(saver, "b0", range(25))
        for tid in ("s1", "s2"):
            await saver.aput(
                config(tid, None),
                new_checkpoint("000", {"m": [f"tiny-{tid}"]}, {"m": "0001"}),
                META,
                {"m": "0001"},
            )
        await _chain(saver, "b3", range(25))
    tids = ["b0", "s1", "s2", "b3"]
    big_only = await calibrate(db, thread_ids=["b0"])
    # Cap equals one large thread (~25% each initially, ~50% each across b0 and b3 after
    # s1 and s2 finish): without counting deferred threads, b3 takes ~75% in pass 1 and
    # pass 2 re-fetches b0 at ~50%, overshooting max_bytes by ~25%.
    max_bytes = big_only.upstream_bytes

    report = await calibrate(db, thread_ids=tids, max_bytes=max_bytes)

    assert report.corpus.threads_sampled == len(tids)
    assert report.corpus.threads_skipped_by_bytes == 0
    assert report.corpus.truncated_by_bytes is True
    # At most one row of cursor overshoot per cut thread (b0 and b3).
    assert report.upstream_bytes <= max_bytes + 2 * report.corpus.max_blob_bytes


async def test_calibrate_max_bytes_waterfills_multiple_large_threads_fitting_under_cap(
    db: str,
) -> None:
    """When multiple threads exceed ``max_bytes / N`` and the largest sorts first, pass 2
    water-fills across rounds so every thread is read whole when the corpus fits."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await _chain(saver, "b1", range(16))
        await _chain(saver, "b2", range(9))
        for tid in ("s1", "s2"):
            await saver.aput(
                config(tid, None),
                new_checkpoint("000", {"m": [f"tiny-{tid}"]}, {"m": "0001"}),
                META,
                {"m": "0001"},
            )
    tids = ["b1", "b2", "s1", "s2"]
    whole = await calibrate(db, thread_ids=tids)
    b1_only = await calibrate(db, thread_ids=["b1"])
    b2_only = await calibrate(db, thread_ids=["b2"])
    small_only = await calibrate(db, thread_ids=["s1", "s2"])
    max_bytes = whole.upstream_bytes + 1024
    # Both b1 and b2 exceed max_bytes // 4 (cut in pass 1), and b1 still exceeds
    # (max_bytes - small) // 2 (stays cut in pass 2 round 1 until b2 frees its surplus).
    assert b2_only.upstream_bytes > max_bytes // len(tids)
    assert b1_only.upstream_bytes > (max_bytes - small_only.upstream_bytes) // 2

    report = await calibrate(db, thread_ids=tids, max_bytes=max_bytes)

    assert report.corpus.threads_sampled == len(tids)
    assert report.corpus.truncated_by_bytes is False
    assert report.corpus.blobs_truncated_by_bytes is False
    assert report.corpus.writes_truncated_by_bytes is False
    assert report.corpus.threads_skipped_by_bytes == 0
    assert report.upstream_bytes == whole.upstream_bytes


async def test_calibrate_cut_aligns_writes_and_blobs_to_common_checkpoint_prefix(
    db: str,
) -> None:
    """When ``max_bytes`` cuts a thread, blobs and pending writes are trimmed to the same
    checkpoint prefix in both blob-heavy and write-heavy threads."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        # Blob-heavy thread: 20 checkpoints, each with a large blob (~6 KB+) and one small write.
        await _chain(saver, "bh", range(20))
        for i in range(20):
            await saver.aput_writes(
                config("bh", f"{i:03}"), [("w", f"small-write-{i:03}")], "task"
            )
        # Write-heavy thread: 20 checkpoints, each with a small blob (list so LangGraph
        # stores it in checkpoint_blobs instead of inline) and one large write (~6 KB).
        for i in range(20):
            ver = f"{i + 1:04}"
            await saver.aput(
                config("wh", f"{i - 1:03}" if i else None),
                new_checkpoint(f"{i:03}", {"m": [f"small-blob-{i:03}"]}, {"m": ver}),
                META,
                {"m": ver},
            )
            await saver.aput_writes(
                config("wh", f"{i:03}"), [("w", messages(20))], "task"
            )

    bh_whole = await calibrate(db, thread_ids=["bh"])
    assert bh_whole.corpus.blobs_sampled == 20
    assert bh_whole.corpus.writes_sampled == 20
    bh_capped = await calibrate(
        db, thread_ids=["bh"], max_bytes=bh_whole.corpus.raw_blob_bytes // 3
    )
    assert bh_capped.corpus.blobs_truncated_by_bytes is True
    assert bh_capped.corpus.writes_truncated_by_bytes is True
    assert 0 < bh_capped.corpus.blobs_sampled < 20
    assert bh_capped.corpus.writes_sampled == bh_capped.corpus.blobs_sampled

    wh_whole = await calibrate(db, thread_ids=["wh"])
    assert wh_whole.corpus.blobs_sampled == 20
    assert wh_whole.corpus.writes_sampled == 20
    wh_capped = await calibrate(
        db, thread_ids=["wh"], max_bytes=wh_whole.corpus.raw_write_bytes // 3
    )
    assert wh_capped.corpus.writes_truncated_by_bytes is True
    assert wh_capped.corpus.blobs_truncated_by_bytes is True
    assert 0 < wh_capped.corpus.writes_sampled < 20
    assert wh_capped.corpus.blobs_sampled == wh_capped.corpus.writes_sampled


async def _chain(saver: BaseCheckpointSaver[Any], thread: str, steps: range) -> None:
    """Checkpoints ``steps`` of ``thread``, each a step on from the last, holding a list
    ``m`` one ~300 B message longer (~6 KB on, past the patch floor): the same values
    whichever saver stores them."""
    for i in steps:
        version = f"{i + 1:04}"
        await saver.aput(
            config(thread, f"{i - 1:03}" if i else None),
            new_checkpoint(f"{i:03}", {"m": messages(20 + i)}, {"m": version}),
            META,
            {"m": version},
        )


async def _pending(saver: BaseCheckpointSaver[Any], thread: str) -> None:
    """A ~9 KB pending write on :func:`_chain`'s eighth checkpoint."""
    await saver.aput_writes(config(thread, "007"), [("m", messages(30))], "task")


async def _row_forms(uri: str, thread: str) -> tuple[int, int, int]:
    """``thread``'s patches, rows this saver compressed (patches included), and plain rows,
    across its stored values and pending writes."""
    ((patches, ours, plain),) = await fetch(
        uri,
        """SELECT (SELECT count(*) FROM opc_blob_patch WHERE thread_id = %(t)s),
                  count(*) FILTER (WHERE type LIKE 'opc:%%'),
                  count(*) FILTER (WHERE type NOT LIKE 'opc:%%')
           FROM (SELECT type FROM checkpoint_blobs WHERE thread_id = %(t)s
                 UNION ALL
                 SELECT type FROM checkpoint_writes WHERE thread_id = %(t)s) r""",
        {"t": thread},
    )
    return patches, ours, plain


# Single-letter thread ids throughout: the side-row estimate counts the thread id's bytes,
# so threads compared report by report need ids of one length.


async def test_calibrate_reads_a_full_copies_thread_as_the_same_values_stored_as_patches(
    db: str, ours_full: AsyncOpenPostgresCheckpointer
) -> None:
    """Calibration decodes every row back to its value, so a thread a full_copies_only
    saver wrote, all plain rows, reports exactly as the same values stored as patches: the
    same numbers and the same recommendation."""
    await _chain(ours_full, "f", range(8))
    await _pending(ours_full, "f")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as patched:
        await _chain(patched, "p", range(8))
        await _pending(patched, "p")
    full_forms, patched_forms = await _row_forms(db, "f"), await _row_forms(db, "p")

    full_report = await calibrate(db, thread_ids=["f"])
    patched_report = await calibrate(db, thread_ids=["p"])

    assert full_forms == (0, 0, 9)  # 8 stored values and the write, all plain
    assert patched_forms[0] > 0
    assert full_report.to_dict() == patched_report.to_dict()
    corpus = full_report.corpus
    assert corpus.checkpoints_sampled == corpus.blobs_sampled == 8
    assert corpus.writes_sampled == 1
    assert full_report.recommended_estimate.patched_blobs > 0
    assert full_report.recommended_estimate.total_bytes < full_report.upstream_bytes


async def test_calibrate_reads_a_thread_upstream_and_our_patches_wrote_as_one_only_patches_wrote(
    db: str,
) -> None:
    """Upstream wrote a thread's first half and its pending write, our saver, patching,
    its second half: it reports as the same values all stored by our saver, and the
    database as both threads."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await _chain(upstream, "m", range(4))
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as ours:
        await _chain(ours, "m", range(4, 8))
        await _chain(ours, "p", range(8))
        await _pending(ours, "p")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await _pending(upstream, "m")
    patches, _, plain = await _row_forms(db, "m")

    mixed = await calibrate(db, thread_ids=["m"])
    patched = await calibrate(db, thread_ids=["p"])
    whole = await calibrate(db)

    assert (patches > 0, plain >= 5) == (True, True)  # upstream's 4 values and write
    assert mixed.to_dict() == patched.to_dict()
    assert whole.corpus.threads_sampled == 2
    assert whole.corpus.blobs_sampled == 2 * patched.corpus.blobs_sampled
    assert whole.upstream_bytes == 2 * patched.upstream_bytes


async def test_calibrate_cut_drops_a_patch_whose_base_sorts_after_it(db: str) -> None:
    """Unpadded versions can sort a patch before its base; a cut between them must not
    raise ``PatchError``."""
    cfg = _patch.DEFAULT_PATCH_CONFIG
    base_raw = b"".join(f"item-{i:04d}-payload;".encode() for i in range(400))
    raw = base_raw + b"appended-tail;" * 20
    base_enc = _patch.encode("msgpack", base_raw, None, "9", config=cfg)
    base = _patch.Base.from_raw("9", base_raw, len(base_enc.blob))
    patch_version = "00000000000000000000000000000010.0.1"  # sorts before "9"
    patch_enc = _patch.encode("msgpack", raw, base, patch_version, config=cfg)
    assert patch_enc.base_version == "9"
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for version, enc in (("9", base_enc), (patch_version, patch_enc)):
            await conn.execute(
                """INSERT INTO checkpoint_blobs
                   (thread_id, checkpoint_ns, channel, version, type, blob)
                   VALUES ('r2', '', 'm', %s, %s, %s)""",
                (version, enc.typ, enc.blob),
            )
        await conn.execute(
            """INSERT INTO opc_blob_patch
               (thread_id, checkpoint_ns, channel, version, base_version)
               VALUES ('r2', '', 'm', %s, '9')""",
            (patch_version,),
        )

    report = await calibrate(db, thread_ids=["r2"], max_bytes=len(raw))

    assert report.corpus.truncated_by_bytes is True


async def test_custom_patch_config_controls_stored_row_forms_and_reads_cross_config(
    db: str,
) -> None:
    """A saver configured with custom PatchConfig obeys its thresholds on write, and a
    default-configured saver reads every row back identically."""
    # High min_patch_bytes disables patching for ~4 KB values while still compressing them.
    high_floor = PatchConfig(
        min_compress_bytes=128, min_patch_bytes=1_000_000, patch_fraction=0.25
    )
    app_builder = _long_reply_graph()
    tid_no_patch = f"no-patch-{uuid.uuid4().hex[:8]}"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, patch_config=high_floor
    ) as saver:
        app = app_builder.compile(checkpointer=saver)
        cfg = {"configurable": {"thread_id": tid_no_patch}}
        for turn in range(4):
            await app.ainvoke(
                {"messages": [{"role": "user", "content": f"turn-{turn}"}]},
                cfg,
            )

    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT count(*) FROM opc_blob_patch WHERE thread_id = %s", (tid_no_patch,)
        )
        row = await cur.fetchone()
        assert row == (0,)
        cur = await conn.execute(
            """SELECT count(*) FROM checkpoint_blobs
               WHERE thread_id = %s AND type LIKE 'opc:zstd:%%'""",
            (tid_no_patch,),
        )
        row = await cur.fetchone()
        assert row is not None
        assert row[0] > 0

    # A default-configured saver reads rows written under custom PatchConfig identically.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as reader:
        snap = await app_builder.compile(checkpointer=reader).aget_state(
            {"configurable": {"thread_id": tid_no_patch}}
        )
        assert len(snap.values["messages"]) == 8

    # High min_compress_bytes leaves values plain even when patches are enabled.
    plain_threshold = PatchConfig(
        min_compress_bytes=1_000_000, min_patch_bytes=1_000_000
    )
    tid_plain = f"plain-thr-{uuid.uuid4().hex[:8]}"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, patch_config=plain_threshold
    ) as saver:
        app = app_builder.compile(checkpointer=saver)
        await app.ainvoke(
            {"messages": [{"role": "user", "content": "small turn"}]},
            {"configurable": {"thread_id": tid_plain}},
        )

    assert await fetch(
        db,
        """SELECT count(*) FROM checkpoint_blobs
           WHERE thread_id = %s AND type LIKE 'opc:%%'""",
        (tid_plain,),
    ) == [(0,)]


async def test_calibrate_refuses_unmigrated_db(fresh_db: str) -> None:
    with pytest.raises(MigrationError, match="checkpoint_migrations"):
        await calibrate(fresh_db)


async def _upstream_migrated_to(uri: str, version: int) -> None:
    """Upstream's ledger, then its migrations 1..``version`` applied and 0..``version``
    recorded, as its setup() would; -1 leaves the ledger empty."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(_migrations.MIGRATIONS[0])
        for v in range(1, version + 1):
            await conn.execute(_migrations.MIGRATIONS[v])
        for v in range(version + 1):
            await conn.execute(
                "INSERT INTO checkpoint_migrations (v) VALUES (%s)", (v,)
            )


@pytest.mark.parametrize(
    ("version", "label"), [(-1, "no versions"), (1, "version 1"), (2, "version 2")]
)
async def test_calibrate_refuses_a_database_whose_upstream_head_lacks_the_checkpoint_tables(
    fresh_db: str, version: int, label: str
) -> None:
    await _upstream_migrated_to(fresh_db, version)

    with pytest.raises(
        MigrationError, match=f"records {label}, which is missing the checkpoint tables"
    ):
        await calibrate(fresh_db)


async def test_calibrate_reads_a_database_upstream_migrated_only_to_the_checkpoint_tables(
    fresh_db: str,
) -> None:
    """Version 3 is the first with all three checkpoint tables: enough to calibrate."""
    await _upstream_migrated_to(fresh_db, 3)

    report = await calibrate(fresh_db)

    assert report.corpus.source_format == "upstream"
    assert report.corpus.threads_sampled == 0


@pytest.mark.parametrize(
    ("ledger", "match"),
    [
        ("checkpoint_migrations", "newer langgraph-checkpoint-postgres"),
        ("opc_migrations", "newer open-postgres-checkpointer"),
    ],
)
async def test_calibrate_refuses_a_ledger_newer_than_this_saver(
    db: str, ledger: str, match: str
) -> None:
    """A newer saver's tables may differ from the ones calibration reads."""
    await execute(
        db,
        sql.SQL("INSERT INTO {0} (v) SELECT max(v) + 1 FROM {0}").format(
            sql.Identifier(ledger)
        ),
    )

    with pytest.raises(MigrationError, match=match):
        await calibrate(db)


async def test_calibrate_reads_a_database_whose_own_ledger_has_no_side_table_yet_as_upstream(
    fresh_db: str,
) -> None:
    """Our ledger at version 0 has no opc_blob_patch (version 1 creates it), so the
    database is read with upstream's statements."""
    await _upstream_migrated_to(fresh_db, _migrations.HEAD)
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        await conn.execute(_migrations.OPC_MIGRATIONS[0])
        await conn.execute("INSERT INTO opc_migrations (v) VALUES (0)")

    report = await calibrate(fresh_db)

    assert report.corpus.source_format == "upstream"


async def test_calibrate_empty_db(db: str) -> None:
    report = await calibrate(db)
    assert report.corpus.source_format == "opc"
    assert report.corpus.threads_sampled == 0
    assert report.recommended_config == _patch.DEFAULT_PATCH_CONFIG
    assert await calibrate(db, max_threads=sys.maxsize) == report


def test_calibrate_cli_end_to_end_against_postgres(
    upstream_written_db: UpstreamWrittenDb, capsys: pytest.CaptureFixture[str]
) -> None:
    main([upstream_written_db.uri, "--json", "--max-threads", "5"])
    data = json.loads(capsys.readouterr().out)
    assert data["corpus"]["source_format"] == "upstream"
    assert data["corpus"]["threads_sampled"] > 0
    assert "min_compress_bytes" in data["recommended_config"]
    assert "min_patch_bytes" in data["recommended_config"]
    assert "patch_fraction" in data["recommended_config"]
    assert data["recommended_base_cache_bytes"] > 0


async def test_calibrate_custom_thread_query_filtering_and_read_only_guard(
    db: str,
) -> None:
    """``thread_query`` lets developers sample by metadata/agent, date range, or joins,
    deduplicates and bounds results, rejects multi-column queries, and blocks writes."""
    app_builder = _long_reply_graph()
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = app_builder.compile(checkpointer=saver)
        for tid, agent in (
            ("agent-a-1", "researcher"),
            ("agent-a-2", "researcher"),
            ("agent-b-1", "support"),
        ):
            cfg = {
                "configurable": {"thread_id": tid},
                "metadata": {"agent": agent},
            }
            for turn in range(3):
                await app.ainvoke(
                    {"messages": [{"role": "user", "content": f"{agent}-{turn}"}]},
                    cfg,
                )

    # Filter to a single agent, without DISTINCT and with a trailing semicolon:
    # duplicates are collapsed and trailing ';' is stripped cleanly.
    filtered = await calibrate(
        db,
        thread_query=(
            "SELECT thread_id FROM checkpoints WHERE metadata->>'agent' = 'researcher';"
        ),
    )
    assert filtered.corpus.threads_sampled == 2
    assert filtered.corpus.has_more_threads is False

    # Bound the custom query with max_threads=1 -> caps at 1 and flags has_more_threads.
    capped = await calibrate(
        db,
        max_threads=1,
        thread_query="SELECT thread_id FROM checkpoints WHERE metadata->>'agent' = 'researcher'",
    )
    assert capped.corpus.threads_sampled == 1
    assert capped.corpus.has_more_threads is True

    # Query returning 0 rows yields a clean empty report.
    empty = await calibrate(
        db,
        thread_query="SELECT thread_id FROM checkpoints WHERE metadata->>'agent' = 'none'",
    )
    assert empty.corpus.threads_sampled == 0
    assert empty.recommended_config == _patch.DEFAULT_PATCH_CONFIG

    # Query returning more than 1 column is rejected loudly.
    with pytest.raises(ValueError, match="exactly 1 column"):
        await calibrate(
            db,
            thread_query="SELECT thread_id, checkpoint_id FROM checkpoints LIMIT 1",
        )

    # Direct DML and writable CTEs are refused by DECLARE CURSOR, and mutating SQL
    # functions (e.g. nextval) are refused by SET TRANSACTION READ ONLY.
    with pytest.raises(psycopg.errors.SyntaxError):
        await calibrate(
            db,
            thread_query="DELETE FROM checkpoints RETURNING thread_id",
        )
    with pytest.raises(psycopg.errors.FeatureNotSupported):
        await calibrate(
            db,
            thread_query="""WITH d AS (DELETE FROM checkpoints RETURNING thread_id)
SELECT thread_id FROM d""",
        )
    with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        await calibrate(
            db,
            thread_query="SELECT nextval('opc_head_seq')::text",
        )
    # Confirm nothing was deleted.
    assert await fetch(db, "SELECT count(DISTINCT thread_id) FROM checkpoints") == [
        (3,)
    ]


async def test_calibrate_thread_query_skips_nulls_and_caps_on_distinct_ids(
    db: str,
) -> None:
    """Every checkpoint row's thread id (each thread's many times) and NULLs: the NULLs
    are no thread, and three distinct ids under max_threads=3 fill the cap exactly
    without saying more are waiting."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _long_reply_graph().compile(checkpointer=saver)
        for thread in ("a", "b", "c"):
            for turn in range(2):
                cfg: RunnableConfig = {"configurable": {"thread_id": thread}}
                await app.ainvoke(
                    {"messages": [{"role": "user", "content": f"{thread}-{turn}"}]}, cfg
                )

    report = await calibrate(
        db,
        max_threads=3,
        thread_query="""SELECT NULL::text UNION ALL SELECT thread_id FROM checkpoints
                        UNION ALL SELECT NULL::text""",
    )

    assert report.corpus.threads_sampled == 3
    assert report.corpus.has_more_threads is False
