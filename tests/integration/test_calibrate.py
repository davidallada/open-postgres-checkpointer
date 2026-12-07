# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Integration tests for ``PatchConfig`` on real savers and ``calibrate`` against PostgreSQL."""

from __future__ import annotations

import json
import uuid
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import psycopg
import pytest
from langchain_core.messages import AIMessage, AnyMessage
from langgraph.graph import END, START, StateGraph, add_messages
from psycopg import AsyncConnection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    MigrationError,
    OpenPostgresCheckpointer,
    PatchConfig,
    _patch,
)
from open_postgres_checkpointer.calibrate import calibrate, main

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


class _Chat(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


async def _long_reply(state: dict[str, Any]) -> dict[str, list[AIMessage]]:
    turn = len(state["messages"])
    body = f"reply-{turn}: " + ("detailed assistant response text. " * 25)
    return {"messages": [AIMessage(content=body)]}


def _chat_graph() -> Any:
    g: Any = StateGraph(_Chat)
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
    async with await AsyncConnection.connect(
        upstream_written_db.uri, autocommit=True
    ) as conn:
        cur = await conn.execute("SELECT to_regclass('opc_migrations')")
        row = await cur.fetchone()
        assert row == (None,)


async def test_calibrate_on_opc_database_and_apply_recommended_config(
    db: str,
) -> None:
    """Calibrate an already-adopted OPC database, then construct both async and sync savers
    using the recommended PatchConfig and base_cache_bytes."""
    app_builder = _chat_graph()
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

    capped_bytes = await calibrate(db, max_bytes=1)
    assert capped_bytes.corpus.threads_sampled == 1
    assert capped_bytes.corpus.truncated_by_bytes is True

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
        app = _chat_graph().compile(checkpointer=saver)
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
    assert capped.corpus.raw_write_bytes < budget + largest_write


async def test_calibrate_writes_past_an_exactly_spent_budget_are_truncated(
    db: str,
) -> None:
    """Blobs that use the whole budget without a cut still leave the writes cut."""
    tid = "opc-exact"
    cfg: RunnableConfig = {"configurable": {"thread_id": tid}}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = _chat_graph().compile(checkpointer=saver)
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
    app_builder = _chat_graph()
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

    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            """SELECT count(*) FROM checkpoint_blobs
               WHERE thread_id = %s AND type LIKE 'opc:%%'""",
            (tid_plain,),
        )
        row = await cur.fetchone()
        assert row == (0,)


async def test_calibrate_refuses_unmigrated_db(fresh_db: str) -> None:
    with pytest.raises(MigrationError, match="checkpoint_migrations"):
        await calibrate(fresh_db)


async def test_calibrate_empty_db(db: str) -> None:
    report = await calibrate(db)
    assert report.corpus.source_format == "opc"
    assert report.corpus.threads_sampled == 0
    assert report.recommended_config == _patch.DEFAULT_PATCH_CONFIG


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
    app_builder = _chat_graph()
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
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute("SELECT count(DISTINCT thread_id) FROM checkpoints")
        assert await cur.fetchone() == (3,)
