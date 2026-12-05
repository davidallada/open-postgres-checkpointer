"""The saver at HEAD reads the rows an earlier version of it wrote (tests/corpus/ours/).

``test_upstream_corpus.py`` guards adopting upstream's rows; this guards our own on-disk
format from 1.0.0rc1 on: patches and their ``opc_blob_patch`` rows, saver-compressed full
copies and pending writes, ``opc_thread_head`` rows, a ``DeltaChannel`` thread and a
subgraph namespace. Each file's database is built at the migration versions the file
records, its rows are inserted as they were, and HEAD's ``setup()`` then migrates it, as
an upgrade does. Every read must equal the one recorded from the saver that wrote the rows
(``tests/corpus/ours/generate.py``). A failure means HEAD no longer reads what a released
version stored: fix the reader, never regenerate the corpus to match it.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from psycopg import AsyncConnection

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _migrations

from .conftest import insert_corpus_rows
from .test_upstream_corpus import _decode_blob, _read_rows

pytestmark = pytest.mark.integration

_OURS = Path(__file__).resolve().parents[1] / "corpus" / "ours"
_FILES = sorted(_OURS.glob("*.jsonl"))
_SERDE = JsonPlusSerializer()
# Spelled out, not imported: a change to the stored format must fail these tests.
_PATCH = "opc:zstd-patch:"
_FULL = "opc:zstd:"


def _recorded(rows: list[dict[str, Any]], kind: str) -> list[Any]:
    """The values of the ``kind`` lines (``read`` or ``delta_history``), in order."""
    lines = sorted((r for r in rows if r["kind"] == kind), key=lambda r: r["n"])
    return [_SERDE.loads_typed((r["type"], _decode_blob(r))) for r in lines]


def _as_recorded(value: Any) -> Any:
    """``value`` through the serializer, as the recorded values went (tuples to lists)."""
    return _SERDE.loads_typed(_SERDE.dumps_typed(value))


def _rows(name: str, kind: str) -> list[dict[str, Any]]:
    return [r for r in _read_rows(_OURS / name) if r["kind"] == kind]


@dataclass(frozen=True)
class OursWrittenDb:
    """A database holding one corpus file's rows, migrated to HEAD; its thread and rows."""

    uri: str
    thread_id: str
    rows: list[dict[str, Any]]


@pytest.fixture(params=_FILES, ids=[p.stem for p in _FILES])
async def ours_written_db(
    request: pytest.FixtureRequest, fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> OursWrittenDb:
    path = cast("Path", request.param)
    rows = _read_rows(path)
    head = max(r["v"] for r in rows if r["kind"] == "migration")
    opc_head = max(r["v"] for r in rows if r["kind"] == "opc_migration")
    # the schema as the writing version left it: its migrations, none newer
    with monkeypatch.context() as m:
        m.setattr(_migrations, "MIGRATIONS", _migrations.MIGRATIONS[: head + 1])
        m.setattr(
            _migrations, "OPC_MIGRATIONS", _migrations.OPC_MIGRATIONS[: opc_head + 1]
        )
        async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
            await _migrations.migrate(conn)
            await insert_corpus_rows(conn, path)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()  # HEAD's migrations past the recorded ones
    (thread_id,) = {r["thread_id"] for r in rows if r["kind"] == "head"}
    return OursWrittenDb(fresh_db, thread_id, rows)


async def test_every_checkpoint_reads_as_recorded(
    ours_written_db: OursWrittenDb,
) -> None:
    db = ours_written_db
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db.uri) as saver:
        reads = [
            _as_recorded(list(t))
            async for t in saver.alist({"configurable": {"thread_id": db.thread_id}})
        ]

    assert reads == _recorded(db.rows, "read")


async def test_every_checkpoints_delta_history_reads_as_recorded(
    ours_written_db: OursWrittenDb,
) -> None:
    db = ours_written_db
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db.uri) as saver:
        histories = [
            _as_recorded(
                await saver.aget_delta_channel_history(
                    config=t.config, channels=["messages"]
                )
            )
            async for t in saver.alist({"configurable": {"thread_id": db.thread_id}})
        ]

    assert histories == _recorded(db.rows, "delta_history")


# ─────────────────────────────── shape guards ───────────────────────────────


def test_every_stored_value_is_named_by_a_checkpoint_so_the_reads_cover_it() -> None:
    for path in _FILES:
        rows = _read_rows(path)
        named = {
            (r["thread_id"], r["checkpoint_ns"], channel, version)
            for r in rows
            if r["kind"] == "checkpoint"
            for channel, version in r["checkpoint"]["channel_versions"].items()
        }
        stored = {
            (r["thread_id"], r["checkpoint_ns"], r["channel"], r["version"])
            for r in rows
            if r["kind"] == "blob"
        }
        assert stored <= named, path.name


def test_chat_holds_patches_full_copies_and_compressed_writes() -> None:
    blob_types = {r["type"] for r in _rows("chat.jsonl", "blob")}
    write_types = {r["type"] for r in _rows("chat.jsonl", "write")}
    patches = _rows("chat.jsonl", "patch")

    assert {_PATCH + "msgpack", _FULL + "msgpack"} <= blob_types
    assert _FULL + "msgpack" in write_types
    assert len(patches) == sum(
        r["type"].startswith(_PATCH) for r in _rows("chat.jsonl", "blob")
    )


def test_delta_thread_keeps_messages_in_writes_only() -> None:
    writes = [r for r in _rows("delta.jsonl", "write") if r["channel"] == "messages"]
    blobs = [r for r in _rows("delta.jsonl", "blob") if r["channel"] == "messages"]

    assert any(r["type"].startswith(_FULL) for r in writes)
    assert blobs == []


def test_subgraph_patches_inside_its_own_namespace() -> None:
    patches = _rows("subgraph.jsonl", "patch")

    assert any(r["checkpoint_ns"].startswith("child:") for r in patches)


def test_every_file_has_one_head_row_for_its_thread() -> None:
    for path in _FILES:
        rows = _read_rows(path)
        heads = [r for r in rows if r["kind"] == "head"]
        threads = {r["thread_id"] for r in rows if r["kind"] == "checkpoint"}

        assert [h["thread_id"] for h in heads] == sorted(threads), path.name
