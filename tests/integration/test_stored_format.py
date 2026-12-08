"""The rows the saver stores: HEAD's saver with no ``patch_config`` writes exactly the rows
the saver wrote before ``PatchConfig`` existed (AGENTS.md: "Defaults stay byte-identical"),
and reads the rows an earlier version of it wrote (tests/corpus/ours/).

tests/corpus/defaults/rows.jsonl came from origin/main's saver; its generator's docstring
says how. Fix the saver, never regenerate the rows to make the default-rows test pass.

``tests/test_corpus_files.py`` guards adopting upstream's rows and the shape of the
tests/corpus/ours/ files; the corpus tests here guard reading our own on-disk format from
1.0.0rc1 on: patches and their ``opc_blob_patch`` rows, saver-compressed full copies and
pending writes, ``opc_thread_head`` rows, a ``DeltaChannel`` thread and a subgraph
namespace. Each file's database is built at the migration versions the file records, its
rows are inserted as they were, and HEAD's ``setup()`` then migrates it, as an upgrade
does. Every read must equal the one recorded from the saver that wrote the rows
(``tests/corpus/ours/generate.py``). A failure means HEAD no longer reads what a released
version stored: fix the reader, never regenerate the corpus to match it.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest
from psycopg import AsyncConnection

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _migrations

from ..corpus._rows import CORPUS, SERDE, decode_blob, read_rows
from ..corpus.defaults import generate as defaults
from .conftest import insert_corpus_rows

pytestmark = pytest.mark.integration


_ROWS = Path(defaults.__file__).with_name("rows.jsonl")


async def test_default_saver_writes_the_rows_it_wrote_before_patch_config(
    fresh_db: str,
) -> None:
    expected = _ROWS.read_text(encoding="utf-8").splitlines()
    # the rows exercise every default: plain, compressed full copy, patch
    types = {json.loads(line).get("type") for line in expected}
    assert {"msgpack", "opc:zstd:msgpack", "opc:zstd-patch:msgpack"} <= types

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await defaults.drive(saver)

    assert await defaults.dump(fresh_db) == expected


_FILES = sorted((CORPUS / "ours").glob("*.jsonl"))


def _recorded(rows: list[dict[str, Any]], kind: str) -> list[Any]:
    """The values of the ``kind`` lines (``read`` or ``delta_history``), in order."""
    lines = sorted((r for r in rows if r["kind"] == kind), key=lambda r: r["n"])
    return [SERDE.loads_typed((r["type"], decode_blob(r))) for r in lines]


def _as_recorded(value: Any) -> Any:
    """``value`` through the serializer, as the recorded values went (tuples to lists)."""
    return SERDE.loads_typed(SERDE.dumps_typed(value))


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
    rows = read_rows(path)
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
