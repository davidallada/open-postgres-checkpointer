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
import random
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from psycopg import AsyncConnection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    _migrations,
    _patch,
)

from ..corpus._rows import CORPUS, SERDE, decode_blob, read_rows
from ..corpus.defaults import generate as defaults
from ._lifecycle import fetch
from .conftest import insert_corpus_rows

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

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


async def test_every_kind_of_value_is_stored_as_the_serde_and_the_codec_give_it(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """``bytes`` and ``bytearray`` values, which the serde hands over as they are, beside
    ones it packs; small, compressible and incompressible; stored whole, then grown."""
    noise = random.Random(0).randbytes(5000)
    text = " ".join(str(i) for i in range(2000)).encode()
    first: dict[str, Any] = {
        "bytes": text,
        "bytearray": bytearray(text),
        "noise": noise,
        "noise array": bytearray(noise),
        "small": b"small",
        "small array": bytearray(b"small"),
        "empty array": bytearray(),
        "packed": [text.decode(), {"n": 1}],
    }
    grown = {k: v + type(v)([v[0]] if v else b"") for k, v in first.items()}
    codec = ours.patch_config
    blobs: list[tuple[Any, ...]] = []
    writes: list[tuple[Any, ...]] = []
    for channel in sorted(first):
        typ, raw = SERDE.dumps_typed(first[channel])
        whole = _patch.encode(typ, bytes(raw), None, "01", config=codec)
        base = (
            _patch.Base.from_raw("01", bytes(raw), len(whole.blob))
            if len(raw) >= codec.min_base_bytes
            else None
        )
        typ, raw = SERDE.dumps_typed(grown[channel])
        change = _patch.encode(typ, bytes(raw), base, "02", config=codec)
        blobs += [(channel, "01", *whole), (channel, "02", *change)]
        writes.append(
            (channel, *_patch.encode(typ, bytes(raw), None, "", config=codec)[:2])
        )

    # every form of both kinds: as it is, compressed, and a patch
    assert {
        prefix + kind
        for prefix in ("", _patch.FULL_PREFIX, _patch.PATCH_PREFIX)
        for kind in ("bytes", "bytearray")
    } <= {typ for _, _, typ, *_ in blobs}

    config: RunnableConfig = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
    for version, values in (("01", first), ("02", grown)):
        cp = empty_checkpoint()
        cp["id"] = version
        cp["channel_values"] = dict(values)
        cp["channel_versions"] = dict.fromkeys(values, version)
        config = await ours.aput(config, cp, {}, dict.fromkeys(values, version))
    await ours.aput_writes(config, sorted(grown.items()), "task")

    assert blobs == await fetch(
        db,
        """SELECT channel, version, b.type, b.blob, p.base_version
           FROM checkpoint_blobs b LEFT JOIN opc_blob_patch p
           USING (thread_id, checkpoint_ns, channel, version)
           ORDER BY channel COLLATE "C", version""",
    )
    assert writes == await fetch(
        db,
        'SELECT channel, type, blob FROM checkpoint_writes ORDER BY channel COLLATE "C"',
    )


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
