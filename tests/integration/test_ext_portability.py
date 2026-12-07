"""Integration tests for ``aexport_thread`` / ``aimport_thread`` and ``ThreadExport``."""

from __future__ import annotations

import dataclasses

import pytest
from langgraph.checkpoint.base import CheckpointMetadata, empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from psycopg import AsyncConnection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer.ext import (
    ThreadExport,
    aexport_thread,
    aimport_thread,
    export_thread,
    import_thread,
)

from ._lifecycle import big_graph, config, counts, read_back, run_turns
from .conftest import _subgraph_graph

pytestmark = pytest.mark.integration

_META: CheckpointMetadata = {"source": "loop", "step": 0, "parents": {}}


@dataclasses.dataclass
class _CustomRecord:
    label: str
    payload: str


async def test_export_and_import_round_trip_with_patches_delta_and_subgraphs(
    saver: AsyncOpenPostgresCheckpointer, fresh_db: str
) -> None:
    # Build a rich thread with patches, DeltaChannel history, pending writes, and subgraphs.
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 5)
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    await saver.aput_writes(head.config, [("notes", ["pending-" + "z" * 1024])], "pw-1")

    expected = await read_back(saver, "src")

    bundle = await aexport_thread(saver, "src")
    assert bundle is not None
    # Every exported blob and write must be plain upstream format (no opc:* tags).
    assert all(not b.type.startswith("opc:") for b in bundle.blobs)
    assert all(w.type is None or not w.type.startswith("opc:") for w in bundle.writes)

    # Round-trip through gzipped bytes and import into a completely separate database.
    restored = ThreadExport.from_bytes(bundle.to_bytes())
    assert restored == bundle

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as dst_saver:
        await dst_saver.setup()
        imported_id = await aimport_thread(dst_saver, restored, target_thread_id="dst")
        assert imported_id == "dst"
        assert await read_back(dst_saver, "dst") == expected

        # Imported rows are plain upstream format, so upstream's saver reads them directly.
        async with AsyncPostgresSaver.from_conn_string(fresh_db) as upstream:
            up_head = await upstream.aget_tuple(config("dst"))
            assert up_head is not None
            assert up_head.checkpoint["id"] == head.checkpoint["id"]

        # Continuing execution on the imported thread works cleanly.
        dst_app = big_graph().compile(checkpointer=dst_saver)
        await dst_app.ainvoke(
            {"messages": [{"role": "user", "content": "after-import"}]}, config("dst")
        )
        final_state = await dst_app.aget_state(config("dst"))
        assert any(
            getattr(m, "content", None) == "after-import"
            for m in final_state.values["messages"]
        )


async def test_export_import_subgraphs_and_empty_blobs_without_allowlist(
    fresh_db: str,
) -> None:
    """Export/import decodes only zstd framing, never user objects, so a strict serde
    without the custom class allowlisted still exports and imports cleanly."""
    allow = {(_CustomRecord.__module__, _CustomRecord.__qualname__)}
    permissive = JsonPlusSerializer(allowed_msgpack_modules=allow)
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        fresh_db, serde=permissive
    ) as writer:
        await writer.setup()
        sub_app = _subgraph_graph().compile(checkpointer=writer)
        await run_turns(sub_app, "sub-t", 2)

        cp = empty_checkpoint()
        cp["id"] = "c1"
        cp["channel_values"] = {"custom": _CustomRecord("k", "v" * 2048)}
        cp["channel_versions"] = {"custom": "1"}
        await writer.aput(config("custom-t"), cp, _META, {"custom": "1"})

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        fresh_db, serde=strict
    ) as strict_saver:
        sub_bundle = await aexport_thread(strict_saver, "sub-t")
        custom_bundle = await aexport_thread(strict_saver, "custom-t")
        assert sub_bundle is not None
        assert custom_bundle is not None
        assert await aexport_thread(strict_saver, "does-not-exist") is None

        # Even with opc_patching_off set, importing plain bundles succeeds.
        async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
            await conn.execute("INSERT INTO opc_patching_off DEFAULT VALUES")

        await aimport_thread(strict_saver, sub_bundle, target_thread_id="sub-copy")
        await aimport_thread(
            strict_saver, custom_bundle, target_thread_id="custom-copy"
        )

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        fresh_db, serde=permissive
    ) as reader:
        got = await reader.aget_tuple(config("custom-copy"))
        assert got is not None
        assert got.checkpoint["channel_values"]["custom"] == _CustomRecord(
            "k", "v" * 2048
        )
        assert await read_back(reader, "sub-copy") == await read_back(reader, "sub-t")


async def test_import_refuses_occupied_target(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 2)
    bundle = await aexport_thread(saver, "src")
    assert bundle is not None

    with pytest.raises(ValueError, match="already exists"):
        await aimport_thread(saver, bundle)  # defaults to bundle.thread_id ("src")

    await aimport_thread(saver, bundle, target_thread_id="dst")
    before = await counts(db, "dst")
    with pytest.raises(ValueError, match="already exists"):
        await aimport_thread(saver, bundle, target_thread_id="dst")
    assert await counts(db, "dst") == before


async def test_import_takes_the_sparse_threads_the_saver_writes(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A channel with no stored value, a parent that is gone and a write with no
    checkpoint are rows a tokenless put and put_writes leave, so import refuses none."""
    cp = empty_checkpoint()
    cp["id"] = "c2"
    cp["channel_values"] = {"inline": "x"}
    cp["channel_versions"] = {"inline": "1", "no_value": "1"}
    await saver.aput(
        config("src", checkpoint_id="gone"), cp, _META, {"inline": "1", "no_value": "1"}
    )
    await saver.aput_writes(config("src", checkpoint_id="never-saved"), [("a", 1)], "t")

    bundle = await aexport_thread(saver, "src")
    assert bundle is not None
    assert bundle.blobs == ()
    assert [c.parent_checkpoint_id for c in bundle.checkpoints] == ["gone"]
    assert [w.checkpoint_id for w in bundle.writes] == ["never-saved"]

    await aimport_thread(saver, bundle, target_thread_id="dst")
    assert await read_back(saver, "dst") == await read_back(saver, "src")
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT head_id FROM opc_thread_head WHERE thread_id = 'dst'"
        )
        assert await cur.fetchone() == ("c2",)


async def test_import_refuses_a_repeated_row_key(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 2)
    bundle = await aexport_thread(saver, "src")
    assert bundle is not None
    repeated = dataclasses.replace(bundle, blobs=(*bundle.blobs, bundle.blobs[0]))

    with pytest.raises(ValueError, match="repeats a row key"):
        await aimport_thread(saver, repeated, target_thread_id="dst")
    assert not any((await counts(db, "dst")).values())


def test_export_import_sync_parity(fresh_db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        saver.setup()
        app = big_graph().compile(checkpointer=saver)
        app.invoke({"messages": [{"role": "user", "content": "hi"}]}, config("t1"))

        bundle = export_thread(saver, "t1")
        assert bundle is not None
        imported_id = import_thread(
            saver, ThreadExport.from_bytes(bundle.to_bytes()), target_thread_id="t2"
        )
        assert imported_id == "t2"
        assert saver.get_tuple(config("t2")) is not None
