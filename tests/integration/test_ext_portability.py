"""Integration tests for ``aexport_thread`` / ``aimport_thread`` and ``ThreadExport``."""

from __future__ import annotations

import asyncio
import dataclasses
import os
import threading
from concurrent.futures import Future, wait
from datetime import timedelta
from typing import Any, NamedTuple

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from psycopg import AsyncCursor

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    ThreadConflictError,
)
from open_postgres_checkpointer.ext import (
    EXPORT_FORMAT_VERSION,
    ExportedBlob,
    ExportedCheckpoint,
    ExportedWrite,
    ThreadExport,
    aexport_thread,
    aimport_thread,
    aimport_thread_stream,
    export_thread,
    export_thread_stream,
    import_thread,
    import_thread_stream,
    portability,
)
from open_postgres_checkpointer.ext import _sql as ext_sql

from ._lifecycle import (
    META,
    backdate,
    barrier,
    big_graph,
    config,
    counts,
    execute,
    fetch,
    head_row,
    install_barrier,
    messages,
    new_checkpoint,
    paused_before,
    put_checkpoint,
    read_back,
    read_config,
    root_ids,
    run_turns,
)
from .conftest import (
    _Chat,
    _chat_graph,
    _new_database,
    _subgraph_graph,
    saver_with_cursor,
)

pytestmark = pytest.mark.integration


@dataclasses.dataclass
class _CustomRecord:
    label: str
    payload: str


async def test_export_and_import_round_trip_with_patches_delta_and_subgraphs(
    saver: AsyncOpenPostgresCheckpointer, postgres_uri: str
) -> None:
    # Build a rich thread with patches, DeltaChannel history, pending writes, and subgraphs.
    builder = big_graph()
    builder.add_node("child", _chat_graph(_Chat).compile())
    builder.add_edge("model", "child")
    app = builder.compile(checkpointer=saver)
    await run_turns(app, "src", 5)
    head = await saver.aget_tuple(config("src"))
    assert head is not None
    await saver.aput_writes(head.config, [("notes", ["pending-" + "z" * 1024])], "pw-1")

    expected = await read_back(saver, "src")

    bundle = await aexport_thread(saver, "src")
    assert bundle is not None
    assert any(c.checkpoint_ns.startswith("child:") for c in bundle.checkpoints)
    # Every exported blob and write must be plain upstream format (no opc:* tags).
    assert all(not b.type.startswith("opc:") for b in bundle.blobs)
    assert all(w.type is None or not w.type.startswith("opc:") for w in bundle.writes)

    # Round-trip through gzipped bytes and import into a completely separate database.
    restored = ThreadExport.from_bytes(bundle.to_bytes())
    assert restored == bundle

    async with (
        _new_database(postgres_uri, "import_target") as target,
        AsyncOpenPostgresCheckpointer.from_conn_string(target) as dst_saver,
    ):
        await dst_saver.setup()
        imported_id = await aimport_thread(dst_saver, restored, target_thread_id="dst")
        assert imported_id == "dst"
        assert await read_back(dst_saver, "dst") == expected

        # Imported rows are plain upstream format, so upstream's saver reads them directly.
        async with AsyncPostgresSaver.from_conn_string(target) as upstream:
            up_head = await upstream.aget_tuple(config("dst"))
            assert up_head is not None
            assert up_head.checkpoint["id"] == head.checkpoint["id"]

        # Continuing execution on the imported thread works cleanly.
        dst_app = builder.compile(checkpointer=dst_saver)
        await dst_app.ainvoke(
            {"messages": [{"role": "user", "content": "after-import"}]},
            config("dst"),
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
        await writer.aput(config("custom-t"), cp, META, {"custom": "1"})

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        fresh_db, serde=strict
    ) as strict_saver:
        sub_bundle = await aexport_thread(strict_saver, "sub-t")
        custom_bundle = await aexport_thread(strict_saver, "custom-t")
        assert sub_bundle is not None
        assert custom_bundle is not None
        assert await aexport_thread(strict_saver, "does-not-exist") is None

        # Even with opc_patching_off set, importing plain bundles succeeds.
        await execute(fresh_db, "INSERT INTO opc_patching_off DEFAULT VALUES")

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


_EMPTY_BUNDLE = ThreadExport(
    format_version=EXPORT_FORMAT_VERSION,
    thread_id="source",
    checkpoints=(),
    blobs=(),
    writes=(),
)
_HEADS = "SELECT thread_id, head_id, seq FROM opc_thread_head ORDER BY thread_id"


async def test_importing_an_empty_bundle_refuses_an_occupied_target_and_writes_nothing(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "dst", 1)
    before = await counts(db, "dst")
    heads_before = await fetch(db, _HEADS)

    with pytest.raises(ValueError, match="already exists"):
        await aimport_thread(saver, _EMPTY_BUNDLE, target_thread_id="dst")

    assert await counts(db, "dst") == before
    assert await fetch(db, _HEADS) == heads_before


@pytest.mark.parametrize("target", [None, "elsewhere", ""])
async def test_importing_an_empty_bundle_onto_an_empty_target_writes_nothing_and_names_it(
    saver: AsyncOpenPostgresCheckpointer, db: str, target: str | None
) -> None:
    dest = await aimport_thread(saver, _EMPTY_BUNDLE, target_thread_id=target)

    assert dest == ("source" if target is None else target)
    assert not any((await counts(db, dest)).values())
    assert await fetch(db, _HEADS) == []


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
        config("src", checkpoint_id="gone"), cp, META, {"inline": "1", "no_value": "1"}
    )
    await saver.aput_writes(config("src", checkpoint_id="never-saved"), [("a", 1)], "t")

    bundle = await aexport_thread(saver, "src")
    assert bundle is not None
    assert bundle.blobs == ()
    assert [c.parent_checkpoint_id for c in bundle.checkpoints] == ["gone"]
    assert [w.checkpoint_id for w in bundle.writes] == ["never-saved"]

    await aimport_thread(saver, bundle, target_thread_id="dst")
    assert await read_back(saver, "dst") == await read_back(saver, "src")
    assert await fetch(
        db, "SELECT head_id FROM opc_thread_head WHERE thread_id = 'dst'"
    ) == [("c2",)]


async def test_an_import_over_a_stale_head_row_is_a_new_thread_at_its_newest_root_checkpoint(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Upstream's delete leaves the target's head row, last touched long ago. The import
    must not expire with it, nor admit a run that read the deleted thread; and its head is
    a root checkpoint although a subgraph's is newer."""
    await put_checkpoint(saver, config("dst"), "01")
    stale = await read_config(saver, "dst")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.adelete_thread("dst")
    await backdate(db, "dst")
    await put_checkpoint(saver, config("src"), "01")
    await put_checkpoint(saver, config("src", "01"), "02")
    await put_checkpoint(saver, config("src", checkpoint_ns="child:1"), "03")
    bundle = await aexport_thread(saver, "src")
    assert bundle is not None

    await aimport_thread(saver, bundle, target_thread_id="dst")

    assert (await head_row(db, "dst") or (None,))[0] == "02"
    with pytest.raises(ThreadConflictError):
        await put_checkpoint(saver, stale, "04")
    await saver.asweep_expired(timedelta(hours=1))
    assert await root_ids(db, "dst") == ["01", "02"]


async def test_an_export_reads_one_snapshot(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A put committing between the export's reads is in the bundle whole or not at all."""
    await put_checkpoint(ours, config("t"), "01", ["old"])
    async with paused_before(db, ext_sql.EXPORT_BLOBS_SQL) as (exporter, arrived, go):
        export = asyncio.create_task(aexport_thread(exporter, "t"))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()  # the checkpoints are read
        await put_checkpoint(ours, config("t", "01"), "02", ["new"])
        go.set()
        bundle = await export

    assert bundle is not None
    assert [c.checkpoint_id for c in bundle.checkpoints] == ["01"]
    assert [b.version for b in bundle.blobs] == ["01"]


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


async def test_export_import_sync_parity(db: str) -> None:
    """The sync wrappers export what the async export does, and import into the target
    the async import would, read back the same."""
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        app = big_graph().compile(checkpointer=saver)
        for turn in range(3):
            app.invoke(
                {"messages": [{"role": "user", "content": f"hi-{turn}"}]}, config("t1")
            )
        sync_bundle = export_thread(saver, "t1")
        assert sync_bundle is not None
        assert export_thread(saver, "absent") is None
        imported_id = import_thread(saver, sync_bundle, target_thread_id="sync-copy")

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        async_bundle = await aexport_thread(async_saver, "t1")
        assert async_bundle is not None
        await aimport_thread(async_saver, async_bundle, target_thread_id="async-copy")
        sync_copy = await read_back(async_saver, "sync-copy")
        async_copy = await read_back(async_saver, "async-copy")

    assert sync_bundle == async_bundle
    assert imported_id == "sync-copy"
    assert sync_copy == async_copy
    assert len(sync_copy) == 9  # 3 turns of 3 checkpoints: not an empty comparison


async def test_an_export_is_the_same_whether_the_thread_was_stored_as_patches_or_full_copies(
    db: str,
) -> None:
    """Export resolves every patch, compressed copy and compressed pending write, so the
    same puts stored either way export the same bundle."""
    checkpoints = [
        new_checkpoint(f"c{i}", {"m": messages(20 + i), "inline": i}, {"m": f"{i:02}"})
        for i in range(1, 5)
    ]
    bundles: dict[bool, ThreadExport | None] = {}
    for full_copies in (False, True):
        async with AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=full_copies
        ) as saver:
            thread = f"t-{full_copies}"
            last = config(thread)
            for cp in checkpoints:
                last = await saver.aput(
                    last, cp, META, {"m": cp["channel_versions"]["m"]}
                )
            await saver.aput_writes(last, [("m", messages(10)), ("small", "x")], "task")
            bundles[full_copies] = await aexport_thread(saver, thread)
    patched, plain = bundles[False], bundles[True]
    assert patched is not None
    assert plain is not None

    assert await _stored_types(db, "t-False") >= {
        "opc:zstd-patch:msgpack",
        "opc:zstd:msgpack",
    }
    assert dataclasses.replace(patched, thread_id=plain.thread_id) == plain
    assert len(plain.blobs) == 4
    assert len(plain.writes) == 2


async def _stored_types(uri: str, thread: str) -> set[str]:
    """Every stored type of ``thread``'s values and pending writes."""
    rows = await fetch(
        uri,
        """SELECT type FROM checkpoint_blobs WHERE thread_id = %(t)s
           UNION SELECT type FROM checkpoint_writes WHERE thread_id = %(t)s""",
        {"t": thread},
    )
    return {t for (t,) in rows}


async def test_import_without_a_target_lands_at_the_bundle_thread(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 3)
    expected = await read_back(saver, "src")
    bundle = await aexport_thread(saver, "src")
    assert bundle is not None
    await saver.adelete_thread("src")

    assert await aimport_thread(saver, bundle) == "src"
    assert await read_back(saver, "src") == expected


async def test_import_refuses_a_put_committed_during_it_and_writes_nothing(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The barrier holds the import's write rows uncommitted while a put to the same
    thread commits; the import's final count sees the put's row and rolls back."""
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "src", 2)
    bundle = await aexport_thread(saver, "src")
    assert bundle is not None
    assert bundle.writes  # the import's write rows are where the barrier holds it
    await install_barrier(db, "checkpoint_writes", "dst")

    async with barrier(db) as gate:
        importing = asyncio.create_task(
            aimport_thread(saver, bundle, target_thread_id="dst")
        )
        await gate.reached()
        await saver.aput(config("dst"), new_checkpoint("ff", {}, {}), META, {})
        await gate.release()
        with pytest.raises(ValueError, match="written to during the import"):
            await importing

    assert [t.checkpoint["id"] async for t in saver.alist(config("dst"))] == ["ff"]
    assert await counts(db, "dst") == {
        "checkpoints": 1,
        "checkpoint_blobs": 0,
        "checkpoint_writes": 0,
        "opc_blob_patch": 0,
    }


class _Sent(NamedTuple):
    """One statement of an import, once the server took it."""

    table: str
    rows: int
    bytes: int


def _recording(sent: list[_Sent]) -> type[AsyncCursor[Any]]:
    """A cursor that notes each import statement in ``sent``."""
    tables = {
        ext_sql.IMPORT_CHECKPOINTS_SQL: "checkpoints",
        ext_sql.IMPORT_BLOBS_SQL: "blobs",
        ext_sql.IMPORT_WRITES_SQL: "writes",
    }

    class Recording(AsyncCursor[Any]):
        _dumped = 0

        def _convert_query(self, query: Any, params: Any = None) -> Any:
            # the parameters as they go into the message, prepared statement or not
            converted = super()._convert_query(query, params)
            self._dumped = sum(len(p) for p in converted.params or () if p is not None)
            return converted

        async def execute(self, query: Any, params: Any = None, **kwargs: Any) -> Any:
            result = await super().execute(query, params, **kwargs)
            if (table := tables.get(query)) is not None:
                sent.append(_Sent(table, len(params["nss"]), self._dumped))
            return result

    return Recording


def _wide_bundle() -> ThreadExport:
    """In each table 60 rows of about 1 KB, one of 40 KB and 60 tiny ones."""
    sizes = [*[1_000] * 60, 40_000, *[1] * 60]
    rows = [(f"c{i:04}", size) for i, size in enumerate(sizes)]
    return ThreadExport(
        format_version=EXPORT_FORMAT_VERSION,
        thread_id="src",
        checkpoints=tuple(
            ExportedCheckpoint(
                "",
                cid,
                None,
                None,
                {"id": cid, "channel_values": {"inline": "x" * size}},
                {"step": 1},
            )
            for cid, size in rows
        ),
        blobs=tuple(
            ExportedBlob("", "m", cid, "bytes", b"x" * size) for cid, size in rows
        ),
        writes=tuple(
            ExportedWrite("", cid, "task", "", 0, "m", "bytes", b"x" * size)
            for cid, size in rows
        ),
    )


def _as_stream(bundle: ThreadExport) -> list[bytes]:
    """``bundle``'s rows as a version 2 bundle."""
    writer = portability._StreamWriter(bundle.thread_id)
    rows = iter([*bundle.checkpoints, *bundle.blobs, *bundle.writes])
    chunks: list[bytes] = []
    more = True
    while more:
        chunk, more = writer.feed(rows)
        chunks.append(chunk)
    return [*chunks, writer.finish()]


async def _stored(uri: str, thread: str) -> list[list[tuple[Any, ...]]]:
    """``thread``'s rows as the three tables hold them, in :func:`_bundled`'s form."""
    return [
        sorted(await fetch(uri, query, {"t": thread}), key=repr)
        for query in (
            """SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint,
                      metadata
               FROM checkpoints WHERE thread_id = %(t)s""",
            """SELECT checkpoint_ns, channel, version, type, blob
               FROM checkpoint_blobs WHERE thread_id = %(t)s""",
            """SELECT checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, type,
                      blob
               FROM checkpoint_writes WHERE thread_id = %(t)s""",
        )
    ]


def _bundled(bundle: ThreadExport) -> list[list[tuple[Any, ...]]]:
    """``bundle``'s rows by table, each table's sorted; a row starts with its key."""
    return [
        sorted(map(dataclasses.astuple, rows), key=repr)
        for rows in (bundle.checkpoints, bundle.blobs, bundle.writes)
    ]


def _small_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 10_000)
    monkeypatch.setattr(portability, "_STREAM_KEYS", 25)


@pytest.mark.parametrize("version", [1, 2])
async def test_no_import_statement_carries_more_than_a_batch(
    db: str, monkeypatch: pytest.MonkeyPatch, version: int
) -> None:
    """Postgres closes the connection on a message of 1 GiB, so what one statement
    carries must not follow the thread's size, in any of the three tables."""
    bundle = _wide_bundle()
    chunks = _as_stream(bundle)
    _small_batches(monkeypatch)
    sent: list[_Sent] = []

    async with saver_with_cursor(db, _recording(sent)) as saver:
        if version == 1:
            await aimport_thread(saver, bundle, target_thread_id="dst")
        else:
            await aimport_thread_stream(saver, chunks, target_thread_id="dst")

    assert await _stored(db, "dst") == _bundled(bundle)
    for table in ("checkpoints", "blobs", "writes"):
        of_table = [s for s in sent if s.table == table]
        assert sum(s.rows for s in of_table) == 121
        assert max(s.rows for s in of_table) == 25
        # the keys and the JSON's quoting fit in 5 KB beside the 10 KB of values
        assert [s.rows for s in of_table if s.bytes > 15_000] == [1], table


async def test_a_failure_in_a_later_statement_leaves_nothing_behind(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    bundle = _wide_bundle()
    repeated = dataclasses.replace(bundle, writes=(*bundle.writes, bundle.writes[0]))
    _small_batches(monkeypatch)
    sent: list[_Sent] = []

    async with saver_with_cursor(db, _recording(sent)) as saver:
        with pytest.raises(ValueError, match="repeats a row key"):
            await aimport_thread(saver, repeated, target_thread_id="dst")

        # rows of every table were in when the last statement was refused
        assert {s.table for s in sent} == {"checkpoints", "blobs", "writes"}
        assert not any((await counts(db, "dst")).values())
        assert await fetch(db, _HEADS) == []

        await aimport_thread(saver, bundle, target_thread_id="dst")
    assert await _stored(db, "dst") == _bundled(bundle)


async def test_a_small_bundle_goes_in_as_one_statement_per_table(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """And row by row it stores the same, a NULL value alone in its statement included."""
    sent: list[_Sent] = []
    async with saver_with_cursor(db, _recording(sent)) as saver:
        await run_turns(big_graph().compile(checkpointer=saver), "src", 3)
        await execute(
            db,
            """INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type)
               VALUES ('src', '', 'never_set', '1', 'empty')""",
        )
        bundle = await aexport_thread(saver, "src")
        assert bundle is not None

        await aimport_thread(saver, bundle, target_thread_id="dst")
        assert [s.table for s in sent] == ["checkpoints", "blobs", "writes"]
        monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 1)
        await aimport_thread(saver, bundle, target_thread_id="by-row")

    assert await _stored(db, "dst") == _bundled(bundle)
    assert await _stored(db, "by-row") == _bundled(bundle)


def test_copies_on_one_saver_do_not_starve_its_worker_threads(db: str) -> None:
    """An import reads its plain iterable on a worker thread, and an export compresses on
    one of the loop's. As many copies at once as the loop has such threads must not wait
    for each other."""
    threads = min(32, (os.cpu_count() or 1) + 4)  # the default executor's
    with OpenPostgresCheckpointer.from_conn_string(
        db, min_size=4, max_size=2 * threads + 1
    ) as saver:
        saver.put(config("t"), empty_checkpoint(), META, {})
        start = threading.Barrier(threads)

        def copy(target: str, outcome: Future[str]) -> None:
            start.wait()
            try:
                chunks = export_thread_stream(saver, "t")
                outcome.set_result(
                    import_thread_stream(saver, chunks, target_thread_id=target)
                )
            except BaseException as e:  # handed to the test
                outcome.set_exception(e)

        copies = {f"copy-{i}": Future[str]() for i in range(threads)}
        for args in copies.items():
            # daemons: a stranded one must not hang the run
            threading.Thread(target=copy, args=args, daemon=True).start()
        _, waiting = wait(copies.values(), timeout=20)  # a hang guard
        assert len(waiting) == 0
        assert [c.result() for c in copies.values()] == list(copies)
