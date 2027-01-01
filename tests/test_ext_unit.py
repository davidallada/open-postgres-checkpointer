"""Unit tests for ``open_postgres_checkpointer.ext`` exports and input validation."""

from __future__ import annotations

import gzip
import hashlib
import re
import subprocess
import sys
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

import pytest

import open_postgres_checkpointer
from open_postgres_checkpointer import ext
from open_postgres_checkpointer.ext import (
    EXPORT_FORMAT_VERSION,
    ExportedBlob,
    ExportedCheckpoint,
    ExportedWrite,
    ThreadExport,
    adelete_threads_matching,
    aget_channel_history,
    aget_channel_values,
    aget_checkpoint_at,
    aget_latest_channel_values,
    aget_latest_tuples,
    aget_thread_statuses,
    aget_thread_usage,
    aimport_thread,
    alist_interrupted_threads,
    aprune_older_than,
    archive,
    asweep_older_than,
    asweep_thin,
    portability,
)
from open_postgres_checkpointer.ext import _sql as ext_sql

from .conftest import stub_saver

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


def test_importing_ext_loads_none_of_its_modules() -> None:
    code = (
        "import sys, open_postgres_checkpointer.ext; "
        "loaded = [m for m in sys.modules "
        "if m.startswith('open_postgres_checkpointer.ext.')]; "
        "assert not loaded, loaded"
    )
    proc = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr


def test_ext_exports_every_name_and_none_from_top_level() -> None:
    expected = {
        "EXPORT_FORMAT_VERSION",
        "Branch",
        "ChannelUsage",
        "ChannelVersion",
        "DatabaseStatus",
        "CheckpointInfo",
        "ExportedBlob",
        "ExportedCheckpoint",
        "ExportedWrite",
        "NamespaceInfo",
        "RewindReport",
        "StatusFinding",
        "Step",
        "StepTask",
        "TableStatus",
        "StoredSize",
        "SeedReport",
        "ArchiveReport",
        "DeleteReport",
        "InterruptedThread",
        "ThinReport",
        "ThreadExport",
        "VerifyProblem",
        "VerifyReport",
        "ThreadUsage",
        "ValueUsage",
        "aarchive_expired",
        "adelete_threads_matching",
        "delete_threads_matching",
        "ThreadStatus",
        "aexport_thread",
        "aexport_thread_stream",
        "afork_thread",
        "aget_branches",
        "aget_channel_history",
        "aget_channel_values",
        "aget_checkpoint_at",
        "aget_latest_channel_values",
        "aget_latest_tuples",
        "aget_status",
        "aget_thread_usage",
        "aget_thread_statuses",
        "aimport_thread",
        "aimport_thread_stream",
        "alist_namespaces",
        "alist_checkpoints",
        "alist_steps",
        "aseed_thread_heads",
        "aset_expiry",
        "archive_expired",
        "arewind_thread",
        "alist_interrupted_threads",
        "aprune_older_than",
        "AgeSweepReport",
        "asweep_older_than",
        "asweep_thin",
        "athread_digest",
        "averify",
        "export_thread",
        "export_thread_stream",
        "fork_thread",
        "get_branches",
        "get_channel_history",
        "get_channel_values",
        "get_checkpoint_at",
        "get_latest_channel_values",
        "get_latest_tuples",
        "get_status",
        "get_thread_usage",
        "get_thread_statuses",
        "import_thread",
        "import_thread_stream",
        "list_namespaces",
        "list_checkpoints",
        "list_steps",
        "seed_thread_heads",
        "set_expiry",
        "rewind_thread",
        "list_interrupted_threads",
        "prune_older_than",
        "sweep_older_than",
        "sweep_thin",
        "thread_digest",
        "verify",
    }
    assert set(ext.__all__) == expected
    assert expected <= set(dir(ext))
    for name in expected:
        assert not hasattr(open_postgres_checkpointer, name)
    with pytest.raises(AttributeError, match="no attribute"):
        _ = ext.nonexistent_helper


@pytest.mark.parametrize(
    ("operation", "empty"),
    [(aget_latest_tuples, {}), (aget_thread_usage, []), (aget_thread_statuses, {})],
    ids=["latest_tuples", "thread_usage", "thread_statuses"],
)
async def test_an_operation_on_thread_ids_validates_and_short_circuits_empty(
    operation: Callable[..., Awaitable[object]], empty: object
) -> None:
    async with stub_saver() as saver:
        with pytest.raises(TypeError, match="not a str"):
            await operation(saver, "thread-1")
        assert await operation(saver, []) == empty


@pytest.mark.parametrize(
    "configurable",
    [None, "t", {}, {"thread_id": "t"}, {"thread_id": "t", "checkpoint_id": ""}],
)
async def test_alist_interrupted_threads_refuses_a_before_that_is_no_cursor(
    configurable: Any,
) -> None:
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match=r"before must be a ThreadInfo\.config"):
            _ = [
                t
                async for t in alist_interrupted_threads(
                    saver, before={"configurable": configurable}
                )
            ]


async def test_aget_channel_values_validates_and_short_circuits_empty() -> None:
    async with stub_saver() as saver:
        with pytest.raises(TypeError, match="not a str"):
            await aget_channel_values(
                saver, {"configurable": {"thread_id": "t"}}, "messages"
            )
        assert (
            await aget_channel_values(saver, {"configurable": {"thread_id": "t"}}, [])
            == {}
        )


async def test_aget_latest_channel_values_validates_and_short_circuits_empty() -> None:
    async with stub_saver() as saver:
        with pytest.raises(TypeError, match=r"thread_ids must be .* not a str"):
            await aget_latest_channel_values(saver, "t", ["messages"])
        with pytest.raises(TypeError, match=r"channels must be .* not a str"):
            await aget_latest_channel_values(saver, ["t"], "messages")
        assert await aget_latest_channel_values(saver, [], ["messages"]) == {}
        assert await aget_latest_channel_values(saver, ["t"], []) == {}


def test_the_default_fork_statement_is_the_one_released_in_1_4_0() -> None:
    """`include_history=False` sends a statement of its own; the default sends the same
    text as before it existed, but for its comments and the expiry period it clears."""
    sql = re.sub(r" *--[^\n]*\n", "", ext_sql.FORK_THREAD_SQL)
    sql = sql.replace(", idle_for = NULL", "")
    digest = hashlib.sha256(sql.encode()).hexdigest()
    assert digest == "77ae9f1d898a0bc8e7aa3c641850fcaf9a21a4bb9a624524d5cbc1ad5c624255"


@pytest.mark.parametrize(
    ("idle_for", "keep_last", "max_threads", "message"),
    [
        (timedelta(seconds=-1), 1, 1, "idle_for must be non-negative"),
        (timedelta(0), 0, 1, "keep_last must be at least 1"),
        (timedelta(0), 1, 0, "max_threads must be at least 1"),
    ],
)
async def test_asweep_thin_refuses_arguments_before_reading_anything(
    idle_for: timedelta, keep_last: int, max_threads: int, message: str
) -> None:
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match=message):
            await asweep_thin(
                saver, idle_for, keep_last=keep_last, max_threads=max_threads
            )


async def test_aprune_older_than_refuses_arguments_before_reading_anything() -> None:
    async with stub_saver() as saver:
        with pytest.raises(TypeError, match="not a str"):
            await aprune_older_than(saver, "t", timedelta(days=1))
        with pytest.raises(ValueError, match="age must be non-negative"):
            await aprune_older_than(saver, ["t"], timedelta(seconds=-1))
        with pytest.raises(ValueError, match="keep_last must be at least 1"):
            await aprune_older_than(saver, ["t"], timedelta(days=1), keep_last=0)
        assert await aprune_older_than(saver, [], timedelta(days=1)) == 0


@pytest.mark.parametrize(
    ("filter_", "max_threads", "message"),
    [
        ({}, 1, "filter must not be empty"),
        ({"a": 1}, 0, "max_threads must be at least 1"),
    ],
)
async def test_adelete_threads_matching_refuses_arguments_before_reading_anything(
    filter_: dict[str, Any], max_threads: int, message: str
) -> None:
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match=message):
            await adelete_threads_matching(saver, filter_, max_threads=max_threads)


@pytest.mark.parametrize(
    ("age", "kwargs", "message"),
    [
        (timedelta(seconds=-1), {}, "age must be non-negative"),
        (timedelta(0), {"keep_last": 0}, "keep_last must be at least 1"),
        (timedelta(0), {"max_threads": 0}, "max_threads must be at least 1"),
    ],
)
async def test_asweep_older_than_refuses_arguments_before_reading_anything(
    age: timedelta, kwargs: dict[str, Any], message: str
) -> None:
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match=message):
            await asweep_older_than(saver, age, **kwargs)


async def test_aget_channel_history_validates_limit() -> None:
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match="limit must be non-negative"):
            _ = [
                x
                async for x in aget_channel_history(
                    saver, {"configurable": {"thread_id": "t"}}, "messages", limit=-1
                )
            ]
        assert [
            x
            async for x in aget_channel_history(
                saver, {"configurable": {"thread_id": "t"}}, "messages", limit=0
            )
        ] == []


async def test_aget_checkpoint_at_refuses_a_naive_datetime() -> None:
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match="must have a time zone"):
            _ = await aget_checkpoint_at(
                saver,
                {"configurable": {"thread_id": "t"}},
                datetime(2026, 1, 1),
            )


def test_thread_export_bytes_round_trip_and_validation() -> None:
    bundle = ThreadExport(
        format_version=EXPORT_FORMAT_VERSION,
        thread_id="t-1",
        checkpoints=(
            ExportedCheckpoint(
                checkpoint_ns="",
                checkpoint_id="01",
                parent_checkpoint_id=None,
                type=None,
                checkpoint={"id": "01", "v": 4},
                metadata={"step": 0},
            ),
        ),
        blobs=(
            ExportedBlob("", "notes", "1", "msgpack", b"\x00\x01\xff"),
            ExportedBlob("", "empty_ch", "1", "empty", None),
        ),
        writes=(
            ExportedWrite("", "01", "task-1", "", 0, "notes", "msgpack", b"raw-write"),
        ),
    )
    raw = bundle.to_bytes()
    assert ThreadExport.from_bytes(raw) == bundle

    with pytest.raises(ValueError, match="invalid ThreadExport bundle"):
        ThreadExport.from_bytes(b"not-gzip")

    import json

    bad_version = gzip.compress(
        json.dumps(
            {
                "format_version": 999,
                "thread_id": "t",
                "checkpoints": [],
                "blobs": [],
                "writes": [],
            }
        ).encode()
    )
    with pytest.raises(ValueError, match="unsupported ThreadExport format_version"):
        ThreadExport.from_bytes(bad_version)


_GZIPPED_JSON = gzip.compress(b'{"format_version": 1}')


# gzip raises EOFError and zlib.error for these, neither an OSError (#117)
@pytest.mark.parametrize(
    "data",
    [
        _GZIPPED_JSON[:-4],
        _GZIPPED_JSON[:10]
        + b"\xff"
        + _GZIPPED_JSON[11:],  # deflate's reserved block type
        b"xx" + _GZIPPED_JSON[2:],
        # json raises RecursionError, no ValueError either
        gzip.compress(b"[" * 200_000 + b"]" * 200_000),
    ],
    ids=["truncated", "corrupt-deflate", "bad-magic", "nested-too-deep"],
)
def test_thread_export_from_bytes_damaged_bundle_raises_value_error(
    data: bytes,
) -> None:
    with pytest.raises(ValueError, match="invalid ThreadExport bundle"):
        ThreadExport.from_bytes(data)


def _bundle(
    *,
    checkpoints: tuple[ExportedCheckpoint, ...] = (),
    blobs: tuple[ExportedBlob, ...] = (),
    writes: tuple[ExportedWrite, ...] = (),
) -> ThreadExport:
    """A bundle of thread ``t`` holding only the rows given."""
    return ThreadExport(
        format_version=EXPORT_FORMAT_VERSION,
        thread_id="t",
        checkpoints=checkpoints,
        blobs=blobs,
        writes=writes,
    )


async def test_aimport_thread_rejects_opc_encoded_bundle_before_db() -> None:
    bad_blob = _bundle(blobs=(ExportedBlob("", "ch", "1", "opc:zstd:msgpack", b"x"),))
    bad_write = _bundle(
        writes=(ExportedWrite("", "01", "t1", "", 0, "ch", "opc:zstd:msgpack", b"x"),)
    )
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match="non-portable encoding"):
            await aimport_thread(saver, bad_blob)
        with pytest.raises(ValueError, match="non-portable encoding"):
            await aimport_thread(saver, bad_write)


async def test_aimport_thread_names_a_value_too_large_for_a_statement_before_db(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(portability, "_VALUE_LIMIT", 2)
    big_blob = _bundle(
        blobs=(
            ExportedBlob("", "ch", "1", "bytes", b"xx"),
            ExportedBlob("", "ch", "2", "bytes", b"xxx"),
        )
    )
    big_write = _bundle(
        writes=(ExportedWrite("", "01", "t1", "", 0, "ch", "bytes", b"xxx"),)
    )
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match=r"'ch', '2'\) .* 3 bytes; .* 1 GiB"):
            await aimport_thread(saver, big_blob)
        with pytest.raises(ValueError, match=r"'t1', 0\) .* 3 bytes; .* 1 GiB"):
            await aimport_thread(saver, big_write)


@pytest.mark.parametrize("body", [{"id": "02", "v": 4}, {"v": 4}])
async def test_aimport_thread_rejects_checkpoint_id_mismatch_before_db(
    body: dict[str, Any],
) -> None:
    bundle = _bundle(checkpoints=(ExportedCheckpoint("", "01", None, None, body, {}),))
    async with stub_saver() as saver:
        with pytest.raises(ValueError, match="holds a checkpoint with id"):
            await aimport_thread(saver, bundle)


def test_the_warning_of_a_failed_archive_names_the_code_that_gave_up(
    caplog: pytest.LogCaptureFixture,
) -> None:
    archive._log_failed("t", ValueError("boom"))

    (record,) = caplog.records
    assert record.getMessage() == "thread 't' was not archived: boom"
    assert record.funcName == (
        "test_the_warning_of_a_failed_archive_names_the_code_that_gave_up"
    )
