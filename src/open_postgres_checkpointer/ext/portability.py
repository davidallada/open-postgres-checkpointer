"""Portable thread export and import in plain upstream row format.

Two bundle formats carry the same rows. Version 1 is a
[`ThreadExport`][open_postgres_checkpointer.ext.ThreadExport]: the whole thread in memory,
and gzipped JSON as bytes. Version 2 is a stream that neither side ever holds whole
([ADR-0052](adr/0052-streamed-export-bundle.md)); the layout is above ``_StreamWriter``.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import gzip
import json
import struct
import sys
import zlib
from collections.abc import AsyncIterable
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing, asynccontextmanager
from contextvars import copy_context
from dataclasses import dataclass
from itertools import groupby
from typing import (
    TYPE_CHECKING,
    Any,
    Final,
    LiteralString,
    NamedTuple,
    NoReturn,
    Protocol,
    TypeVar,
    cast,
)

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

from psycopg import Rollback
from psycopg.errors import UniqueViolation
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb
from psycopg.types.numeric import Int4

from open_postgres_checkpointer import _connection, _patch
from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer._errors import PatchError, without_stop_iteration
from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        Callable,
        Iterable,
        Iterator,
        Mapping,
        Sequence,
    )

    from psycopg import AsyncConnection, AsyncCursor
    from psycopg.rows import DictRow, TupleRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

#: Current wire format version written by [`ThreadExport.to_bytes`][open_postgres_checkpointer.ext.ThreadExport.to_bytes].
EXPORT_FORMAT_VERSION: Final = 1


@dataclass(frozen=True, slots=True)
class ExportedCheckpoint:
    """One row from `checkpoints` in a [`ThreadExport`][open_postgres_checkpointer.ext.ThreadExport]."""

    checkpoint_ns: str
    checkpoint_id: str
    parent_checkpoint_id: str | None
    type: str | None
    checkpoint: dict[str, Any]
    metadata: dict[str, Any]


@dataclass(frozen=True, slots=True)
class ExportedBlob:
    """One plain (decoded) row from `checkpoint_blobs` in a [`ThreadExport`][open_postgres_checkpointer.ext.ThreadExport]."""

    checkpoint_ns: str
    channel: str
    version: str
    type: str
    blob: bytes | None


@dataclass(frozen=True, slots=True)
class ExportedWrite:
    """One plain (decoded) row from `checkpoint_writes` in a [`ThreadExport`][open_postgres_checkpointer.ext.ThreadExport]."""

    checkpoint_ns: str
    checkpoint_id: str
    task_id: str
    task_path: str
    idx: int
    channel: str
    type: str | None
    blob: bytes


def _b64_encode(data: bytes | None) -> str | None:
    if data is None:
        return None
    return base64.b64encode(data).decode("ascii")


def _b64_decode(data: Any, field: str) -> bytes:
    if not isinstance(data, str):
        msg = f"export bundle field {field!r} must be a base64 string"
        raise ValueError(msg)
    try:
        return base64.b64decode(data.encode("ascii"), validate=True)
    except (ValueError, binascii.Error) as e:
        msg = f"export bundle field {field!r} is not valid base64"
        raise ValueError(msg) from e


def _require_str(value: Any, field: str) -> str:
    if not isinstance(value, str):
        msg = f"export bundle field {field!r} must be a string"
        raise ValueError(msg)
    return value


def _require_opt_str(value: Any, field: str) -> str | None:
    if value is None or isinstance(value, str):
        return value
    msg = f"export bundle field {field!r} must be a string or null"
    raise ValueError(msg)


def _require_dict(value: Any, field: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        msg = f"export bundle field {field!r} must be an object"
        raise ValueError(msg)
    return cast("dict[str, Any]", value)


# Each row's fields in a bundle, both ways. A value's bytes are not among them: version 1
# holds them as base64, version 2 beside the fields.


def _checkpoint_fields(c: ExportedCheckpoint) -> dict[str, Any]:
    return {
        "checkpoint_ns": c.checkpoint_ns,
        "checkpoint_id": c.checkpoint_id,
        "parent_checkpoint_id": c.parent_checkpoint_id,
        "type": c.type,
        "checkpoint": c.checkpoint,
        "metadata": c.metadata,
    }


def _blob_fields(b: ExportedBlob) -> dict[str, Any]:
    return {
        "checkpoint_ns": b.checkpoint_ns,
        "channel": b.channel,
        "version": b.version,
        "type": b.type,
    }


def _write_fields(w: ExportedWrite) -> dict[str, Any]:
    return {
        "checkpoint_ns": w.checkpoint_ns,
        "checkpoint_id": w.checkpoint_id,
        "task_id": w.task_id,
        "task_path": w.task_path,
        "idx": w.idx,
        "channel": w.channel,
        "type": w.type,
    }


def _parse_checkpoint(d: Mapping[str, Any]) -> ExportedCheckpoint:
    return ExportedCheckpoint(
        checkpoint_ns=_require_str(d.get("checkpoint_ns"), "checkpoint_ns"),
        checkpoint_id=_require_str(d.get("checkpoint_id"), "checkpoint_id"),
        parent_checkpoint_id=_require_opt_str(
            d.get("parent_checkpoint_id"), "parent_checkpoint_id"
        ),
        type=_require_opt_str(d.get("type"), "type"),
        checkpoint=_require_dict(d.get("checkpoint"), "checkpoint"),
        metadata=_require_dict(d.get("metadata"), "metadata"),
    )


def _parse_blob(d: Mapping[str, Any], blob: bytes | None) -> ExportedBlob:
    return ExportedBlob(
        checkpoint_ns=_require_str(d.get("checkpoint_ns"), "checkpoint_ns"),
        channel=_require_str(d.get("channel"), "channel"),
        version=_require_str(d.get("version"), "version"),
        type=_require_str(d.get("type"), "type"),
        blob=blob,
    )


def _parse_write(d: Mapping[str, Any], blob: bytes) -> ExportedWrite:
    idx = d.get("idx")
    if type(idx) is not int:
        msg = "export bundle field 'writes[].idx' must be an int"
        raise ValueError(msg)
    return ExportedWrite(
        checkpoint_ns=_require_str(d.get("checkpoint_ns"), "checkpoint_ns"),
        checkpoint_id=_require_str(d.get("checkpoint_id"), "checkpoint_id"),
        task_id=_require_str(d.get("task_id"), "task_id"),
        task_path=_require_str(d.get("task_path"), "task_path"),
        idx=idx,
        channel=_require_str(d.get("channel"), "channel"),
        type=_require_opt_str(d.get("type"), "type"),
        blob=blob,
    )


@dataclass(frozen=True, slots=True)
class ThreadExport:
    """A self-contained, plain-format snapshot of one thread's checkpoints, blobs, and writes.

    Every blob and pending write has been resolved out of this saver's `opc:*` patch and
    compression encodings into plain `langgraph-checkpoint-postgres` bytes, so the bundle
    is portable across databases and does not require the application's serde classes to
    export or import.
    """

    format_version: int
    """Bundle schema version (currently `1`)."""
    thread_id: str
    """The exported thread's original ID."""
    checkpoints: tuple[ExportedCheckpoint, ...]
    """Exported rows from `checkpoints`."""
    blobs: tuple[ExportedBlob, ...]
    """Exported rows from `checkpoint_blobs` (plain serde bytes)."""
    writes: tuple[ExportedWrite, ...]
    """Exported rows from `checkpoint_writes` (plain serde bytes)."""

    def to_bytes(self) -> bytes:
        """Serialize this bundle to gzipped JSON (with base64-encoded binary blobs)."""
        payload = {
            "format_version": self.format_version,
            "thread_id": self.thread_id,
            "checkpoints": [_checkpoint_fields(c) for c in self.checkpoints],
            "blobs": [
                {**_blob_fields(b), "blob": _b64_encode(b.blob)} for b in self.blobs
            ],
            "writes": [
                {**_write_fields(w), "blob": _b64_encode(w.blob)} for w in self.writes
            ],
        }
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        # level 9, the default, takes 1.2 to 2.3 times as long for at most 1 % less
        return gzip.compress(data, compresslevel=6)

    @classmethod
    def from_bytes(cls, data: bytes) -> ThreadExport:
        """Deserialize a bundle produced by [`to_bytes`][open_postgres_checkpointer.ext.ThreadExport.to_bytes].

        Raises:
            ValueError: `data` is not valid gzipped JSON, lacks required fields, or uses an
                unsupported `format_version`.
        """
        try:
            raw = gzip.decompress(data)
            parsed = json.loads(raw.decode("utf-8"))
        # gzip raises EOFError for a cut stream and zlib.error for a damaged one
        # and json RecursionError for deep nesting
        except (OSError, EOFError, zlib.error, RecursionError, ValueError) as e:
            msg = f"invalid ThreadExport bundle: {e}"
            raise ValueError(msg) from e
        obj = _require_dict(parsed, "root")
        version = obj.get("format_version")
        if type(version) is not int or version != EXPORT_FORMAT_VERSION:
            msg = (
                f"unsupported ThreadExport format_version {version!r}; "
                + f"expected {EXPORT_FORMAT_VERSION}"
            )
            raise ValueError(msg)
        thread_id = _require_str(obj.get("thread_id"), "thread_id")
        raw_cps = obj.get("checkpoints")
        raw_blobs = obj.get("blobs")
        raw_writes = obj.get("writes")
        if (
            not isinstance(raw_cps, list)
            or not isinstance(raw_blobs, list)
            or not isinstance(raw_writes, list)
        ):
            msg = "export bundle checkpoints, blobs, and writes must be lists"
            raise ValueError(msg)

        checkpoints = [
            _parse_checkpoint(_require_dict(item, "checkpoints[]"))
            for item in cast("list[Any]", raw_cps)
        ]
        blobs: list[ExportedBlob] = []
        for item in cast("list[Any]", raw_blobs):
            d = _require_dict(item, "blobs[]")
            raw_blob = d.get("blob")
            blobs.append(
                _parse_blob(
                    d,
                    None if raw_blob is None else _b64_decode(raw_blob, "blobs[].blob"),
                )
            )
        writes: list[ExportedWrite] = []
        for item in cast("list[Any]", raw_writes):
            d = _require_dict(item, "writes[]")
            writes.append(_parse_write(d, _b64_decode(d.get("blob"), "writes[].blob")))

        return cls(
            format_version=version,
            thread_id=thread_id,
            checkpoints=tuple(checkpoints),
            blobs=tuple(blobs),
            writes=tuple(writes),
        )


def _checkpoint_row(row: DictRow) -> ExportedCheckpoint:
    return ExportedCheckpoint(
        checkpoint_ns=row["checkpoint_ns"],
        checkpoint_id=row["checkpoint_id"],
        parent_checkpoint_id=row["parent_checkpoint_id"],
        type=row["type"],
        checkpoint=row["checkpoint"],
        metadata=row["metadata"],
    )


def _write_row(thread_id: str, row: DictRow) -> ExportedWrite:
    """One pending write, decompressed when this saver stored it compressed."""
    typ: str | None = row["type"]
    blob: bytes = row["blob"]
    if typ is not None and typ.startswith(_patch.OUR_PREFIX):
        where = (
            f"pending write (thread_id={thread_id!r}, "
            + f"checkpoint_ns={row['checkpoint_ns']!r}, "
            + f"checkpoint_id={row['checkpoint_id']!r}, "
            + f"task_id={row['task_id']!r}, idx={row['idx']!r})"
        )
        typ, blob = _patch.decode(typ, blob, None, where)
    return ExportedWrite(
        checkpoint_ns=row["checkpoint_ns"],
        checkpoint_id=row["checkpoint_id"],
        task_id=row["task_id"],
        task_path=row["task_path"],
        idx=row["idx"],
        channel=row["channel"],
        type=typ,
        blob=blob,
    )


def _plain_blobs(
    thread_id: str,
    batch: Sequence[DictRow],
    rows: Mapping[tuple[Any, ...], DictRow],
) -> Iterator[ExportedBlob]:
    """Decode a batch of stored values. Values that follow each other on one base share
    its decoded bytes, which go before the next base's are built."""
    for (ns, channel, base_version), group in groupby(
        batch, key=lambda r: (r["checkpoint_ns"], r["channel"], r["base_version"])
    ):
        versions = [r["version"] for r in group]
        encoded: dict[_patch.Key, _patch.Encoded] = {}
        if (base := rows.get((ns, channel, base_version))) is not None:
            encoded[thread_id, ns, channel, base_version] = _patch.Encoded(
                base["type"], base["blob"] or b"", None
            )
        for version in versions:
            row = rows[ns, channel, version]
            encoded[thread_id, ns, channel, version] = _patch.Encoded(
                row["type"], row["blob"] or b"", base_version
            )
        stored = _patch.Stored(encoded)
        for version in versions:
            row = rows[ns, channel, version]
            if row["blob"] is None:
                yield ExportedBlob(ns, channel, version, row["type"], None)
                continue
            typ, raw = stored.raw((thread_id, ns, channel, version))
            yield ExportedBlob(ns, channel, version, typ, raw)


#: What is wrong with a stored row, and why, for ``_refuse_row``.
_NOT_FOUND: Final = (
    "is not found by its key",
    "it is lost, or an index of its table is damaged, which REINDEX repairs",
)
_SECOND_ROW: Final = (
    "has the key of another row",
    "the primary key is damaged. Delete one of them, then REINDEX the table",
)


def _refuse_row(
    thread_id: str, columns: Sequence[str], row: DictRow, fault: tuple[str, str]
) -> NoReturn:
    what, cause = fault
    where = ", ".join(f"{c}={row[c]!r}" for c in columns)
    msg = f"a stored row of thread {thread_id!r} {what} ({where}): {cause}"
    raise PatchError(msg)


def _build_export(
    thread_id: str,
    cp_rows: Sequence[DictRow],
    blob_keys: Sequence[DictRow],
    blob_rows: Sequence[DictRow],
    write_rows: Sequence[DictRow],
) -> ThreadExport:
    """Decode all `opc:*` blobs and writes into plain upstream bytes, off the event loop."""
    stored = {(r["checkpoint_ns"], r["channel"], r["version"]): r for r in blob_rows}
    for key in blob_keys:
        if (key["checkpoint_ns"], key["channel"], key["version"]) not in stored:
            _refuse_row(
                thread_id, ("checkpoint_ns", "channel", "version"), key, _NOT_FOUND
            )
    return ThreadExport(
        format_version=EXPORT_FORMAT_VERSION,
        thread_id=thread_id,
        checkpoints=tuple(map(_checkpoint_row, cp_rows)),
        blobs=tuple(_plain_blobs(thread_id, blob_rows, stored)),
        writes=tuple(_write_row(thread_id, r) for r in write_rows),
    )


async def aexport_thread(
    saver: AsyncOpenPostgresCheckpointer,
    thread_id: str,
) -> ThreadExport | None:
    """Export one thread as a portable, plain-format [`ThreadExport`][open_postgres_checkpointer.ext.ThreadExport].

    Reads one `REPEATABLE READ` snapshot of `thread_id` and resolves all `opc:*` patches,
    compressed blobs, and compressed pending writes back to plain serde bytes on a worker
    thread, not the saver's codec thread, so concurrent puts are not held up (never
    deserializing user Python objects, so no serde allowlist is required).
    Returns `None` when `thread_id` has no rows in `checkpoints`, `checkpoint_blobs`, or
    `checkpoint_writes`.

    Raises:
        PatchError: a value or pending write does not decode, or a patch's value is gone
            that a checkpoint still names.
    """
    tid = str(thread_id)
    params = {"thread_id": tid}
    async with (
        saver._connection() as conn,  # pyright: ignore[reportPrivateUsage]
        conn.transaction(),
        conn.cursor(binary=True, row_factory=dict_row) as cur,
    ):
        await cur.execute(_core_sql.SNAPSHOT_SQL)
        await cur.execute(_ext_sql.EXPORT_CHECKPOINTS_SQL, params)
        cp_rows = await cur.fetchall()
        await cur.execute(_ext_sql.EXPORT_BLOBS_SQL, params)
        blob_rows = await cur.fetchall()
        # as the stream does: a patch row left without its value tells that one is lost
        await cur.execute(_ext_sql.STREAM_BLOB_KEYS_SQL, params)
        blob_keys = await cur.fetchall()
        await cur.execute(_ext_sql.EXPORT_WRITES_SQL, params)
        write_rows = await cur.fetchall()
    if not (cp_rows or blob_rows or write_rows):
        return None
    # Not the saver's single codec thread: a whole thread's decode would hold up every
    # concurrent put and read.
    return await asyncio.to_thread(
        lambda: _build_export(tid, cp_rows, blob_keys, blob_rows, write_rows)
    )


def export_thread(
    saver: OpenPostgresCheckpointer,
    thread_id: str,
) -> ThreadExport | None:
    """[`aexport_thread`][open_postgres_checkpointer.ext.aexport_thread] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aexport_thread(saver._saver, thread_id)  # pyright: ignore[reportPrivateUsage]
    )


def _check_checkpoint(c: ExportedCheckpoint) -> None:
    # reads build the config from the row's id and return the checkpoint's own
    if c.checkpoint.get("id") != c.checkpoint_id:
        msg = (
            f"export bundle checkpoint ({c.checkpoint_ns!r}, {c.checkpoint_id!r}) "
            + f"holds a checkpoint with id {c.checkpoint.get('id')!r}"
        )
        raise ValueError(msg)


#: The largest value an import sends: Postgres closes the connection on a message of 1 GiB
#: or more, and 4 KiB leaves room for the row's other columns.
_VALUE_LIMIT: Final = (1 << 30) - 4096


def _refuse_size(row: str, size: int) -> NoReturn:
    msg = (
        f"export bundle {row} holds a value of {size} bytes; Postgres takes "
        + f"less than 1 GiB in one statement, so at most {_VALUE_LIMIT} here"
    )
    raise ValueError(msg)


def _check_value(row: str, typ: str | None, value: bytes | None) -> None:
    if typ is not None and typ.startswith(_patch.OUR_PREFIX):
        msg = f"export bundle {row} holds non-portable encoding {typ!r}"
        raise ValueError(msg)
    if value is not None and len(value) > _VALUE_LIMIT:
        _refuse_size(row, len(value))


def _blob_name(b: ExportedBlob) -> str:
    return f"blob ({b.checkpoint_ns!r}, {b.channel!r}, {b.version!r})"


def _write_name(w: ExportedWrite) -> str:
    return f"write ({w.checkpoint_ns!r}, {w.checkpoint_id!r}, {w.task_id!r}, {w.idx})"


def _check_blob(b: ExportedBlob) -> None:
    _check_value(_blob_name(b), b.type, b.blob)


def _check_write(w: ExportedWrite) -> None:
    _check_value(_write_name(w), w.type, w.blob)


_Row = TypeVar("_Row", ExportedCheckpoint, ExportedBlob, ExportedWrite)


def _statements(rows: Sequence[_Row]) -> Iterator[list[_Row]]:
    """``rows`` in order, as many at a time as one statement carries: ``_STREAM_BATCH_BYTES``
    of values and JSON, which one larger row exceeds alone, and ``_STREAM_KEYS`` rows,
    which bounds the keys."""
    batch: list[_Row] = []
    held = 0
    for row in rows:
        if isinstance(row, ExportedCheckpoint):
            # default: the connection's own JSON adapters may take more types than json's
            size = len(json.dumps((row.checkpoint, row.metadata), default=str))
        else:
            size = len(row.blob or b"")
        if batch and (len(batch) == _STREAM_KEYS or held + size > _STREAM_BATCH_BYTES):
            yield batch
            batch, held = [], 0
        batch.append(row)
        held += size
    if batch:
        yield batch


class _Import:
    """The open transaction of one import: inserts rows under the target thread."""

    def __init__(self, cur: AsyncCursor[TupleRow], target: str) -> None:
        self._cur = cur
        self._target = target
        self.rows = 0

    async def insert(
        self,
        checkpoints: Sequence[ExportedCheckpoint],
        blobs: Sequence[ExportedBlob],
        writes: Sequence[ExportedWrite],
    ) -> None:
        """Insert the rows, table by table, in the statements ``_statements`` cuts."""
        self.rows += len(checkpoints) + len(blobs) + len(writes)
        for cps in _statements(checkpoints):
            await self._cur.execute(
                _ext_sql.IMPORT_CHECKPOINTS_SQL,
                {
                    "target": self._target,
                    "nss": [c.checkpoint_ns for c in cps],
                    "ids": [c.checkpoint_id for c in cps],
                    "parents": [c.parent_checkpoint_id for c in cps],
                    "types": [c.type for c in cps],
                    "checkpoints": [Jsonb(c.checkpoint) for c in cps],
                    "metadatas": [Jsonb(c.metadata) for c in cps],
                },
            )
        for values in _statements(blobs):
            await self._cur.execute(
                _ext_sql.IMPORT_BLOBS_SQL,
                {
                    "target": self._target,
                    "nss": [b.checkpoint_ns for b in values],
                    "channels": [b.channel for b in values],
                    "versions": [b.version for b in values],
                    "types": [b.type for b in values],
                    "blobs": [b.blob for b in values],
                },
            )
        for pending in _statements(writes):
            await self._cur.execute(
                _ext_sql.IMPORT_WRITES_SQL,
                {
                    "target": self._target,
                    "nss": [w.checkpoint_ns for w in pending],
                    "ids": [w.checkpoint_id for w in pending],
                    "task_ids": [w.task_id for w in pending],
                    "task_paths": [w.task_path for w in pending],
                    "idxs": [Int4(w.idx) for w in pending],
                    "channels": [w.channel for w in pending],
                    "types": [w.type for w in pending],
                    "blobs": [w.blob for w in pending],
                },
            )


@asynccontextmanager
async def _import_transaction(
    saver: AsyncOpenPostgresCheckpointer, target: str, operation: str
) -> AsyncGenerator[_Import]:
    """One transaction that imports into ``target``, refused when it has rows.

    Holds the lock `acopy_thread` takes on its target. After the block, it gives the
    thread a fresh head row and counts its rows: a put that committed during the import
    shows as a row too many. A block that inserted nothing leaves no head row.
    """
    raised: Rollback | None = None
    raced_msg = (
        f"thread {target!r} was written to during the import, or the bundle repeats a "
        + f"row key; {operation} wrote nothing"
    )
    async with saver._connection() as conn:  # pyright: ignore[reportPrivateUsage]
        try:
            async with (
                _connection.read_committed(conn),
                conn.cursor(row_factory=tuple_row) as cur,
            ):
                await cur.execute(_core_sql.COPY_LOCK_SQL, {"target": target})
                await cur.execute(_core_sql.COPY_TARGET_ROWS_SQL, {"target": target})
                (existing,) = cast("tuple[int]", await cur.fetchone())
                if existing > 0:
                    msg = f"thread {target!r} already exists; {operation} wrote nothing"
                    raise ValueError(msg)
                rows = _Import(cur, target)
                try:
                    yield rows
                except Rollback as e:
                    raised = e
                    raise
                if rows.rows == 0:
                    return  # before IMPORT_HEAD_SQL, which would add a head row
                await cur.execute(_ext_sql.IMPORT_HEAD_SQL, {"target": target})
                await cur.execute(_core_sql.COPY_TARGET_ROWS_SQL, {"target": target})
                (total_rows,) = cast("tuple[int]", await cur.fetchone())
                if total_rows != rows.rows:
                    raise ValueError(raced_msg)
        except UniqueViolation as e:
            raise ValueError(raced_msg) from e
    if raised is not None:  # the caller's, which the transaction took for its own
        raise raised


async def aimport_thread(
    saver: AsyncOpenPostgresCheckpointer,
    bundle: ThreadExport,
    *,
    target_thread_id: str | None = None,
) -> str:
    """Import a [`ThreadExport`][open_postgres_checkpointer.ext.ThreadExport] into an unoccupied thread.

    Inserts plain `langgraph-checkpoint-postgres` rows (works even after `rehydrate` has
    turned patching off) in one transaction under the same target lock `acopy_thread`
    uses, and creates a fresh `opc_thread_head` row at the newest root checkpoint under a
    new generation. The rows go in about 8 MiB at a time, so the thread may be larger than
    the 1 GiB Postgres takes in one statement. Returns the imported thread ID.

    Import the bundle only from a trusted source. Each checkpoint's own `id` is checked
    against its row, and nothing else about the bundle's content is: the blob and write
    `type` tags and payloads are stored as given and reach the application's serde on the
    next read, and a bundle with rows removed imports as a thread with those values
    missing (a channel with no stored value, a write with no checkpoint and a parent that
    is gone are all rows this saver itself writes, so none is refused).

    Args:
        saver: Destination checkpointer.
        bundle: Exported thread bundle from `aexport_thread` or `ThreadExport.from_bytes`.
        target_thread_id: Destination thread ID (defaults to `bundle.thread_id`).

    Raises:
        ValueError: `bundle.format_version` is unsupported, `bundle` contains `opc:*`
            encodings or a value that alone fills the 1 GiB Postgres takes in one
            statement, a checkpoint's `id` differs from its row's `checkpoint_id`, a row
            key repeats, or the destination thread already has rows or is written to
            during the import. Nothing is written.
    """
    if bundle.format_version != EXPORT_FORMAT_VERSION:
        msg = (
            f"unsupported ThreadExport format_version {bundle.format_version!r}; "
            + f"expected {EXPORT_FORMAT_VERSION}"
        )
        raise ValueError(msg)
    for c in bundle.checkpoints:
        _check_checkpoint(c)
    for b in bundle.blobs:
        _check_blob(b)
    for w in bundle.writes:
        _check_write(w)

    dest = bundle.thread_id if target_thread_id is None else str(target_thread_id)
    async with _import_transaction(saver, dest, "import_thread") as target:
        await target.insert(bundle.checkpoints, bundle.blobs, bundle.writes)
    return dest


def import_thread(
    saver: OpenPostgresCheckpointer,
    bundle: ThreadExport,
    *,
    target_thread_id: str | None = None,
) -> str:
    """[`aimport_thread`][open_postgres_checkpointer.ext.aimport_thread] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aimport_thread(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            bundle,
            target_thread_id=target_thread_id,
        )
    )


# ── bundle version 2: a stream ──────────────────────────────────────────────────────────
#
# One zstd frame, with a content checksum, holding records. A record is a 4-byte
# big-endian length, that many bytes of JSON (the header, an object with a "kind"), and,
# when the header has a "size", that many bytes of value, as they are in upstream's
# tables. In order:
#
#   thread       format_version (2) and thread_id
#   checkpoint   a `checkpoints` row's fields
#   blob         a `checkpoint_blobs` row's fields; "size" is null for a NULL value
#   write        a `checkpoint_writes` row's fields
#   end          the number of checkpoints, blobs and writes; nothing follows it
#
# Values are not base64, so a value that repeats most of an earlier one costs only what
# changed, as long as the earlier one is still in the compressor's window.

_STREAM_FORMAT_VERSION: Final = 2
#: What an export reads and an import inserts at a time, in bytes of rows. One row larger
#: than this still goes, alone.
_STREAM_BATCH_BYTES: Final = 8 * 1024 * 1024
#: The largest chunk an export yields.
_STREAM_CHUNK_BYTES: Final = 64 * 1024
#: Keys an export's cursors fetch at a time, and the most rows it reads, or an import
#: inserts, at a time.
_STREAM_KEYS: Final = 500
#: The compressor's window, 64 MiB, which both sides hold in memory. A channel's versions
#: collapse only while the window is larger than one version. Above 27, `zstd -d` needs an
#: extra flag.
_STREAM_WINDOW_LOG: Final = 26
_STREAM_OPTIONS: Final[dict[int, int]] = {
    zstd.CompressionParameter.compression_level: 3,
    zstd.CompressionParameter.window_log: _STREAM_WINDOW_LOG,
    zstd.CompressionParameter.enable_long_distance_matching: 1,
    zstd.CompressionParameter.checksum_flag: 1,
}
_RECORD_LENGTH: Final = struct.Struct(">I")
#: The longest header an import reads: a checkpoint's is its whole row, which goes to
#: Postgres in one statement too.
_HEADER_LIMIT: Final = _VALUE_LIMIT
_GZIP_MAGIC: Final = 0x1F  # version 1 bundles start with it, zstd frames never do

_ExportedRow = ExportedCheckpoint | ExportedBlob | ExportedWrite


class _StreamWriter:
    """Compresses rows into a version 2 bundle. Used by one thread at a time."""

    def __init__(self, thread_id: str) -> None:
        self._thread_id = thread_id
        self._zstd = zstd.ZstdCompressor(options=_STREAM_OPTIONS)
        self._counts = {"checkpoints": 0, "blobs": 0, "writes": 0}
        self._fed = 0  # bytes compressed so far

    def _record(self, header: dict[str, Any], value: bytes | None = None) -> bytes:
        text = json.dumps(header, separators=(",", ":")).encode()
        self._fed += len(text) + len(value or b"")
        out = self._zstd.compress(_RECORD_LENGTH.pack(len(text)) + text)
        return out + self._zstd.compress(value) if value else out

    def _row(self, row: _ExportedRow) -> bytes:
        if isinstance(row, ExportedCheckpoint):
            self._counts["checkpoints"] += 1
            return self._record({"kind": "checkpoint", **_checkpoint_fields(row)})
        if isinstance(row, ExportedBlob):
            self._counts["blobs"] += 1
            fields = {"kind": "blob", **_blob_fields(row)}
        else:
            self._counts["writes"] += 1
            fields = {"kind": "write", **_write_fields(row)}
        size = None if row.blob is None else len(row.blob)
        return self._record({**fields, "size": size}, row.blob)

    def feed(self, rows: Iterator[_ExportedRow]) -> tuple[bytes, bool]:
        """The next batch of ``rows``, compressed, and whether ``rows`` may hold more. A
        few stored bytes can decode to many, so the bytes that count are the decoded ones:
        they bound the output and how long one call runs."""
        out: list[bytes] = []
        if not any(self._counts.values()):
            out.append(
                self._record(
                    {
                        "kind": "thread",
                        "format_version": _STREAM_FORMAT_VERSION,
                        "thread_id": self._thread_id,
                    }
                )
            )
        stop = self._fed + _STREAM_BATCH_BYTES
        for row in rows:
            out.append(self._row(row))
            if self._fed >= stop:
                return b"".join(out), True
        return b"".join(out), False

    def finish(self) -> bytes:
        """The end record and the frame's last block; nothing when no row was fed."""
        if not any(self._counts.values()):
            return b""
        return self._record({"kind": "end", **self._counts}) + self._zstd.flush()


class _KeyedTable(Protocol):
    """What reading a table by batches of keys needs; ``integrity`` has its own."""

    @property
    def keys_sql(self) -> LiteralString: ...
    @property
    def rows_sql(self) -> LiteralString: ...
    @property
    def key(self) -> tuple[str, ...]: ...


class _StreamTable(NamedTuple):
    """How the export reads one table."""

    keys_sql: LiteralString
    """Every row's ``key`` columns and ``stored`` size, in the bundle's order."""
    rows_sql: LiteralString
    """The rows at the keys given as one array per ``key`` column."""
    key: tuple[str, ...]
    decode: Callable[
        [str, Sequence[DictRow], Mapping[tuple[Any, ...], DictRow]],
        Iterator[_ExportedRow],
    ]
    """A batch's rows as plain ones, one at a time: the thread, the batch's key rows, and
    each fetched row by key, in the batch's order."""


def _plain_checkpoints(
    _thread_id: str,
    _batch: Sequence[DictRow],
    rows: Mapping[tuple[Any, ...], DictRow],
) -> Iterator[ExportedCheckpoint]:
    return map(_checkpoint_row, rows.values())


def _plain_writes(
    thread_id: str,
    _batch: Sequence[DictRow],
    rows: Mapping[tuple[Any, ...], DictRow],
) -> Iterator[ExportedWrite]:
    return (_write_row(thread_id, r) for r in rows.values())


_STREAM_TABLES: Final = (
    _StreamTable(
        _ext_sql.STREAM_CHECKPOINT_KEYS_SQL,
        _ext_sql.STREAM_CHECKPOINTS_SQL,
        ("checkpoint_ns", "checkpoint_id"),
        _plain_checkpoints,
    ),
    _StreamTable(
        _ext_sql.STREAM_BLOB_KEYS_SQL,
        _ext_sql.STREAM_BLOBS_SQL,
        ("checkpoint_ns", "channel", "version"),
        _plain_blobs,
    ),
    _StreamTable(
        _ext_sql.STREAM_WRITE_KEYS_SQL,
        _ext_sql.STREAM_WRITES_SQL,
        ("checkpoint_ns", "checkpoint_id", "task_id", "idx"),
        _plain_writes,
    ),
)


def _base_key(row: DictRow) -> tuple[str, str, str] | None:
    """The key of the full copy a key row's patch needs; ``None`` when it is no patch."""
    base_version = row.get("base_version")
    if base_version is None:
        return None
    return row["checkpoint_ns"], row["channel"], base_version


def _key(table: _KeyedTable, row: DictRow) -> tuple[Any, ...]:
    return tuple(row[c] for c in table.key)


async def _key_batches(
    conn: AsyncConnection[Any], table: _KeyedTable, thread_id: str
) -> AsyncGenerator[list[DictRow]]:
    """The table's key rows, in batches of at most ``_STREAM_KEYS`` whose rows, with each
    base their patches name counted once, fit ``_STREAM_BATCH_BYTES`` as stored."""
    async with conn.cursor(name="opc_export_keys", row_factory=dict_row) as keys:
        keys.itersize = _STREAM_KEYS
        await keys.execute(table.keys_sql, {"thread_id": thread_id})
        batch: list[DictRow] = []
        bases: set[tuple[str, str, str] | None] = set()
        held = 0
        async for row in keys:
            base = _base_key(row)
            alone: int = row["stored"] + row.get("base_stored", 0)
            cost: int = row["stored"] if base in bases else alone
            if batch and (
                len(batch) == _STREAM_KEYS or held + cost > _STREAM_BATCH_BYTES
            ):
                yield batch
                batch, held, cost = [], 0, alone
                bases.clear()
            batch.append(row)
            held += cost
            bases.add(base)
        if batch:
            yield batch


async def _fetch_batch(
    cur: AsyncCursor[DictRow],
    table: _KeyedTable,
    thread_id: str,
    batch: Sequence[DictRow],
) -> dict[tuple[Any, ...], DictRow]:
    """The batch's rows, and after them the bases its patches name, by key."""
    wanted = dict.fromkeys(_key(table, r) for r in batch)
    wanted |= dict.fromkeys(base for r in batch if (base := _base_key(r)) is not None)
    columns = zip(*wanted, strict=True)
    await cur.execute(
        table.rows_sql,
        {
            "thread_id": thread_id,
            **{c: list(v) for c, v in zip(table.key, columns, strict=True)},
        },
    )
    found = {_key(table, r): r for r in await cur.fetchall()}
    return {key: found[key] for key in wanted if key in found}


async def _whole_batches(
    conn: AsyncConnection[Any],
    cur: AsyncCursor[DictRow],
    table: _KeyedTable,
    thread_id: str,
) -> AsyncGenerator[tuple[list[DictRow], dict[tuple[Any, ...], DictRow]]]:
    """Each of ``_key_batches`` with its ``_fetch_batch``, refusing a key without a row and a
    second row of one key. Both reads are of one snapshot, so such a thread is damaged, and
    a bundle or a digest of what they found would pass for whole."""
    last: tuple[Any, ...] | None = None
    # closed here, not by the garbage collector: its cursor must be gone before the
    # connection is back in the pool
    async with aclosing(_key_batches(conn, table, thread_id)) as batches:
        async for batch in batches:
            rows = await _fetch_batch(cur, table, thread_id, batch)
            for row in batch:
                key = _key(table, row)
                if key not in rows:
                    _refuse_row(thread_id, table.key, row, _NOT_FOUND)
                if key == last:
                    _refuse_row(thread_id, table.key, row, _SECOND_ROW)
                last = key
            yield batch, rows


async def aexport_thread_stream(
    saver: AsyncOpenPostgresCheckpointer,
    thread_id: str,
) -> AsyncGenerator[bytes]:
    """Export one thread as a version 2 bundle: chunks of bytes, in bounded memory.

    The bundle holds what [`aexport_thread`][open_postgres_checkpointer.ext.aexport_thread]
    exports, plain serde bytes with every `opc:*` encoding resolved, compressed as one
    stream, so the versions of a growing channel cost about what each one added. Write the
    chunks to a file or a socket, or pass them straight to
    [`aimport_thread_stream`][open_postgres_checkpointer.ext.aimport_thread_stream] on
    another saver. Yields nothing when `thread_id` has no rows.

    Memory does not grow with the thread's length, as `ThreadExport`'s does: it is the
    compressor's 64 MiB window, about 8 MiB of rows, and the thread's largest value with
    its patch base.

    One pooled connection and its `REPEATABLE READ` snapshot stay open until the last
    chunk is taken, so a slow consumer keeps both, and vacuum cannot remove rows deleted
    meanwhile. An iterator you stop early gives them back when it is closed: wrap it in
    `contextlib.aclosing`, or the event loop closes it only once it is garbage-collected.

    An error part way leaves the chunks taken so far without an end record, which import
    refuses.

    Args:
        saver: Checkpointer whose database to export from.
        thread_id: Thread ID to export.

    Raises:
        PatchError: a value or pending write does not decode, a patch's value is gone that
            a checkpoint still names, or a damaged index shows: a row found in the thread is
            not found by its key, or two rows have one key. A row that a damaged index hides
            from both reads is left out without an error.
    """
    tid = str(thread_id)
    writer = _StreamWriter(tid)
    async with (
        saver._connection() as conn,  # pyright: ignore[reportPrivateUsage]
        conn.transaction(),
        conn.cursor(binary=True, row_factory=dict_row) as cur,
    ):
        await cur.execute(_core_sql.SNAPSHOT_SQL)
        for table in _STREAM_TABLES:
            async with aclosing(_whole_batches(conn, cur, table, tid)) as batches:
                async for batch, fetched in batches:
                    rows = table.decode(tid, batch, fetched)
                    more = True
                    while more:
                        # a worker thread, as in aexport_thread
                        out, more = await asyncio.to_thread(writer.feed, rows)
                        for i in range(0, len(out), _STREAM_CHUNK_BYTES):
                            yield out[i : i + _STREAM_CHUNK_BYTES]
    if last := await asyncio.to_thread(writer.finish):
        yield last


def export_thread_stream(
    saver: OpenPostgresCheckpointer,
    thread_id: str,
) -> Iterator[bytes]:
    """[`aexport_thread_stream`][open_postgres_checkpointer.ext.aexport_thread_stream] for the sync saver.

    Closing the iterator, or leaving a `for` loop over it early, gives the connection back.
    """
    return saver._iterate(  # pyright: ignore[reportPrivateUsage]
        aexport_thread_stream(saver._saver, thread_id)  # pyright: ignore[reportPrivateUsage]
    )


class _StreamReader:
    """Reads a version 2 bundle back into checked rows. Used by one thread at a time.

    Every way the bytes can be wrong raises ``ValueError``.
    """

    def __init__(self) -> None:
        self._zstd = zstd.ZstdDecompressor(
            options={zstd.DecompressionParameter.window_log_max: _STREAM_WINDOW_LOG}
        )
        self._data = bytearray()  # decompressed, not yet a whole record
        self._header: dict[str, Any] | None = None  # read, its value not whole yet
        self._thread_id: str | None = None
        self._counts = {"checkpoints": 0, "blobs": 0, "writes": 0}
        self._ended = False
        self._rows: list[_ExportedRow] = []
        self._held = 0  # bytes of records behind self._rows

    @property
    def thread_id(self) -> str:
        """The exported thread's ID, once the first batch of rows is out."""
        assert self._thread_id is not None  # noqa: S101 -- finish() refuses a stream without it
        return self._thread_id

    @property
    def row_count(self) -> int:
        return sum(self._counts.values())

    def read(self, chunk: bytes) -> tuple[list[_ExportedRow], bool]:
        """Take ``chunk`` in; returns the rows read once they make a batch, else none, and
        whether to call again with no bytes: a small chunk can decompress to many."""
        if self._zstd.eof and chunk:
            self._refuse("bytes follow it after its end")
        more = not self._zstd.eof
        while more and self._held < _STREAM_BATCH_BYTES:
            try:
                self._data += self._zstd.decompress(chunk, _STREAM_CHUNK_BYTES)
            except zstd.ZstdError as e:
                self._refuse(str(e), e)
            chunk = b""
            if self._zstd.unused_data:
                self._refuse("bytes follow it after its end")
            while (record := self._next_record()) is not None:
                self._take(*record)
            more = not (self._zstd.eof or self._zstd.needs_input)
        return (self._batch() if self._held >= _STREAM_BATCH_BYTES else []), more

    def finish(self) -> list[_ExportedRow]:
        """The rows left once the last chunk is in, if the stream was whole."""
        if not self._zstd.eof:
            self._refuse("it is truncated")
        if not self._ended:
            self._refuse("it has no end record")
        if self._data or self._header is not None:
            self._refuse("a cut record follows it after its end")
        return self._batch()

    def _batch(self) -> list[_ExportedRow]:
        rows, self._rows, self._held = self._rows, [], 0
        return rows

    def _next_record(self) -> tuple[dict[str, Any], bytes | None] | None:
        """The next whole record in ``self._data``, removed from it."""
        if self._header is None:
            if len(self._data) < _RECORD_LENGTH.size:
                return None
            (length,) = _RECORD_LENGTH.unpack_from(self._data)
            # here and for `size`, before the bytes are held: a few can decompress to many
            if length > _HEADER_LIMIT:
                self._refuse(
                    f"a record's header takes {length} bytes, more than {_HEADER_LIMIT}"
                )
            if len(self._data) < _RECORD_LENGTH.size + length:
                return None
            del self._data[: _RECORD_LENGTH.size]
            try:
                parsed = json.loads(self._cut(length))
            # UnicodeDecodeError and JSONDecodeError are ValueErrors
            except (RecursionError, ValueError) as e:
                self._refuse(f"a record's header is not JSON: {e}", e)
            self._header = _require_dict(parsed, "record")
        size = self._header.get("size")
        if size is None:
            value = None
        elif type(size) is not int or size < 0:
            msg = "export bundle field 'size' must be a non-negative int or null"
            raise ValueError(msg)
        elif size > _VALUE_LIMIT:
            self._refuse_value(self._header, size)
        elif len(self._data) < size:
            return None
        else:
            value = self._cut(size)
        header, self._header = self._header, None
        return header, value

    def _refuse_value(self, header: dict[str, Any], size: int) -> NoReturn:
        """Refuse a value by its announced ``size``, naming its row."""
        kind = header.get("kind")
        if kind == "blob":
            _refuse_size(_blob_name(_parse_blob(header, None)), size)
        if kind == "write":
            _refuse_size(_write_name(_parse_write(header, b"")), size)
        self._refuse(f"a {kind!r} record has a value of {size} bytes")

    def _cut(self, length: int) -> bytes:
        """The first ``length`` bytes of ``self._data``, removed from it."""
        with memoryview(self._data) as view, view[:length] as head:
            out = bytes(head)
        del self._data[:length]
        self._held += length
        return out

    def _take(self, header: dict[str, Any], value: bytes | None) -> None:
        """Check one record and keep its row."""
        if self._ended:
            self._refuse("records follow it after its end")
        kind = header.get("kind")
        if self._thread_id is None:
            if kind != "thread":
                self._refuse("it does not start with a thread record")
            version = header.get("format_version")
            if type(version) is not int or version != _STREAM_FORMAT_VERSION:
                msg = (
                    f"unsupported export bundle format_version {version!r}; "
                    + f"expected {_STREAM_FORMAT_VERSION}"
                )
                raise ValueError(msg)
            self._thread_id = _require_str(header.get("thread_id"), "thread_id")
        elif kind == "checkpoint":
            checkpoint = _parse_checkpoint(header)
            _check_checkpoint(checkpoint)
            self._keep("checkpoints", checkpoint)
        elif kind == "blob":
            blob = _parse_blob(header, value)
            _check_blob(blob)
            self._keep("blobs", blob)
        elif kind == "write":
            if value is None:
                msg = "export bundle field 'size' of a write must be an int"
                raise ValueError(msg)
            write = _parse_write(header, value)
            _check_write(write)
            self._keep("writes", write)
        elif kind == "end":
            told = {name: header.get(name) for name in self._counts}
            if told != self._counts:
                self._refuse(f"its end record counts {told}, it holds {self._counts}")
            self._ended = True
        else:
            self._refuse(f"unknown record {kind!r}")

    def _keep(self, table: str, row: _ExportedRow) -> None:
        self._counts[table] += 1
        self._rows.append(row)

    @staticmethod
    def _refuse(why: str, cause: Exception | None = None) -> NoReturn:
        msg = f"invalid export bundle: {why}"
        raise ValueError(msg) from cause


async def _read_rows(
    reader: _StreamReader, chunks: AsyncIterable[bytes] | Iterable[bytes]
) -> AsyncGenerator[list[_ExportedRow]]:
    """The bundle's rows in batches; the last one only once the whole stream checked out."""

    async def pull() -> AsyncGenerator[bytes]:
        if isinstance(chunks, AsyncIterable):
            async for chunk in chunks:
                yield chunk
            return
        # A file or a generator: it may block, so not on the loop. Nor on one of the loop's
        # own worker threads: a source that is an export needs those to go on, and enough
        # imports would hold them all.
        own_thread = ThreadPoolExecutor(1, thread_name_prefix="opc-import-source")
        run = asyncio.get_running_loop().run_in_executor
        plain = chunks
        context = copy_context()  # what the caller set, as asyncio.to_thread does
        try:
            source = await run(
                own_thread, lambda: context.run(without_stop_iteration, iter, plain)
            )
            while (
                chunk := await run(own_thread, lambda: context.run(next, source, None))
            ) is not None:
                yield chunk
        finally:
            own_thread.shutdown(wait=False)  # a cancelled read may still block it

    first = True
    async with aclosing(pull()) as pulled:
        async for chunk in pulled:
            if first and chunk:
                first = False
                if chunk[0] == _GZIP_MAGIC:
                    msg = (
                        "this is a version 1 bundle; read it with ThreadExport.from_bytes "
                        + "and import it with import_thread"
                    )
                    raise ValueError(msg)
            rest, more = chunk, True
            while more:
                # a worker thread: decompressing must not hold up the event loop
                rows, more = await asyncio.to_thread(reader.read, rest)
                rest = b""
                if rows:
                    yield rows
    if rows := reader.finish():
        yield rows


async def aimport_thread_stream(
    saver: AsyncOpenPostgresCheckpointer,
    chunks: AsyncIterable[bytes] | Iterable[bytes],
    *,
    target_thread_id: str | None = None,
) -> str:
    """Import a version 2 bundle into an unoccupied thread, in bounded memory.

    `chunks` is the bundle's bytes in order, split anywhere: the chunks of
    [`aexport_thread_stream`][open_postgres_checkpointer.ext.aexport_thread_stream], or a
    file read in blocks. A plain iterable is read on a worker thread, since it may block.
    A chunk is held until it is decompressed, so pass blocks and not the whole bundle at
    once. Returns the imported thread ID.

    Does what [`aimport_thread`][open_postgres_checkpointer.ext.aimport_thread] does, in one
    transaction: plain `langgraph-checkpoint-postgres` rows, `acopy_thread`'s lock on the
    target, a fresh head row at the newest root checkpoint. The same trust applies: import
    only from a trusted source, because the values reach the application's serde on the
    next read. Rows go in as they arrive and commit only after the bundle's end record and
    checksum are read, so a truncated or damaged one writes nothing. A bundle smaller than
    one batch (8 MiB) is checked whole before a connection is taken; a larger one holds a
    connection, the transaction and the target's lock while `chunks` is read.

    Args:
        saver: Destination checkpointer.
        chunks: The bundle's bytes, as an async or plain iterable of `bytes`.
        target_thread_id: Destination thread ID (defaults to the exported thread's).

    Raises:
        TypeError: `chunks` is one bytes value, not an iterable of them.
        ValueError: the bundle is truncated, damaged, followed by more bytes, a version 1
            bundle or an unsupported version, holds an `opc:*` encoding, a value that
            alone fills the 1 GiB Postgres takes in one statement, a checkpoint whose
            `id` differs from its row's or a repeated row key; or the destination
            thread already has rows or is written to during the import. Nothing is
            written. Nor is it when `chunks` raises: its error reaches the caller.
    """
    if isinstance(chunks, (bytes, bytearray, memoryview, str)):
        msg = f"chunks must be an iterable of bytes chunks, not {type(chunks).__name__}"
        raise TypeError(msg)
    reader = _StreamReader()
    async with aclosing(_read_rows(reader, chunks)) as batches:
        # before the transaction: the first batch names the thread
        rows = await anext(batches, None)
        dest = reader.thread_id if target_thread_id is None else str(target_thread_id)
        async with _import_transaction(saver, dest, "import_thread_stream") as target:
            while rows is not None:
                await target.insert(
                    [r for r in rows if isinstance(r, ExportedCheckpoint)],
                    [r for r in rows if isinstance(r, ExportedBlob)],
                    [r for r in rows if isinstance(r, ExportedWrite)],
                )
                rows = await anext(batches, None)
    return dest


def import_thread_stream(
    saver: OpenPostgresCheckpointer,
    chunks: Iterable[bytes],
    *,
    target_thread_id: str | None = None,
) -> str:
    """[`aimport_thread_stream`][open_postgres_checkpointer.ext.aimport_thread_stream] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aimport_thread_stream(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            chunks,
            target_thread_id=target_thread_id,
        )
    )
