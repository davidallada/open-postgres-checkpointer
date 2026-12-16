"""Portable thread export and import in plain upstream row format."""

from __future__ import annotations

import asyncio
import base64
import binascii
import gzip
import json
import zlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

from psycopg.errors import UniqueViolation
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb
from psycopg.types.numeric import Int4

from open_postgres_checkpointer import _patch
from open_postgres_checkpointer import _sql as _core_sql
from open_postgres_checkpointer.ext import _sql as _ext_sql

if TYPE_CHECKING:
    from collections.abc import Sequence

    from psycopg.rows import DictRow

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
            "checkpoints": [
                {
                    "checkpoint_ns": c.checkpoint_ns,
                    "checkpoint_id": c.checkpoint_id,
                    "parent_checkpoint_id": c.parent_checkpoint_id,
                    "type": c.type,
                    "checkpoint": c.checkpoint,
                    "metadata": c.metadata,
                }
                for c in self.checkpoints
            ],
            "blobs": [
                {
                    "checkpoint_ns": b.checkpoint_ns,
                    "channel": b.channel,
                    "version": b.version,
                    "type": b.type,
                    "blob": _b64_encode(b.blob),
                }
                for b in self.blobs
            ],
            "writes": [
                {
                    "checkpoint_ns": w.checkpoint_ns,
                    "checkpoint_id": w.checkpoint_id,
                    "task_id": w.task_id,
                    "task_path": w.task_path,
                    "idx": w.idx,
                    "channel": w.channel,
                    "type": w.type,
                    "blob": _b64_encode(w.blob),
                }
                for w in self.writes
            ],
        }
        return gzip.compress(json.dumps(payload, separators=(",", ":")).encode("utf-8"))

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
        except (OSError, EOFError, zlib.error, UnicodeDecodeError, ValueError) as e:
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

        checkpoints: list[ExportedCheckpoint] = []
        for item in cast("list[Any]", raw_cps):
            d = _require_dict(item, "checkpoints[]")
            checkpoints.append(
                ExportedCheckpoint(
                    checkpoint_ns=_require_str(d.get("checkpoint_ns"), "checkpoint_ns"),
                    checkpoint_id=_require_str(d.get("checkpoint_id"), "checkpoint_id"),
                    parent_checkpoint_id=_require_opt_str(
                        d.get("parent_checkpoint_id"), "parent_checkpoint_id"
                    ),
                    type=_require_opt_str(d.get("type"), "type"),
                    checkpoint=_require_dict(d.get("checkpoint"), "checkpoint"),
                    metadata=_require_dict(d.get("metadata"), "metadata"),
                )
            )

        blobs: list[ExportedBlob] = []
        for item in cast("list[Any]", raw_blobs):
            d = _require_dict(item, "blobs[]")
            raw_blob = d.get("blob")
            blobs.append(
                ExportedBlob(
                    checkpoint_ns=_require_str(d.get("checkpoint_ns"), "checkpoint_ns"),
                    channel=_require_str(d.get("channel"), "channel"),
                    version=_require_str(d.get("version"), "version"),
                    type=_require_str(d.get("type"), "type"),
                    blob=None
                    if raw_blob is None
                    else _b64_decode(raw_blob, "blobs[].blob"),
                )
            )

        writes: list[ExportedWrite] = []
        for item in cast("list[Any]", raw_writes):
            d = _require_dict(item, "writes[]")
            idx = d.get("idx")
            if type(idx) is not int:
                msg = "export bundle field 'writes[].idx' must be an int"
                raise ValueError(msg)
            writes.append(
                ExportedWrite(
                    checkpoint_ns=_require_str(d.get("checkpoint_ns"), "checkpoint_ns"),
                    checkpoint_id=_require_str(d.get("checkpoint_id"), "checkpoint_id"),
                    task_id=_require_str(d.get("task_id"), "task_id"),
                    task_path=_require_str(d.get("task_path"), "task_path"),
                    idx=idx,
                    channel=_require_str(d.get("channel"), "channel"),
                    type=_require_opt_str(d.get("type"), "type"),
                    blob=_b64_decode(d.get("blob"), "writes[].blob"),
                )
            )

        return cls(
            format_version=version,
            thread_id=thread_id,
            checkpoints=tuple(checkpoints),
            blobs=tuple(blobs),
            writes=tuple(writes),
        )


def _build_export(
    thread_id: str,
    cp_rows: Sequence[DictRow],
    blob_rows: Sequence[DictRow],
    write_rows: Sequence[DictRow],
) -> ThreadExport:
    """Decode all `opc:*` blobs and writes into plain upstream bytes, off the event loop."""
    stored_map: dict[_patch.Key, _patch.Encoded] = {}
    for row in blob_rows:
        if row["blob"] is not None:
            key: _patch.Key = (
                thread_id,
                row["checkpoint_ns"],
                row["channel"],
                row["version"],
            )
            stored_map[key] = _patch.Encoded(
                row["type"], row["blob"], row["base_version"]
            )
    stored = _patch.Stored(stored_map)

    checkpoints = tuple(
        ExportedCheckpoint(
            checkpoint_ns=row["checkpoint_ns"],
            checkpoint_id=row["checkpoint_id"],
            parent_checkpoint_id=row["parent_checkpoint_id"],
            type=row["type"],
            checkpoint=row["checkpoint"],
            metadata=row["metadata"],
        )
        for row in cp_rows
    )

    blobs: list[ExportedBlob] = []
    for row in blob_rows:
        if row["blob"] is None:
            blobs.append(
                ExportedBlob(
                    checkpoint_ns=row["checkpoint_ns"],
                    channel=row["channel"],
                    version=row["version"],
                    type=row["type"],
                    blob=None,
                )
            )
            continue
        key = (thread_id, row["checkpoint_ns"], row["channel"], row["version"])
        plain_type, plain_blob = stored.raw(key)
        blobs.append(
            ExportedBlob(
                checkpoint_ns=row["checkpoint_ns"],
                channel=row["channel"],
                version=row["version"],
                type=plain_type,
                blob=plain_blob,
            )
        )

    writes: list[ExportedWrite] = []
    for row in write_rows:
        wtype: str | None = row["type"]
        wblob: bytes = row["blob"]
        if wtype is not None and wtype.startswith(_patch.OUR_PREFIX):
            wtype, wblob = _patch.decode(wtype, wblob, None, "pending write")
        writes.append(
            ExportedWrite(
                checkpoint_ns=row["checkpoint_ns"],
                checkpoint_id=row["checkpoint_id"],
                task_id=row["task_id"],
                task_path=row["task_path"],
                idx=row["idx"],
                channel=row["channel"],
                type=wtype,
                blob=wblob,
            )
        )

    return ThreadExport(
        format_version=EXPORT_FORMAT_VERSION,
        thread_id=thread_id,
        checkpoints=checkpoints,
        blobs=tuple(blobs),
        writes=tuple(writes),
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
        await cur.execute(_ext_sql.EXPORT_WRITES_SQL, params)
        write_rows = await cur.fetchall()
    if not (cp_rows or blob_rows or write_rows):
        return None
    # Not the saver's single codec thread: a whole thread's decode would hold up every
    # concurrent put and read.
    return await asyncio.to_thread(
        lambda: _build_export(tid, cp_rows, blob_rows, write_rows)
    )


def export_thread(
    saver: OpenPostgresCheckpointer,
    thread_id: str,
) -> ThreadExport | None:
    """[`aexport_thread`][open_postgres_checkpointer.ext.aexport_thread] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        aexport_thread(saver._saver, thread_id)  # pyright: ignore[reportPrivateUsage]
    )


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
    new generation. Returns the imported thread ID.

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
            encodings, a checkpoint's `id` differs from its row's `checkpoint_id`, a row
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
        # reads build the config from the row's id and return the checkpoint's own
        if c.checkpoint.get("id") != c.checkpoint_id:
            msg = (
                f"export bundle checkpoint ({c.checkpoint_ns!r}, {c.checkpoint_id!r}) "
                + f"holds a checkpoint with id {c.checkpoint.get('id')!r}"
            )
            raise ValueError(msg)
    for b in bundle.blobs:
        if b.type.startswith(_patch.OUR_PREFIX):
            msg = (
                f"export bundle blob ({b.checkpoint_ns!r}, {b.channel!r}, {b.version!r}) "
                + f"holds non-portable encoding {b.type!r}"
            )
            raise ValueError(msg)
    for w in bundle.writes:
        if w.type is not None and w.type.startswith(_patch.OUR_PREFIX):
            msg = (
                f"export bundle write ({w.checkpoint_ns!r}, {w.checkpoint_id!r}, "
                + f"{w.task_id!r}, {w.idx}) holds non-portable encoding {w.type!r}"
            )
            raise ValueError(msg)

    dest = bundle.thread_id if target_thread_id is None else str(target_thread_id)
    raced_msg = (
        f"thread {dest!r} was written to during the import, or the bundle repeats a "
        + "row key; import_thread wrote nothing"
    )
    expected_rows = len(bundle.checkpoints) + len(bundle.blobs) + len(bundle.writes)

    async with saver._connection() as conn:  # pyright: ignore[reportPrivateUsage]
        try:
            async with conn.transaction(), conn.cursor(row_factory=tuple_row) as cur:
                await cur.execute(_core_sql.COPY_LOCK_SQL, {"target": dest})
                await cur.execute(_core_sql.COPY_TARGET_ROWS_SQL, {"target": dest})
                (existing,) = cast("tuple[int]", await cur.fetchone())
                if existing > 0:
                    msg = f"thread {dest!r} already exists; import_thread wrote nothing"
                    raise ValueError(msg)
                if expected_rows == 0:
                    return dest  # before IMPORT_HEAD_SQL, which would add a head row

                if bundle.checkpoints:
                    await cur.execute(
                        _ext_sql.IMPORT_CHECKPOINTS_SQL,
                        {
                            "target": dest,
                            "nss": [c.checkpoint_ns for c in bundle.checkpoints],
                            "ids": [c.checkpoint_id for c in bundle.checkpoints],
                            "parents": [
                                c.parent_checkpoint_id for c in bundle.checkpoints
                            ],
                            "types": [c.type for c in bundle.checkpoints],
                            "checkpoints": [
                                Jsonb(c.checkpoint) for c in bundle.checkpoints
                            ],
                            "metadatas": [
                                Jsonb(c.metadata) for c in bundle.checkpoints
                            ],
                        },
                    )
                if bundle.blobs:
                    await cur.execute(
                        _ext_sql.IMPORT_BLOBS_SQL,
                        {
                            "target": dest,
                            "nss": [b.checkpoint_ns for b in bundle.blobs],
                            "channels": [b.channel for b in bundle.blobs],
                            "versions": [b.version for b in bundle.blobs],
                            "types": [b.type for b in bundle.blobs],
                            "blobs": [b.blob for b in bundle.blobs],
                        },
                    )
                if bundle.writes:
                    await cur.execute(
                        _ext_sql.IMPORT_WRITES_SQL,
                        {
                            "target": dest,
                            "nss": [w.checkpoint_ns for w in bundle.writes],
                            "ids": [w.checkpoint_id for w in bundle.writes],
                            "task_ids": [w.task_id for w in bundle.writes],
                            "task_paths": [w.task_path for w in bundle.writes],
                            "idxs": [Int4(w.idx) for w in bundle.writes],
                            "channels": [w.channel for w in bundle.writes],
                            "types": [w.type for w in bundle.writes],
                            "blobs": [w.blob for w in bundle.writes],
                        },
                    )
                await cur.execute(_ext_sql.IMPORT_HEAD_SQL, {"target": dest})
                await cur.execute(_core_sql.COPY_TARGET_ROWS_SQL, {"target": dest})
                (total_rows,) = cast("tuple[int]", await cur.fetchone())
                if total_rows != expected_rows:
                    raise ValueError(raced_msg)
        except UniqueViolation as e:
            raise ValueError(raced_msg) from e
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
