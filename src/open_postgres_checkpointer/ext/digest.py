"""One hash over everything a thread's rows say, to compare two databases by."""

from __future__ import annotations

import asyncio
import hashlib
import json
import struct
from contextlib import aclosing
from typing import TYPE_CHECKING, Any, Final

from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import set_json_loads

from open_postgres_checkpointer import _connection, _migrations
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext import integrity, portability

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext.portability import (
        ExportedBlob,
        ExportedCheckpoint,
        ExportedWrite,
    )
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

#: Names the hash and the layout below. A change to either needs a new version: digests are
#: compared across releases.
_PREFIX: Final = "sha256:v1:"
_LENGTH: Final = struct.Struct(">Q")


def _json(value: dict[str, Any]) -> str:
    """A JSON column as text that does not depend on how the server orders its keys."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _row_hash(row: ExportedCheckpoint | ExportedBlob | ExportedWrite) -> bytes:
    """SHA-256 of one row: its table, then each column after its length, so no two rows
    give the same bytes. A NULL is one byte no length starts with."""
    fields: tuple[str | bytes | None, ...]
    if isinstance(row, portability.ExportedCheckpoint):
        fields = (
            "checkpoint",
            row.checkpoint_ns,
            row.checkpoint_id,
            row.parent_checkpoint_id,
            row.type,
            _json(row.checkpoint),
            _json(row.metadata),
        )
    elif isinstance(row, portability.ExportedBlob):
        fields = (
            "blob",
            row.checkpoint_ns,
            row.channel,
            row.version,
            row.type,
            row.blob,
        )
    else:
        fields = (
            "write",
            row.checkpoint_ns,
            row.checkpoint_id,
            row.task_id,
            row.task_path,
            str(row.idx),
            row.channel,
            row.type,
            row.blob,
        )
    out = hashlib.sha256()
    for field in fields:
        if field is None:
            out.update(b"\x00")
            continue
        data = field.encode() if isinstance(field, str) else field
        out.update(b"\x01" + _LENGTH.pack(len(data)))
        out.update(data)
    return out.digest()


def _hash_batch(
    table: portability._StreamTable,  # pyright: ignore[reportPrivateUsage]
    thread_id: str,
    batch: Sequence[DictRow],
    rows: Mapping[tuple[Any, ...], DictRow],
) -> list[bytes]:
    return [_row_hash(row) for row in table.decode(thread_id, batch, rows)]


def _digest(hashes: list[bytes]) -> str | None:
    """The thread's digest from its rows' hashes. Sorted: the server returns the rows in
    the order of its database's collation, which another database need not share."""
    if not hashes:
        return None
    out = hashlib.sha256()
    for row_hash in sorted(hashes):  # joining them first would double their memory
        out.update(row_hash)
    return _PREFIX + out.hexdigest()


async def athread_digest(
    saver: AsyncOpenPostgresCheckpointer, thread_id: str
) -> str | None:
    """A hash of everything `thread_id` stores, to compare with the same thread elsewhere.

    Take it before and after a restore, a move to another database, a failover,
    [`compact`][open_postgres_checkpointer.compact.compact] or
    [`rehydrate`][open_postgres_checkpointer.rehydrate.rehydrate]: equal digests mean that no
    checkpoint, value, pending write or metadata was lost or changed.
    [`averify`][open_postgres_checkpointer.ext.averify] cannot say that, since it does not
    report a missing row.

    It covers the rows [`aexport_thread_stream`][open_postgres_checkpointer.ext.aexport_thread_stream]
    exports: every column of the thread's rows in `checkpoints`, `checkpoint_blobs` and
    `checkpoint_writes`, but for its ID.

    - A value counts as the bytes the serializer made, decompressed and with patches
      applied. How it is stored makes no difference, nor does the server's version or
      collation. Nothing is deserialized, so no serde and none of your classes are needed.
      Two runs that computed equal state still differ, in their ids and times at least.
    - A checkpoint and its metadata count as JSON values, whatever the order of their keys.
      Numbers count as Python's `json` reads them, so digits beyond a float's do not.
    - Every row counts, also a stored value that no checkpoint names.
    - The thread's ID and this saver's own tables do not count: a copy under another ID has
      the same digest, and an import starts a new fence generation.

    Returns `sha256:v1:` and 64 hexadecimal digits, or `None` when the thread has no rows.
    `v1` is the layout of what is hashed; only digests of one layout compare. It finds loss
    and damage. It is not a signature: whoever can change the rows can compute a new one.

    It only reads, one `REPEATABLE READ, READ ONLY` snapshot, so it also runs on a hot
    standby and beside live savers, whose next put changes the digest. It needs no `setup()`
    of ours on a database upstream's saver made, unless that is so old that
    `checkpoint_writes` has no `task_path`. Memory holds about 8 MiB of rows, the largest
    value with its patch base, and about 90 bytes for each row's hash.

    Args:
        saver: Checkpointer whose database to read.
        thread_id: Thread ID to digest.

    Raises:
        PatchError: a value or pending write does not decode; `averify` lists them all. Or a
            damaged index shows: a row found in the thread is not found by its key, or two
            rows have one key. A row that such an index hides from both reads is not in the
            digest, so it differs from one made when the index was whole.
        MigrationError: there are no checkpoint tables, or a newer version made them.
    """
    tid = str(thread_id)
    hashes: list[bytes] = []
    saver._check_open()  # pyright: ignore[reportPrivateUsage]
    # Not saver._connection: it refuses a database our setup() has not run on.
    async with saver.pool.connection() as conn:
        _connection.require_autocommit(conn)
        await _migrations.check_calibrate_schema(conn)
        async with (
            conn.transaction(),
            conn.cursor(binary=True, row_factory=dict_row) as cur,
        ):
            # an application may have given psycopg a JSON parser of its own
            set_json_loads(json.loads, cur)
            await cur.execute(_ext_sql.VERIFY_SNAPSHOT_SQL)
            patches = await integrity._patches_source(conn)  # pyright: ignore[reportPrivateUsage]
            for stream in portability._STREAM_TABLES:  # pyright: ignore[reportPrivateUsage]
                keys_sql = stream.keys_sql.replace("opc_blob_patch", f"{patches} s")
                # a value lost with only its patch row left changes the digest, no more
                keys_sql = keys_sql.replace(_ext_sql.STREAM_LOST_KEYS, "")
                table = stream._replace(keys_sql=keys_sql)
                async with aclosing(
                    portability._key_batches(conn, table, tid)  # pyright: ignore[reportPrivateUsage]
                ) as batches:
                    async for batch in batches:
                        rows = await portability._fetch_whole_batch(  # pyright: ignore[reportPrivateUsage]
                            cur, table, tid, batch
                        )
                        # a worker thread, as in aexport_thread
                        hashes += await asyncio.to_thread(
                            _hash_batch, table, tid, batch, rows
                        )
    return await asyncio.to_thread(_digest, hashes)


def thread_digest(saver: OpenPostgresCheckpointer, thread_id: str) -> str | None:
    """[`athread_digest`][open_postgres_checkpointer.ext.athread_digest] for the sync saver."""
    return saver._run(  # pyright: ignore[reportPrivateUsage]
        athread_digest(saver._saver, thread_id)  # pyright: ignore[reportPrivateUsage]
    )


async def threads_page(
    saver: AsyncOpenPostgresCheckpointer, after_thread: str | None, limit: int
) -> list[str]:
    """The next threads with a row to digest, for ``opc digest``."""
    async with (
        saver.pool.connection() as conn,
        conn.cursor(row_factory=tuple_row) as cur,
    ):
        await _migrations.check_calibrate_schema(conn)
        await cur.execute(
            _ext_sql.DIGEST_THREADS_SQL.replace(
                "{after}",
                "TRUE" if after_thread is None else _ext_sql.VERIFY_THREADS_AFTER,
            ),
            {"after_thread": after_thread, "limit": limit},
        )
        return [thread_id for (thread_id,) in await cur.fetchall()]
