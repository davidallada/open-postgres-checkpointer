# pyright: reportPrivateUsage=false
"""``ext.athread_digest`` and ``opc digest``: the same for the same rows, however and
wherever they are stored, and different once any row or column is."""

from __future__ import annotations

import asyncio
import gc
import json
import random
import subprocess
import sys
import tracemalloc
import uuid
from decimal import Decimal
from functools import partial
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from psycopg import AsyncConnection, sql
from psycopg.conninfo import make_conninfo
from psycopg.types.json import set_json_loads

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    MigrationError,
    OpenPostgresCheckpointer,
    PatchError,
)
from open_postgres_checkpointer.compact import compact
from open_postgres_checkpointer.ext import (
    ThreadExport,
    aexport_thread,
    aexport_thread_stream,
    aimport_thread,
    aimport_thread_stream,
    athread_digest,
    portability,
    thread_digest,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import (
    big_graph,
    execute,
    fetch,
    grow,
    messages,
    put_step,
    put_values,
    run_turns,
    step_value,
)

if TYPE_CHECKING:
    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration

_THREADS: LiteralString = """SELECT thread_id FROM checkpoints
    UNION SELECT thread_id FROM checkpoint_blobs
    UNION SELECT thread_id FROM checkpoint_writes"""


async def _digests(
    saver: AsyncOpenPostgresCheckpointer, uri: str
) -> dict[str, str | None]:
    """Every thread's digest."""
    found = {
        thread: await athread_digest(saver, thread)
        for (thread,) in await fetch(uri, _THREADS)
    }
    assert found
    assert None not in found.values()
    return found


async def _ours(uri: str) -> int:
    """How many values and pending writes are stored in our own encoding."""
    ((count,),) = await fetch(
        uri,
        """SELECT (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%')
                + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%')""",
    )
    return count


# ── what does not change a digest ────────────────────────────────────────────


async def test_setup_compact_and_rehydrate_change_no_digest(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """Every kind of thread upstream wrote, before ours touched the database and after."""
    uri = upstream_written_db.uri
    # values and writes no checkpoint names are rows as well
    await execute(uri, "DELETE FROM checkpoints WHERE thread_id = 'seed-plain'")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        written = await _digests(saver, uri)
        assert "seed-plain" in written
        assert len(set(written.values())) == len(written) > 4

        await saver.setup()
        assert await _digests(saver, uri) == written

        await compact(uri)
        assert await _ours(uri) > 0
        assert await _digests(saver, uri) == written

        await rehydrate(uri)
        assert await _ours(uri) == 0
        assert await _digests(saver, uri) == written


async def test_a_thread_of_ours_keeps_its_digest_when_copied_moved_or_rehydrated(
    ours: AsyncOpenPostgresCheckpointer, db: str, fresh_db: str
) -> None:
    await run_turns(big_graph(delta=True).compile(checkpointer=ours), "delta", 4)
    await run_turns(big_graph(delta=False).compile(checkpointer=ours), "plain", 4)
    last = await grow(ours, "written", 3)
    await ours.aput_writes(last, [("w", messages(30)), ("none", None)], "task")
    await put_values(ours, "written", "n01", {"m": messages(3)}, ns="child:1")
    # leaves its value and writes, which no checkpoint names now
    await execute(
        db,
        "DELETE FROM checkpoints WHERE thread_id = 'written' AND checkpoint_id = 'c03'",
    )
    before = await _digests(ours, db)
    assert len(set(before.values())) == 3
    assert await _ours(db) > 0
    assert await fetch(db, "SELECT count(*) > 0 FROM opc_blob_patch") == [(True,)]

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as other:
        await other.setup()
        for thread, digest in before.items():
            await ours.acopy_thread(thread, f"{thread} copy")
            assert await athread_digest(ours, f"{thread} copy") == digest

            await aimport_thread_stream(other, aexport_thread_stream(ours, thread))
            bundle = await aexport_thread(ours, thread)
            assert bundle is not None
            await aimport_thread(
                other,
                ThreadExport.from_bytes(bundle.to_bytes()),
                target_thread_id=f"{thread} v1",
            )
            assert await athread_digest(other, thread) == digest
            assert await athread_digest(other, f"{thread} v1") == digest

    await rehydrate(db)
    assert await _ours(db) == 0
    after = await _digests(ours, db)
    assert {t: after[t] for t in before} == before


# Ids and names a linguistic collation orders otherwise than their bytes, JSON whose keys
# and numbers have more than one spelling, and every column that can be NULL or empty.
_ROWS: LiteralString = """
INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id,
                         type, checkpoint, metadata)
SELECT 't', ns, id, CASE WHEN id = 'a' THEN 'B' END, NULL,
       '{"id": "x", "zz": [1, 1.0, 1.50, 1e2, -0.0, 0.1, 12345678901234567890],
         "a": null, "B": {"y": true, "x": "\\u00e9\\u65e5"}, "": ""}',
       '{"step": -1, "source": "input"}'
FROM unnest(ARRAY['', 'n', 'N', '_n']) ns, unnest(ARRAY['a', 'B', '_c', 'D-1', 'd1']) id;
INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
SELECT 't', '', ch, v, CASE v WHEN '1' THEN 'empty' ELSE 'msgpack' END,
       CASE v WHEN '1' THEN NULL WHEN '2' THEN ''::bytea ELSE '\\x00ff00'::bytea END
FROM unnest(ARRAY['m', 'M', '_m', '\u00e9']) ch, unnest(ARRAY['1', '2', '10']) v;
INSERT INTO checkpoint_writes (thread_id, checkpoint_ns, checkpoint_id, task_id, idx,
                               channel, type, blob, task_path)
SELECT 't', '', 'a', task, i, 'm', CASE i WHEN -1 THEN NULL ELSE 'msgpack' END, '\\x01',
       '~' || task
FROM unnest(ARRAY['a', 'B', '_a']) task, unnest(ARRAY[-1, 0, 10]) i
"""
_ROWS_DIGEST = (
    "sha256:v1:9c15e808d8715d51b7f40867b5f9ee82c1699ac72f24deb5dfc2d8b11c8ff470"
)


@pytest.mark.parametrize("locale", ["C", "en_US.utf8"])
async def test_the_digest_of_fixed_rows_is_fixed(
    postgres_uri: str, locale: LiteralString
) -> None:
    """Under every collation, and, as CI runs this on each, every Postgres and Python:
    a digest taken with one release has to compare with the next one's."""
    name = f"digest_{uuid.uuid4().hex[:12]}"
    async with await AsyncConnection.connect(postgres_uri, autocommit=True) as admin:
        await admin.execute(
            sql.SQL(
                "CREATE DATABASE {} TEMPLATE template0 LC_COLLATE {l} LC_CTYPE {l}"
            ).format(sql.Identifier(name), l=sql.Literal(locale))
        )
        try:
            uri = make_conninfo(postgres_uri, dbname=name)
            async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
                await saver.setup()
                await execute(uri, _ROWS)
                order = await fetch(
                    uri, "SELECT id FROM unnest(ARRAY['a', 'B']) id ORDER BY id"
                )
                assert (order[0] == ("B",)) == (locale == "C")
                assert await athread_digest(saver, "t") == _ROWS_DIGEST
        finally:
            await admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )


async def test_an_applications_json_parser_does_not_change_it(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await execute(db, _ROWS)
    set_json_loads(partial(json.loads, parse_float=Decimal, parse_int=str))
    try:
        assert await athread_digest(ours, "t") == _ROWS_DIGEST
    finally:
        set_json_loads(json.loads)


# ── what does ────────────────────────────────────────────────────────────────

_CHANGES: dict[str, LiteralString] = {
    "a checkpoint gone": "DELETE FROM checkpoints WHERE (checkpoint_ns, checkpoint_id) = ('n', 'a')",
    "its parent": "UPDATE checkpoints SET parent_checkpoint_id = 'a' WHERE checkpoint_id = 'a' AND checkpoint_ns = ''",
    "a parent dropped": "UPDATE checkpoints SET parent_checkpoint_id = NULL WHERE checkpoint_id = 'a' AND checkpoint_ns = ''",
    "its type": "UPDATE checkpoints SET type = '' WHERE checkpoint_id = 'a' AND checkpoint_ns = ''",
    "its namespace": "UPDATE checkpoints SET checkpoint_ns = 'o' WHERE checkpoint_ns = 'n'",
    "its state": """UPDATE checkpoints SET checkpoint = jsonb_set(checkpoint, '{B,y}', 'false')
                    WHERE checkpoint_id = 'a' AND checkpoint_ns = ''""",
    "metadata": """UPDATE checkpoints SET metadata = metadata || '{"step": 0}'
                   WHERE checkpoint_id = 'a' AND checkpoint_ns = ''""",
    "a metadata key gone": """UPDATE checkpoints SET metadata = metadata - 'step'
                              WHERE checkpoint_id = 'a' AND checkpoint_ns = ''""",
    "a value gone": "DELETE FROM checkpoint_blobs WHERE (channel, version) = ('m', '10')",
    "a NULL value gone": "DELETE FROM checkpoint_blobs WHERE (channel, version) = ('m', '1')",
    "a value's bytes": "UPDATE checkpoint_blobs SET blob = '\\x00ff01' WHERE (channel, version) = ('m', '10')",
    "an empty value for NULL": "UPDATE checkpoint_blobs SET blob = '' WHERE (channel, version) = ('m', '1')",
    "a value's type": "UPDATE checkpoint_blobs SET type = 'json' WHERE (channel, version) = ('m', '10')",
    "a value's channel": "UPDATE checkpoint_blobs SET channel = 'k' WHERE (channel, version) = ('m', '10')",
    "a value's version": "UPDATE checkpoint_blobs SET version = '3' WHERE (channel, version) = ('m', '10')",
    "a write gone": "DELETE FROM checkpoint_writes WHERE (task_id, idx) = ('a', 0)",
    "a write's bytes": "UPDATE checkpoint_writes SET blob = '\\x02' WHERE (task_id, idx) = ('a', 0)",
    "a write's place": "UPDATE checkpoint_writes SET idx = 1 WHERE (task_id, idx) = ('a', 0)",
    "a write's path": "UPDATE checkpoint_writes SET task_path = '' WHERE (task_id, idx) = ('a', 0)",
    "a write's channel": "UPDATE checkpoint_writes SET channel = 'k' WHERE (task_id, idx) = ('a', 0)",
    "a write's type": "UPDATE checkpoint_writes SET type = NULL WHERE (task_id, idx) = ('a', 0)",
    "a write's task": "UPDATE checkpoint_writes SET task_id = 'c' WHERE (task_id, idx) = ('a', 0)",
    "a write's checkpoint": "UPDATE checkpoint_writes SET checkpoint_id = 'B' WHERE (task_id, idx) = ('a', 0)",
}


async def test_every_change_to_a_row_changes_the_digest(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    seen = {"unchanged": _ROWS_DIGEST}
    for name, change in _CHANGES.items():
        await execute(db, "DELETE FROM checkpoints")
        await execute(db, "DELETE FROM checkpoint_blobs")
        await execute(db, "DELETE FROM checkpoint_writes")
        await execute(db, _ROWS)
        await execute(db, change)
        digest = await athread_digest(ours, "t")
        assert digest is not None
        seen[name] = digest

    assert len(set(seen.values())) == len(_CHANGES) + 1, seen


async def test_a_lost_value_averify_cannot_report_changes_it(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    before = await athread_digest(ours, "t")
    await execute(db, "DELETE FROM checkpoint_blobs WHERE version = '03'")
    assert await athread_digest(ours, "t") not in {before, None}


# ── reads ────────────────────────────────────────────────────────────────────


async def test_a_thread_without_rows_has_none(
    ours: AsyncOpenPostgresCheckpointer, fresh_db: str
) -> None:
    await grow(ours, "t", 1)
    assert await athread_digest(ours, "nope") is None
    await ours.adelete_thread("t")
    assert await athread_digest(ours, "t") is None

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        with pytest.raises(MigrationError):
            await athread_digest(saver, "t")


async def test_a_side_row_that_outlived_its_value_does_not_count(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """As a restore without the foreign keys leaves it. The value itself is missed."""
    await grow(ours, "t", 3)
    for (name,) in await fetch(
        db,
        """SELECT conname FROM pg_constraint
           WHERE conrelid = 'opc_blob_patch'::regclass AND contype = 'f'""",
    ):
        await execute(
            db,
            sql.SQL("ALTER TABLE opc_blob_patch DROP CONSTRAINT {}").format(
                sql.Identifier(name)
            ),
        )
    await execute(db, "DELETE FROM checkpoint_blobs WHERE version = '03'")
    lost = await athread_digest(ours, "t")
    await execute(db, "DELETE FROM opc_blob_patch WHERE version = '03'")

    assert await athread_digest(ours, "t") == lost is not None


async def test_a_thread_is_read_in_one_snapshot(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = await grow(ours, "t", 5)
    before = await athread_digest(ours, "t")
    fetch_batch = portability._fetch_batch
    changed = False

    async def changing(*args: Any) -> Any:
        nonlocal changed
        if not changed:
            changed = True
            await ours.aprune(["t"], keep_last=1)
            await put_step(ours, last, 6, step_value(6))
        return await fetch_batch(*args)

    monkeypatch.setattr(portability, "_fetch_batch", changing)

    assert await athread_digest(ours, "t") == before
    assert changed
    assert await athread_digest(ours, "t") != before


async def test_memory_stays_near_one_batch(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    size = 1 << 20
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 2 * size)
    for i in range(48):  # random, so each is a full copy as large as its value
        value = random.Random(i).randbytes(size)
        await put_values(ours, "t", f"{i:03}", {"m": value}, versions={"m": f"{i:03}"})
    gc.collect()

    tracemalloc.start()
    try:
        assert await athread_digest(ours, "t") is not None
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert peak < 12 * size


async def test_the_sync_saver_digests(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)

    def both() -> tuple[str | None, str | None]:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            return thread_digest(saver, "t"), thread_digest(saver, "nope")

    assert await asyncio.to_thread(both) == (await athread_digest(ours, "t"), None)


# ── opc digest ───────────────────────────────────────────────────────────────


def _opc(uri: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", "open_postgres_checkpointer", "digest", uri, *args],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


async def test_opc_digest_prints_a_line_per_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for thread in ("a b", "it's", "z\nz"):
        await grow(ours, thread, 2)
    # rows in one table each; opc verify lists no thread that has only checkpoints
    await execute(
        db,
        """INSERT INTO checkpoints (thread_id, checkpoint_id, checkpoint)
           VALUES ('only checkpoints', 'c', '{}');
           INSERT INTO checkpoint_blobs (thread_id, channel, version, type)
           VALUES ('only values', 'm', '1', 'empty');
           INSERT INTO checkpoint_writes
               (thread_id, checkpoint_id, task_id, idx, channel, blob)
           VALUES ('only writes', 'c', 't', 0, 'm', '')""",
    )
    ids = ["a b", "it's", "only checkpoints", "only values", "only writes", "z\nz"]
    lines = [f"{await athread_digest(ours, t)}  {t!r}\n" for t in ids]

    everything = _opc(db)
    assert (everything.returncode, everything.stderr) == (0, "")
    assert everything.stdout == "".join(lines)

    first = _opc(db, "--max-threads=2")
    assert (first.returncode, first.stdout) == (0, "".join(lines[:2]))
    assert first.stderr == (
        """More threads remain; pass '--after-thread=it'"'"'s' to continue.\n"""
    )
    rest = _opc(db, "--after-thread=it's", "--max-threads=4")
    assert (rest.returncode, rest.stdout, rest.stderr) == (0, "".join(lines[2:]), "")

    named = _opc(db, "--thread-id=z\nz", "--thread-id=a b", "--thread-id=a b")
    assert (named.returncode, named.stdout) == (0, lines[-1] + lines[0])


@pytest.mark.parametrize("encoding", ["utf-8", "latin-1", "ascii"])
async def test_a_line_does_not_depend_on_the_terminals_encoding(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    encoding: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The last ID is a character Python 3.11 takes for unprintable and 3.13 does not."""
    ids = ["caf\u00e9", "\u65e5", "\U0001fae8"]
    for thread in ids:
        await grow(ours, thread, 1)
    monkeypatch.setenv("PYTHONIOENCODING", encoding)

    done = _opc(db, *(f"--thread-id={t}" for t in ids))

    assert (done.returncode, done.stderr) == (0, "")
    quoted = [r"'caf\xe9'", r"'\u65e5'", r"'\U0001fae8'"]
    assert [line.split("  ")[1] for line in done.stdout.splitlines()] == quoted


async def test_opc_digest_goes_on_past_a_thread_it_cannot_read(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("a", "b", "c"):
        await grow(ours, thread, 2)
    await execute(db, "DELETE FROM opc_blob_patch WHERE thread_id = 'b'")
    with pytest.raises(PatchError):
        await athread_digest(ours, "b")
    good = [f"{await athread_digest(ours, t)}  {t!r}\n" for t in ("a", "c")]

    done = _opc(db)
    assert (done.returncode, done.stdout) == (1, "".join(good))
    assert done.stderr.startswith("opc digest: thread 'b': ")
    assert "names no base" in done.stderr

    named = _opc(db, "--thread-id=nope", "--thread-id=c")
    assert (named.returncode, named.stdout) == (1, good[1])
    assert named.stderr == "opc digest: thread 'nope': it has no rows\n"


@pytest.mark.parametrize(
    "args",
    [["--max-threads=0"], ["--thread-id=t", "--after-thread=a"]],
    ids=["no-threads", "id-and-page"],
)
def test_opc_digest_refuses_arguments_before_connecting(args: list[str]) -> None:
    assert _opc("host=nowhere.invalid", *args).returncode == 2
