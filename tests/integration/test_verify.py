"""``ext.averify`` and ``opc verify``: each kind of damage is found and named, and nothing
a saver, a lifecycle call or upstream left behind is taken for damage."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
import random
import subprocess
import sys
import tracemalloc
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from psycopg import AsyncConnection, sql
from psycopg.errors import ForeignKeyViolation, SerializationFailure

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    MigrationError,
    OpenPostgresCheckpointer,
    PatchError,
    _patch,
)
from open_postgres_checkpointer.compact import compact
from open_postgres_checkpointer.ext import (
    VerifyProblem,
    VerifyReport,
    afork_thread,
    averify,
    integrity,
    portability,
    verify,
)
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.rehydrate import rehydrate

from ..corpus._rows import CORPUS
from ..corpus.defaults import generate as defaults
from ._lifecycle import (
    META,
    PATCH_TYPE,
    all_read_back,
    big_graph,
    config,
    duplicate_a_row,
    execute,
    fetch,
    grow,
    messages,
    new_checkpoint,
    put_step,
    put_values,
    read_config,
    rows_read,
    run_turns,
    step_value,
    stored_forms,
)
from .conftest import insert_corpus_rows

if TYPE_CHECKING:
    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


async def _ours_in(uri: str) -> tuple[int, int]:
    """The stored values and the pending writes in our encoding, counted by the server."""
    ((values, writes),) = await fetch(
        uri,
        """SELECT (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%'),
                  (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%')""",
    )
    return values, writes


async def _assert_clean(saver: AsyncOpenPostgresCheckpointer, uri: str) -> VerifyReport:
    """No problem anywhere, and every row of ours was looked at."""
    report = await averify(saver, max_threads=10_000)
    assert report.problems == ()
    assert not report.more
    assert (report.values, report.writes) == await _ours_in(uri)
    return report


# ── what is damaged is found ─────────────────────────────────────────────────

_FLIP = "blob = set_byte(blob, length(blob) / 2, get_byte(blob, length(blob) / 2) # 1)"


async def _drop_foreign_keys(uri: str) -> None:
    for (name,) in await fetch(
        uri,
        """SELECT conname FROM pg_constraint
           WHERE conrelid = 'opc_blob_patch'::regclass AND contype = 'f'""",
    ):
        await execute(
            uri,
            sql.SQL("ALTER TABLE opc_blob_patch DROP CONSTRAINT {}").format(
                sql.Identifier(name)
            ),
        )


def _value(kind: Any, version: str) -> VerifyProblem:
    return VerifyProblem(kind, "t", "", "m", version)


# What is done to a thread whose version 01 is a full copy and 02 to 04 patches on it, and
# the problems that makes. Without its foreign keys, as a restore that lost them leaves it.
_DAMAGE: dict[str, tuple[LiteralString, list[VerifyProblem]]] = {
    "a byte of a patch": (
        f"UPDATE checkpoint_blobs SET {_FLIP} WHERE thread_id = 't' AND version = '03'",  # noqa: S608
        [_value("damaged", "03")],
    ),
    "a byte of a full copy": (
        f"UPDATE checkpoint_blobs SET {_FLIP} WHERE thread_id = 't' AND version = '01'",  # noqa: S608
        [
            _value("damaged", "01"),
            *(_value("damaged-base", v) for v in ("02", "03", "04")),
        ],
    ),
    "a full copy replaced by a short plain value": (
        """UPDATE checkpoint_blobs SET type = 'msgpack', blob = '\\x01'
           WHERE thread_id = 't' AND version = '01'""",
        [_value("damaged-base", v) for v in ("02", "03", "04")],
    ),
    "a full copy replaced by another value": (
        """UPDATE checkpoint_blobs b SET type = o.type, blob = o.blob
           FROM checkpoint_blobs o WHERE b.thread_id = 't' AND b.version = '01'
           AND o.thread_id = 'other' AND o.version = '01'""",
        [_value("damaged", v) for v in ("02", "03", "04")],
    ),
    "a value emptied": (
        "UPDATE checkpoint_blobs SET blob = NULL WHERE thread_id = 't' AND version = '03'",
        [_value("damaged", "03")],
    ),
    "an encoding of ours that does not exist": (
        """UPDATE checkpoint_blobs SET type = 'opc:x:msgpack'
           WHERE thread_id = 't' AND version = '01'""",
        [
            _value("damaged", "01"),
            *(_value("damaged-base", v) for v in ("02", "03", "04")),
        ],
    ),
    "a side row deleted": (
        "DELETE FROM opc_blob_patch WHERE thread_id = 't' AND version = '03'",
        [_value("no-side-row", "03")],
    ),
    "a base deleted": (
        "DELETE FROM checkpoint_blobs WHERE thread_id = 't' AND version = '01'",
        [_value("missing-base", v) for v in ("02", "03", "04")],
    ),
    "a side row naming a patch as base": (
        """UPDATE opc_blob_patch SET base_version = '02'
           WHERE thread_id = 't' AND version = '03'""",
        [_value("base-is-patch", "03")],
    ),
    "a side row for a full copy": (
        "INSERT INTO opc_blob_patch VALUES ('t', '', 'm', '01', '02')",
        [_value("side-row-not-patch", "01")],
    ),
    "a side row left by its value": (
        "DELETE FROM checkpoint_blobs WHERE thread_id = 't' AND version = '03'",
        [_value("side-row-no-value", "03")],
    ),
}


@pytest.mark.parametrize("damage", _DAMAGE)
async def test_each_damage_is_named_and_reads_agree(
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    db: str,
    damage: str,
) -> None:
    await grow(ours, "t", 4)
    assert [t for _, t, _ in await stored_forms(db, "t")][1:] == [PATCH_TYPE] * 3
    await put_values(ours, "other", "o", {"m": messages(3)}, versions={"m": "01"})
    await _drop_foreign_keys(db)
    await _assert_clean(ours, db)
    statement, expected = _DAMAGE[damage]

    await execute(db, statement)
    report = await averify(ours)

    assert list(report.problems) == expected
    assert (report.values, report.writes) == await _ours_in(db)
    # the oracle: exactly the checkpoints whose value is named fail to read. ValueError: zstd
    # takes no base under 8 bytes. A side row left by its value names what is not there.
    unreadable = {p.version for p in expected if p.kind != "side-row-no-value"}
    for version in ("01", "02", "03", "04"):
        read = fresh_reader.aget_tuple(config("t", f"c{version}"))
        if version in unreadable:
            with pytest.raises((PatchError, ValueError)):
                await read
        else:
            await read


async def test_a_damaged_pending_write_is_named(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    last = await grow(ours, "t", 1)
    await ours.aput_writes(last, [("a", messages(9)), ("b", messages(9))], "task")
    assert (await _assert_clean(ours, db)).writes == 2

    await execute(db, f"UPDATE checkpoint_writes SET {_FLIP} WHERE idx = 1")  # noqa: S608

    assert (await averify(ours)).problems == (
        VerifyProblem(
            "damaged", "t", "", "b", checkpoint_id="c01", task_id="task", idx=1
        ),
    )


async def _change_collation(uri: str, table: LiteralString) -> None:
    """``table``'s text now sorts as in C, and its primary key keeps the order it was built
    in, as an upgrade of the server's C library leaves it."""
    # in a table this small the planner may find a row by the thread alone, which no change
    # of the order hides
    await execute(uri, f"DROP INDEX {table}_thread_id_idx")
    await execute(
        uri,
        """UPDATE pg_attribute SET attcollation = '"C"'::regcollation
           WHERE attrelid = %s::regclass AND attcollation <> 0""",
        (table,),
    )
    await execute(
        uri,
        """UPDATE pg_index SET indcollation = replace(
               indcollation::text, 'default'::regcollation::oid::text,
               '"C"'::regcollation::oid::text)::oidvector
           WHERE indrelid = %s::regclass""",
        (table,),
    )


async def test_a_value_that_a_damaged_index_misses_is_named(
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    db: str,
) -> None:
    """In the index's order, a, B, c, a search that sorts B first finds only c."""
    last = config("t")
    for i, version in enumerate("aBc"):
        last = await ours.aput(
            last,
            new_checkpoint(f"c{i}", {"m": step_value(i)}, {"m": version}),
            META,
            {"m": version},
        )
    assert {(v, base) for v, _, base in await stored_forms(db, "t")} == {
        ("a", None),
        ("B", "a"),
        ("c", "a"),
    }
    await _assert_clean(ours, db)

    await _change_collation(db, "checkpoint_blobs")
    report = await averify(fresh_reader)

    assert set(report.problems) == {
        _value("not-found-by-key", "a"),
        _value("not-found-by-key", "B"),
        _value("missing-base", "c"),
    }
    assert (report.values, report.writes) == await _ours_in(db)
    await execute(db, "REINDEX TABLE checkpoint_blobs")
    await _assert_clean(fresh_reader, db)


async def test_a_pending_write_that_a_damaged_index_misses_is_named(
    ours: AsyncOpenPostgresCheckpointer,
    fresh_reader: AsyncOpenPostgresCheckpointer,
    db: str,
) -> None:
    last = await grow(ours, "t", 1)
    for task in "aBc":
        await ours.aput_writes(last, [("w", messages(9))], task)
    await _assert_clean(ours, db)

    await _change_collation(db, "checkpoint_writes")
    report = await averify(fresh_reader)

    assert set(report.problems) == {
        VerifyProblem(
            "not-found-by-key", "t", "", "w", checkpoint_id="c01", task_id=task, idx=0
        )
        for task in "aB"
    }
    assert (report.values, report.writes) == await _ours_in(db)
    await execute(db, "REINDEX TABLE checkpoint_writes")
    await _assert_clean(fresh_reader, db)


async def test_two_rows_of_one_key_are_named_and_do_not_end_the_check(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """An export refuses such a thread, but the report goes on to the others' problems.
    A read by key returns one of the two, so the other was not checked."""
    last = await grow(ours, "t", 1)
    await ours.aput_writes(last, [("a", messages(9))], "task")
    for table in ("checkpoint_blobs", "checkpoint_writes"):
        await duplicate_a_row(db, table)
    last = await grow(ours, "u", 1)
    await ours.aput_writes(last, [("a", messages(9))], "task")
    await execute(db, f"UPDATE checkpoint_writes SET {_FLIP} WHERE thread_id = 'u'")  # noqa: S608

    report = await averify(ours)

    assert report.problems == (
        _value("duplicate-key", "01"),
        VerifyProblem(
            "duplicate-key", "t", "", "a", checkpoint_id="c01", task_id="task", idx=0
        ),
        VerifyProblem(
            "damaged", "u", "", "a", checkpoint_id="c01", task_id="task", idx=0
        ),
    )


async def test_a_side_row_whose_whole_thread_is_gone_is_found(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 2)
    await _drop_foreign_keys(db)
    await ours.adelete_thread("t")

    report = await averify(ours)

    assert report == VerifyReport(
        threads=1,
        values=0,
        writes=0,
        problems=(_value("side-row-no-value", "02"),),
        more=False,
        last_thread_id="t",
    )


# ── what is not damaged is not reported ──────────────────────────────────────


async def test_the_corpus_has_no_problem(db: str) -> None:
    """Every row kind this saver and upstream's have stored, in one database."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await defaults.drive(
            saver
        )  # writes defaults/rows.jsonl, whose rows have no kind
        assert (await _assert_clean(saver, db)).values > 0
    files = {*CORPUS.glob("**/*.jsonl")} - {*CORPUS.glob("defaults/*")}
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for path in sorted(files):
            # some files share a thread; each goes in as its own database would hold it
            async with conn.transaction():
                await conn.execute(
                    """TRUNCATE checkpoints, checkpoint_blobs, checkpoint_writes,
                       opc_blob_patch, opc_thread_head"""
                )
                await insert_corpus_rows(conn, path)
            async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
                report = await _assert_clean(saver, db)
            assert (report.values > 0) == (path.parent.name == "ours")


async def test_a_database_only_upstream_wrote_needs_no_setup(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        report = await _assert_clean(saver, uri)
        assert report.threads > 4
        assert (report.values, report.writes) == (0, 0)
        assert await fetch(uri, "SELECT to_regclass('opc_blob_patch') IS NULL") == [
            (True,)
        ]
        # our rows restored without our tables: every patch has lost its side row
        await execute(
            uri,
            """UPDATE checkpoint_blobs SET type = 'opc:zstd-patch:' || type
               WHERE (thread_id, channel, version) IN (
                   SELECT thread_id, channel, version FROM checkpoint_blobs
                   WHERE thread_id = 'seed-plain' ORDER BY version LIMIT 1)""",
        )
        (problem,) = (await averify(saver)).problems
        assert (problem.kind, problem.thread_id) == ("no-side-row", "seed-plain")

        await saver.setup()
        assert (await averify(saver)).problems == (problem,)


@pytest.mark.parametrize(
    "lost", ["DROP TABLE opc_migrations", "TRUNCATE opc_migrations"]
)
async def test_a_lost_ledger_of_ours_is_no_damage(
    ours: AsyncOpenPostgresCheckpointer, db: str, lost: LiteralString
) -> None:
    await grow(ours, "t", 3)
    await execute(db, lost)

    assert (await _assert_clean(ours, db)).values == 3


async def test_a_lost_side_table_is_reported_though_the_ledger_records_it(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)
    await execute(db, "DROP TABLE opc_blob_patch")

    for thread_ids in (None, ["t"]):
        report = await averify(ours, thread_ids=thread_ids)
        assert report.problems == tuple(_value("no-side-row", v) for v in ("02", "03"))


async def test_a_setup_during_the_call_makes_no_false_problem(
    upstream_written_db: UpstreamWrittenDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The threads are listed before our tables exist and checked after a patch is put."""
    uri = upstream_written_db.uri
    patches_source = integrity._patches_source
    calls = 0

    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:

        async def after_setup(conn: Any) -> Any:
            nonlocal calls
            calls += 1
            if calls == 2:  # the first thread's, before its snapshot is taken
                await saver.setup()
                await grow(saver, "seed-plain", 3)
            return await patches_source(conn)

        monkeypatch.setattr(integrity, "_patches_source", after_setup)
        report = await averify(saver)

    assert calls == 1 + report.threads
    assert (report.values, report.problems) == (3, ())


async def test_compacted_forked_pruned_copied_and_rehydrated_threads_are_clean(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    uri = upstream_written_db.uri
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.setup()
        assert (await compact(uri)).blobs_compressed > 0
        assert (await _assert_clean(saver, uri)).values > 0

        for thread, delta in (("delta", True), ("plain", False)):
            await run_turns(
                big_graph(delta=delta).compile(checkpointer=saver), thread, 6
            )
            tip = (await read_config(saver, thread)).get("configurable", {})
            for name, history in (("shallow", False), ("fork", True)):
                await afork_thread(
                    saver,
                    thread,
                    f"{thread}-{name}",
                    checkpoint_id=tip["checkpoint_id"],
                    include_history=history,
                )
            await saver.acopy_thread(thread, f"{thread}-copy")
            await saver.aprune([thread], keep_last=2)
        assert (await fetch(uri, "SELECT count(*) > 0 FROM opc_blob_patch")) == [
            (True,)
        ]
        await _assert_clean(saver, uri)

        await rehydrate(uri)
        report = await _assert_clean(saver, uri)
        assert (report.values, report.writes) == (0, 0)


async def test_a_thread_is_read_in_one_snapshot(
    ours: AsyncOpenPostgresCheckpointer, db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Between the keys and the values they name, the thread is pruned and put to."""
    last = await grow(ours, "t", 5)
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

    report = await averify(ours)

    assert changed
    assert (report.values, report.problems) == (5, ())
    assert len(await stored_forms(db, "t")) < 5


async def test_a_thread_written_and_pruned_meanwhile_is_clean(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    last = await grow(ours, "t", 3)
    done = asyncio.Event()

    async def write() -> None:
        nonlocal last
        for step in range(4, 60):
            last = await put_step(ours, last, step, step_value(step))
            await ours.aput_writes(last, [("m", messages(9))], "task")
        done.set()

    async def prune() -> None:
        while not done.is_set():
            # a put got in between: aprune says to retry
            with contextlib.suppress(ForeignKeyViolation, SerializationFailure):
                await ours.aprune(["t"], keep_last=3)
            await asyncio.sleep(0)

    async def check() -> int:
        passes = 0
        while not done.is_set():
            report = await averify(ours)
            assert report.problems == ()
            passes += 1
        return passes

    _, _, passes = await asyncio.gather(write(), prune(), check())

    assert passes > 3
    await _assert_clean(ours, db)
    assert await all_read_back(ours, "t") >= 3


# ── paging, bounds, refusals, the sync saver ─────────────────────────────────


async def test_pages_cover_every_thread_once(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("", "a", "b", "c"):
        await grow(ours, thread, 2)
    only_writes = await put_values(ours, "w", "c", {})
    await ours.aput_writes(only_writes, [("m", messages(9))], "task")

    reports = [await averify(ours, max_threads=2)]
    while reports[-1].more:
        reports.append(
            await averify(ours, max_threads=2, after_thread=reports[-1].last_thread_id)
        )

    assert [(r.threads, r.values, r.writes, r.last_thread_id) for r in reports] == [
        (2, 4, 0, "a"),
        (2, 4, 0, "c"),
        (1, 0, 1, "w"),
    ]
    named = await averify(ours, thread_ids=["b", "b", "absent"], max_threads=1)
    assert named == VerifyReport(2, 2, 0, (), more=False, last_thread_id=None)
    assert (await averify(ours, after_thread="w")).last_thread_id is None
    whole = await averify(ours, max_threads=sys.maxsize)
    assert (whole.threads, whole.more) == (5, False)


async def test_the_threads_are_found_by_one_probe_each(db: str) -> None:
    """Not by reading every row, also on tables Postgres has never analysed."""
    query = _ext_sql.VERIFY_THREADS_SQL.replace("{patches}", "opc_blob_patch")
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            "ALTER TABLE checkpoint_blobs SET (autovacuum_enabled = off)"
        )
        await conn.execute(
            """INSERT INTO checkpoint_blobs (thread_id, channel, version, type)
               SELECT 't' || t, 'm', v, 'empty'
               FROM generate_series(10, 59) t, generate_series(1, 200) v"""
        )
        for analysed in (False, True):
            if analysed:
                await conn.execute("ANALYZE checkpoint_blobs")
            cur = await conn.execute(
                "EXPLAIN (ANALYZE, FORMAT JSON) "
                + query.replace("{after}", _ext_sql.VERIFY_THREADS_AFTER),
                {"after_thread": "t19", "limit": 5},
            )
            ((plans,),) = await cur.fetchall()
            assert 5 <= rows_read(plans[0]["Plan"], "checkpoint_blobs") <= 6


async def test_memory_stays_near_one_batch_and_large_values_go_alone(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    size, versions = 1 << 20, 48
    for i in range(versions):  # random, so each is a full copy as large as its value
        value = random.Random(i).randbytes(size * (4 if i == 7 else 1))
        await put_values(ours, "t", f"{i:03}", {"m": value}, versions={"m": f"{i:03}"})
    # random bytes stay plain; mark them ours so that each is read and decoded
    monkeypatch.setattr(portability, "_STREAM_BATCH_BYTES", 2 * size)
    async with ours.pool.connection() as conn:
        cur = await conn.execute("SELECT version, type, blob FROM checkpoint_blobs")
        for version, typ, blob in await cur.fetchall():
            await conn.execute(
                "UPDATE checkpoint_blobs SET type = %s, blob = %b WHERE version = %s",
                (_patch.FULL_PREFIX + typ, _patch.compress(blob), version),
            )
    gc.collect()

    tracemalloc.start()
    try:
        report = await averify(ours)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert (report.values, report.problems) == (versions, ())
    assert peak < 20 * size


async def test_refusals(ours: AsyncOpenPostgresCheckpointer, fresh_db: str) -> None:
    with pytest.raises(TypeError, match="not a str"):
        await averify(ours, thread_ids="t")
    with pytest.raises(ValueError, match="cannot be combined"):
        await averify(ours, thread_ids=["t"], after_thread="a")
    with pytest.raises(ValueError, match="at least 1"):
        await averify(ours, max_threads=0)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as empty:
        with pytest.raises(MigrationError):
            await averify(empty)


async def test_the_sync_saver_verifies(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await grow(ours, "t", 3)

    def run() -> VerifyReport:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            return verify(saver, thread_ids=["t"])

    assert await asyncio.to_thread(run) == await averify(ours, thread_ids=["t"])


# ── opc verify ───────────────────────────────────────────────────────────────


def _opc(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", "open_postgres_checkpointer", "verify", *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )


async def test_opc_verify_reports_and_exits_1_on_a_problem(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("a b", "t"):
        await ours.aput_writes(
            await grow(ours, thread, 2), [("w", messages(9))], "task"
        )
    clean = _opc(db)
    assert (clean.returncode, clean.stdout) == (
        0,
        "Checked 4 value(s) and 2 pending write(s) in 2 thread(s): 0 problem(s).\n",
    ), clean.stderr
    await execute(
        db,
        "DELETE FROM opc_blob_patch WHERE thread_id = 't'",
    )
    await execute(db, f"UPDATE checkpoint_writes SET {_FLIP} WHERE thread_id = 't'")  # noqa: S608

    first = _opc(db, "--max-threads", "1")
    assert (first.returncode, first.stdout) == (
        0,
        "Checked 2 value(s) and 1 pending write(s) in 1 thread(s): 0 problem(s).\n"
        + "More threads remain; pass '--after-thread=a b' to continue.\n",
    )
    rest = _opc(db, "--after-thread=a b")
    assert (rest.returncode, rest.stdout) == (
        1,
        "Checked 2 value(s) and 1 pending write(s) in 1 thread(s): 2 problem(s).\n"
        + "  no-side-row: thread 't', namespace '', channel 'm', version '02'\n"
        + "  damaged: thread 't', namespace '', channel 'w', pending write 0 of task "
        + "'task', checkpoint 'c02'\n",
    )

    done = _opc(db, "--json", "--thread-id", "t")
    assert done.returncode == 1
    report = json.loads(done.stdout)
    assert [p["kind"] for p in report["problems"]] == ["no-side-row", "damaged"]
    assert (report["threads"], report["values"], report["writes"]) == (1, 2, 1)
