"""``ext.adelete_threads_matching`` and ``opc delete --filter``: every thread with a
checkpoint whose metadata matches goes whole, and no other thread loses a row."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from psycopg import AsyncConnection, sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import QueryCanceled

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    alist_threads,
)
from open_postgres_checkpointer import cli as cli_module
from open_postgres_checkpointer.ext import (
    DeleteReport,
    adelete_threads_matching,
    aexport_thread_stream,
    afork_thread,
    aimport_thread_stream,
    delete_threads_matching,
    matching,
)
from open_postgres_checkpointer.ext import _sql as ext_sql

from ._lifecycle import (
    assert_named,
    config,
    counts,
    fail_checkpoint_deletes,
    fetch,
    put_checkpoint,
    root_ids,
    rows_read,
    tagged,
    wait_for_lock,
)

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration

U1 = {"user_id": "u1"}


async def _threads(uri: str) -> list[str]:
    rows = await fetch(uri, "SELECT thread_id FROM opc_thread_head ORDER BY 1")
    return [r[0] for r in rows]


async def _put(saver: AsyncOpenPostgresCheckpointer, *threads: str) -> None:
    """One checkpoint in each thread, tagged as user u1's."""
    for thread in threads:
        await put_checkpoint(saver, tagged(thread, user_id="u1"), "01", ["v"])


async def test_any_matching_checkpoint_deletes_the_whole_thread_and_no_other(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    # u1's first run is tagged and the last is not, so the listing misses the thread
    await _put(ours, "", "first-run", "u1-latest")
    await put_checkpoint(ours, config("first-run"), "02", ["later"])
    await ours.aput_writes(config("first-run", "02"), [("m", ["w"])], "task")
    # only a subgraph's checkpoint is tagged
    await put_checkpoint(ours, config("subgraph"), "01", ["v"])
    sub: RunnableConfig = {
        **config("subgraph", checkpoint_ns="sub:1"),
        "metadata": U1,
    }
    await put_checkpoint(ours, sub, "02", ["v"])
    await put_checkpoint(ours, tagged("u2", user_id="u2"), "01", ["v"])
    await put_checkpoint(ours, tagged("u10", user_id="u10"), "01", ["v"])
    await put_checkpoint(ours, config("untagged"), "01", ["v"])
    others = {t: await counts(db, t) for t in ("u2", "u10", "untagged")}
    everyone = await _threads(db)
    listed = {
        t.config.get("configurable", {})["thread_id"]
        async for t in alist_threads(ours, filter=U1)
    }
    assert listed == {"", "u1-latest"}
    want = DeleteReport(
        thread_ids=("", "first-run", "subgraph", "u1-latest"),
        failed=(),
        more=False,
        last_thread_id="u1-latest",
    )

    assert await adelete_threads_matching(ours, U1, dry_run=True) == want
    assert await _threads(db) == everyone
    assert await root_ids(db, "first-run") == ["01", "02"]

    assert await adelete_threads_matching(ours, U1) == want
    for thread in want.thread_ids:
        assert not any((await counts(db, thread)).values())
    assert await _threads(db) == ["u10", "u2", "untagged"]
    assert {t: await counts(db, t) for t in others} == others
    nothing = DeleteReport((), (), more=False, last_thread_id=None)
    assert await adelete_threads_matching(ours, U1) == nothing


@pytest.mark.parametrize("how", ["copy", "fork", "import"])
async def test_a_copy_keeps_its_sources_metadata_and_matches_too(
    ours: AsyncOpenPostgresCheckpointer, db: str, how: str
) -> None:
    await _put(ours, "a")
    if how == "copy":
        await ours.acopy_thread("a", "b")
    elif how == "fork":
        await afork_thread(ours, "a", "b", checkpoint_id="01")
    else:
        await aimport_thread_stream(
            ours, aexport_thread_stream(ours, "a"), target_thread_id="b"
        )
    head = await ours.aget_tuple(config("b"))
    assert head is not None
    await put_checkpoint(ours, {**head.config, "metadata": {"user_id": "u2"}}, "02")

    report = await adelete_threads_matching(ours, U1)

    assert report.thread_ids == ("a", "b")
    assert await _threads(db) == []


@pytest.mark.parametrize("dry_run", [False, True])
async def test_a_loop_from_the_cursor_reaches_every_thread_once(
    ours: AsyncOpenPostgresCheckpointer, db: str, dry_run: bool
) -> None:
    await _put(ours, "", "a", "b", "c", "d")
    await fail_checkpoint_deletes(db, "a", "40P01")
    whole = await adelete_threads_matching(
        ours, U1, dry_run=True, max_threads=sys.maxsize
    )
    assert (len(whole.thread_ids), whole.more) == (5, False)

    pages: list[DeleteReport] = []
    while not pages or pages[-1].more:
        after = pages[-1].last_thread_id if pages else None
        pages.append(
            await adelete_threads_matching(
                ours, U1, dry_run=dry_run, max_threads=2, after_thread=after
            )
        )

    assert [p.last_thread_id for p in pages] == ["a", "c", "d"]
    if dry_run:
        assert [p.thread_ids for p in pages] == [("", "a"), ("b", "c"), ("d",)]
        assert len(await _threads(db)) == 5
    else:
        assert [p.thread_ids for p in pages] == [("",), ("b", "c"), ("d",)]
        assert [p.failed for p in pages] == [("a",), (), ()]
        assert await _threads(db) == ["a"]
        assert await root_ids(db, "a") == ["01"]


@pytest.mark.parametrize("sqlstate", ["23001", "23503", "40001", "40P01"])
async def test_a_thread_whose_delete_fails_is_named_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    sqlstate: str,
) -> None:
    await _put(ours, "bad", "good")
    await fail_checkpoint_deletes(db, "bad", sqlstate)

    report = await adelete_threads_matching(ours, U1)

    assert report == DeleteReport(
        thread_ids=("good",), failed=("bad",), more=False, last_thread_id="good"
    )
    assert await _threads(db) == ["bad"]
    assert_named(caplog, "bad", sqlstate)


_HOLD_BAD = "SELECT FROM checkpoints WHERE thread_id = 'bad' FOR UPDATE"


@pytest.mark.parametrize("setting", ["statement_timeout", "lock_timeout"])
async def test_a_thread_whose_delete_times_out_is_named_and_the_pass_goes_on(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    caplog: pytest.LogCaptureFixture,
    setting: str,
) -> None:
    """Every pass goes in ``thread_id`` order, so one that ended here would never reach the
    threads after it."""
    await _put(ours, "a", "bad", "c")
    uri = make_conninfo(db, options=f"-c {setting}=1s")
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver,
        await AsyncConnection.connect(db) as holder,
    ):
        await holder.execute(_HOLD_BAD)
        report = await adelete_threads_matching(saver, U1)

    assert report == DeleteReport(
        thread_ids=("a", "c"), failed=("bad",), more=False, last_thread_id="c"
    )
    assert await _threads(db) == ["bad"]
    assert await root_ids(db, "bad") == ["01"]
    (record,) = [r for r in caplog.records if r.name == matching.__name__]
    assert "'bad'" in record.getMessage()


async def test_a_delete_that_is_cancelled_on_the_server_ends_the_pass(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """``pg_cancel_backend`` has the SQLSTATE of a statement timeout."""
    await _put(ours, "a", "bad", "c")
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(_HOLD_BAD)
        deleting = asyncio.create_task(adelete_threads_matching(ours, U1))
        await wait_for_lock(db, marker="checkpoints")
        cancelled = await fetch(
            db,
            """SELECT pg_cancel_backend(pid) FROM pg_stat_activity
               WHERE wait_event_type = 'Lock' AND datname = current_database()""",
        )
        assert cancelled == [(True,)]
        with pytest.raises(QueryCanceled, match="user request"):
            await deleting

    assert await _threads(db) == ["bad", "c"]


@pytest.mark.parametrize(
    "bad",
    [
        {},
        {"user_id": "u1\x00"},
        {"user_id": "\ud800"},
        {"user": {"score": [float("nan")]}},
        {"score": float("inf")},
    ],
    ids=["empty", "nul", "surrogate", "nan", "inf"],
)
async def test_a_filter_postgres_cannot_hold_or_that_is_empty_deletes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str, bad: dict[str, Any]
) -> None:
    await _put(ours, "t")
    for dry_run in (True, False):
        with pytest.raises(ValueError, match="filter"):
            await adelete_threads_matching(ours, bad, dry_run=dry_run)
    assert await _threads(db) == ["t"]


async def test_the_sync_twin_passes_every_argument_on(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _put(ours, "a", "b", "c")

    def delete() -> tuple[DeleteReport, DeleteReport]:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            preview = delete_threads_matching(saver, U1, dry_run=True)
            return preview, delete_threads_matching(
                saver, U1, max_threads=1, after_thread="a"
            )

    preview, report = await asyncio.to_thread(delete)

    assert preview.thread_ids == ("a", "b", "c")
    assert report == DeleteReport(("b",), (), more=True, last_thread_id="b")
    assert await _threads(db) == ["a", "c"]


# ── what a page reads ───────────────────────────────────────────────────────────────────


def _scans(plan: dict[str, Any]) -> int:
    """How often the plan starts a scan of ``checkpoints``."""
    own = plan["Actual Loops"] if plan.get("Relation Name") == "checkpoints" else 0
    return own + sum(_scans(p) for p in plan.get("Plans", []))


@pytest.mark.parametrize("mode", ["force_custom_plan", "force_generic_plan"])
@pytest.mark.parametrize("key", ["rare", "usual", "absent"])
@pytest.mark.parametrize("after", [None, "t150"])
async def test_a_page_reads_the_checkpoints_table_once_at_most(
    db: str, mode: str, key: str, after: str | None
) -> None:
    threads, history = 200, 20
    text: LiteralString = (
        ext_sql.MATCHING_THREADS_SQL.replace("%(filter)s", "$1")
        .replace("%(after_thread)s", "$2")
        .replace("%(limit)s", "$3")
    )
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint,
                                     metadata)
            SELECT 't' || t, '', lpad(i::text, 6, '0'), '{"v": 4}',
                   jsonb_build_object('k', CASE WHEN t = 7 THEN 'rare' ELSE 'usual' END)
            FROM generate_series(1, %s) t, generate_series(1, %s) i
            """,
            (threads, history),
        )
        await conn.execute("VACUUM ANALYZE checkpoints")
        # a parallel scan splits one read over its workers, which would count as loops
        await conn.execute("SET max_parallel_workers_per_gather = 0")
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        await conn.execute("PREPARE page (jsonb, text, bigint) AS " + text)
        cur = await conn.execute(
            sql.SQL(
                "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE page ({}, {}, 11)"
            ).format(sql.Literal(json.dumps({"k": key})), sql.Literal(after))
        )
        row = await cur.fetchone()
    assert row is not None
    plan = row[0][0]["Plan"]

    assert _scans(plan) == 1
    assert rows_read(plan, "checkpoints") <= threads * history


# ── opc delete --filter ─────────────────────────────────────────────────────────────────


def _opc_delete(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", "open_postgres_checkpointer", "delete", *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )


async def test_opc_delete_by_filter_previews_and_needs_yes(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _put(ours, "a", "b")
    await put_checkpoint(ours, config("a"), "02")
    await put_checkpoint(ours, tagged("other", user_id="u2"), "01")
    delete = (db, '--filter={"user_id": "u1"}')
    named = [{"thread_id": "a"}, {"thread_id": "b"}]

    refused = _opc_delete(*delete)
    assert refused.returncode == 2
    assert "pass --yes" in refused.stderr
    preview = _opc_delete(*delete, "--dry-run")
    assert preview.returncode == 0, preview.stderr
    assert preview.stdout == refused.stdout
    assert preview.stdout.splitlines() == [
        "Would delete thread 'a'.",
        "Would delete thread 'b'.",
    ]
    as_json = _opc_delete(*delete, "--dry-run", "--json")
    assert json.loads(as_json.stdout) == {
        "deleted": False,
        "threads": named,
        "failed": [],
    }
    by_id = _opc_delete(db, "--thread-id=a", "--dry-run")
    assert by_id.returncode == 0, by_id.stderr
    assert by_id.stdout.startswith("Would delete thread 'a': ")
    assert await _threads(db) == ["a", "b", "other"]

    deleted = _opc_delete(*delete, "--yes", "--json")
    assert deleted.returncode == 0, deleted.stderr
    assert json.loads(deleted.stdout) == {
        "deleted": True,
        "threads": named,
        "failed": [],
    }
    assert await _threads(db) == ["other"]
    again = _opc_delete(*delete, "--yes")
    assert (again.returncode, again.stdout) == (0, "No thread matches.\n")


async def test_opc_delete_by_filter_pages_past_a_failure_and_exits_with_1(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _put(ours, "a", "b", "c", "d", "e")
    await fail_checkpoint_deletes(db, "b", "40001")
    monkeypatch.setattr(cli_module, "_DELETE_PAGE", 2)

    result = await cli_module._delete_matching(
        db, metadata_filter=U1, yes=True, conn_kwargs=None
    )
    assert [t["thread_id"] for t in result["threads"]] == ["a", "c", "d", "e"]
    assert result["failed"] == ["b"]

    proc = _opc_delete(db, '--filter={"user_id": "u1"}', "--yes")
    assert proc.returncode == 1
    assert proc.stderr.startswith("opc delete: not deleted: 'b'. Run it again")
    assert await _threads(db) == ["b"]


async def test_opc_delete_by_filter_says_why_a_thread_timed_out(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _put(ours, "a", "bad", "c")
    uri = make_conninfo(db, options="-c lock_timeout=1s")
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(_HOLD_BAD)
        proc = _opc_delete(uri, '--filter={"user_id": "u1"}', "--yes")

    assert proc.stdout.splitlines() == ["Deleted thread 'a'.", "Deleted thread 'c'."]
    assert proc.stderr.startswith("opc delete: thread 'bad' was not deleted: ")
    assert "opc delete: not deleted: 'bad'. Run it again" in proc.stderr
    assert proc.returncode == 1
    assert await _threads(db) == ["bad"]
