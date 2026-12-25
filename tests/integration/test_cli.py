# pyright: reportPrivateUsage=false
"""Integration tests for the ``opc`` CLI against real PostgreSQL."""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
from datetime import timedelta
from typing import TYPE_CHECKING, LiteralString

import pytest
from psycopg import AsyncConnection
from psycopg.conninfo import make_conninfo

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    _migrations,
    alist_threads,
)
from open_postgres_checkpointer import cli as cli_module
from open_postgres_checkpointer.cli import _sweep

from ._lifecycle import (
    backdate,
    config,
    execute,
    fail_checkpoint_deletes,
    fetch,
    put_checkpoint,
    root_ids,
    tagged,
)

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration


def _run_opc(
    *args: str, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    """Run ``python -m open_postgres_checkpointer`` as a real CLI subprocess."""
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", "open_postgres_checkpointer", *args],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )


def _run_unread(
    *args: str,
    unbuffered: str,
    stderr_too: bool = False,
    module: str = "open_postgres_checkpointer",
) -> subprocess.CompletedProcess[str]:
    """Run a command as ``| head -0`` would leave it, with ``stderr_too`` as after ``2>&1``."""
    reader, writer = os.pipe()
    os.close(reader)
    try:
        return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
            [sys.executable, "-m", module, *args],
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=writer,
            stderr=writer if stderr_too else subprocess.PIPE,
            text=True,
            env={**os.environ, "PYTHONUNBUFFERED": unbuffered},
            timeout=60,
        )
    finally:
        os.close(writer)


async def test_opc_setup_is_idempotent_on_a_fresh_database(fresh_db: str) -> None:
    first = _run_opc("setup", fresh_db, "--json")
    assert first.returncode == 0, first.stderr
    assert json.loads(first.stdout) == {
        "status": "ok",
        "checkpoint_migrations_head": _migrations.HEAD,
        "opc_migrations_head": _migrations.OPC_HEAD,
    }

    # Re-running on an already-migrated database succeeds cleanly (including with --prepare-threshold none).
    second = _run_opc("setup", "--prepare-threshold", "none", fresh_db)
    assert second.returncode == 0, second.stderr
    assert f"checkpoint_migrations={_migrations.HEAD}" in second.stdout
    assert f"opc_migrations={_migrations.OPC_HEAD}" in second.stdout

    # Verify via saver that the database is usable.
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await put_checkpoint(saver, config("t-setup"), "01")
    assert await root_ids(fresh_db, "t-setup") == ["01"]


async def test_opc_setup_honors_pg_env_vars(fresh_db: str) -> None:
    from psycopg.conninfo import conninfo_to_dict

    params = conninfo_to_dict(fresh_db)
    env = dict(os.environ)
    env["PGHOST"] = str(params["host"])
    env["PGPORT"] = str(params["port"])
    env["PGUSER"] = str(params["user"])
    env["PGPASSWORD"] = str(params["password"])
    env["PGDATABASE"] = str(params["dbname"])

    proc = _run_opc("setup", "--json", env=env)
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["status"] == "ok"


async def test_opc_sweep_expires_old_threads_preserves_fresh_and_bounds_batches(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for tid in ("old-1", "old-2", "old-3", "fresh-1"):
            await put_checkpoint(saver, config(tid), "01")
    for tid in ("old-1", "old-2", "old-3"):
        await execute(
            db,
            "UPDATE opc_thread_head SET touched_at = now() - interval '48 hours' WHERE thread_id = %s",
            (tid,),
        )

    # Dry-run previews all 3 expired threads without deleting any.
    preview = _run_opc("sweep", db, "--older-than", "1d", "--dry-run", "--json")
    assert preview.returncode == 0, preview.stderr
    assert json.loads(preview.stdout) == {
        "swept": 3,
        "skipped": 0,
        "failed": 0,
        "more": False,
        "batches": 1,
        "dry_run": True,
    }
    assert await root_ids(db, "old-1") == ["01"]

    # Bounded CronJob sweep: --max-threads 2 --batch-size 1 deletes 2 in 2 batches and reports more=True.
    bounded = _run_opc(
        "sweep",
        db,
        "--older-than",
        "1d",
        "--batch-size",
        "1",
        "--max-threads",
        "2",
        "--json",
    )
    assert bounded.returncode == 0, bounded.stderr
    assert json.loads(bounded.stdout) == {
        "swept": 2,
        "skipped": 0,
        "failed": 0,
        "more": True,
        "batches": 2,
        "dry_run": False,
    }

    # Unbounded drain sweeps the final expired thread and preserves the fresh one.
    drain = _run_opc(
        "sweep",
        db,
        "--older-than",
        "1d",
        "--prepare-threshold",
        "none",
        "--json",
    )
    assert drain.returncode == 0, drain.stderr
    assert json.loads(drain.stdout) == {
        "swept": 1,
        "skipped": 0,
        "failed": 0,
        "more": False,
        "batches": 1,
        "dry_run": False,
    }

    remaining = await fetch(
        db, "SELECT thread_id FROM opc_thread_head ORDER BY thread_id"
    )
    assert remaining == [("fresh-1",)]
    assert await root_ids(db, "fresh-1") == ["01"]


async def test_opc_forwards_calibrate_and_rehydrate_subcommands(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await put_checkpoint(saver, config("t-cli"), "01")

    cal = _run_opc("calibrate", db, "--json", "--max-threads", "5")
    assert cal.returncode == 0, cal.stderr
    cal_data = json.loads(cal.stdout)
    assert cal_data["corpus"]["source_format"] == "opc"
    assert cal_data["corpus"]["threads_sampled"] == 1

    reh = _run_opc("rehydrate", db, "--dry-run")
    assert reh.returncode == 0, reh.stderr
    assert "RehydrateReport(" in reh.stdout


@pytest.mark.parametrize("fate", ["locked", "failing"])
@pytest.mark.parametrize(
    ("max_threads", "swept", "more"),
    [(None, 13, False), (13, 13, False), (12, 12, True), (1, 1, True)],
)
async def test_opc_sweep_tries_a_thread_it_cannot_delete_once(
    db: str, fate: str, max_threads: int | None, swept: int, more: bool
) -> None:
    threads = [f"t{i:02}" for i in range(14)]  # t00 is the longest idle
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for thread in threads:
            await put_checkpoint(saver, config(thread), "01")
    if fate == "failing":
        await fail_checkpoint_deletes(db, "t00", "40001")

    async with await AsyncConnection.connect(db) as holder:
        if fate == "locked":
            await holder.execute(
                "SELECT FROM opc_thread_head WHERE thread_id = 't00' FOR UPDATE"
            )
        summary = await _sweep(
            db, older_than=timedelta(0), batch_size=3, max_threads=max_threads
        )

    assert summary.swept == swept
    assert summary.skipped == (1 if fate == "locked" else 0)
    assert summary.failed == (1 if fate == "failing" else 0)
    assert summary.more is more
    assert await root_ids(db, "t00") == ["01"]


@pytest.mark.parametrize("fate", ["locked", "failing"])
async def test_opc_sweep_tries_each_thread_once_when_it_can_delete_none(
    db: str, fate: str
) -> None:
    threads = ["t0", "t1", "t2", "t3", "t4"]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for thread in threads:
            await put_checkpoint(saver, config(thread), "01")
    if fate == "failing":  # as with a table of the application's own
        await execute(
            db,
            """CREATE TABLE app (t text, ns text, id text,
                                 FOREIGN KEY (t, ns, id) REFERENCES checkpoints)""",
        )
        await execute(
            db,
            """INSERT INTO app
               SELECT thread_id, checkpoint_ns, checkpoint_id FROM checkpoints""",
        )

    async with await AsyncConnection.connect(db) as holder:
        if fate == "locked":
            await holder.execute("SELECT FROM opc_thread_head FOR UPDATE")
        summary = await _sweep(db, older_than=timedelta(0), batch_size=3, max_threads=2)

    assert (summary.swept, summary.more, summary.batches) == (0, False, 3)
    tried = summary.skipped if fate == "locked" else summary.failed
    assert tried == summary.skipped + summary.failed == len(threads)


async def test_opc_sweep_names_a_thread_whose_delete_times_out(db: str) -> None:
    """It takes no place of ``--max-threads``, and the exit code stays 0."""
    await _put_idle(db, "bad", "b", "c")  # the longest idle first
    uri = make_conninfo(db, options="-c lock_timeout=1s")
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(
            "SELECT FROM checkpoints WHERE thread_id = 'bad' FOR UPDATE"
        )
        proc = _run_opc("sweep", uri, "--older-than=1h", "--max-threads=2", "--json")

    assert proc.stderr.startswith("opc sweep: thread 'bad' was not swept: ")
    assert proc.stderr.count("'bad'") == 1  # tried once
    summary = json.loads(proc.stdout)
    assert (proc.returncode, summary["swept"], summary["failed"]) == (0, 2, 1)
    assert await root_ids(db, "bad") == ["01"]


async def test_opc_sweep_goes_past_a_batch_of_locked_threads(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for thread in ("a", "b", "c", "d"):
            await put_checkpoint(saver, config(thread), "01")

    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(
            "SELECT FROM opc_thread_head WHERE thread_id IN ('a', 'b') FOR UPDATE"
        )
        summary = await _sweep(db, older_than=timedelta(0), batch_size=2)

    assert (summary.swept, summary.skipped, summary.more) == (2, 2, False)


async def _put_idle(uri: str, *threads: str, checkpoints: int = 1) -> None:
    """Threads last written two hours ago, each tagged with its first letter as tenant."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        for thread in threads:
            for i in range(checkpoints):
                await put_checkpoint(
                    saver, tagged(thread, tenant=thread[:1]), f"{i + 1:02}"
                )
    for thread in threads:
        await backdate(uri, thread)


@pytest.mark.parametrize(
    "command",
    [
        ("sweep", "--older-than=1h"),
        ("archive", "--older-than=1h"),
        ("thin", "--older-than=1h", "--keep-last=1"),
        ("prune", "--older-than=1h"),
        ("delete", '--filter={"tenant": "t"}', "--yes"),
    ],
    ids=lambda command: command[0],
)
async def test_a_bulk_command_ends_when_its_statement_is_cancelled(
    db: str, tmp_path: Path, command: tuple[str, ...]
) -> None:
    """``pg_cancel_backend`` once the first thread is done. It hits one statement only, so a
    command that started another batch would finish the other threads and exit with 0."""
    await _put_idle(db, "t1", "t2", "t3", checkpoints=2)
    await execute(  # `prune` goes by the checkpoint's own time
        db,
        """UPDATE checkpoints
           SET checkpoint = checkpoint || '{"ts": "2020-01-01T00:00:00+00:00"}'""",
    )
    await execute(db, "CREATE SEQUENCE deletes")
    await execute(
        db,
        """CREATE FUNCTION cancel_once() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
               IF nextval('deletes') = 1 THEN
                   PERFORM pg_cancel_backend(pg_backend_pid()), pg_sleep(30);
               END IF;
               RETURN OLD;
           END $$""",
    )
    await execute(
        db,
        """CREATE TRIGGER cancel_once BEFORE DELETE ON checkpoints FOR EACH ROW
           WHEN (OLD.thread_id = 't2') EXECUTE FUNCTION cancel_once()""",
    )
    if command[0] == "archive":
        command = (*command, f"--output-dir={tmp_path}")

    proc = _run_opc(*command, db)

    assert proc.returncode == 1, proc.stdout
    assert "canceling statement due to user request" in proc.stderr
    assert "Traceback" not in proc.stderr
    assert await root_ids(db, "t1") != ["01", "02"]
    assert await root_ids(db, "t2") == await root_ids(db, "t3") == ["01", "02"]


async def test_opc_sweep_filter_deletes_only_the_matching_threads(db: str) -> None:
    await _put_idle(db, "a1", "a2", "b1")
    sweep = ("sweep", db, "--older-than", "1h", "--filter", '{"tenant": "a"}', "--json")

    preview = _run_opc(*sweep, "--dry-run")
    assert preview.returncode == 0, preview.stderr
    assert json.loads(preview.stdout)["swept"] == 2
    assert await root_ids(db, "a1") == ["01"]

    swept = _run_opc(*sweep)
    assert swept.returncode == 0, swept.stderr
    assert json.loads(swept.stdout)["swept"] == 2
    assert await fetch(db, "SELECT DISTINCT thread_id FROM checkpoints") == [("b1",)]


async def test_opc_sweep_dry_run_names_as_many_threads_as_the_sweep_deletes(
    db: str,
) -> None:
    """The longest idle threads hold a root checkpoint newer than their head, so they are
    skipped. Those do not count towards --max-threads, with --dry-run no more than without."""
    await _put_idle(db, "a", "b", "c", "d", "e")
    await execute(
        db, "UPDATE opc_thread_head SET head_id = '00' WHERE thread_id IN ('a', 'b')"
    )
    sweep = ("sweep", db, "--older-than", "1h", "--max-threads", "2", "--json")

    preview = _run_opc(*sweep, "--dry-run")
    swept = _run_opc(*sweep)

    assert (preview.returncode, swept.returncode) == (0, 0)
    assert json.loads(swept.stdout) == json.loads(preview.stdout) | {"dry_run": False}
    assert json.loads(swept.stdout)["swept"] == 2
    assert await fetch(
        db, "SELECT DISTINCT thread_id FROM checkpoints ORDER BY thread_id"
    ) == [("a",), ("b",), ("e",)]


async def test_opc_sweep_prints_an_error_after_a_delete_without_a_traceback(
    db: str,
) -> None:
    await _put_idle(db, "a", "bad", "c")
    await execute(
        db,
        """CREATE FUNCTION no() RETURNS trigger LANGUAGE plpgsql AS
           $$ BEGIN RAISE EXCEPTION 'kept by the app'; END $$""",
    )
    await execute(
        db,
        """CREATE TRIGGER keep BEFORE DELETE ON checkpoints FOR EACH ROW
           WHEN (OLD.thread_id = 'bad') EXECUTE FUNCTION no()""",
    )

    proc = _run_opc("sweep", db, "--older-than", "1h")

    assert proc.returncode == 1
    assert "opc sweep: asweep_expired stopped after it deleted 1 threads" in proc.stderr
    assert "opc sweep: kept by the app" in proc.stderr
    assert "Traceback" not in proc.stderr


async def test_opc_thin_keeps_the_latest_checkpoints_of_matching_idle_threads(
    db: str,
) -> None:
    await _put_idle(db, "a-idle", "b-idle", checkpoints=3)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for checkpoint_id in ("01", "02", "03"):
            await put_checkpoint(saver, tagged("a-busy", tenant="a"), checkpoint_id)

    proc = _run_opc(
        "thin",
        db,
        "--older-than=1h",
        "--keep-last=2",
        '--filter={"tenant": "a"}',
        "--json",
    )

    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == {
        "thinned": 1,
        "failed": 0,
        "more": False,
        "batches": 1,
        "last_thread_id": "a-idle",
    }
    assert await root_ids(db, "a-idle") == ["02", "03"]
    for untouched in ("a-busy", "b-idle"):
        assert await root_ids(db, untouched) == ["01", "02", "03"]


async def test_opc_thin_names_a_thread_whose_prune_times_out(db: str) -> None:
    await _put_idle(db, "a", "bad", "c", checkpoints=2)
    uri = make_conninfo(db, options="-c lock_timeout=1s")
    async with await AsyncConnection.connect(db) as holder:
        await holder.execute(
            "SELECT FROM checkpoints WHERE thread_id = 'bad' FOR UPDATE"
        )
        proc = _run_opc("thin", uri, "--older-than=1h", "--keep-last=1", "--json")

    assert proc.stderr.startswith("opc thin: thread 'bad' was not thinned: ")
    summary = json.loads(proc.stdout)
    assert (proc.returncode, summary["thinned"], summary["failed"]) == (0, 2, 1)


@pytest.mark.parametrize("on_delete", ["NO ACTION", "RESTRICT"])
@pytest.mark.parametrize(
    ("command", "options", "code", "left"),
    [
        ("thin", ("--older-than=1h", "--keep-last=1"), 0, ["02"]),
        ("prune", ("--older-than=30d",), 0, ["02"]),
        ("delete", ('--filter={"user_id": "u1"}', "--yes"), 1, []),
    ],
    ids=["thin", "prune", "delete"],
)
async def test_opc_says_which_key_of_the_application_keeps_a_thread(
    db: str,
    command: str,
    options: tuple[str, ...],
    code: int,
    left: list[str],
    on_delete: LiteralString,
) -> None:
    """Running it again never helps: the key fails on every run. Postgres 18 has an error of
    its own for ``RESTRICT``."""
    await _put_idle(db, "a", "bad", "c", checkpoints=2)
    await execute(
        db,
        """UPDATE checkpoints SET metadata = metadata || '{"user_id": "u1"}',
                  checkpoint = checkpoint || '{"ts": "2020-01-01T00:00:00+00:00"}'""",
    )
    await execute(
        db,
        f"""CREATE TABLE app (t text, ns text, id text, CONSTRAINT app_keeps
              FOREIGN KEY (t, ns, id) REFERENCES checkpoints ON DELETE {on_delete})""",
    )
    await execute(db, "INSERT INTO app VALUES ('bad', '', '01')")

    proc = _run_opc(command, db, *options, "--json")

    assert proc.stderr.startswith(f"opc {command}: thread 'bad' was not ")
    assert '"app_keeps" on table "app"' in proc.stderr
    assert proc.returncode == code
    assert json.loads(proc.stdout)["failed"] == (["bad"] if command == "delete" else 1)
    assert await root_ids(db, "bad") == ["01", "02"]
    assert [await root_ids(db, t) for t in ("a", "c")] == [left, left]


async def test_opc_thin_stops_at_max_threads_and_its_hint_resumes_the_pass(
    db: str,
) -> None:
    await _put_idle(db, "-it's 1", "t2", "t3", checkpoints=2)
    thin = ("thin", db, "--older-than", "1h", "--keep-last", "1")

    first = _run_opc(*thin, "--max-threads", "1")
    assert first.returncode == 0, first.stderr
    assert "Thinned 1 thread(s) in 1 batch(es) (failed=0, more=true)" in first.stdout
    assert await root_ids(db, "-it's 1") == ["02"]
    assert await root_ids(db, "t2") == ["01", "02"]

    # what a shell makes of the printed argument
    (hint,) = [
        word for word in shlex.split(first.stdout) if word.startswith("--after-thread=")
    ]
    assert hint == "--after-thread=-it's 1"
    # after t2 instead: the cursor, not the first run's work, decides where it starts
    skipping = _run_opc(*thin, "--after-thread=t2", "--json")
    assert json.loads(skipping.stdout)["last_thread_id"] == "t3"
    assert await root_ids(db, "t2") == ["01", "02"]

    rest = _run_opc(*thin, hint)
    assert rest.returncode == 0, rest.stderr
    assert "Thinned 1 thread(s) in 1 batch(es) (failed=0, more=false)" in rest.stdout
    assert "--after-thread" not in rest.stdout
    assert await root_ids(db, "t2") == ["02"]


async def test_opc_thins_hint_names_a_thread_whose_id_is_empty(db: str) -> None:
    await _put_idle(db, "", "t2", checkpoints=2)
    await fail_checkpoint_deletes(db, "", "40001")

    proc = _run_opc("thin", db, "--older-than=1h", "--keep-last=1", "--max-threads=1")

    assert "(failed=1, more=true)" in proc.stdout
    assert "--after-thread=''" in proc.stdout


@pytest.mark.parametrize(
    ("max_threads", "thinned", "batches", "more"),
    [(None, 4, 3, False), (3, 2, 2, True)],
)
async def test_opc_thin_tries_a_thread_it_cannot_prune_once(
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    max_threads: int | None,
    thinned: int,
    batches: int,
    more: bool,
) -> None:
    await _put_idle(db, "t0", "t1", "t2", "t3", "t4", checkpoints=2)
    await fail_checkpoint_deletes(db, "t1", "40001")
    monkeypatch.setattr(cli_module, "DEFAULT_SWEEP_BATCH_SIZE", 2)

    summary = await cli_module._thin(
        db,
        older_than=timedelta(hours=1),
        keep_last=1,
        metadata_filter=None,
        max_threads=max_threads,
        after_thread=None,
        conn_kwargs=None,
    )

    assert (summary.thinned, summary.failed) == (thinned, 1)
    assert (summary.batches, summary.more) == (batches, more)
    assert summary.last_thread_id == ("t4" if max_threads is None else "t2")
    assert await root_ids(db, "t1") == ["01", "02"]


async def test_opc_delete_needs_yes_and_deletes_only_the_named_threads(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for thread in ("t1", "t2", "keep"):
            for checkpoint_id in ("01", "02"):
                await put_checkpoint(saver, config(thread), checkpoint_id, ["value"])
    delete = ("delete", db, "--thread-id", "t1", "--thread-id", "t2")
    # each checkpoint is one row, and so is the list it stores
    rows = [{"thread_id": "t1", "rows": 4}, {"thread_id": "t2", "rows": 4}]

    refused = _run_opc(*delete, "--thread-id", "typo")
    assert refused.returncode == 2
    assert refused.stdout.splitlines() == [
        "Would delete thread 't1': 4 row(s).",
        "Would delete thread 't2': 4 row(s).",
        "Would delete thread 'typo': 0 row(s).",
    ]
    assert "pass --yes" in refused.stderr
    as_json = _run_opc(*delete, "--json")
    assert as_json.returncode == 2
    assert json.loads(as_json.stdout) == {"deleted": False, "threads": rows}
    assert await root_ids(db, "t1") == await root_ids(db, "t2") == ["01", "02"]

    deleted = _run_opc(*delete, "--yes", "--json")
    assert deleted.returncode == 0, deleted.stderr
    assert json.loads(deleted.stdout) == {"deleted": True, "threads": rows}
    for table in ("checkpoints", "checkpoint_blobs", "opc_thread_head"):
        left = await fetch(db, f"SELECT DISTINCT thread_id FROM {table}")  # noqa: S608 -- fixed names
        assert left == [("keep",)]


async def test_opc_delete_that_fails_deletes_none_of_the_threads(db: str) -> None:
    await _put_idle(db, "good", "bad")
    await fail_checkpoint_deletes(db, "bad", "40P01")

    proc = _run_opc("delete", db, "--thread-id=good", "--thread-id=bad", "--yes")

    assert proc.returncode == 1
    assert proc.stderr.startswith("opc delete: injected")
    assert proc.stdout == ""
    assert await root_ids(db, "good") == ["01"]


async def test_opc_threads_pages_through_what_alist_threads_lists(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        # two share a checkpoint ID, as a copied thread does with its source
        for thread, checkpoint_id, tenant in (
            ("old", "01", "a"),
            ("other", "02", "b"),
            ("-it's\x1b[31m 1", "03", "a"),
            ("t3", "03", "a"),
            ("new", "04", "a"),
        ):
            await put_checkpoint(saver, tagged(thread, tenant=tenant), checkpoint_id)
        expected = [
            {
                "thread_id": info.config.get("configurable", {})["thread_id"],
                "checkpoint_id": info.config.get("configurable", {})["checkpoint_id"],
                "created_at": info.created_at,
                "metadata": info.metadata,
            }
            async for info in alist_threads(saver, filter={"tenant": "a"})
        ]
    assert len(expected) == 4
    # a session that refuses every write
    env = {**os.environ, "PGOPTIONS": "-c default_transaction_read_only=on"}
    command = ("threads", db, "--filter", '{"tenant": "a"}')

    whole = _run_opc(*command, "--limit", "4", "--json", env=env)
    assert whole.returncode == 0, whole.stderr
    assert json.loads(whole.stdout) == {"threads": expected, "next_before": None}

    listed: list[str] = []
    hint: list[str] = []
    for _ in expected:
        page = _run_opc(*command, "--limit", "1", *hint, env=env)
        assert page.returncode == 0, page.stderr
        line, *more = page.stdout.splitlines()
        listed.append(line)
        # what a shell makes of the printed argument
        hint = [w for text in more for w in shlex.split(text) if "--before=" in w]
        assert len(hint) == len(more)
    assert not hint
    assert listed == [
        f"{t['created_at']}  {t['checkpoint_id']}  {t['thread_id']!r}  "
        + json.dumps(t["metadata"])
        for t in expected
    ]
    assert not any("\x1b" in line for line in listed)


async def test_opc_threads_is_bounded_by_default(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        for i in range(51):
            await put_checkpoint(saver, config(f"t{i}"), f"{i:02}")
    page = json.loads(_run_opc("threads", db, "--json").stdout)
    assert [t["thread_id"] for t in page["threads"]] == [
        f"t{i}" for i in range(50, 0, -1)
    ]
    rest = _run_opc("threads", db, "--json", "--before", page["next_before"])
    assert [t["thread_id"] for t in json.loads(rest.stdout)["threads"]] == ["t0"]


# the write itself fails, or, for output that fits Python's buffer, only the flush after it
@pytest.mark.parametrize("unbuffered", ["1", ""], ids=["unbuffered", "buffered"])
async def test_a_command_nobody_reads_finishes_its_work_and_exits_with_141(
    db: str, tmp_path: Path, unbuffered: str
) -> None:
    await _put_idle(db, "t", "gone", "swept", "archived")
    bundle = tmp_path / "t.bundle"
    archive = tmp_path / "archive"
    archive.mkdir()
    idle = "--older-than=1h"
    commands = {
        "setup": [db],
        "status": [db],
        "threads": [db],
        "digest": [db],
        "verify": [db],
        "usage": [db, "--top=9"],
        "calibrate": [db],
        "export": [db, "--thread-id=t", f"--output={bundle}"],
        "inspect": [str(bundle)],
        "import": [db, f"--input={bundle}", "--target-thread-id=copy"],
        "delete": [db, "--thread-id=gone", "--yes"],
        "sweep": [db, idle, '--filter={"tenant": "s"}'],
        "archive": [db, idle, '--filter={"tenant": "a"}', f"--output-dir={archive}"],
        "thin": [db, idle, "--keep-last=1"],
        "prune": [db, idle],
        "seed-heads": [db],
        "compact": [db],
        "rehydrate": [db],
    }
    (subcommands,) = (
        action.choices
        for action in cli_module._build_parser()[0]._actions
        if action.dest == "command"
    )
    assert subcommands is not None
    assert set(commands) == set(subcommands)

    ended = {
        command: _run_unread(command, *args, unbuffered=unbuffered)
        for command, args in commands.items()
    }

    assert {
        c: (done.returncode, done.stderr) for c, done in ended.items()
    } == dict.fromkeys(commands, (141, ""))
    left = await fetch(db, "SELECT DISTINCT thread_id FROM checkpoints ORDER BY 1")
    assert left == [("copy",), ("t",)]
    assert len(list(archive.iterdir())) == 1


_UNREACHABLE = "host=127.0.0.1 port=1"


@pytest.mark.parametrize("unbuffered", ["1", ""], ids=["unbuffered", "buffered"])
@pytest.mark.parametrize(
    "command",
    [
        ("import", _UNREACHABLE, "--input=-"),
        ("compact", _UNREACHABLE),
        ("rehydrate", _UNREACHABLE),
        ("threads", "postgresql://u:a@b@h/db"),
    ],
    ids=["import", "compact", "rehydrate", "malformed"],
)
def test_a_failure_nobody_reads_exits_with_1(
    command: tuple[str, ...], unbuffered: str
) -> None:
    done = _run_unread(*command, stderr_too=True, unbuffered=unbuffered)
    assert done.returncode == 1


@pytest.mark.parametrize("unbuffered", ["1", ""], ids=["unbuffered", "buffered"])
@pytest.mark.parametrize("command", ["calibrate", "compact", "rehydrate"])
async def test_a_command_with_a_script_of_its_own_ends_the_same_way(
    db: str, command: str, unbuffered: str
) -> None:
    """``opc-compact`` and the others: they end as ``opc compact`` does."""
    await _put_idle(db, "t")
    module = f"open_postgres_checkpointer.{command}"

    done = _run_unread(db, module=module, unbuffered=unbuffered)
    assert (done.returncode, done.stderr) == (141, "")

    failed = _run_unread(_UNREACHABLE, module=module, unbuffered=unbuffered)
    assert failed.returncode == 1
    assert failed.stderr.startswith(f"{command}: ")
    assert "Traceback" not in failed.stderr

    unheard = _run_unread(
        _UNREACHABLE, module=module, stderr_too=True, unbuffered=unbuffered
    )
    assert unheard.returncode == 1


@pytest.mark.parametrize("unbuffered", ["1", ""], ids=["unbuffered", "buffered"])
def test_a_delete_without_yes_nobody_reads_exits_with_2(
    db: str, unbuffered: str
) -> None:
    done = _run_unread(
        "delete", db, "--thread-id=t", stderr_too=True, unbuffered=unbuffered
    )
    assert done.returncode == 2


@pytest.mark.parametrize("unbuffered", ["1", ""], ids=["unbuffered", "buffered"])
async def test_a_digest_nobody_reads_exits_with_1_after_a_thread_it_missed(
    db: str, unbuffered: str
) -> None:
    await _put_idle(db, "t")
    done = _run_unread(
        "digest", db, "--thread-id=none", "--thread-id=t", unbuffered=unbuffered
    )
    assert done.returncode == 1
    assert done.stderr == "opc digest: thread 'none': it has no rows\n"
