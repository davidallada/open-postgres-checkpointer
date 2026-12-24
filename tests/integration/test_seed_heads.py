# pyright: reportPrivateUsage=false
"""``ext.aseed_thread_heads`` (ADR-0066): threads upstream's saver created after ``setup()``
get the head row a sweep finds them by, and the fence decides as it did without it."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any, LiteralString, cast

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.types import Command
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    SweepReport,
    ThreadConflictError,
    _sql,
)
from open_postgres_checkpointer._migrations import OPC_MIGRATIONS
from open_postgres_checkpointer.compact import compact
from open_postgres_checkpointer.ext import (
    SeedReport,
    aseed_thread_heads,
    heads,
    seed_thread_heads,
)

from ._lifecycle import (
    META,
    backdate,
    barrier,
    config,
    continuing_config,
    counts,
    execute,
    fetch,
    head_row,
    id_versioned_checkpoint,
    install_barrier,
    newest_root_id,
    put_checkpoint,
    read_config,
    root_ids,
    rows_read,
    run_turns,
    user_message,
)
from .conftest import _Chat, _chat_graph, _interrupt_graph, _subgraph_graph
from .test_cli import _run_opc

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration

_HANG = 30  # a hang guard, not a latency claim


async def _upstream_puts(db: str, thread: str, *ids: str, value: Any = "v") -> None:
    """Upstream's saver writes a chain of root checkpoints ``ids`` to ``thread``."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        conf: RunnableConfig = config(thread)
        for checkpoint_id in ids:
            cp = id_versioned_checkpoint(checkpoint_id, value)
            conf = await upstream.aput(conf, cp, META, dict(cp["channel_versions"]))


async def _seeded(saver: AsyncOpenPostgresCheckpointer) -> tuple[str, ...]:
    async with asyncio.timeout(_HANG):
        return (await aseed_thread_heads(saver)).thread_ids


# ── which threads, and which row ─────────────────────────────────────────────────────────


async def test_threads_upstream_created_after_setup_get_the_backfills_row(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        for name, graph in (
            ("chat", _chat_graph(_Chat)),
            ("child", _subgraph_graph()),
            ("asks", _interrupt_graph()),
        ):
            await run_turns(graph.compile(checkpointer=upstream), name, 2)
        cp = id_versioned_checkpoint("01")
        await upstream.aput(config("sub-only", checkpoint_ns="c:1"), cp, META, {})
        await upstream.aput(config("bare"), cp, META, {})  # no value, no write
    await put_checkpoint(ours, config("ours"), "01")
    before = await head_row(db, "ours")

    assert await _seeded(ours) == ("asks", "bare", "chat", "child", "sub-only")

    assert await head_row(db, "ours") == before
    assert await head_row(db, "sub-only") == (None, 0)
    for thread in ("asks", "bare", "chat", "child"):
        assert await head_row(db, thread) == (await newest_root_id(db, thread), 0)
    assert await _seeded(ours) == ()

    # the same rows as migration 6 writes, statement for statement
    rows: LiteralString = (
        "SELECT thread_id, head_id, seq, claim_id, claim_seq FROM opc_thread_head"
    )
    seeded = set(await fetch(db, rows))
    (backfill,) = (m for m in OPC_MIGRATIONS if "INSERT INTO opc_thread_head" in m)
    await execute(db, "DELETE FROM opc_thread_head WHERE thread_id <> 'ours'")
    await execute(db, cast("LiteralString", backfill))
    assert set(await fetch(db, rows)) == seeded


async def test_a_seeded_thread_expires_one_idle_period_after_the_seeding(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "t", "01", "02")
    await _upstream_puts(db, "active", "01")
    assert await ours.asweep_expired(timedelta(0)) == SweepReport(0, 0, 0, False)

    await _seeded(ours)

    hour = timedelta(hours=1)
    assert await ours.asweep_expired(hour) == SweepReport(0, 0, 0, False)
    await _upstream_puts(db, "active", "02")  # upstream goes on with it
    for thread in ("t", "active"):
        await backdate(db, thread)
    report = await ours.asweep_expired(hour)
    assert (report.thread_ids, report.skipped) == (("t",), 1)
    assert not any((await counts(db, "t")).values())
    await backdate(db, "active")
    assert (await ours.asweep_expired(hour)).thread_ids == ("active",)


async def test_a_pass_resumes_and_a_dry_run_writes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    names = ["", "a", "b", "c", "d"]
    for name in names:
        await _upstream_puts(db, name, "01")
    await put_checkpoint(ours, config("bb"), "01")  # has a head row: passed over

    whole = SeedReport(tuple(names), more=False, last_thread_id="d")
    assert await aseed_thread_heads(ours, dry_run=True) == whole
    assert await aseed_thread_heads(ours, max_threads=5, dry_run=True) == whole
    assert await head_row(db, "a") is None

    first = await aseed_thread_heads(ours, max_threads=2)
    assert first == SeedReport(("", "a"), more=True, last_thread_id="a")
    await ours.adelete_thread("a")  # the cursor's thread may go
    second = await aseed_thread_heads(
        ours, max_threads=2, after_thread=first.last_thread_id
    )
    assert second == SeedReport(("b", "c"), more=True, last_thread_id="c")
    # a call without the cursor finds what is left as well
    assert await aseed_thread_heads(ours) == SeedReport(("d",), False, "d")
    assert await aseed_thread_heads(ours) == SeedReport((), False, None)


# ── the fence decides as without the row ─────────────────────────────────────────────────


async def _outcome(put: Awaitable[Any]) -> str:
    try:
        await put
    except ThreadConflictError:
        return "refused"
    return "admitted"


async def _two_runs(saver: AsyncOpenPostgresCheckpointer, seed: Any) -> list[str]:
    a, b = await read_config(saver, "t"), await read_config(saver, "t")
    await seed()
    return [
        await _outcome(put_checkpoint(saver, a, "03")),
        await _outcome(put_checkpoint(saver, b, "04")),
        await _outcome(put_checkpoint(saver, continuing_config(a, "03"), "05")),
    ]


async def _two_resumes(saver: AsyncOpenPostgresCheckpointer, seed: Any) -> list[str]:
    a, b = await read_config(saver, "t"), await read_config(saver, "t")
    await seed()
    return [
        await _outcome(saver.aput_writes(a, [("m", 1)], "task")),
        await _outcome(saver.aput_writes(b, [("m", 2)], "task")),
        await _outcome(put_checkpoint(saver, b, "04")),
        await _outcome(put_checkpoint(saver, a, "03")),
    ]


async def _time_travel(saver: AsyncOpenPostgresCheckpointer, seed: Any) -> list[str]:
    old, new = await read_config(saver, "t", "01"), await read_config(saver, "t")
    await seed()
    return [
        await _outcome(put_checkpoint(saver, old, "03")),
        await _outcome(put_checkpoint(saver, new, "04")),
    ]


async def _deleted_under_it(
    saver: AsyncOpenPostgresCheckpointer, seed: Any
) -> list[str]:
    read = await read_config(saver, "t")
    await seed()
    await execute(_uri(saver), "DELETE FROM checkpoints WHERE thread_id = 't'")
    return [
        await _outcome(saver.aput_writes(read, [("m", 1)], "task")),
        await _outcome(put_checkpoint(saver, read, "03")),
    ]


async def _upstream_moves_it_on(
    saver: AsyncOpenPostgresCheckpointer, seed: Any
) -> list[str]:
    before = await read_config(saver, "t")
    await seed()
    async with AsyncPostgresSaver.from_conn_string(_uri(saver)) as upstream:
        await upstream.aput(config("t", "02"), id_versioned_checkpoint("03"), META, {})
    after = await read_config(saver, "t")
    return [
        await _outcome(put_checkpoint(saver, after, "04")),
        await _outcome(put_checkpoint(saver, before, "05")),
    ]


def _uri(saver: AsyncOpenPostgresCheckpointer) -> str:
    conninfo = saver.pool.conninfo
    assert isinstance(conninfo, str)
    return conninfo


@pytest.mark.parametrize("seeding", ["never", "before-the-read", "after-the-read"])
@pytest.mark.parametrize(
    ("scenario", "expected"),
    [
        (_two_runs, ["admitted", "refused", "admitted"]),
        (_two_resumes, ["admitted", "refused", "refused", "admitted"]),
        (_time_travel, ["admitted", "refused"]),
        (_deleted_under_it, ["refused", "refused"]),
        (_upstream_moves_it_on, ["admitted", "refused"]),
    ],
)
async def test_the_fence_decides_the_same_with_and_without_a_seeded_row(
    ours: AsyncOpenPostgresCheckpointer,
    db: str,
    scenario: Callable[[AsyncOpenPostgresCheckpointer, Any], Awaitable[list[str]]],
    expected: list[str],
    seeding: str,
) -> None:
    await _upstream_puts(db, "t", "01", "02")

    async def seed() -> None:
        if seeding == "after-the-read":
            assert await _seeded(ours) == ("t",)

    if seeding == "before-the-read":
        assert await _seeded(ours) == ("t",)
    assert await scenario(ours, seed) == expected


async def test_a_run_and_a_resume_in_flight_on_an_upstream_thread_go_on(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The seeding lands after our saver read the thread and before its first write."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await run_turns(_chat_graph(_Chat).compile(checkpointer=upstream), "run", 1)
        asks = _interrupt_graph().compile(checkpointer=upstream)
        await asks.ainvoke(user_message("hi"), config("resume"))

    class SeedingAfterRead(AsyncOpenPostgresCheckpointer):
        async def aget_tuple(self, config: RunnableConfig) -> Any:
            read = await super().aget_tuple(config)
            seeded.extend(await _seeded(ours))
            return read

    seeded: list[str] = []
    async with SeedingAfterRead.from_conn_string(db) as saver:
        run = _chat_graph(_Chat).compile(checkpointer=saver)
        out = await run.ainvoke(user_message("again"), config("run"))
        resumed = await (
            _interrupt_graph()
            .compile(checkpointer=saver)
            .ainvoke(Command(resume="yes"), config("resume"))
        )
    assert sorted(seeded) == ["resume", "run"]
    assert len(out["messages"]) == 4
    assert "__interrupt__" not in resumed
    for thread in ("run", "resume"):
        row = await head_row(db, thread)
        assert row is not None
        assert row[0] == await newest_root_id(db, thread)
        assert row[1] > 0


# ── races, in both orders ────────────────────────────────────────────────────────────────


async def test_a_seed_behind_an_uncommitted_put_leaves_the_puts_row(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "t", "01")
    read = await read_config(ours, "t")
    await install_barrier(db, "checkpoints", "t")
    async with barrier(db) as held:
        put = asyncio.create_task(put_checkpoint(ours, read, "02"))
        await held.reached()
        seed = asyncio.create_task(aseed_thread_heads(ours))
        await held.reached(2)  # it waits for the put's row
        await held.release()
        await put
        report = await seed
    assert report == SeedReport((), more=False, last_thread_id="t")
    row = await head_row(db, "t")
    assert row is not None
    assert row[0] == "02"
    assert row[1] > 0


@pytest.mark.parametrize("write", ["put", "writes", "tokenless"])
async def test_a_put_behind_an_uncommitted_seed_is_admitted(
    ours: AsyncOpenPostgresCheckpointer, db: str, write: str
) -> None:
    await _upstream_puts(db, "t", "01")
    read = await read_config(ours, "t")
    await install_barrier(db, "opc_thread_head", "t")
    async with barrier(db) as held:
        seed = asyncio.create_task(aseed_thread_heads(ours))
        await held.reached()
        call: Any = (
            ours.aput_writes(read, [("m", 1)], "task")
            if write == "writes"
            else put_checkpoint(
                ours, read if write == "put" else config("t", "01"), "02"
            )
        )
        waiting = asyncio.create_task(call)
        await held.reached(2)
        await held.release()
        assert (await seed).thread_ids == ("t",)
        await waiting
    row = await head_row(db, "t")
    assert row is not None
    assert row[0] == ("01" if write == "writes" else "02")
    assert row[1] > 0


async def _check_lone_row_is_harmless_and_swept(
    saver: AsyncOpenPostgresCheckpointer, db: str, read: RunnableConfig
) -> None:
    """A head row whose thread is gone: a run that read the thread is refused, a new thread
    of that id starts, and a sweep deletes the row."""
    assert await root_ids(db, "t") == []
    assert await head_row(db, "t") == ("02", 0)
    assert await _outcome(saver.aput_writes(read, [("m", 1)], "task")) == "refused"
    assert await _outcome(put_checkpoint(saver, read, "03")) == "refused"
    assert await _seeded(saver) == ()

    assert (await saver.asweep_expired(timedelta(0))).thread_ids == ("t",)
    assert await head_row(db, "t") is None

    await execute(
        db,
        "INSERT INTO opc_thread_head (thread_id, head_id, seq) VALUES ('t', '02', 0)",
    )
    app = _chat_graph(_Chat).compile(checkpointer=saver)
    out = await app.ainvoke(user_message("a new thread"), config("t"))
    assert len(out["messages"]) == 2
    row = await head_row(db, "t")
    assert row is not None
    assert row[0] == await newest_root_id(db, "t")


async def test_a_seed_during_an_uncommitted_delete_leaves_a_harmless_row(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "t", "01", "02")
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await upstream.aput_writes(config("t", "02"), [("m", "v")], "task")
    read = await read_config(ours, "t")
    # the delete's last statement, after it has looked for a head row
    await install_barrier(db, "checkpoint_writes", "t", "DELETE")
    async with barrier(db) as held:
        delete = asyncio.create_task(ours.adelete_thread("t"))
        await held.reached()
        assert await _seeded(ours) == ("t",)
        await held.release()
        await delete
    await _check_lone_row_is_harmless_and_swept(ours, db, read)


async def test_a_seed_before_a_delete_looks_for_the_head_row_goes_with_the_thread(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "t", "01", "02")
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        delete = asyncio.create_task(ours.adelete_thread("t"))
        await held.reached()
        assert await _seeded(ours) == ("t",)
        await held.release()
        await delete

    assert await head_row(db, "t") is None


async def test_a_delete_during_an_uncommitted_seed_leaves_a_harmless_row(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "t", "01", "02")
    read = await read_config(ours, "t")
    await install_barrier(db, "opc_thread_head", "t")
    async with barrier(db) as held:
        seed = asyncio.create_task(aseed_thread_heads(ours))
        await held.reached()
        async with asyncio.timeout(_HANG):
            await ours.adelete_thread("t")
        await held.release()
        await seed
    await _check_lone_row_is_harmless_and_swept(ours, db, read)


async def test_a_delete_before_or_after_the_seed_leaves_no_row(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "t", "01")
    await _seeded(ours)
    await ours.adelete_thread("t")
    assert await head_row(db, "t") is None

    # found, then deleted before its own statement
    await _upstream_puts(db, "t", "01")
    await ours.adelete_thread("t")
    assert not await ours._fetch(heads.SEED_HEAD_SQL, {"thread_id": "t"})
    assert await head_row(db, "t") is None


async def test_a_seed_and_a_sweep_at_once(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "t", "01")
    await install_barrier(db, "opc_thread_head", "t")
    async with barrier(db) as held:  # the seed first: the sweep does not see its row
        seed = asyncio.create_task(aseed_thread_heads(ours))
        await held.reached()
        async with asyncio.timeout(_HANG):
            assert await ours.asweep_expired(timedelta(0)) == SweepReport(
                0, 0, 0, False
            )
        await held.release()
        await seed
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:  # the sweep first: the seed sees a row, and skips
        sweep = asyncio.create_task(ours.asweep_expired(timedelta(0)))
        await held.reached()
        assert await _seeded(ours) == ()
        await held.release()
        assert (await sweep).thread_ids == ("t",)
    assert await head_row(db, "t") is None


async def test_a_seed_and_a_prune_at_once(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    for thread in ("t", "u"):
        await _upstream_puts(db, thread, "01", "02", "03")
    await install_barrier(db, "checkpoints", "t", "DELETE")
    await install_barrier(db, "opc_thread_head", "u")
    async with barrier(db) as held:
        prune = asyncio.create_task(ours.aprune(["t"]))
        await held.reached()
        seed = asyncio.create_task(aseed_thread_heads(ours))  # t, then held at u
        await held.reached(2)
        async with asyncio.timeout(_HANG):
            await ours.aprune(["u"])
        await held.release()
        await prune
        assert (await seed).thread_ids == ("t", "u")
    for thread in ("t", "u"):
        assert await root_ids(db, thread) == ["03"]
        assert await head_row(db, thread) == ("03", 0)


async def test_a_seed_and_a_compact_at_once(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "t", "01", value=["word " * 2000])
    await _upstream_puts(db, "u", "01", value=["word " * 2000])
    # compact first: its transaction holds the row it inserted for `t`
    async with await AsyncConnection.connect(db) as compacting:
        cur = await compacting.execute(_sql.COMPACT_SEED_HEAD_SQL, {"thread_id": "t"})
        assert cur.rowcount == 1
        seed = asyncio.create_task(aseed_thread_heads(ours))
        async with barrier(db) as held:
            await held.reached()
        # waiting for `t`, it holds no row of `u`: a run there is not held up
        async with asyncio.timeout(_HANG):
            await put_checkpoint(ours, await read_config(ours, "u"), "02")
        await compacting.commit()
        assert (await seed).thread_ids == ()
    assert await head_row(db, "t") == ("01", 0)

    # the seed first: compact passes over the thread, as over any that is being written
    await execute(db, "DELETE FROM opc_thread_head WHERE thread_id = 't'")
    await install_barrier(db, "opc_thread_head", "t")
    async with barrier(db) as held:
        seed = asyncio.create_task(aseed_thread_heads(ours))
        await held.reached()
        assert (await compact(db, thread_ids=["t"])).threads_skipped_locked == 1
        await held.release()
        assert (await seed).thread_ids == ("t",)
    assert (await compact(db, thread_ids=["t"])).threads_compacted == 1


async def test_two_seedings_at_once_seed_each_thread_once(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    names = [f"t{i:02}" for i in range(20)]
    for name in names:
        await _upstream_puts(db, name, "01")
    reports = await asyncio.gather(*(aseed_thread_heads(ours) for _ in range(3)))
    assert sorted(t for r in reports for t in r.thread_ids) == names


# ── cost, and the other ways in ──────────────────────────────────────────────────────────


@pytest.mark.parametrize("analysed", [True, False])
@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
async def test_a_pass_probes_an_index_per_thread(
    db: str, mode: str, analysed: bool
) -> None:
    """Also with no statistics, and however many checkpoints a thread holds. The old thread
    `a` holds most rows, so a scan of the listing index, newest first, would read them all."""
    threads, each = 300, 5_000
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for table in ("checkpoints", "opc_thread_head"):
            await conn.execute(
                sql.SQL("ALTER TABLE {} SET (autovacuum_enabled = false)").format(
                    sql.Identifier(table)
                )
            )
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
            SELECT 'a', ns, lpad(i::text, 6, '0'), '{}'::jsonb
            FROM generate_series(1, %(each)s) i, (VALUES (''), ('s:1')) v(ns)
            UNION ALL
            SELECT 't' || lpad(k::text, 4, '0'), '', '9' || lpad(k::text, 6, '0'), '{}'::jsonb
            FROM generate_series(1, %(threads)s) k
            """,
            {"each": each, "threads": threads},
        )
        await conn.execute(
            """
            INSERT INTO opc_thread_head (thread_id, seq)
            SELECT 't' || lpad(k::text, 4, '0'), 0 FROM generate_series(1, %s) k
            WHERE k %% 10 > 0
            """,
            (threads,),
        )
        if analysed:
            await conn.execute("VACUUM ANALYZE checkpoints, opc_thread_head")
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        walk = threads + 2  # each thread once, and a rounded average of rows per loop
        statements: tuple[tuple[LiteralString, LiteralString, LiteralString, int], ...]
        statements = (
            ("first (bigint)", heads.MISSING_HEADS_FIRST_SQL, "first (1000)", walk),
            (
                "after (bigint, text)",
                heads.MISSING_HEADS_AFTER_SQL,
                "after (9, '')",
                99,
            ),
            ("seed (bigint, text)", heads.SEED_HEAD_SQL, "seed (0, 'a')", 2),
        )
        dollars: tuple[tuple[LiteralString, LiteralString], ...] = (
            ("$1", "%(limit)s"),
            ("$2", "%(after_thread)s"),
            ("$2", "%(thread_id)s"),
        )
        for name, text, call, most in statements:
            for dollar, parameter in dollars:
                text = text.replace(parameter, dollar)
            await conn.execute("PREPARE " + name + " AS " + text)
            explain: LiteralString = (
                "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE " + call
            )
            row = await (await conn.execute(explain)).fetchone()
            assert row is not None
            plan = row[0][0]["Plan"]
            assert rows_read(plan, "checkpoints") <= most, (name, plan)
            assert rows_read(plan, "opc_thread_head") <= threads, (name, plan)


async def test_the_sync_saver_and_a_dict_row_pool_seed_too(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    await _upstream_puts(db, "a", "01")
    await _upstream_puts(db, "b", "01")
    with OpenPostgresCheckpointer.from_conn_string(db) as sync:
        assert seed_thread_heads(sync, dry_run=True).thread_ids == ("a", "b")
        assert seed_thread_heads(sync, max_threads=1) == SeedReport(("a",), True, "a")
        assert not seed_thread_heads(sync, after_thread="b").thread_ids
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db, kwargs={"autocommit": True, "row_factory": dict_row}, open=False
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        assert await _seeded(saver) == ("b",)
    assert await head_row(db, "b") == ("01", 0)


async def test_opc_seed_heads(ours: AsyncOpenPostgresCheckpointer, db: str) -> None:
    for name in ("a", "it's b", "c"):
        await _upstream_puts(db, name, "01")

    def run(*arguments: str) -> str:
        done = _run_opc("seed-heads", db, *arguments)
        assert done.returncode == 0, done.stderr
        return done.stdout

    assert run("--dry-run") == "Dry run: would seed 3 thread(s).\n"
    assert await head_row(db, "a") is None
    assert run("--max-threads", "2").splitlines() == [
        "Seeded 2 thread(s).",
        "More threads remain; pass --after-thread=c to continue.",
    ]
    assert json.loads(run("--after-thread=c", "--json")) == {
        "seeded": 1,
        "more": False,
        "last_thread_id": "it's b",
        "dry_run": False,
    }
    assert run() == "Seeded 0 thread(s).\n"
