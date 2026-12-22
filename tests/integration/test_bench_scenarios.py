"""The scenario harnesses measure what their cells are named for, at the smallest sizes.

Each test runs one harness function against the session's Postgres and watches the one
thing its figure depends on: which plan a listing cell describes, what runs inside a
timed window, and what a database name is derived from.
"""

from __future__ import annotations

import asyncio
import importlib
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection, sql
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import PatchConfig, _patch, _sql

from ._lifecycle import fetch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmarks"))
gf = importlib.import_module("_greenfield")
s1 = importlib.import_module("four_arm")
s6 = importlib.import_module("list_index")
tp = importlib.import_module("turn_profile")
core_set = importlib.import_module("core_set")

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.integration

#: An empty-schema baseline of nothing, for a test that reads no disk figure.
_NO_SCHEMA = gf.Measurement("empty", 0, 0, 0, 0, 0, 0, 0, "", (), ())


def _recorder(into: list[tuple[Any, ...]]) -> Callable[..., None]:
    """A stand-in for a harness's ``_cell`` / ``_lat`` that keeps (arm, workload, metric, value)."""

    def record(
        arm: str, workload: str, n: int, metric: str, value: Any, *_: Any
    ) -> None:
        into.append((arm, workload, metric, value))

    return record


# ──────────────────────────────────────────────────────────────── s6 listing


async def test_s6_list_buffers_describe_the_generic_plan_a_pooled_connection_runs(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``list_buffers`` and ``list_ms`` must describe one plan: the generic plan.

    A long-lived saver connection prepares every statement (``prepare_threshold=0``) and
    reaches a generic plan. At 2,000 threads with a hot thread, the custom plan of the
    hot-only filter is a different plan from the generic one, with different buffers.
    """
    cells: list[tuple[Any, ...]] = []

    async def new_db(base_uri: str, name: str) -> str:
        return fresh_db

    async def drop_db(base_uri: str, name: str) -> None:
        return None

    def no_latency(*args: Any) -> None:
        return None

    monkeypatch.setattr(gf, "new_db", new_db)
    monkeypatch.setattr(gf, "drop_db", drop_db)
    monkeypatch.setattr(s6, "_cell", _recorder(cells))
    monkeypatch.setattr(s6, "_lat", no_latency)
    await s6.listing("unused", threads=2000, per=25, hot=500)

    # alist_threads' first page, as listing.py builds it: no predicate for no filter
    filtered = _sql.list_threads_sql("metadata @> $2").replace("%(limit)s", "$1")
    alist: dict[str, tuple[LiteralString, list[Any]]] = {
        "no-filter": (_sql.list_threads_sql("TRUE").replace("%(limit)s", "$1"), []),
        "1pct": (filtered, [Jsonb({"user_id": "u7"})]),
        "hot-only": (filtered, [Jsonb({"user_id": "u_hot"})]),
    }
    generic: dict[str, int] = {}
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        for fname, (text, args) in alist.items():
            await conn.execute("PREPARE alist AS " + text)
            execute = sql.SQL("EXECUTE alist ({})").format(
                sql.SQL(", ").join(map(sql.Literal, [s6.PAGE, *args]))
            )
            # once first: a new connection's first run also reads the catalogs it caches
            await conn.execute(execute)
            cur = await conn.execute(
                sql.SQL(
                    "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY OFF, FORMAT JSON) {}"
                ).format(execute)
            )
            row = await cur.fetchone()
            assert row is not None
            plan: dict[str, Any] = row[0][0]["Plan"]
            generic[fname] = int(plan.get("Shared Hit Blocks", 0)) + int(
                plan.get("Shared Read Blocks", 0)
            )
            await conn.execute("DEALLOCATE alist")

    reported = {
        workload.removeprefix("list-").removesuffix("-hot"): value
        for arm, workload, metric, value in cells
        if arm == "Q3" and workload.endswith("-hot") and metric == "list_buffers"
    }
    assert reported == generic


# ──────────────────────────────────────────────────────────────── s1 concurrent


async def _s1_concurrent(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[list[tuple[str, bool]], list[tuple[Any, ...]]]:
    """Run s1's concurrent part for ``ours``, K=1, one repetition; return its cells.

    Each plain cell comes with whether the loop-lag sampler was running in the run it
    reports; the latency cells come as (arm, workload, metric, samples).
    """
    cells: list[tuple[str, bool]] = []
    lats: list[tuple[Any, ...]] = []
    sampling, last_run_sampled = [False], [False]
    loop_lag, drive_graph = s1._loop_lag, gf.drive_graph

    async def sampler(out: list[float]) -> None:
        sampling[0] = True
        try:
            await loop_lag(out)
        finally:
            sampling[0] = False

    async def drive(*args: Any, **kwargs: Any) -> None:
        await drive_graph(*args, **kwargs)
        last_run_sampled[0] = sampling[0]

    def cell(arm: str, workload: str, n: int, metric: str, *_: Any) -> None:
        cells.append((metric, last_run_sampled[0]))

    monkeypatch.setattr(s1, "_loop_lag", sampler)
    monkeypatch.setattr(gf, "drive_graph", drive)
    monkeypatch.setattr(s1, "_cell", cell)
    monkeypatch.setattr(s1, "_lat", _recorder(lats))
    await s1.concurrent(postgres_uri, {"W-graph": ("ours",)}, k=1, steps=2, reps=1)
    return cells, lats


async def test_s1_loop_lag_sampler_is_outside_every_reported_cpu_window(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sampler wakes every millisecond; its CPU must not be charged to the saver."""
    cells, _ = await _s1_concurrent(postgres_uri, monkeypatch)
    assert [
        sampled for m, sampled in cells if m.startswith("client_cpu_ms_per_turn")
    ] == [False]


async def test_s1_loop_lag_is_still_recorded(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Moving the sampler out of the measured runs keeps its figure."""
    _, lats = await _s1_concurrent(postgres_uri, monkeypatch)
    assert [m for _, _, m, _ in lats if m.startswith("loop_lag_ms")] == ["loop_lag_ms"]


async def test_s1_writes_no_lock_wait_cells_for_our_lock_free_saver(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ours holds no saver-wide lock, so a lock-wait cell would be a constant zero."""
    _, lats = await _s1_concurrent(postgres_uri, monkeypatch)
    assert [m for _, _, m, _ in lats if "lock" in m] == []


# ──────────────────────────────────────────────────────────────── core_set


async def test_core_set_racing_pruner_stops_once_upstream_refuses(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After upstream refuses a DeltaChannel thread the pruner must stop, not spin.

    A spinning ``sleep(0)`` takes every loop turn the writer spends waiting on I/O, and
    that CPU and delay land in upstream's ``aput`` and client-CPU cells.
    """
    refused = [False]
    after_refusal = [0]
    aprune = AsyncPostgresSaver.aprune

    async def counted_aprune(self: Any, *args: Any, **kwargs: Any) -> None:
        try:
            await aprune(self, *args, **kwargs)
        except NotImplementedError:
            refused[0] = True
            raise

    class _CountingAsyncio:
        def __getattr__(self, name: str) -> Any:
            return getattr(asyncio, name)

        async def sleep(self, delay: float) -> None:
            after_refusal[0] += refused[0] and delay == 0
            await asyncio.sleep(delay)

    monkeypatch.setattr(AsyncPostgresSaver, "aprune", counted_aprune)
    monkeypatch.setattr(core_set, "asyncio", _CountingAsyncio())
    monkeypatch.setattr(core_set, "RETAIN_VARIANTS", ("racing",))
    monkeypatch.setattr(core_set, "_SELECTED", frozenset({"upstream-delta"}))
    await core_set.retention(postgres_uri, 20, {"upstream": _NO_SCHEMA})
    assert refused[0], "upstream's aprune never refused the DeltaChannel thread"
    assert after_refusal[0] == 1


async def test_core_set_fleet_rss_growth_leaves_out_the_value_checks(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Benchmark 5's VmHWM growth is the writes', not the harness's read-back."""
    hwm_kb = [0]
    cells: list[tuple[Any, ...]] = []
    check = core_set._check

    def costly_check(*args: Any) -> None:
        hwm_kb[0] += 1000  # what a read, fold and serialize of a large value can add
        check(*args)

    def proc_kb(name: str) -> int:
        assert name == "VmHWM"
        return hwm_kb[0]

    monkeypatch.setattr(core_set, "_check", costly_check)
    monkeypatch.setattr(gf, "reset_peak_rss", lambda: 0)
    monkeypatch.setattr(gf, "proc_kb", proc_kb)
    monkeypatch.setattr(core_set, "_cell", _recorder(cells))
    monkeypatch.setattr(core_set, "FLEET_VARIANTS", ("one-saver",))
    monkeypatch.setattr(core_set, "_SELECTED", frozenset({"ours"}))
    await core_set.fleet(postgres_uri, 2, [0.01], 2, {"ours": _NO_SCHEMA})
    assert [v for _, _, m, v in cells if m == "peak_rss_growth_kb"] == [0]


# ──────────────────────────────────────────────────────────────── measurement


async def test_measure_counts_every_opc_side_table(fresh_db: str) -> None:
    """A side table added later must count in every disk figure without a list to edit."""
    async with gf.open_saver(fresh_db, gf.ARMS["upstream"]):
        pass
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        await conn.execute("CREATE TABLE opc_later_side_table (v text)")
        await conn.execute("INSERT INTO opc_later_side_table SELECT repeat('x', 100)")
    m = await gf.measure(
        fresh_db, "l", 0, gf.PAYLOAD_SQL_UPSTREAM, gf.COMPRESSION_SQL_UPSTREAM
    )
    assert dict(m.per_table).get("opc_later_side_table", 0) > 0


async def test_run_cell_drops_its_database_once_measured(postgres_uri: str) -> None:
    """A measured cell's database must not stay behind for the next arm's timed run to
    flush, nor hold its data on the server for the rest of the run."""
    r = await gf.run_cell(postgres_uri, "W-graph", gf.ARMS["upstream"], 2, 0)
    assert r.m.total_bytes > 0
    slug = gf.bench_db_name("gf_W-graph_upstream_2_0")
    assert (
        await fetch(
            postgres_uri, "SELECT 1 FROM pg_database WHERE datname = %s", (slug,)
        )
        == []
    )


async def _run_cell_seen_before_measure(
    postgres_uri: str,
    monkeypatch: pytest.MonkeyPatch,
    workload: str,
    query: LiteralString,
) -> tuple[Any, list[tuple[Any, ...]]]:
    """``run_cell`` on *workload*, and *query*'s rows on its database once its turns are
    done, before ``measure``'s own ``VACUUM (ANALYZE)``."""
    seen: list[tuple[Any, ...]] = []
    measure = gf.measure

    async def spy(uri: str, *args: Any) -> Any:
        seen.extend(await fetch(uri, query))
        return await measure(uri, *args)

    monkeypatch.setattr(gf, "measure", spy)
    r = await gf.run_cell(postgres_uri, workload, gf.ARMS["ours"], 8, 0)
    return r, seen


_STATS_ROWS = "SELECT count(*) FROM pg_stats WHERE schemaname = current_schema()"
_AUTOVACUUM_OFF_EVERYWHERE = """
SELECT bool_and(coalesce('autovacuum_enabled=off' = ANY(reloptions), false))
FROM pg_class WHERE relkind = 'r' AND relnamespace = current_schema()::regnamespace
"""


async def test_run_cell_leaves_its_tables_analysed(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Statistics are a fixed condition of a timed cell, not left to when autovacuum
    happens to arrive (#71)."""
    _, seen = await _run_cell_seen_before_measure(
        postgres_uri, monkeypatch, "W-delta", _STATS_ROWS
    )
    assert seen[0][0] > 0


async def test_run_cell_times_only_the_turns_after_its_warm_up(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every timed history read runs on the analysed tables."""
    r, _ = await _run_cell_seen_before_measure(
        postgres_uri, monkeypatch, "W-delta", _STATS_ROWS
    )
    assert len(r.histories) == 8 - gf.warmup_turns(8)


async def test_a_no_statistics_cell_is_never_analysed(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cold-adopter cell keeps no statistics for the whole run."""
    _, seen = await _run_cell_seen_before_measure(
        postgres_uri, monkeypatch, "W-delta-nostats", _STATS_ROWS
    )
    assert seen == [(0,)]


async def test_a_no_statistics_cell_turns_autovacuum_off_on_every_table(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Otherwise autovacuum could analyse it part-way through, as before #71."""
    _, seen = await _run_cell_seen_before_measure(
        postgres_uri,
        monkeypatch,
        "W-delta-nostats",
        _AUTOVACUUM_OFF_EVERYWHERE,
    )
    assert seen == [(True,)]


def _warm_up(monkeypatch: pytest.MonkeyPatch, warm: int) -> None:
    """Make every harness leave its first ``warm`` turns untimed."""

    def warmup_turns(turns: int) -> int:
        return warm

    monkeypatch.setattr(gf, "warmup_turns", warmup_turns)


async def test_the_sync_section_times_only_its_turns_after_an_analysed_warm_up(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """four_arm's sync savers follow the same statistics condition as its async cells."""

    async def timed_puts(warm: int) -> tuple[int, Any]:
        _warm_up(monkeypatch, warm)
        uri = await gf.new_db(postgres_uri, f"sync_warm_{warm}")
        puts, _, _ = await asyncio.to_thread(s1._sync_run, uri, "ours sync", 4, 1)
        stats = await fetch(uri, _STATS_ROWS)
        await gf.drop_db(postgres_uri, gf.bench_db_name(f"sync_warm_{warm}"))
        return len(puts), stats

    all_turns, _ = await timed_puts(0)
    half, stats = await timed_puts(2)
    assert (half * 2, stats[0][0] > 0) == (all_turns, True)


async def test_the_concurrent_section_times_only_its_turns_after_the_warm_up(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each thread's warm-up turns are driven untimed and still round-trip."""
    lats: list[tuple[Any, ...]] = []
    monkeypatch.setattr(s1, "_cell", _recorder([]))
    monkeypatch.setattr(s1, "_lat", _recorder(lats))

    async def timed_puts(warm: int) -> int:
        _warm_up(monkeypatch, warm)
        lats.clear()
        await s1.concurrent(postgres_uri, {"W-graph": ("ours",)}, k=2, steps=4, reps=1)
        return sum(len(v) for _, _, m, v in lats if m == "aput_ms:rep0")

    all_turns = await timed_puts(0)
    assert await timed_puts(2) * 2 == all_turns


async def test_turn_profile_times_only_its_turns_after_the_warm_up(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The warm-up's saver calls are not in the profile's spans."""
    _warm_up(monkeypatch, 2)
    run, *_ = await tp._one_run(postgres_uri, gf.ARMS["ours"], "W-delta", 4, 0)
    first_timed = run.turns[0][0]
    assert (len(run.turns), [s for s in run.spans if s.start < first_timed]) == (2, [])


async def test_open_saver_closes_the_core_savers_codec_thread(fresh_db: str) -> None:
    """Leaving ``open_saver`` must shut down the core saver's codec thread, not leave it
    for the garbage collector."""
    async with gf.open_saver(fresh_db, gf.ARMS["ours-core"]) as saver:
        assert isinstance(saver, gf.CoreSaver)
    assert saver._codec_state.closed


async def _database_exists(base_uri: str, name: str) -> bool:
    rows = await fetch(
        base_uri, "SELECT 1 FROM pg_database WHERE datname = %s", (name,)
    )
    return bool(rows)


async def test_s6_listing_drops_its_database(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A listing cell's fleet (up to 2.5M rows) must not stay on the server for the run."""

    def no_latency(*args: Any) -> None:
        return None

    monkeypatch.setattr(s6, "_cell", _recorder([]))
    monkeypatch.setattr(s6, "_lat", no_latency)
    await s6.listing(postgres_uri, threads=50, per=2, hot=5)
    assert not await _database_exists(postgres_uri, gf.bench_db_name("s6_list_50"))


async def test_empty_schema_drops_its_database(postgres_uri: str) -> None:
    await gf.empty_schema(postgres_uri, gf.ARMS["upstream"])
    assert not await _database_exists(postgres_uri, gf.bench_db_name("empty_upstream"))


async def test_core_set_xns_estimate_never_patches_what_encode_refuses(
    postgres_uri: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The estimate must count a subgraph value as patched only if ``encode`` would."""
    cells: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        _patch, "DEFAULT_PATCH_CONFIG", PatchConfig(min_patch_bytes=1 << 30)
    )
    monkeypatch.setattr(core_set, "_SELECTED", frozenset({"ours"}))
    monkeypatch.setattr(core_set, "_cell", _recorder(cells))
    await core_set.supervisor(
        postgres_uri, 3, 3, 10, dict.fromkeys(("ours", "upstream"), _NO_SCHEMA)
    )
    would_patch = [v for _, _, m, v in cells if m == "xns_would_patch"]
    full_copies = [v for _, _, m, v in cells if m == "xns_full_copies"]
    assert would_patch
    assert all(v == 0 for v in would_patch)
    assert any(v > 0 for v in full_copies)
