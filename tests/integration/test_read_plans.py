"""The read statement's plan against a populated ``opc_blob_patch``: each value's patch row
is found by a primary-key probe, never by reading the whole side table.

EXPLAIN only, no wall-clock timing, so plan assertions stay deterministic across hosts. The prepared
statement is planned under both ``plan_cache_mode`` values, because the saver prepares every
statement at once (``prepare_threshold=0``) and Postgres moves to the generic plan after
five custom ones.
"""

from __future__ import annotations

from typing import Any

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from psycopg import AsyncConnection, sql
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _sql
from open_postgres_checkpointer.aio import _LIST_PAGE_SIZE

pytestmark = pytest.mark.integration

# Side rows of other threads. Without the probe's LIMIT the planner scans the whole table
# from a few hundred rows; with it, a probe beats a scan from somewhere under a thousand.
_OTHER_PATCHES = 5_000


async def test_patch_lookup_probes_the_key(db: str) -> None:
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        # the read thread: a page of root checkpoints, three channels each, no patches
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
            SELECT 'r', '', lpad(i::text, 10, '0'),
                   jsonb_build_object('v', 4, 'channel_values', '{}'::jsonb,
                       'channel_versions', jsonb_build_object(
                           'a', lpad(i::text, 10, '0'), 'b', lpad(i::text, 10, '0'),
                           'c', lpad(i::text, 10, '0')))
            FROM generate_series(1, %(n)s) i
            """,
            {"n": _LIST_PAGE_SIZE},
        )
        await conn.execute(
            """
            INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
            SELECT 'r', '', ch, lpad(i::text, 10, '0'), 'msgpack', '\\x00'
            FROM generate_series(1, %(n)s) i CROSS JOIN (VALUES ('a'), ('b'), ('c')) v(ch)
            """,
            {"n": _LIST_PAGE_SIZE},
        )
        # other threads' patches, each 99 against one base
        await conn.execute(
            """
            INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
            SELECT 'o' || (i / 100), '', 'm', lpad(i::text, 10, '0'), 'opc:x', '\\x00'
            FROM generate_series(0, %(n)s) i
            """,
            {"n": _OTHER_PATCHES},
        )
        await conn.execute(
            """
            INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
            SELECT 'o' || (i / 100), '', 'm', lpad(i::text, 10, '0'),
                   lpad((i - i %% 100)::text, 10, '0')
            FROM generate_series(1, %(n)s) i WHERE i %% 100 <> 0
            """,
            {"n": _OTHER_PATCHES},
        )
        await conn.execute("VACUUM ANALYZE")

        # aget_tuple sends GET_LATEST_SQL with limit 1; alist on a thread sends the same
        # text with a page's limit
        prepared = (
            _sql.GET_LATEST_SQL.replace("%(thread_id)s", "$1")
            .replace("%(checkpoint_ns)s", "$2")
            .replace("%(limit)s", "$3")
        )
        await conn.execute("PREPARE read_page (text, text, bigint) AS " + prepared)
        scans: list[str] = []
        for mode in ("force_generic_plan", "force_custom_plan"):
            await conn.execute(
                sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
            )
            for limit in (1, _LIST_PAGE_SIZE):
                cur = await conn.execute(
                    sql.SQL(
                        "EXPLAIN (COSTS OFF) EXECUTE read_page ('r', '', {})"
                    ).format(sql.Literal(limit))
                )
                plan = "\n".join(str(r[0]) for r in await cur.fetchall())
                if "Seq Scan on opc_blob_patch" in plan:
                    scans.append(f"{mode}, limit {limit}:\n{plan}")
        assert not scans, "\n\n".join(scans)


async def test_hot_write_statements_prepare_once_per_connection(db: str) -> None:
    """PUT_SQL, BASES_SQL and writes statements must not split across multiple prepared
    names as nullable tokens, empty/non-empty blobs or integer magnitudes vary."""
    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        db,
        min_size=1,
        max_size=1,
        kwargs={"autocommit": True, "prepare_threshold": 0},
        open=False,
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        # 1. Tokenless put with empty blobs (no changed blob values).
        cp0 = empty_checkpoint()
        cp0["id"] = "0001"
        c0 = await saver.aput(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}, cp0, {}, {}
        )
        # 2. Tokenless put with non-empty blobs.
        cp1 = empty_checkpoint()
        cp1["id"] = "0002"
        cp1["channel_values"] = {"m": ["a" * 2000]}
        cp1["channel_versions"] = {"m": "01"}
        await saver.aput(c0, cp1, {}, {"m": "01"})

        # 3. Fenced put (small seq < 32768) with patch blob.
        read = await saver.aget_tuple(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        )
        assert read is not None
        cp2 = empty_checkpoint()
        cp2["id"] = "0003"
        cp2["channel_values"] = {"m": ["a" * 2000, "b"]}
        cp2["channel_versions"] = {"m": "02"}
        await saver.aput(read.config, cp2, {}, {"m": "02"})

        # 4. Move the sequence past 2^31, write a checkpoint to store seq > 2^31 in
        # opc_thread_head, then read that token and put again with it (exercising int8).
        async with pool.connection() as conn:
            await conn.execute("SELECT setval('opc_head_seq', 5000000000)")
        read2 = await saver.aget_tuple(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        )
        assert read2 is not None
        cp3 = empty_checkpoint()
        cp3["id"] = "0004"
        await saver.aput(read2.config, cp3, {}, {})
        read_high = await saver.aget_tuple(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        )
        assert read_high is not None
        token_raw = read_high.config.get("configurable", {})["__opc_head"]
        assert '"t"' in token_raw
        assert "5000000001" in token_raw
        cp3b = empty_checkpoint()
        cp3b["id"] = "0004b"
        c3 = await saver.aput(read_high.config, cp3b, {}, {})

        # 5. Cold BASES_SQL lookups at two different value sizes (int2 vs int4 limit range).
        saver._base_cache.clear()
        cp4 = empty_checkpoint()
        cp4["id"] = "0005"
        cp4["channel_values"] = {"m": ["a" * 2000, "c" * 10]}
        cp4["channel_versions"] = {"m": "03"}
        c4 = await saver.aput(c3, cp4, {}, {"m": "03"})

        saver._base_cache.clear()
        cp5 = empty_checkpoint()
        cp5["id"] = "0006"
        cp5["channel_values"] = {"m": ["a" * 2000, "d" * 15000]}
        cp5["channel_versions"] = {"m": "04"}
        await saver.aput(c4, cp5, {}, {"m": "04"})

        # 6. Pending writes (insert and upsert).
        await saver.aput_writes(c4, [("m", ["w1"])], "task1")
        await saver.aput_writes(c4, [("__error__", "boom")], "task1")

        async with pool.connection() as conn:
            cur = await conn.execute(
                "SELECT statement FROM pg_prepared_statements ORDER BY name"
            )
            prepared = [str(r[0]) for r in await cur.fetchall()]

    put_stmts = [s for s in prepared if "INSERT INTO checkpoints" in s]
    bases_stmts = [s for s in prepared if "octet_length(blob) <= w.max_len" in s]
    writes_stmts = [s for s in prepared if "INSERT INTO checkpoint_writes" in s]
    assert len(put_stmts) == 1, f"PUT_SQL split into {len(put_stmts)} prepared plans"
    assert len(bases_stmts) == 1, f"BASES_SQL split into {len(bases_stmts)} plans"
    assert len(writes_stmts) == 2, (
        f"expected 1 INSERT + 1 UPSERT writes plan, got {len(writes_stmts)}"
    )


async def test_delta_history_short_walk_skips_thread_count_initplan(db: str) -> None:
    """On a normal walk (< 256 hops), the cycle-guard ``SELECT count(*)`` InitPlan must
    never execute."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            """
            INSERT INTO checkpoints
                (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint)
            SELECT 't', '', lpad(i::text, 6, '0'),
                   CASE WHEN i > 1 THEN lpad((i - 1)::text, 6, '0') END,
                   jsonb_build_object(
                       'v', 4,
                       'channel_values',
                       CASE WHEN i = 1 THEN '{"m": ["seed"]}'::jsonb ELSE '{}'::jsonb END,
                       'channel_versions', jsonb_build_object('m', lpad(i::text, 6, '0'))
                   )
            FROM generate_series(1, 10) i
            """
        )
        await conn.execute("VACUUM ANALYZE")
        cur = await conn.execute(
            "EXPLAIN (ANALYZE, COSTS OFF) " + _sql.DELTA_HISTORY_LATEST_SQL,
            {"thread_id": "t", "checkpoint_ns": "", "channels": ["m"]},
        )
        lines = [str(r[0]) for r in await cur.fetchall()]
        plan = "\n".join(lines)

    # Locate the specific InitPlan running Aggregate over checkpoints (the cycle-guard
    # SELECT count(*)) and assert that node itself was never executed.
    count_initplan_agg = [
        lines[i + 1]
        for i, line in enumerate(lines[:-1])
        if "InitPlan" in line
        and "Aggregate" in lines[i + 1]
        and any("checkpoints" in sub for sub in lines[i + 1 : i + 5])
    ]
    assert len(count_initplan_agg) == 1, plan
    assert "never executed" in count_initplan_agg[0], plan


async def test_list_threads_uses_two_column_listing_index_without_sort(db: str) -> None:
    """With ``(checkpoint_id DESC, thread_id DESC)`` on ``opc_checkpoints_root_latest``,
    both first and cursor pages scan the listing index in order without sorting."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
            SELECT 't' || lpad(i::text, 5, '0'), '', lpad(i::text, 10, '0'),
                   jsonb_build_object('v', 4, 'ts', '2026-01-01T00:00:00Z')
            FROM generate_series(1, 500) i
            """
        )
        await conn.execute("VACUUM ANALYZE")
        cursor_query = _sql.list_threads_sql(_sql.LIST_THREADS_AFTER)
        prepared = (
            cursor_query.replace("%(after_id)s", "$1")
            .replace("%(after_thread)s", "$2")
            .replace("%(limit)s", "$3")
        )
        await conn.execute("PREPARE list_page (text, text, bigint) AS " + prepared)
        for mode in ("force_generic_plan", "force_custom_plan"):
            await conn.execute(
                sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
            )
            cur = await conn.execute(
                "EXPLAIN (COSTS OFF) EXECUTE list_page ('0000000400', 't00400', 20)"
            )
            plan = "\n".join(str(r[0]) for r in await cur.fetchall())
            assert "opc_checkpoints_root_latest" in plan, f"{mode}:\n{plan}"
            assert "Sort" not in plan, f"{mode}:\n{plan}"


async def test_skip_read_probes_the_key(db: str) -> None:
    """GET_LATEST_SKIP_SQL must probe opc_blob_patch and checkpoint_blobs by PK under both
    plan_cache_mode values."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
            VALUES ('r', '', '0000000001',
                    '{"v":4,"channel_values":{},"channel_versions":{"a":"001"}}'::jsonb)
            """
        )
        await conn.execute(
            """
            INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
            SELECT 'o' || (i / 100), '', 'm', lpad(i::text, 10, '0'), 'opc:x', '\\x00'
            FROM generate_series(0, %(n)s) i
            """,
            {"n": _OTHER_PATCHES},
        )
        await conn.execute(
            """
            INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
            SELECT 'o' || (i / 100), '', 'm', lpad(i::text, 10, '0'),
                   lpad((i - i %% 100)::text, 10, '0')
            FROM generate_series(1, %(n)s) i WHERE i %% 100 <> 0
            """,
            {"n": _OTHER_PATCHES},
        )
        await conn.execute("VACUUM ANALYZE")
        prepared = (
            _sql.GET_LATEST_SKIP_SQL.replace("%(thread_id)s", "$1")
            .replace("%(checkpoint_ns)s", "$2")
            .replace("%(limit)s", "$3")
            .replace("%(skip_channels)s", "$4")
            .replace("%(skip_versions)s", "$5")
        )
        await conn.execute(
            "PREPARE read_skip (text, text, bigint, text[], text[]) AS " + prepared
        )
        for mode in ("force_generic_plan", "force_custom_plan"):
            await conn.execute(
                sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
            )
            cur = await conn.execute(
                "EXPLAIN (COSTS OFF) EXECUTE read_skip ('r', '', 1, ARRAY['a'], ARRAY['001'])"
            )
            plan = "\n".join(str(r[0]) for r in await cur.fetchall())
            assert "Seq Scan on opc_blob_patch" not in plan, f"{mode}:\n{plan}"
            assert "Seq Scan on checkpoint_blobs" not in plan, f"{mode}:\n{plan}"


async def test_warm_aget_tuple_recovers_from_stale_wire_skipped_base(db: str) -> None:
    """If BaseCache holds stale bytes for a wire-skipped base version, aget_tuple detects
    the zstd checksum mismatch, drops the stale entry, re-fetches full blobs, and returns
    the exact stored value."""
    from open_postgres_checkpointer import _patch

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        items = [f"turn-{i:04d}-payload-{i * 7919}" for i in range(250)]
        cp1 = empty_checkpoint()
        cp1["id"] = "0001"
        cp1["channel_values"] = {"m": items}
        cp1["channel_versions"] = {"m": "01"}
        c1 = await saver.aput(
            {"configurable": {"thread_id": "t-stale", "checkpoint_ns": ""}},
            cp1,
            {},
            {"m": "01"},
        )
        items2 = [*items, "turn-0250-appended"]
        cp2 = empty_checkpoint()
        cp2["id"] = "0002"
        cp2["channel_values"] = {"m": items2}
        cp2["channel_versions"] = {"m": "02"}
        c2 = await saver.aput(c1, cp2, {}, {"m": "02"})

        # Poison BaseCache with wrong bytes under the real base version "01".
        cached = saver._base_cache.get(("t-stale", "", "m"))
        assert cached is not None
        assert cached.version == "01"
        wrong_raw = b"wrong-base-bytes-" * 400
        saver._base_cache.put(
            ("t-stale", "", "m"),
            _patch.Base.from_raw("01", wrong_raw, cached.stored_len),
        )

        loaded = await saver.aget_tuple(c2)
        assert loaded is not None
        assert loaded.checkpoint["channel_values"]["m"] == items2


def _record_reads(
    saver: AsyncOpenPostgresCheckpointer,
    monkeypatch: pytest.MonkeyPatch,
    after_first: Any = None,
) -> list[str]:
    """The read statements ``saver`` sends, by their name in ``_sql``; ``after_first``
    is awaited once the first one returns."""
    names = {getattr(_sql, n): n for n in dir(_sql) if n.startswith("GET_")}
    real = saver._fetch_tuples
    sent: list[str] = []

    async def record(query: Any, params: Any) -> Any:
        rows = await real(query, params)
        sent.append(names[query])
        if after_first is not None and len(sent) == 1:
            await after_first()
        return rows

    monkeypatch.setattr(saver, "_fetch_tuples", record)
    return sent


async def _three_step_thread(saver: AsyncOpenPostgresCheckpointer) -> list[Any]:
    """Thread ``t``: a ~2.5 KB list, then two appends that patch against it."""
    items = [f"turn-{i:04d}-payload-{i * 7919}" for i in range(100)]
    last: Any = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
    values: list[Any] = []
    for step in range(1, 4):
        value = [*items, *(f"appended-{j}" for j in range(step - 1))]
        cp = empty_checkpoint()
        cp["id"] = f"000{step}"
        cp["channel_values"] = {"m": value}
        cp["channel_versions"] = {"m": f"0{step}"}
        last = await saver.aput(last, cp, {}, {"m": f"0{step}"})
        values.append(value)
    return values


async def test_warm_get_tuple_by_checkpoint_id_skips_cached_bases_and_reads_back(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An explicit older checkpoint whose patch rests on the cached base: the read leaves
    the base off the wire and still returns that checkpoint's value."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        values = await _three_step_thread(saver)
        cached = saver._base_cache.get(("t", "", "m"))
        assert cached is not None
        assert cached.version == "01"
        sent = _record_reads(saver, monkeypatch)
        warm = await saver.aget_tuple(
            {
                "configurable": {
                    "thread_id": "t",
                    "checkpoint_ns": "",
                    "checkpoint_id": "0002",
                }
            }
        )
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as fresh:
        cold = await fresh.aget_tuple(
            {
                "configurable": {
                    "thread_id": "t",
                    "checkpoint_ns": "",
                    "checkpoint_id": "0002",
                }
            }
        )

    assert sent == ["GET_BY_ID_SKIP_SQL"]
    assert warm is not None
    assert cold is not None
    assert warm.checkpoint == cold.checkpoint
    assert warm.checkpoint["channel_values"]["m"] == values[1]


async def test_stale_base_recovery_on_a_thread_deleted_meanwhile_returns_none(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The stale-base recovery re-reads the checkpoint; a thread another process deleted
    after the first read is then gone, which reads as None, not an error."""
    from open_postgres_checkpointer import _patch

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await _three_step_thread(saver)
        cached = saver._base_cache.get(("t", "", "m"))
        assert cached is not None
        saver._base_cache.put(
            ("t", "", "m"),
            _patch.Base.from_raw("01", b"wrong-base-bytes-" * 400, cached.stored_len),
        )

        async def delete_elsewhere() -> None:
            async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
                await other.adelete_thread("t")

        sent = _record_reads(saver, monkeypatch, delete_elsewhere)
        got = await saver.aget_tuple(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        )

    assert sent == ["GET_LATEST_SKIP_SQL", "GET_LATEST_SQL"]
    assert got is None
