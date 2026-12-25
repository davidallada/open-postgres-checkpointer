"""What the saver's and ``ext``'s statements cost the server against populated tables: patch
rows, stored values and pending writes are found by primary-key probes; a listing, a
delta-history walk, a streamed export and the pick of idle threads read no more than they
need; and a warm read leaves the bases the saver holds, also when one turns out stale.

Asserted on ``EXPLAIN`` plans, row and buffer counts and what reads return, never on
wall-clock time, so the assertions stay deterministic across hosts. A plan that matters is
checked under both ``plan_cache_mode`` values, because the saver prepares every statement at
once (``prepare_threshold=0``) and Postgres moves to the generic plan after five custom ones.
"""

from __future__ import annotations

import itertools
import random
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.serde.types import TASKS
from psycopg import AsyncConnection, sql
from psycopg.conninfo import make_conninfo

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _patch, _sql
from open_postgres_checkpointer.aio import _LIST_PAGE_SIZE
from open_postgres_checkpointer.ext import _sql as ext_sql

from ._lifecycle import rows_read

if TYPE_CHECKING:
    from collections.abc import Iterable

pytestmark = pytest.mark.integration


# Side rows of other threads. Without the probe's LIMIT the planner scans the whole table
# from a few hundred rows; with it, a probe beats a scan from somewhere under a thousand.
_OTHER_PATCHES = 5_000


def _numbered(text: LiteralString) -> LiteralString:
    """A read statement's thread, namespace and limit parameters as ``$1``-``$3``."""
    return (
        text.replace("%(thread_id)s", "$1")
        .replace("%(checkpoint_ns)s", "$2")
        .replace("%(limit)s", "$3")
    )


def _positional(text: LiteralString, names: Iterable[LiteralString]) -> LiteralString:
    """``text`` for ``PREPARE``: its parameters, in the order of ``names``, as ``$1``..."""
    dollars: tuple[LiteralString, ...] = ("$1", "$2", "$3", "$4", "$5", "$6", "$7")
    for dollar, name in zip(dollars, names, strict=False):
        text = text.replace("%(" + name + ")s", dollar)
    return text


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

        # alist on a thread sends this text with a page's limit; aget_tuple sends
        # GET_LATEST_SQL, the same read with a literal LIMIT 1
        page = _sql.select_sql(
            "thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s"
        )
        await conn.execute(
            "PREPARE read_page (text, text, bigint) AS " + _numbered(page)
        )
        await conn.execute(
            "PREPARE read_latest (text, text, bigint) AS "
            + _numbered(_sql.GET_LATEST_SQL)
        )
        scans: list[str] = []
        for mode in ("force_generic_plan", "force_custom_plan"):
            await conn.execute(
                sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
            )
            for name, limit in (
                ("read_page", 1),
                ("read_page", _LIST_PAGE_SIZE),
                ("read_latest", 1),
            ):
                cur = await conn.execute(
                    sql.SQL("EXPLAIN (COSTS OFF) EXECUTE {} ('r', '', {})").format(
                        sql.Identifier(name), sql.Literal(limit)
                    )
                )
                plan = "\n".join(str(r[0]) for r in await cur.fetchall())
                if "Seq Scan on opc_blob_patch" in plan:
                    scans.append(f"{mode}, {name}, limit {limit}:\n{plan}")
        assert not scans, "\n\n".join(scans)


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
async def test_delta_walk_seed_probe_is_a_key_probe_per_hop(db: str, mode: str) -> None:
    """``walk_sql`` looks for one stored value at each hop. As a hashed subplan the check
    would re-read every blob of the thread each time, so a prune would grow with hops x
    blobs (#47)."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        # 200 checkpoints; only the first seeds `m`, and each holds a blob of another channel
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id,
                                     parent_checkpoint_id, checkpoint, metadata)
            SELECT 't', '', lpad(i::text, 6, '0'),
                   CASE WHEN i > 1 THEN lpad((i - 1)::text, 6, '0') END,
                   jsonb_build_object(
                       'v', 4,
                       'channel_values',
                       CASE WHEN i = 1 THEN '{"m": ["seed"]}'::jsonb ELSE '{}'::jsonb END,
                       'channel_versions', jsonb_build_object(
                           'm', lpad(i::text, 6, '0'), 'o', lpad(i::text, 6, '0'))
                   ),
                   '{"counters_since_delta_snapshot": {"m": [1, 1]}}'
            FROM generate_series(1, 200) i;
            INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
            SELECT 't', '', 'o', lpad(i::text, 6, '0'), 'msgpack', '\\x00'
            FROM generate_series(1, 200) i
            """
        )
        await conn.execute("VACUUM ANALYZE")
        await conn.execute(
            "PREPARE chains (text, text[], text[]) AS "
            + _positional(_sql.RETAIN_CHAINS_SQL, ("thread_id", "kept_ns", "kept_ids"))
        )
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        cur = await conn.execute(
            "EXPLAIN (COSTS OFF) EXECUTE chains ('t', ARRAY[''], ARRAY['000200'])"
        )
        plan = "\n".join(str(r[0]) for r in await cur.fetchall())

    assert "hashed SubPlan" not in plan, plan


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
        first_query = _sql.list_threads_sql("TRUE").replace("%(limit)s", "$1")
        await conn.execute("PREPARE list_first (bigint) AS " + first_query)
        for mode in ("force_generic_plan", "force_custom_plan"):
            await conn.execute(
                sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
            )
            for page in (
                "list_first (20)",
                "list_page ('0000000400', 't00400', 20)",
            ):
                cur = await conn.execute("EXPLAIN (COSTS OFF) EXECUTE " + page)
                plan = "\n".join(str(r[0]) for r in await cur.fetchall())
                assert "opc_checkpoints_root_latest" in plan, f"{mode}, {page}:\n{plan}"
                assert "Sort" not in plan, f"{mode}, {page}:\n{plan}"


def _rows_compared(plan: dict[str, Any]) -> int:
    """Rows of ``checkpoints`` a plan read, plus the pairs of them its joins compared and
    threw away: a materialized scan is read once and compared many times."""

    def rejected(node: dict[str, Any]) -> int:
        own = node.get("Rows Removed by Join Filter", 0) * node["Actual Loops"]
        return own + sum(rejected(child) for child in node.get("Plans", []))

    return rows_read(plan, "checkpoints") + rejected(plan)


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
async def test_list_threads_never_compares_checkpoints_pairwise_without_statistics(
    db: str, mode: str
) -> None:
    """On a table never analysed the planner expects a few dozen root checkpoints, whatever
    their number, and joined all of them to each other to find each thread's newest."""
    threads, each = 2_000, 20
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute("ALTER TABLE checkpoints SET (autovacuum_enabled = false)")
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint)
            SELECT 't' || t, '', lpad((t * 100 + i)::text, 10, '0'), '{"v": 4}'
            FROM generate_series(1, %(threads)s) t, generate_series(1, %(each)s) i
            """,
            {"threads": threads, "each": each},
        )
        first = _positional(_sql.list_threads_sql("TRUE"), ["limit"])
        await conn.execute("PREPARE list_first (bigint) AS " + first)
        rest = _positional(
            _sql.list_threads_sql(_sql.LIST_THREADS_AFTER),
            ["after_id", "after_thread", "limit"],
        )
        await conn.execute("PREPARE list_rest (text, text, bigint) AS " + rest)
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        compared: dict[str, int] = {}
        for limit in (5, 20, _LIST_PAGE_SIZE):
            for call in (
                f"list_first ({limit})",
                f"list_rest ('0000100000', 't1000', {limit})",
            ):
                cur = await conn.execute(
                    sql.SQL("EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE {}").format(
                        sql.SQL(call)  # pyright: ignore[reportArgumentType] -- built above
                    )
                )
                row = await cur.fetchone()
                assert row is not None
                compared[call] = _rows_compared(row[0][0]["Plan"])
    # at worst each root checkpoint is read once and its thread probed once
    assert max(compared.values()) <= 2 * threads * each, compared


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


_CHAIN = 300
_SUBGRAPH = 100
_SMALL_THREADS = 2_000


async def _long_thread_among_many(
    conn: AsyncConnection[Any], *, analyse: bool = True
) -> None:
    """Thread ``t``: a parent chain of ``_CHAIN`` root checkpoints, each naming its own
    version of ``m``; every version after the first is a patch against the first. In
    namespace ``sub``, a chain of ``_SUBGRAPH`` checkpoints: only the newest names a root
    checkpoint on that chain, so a fork reaches the rest by walking up from it."""
    counts = {"chain": _CHAIN, "sub": _SUBGRAPH, "small": _SMALL_THREADS}
    await conn.execute(
        """
        CREATE TEMP TABLE rows_of AS
        SELECT th.t, i
        FROM (SELECT 't' AS t, %(chain)s AS n
              UNION ALL SELECT 'o' || k, 2 FROM generate_series(1, %(small)s) k) th
        CROSS JOIN LATERAL generate_series(1, th.n) i
        """,
        counts,
    )
    await conn.execute(
        """
        INSERT INTO checkpoints
            (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint)
        SELECT t, '', lpad(i::text, 6, '0'),
               CASE WHEN i > 1 THEN lpad((i - 1)::text, 6, '0') END,
               jsonb_build_object('v', 4, 'channel_values', '{}'::jsonb,
                   'channel_versions', jsonb_build_object('m', lpad(i::text, 6, '0')))
        FROM rows_of
        """
    )
    await conn.execute(
        """
        INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
        SELECT t, '', 'm', lpad(i::text, 6, '0'),
               CASE WHEN t = 't' AND i > 1 THEN 'opc:x' ELSE 'msgpack' END, '\\x00'
        FROM rows_of
        """
    )
    await conn.execute(
        """
        INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
        SELECT 't', '', 'm', lpad(i::text, 6, '0'), '000001'
        FROM generate_series(2, %(chain)s) i
        """,
        counts,
    )
    await conn.execute(
        """
        INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id,
                                 parent_checkpoint_id, checkpoint, metadata)
        SELECT 't', 'sub', lpad(i::text, 6, '0'),
               CASE WHEN i > 1 THEN lpad((i - 1)::text, 6, '0') END,
               jsonb_build_object('v', 4, 'channel_values', '{}'::jsonb,
                   'channel_versions', '{}'::jsonb),
               jsonb_build_object('parents', jsonb_build_object('',
                   CASE WHEN i = %(sub)s THEN lpad(%(chain)s::text, 6, '0') ELSE 'x' END))
        FROM generate_series(1, %(sub)s) i
        """,
        counts,
    )
    if analyse:
        await conn.execute("VACUUM ANALYZE")


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
@pytest.mark.parametrize(
    ("text", "args", "relation"),
    [
        pytest.param(
            ext_sql.CHANNEL_HISTORY_LATEST_SQL,
            {
                "thread_id": "t",
                "checkpoint_ns": "",
                "channel": "m",
                "before": None,
                "limit": None,
                "held_version": None,
            },
            "checkpoints",
            id="CHANNEL_HISTORY_LATEST_SQL",
        ),
        pytest.param(
            ext_sql.CHANNEL_HISTORY_LATEST_SQL,
            {
                "thread_id": "t",
                "checkpoint_ns": "",
                "channel": "m",
                "before": f"{_CHAIN - 5:06d}",
                "limit": 10,
                "held_version": "000001",
            },
            "checkpoints",
            id="CHANNEL_HISTORY_LATEST_SQL-limited",
        ),
        pytest.param(
            ext_sql.CHANNEL_HISTORY_BY_ID_SQL,
            {
                "thread_id": "t",
                "checkpoint_ns": "",
                "checkpoint_id": f"{_CHAIN:06d}",
                "channel": "m",
                "before": None,
                "limit": None,
                "held_version": None,
            },
            "checkpoints",
            id="CHANNEL_HISTORY_BY_ID_SQL",
        ),
        pytest.param(
            _sql.DELTA_HISTORY_LATEST_SQL,
            # no checkpoint holds `zz`, so the walk climbs the whole chain
            {"thread_id": "t", "checkpoint_ns": "", "channels": ["zz"]},
            "checkpoints",
            id="DELTA_HISTORY_LATEST_SQL",
        ),
        pytest.param(
            ext_sql.FORK_THREAD_SQL,
            {
                "source": "t",
                "target": "fork",
                "checkpoint_id": f"{_CHAIN:06d}",
                "include_subgraphs": True,
            },
            "checkpoints",
            id="FORK_THREAD_SQL",
        ),
        pytest.param(
            ext_sql.FORK_THREAD_SHALLOW_SQL,
            {
                "source": "t",
                "target": "fork",
                "checkpoint_id": f"{_CHAIN:06d}",
                "include_subgraphs": True,
                "thread_id": "t",
            },
            "checkpoints",
            id="FORK_THREAD_SHALLOW_SQL",
        ),
        *(
            pytest.param(
                statement,
                {"thread_id": "t", "checkpoint_id": f"{_CHAIN - 1:06d}"},
                "checkpoints",
                id=name,
            )
            for name, statement in {
                "REWIND_HOLD_SQL": ext_sql.REWIND_HOLD_SQL,
                "REWIND_DELETE_SQL": ext_sql.REWIND_DELETE_SQL,
            }.items()
        ),
        pytest.param(
            ext_sql.CHANNEL_VALUES_LATEST_OF_THREADS_SQL,
            {
                "thread_ids": ["t", *(f"o{k}" for k in range(1, 101))],
                "checkpoint_ns": "",
                "channels": ["m"],
                "held_threads": ["t"],
                "held_channels": ["m"],
                "held_versions": ["000001"],
            },
            "checkpoint_blobs",
            id="CHANNEL_VALUES_LATEST_OF_THREADS_SQL",
        ),
        pytest.param(
            _sql.REHYDRATE_PATCHES_SQL.replace("%s", "%(first)s", 1).replace(
                "%s", "%(end)s"
            ),
            {"first": "(0,0)", "end": "(4,0)"},
            "checkpoint_blobs",
            id="REHYDRATE_PATCHES_SQL",
        ),
    ],
)
async def test_per_row_lookups_probe_the_key_on_a_long_thread_among_many(
    db: str,
    mode: str,
    text: LiteralString,
    args: dict[LiteralString, Any],
    relation: str,
) -> None:
    """A walk's hop, or a patch's own and base rows, is one primary-key probe. A plan that
    guesses the thread at two rows otherwise reads the whole thread at every hop or patch,
    by a scan or by a join filter over it once materialized: work grows with its square."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await _long_thread_among_many(conn)
        await conn.execute("PREPARE probe AS " + _positional(text, args))
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        async with conn.transaction(force_rollback=True):  # the fork writes
            cur = await conn.execute(
                sql.SQL(
                    "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE probe ({})"
                ).format(sql.SQL(", ").join(map(sql.Literal, args.values())))
            )
            row = await cur.fetchone()
    assert row is not None
    plan = row[0][0]["Plan"]
    read = rows_read(plan, relation) + _join_filter_removed(plan)

    # linear in the thread: a fork also reads the whole thread to select and count it
    thread = _CHAIN + _SUBGRAPH
    assert read <= 5 * thread, f"{relation}: {read} rows read, thread of {thread}"


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
async def test_a_streamed_export_reads_a_never_analysed_thread_once(
    db: str, mode: str
) -> None:
    """The key scan reads each patch row once: with no statistics a probe per value goes
    through ``opc_blob_patch_base`` and reads the channel's every patch. A batch's rows
    are primary-key probes: a join reads the whole thread again for each batch."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for table in ("checkpoint_blobs", "opc_blob_patch"):
            await conn.execute(
                sql.SQL("ALTER TABLE {} SET (autovacuum_enabled = false)").format(
                    sql.Identifier(table)
                )
            )
        await _long_thread_among_many(conn, analyse=False)
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        await conn.execute(
            "PREPARE keys (text) AS "
            + ext_sql.STREAM_BLOB_KEYS_SQL.replace("%(thread_id)s", "$1")
        )
        await conn.execute(
            "PREPARE batch (text, text[], text[], text[]) AS "
            + ext_sql.STREAM_BLOBS_SQL.replace("%(thread_id)s", "$1")
            .replace("%(checkpoint_ns)s", "$2")
            .replace("%(channel)s", "$3")
            .replace("%(version)s", "$4")
        )
        batch = [f"{i:06d}" for i in range(1, _CHAIN // 2)]
        plans: list[dict[str, Any]] = []
        for call in (
            sql.SQL("keys ('t')"),
            sql.SQL("batch ('t', {}, {}, {})").format(
                [""] * len(batch), ["m"] * len(batch), batch
            ),
        ):
            cur = await conn.execute(
                sql.SQL("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE {}").format(
                    call
                )
            )
            row = await cur.fetchone()
            assert row is not None
            plans.append(row[0][0]["Plan"])

    keys, rows = plans
    assert rows_read(keys, "opc_blob_patch") == _CHAIN - 1
    # each value and, for a patch, its base's size
    assert rows_read(keys, "checkpoint_blobs") <= 2 * _CHAIN
    assert _join_filter_removed(keys) == 0
    assert rows_read(rows, "checkpoint_blobs") == len(batch)


def _most_rows(plan: dict[str, Any]) -> int:
    """The most rows a node of the plan passed on, over all its loops."""
    own = plan["Actual Rows"] * plan["Actual Loops"]
    return max(own, *(_most_rows(p) for p in plan.get("Plans", [])), 0)


@pytest.mark.parametrize("analyse", [False, True], ids=["never-analysed", "analysed"])
async def test_a_streamed_export_reads_the_checkpoints_once_for_all_leftover_patch_rows(
    db: str, *, analyse: bool
) -> None:
    """Whether a checkpoint names a patch row without a value is asked of the set of all
    named versions. Asked row by row, the work grows with the thread's square."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await _never_analyse(conn)
        await _long_thread_among_many(conn, analyse=analyse)
        # below what the planner expects the set to take, as a long thread's is
        await conn.execute("SET work_mem = '64kB'")
        query = "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + (
            ext_sql.STREAM_BLOB_KEYS_SQL
        )
        plans: list[dict[str, Any]] = []
        for _ in range(2):
            cur = await conn.execute(query, {"thread_id": "t"})
            row = await cur.fetchone()
            assert row is not None
            plans.append(row[0][0]["Plan"])
            # without the foreign keys' triggers, so the patch rows outlive their values
            await conn.execute("SET session_replication_role = replica")
            await conn.execute(
                "DELETE FROM checkpoint_blobs WHERE thread_id = 't' AND version > '000001'"
            )

    whole, leftovers = plans
    assert rows_read(whole, "checkpoints") == 0  # no patch row lacks its value
    assert rows_read(leftovers, "checkpoints") <= _CHAIN + _SUBGRAPH
    assert _most_rows(leftovers) <= 3 * _CHAIN
    assert _join_filter_removed(leftovers) == 0


async def _never_analyse(conn: AsyncConnection[Any]) -> None:
    """Keep autovacuum from giving the tables the reads join any planner statistics."""
    for table in (
        "checkpoints",
        "checkpoint_blobs",
        "checkpoint_writes",
        "opc_blob_patch",
    ):
        await conn.execute(
            sql.SQL("ALTER TABLE {} SET (autovacuum_enabled = false)").format(
                sql.Identifier(table)
            )
        )


async def test_reads_find_a_patch_row_by_its_key_on_never_analysed_tables(
    db: str,
) -> None:
    """A read looks up one patch row per stored value. Without statistics the planner
    preferred ``opc_blob_patch_base``, which finds the channel's every patch (#151)."""
    steps, page = 60, 20
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, max_size=1) as saver:

        async def index_rows_read() -> int:
            async with saver.pool.connection() as conn:
                await conn.execute("SELECT pg_stat_force_next_flush()")
                cur = await conn.execute(
                    """
                    SELECT sum(idx_tup_read)::int FROM pg_stat_user_indexes
                    WHERE relname = 'opc_blob_patch'
                    """
                )
                row: Any = await cur.fetchone()
            return row[0]

        async with saver.pool.connection() as conn:
            await _never_analyse(conn)
        items = [f"turn-{i:04d}-payload-{i * 7919}" for i in range(400)]
        config: Any = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        last = config
        for step in range(1, steps + 1):
            cp = empty_checkpoint()
            cp["id"] = f"{step:04d}"
            cp["channel_values"] = {"m": [*items, *(f"new-{j}" for j in range(step))]}
            cp["channel_versions"] = {"m": f"{step:04d}"}
            last = await saver.aput(last, cp, {}, {"m": f"{step:04d}"})
        async with saver.pool.connection() as conn:
            cur = await conn.execute("SELECT count(*) FROM opc_blob_patch")
            row: Any = await cur.fetchone()
        assert row[0] > page  # else a read of every patch would pass

        start = await index_rows_read()
        await saver.aget_tuple(config)
        after_get = await index_rows_read()
        listed = [t async for t in saver.alist(config, limit=page)]
        after_list = await index_rows_read()

    assert len(listed) == page
    assert after_get - start <= 1
    assert after_list - after_get <= page


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
async def test_a_put_finds_its_patchs_base_by_key_on_never_analysed_tables(
    db: str, mode: str
) -> None:
    """A put checks that the row its patch was made against is still stored (ADR-0080). It
    reads that row alone, however many versions of the channel there are."""
    uri = make_conninfo(db, options=f"-c plan_cache_mode={mode}")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri, max_size=1) as saver:

        async def blob_rows_read() -> tuple[int, int]:
            async with saver.pool.connection() as conn:
                await conn.execute("SELECT pg_stat_force_next_flush()")
                cur = await conn.execute(
                    """
                    SELECT t.seq_tup_read::int, sum(i.idx_tup_read)::int
                    FROM pg_stat_user_tables t JOIN pg_stat_user_indexes i USING (relid)
                    WHERE t.relname = 'checkpoint_blobs' GROUP BY 1
                    """
                )
                row: Any = await cur.fetchone()
            return row

        async def put(last: Any, step: int) -> Any:
            cp = empty_checkpoint()
            cp["id"] = f"{step:04d}"
            cp["channel_values"] = {"m": [*items, *(f"new-{j}" for j in range(step))]}
            cp["channel_versions"] = {"m": f"{step:04d}"}
            return await saver.aput(last, cp, {}, {"m": f"{step:04d}"})

        async with saver.pool.connection() as conn:
            await _never_analyse(conn)
        items = [f"turn-{i:04d}-payload-{i * 7919}" for i in range(400)]
        last: Any = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        for step in range(1, 9):  # the plan is cached while the table is small
            last = await put(last, step)
        async with saver.pool.connection() as conn:
            await conn.execute(
                """
                INSERT INTO checkpoint_blobs
                SELECT 't', '', 'm', 'x' || i, 'msgpack', '\\x00'
                FROM generate_series(1, 4000) i
                """
            )
        seq, by_index = await blob_rows_read()
        await put(last, 9)
        seq_after, by_index_after = await blob_rows_read()
        patches = saver.stats().patch_writes

    assert patches == 8  # all but the first
    assert seq_after == seq
    # the base, for this check and for the foreign key's, and the new row for its own key's
    assert by_index_after - by_index <= 4


async def _patched_and_plain_channels(conn: AsyncConnection[Any], steps: int) -> None:
    """Thread ``t``: ``steps`` checkpoints, each with its own version of two channels. ``m``
    holds patches against its first value. ``a`` holds only full copies, so none has a patch
    row, and it sorts before every patch row of the thread."""
    n = {"n": steps}
    await conn.execute(
        """
        INSERT INTO checkpoints
            (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint)
        SELECT 't', '', lpad(i::text, 6, '0'),
               CASE WHEN i > 1 THEN lpad((i - 1)::text, 6, '0') END,
               jsonb_build_object('v', 4, 'channel_values', '{}'::jsonb,
                   'channel_versions', jsonb_build_object(
                       'a', lpad(i::text, 6, '0'), 'm', lpad(i::text, 6, '0')))
        FROM generate_series(1, %(n)s) i
        """,
        n,
    )
    await conn.execute(
        """
        INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
        SELECT 't', '', ch, lpad(i::text, 6, '0'),
               CASE WHEN ch = 'm' AND i > 1 THEN 'opc:x' ELSE 'msgpack' END, '\\x00'
        FROM generate_series(1, %(n)s) i CROSS JOIN (VALUES ('a'), ('m')) v(ch)
        """,
        n,
    )
    await conn.execute(
        """
        INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
        SELECT 't', '', 'm', lpad(i::text, 6, '0'), '000001'
        FROM generate_series(2, %(n)s) i
        """,
        n,
    )


def _scans(plan: dict[str, Any], relation: str) -> list[dict[str, Any]]:
    """The plan's scan nodes of ``relation``."""
    own = [plan] if plan.get("Relation Name") == relation else []
    return own + [s for p in plan.get("Plans", []) for s in _scans(p, relation)]


@pytest.mark.parametrize("analyse", [False, True], ids=["never-analysed", "analysed"])
@pytest.mark.parametrize("steps", [400, 10_000])
async def test_a_patch_row_lookup_is_one_key_probe_with_or_without_a_row(
    db: str, steps: int, analyse: bool
) -> None:
    """Each lookup reads at most its own row and a key probe's few blocks, however long the
    thread is (#151). Blocks, because entries a scan drops inside the index are in no row
    count: Postgres before 18 walked the rest of the thread for a value with no patch row.
    Two lengths, because the planner's costs depend on how deep each index is."""
    one: dict[LiteralString, Any] = {"thread_id": "t", "checkpoint_ns": ""}
    ids = [f"{i:06d}" for i in (1, steps // 2, steps)]
    history: dict[LiteralString, Any] = {
        **one,
        "before": None,
        "limit": 10,
        "held_version": None,
    }
    page = _sql.select_sql(
        "thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s"
    )
    # the statement, its arguments and how many values it looks up
    reads: dict[str, tuple[LiteralString, dict[LiteralString, Any], int]] = {
        "latest": (_sql.GET_LATEST_SQL, one, 2),
        "by id, bases held": (
            _sql.GET_BY_ID_SKIP_SQL,
            {
                **one,
                "checkpoint_id": ids[1],
                "limit": 1,
                "skip_channels": ["m"],
                "skip_versions": ["000001"],
            },
            2,
        ),
        "page": (page, {**one, "limit": 20}, 40),
        "by keys": (
            _sql.SELECT_BY_KEYS_SQL,
            {"threads": ["t"] * 3, "nss": [""] * 3, "ids": ids},
            6,
        ),
        "channel values": (
            ext_sql.CHANNEL_VALUES_LATEST_SQL,
            {
                **one,
                "channels": ["a", "m"],
                "held_threads": ["t"],
                "held_channels": ["m"],
                "held_versions": ["000001"],
            },
            2,
        ),
        "history, patched": (
            ext_sql.CHANNEL_HISTORY_LATEST_SQL,
            {**history, "channel": "m"},
            10,
        ),
        "history, plain": (
            ext_sql.CHANNEL_HISTORY_LATEST_SQL,
            {**history, "channel": "a"},
            10,
        ),
    }
    wrong: list[str] = []
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await _never_analyse(conn)
        await _patched_and_plain_channels(conn, steps)
        if analyse:
            await conn.execute("VACUUM ANALYZE")
        for name, (text, args, lookups) in reads.items():
            await conn.execute("PREPARE probe AS " + _positional(text, args))
            for mode in ("force_generic_plan", "force_custom_plan"):
                await conn.execute(
                    sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
                )
                cur = await conn.execute(
                    sql.SQL(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE probe ({})"
                    ).format(sql.SQL(", ").join(map(sql.Literal, args.values())))
                )
                row = await cur.fetchone()
                assert row is not None
                plan = row[0][0]["Plan"]
                scans = _scans(plan, "opc_blob_patch")
                loops = sum(s["Actual Loops"] for s in scans)
                rows = rows_read(plan, "opc_blob_patch")
                blocks = sum(
                    s["Shared Hit Blocks"] + s["Shared Read Blocks"] for s in scans
                )
                assert loops == lookups, name
                # three index levels, the row, and a leaf's neighbour
                if rows > lookups or blocks > 5 * lookups:
                    wrong.append(
                        f"{name}, {mode}: {rows} rows, {blocks} blocks, {lookups} lookups"
                    )
            await conn.execute("DEALLOCATE probe")
    assert not wrong, "\n".join(wrong)


# Text that some collation ignores a part of, or takes for other text of the list.
_LOOK_ALIKES = [
    *("", " ", "0", "1", "01", "1 ", " 1", "1.0", "1.00", "1.0.5", "1-0", "10", "1_0"),
    *("a", "A", "b", "B", "ab", "a b", "a-b", "a.b", "aB", "\\", "%", "a%"),
    *("\u00e9", "e\u0301", "\u00c9", "e", "\u00df", "ss", "\ufb01", "fi", "\uff11"),
    *("i", "I", "\u0131", "\u0130", "\u200b1", "1\u200b", "\U0001f600"),
    *(
        "00000000000000000000000000000001.0.12",
        "00000000000000000000000000000001.0.120",
    ),
]
# What follows CREATE COLLATION, and whether it takes different text for equal.
_COLLATIONS: dict[str, tuple[LiteralString, bool]] = {
    "C": ('FROM "C"', False),
    "en_US": ('FROM "en_US.utf8"', False),
    "icu, punctuation last": (
        "(provider = icu, locale = 'en-US-u-ka-shifted')",
        False,
    ),
    "icu, base letters only": (
        "(provider = icu, locale = 'und-u-ks-level1', deterministic = false)",
        True,
    ),
}


@pytest.mark.parametrize("collation", _COLLATIONS)
async def test_a_patch_row_lookup_finds_the_row_with_an_equal_key(
    db: str, collation: str
) -> None:
    """The lookup asks for a range of one version (#151). It finds what plain equality on
    the whole key finds, whatever the key columns' collation: an order may place different
    texts together, but only a nondeterministic collation makes them equal."""
    definition, equates = _COLLATIONS[collation]
    rng = random.Random(151)
    texts = {
        "".join(rng.choices("aAbB01 .-_\u00e9\u0301", k=rng.randint(1, 5)))
        for _ in range(400)
    }
    versions = [*_LOOK_ALIKES, *sorted(texts - set(_LOOK_ALIKES))]
    keys = [
        key
        for key in itertools.product(("t", "T"), ("", "t"), ("m", "m ", "M"), versions)
        if rng.random() < 0.5
    ]
    rows = [(*key, f"base-{i}") for i, key in enumerate(keys) if rng.random() < 0.5]
    lookup = sql.SQL(", {} SELECT * FROM vals").format(
        sql.SQL(_sql._with_bases(skip=False))
    )
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute("CREATE SCHEMA other")
        await conn.execute(
            sql.SQL("CREATE COLLATION other.c {}").format(sql.SQL(definition))
        )
        # the real table's indexes without its foreign keys
        await conn.execute(
            "CREATE TABLE other.opc_blob_patch (LIKE opc_blob_patch INCLUDING ALL)"
        )
        for column in ("thread_id", "checkpoint_ns", "channel", "version"):
            await conn.execute(
                sql.SQL(
                    "ALTER TABLE other.opc_blob_patch ALTER {} TYPE text COLLATE other.c"
                ).format(sql.Identifier(column))
            )
        await conn.execute("SET search_path = other, public")
        async with conn.cursor() as cur:
            await cur.executemany(
                "INSERT INTO opc_blob_patch VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                rows,
            )
        cur = await conn.execute("SELECT * FROM opc_blob_patch")
        stored: dict[Any, str] = {row[:4]: row[4] for row in await cur.fetchall()}
        asked = [list(column) for column in zip(*keys, strict=True)]
        named = sql.SQL("""
            WITH keys AS (
                SELECT * FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[])
                    AS k(thread_id, checkpoint_ns, channel, version)
            )""")
        cur = await conn.execute(named + lookup, asked)
        found = {row[:4]: row[4] for row in await cur.fetchall()}
        cur = await conn.execute(
            named
            + sql.SQL("""
            SELECT k.*, p.base_version FROM keys k LEFT JOIN opc_blob_patch p
                USING (thread_id, checkpoint_ns, channel, version)
            """),
            asked,
        )
        equal = {row[:4]: row[4] for row in await cur.fetchall()}

    assert found == equal
    assert len(found) == len(keys)
    if equates:  # else this collation tests nothing the others do not
        assert any(base and key not in stored for key, base in found.items())
    else:
        assert found == {key: stored.get(key) for key in keys}
    assert None in found.values()


def _join_filter_removed(plan: dict[str, Any]) -> int:
    """Rows the plan's join filters compared and dropped, over all their loops."""
    own = plan.get("Rows Removed by Join Filter", 0) * plan.get("Actual Loops", 1)
    return own + sum(_join_filter_removed(p) for p in plan.get("Plans", []))


_WRITES = 3


async def _threads_with_writes(
    conn: AsyncConnection[Any], chain: int, small: int
) -> None:
    """Thread ``t``, a format-v3 root chain of ``chain`` checkpoints, and ``small`` threads
    of two; ``_WRITES`` writes each, one of them a pending send."""
    await conn.execute("DROP TABLE IF EXISTS rows_of")
    await conn.execute(
        """
        CREATE TEMP TABLE rows_of AS
        SELECT th.t, i
        FROM (SELECT 't' AS t, %(chain)s AS n
              UNION ALL SELECT 'o' || k, 2 FROM generate_series(1, %(small)s) k) th
        CROSS JOIN LATERAL generate_series(1, th.n) i
        """,
        {"chain": chain, "small": small},
    )
    await conn.execute(
        """
        INSERT INTO checkpoints
            (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint)
        SELECT t, '', lpad(i::text, 6, '0'),
               CASE WHEN i > 1 THEN lpad((i - 1)::text, 6, '0') END,
               jsonb_build_object('v', 3, 'channel_values', '{}'::jsonb,
                   'channel_versions', '{}'::jsonb)
        FROM rows_of
        """
    )
    await conn.execute(
        """
        INSERT INTO checkpoint_writes (thread_id, checkpoint_ns, checkpoint_id, task_id, idx,
                                       channel, type, blob, task_path)
        SELECT t, '', lpad(i::text, 6, '0'), 'task', j,
               CASE WHEN j = 0 THEN %(tasks)s ELSE 'm' END, 'msgpack', '\\x00', ''
        FROM rows_of CROSS JOIN generate_series(0, %(w)s - 1) j
        """,
        {"tasks": TASKS, "w": _WRITES},
    )


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
@pytest.mark.parametrize("limit", [1, _LIST_PAGE_SIZE])
async def test_writes_subplans_probe_the_key_after_the_tables_grow_unanalysed(
    db: str, mode: str, limit: int
) -> None:
    """A read's pending writes and sends are primary-key probes, also in a plan cached
    while the tables held a few rows and were never analysed. Such a plan otherwise reads
    the thread's writes by the ``thread_id`` index for each checkpoint (#94)."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for table in ("checkpoints", "checkpoint_blobs", "checkpoint_writes"):
            await conn.execute(
                sql.SQL("ALTER TABLE {} SET (autovacuum_enabled = false)").format(
                    sql.Identifier(table)
                )
            )
        await _threads_with_writes(conn, 3, 0)
        await conn.execute(
            "PREPARE read_page (text, text, bigint) AS "
            + _numbered(
                _sql.select_sql(
                    "thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s"
                )
            )
        )
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        await conn.execute("EXECUTE read_page ('t', '', 1)")  # caches a generic plan
        await conn.execute("DELETE FROM checkpoints; DELETE FROM checkpoint_writes")
        await _threads_with_writes(conn, _CHAIN, _SMALL_THREADS)
        cur = await conn.execute(
            sql.SQL(
                "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE read_page ('t', '', {})"
            ).format(sql.Literal(limit))
        )
        row = await cur.fetchone()
    assert row is not None
    plan = row[0][0]["Plan"]
    read = rows_read(plan, "checkpoint_writes") + _join_filter_removed(plan)

    # each checkpoint's own writes and its parent's
    assert read <= 2 * _WRITES * limit, f"{read} writes read for {limit} checkpoints"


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
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await _three_step_thread(saver)
        cached = saver._base_cache.get(("t", "", "m"))
        assert cached is not None
        saver._base_cache.put(
            ("t", "", "m"),
            _patch.Base.from_raw(
                "01", b"wrong-base-bytes-" * 400, cached.stored_len, cached.xid
            ),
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


@pytest.mark.parametrize(
    ("full_copies_only", "statement"),
    [(False, "GET_LATEST_SKIP_SQL"), (True, "GET_LATEST_SQL")],
)
async def test_latest_read_keeps_a_generic_plan(
    db: str, monkeypatch: pytest.MonkeyPatch, full_copies_only: bool, statement: str
) -> None:
    """After Postgres's 5 custom plans, a warm connection reuses the latest read's generic
    plan. A ``LIMIT`` parameter there is guessed at a tenth of the thread, which priced the
    generic plan far above the custom one, so every read was planned again (#88)."""
    reads = 10
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, max_size=1, full_copies_only=full_copies_only
    ) as saver:
        items = [f"turn-{i:04d}-payload-{i * 7919}" for i in range(100)]
        last: Any = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        for step in range(1, 101):
            cp = empty_checkpoint()
            cp["id"] = f"{step:04d}"
            cp["channel_values"] = {
                "m": [*items, *(f"appended-{j}" for j in range(step))]
            }
            cp["channel_versions"] = {"m": f"{step:04d}"}
            last = await saver.aput(last, cp, {}, {"m": f"{step:04d}"})
        async with await AsyncConnection.connect(db, autocommit=True) as other:
            await other.execute("VACUUM ANALYZE")
        sent = _record_reads(saver, monkeypatch)
        for _ in range(reads):
            await saver.aget_tuple(
                {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
            )
        async with saver.pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT generic_plans, custom_plans FROM pg_prepared_statements
                WHERE statement LIKE '%%page AS MATERIALIZED%%'
                  AND statement NOT LIKE '%%pg_prepared_statements%%'
                """
            )
            plans = await cur.fetchall()

    assert set(sent) == {statement}
    assert plans == [(reads - 5, 5)]


@pytest.mark.parametrize("analysed", [False, True])
@pytest.mark.parametrize("channels", [1, 4])
@pytest.mark.parametrize("patched", [False, True])
async def test_a_put_keeps_a_generic_plan(
    db: str, patched: bool, channels: int, analysed: bool
) -> None:
    """As above, for a put. Its plan looks up the base of each patch it has, and a generic
    plan cannot see how many there are (ADR-0080)."""
    puts = 12
    items = [f"turn-{i:04d}-payload-{i * 7919}" for i in range(100 if patched else 1)]
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, max_size=1) as saver:
        async with saver.pool.connection() as conn:
            await _never_analyse(conn)
            await conn.execute(
                """
                INSERT INTO checkpoint_blobs
                SELECT 'other', '', 'm', i::text, 'msgpack', '\\x00'
                FROM generate_series(1, 20000) i
                """
            )
            if analysed:
                await conn.execute("ANALYZE")
        last: Any = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        for step in range(1, puts + 1):
            versions: Any = {f"m{c}": f"{step:04d}" for c in range(channels)}
            cp = empty_checkpoint()
            cp["id"] = f"{step:04d}"
            cp["channel_values"] = {c: [*items, f"appended-{step}"] for c in versions}
            cp["channel_versions"] = versions
            last = await saver.aput(last, cp, {}, versions)
        async with saver.pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT generic_plans, custom_plans FROM pg_prepared_statements
                WHERE statement LIKE '%%INSERT INTO opc_blob_patch%%'
                  AND statement NOT LIKE '%%pg_prepared_statements%%'
                """
            )
            plans = await cur.fetchall()
        patches = saver.stats().patch_writes

    assert patches == ((puts - 1) * channels if patched else 0)
    assert plans == [(puts - 5, 5)]


#: Idle threads, and the root checkpoints of each.
_IDLE, _HISTORY = 200, 50


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
@pytest.mark.parametrize(
    ("text", "types", "args", "found", "most_read"),
    [
        pytest.param(
            _sql.SWEEP_CANDIDATES_MATCHING_SQL,
            "interval, bigint, boolean, jsonb, text[]",
            {
                "idle_for": "0",
                "limit": 11,
                "dry_run": False,
                "filter": '{"k": "rare"}',
                "left_alone": "{}",
            },
            1,
            _IDLE,  # each one's latest root checkpoint
            id="sweep-rare",
        ),
        pytest.param(
            _sql.SWEEP_CANDIDATES_MATCHING_SQL,
            "interval, bigint, boolean, jsonb, text[]",
            {
                "idle_for": "0",
                "limit": 11,
                "dry_run": False,
                "filter": '{"k": "usual"}',
                "left_alone": "{}",
            },
            11,
            12,  # it stops at the limit; one thread in the way may be the rare one
            id="sweep-usual",
        ),
        pytest.param(
            ext_sql.THIN_CANDIDATES_SQL,
            "interval, text, jsonb, bigint, bigint",
            {
                "idle_for": "0",
                "after_thread": "",
                "filter": '{"k": "rare"}',
                "keep_last": 1,
                "limit": 11,
            },
            1,
            _IDLE + _HISTORY,  # the same, and the match's own checkpoints
            id="thin-rare",
        ),
        pytest.param(
            ext_sql.THIN_CANDIDATES_FIRST_SQL,
            "interval, jsonb, bigint, bigint",
            {
                "idle_for": "0",
                "filter": '{"k": "rare"}',
                "keep_last": 1,
                "limit": 11,
            },
            1,
            _IDLE + _HISTORY,
            id="thin-rare-first",
        ),
        pytest.param(
            ext_sql.AGE_SWEEP_THREADS_SQL,
            "text, jsonb, bigint",
            {"after_thread": "", "filter": '{"k": "rare"}', "limit": 11},
            1,
            _IDLE,
            id="age-rare",
        ),
        pytest.param(
            ext_sql.AGE_SWEEP_THREADS_SQL,
            "text, jsonb, bigint",
            {"after_thread": "t5", "filter": "{}", "limit": 11},
            11,
            11,
            id="age-page",
        ),
    ],
)
async def test_picking_idle_threads_by_metadata_probes_each_threads_latest_checkpoint(
    db: str,
    mode: str,
    text: LiteralString,
    types: LiteralString,
    args: dict[LiteralString, Any],
    found: int,
    most_read: int,
) -> None:
    """One key probe per idle thread it looks at, never its whole history or the table."""
    sizes = {"threads": _IDLE, "history": _HISTORY}
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute(
            """
            INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, checkpoint,
                                     metadata)
            SELECT 't' || t, '', lpad(i::text, 6, '0'), '{"v": 4}',
                   jsonb_build_object('k', CASE WHEN t = 7 THEN 'rare' ELSE 'usual' END)
            FROM generate_series(1, %(threads)s) t, generate_series(1, %(history)s) i
            """,
            sizes,
        )
        await conn.execute(
            """
            INSERT INTO opc_thread_head (thread_id, head_id, seq, touched_at)
            SELECT 't' || t, lpad(%(history)s::text, 6, '0'), 0, now() - interval '1 day'
            FROM generate_series(1, %(threads)s) t
            """,
            sizes,
        )
        await conn.execute("VACUUM ANALYZE")
        await conn.execute(
            "PREPARE probe (" + types + ") AS " + _positional(text, args)
        )
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        execute = sql.SQL("EXECUTE probe ({})").format(
            sql.SQL(", ").join(map(sql.Literal, args.values()))
        )
        rows = await (await conn.execute(execute)).fetchall()
        cur = await conn.execute(
            sql.SQL("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {}").format(execute)
        )
        row = await cur.fetchone()
    assert row is not None

    assert len(rows) == found
    assert rows_read(row[0][0]["Plan"], "checkpoints") <= most_read


@pytest.mark.parametrize("mode", ["force_generic_plan", "force_custom_plan"])
@pytest.mark.parametrize("planned_at", [3, 100])
async def test_a_delta_history_reads_its_chain_once_after_the_tables_grow_unanalysed(
    db: str, mode: str, planned_at: int
) -> None:
    """A history reads each checkpoint and pending write of its chain once, and looks stored
    values up by their key, also in a plan cached while the tables held a few rows and were
    never analysed. One checkpoint at a time, such a plan read the thread's writes by the
    ``thread_id`` index at every hop.

    A generic plan made when the writes' primary key has just outgrown one page, as with 100
    checkpoints here, still uses that index, but once per stretch and not per checkpoint."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await _never_analyse(conn)
        await _threads_with_writes(conn, planned_at, 0)
        await conn.execute(
            "PREPARE history (text, text, text, text[]) AS "
            + _positional(
                _sql.DELTA_HISTORY_BY_ID_SQL,
                ("thread_id", "checkpoint_ns", "checkpoint_id", "channels"),
            )
        )
        await conn.execute(
            sql.SQL("SET plan_cache_mode = {}").format(sql.Literal(mode))
        )
        # caches a generic plan
        await conn.execute("EXECUTE history ('t', '', '000003', ARRAY['m'])")
        await conn.execute("DELETE FROM checkpoints; DELETE FROM checkpoint_writes")
        await _threads_with_writes(conn, _CHAIN, _SMALL_THREADS)
        # none of the versions that the checkpoints name is stored, only others of `m`
        await conn.execute(
            """UPDATE checkpoints SET checkpoint = jsonb_build_object('channel_versions',
                                                       jsonb_build_object('m', checkpoint_id));
               INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type)
               SELECT t, '', 'm', 'other-' || i, 'msgpack' FROM rows_of"""
        )
        target = _CHAIN - 50
        cur = await conn.execute(
            sql.SQL(
                """EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
                   EXECUTE history ('t', '', {}, ARRAY['m'])"""
            ).format(sql.Literal(f"{target:06d}"))
        )
        row = await cur.fetchone()
    assert row is not None
    plan = row[0][0]["Plan"]

    # nothing seeds `m`, so the walk goes to the root
    assert plan["Actual Rows"] == (target - 1) * (_WRITES - 1)
    # a plan's rows are rounded averages per loop
    assert _rows_compared(plan) == pytest.approx(target, rel=0.02)
    writes = rows_read(plan, "checkpoint_writes") + _join_filter_removed(plan)
    most = (target - 1) * _WRITES
    if planned_at == 100 and mode == "force_generic_plan":
        most = 6 * _CHAIN * _WRITES  # the start and stretches of 16, 32, 64, 128 and 9
    assert (target - 1) * _WRITES * 0.98 <= writes <= most * 1.02
    assert rows_read(plan, "checkpoint_blobs") == 0


async def test_a_delta_history_keeps_its_cached_plan_after_the_first_statistics(
    db: str,
) -> None:
    """Postgres plans a statement anew at each execution while the cached plan's estimate is
    above the average of those before. A connection's first history reads are of a new
    database, so an estimate that jumps with the first statistics means hundreds of plans, of
    which each costs more than a short walk gains."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await _never_analyse(conn)
        await _threads_with_writes(conn, 3, 0)
        await conn.execute(
            "PREPARE history (text, text, text, text[]) AS "
            + _positional(
                _sql.DELTA_HISTORY_BY_ID_SQL,
                ("thread_id", "checkpoint_ns", "checkpoint_id", "channels"),
            )
        )
        for _ in range(6):
            await conn.execute("EXECUTE history ('t', '', '000003', ARRAY['m'])")
        await conn.execute("DELETE FROM checkpoints; DELETE FROM checkpoint_writes")
        await _threads_with_writes(conn, 1_000, 0)
        await conn.execute(
            """UPDATE checkpoints SET checkpoint = jsonb_build_object('channel_versions',
                                                       jsonb_build_object('m', checkpoint_id));
               INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type)
               SELECT t, '', 'm', 'other-' || i, 'msgpack' FROM rows_of"""
        )
        await conn.execute("ANALYZE")
        for _ in range(100):
            await conn.execute("EXECUTE history ('t', '', '000250', ARRAY['m'])")
        cur = await conn.execute(
            "SELECT generic_plans, custom_plans FROM pg_prepared_statements"
            " WHERE name = 'history'"
        )
        ((cached, anew),) = await cur.fetchall()

    assert cached + anew == 106
    assert anew <= 40


async def test_a_delta_history_keeps_no_inline_value_while_it_walks(db: str) -> None:
    """A ``str`` channel is stored in its checkpoint. A page of 256 checkpoints with a long
    one is larger than ``work_mem``, so holding it would write temporary files."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await _threads_with_writes(conn, 256, 0)
        await conn.execute(
            """UPDATE checkpoints SET checkpoint = jsonb_set(checkpoint, '{channel_values}',
                   jsonb_build_object('doc', repeat(checkpoint_id, 10000)))"""
        )
        cur = await conn.execute(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + _sql.DELTA_HISTORY_BY_ID_SQL,
            {
                "thread_id": "t",
                "checkpoint_ns": "",
                "checkpoint_id": "000256",
                "channels": ["m"],
            },
        )
        row = await cur.fetchone()
    assert row is not None
    plan = row[0][0]["Plan"]

    assert plan["Actual Rows"] == 255 * (_WRITES - 1)
    assert plan["Temp Written Blocks"] == 0
