"""``_sql.RETAIN_CHAINS_SQL``, which keeps the checkpoints that kept DeltaChannel
checkpoints read: the same rows as walking every kept checkpoint on its own, visiting
shared history once."""

from __future__ import annotations

import random
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _sql

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

# The statement without the merging of walks: each kept checkpoint walks on its own.
_EACH_ON_ITS_OWN: LiteralString = (
    _sql.walk_sql(_sql._RETAIN_ANCHOR)  # noqa: S608
    + "SELECT DISTINCT checkpoint_ns, checkpoint_id FROM walk"
)
_CHANNELS = ("a", "b", "c")


async def _checkpoint(
    conn: AsyncConnection[Any],
    thread_id: str,
    ns: str,
    number: int,
    parent: int | None,
    *,
    counted: tuple[str, ...],
    seeds: dict[str, str],
) -> None:
    """Checkpoint ``number``, versioning every channel; ``seeds`` says which channels it
    holds a value for, as a stored ``blob`` or ``inline``."""
    checkpoint_id = f"{number:05d}"
    versions = dict.fromkeys(_CHANNELS, checkpoint_id)
    await conn.execute(
        """INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id,
                                    parent_checkpoint_id, checkpoint, metadata)
           VALUES (%s, %s, %s, %s, %s, %s)""",
        (
            thread_id,
            ns,
            checkpoint_id,
            None if parent is None else f"{parent:05d}",
            Jsonb(
                {
                    "v": 4,
                    "channel_versions": versions,
                    "channel_values": {
                        c: 1 for c, how in seeds.items() if how == "inline"
                    },
                }
            ),
            Jsonb({"counters_since_delta_snapshot": {c: [1, 1] for c in counted}}),
        ),
    )
    for channel, how in seeds.items():
        if how == "blob":
            await conn.execute(
                """INSERT INTO checkpoint_blobs
                   (thread_id, checkpoint_ns, channel, version, type, blob)
                   VALUES (%s, %s, %s, %s, 'bytes', 'x')""",
                (thread_id, ns, channel, checkpoint_id),
            )


async def _reached(
    conn: AsyncConnection[Any],
    query: LiteralString,
    thread_id: str,
    kept: list[tuple[str, str]],
) -> set[tuple[str, str]]:
    params = {
        "thread_id": thread_id,
        "kept_ns": [ns for ns, _ in kept],
        "kept_ids": [i for _, i in kept],
    }
    cur = await conn.execute(query, params, prepare=False)
    return {(ns, i) for ns, i in await cur.fetchall()}


def _random_tree(
    rng: random.Random,
) -> Iterator[tuple[str, int, int | None, tuple[str, ...], dict[str, str]]]:
    """Up to two namespaces of branching checkpoints; some threads also have a parent
    newer than its child, and so possibly a loop."""
    disorder = rng.choice((0.0, 0.0, 0.1))
    for ns in ("", "sub:task")[: rng.randint(1, 2)]:
        size = rng.randint(1, 14)
        seed_rate = rng.choice((0.0, 0.1, 0.3))
        for number in range(size):
            parent: int | None = None
            if number:
                parent = number - 1 if rng.random() < 0.7 else rng.randrange(number)
            if rng.random() < disorder:
                parent = rng.randrange(size)
            yield (
                ns,
                number,
                parent,
                tuple(c for c in _CHANNELS if rng.random() < 0.6),
                {
                    c: rng.choice(("blob", "inline"))
                    for c in _CHANNELS
                    if rng.random() < seed_rate
                },
            )


async def test_merged_walks_reach_what_separate_walks_reach(db: str) -> None:
    rng = random.Random(20261221)
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for case in range(600):
            thread_id = f"t{case}"
            keys: list[tuple[str, str]] = []
            for ns, number, parent, counted, seeds in _random_tree(rng):
                await _checkpoint(
                    conn, thread_id, ns, number, parent, counted=counted, seeds=seeds
                )
                keys.append((ns, f"{number:05d}"))
            share = rng.choice((0.3, 0.7, 1.0))
            kept = [key for key in keys if rng.random() < share] or keys[-1:]

            merged = await _reached(conn, _sql.RETAIN_CHAINS_SQL, thread_id, kept)

            assert merged == await _reached(conn, _EACH_ON_ITS_OWN, thread_id, kept), (
                f"case {case}, kept {kept}"
            )


async def test_a_walk_goes_past_a_kept_checkpoint_that_lacks_its_channel(
    db: str,
) -> None:
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await _checkpoint(conn, "t", "", 0, None, counted=(), seeds={"b": "blob"})
        await _checkpoint(conn, "t", "", 1, 0, counted=(), seeds={"a": "blob"})
        await _checkpoint(conn, "t", "", 2, 1, counted=("a",), seeds={})
        await _checkpoint(conn, "t", "", 3, 2, counted=("a", "b"), seeds={})

        reached = await _reached(
            conn, _sql.RETAIN_CHAINS_SQL, "t", [("", "00002"), ("", "00003")]
        )

    assert reached == {("", f"{n:05d}") for n in range(4)}


@pytest.mark.parametrize("counters", [None, [], 1], ids=["null", "array", "number"])
async def test_a_walk_goes_past_a_kept_checkpoint_whose_counters_are_no_object(
    db: str, counters: object
) -> None:
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await _checkpoint(conn, "t", "", 0, None, counted=(), seeds={"a": "blob"})
        await _checkpoint(conn, "t", "", 1, 0, counted=("a",), seeds={})
        await _checkpoint(conn, "t", "", 2, 1, counted=("a",), seeds={})
        await conn.execute(
            "UPDATE checkpoints SET metadata = %s WHERE checkpoint_id = '00001'",
            (Jsonb({"counters_since_delta_snapshot": counters}),),
        )

        reached = await _reached(
            conn, _sql.RETAIN_CHAINS_SQL, "t", [("", "00001"), ("", "00002")]
        )

    assert reached == {("", f"{n:05d}") for n in range(3)}


async def test_a_walk_goes_past_a_kept_checkpoint_whose_parent_is_newer(
    db: str,
) -> None:
    """3 → 1 → 2 → 0: the walk from 1 stops at 2, newer than itself; the one from 3 goes
    on to 0."""
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for number, parent in ((0, None), (1, 2), (2, 0), (3, 1)):
            await _checkpoint(
                conn,
                "t",
                "",
                number,
                parent,
                counted=("a",),
                seeds={} if number else {"a": "blob"},
            )

        reached = await _reached(
            conn, _sql.RETAIN_CHAINS_SQL, "t", [("", "00001"), ("", "00003")]
        )

    assert reached == {("", f"{n:05d}") for n in range(4)}


def _rows_of(plan: dict[str, Any], node_type: str) -> int:
    own = plan["Actual Rows"] if plan["Node Type"] == node_type else 0
    return int(own) + sum(_rows_of(p, node_type) for p in plan.get("Plans", []))


@pytest.mark.parametrize("every", [1, 10], ids=["all-kept", "every-tenth-kept"])
async def test_the_rows_visited_grow_with_the_thread_not_its_square(
    db: str, every: int
) -> None:
    visited: list[int] = []
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        await saver.setup()
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        for size in (100, 200):
            thread_id = f"chain-{size}"
            for number in range(size):
                await _checkpoint(
                    conn,
                    thread_id,
                    "",
                    number,
                    number - 1 if number else None,
                    counted=("a",),
                    seeds={} if number else {"a": "blob"},
                )
            kept = [("", f"{n:05d}") for n in range(size - 1, -1, -every)]
            cur = await conn.execute(
                "EXPLAIN (ANALYZE, FORMAT JSON) " + _sql.RETAIN_CHAINS_SQL,
                {
                    "thread_id": thread_id,
                    "kept_ns": [ns for ns, _ in kept],
                    "kept_ids": [i for _, i in kept],
                },
                prepare=False,
            )
            row = await cur.fetchone()
            assert row is not None
            visited.append(_rows_of(row[0][0]["Plan"], "Recursive Union"))

    assert visited[0] <= 2 * 100
    assert visited[1] <= 2 * 200
