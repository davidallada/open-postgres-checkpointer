# pyright: reportPrivateUsage=false
"""Delta history before and after prune and thinning.

The differential, fork-exact, nearest-seed and no-seed scenarios, each re-run after
keep_latest; the differential and nearest-seed chains also after thinning. The oracle is ``BaseCheckpointSaver``'s own walk over
``aget_tuple``, which shares no SQL with ours. The chains are built the way LangGraph writes
them: versions carried forward, a ``_DeltaSnapshot`` every few steps, and the update counters
since each channel's snapshot in metadata. Every test runs with patches on and in full-copies
mode.

The history statement against a walk by hand, over random threads with branches, loops and
missing parents.

Time travel to a ``DeltaChannel`` checkpoint more than one history page behind the head.

A finding against upstream 3.1.2: the delta history read paged the thread newest-first from
the head, 1,024 rows a page, and a target outside the first page left its walk cursor at
``None``, so the channel came back empty with no error. Upstream 3.2.0 starts the first page
at the target itself (``checkpoint_id <= target``) and does not seed a walk until the
target's row is seen. The time-travel test settles the behaviour on the installed upstream and on our
saver with a real graph: one ``DeltaChannel`` thread of more than one page of checkpoints,
read through the graph's own ``aget_state`` at old checkpoints. Upstream's page is patched
down to 64 rows, so the thread needs ~270 checkpoints rather than over 1,024. Both savers
read the right value; with upstream's walk reverted to the 3.1.2 shape, the unseeded deep
target fails.
"""

from __future__ import annotations

import asyncio
import random
import uuid
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.base import CheckpointMetadata, empty_checkpoint
from langgraph.checkpoint.base.id import uuid6
from langgraph.checkpoint.serde.types import _DeltaSnapshot
from psycopg import AsyncConnection, sql
from psycopg.types.json import Jsonb

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _sql

from ._lifecycle import config, execute, fetch, long_chain, messages
from .conftest import _chat_graph, _DeltaChat

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from langgraph.checkpoint.base import BaseCheckpointSaver

pytestmark = pytest.mark.integration


async def _chain(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    steps: int,
    snapshot_every: Mapping[str, int],
    *,
    parent: str | None = None,
    start: int = 0,
    marker: int = 0,
) -> list[str]:
    """``steps`` checkpoints from ``parent``, oldest first. Channel ``ch`` stores a
    ``_DeltaSnapshot`` at each step a multiple of ``snapshot_every[ch]`` (0: never) and is
    counted in ``counters_since_delta_snapshot`` at every other; every step writes
    ``marker + step`` to every channel."""
    ids: list[str] = []
    versions: dict[str, str] = {}
    for step in range(start, start + steps):
        snapshots = {
            ch: _DeltaSnapshot(messages(20 + step))
            for ch, every in snapshot_every.items()
            if every and step % every == 0
        }
        versions |= dict.fromkeys(snapshot_every, f"{step + 1:08}.{marker}")
        cp = empty_checkpoint()
        cp["id"] = str(uuid6(clock_seq=-1))  # time-ordered, as LangGraph's
        cp["channel_values"] = dict(snapshots)
        cp["channel_versions"] = dict(versions)
        counters = {ch: (1, 1) for ch in snapshot_every if ch not in snapshots}
        metadata: CheckpointMetadata = {
            "source": "loop",
            "step": step,
            "counters_since_delta_snapshot": counters,
        }
        stored = await saver.aput(config(thread, parent), cp, metadata, dict(versions))
        parent = cast("str", stored.get("configurable", {})["checkpoint_id"])
        ids.append(parent)
        await saver.aput_writes(
            stored, [(ch, marker + step) for ch in snapshot_every], str(uuid.uuid4())
        )
    return ids


async def _histories(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    ids: Sequence[str],
    channels: list[str],
) -> dict[str, Any]:
    """Each checkpoint's history by our walk, checked against the generic one."""
    out: dict[str, Any] = {}
    for cid in ids:
        ours = await saver.aget_delta_channel_history(
            config=config(thread, cid), channels=channels
        )
        # the base class's walk over aget_tuple
        generic = await super(
            AsyncOpenPostgresCheckpointer, saver
        ).aget_delta_channel_history(config=config(thread, cid), channels=channels)
        assert ours == generic, cid
        out[cid] = ours
    return out


async def _left(saver: AsyncOpenPostgresCheckpointer, thread: str) -> set[str]:
    return {t.checkpoint["id"] async for t in saver.alist(config(thread))}


_CHANNELS = {"messages": 7, "river": 11, "never": 0}


async def test_history_matches_the_generic_walk_everywhere_and_survives_keep_latest(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    ids = await _chain(saver, "t", 30, _CHANNELS)
    before = await _histories(saver, "t", ids, list(_CHANNELS))

    await saver.aprune(["t"])

    after = await _histories(saver, "t", [ids[-1]], list(_CHANNELS))
    assert after[ids[-1]] == before[ids[-1]]
    # the unseeded channel's whole chain
    assert len(after[ids[-1]]["never"]["writes"]) == 29


async def test_history_survives_thinning_at_every_kept_checkpoint(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    ids = await _chain(saver, "t", 30, {"messages": 7, "river": 11})
    before = await _histories(saver, "t", ids, ["messages", "river"])

    await saver.aprune(["t"], keep_last=5)

    kept = ids[-5:]
    assert await _histories(saver, "t", kept, ["messages", "river"]) == {
        cid: before[cid] for cid in kept
    }
    assert len(await _left(saver, "t")) < len(ids)


async def test_a_chain_with_no_seed_keeps_every_write_after_prune(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    ids = await _chain(saver, "t", 24, {"messages": 0})
    before = await _histories(saver, "t", [ids[-1]], ["messages"])

    await saver.aprune(["t"])

    after = await _histories(saver, "t", [ids[-1]], ["messages"])
    assert after == before
    assert "seed" not in after[ids[-1]]["messages"]
    assert [w[2] for w in after[ids[-1]]["messages"]["writes"]] == list(range(23))


async def test_keep_latest_keeps_exactly_the_walk_to_the_nearest_seed(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """Snapshots every 10 steps over 47: the head (step 46) replays from step 40, so
    keep_latest keeps steps 40-46 and nothing else."""
    ids = await _chain(saver, "t", 47, {"messages": 10})
    before = await _histories(saver, "t", [ids[-1]], ["messages"])

    await saver.aprune(["t"])

    assert await _left(saver, "t") == set(ids[40:])
    assert await _histories(saver, "t", [ids[-1]], ["messages"]) == before


async def test_thinning_keeps_exactly_each_kept_checkpoints_walk(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """keep_last=4 over 47 steps snapshotting every 10: steps 43-46, back to 40."""
    ids = await _chain(saver, "t", 47, {"messages": 10})

    await saver.aprune(["t"], keep_last=4)

    assert await _left(saver, "t") == set(ids[40:])


async def test_a_forked_chain_is_fork_exact_before_and_after_prune(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """Two branches off one snapshot: neither tip sees the other's writes, and keep_latest
    keeps the newer tip's branch and the shared root only."""
    root = await _chain(saver, "t", 1, {"messages": 1})
    branches = [
        await _chain(
            saver, "t", 2, {"messages": 0}, parent=root[0], start=1, marker=1000 * b
        )
        for b in (1, 2)
    ]
    tips = [ids[-1] for ids in branches]
    before = await _histories(saver, "t", tips, ["messages"])
    for b, tip in zip((1, 2), tips, strict=True):
        # the shared root's own write, then this branch's first step's
        assert [w[2] for w in before[tip]["messages"]["writes"]] == [0, 1000 * b + 1]

    await saver.aprune(["t"])

    assert await _left(saver, "t") == {root[0], *branches[1]}
    assert await _histories(saver, "t", [tips[1]], ["messages"]) == {
        tips[1]: before[tips[1]]
    }


# upstream's history page, patched down from 1,024 (our saver does not page)
_PAGE = 64


# A turn writes three checkpoints (input, start, model): 90 turns is ~270 checkpoints.
_TURNS = 90


# Turn 2 ends before the channel's first snapshot (every 100 updates, two per turn), so its
# walk goes to the root unseeded; turn 60 replays from the turn-50 snapshot. Both end more
# than one page behind the head. The control ends a few checkpoints behind the head.
_DEEP_UNSEEDED, _DEEP_SEEDED, _CONTROL = 2, 60, _TURNS - 5


async def _newer_rows(uri: str, thread: str, checkpoint_id: str) -> int:
    ((newer,),) = await fetch(
        uri,
        """SELECT count(*) FROM checkpoints
        WHERE thread_id = %s AND checkpoint_ns = '' AND checkpoint_id > %s""",
        (thread, checkpoint_id),
    )
    return int(newer)


def _messages(values: dict[str, Any]) -> list[tuple[str | None, Any]]:
    return [(m.id, m.content) for m in values["messages"]]


async def test_time_travel_more_than_a_page_behind_the_head(
    upstream_or_ours: BaseCheckpointSaver[Any],
    fresh_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # upstream's aio reads the module global at call time; raising (the default) fails
    # loudly if upstream renames it, instead of silently testing a 1,024-row page
    monkeypatch.setattr("langgraph.checkpoint.postgres.aio._DELTA_PAGE_SIZE", _PAGE)
    app = _chat_graph(_DeltaChat).compile(checkpointer=upstream_or_ours)
    thread = "t"
    # the turn's last checkpoint -> the messages ainvoke returned there, held in memory
    expected: dict[str, list[tuple[str | None, Any]]] = {}
    ends: dict[int, str] = {}
    for turn in range(_TURNS):
        out = await app.ainvoke(
            {"messages": [{"role": "user", "content": f"turn-{turn}"}]}, config(thread)
        )
        if turn in (_DEEP_UNSEEDED, _DEEP_SEEDED, _CONTROL):
            head = await upstream_or_ours.aget_tuple(config(thread))
            assert head is not None
            ends[turn] = head.checkpoint["id"]
            expected[ends[turn]] = _messages(out)

    async def time_travel(turn: int) -> tuple[bool, bool, bool]:
        """(beyond the head's first page, replays from a seed, read == ainvoke's value)."""
        cid = ends[turn]
        assert len(expected[cid]) == 2 * (turn + 1)  # non-empty, distinct per turn
        history = await upstream_or_ours.aget_delta_channel_history(
            config=config(thread, cid), channels=["messages"]
        )
        state = await app.aget_state(config(thread, cid))
        return (
            await _newer_rows(fresh_db, thread, cid) > _PAGE,
            "seed" in history["messages"],
            _messages(state.values) == expected[cid],
        )

    assert await time_travel(_DEEP_UNSEEDED) == (True, False, True)
    assert await time_travel(_DEEP_SEEDED) == (True, True, True)
    assert await time_travel(_CONTROL) == (False, True, True)


async def test_history_reaches_a_seed_hundreds_of_checkpoints_back(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Also after a prune, whose walk checks for a loop past 256 hops; a long chain is none,
    so it goes on."""
    await long_chain(db, "t", 300)
    await execute(
        db,
        """UPDATE checkpoints
           SET metadata = '{"counters_since_delta_snapshot": {"log": [1, 1]}}'""",
    )

    for prune in (False, True):
        if prune:
            await ours.aprune(["t"])
        history = await ours.aget_delta_channel_history(
            config=config("t"), channels=["log"]
        )
        assert history == {"log": {"writes": [], "seed": "seed"}}, prune


@pytest.mark.parametrize(
    "columns",
    [
        ["checkpoint_id"],
        ["parent_checkpoint_id"],
        ["checkpoint_id", "parent_checkpoint_id"],
    ],
    ids="+".join,
)
async def test_history_reads_id_columns_with_a_collation_of_their_own(
    ours: AsyncOpenPostgresCheckpointer, db: str, columns: list[str]
) -> None:
    """Postgres refuses a recursive statement whose columns change their collation from one
    step to the next, so each column of the walk that holds an id must begin as one."""
    await _chain(ours, "t", 30, {"messages": 0})
    before = await ours.aget_delta_channel_history(
        config=config("t"), channels=["messages"]
    )
    for column in columns:
        await execute(
            db,
            sql.SQL('ALTER TABLE checkpoints ALTER {} TYPE text COLLATE "C"').format(
                sql.Identifier(column)
            ),
        )

    after = await ours.aget_delta_channel_history(
        config=config("t"), channels=["messages"]
    )

    assert len(after["messages"]["writes"]) == 29
    assert after == before


async def test_history_passes_over_an_older_checkpoint_that_is_no_ancestor(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A page holds it too. This one has the id that a missing parent could be mistaken for,
    and no JSON object to read a value from."""
    await _chain(ours, "t", 5, {"messages": 0})
    before = await ours.aget_delta_channel_history(
        config=config("t"), channels=["messages"]
    )
    await execute(
        db,
        """INSERT INTO checkpoints (thread_id, checkpoint_id, checkpoint)
           VALUES ('t', '', '[]');
           INSERT INTO checkpoint_writes (thread_id, checkpoint_id, task_id, idx, channel, blob)
           VALUES ('t', '', 'task', 0, 'messages', '')""",
    )

    after = await ours.aget_delta_channel_history(
        config=config("t"), channels=["messages"]
    )

    assert len(after["messages"]["writes"]) == 4
    assert after == before


class _RandomThread:
    """A root thread as raw rows. A parent is mostly the checkpoint before, else any older
    one (a branch), any at all (a loop, as reused ids leave), one that is not stored, or
    none. A channel's value is mostly not stored, else a blob, an ``empty`` blob or inline.
    How often either is odd differs by thread. Each checkpoint has one pending write per
    channel, whose task is the checkpoint."""

    def __init__(self, rng: random.Random, name: str, channels: list[str]) -> None:
        self.name = name
        self.parents: dict[str, str | None] = {}
        self.versions: dict[str, dict[str, str]] = {}
        self.inline: dict[str, dict[str, Any]] = {}
        self.blobs: dict[tuple[str, str], str] = {}
        self.channels = channels
        ids = ["", *(f"{i:04}" for i in range(rng.choice([4, 4, 4, 17, 60, 200])))]
        odd_parents, values = rng.choice([0.05, 0.5]), rng.choice([0.02, 0.2])
        current = dict.fromkeys(channels, 0)
        for i, cid in enumerate(ids):
            parent = ids[i - 1] if i else None
            if i and rng.random() < odd_parents:
                older, any_id = ids[rng.randrange(i)], rng.choice(ids)
                parent = rng.choice([older] * 6 + [any_id] * 3 + ["0000x", None])
            self.parents[cid] = parent
            self.versions[cid], self.inline[cid] = {}, {}
            for ch in channels:
                current[ch] += rng.random() < 0.4
                version = f"{current[ch]:04}"
                if rng.random() < 0.97:
                    self.versions[cid][ch] = version
                if rng.random() < values:
                    self.inline[cid][ch] = rng.choice([i, None])
                if rng.random() < values:
                    self.blobs[ch, version] = rng.choice(
                        ["empty", "msgpack", "msgpack"]
                    )

    async def insert(self, conn: AsyncConnection[Any]) -> None:
        async with conn.cursor() as cur:
            await cur.executemany(
                """INSERT INTO checkpoints
                   (thread_id, checkpoint_id, parent_checkpoint_id, checkpoint)
                   VALUES (%s, %s, %s, %s)""",
                [
                    (
                        self.name,
                        cid,
                        parent,
                        Jsonb(
                            {
                                "channel_versions": self.versions[cid],
                                "channel_values": self.inline[cid],
                            }
                        ),
                    )
                    for cid, parent in self.parents.items()
                ],
            )
            await cur.executemany(
                """INSERT INTO checkpoint_blobs (thread_id, channel, version, type, blob)
                   VALUES (%s, %s, %s, %s, '')""",
                [(self.name, *key, kind) for key, kind in self.blobs.items()],
            )
            await cur.executemany(
                """INSERT INTO checkpoint_writes
                   (thread_id, checkpoint_id, task_id, idx, channel, blob)
                   VALUES (%s, %s, %s, %s, %s, '')""",
                [
                    (self.name, cid, cid, i, ch)
                    for cid in self.parents
                    for i, ch in enumerate(self.channels)
                ],
            )

    def history(self, target: str) -> set[tuple[Any, ...]]:
        """The history's rows, as (kind, depth, channel, checkpoint), walked one by one. The
        target's own writes are pending ones, also where a loop comes back to it."""
        rows: set[tuple[Any, ...]] = set()
        remaining, seen, cid = set(self.channels), {target}, self.parents[target]
        while remaining and cid in self.parents and cid not in seen:
            depth = len(seen)
            seen.add(cid)
            for ch in tuple(remaining):
                rows.add(("w", depth, ch, cid))
                version = self.versions[cid].get(ch)
                stored = version and self.blobs.get((ch, version), "empty") != "empty"
                if stored or self.inline[cid].get(ch) is not None:
                    remaining.remove(ch)
                    if version:
                        rows.add(("s", depth, ch, cid))
            cid = self.parents[cid]
        return rows


# `walk_sql` from one checkpoint, for the channels asked for: each one's first visit, with
# the channels that no checkpoint before it seeded
_ONE_BY_ONE = (
    _sql.walk_sql("""
    SELECT checkpoint_ns, 0, checkpoint_id, parent_checkpoint_id, %(channels)s::text[],
           checkpoint_id
    FROM checkpoints
    WHERE thread_id = %(thread_id)s AND checkpoint_id = %(checkpoint_id)s""")  # noqa: S608 -- the saver's own fragment
    + """SELECT DISTINCT ON (checkpoint_id) depth, checkpoint_id, active, remaining
         FROM (SELECT *, lag(remaining, 1, '{}') OVER (ORDER BY depth) AS active FROM walk) w
         ORDER BY checkpoint_id, depth"""
)


async def test_a_loop_does_not_give_the_target_its_own_value(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The way back to the target, 5 -> 9 -> 7 -> 5, is read as one stretch."""
    for cid, parent, values in (
        ("5", "9", '{"a": 1}'),
        ("9", "7", "{}"),
        ("7", "5", "{}"),
    ):
        await execute(
            db,
            """INSERT INTO checkpoints (thread_id, checkpoint_id, parent_checkpoint_id, checkpoint)
               VALUES ('t', %s, %s, jsonb_build_object(
                   'channel_versions', '{"a": "1"}'::jsonb, 'channel_values', %s::jsonb))""",
            [cid, parent, values],
        )

    history = await ours.aget_delta_channel_history(
        config=config("t", "5"), channels=["a"]
    )

    assert history == {"a": {"writes": []}}


async def test_history_of_random_threads_is_a_walk_from_parent_to_parent(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The history statement reads a stretch of checkpoints at a time. Wherever a stretch
    ends (a branch, a loop, a missing parent, a full page), the walk goes on as one from
    parent to parent does, and no checkpoint's rows come twice. ``walk_sql``, by which a
    prune keeps what a history reads, takes the same way."""
    channels = ["a", "b"]
    rng = random.Random(7)
    async with (
        asyncio.timeout(120),  # a hang guard, not a latency claim
        await AsyncConnection.connect(db, autocommit=True) as conn,
    ):
        for n in range(100):
            thread = _RandomThread(rng, f"t{n}", channels)
            await thread.insert(conn)
            ids = list(thread.parents)
            for target in {ids[-1], *rng.sample(ids, min(len(ids), 12))}:
                expected = thread.history(target)
                args = {
                    "thread_id": thread.name,
                    "checkpoint_ns": "",
                    "checkpoint_id": target,
                    "channels": channels,
                }
                cur = await conn.execute(_sql.DELTA_HISTORY_BY_ID_SQL, args)
                rows = await cur.fetchall()
                # a write's task is its checkpoint; a seed's row does not name one
                history = [(r[0], r[1], r[2], r[5]) for r in rows]
                assert len(history) == len(set(history)), (thread.name, target)
                assert set(history) == {
                    (kind, depth, ch, cid if kind == "w" else None)
                    for kind, depth, ch, cid in expected
                }, (thread.name, target)

                cur = await conn.execute(_ONE_BY_ONE, args)
                walked = {
                    (kind, depth, ch, cid)
                    for depth, cid, active, remaining in await cur.fetchall()
                    for ch in active
                    for kind in ("w", "s")
                    if kind == "w"
                    or (ch not in remaining and ch in thread.versions[cid])
                }
                assert walked == expected, (thread.name, target)
