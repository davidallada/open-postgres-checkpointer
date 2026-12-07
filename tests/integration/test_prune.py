# pyright: reportPrivateUsage=false
"""``aprune`` (docs/architecture.md §7): keep_latest and thinning keep exactly what the kept
checkpoints read, on plain and ``DeltaChannel`` threads, patched or not.

The severing, fork and fuzz scenarios, on blobs and patches. Hand-built checkpoint ids are
random uuid4s, so keep_latest keeps the largest id per namespace, as upstream's does. Prune
never refuses a ``DeltaChannel`` thread (ADR-0013). Tests on the ``saver`` or ``full_copies``
fixture run with patches on and in full-copies mode; the races pin the mode they are about.
"""

from __future__ import annotations

import asyncio
import random
import uuid
from typing import TYPE_CHECKING, Any

import pytest
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.postgres.base import PRUNE_DELTA_THREADS_SQL
from langgraph.checkpoint.serde.types import TASKS
from psycopg import AsyncConnection, OperationalError, sql
from psycopg.errors import ForeignKeyViolation, RaiseException, SerializationFailure

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    _sql,
)

from ._lifecycle import (
    TABLES,
    barrier,
    big_graph,
    config,
    counts,
    install_barrier,
    messages,
    paused_before,
    read_back,
    run_turns,
)
from .conftest import _subgraph_graph

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration

#: (checkpoint_ns, channel, version): one stored value of a thread.
Blob = tuple[str, str, str]


class _Thread:
    """A hand-built thread whose checkpoints hold one growing message list, ``m``, each at
    its own version, and the bookkeeping the oracle needs: each checkpoint's versions."""

    def __init__(self, saver: AsyncOpenPostgresCheckpointer, thread: str) -> None:
        self.saver = saver
        self.thread = thread
        self.versions: dict[tuple[str, str], dict[str, str]] = {}
        self._n = 0

    async def put(
        self,
        n_messages: int,
        *,
        parent: str | None = None,
        ns: str = "",
        checkpoint_id: str | None = None,
    ) -> str:
        cp = empty_checkpoint()
        cp["id"] = checkpoint_id or str(uuid.uuid4())
        self._n += 1
        version = f"{self._n:04}"
        cp["channel_values"] = {"m": messages(n_messages)}
        cp["channel_versions"] = {"m": version}
        await self.saver.aput(
            config(self.thread, parent, checkpoint_ns=ns),
            cp,
            {"source": "loop", "step": self._n, "parents": {}},
            {"m": version},
        )
        self.versions[ns, cp["id"]] = {"m": version}
        return cp["id"]


async def _blobs(uri: str, thread: str) -> tuple[set[Blob], dict[Blob, str]]:
    """The thread's stored values, and each patch's base version."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            """SELECT b.checkpoint_ns, b.channel, b.version, p.base_version
               FROM checkpoint_blobs b LEFT JOIN opc_blob_patch p
               USING (thread_id, checkpoint_ns, channel, version)
               WHERE b.thread_id = %s""",
            (thread,),
        )
        rows = await cur.fetchall()
    return (
        {(ns, ch, v) for ns, ch, v, _ in rows},
        {(ns, ch, v): base for ns, ch, v, base in rows if base is not None},
    )


async def _namespaces(uri: str, thread: str) -> set[str]:
    """The namespaces holding a row of ``thread`` in any of :data:`TABLES`."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            sql.SQL(" UNION ").join(
                sql.SQL("SELECT checkpoint_ns FROM {} WHERE thread_id = %(t)s").format(
                    sql.Identifier(table)
                )
                for table in TABLES
            ),
            {"t": thread},
        )
        return {r[0] for r in await cur.fetchall()}


def _reads(
    kept: set[tuple[str, str]],
    versions: dict[tuple[str, str], dict[str, str]],
    stored: set[Blob],
    bases: dict[Blob, str],
) -> set[Blob]:
    """The oracle: every stored value a kept checkpoint names, and each one's base."""
    named = {
        (ns, ch, v)
        for ns, cid in kept
        for ch, v in versions[ns, cid].items()
        if (ns, ch, v) in stored
    }
    return named | {
        (ns, ch, bases[ns, ch, v]) for ns, ch, v in named if (ns, ch, v) in bases
    }


def _latest(versions: dict[tuple[str, str], Any]) -> set[tuple[str, str]]:
    """keep_latest's choice, by its definition: the largest id per namespace."""
    best: dict[str, str] = {}
    for ns, cid in versions:
        best[ns] = max(best.get(ns, cid), cid)
    return set(best.items())


async def _values(saver: AsyncOpenPostgresCheckpointer, thread: str) -> dict[Any, Any]:
    return {
        k: v[0]["channel_values"] for k, v in (await read_back(saver, thread)).items()
    }


# ── keep_latest ─────────────────────────────────────────────────────────────────────


async def test_keep_latest_on_a_200_turn_thread_keeps_exactly_what_the_latest_reads(
    saver: AsyncOpenPostgresCheckpointer, db: str, full_copies: bool
) -> None:
    t = _Thread(saver, "t")
    parent = None
    for turn in range(200):
        parent = await t.put(20 + turn, parent=parent)
    kept = _latest(t.versions)
    before = await read_back(saver, "t")
    stored, bases = await _blobs(db, "t")

    await saver.aprune(["t"])

    after = await read_back(saver, "t")
    assert after.keys() == kept
    assert {k: v[0]["channel_values"] for k, v in after.items()} == {
        k: before[k][0]["channel_values"] for k in kept
    }
    assert (await _blobs(db, "t"))[0] == _reads(kept, t.versions, stored, bases)
    assert (len(bases) > 100) is not full_copies  # the thread really is patched


async def test_a_kept_fork_keeps_its_base_and_the_pruned_branch_is_reclaimed(
    saver: AsyncOpenPostgresCheckpointer, db: str, full_copies: bool
) -> None:
    t = _Thread(saver, "t")
    root = await t.put(20, checkpoint_id="1")
    await t.put(21, parent=root, checkpoint_id="2")  # the pruned branch
    tip = await t.put(22, parent=root, checkpoint_id="3")  # the kept fork
    stored, bases = await _blobs(db, "t")

    await saver.aprune(["t"])

    left, _ = await _blobs(db, "t")
    assert left == _reads({("", tip)}, t.versions, stored, bases)
    # with patches the fork's value rests on the root's full copy, which outlives the root
    assert (("", "m", t.versions["", root]["m"]) in left) is not full_copies
    assert ("", "m", t.versions["", "2"]["m"]) not in left
    assert await _values(saver, "t") == {
        ("", tip): {"m": messages(22)},
    }


@pytest.mark.parametrize("seed", range(20))
async def test_keep_latest_on_random_forked_threads_keeps_exactly_what_survivors_read(
    saver: AsyncOpenPostgresCheckpointer, db: str, seed: int
) -> None:
    rng = random.Random(seed)
    t = _Thread(saver, "t")
    sizes: dict[tuple[str, str], int] = {}
    for _ in range(40):
        ns = rng.choice(["", "inner"])
        parents = [cid for (n, cid) in sizes if n == ns]
        parent = rng.choice(parents) if parents and rng.random() < 0.9 else None
        size = (sizes[ns, parent] if parent else 20) + rng.randint(1, 3)
        cid = await t.put(size, parent=parent, ns=ns)
        sizes[ns, cid] = size
    kept = _latest(t.versions)
    before = await _values(saver, "t")
    stored, bases = await _blobs(db, "t")

    await saver.aprune(["t"])

    assert await _values(saver, "t") == {k: before[k] for k in kept}
    assert (await _blobs(db, "t"))[0] == _reads(kept, t.versions, stored, bases)


async def test_keep_latest_prunes_a_delta_channel_thread_and_its_head_reads_back(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "t", 8)
    before = await read_back(saver, "t")
    head = max(before)
    state = await app.aget_state(config("t"))

    await saver.aprune(["t"])

    after = await read_back(saver, "t")
    assert after[head] == before[head]
    assert (await app.aget_state(config("t"))).values == state.values
    assert len(after) < len(before) // 2  # it pruned; it did not keep the thread


async def test_keep_latest_on_a_looping_delta_chain_ends_and_keeps_the_loop(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    # c1 names c2 as its parent before c2 exists (reused ids): c3 -> c2 -> c1 -> c2. No
    # value ever seeds `a`, so only the loop guard ends the walk from the kept head c3.
    parent = "02"
    for checkpoint_id in ("01", "02", "03"):
        cp = empty_checkpoint()
        cp["id"] = checkpoint_id
        cp["channel_versions"] = {"a": checkpoint_id}
        meta: Any = {"step": 1, "counters_since_delta_snapshot": {"a": [1, 1]}}
        await saver.aput(config("t", parent), cp, meta, {"a": checkpoint_id})
        parent = checkpoint_id

    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        await saver.aprune(["t"])

    assert {t.checkpoint["id"] async for t in saver.alist(config("t"))} == {
        "01",
        "02",
        "03",
    }


async def test_keep_latest_keeps_what_upstreams_prune_keeps(
    upstream_written_db: UpstreamWrittenDb, full_copies: bool
) -> None:
    """On every thread upstream prunes (it refuses `DeltaChannel` ones), as upstream:
    the same checkpoints, reading back the same; subgraph calls go with their root."""
    uri = upstream_written_db.uri
    threads = sorted({t for t, _, _ in upstream_written_db.checkpoints})
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        uri, full_copies_only=full_copies
    ) as ours:
        await ours.setup()
        async with await AsyncConnection.connect(uri, autocommit=True) as conn:
            cur = await conn.execute(PRUNE_DELTA_THREADS_SQL, (threads, threads))
            delta = {r[0] for r in await cur.fetchall()}
        plain = [t for t in threads if t not in delta]
        for thread in plain:
            await ours.acopy_thread(thread, f"{thread}-ours")
        async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
            await upstream.aprune(plain)
        await ours.aprune([f"{t}-ours" for t in plain])

        for thread in plain:
            assert await read_back(ours, f"{thread}-ours") == await read_back(
                ours, thread
            ), thread
    assert len(plain) >= 8
    assert "seed-subgraph" in plain


_HEAD = "1f1dcb4c-5c8d-6066-8001-dfb133006967"


async def _pre_v4_head(uri: str) -> None:
    """Cut the corpus thread whose second checkpoint holds `__pregel_tasks` writes back to
    its third checkpoint and mark that format v3: the head reads its sends from its parent."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(
            """DELETE FROM checkpoints WHERE thread_id = 'pregel-tasks-01'
               AND checkpoint_ns = '' AND checkpoint_id = %s""",
            ("1f1dcb4c-5d16-6002-8002-116d3f60bdc0",),
        )
        await conn.execute(
            """UPDATE checkpoints SET checkpoint = jsonb_set(checkpoint, '{v}', '3')
               WHERE thread_id = 'pregel-tasks-01' AND checkpoint_id = %s""",
            (_HEAD,),
        )


async def test_a_pre_v4_heads_pending_sends_survive_keep_latest(
    upstream_written_db: UpstreamWrittenDb, full_copies: bool
) -> None:
    uri = upstream_written_db.uri
    await _pre_v4_head(uri)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        uri, full_copies_only=full_copies
    ) as ours:
        await ours.setup()
        before = await ours.aget_tuple(config("pregel-tasks-01"))
        assert before is not None
        assert before.checkpoint["channel_values"][TASKS]  # the head has sends

        await ours.aprune(["pregel-tasks-01"])

        assert await ours.aget_tuple(config("pregel-tasks-01")) == before
        assert len([t async for t in ours.alist(config("pregel-tasks-01"))]) == 2


async def test_keep_latest_prunes_when_a_pre_v4_heads_sends_parent_has_no_checkpoint_row(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    """Only the root and the head are left; the sends parent keeps its writes but loses its
    row. Naming it must not make the kept set look complete and skip deleting the root."""
    uri = upstream_written_db.uri
    await _pre_v4_head(uri)
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(
            """DELETE FROM checkpoints WHERE thread_id = 'pregel-tasks-01'
               AND NOT (checkpoint_ns = '' AND checkpoint_id IN (%s, %s))""",
            ("1f1dcb4c-5c8a-691f-bfff-b7c97556de7a", _HEAD),
        )
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as ours:
        await ours.setup()

        await ours.aprune(["pregel-tasks-01"])

        kept = [t async for t in ours.alist(config("pregel-tasks-01"))]
        assert [t.config.get("configurable", {})["checkpoint_id"] for t in kept] == [
            _HEAD
        ]


async def test_prune_delete_removes_every_row_of_the_threads(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "t", 3)
    await run_turns(app, "other", 1)
    other = await counts(db, "other")

    await saver.aprune(["t"], strategy="delete")

    assert set((await counts(db, "t")).values()) == {0}
    assert await counts(db, "other") == other


async def test_prune_rejects_keep_last_below_one_or_with_delete(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    with pytest.raises(ValueError, match="keep_last"):
        await saver.aprune(["t"], keep_last=0)
    with pytest.raises(ValueError, match="keep_last"):
        await saver.aprune(["t"], strategy="delete", keep_last=2)


async def test_prune_and_delete_for_runs_refuse_a_str_or_an_unknown_strategy(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A str is refused, not taken one character per thread or run: here ``"t"`` would
    prune thread ``t``; an unknown strategy is refused, not run as keep_latest."""
    app = big_graph(delta=False).compile(checkpointer=saver)
    await run_turns(app, "t", 2, run_id="r")
    before = await counts(db, "t")

    with pytest.raises(TypeError, match="not a str"):
        await saver.aprune("t")
    with pytest.raises(TypeError, match="not a str"):
        await saver.adelete_for_runs("r-0")
    with pytest.raises(ValueError, match="Unknown prune strategy"):
        await saver.aprune(["t"], strategy="keep_last")

    assert await counts(db, "t") == before


# ── thinning ────────────────────────────────────────────────────────────────────────


async def test_thinning_keeps_the_last_n_and_each_runs_last_checkpoint(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    app = big_graph(delta=False).compile(checkpointer=saver)
    await run_turns(app, "t", 4, run_id="run")
    before = await read_back(saver, "t")
    newest = sorted(before, reverse=True)
    last_of_run = {before[k][1]["run_id"]: k for k in reversed(newest)}
    expected = set(newest[:3]) | set(last_of_run.values())

    await saver.aprune(["t"], keep_last=3)

    assert await read_back(saver, "t") == {k: before[k] for k in expected}
    assert len(last_of_run) == 4


async def test_thinning_a_delta_thread_keeps_each_kept_checkpoints_history(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    """Without run ids, so the kept set is the last 3 and the ancestors their histories
    walk to (each run's last checkpoint would pin nearly every chain here)."""
    app = big_graph().compile(checkpointer=saver)
    await run_turns(app, "t", 20)
    before = await read_back(saver, "t")
    expected = set(sorted(before, reverse=True)[:3])

    await saver.aprune(["t"], keep_last=3)

    after = await read_back(saver, "t")
    assert {k: after[k] for k in expected} == {k: before[k] for k in expected}
    assert len(after) < len(before) // 2


async def test_thinning_without_run_ids_keeps_only_the_last_n(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    t = _Thread(saver, "t")
    parent = None
    for turn in range(10):
        parent = await t.put(20 + turn, parent=parent, checkpoint_id=f"{turn:02}")
    stored, bases = await _blobs(db, "t")
    kept = {("", f"{turn:02}") for turn in (7, 8, 9)}

    await saver.aprune(["t"], keep_last=3)

    assert set(await read_back(saver, "t")) == kept
    assert (await _blobs(db, "t"))[0] == _reads(kept, t.versions, stored, bases)


async def test_thinning_keeps_a_subgraph_call_only_with_the_root_checkpoint_it_started_from(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Each turn's call namespace is thinned as any namespace, but goes whole, every row
    of it, when thinning drops the root checkpoint the call started from (its
    ``parents[""]``): here every run's but the last, whose newest is the one after the call."""
    app = _subgraph_graph().compile(checkpointer=saver)
    await run_turns(app, "t", 3, run_id="r")
    before = await read_back(saver, "t")
    roots = sorted((k for k in before if k[0] == ""), reverse=True)
    last_of_run = {before[k][1]["run_id"]: k for k in reversed(roots)}
    kept = set(roots[:2]) | set(last_of_run.values())
    calls = {ns for ns, _ in before if ns}
    for ns in calls:
        newest = sorted((k for k in before if k[0] == ns), reverse=True)
        if ("", before[newest[0]][1]["parents"][""]) in kept:
            kept |= set(newest[:2])
    assert (len(calls), len({ns for ns, _ in kept})) == (3, 2)  # one call stays

    await saver.aprune(["t"], keep_last=2)

    assert await read_back(saver, "t") == {k: before[k] for k in kept}
    assert await _namespaces(db, "t") == {ns for ns, _ in kept}


# ── races ───────────────────────────────────────────────────────────────────────────


async def _fork_setup(saver: AsyncOpenPostgresCheckpointer) -> None:
    """``c1`` holds a value; ``c2``, the head, an unrelated one that does not compress
    (so it is no patch on ``c1``'s): keep_latest drops ``c1`` and its full copy, which a
    fork of ``c1`` patches against."""
    t = _Thread(saver, "t")
    await t.put(20, checkpoint_id="c1")
    cp = empty_checkpoint()
    cp["id"] = "c2"
    noise = random.Random(0).randbytes(9000).hex()
    cp["channel_values"] = {"m": [HumanMessage(content=noise, id="z")]}
    cp["channel_versions"] = {"m": "0900"}
    await saver.aput(
        config("t", "c1"), cp, {"source": "loop", "step": 2}, {"m": "0900"}
    )


async def _fork(saver: AsyncOpenPostgresCheckpointer) -> Any:
    """``c3``, a child of ``c1`` that grows its value: with patches, a patch on ``c1``'s
    full copy, fetched from ``c1`` by a writer that holds no base."""
    cp = empty_checkpoint()
    cp["id"] = "c3"
    cp["channel_values"] = {"m": messages(21)}
    cp["channel_versions"] = {"m": "0950"}
    return await saver.aput(
        config("t", "c1"), cp, {"source": "fork", "step": 3}, {"m": "0950"}
    )


@pytest.fixture
async def savers(
    db: str, full_copies: bool
) -> AsyncIterator[tuple[AsyncOpenPostgresCheckpointer, AsyncOpenPostgresCheckpointer]]:
    """A writer that set the thread up, and one that holds no base: the fork's writer."""
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=full_copies
        ) as w,
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=full_copies
        ) as f,
    ):
        await _fork_setup(w)
        yield w, f


async def _fork_reads_back(saver: AsyncOpenPostgresCheckpointer) -> None:
    fork = await saver.aget_tuple(config("t", "c3"))
    assert fork is not None
    assert fork.checkpoint["channel_values"]["m"] == messages(21)


@pytest.mark.parametrize("full_copies", [False], ids=["patches"])
async def test_a_fork_patching_inside_a_prunes_snapshot_on_a_base_it_drops_fails_the_prune(
    db: str, savers: tuple[AsyncOpenPostgresCheckpointer, AsyncOpenPostgresCheckpointer]
) -> None:
    """The prune has its snapshot when the fork commits a patch on ``c1``'s full copy,
    which the prune then deletes: the deferred key refuses the prune at its commit with a
    foreign-key violation, not a serialization failure (the key's check reads the latest
    snapshot, not the transaction's), the fork stands, and a retried prune keeps the
    fork's base."""
    _, fork_writer = savers
    async with paused_before(db, _sql.RETAIN_DELETE_SQL) as (pruner, arrived, go):
        prune = asyncio.create_task(pruner.aprune(["t"]))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        await _fork(fork_writer)
        go.set()
        with pytest.raises(ForeignKeyViolation):
            await prune
        await pruner.aprune(["t"])
    await _fork_reads_back(fork_writer)


@pytest.mark.parametrize("full_copies", [True], ids=["full-copies"])
async def test_without_patches_a_fork_inside_a_prunes_snapshot_does_not_fail_the_prune(
    db: str, savers: tuple[AsyncOpenPostgresCheckpointer, AsyncOpenPostgresCheckpointer]
) -> None:
    _, fork_writer = savers
    async with paused_before(db, _sql.RETAIN_DELETE_SQL) as (pruner, arrived, go):
        prune = asyncio.create_task(pruner.aprune(["t"]))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        await _fork(fork_writer)
        go.set()
        await prune
    await _fork_reads_back(fork_writer)


@pytest.mark.parametrize("full_copies", [False], ids=["patches"])
async def test_a_fork_patching_on_a_base_a_prune_deleted_uncommitted_stores_a_full_copy(
    db: str, savers: tuple[AsyncOpenPostgresCheckpointer, AsyncOpenPostgresCheckpointer]
) -> None:
    """The other order: the prune has deleted ``c1``'s full copy, not yet committed, when
    the fork's patch on it reaches its commit. The fork waits on the row, gets the
    foreign-key violation once the prune commits, and stores a full copy instead."""
    writer, fork_writer = savers
    await install_barrier(db, "checkpoint_blobs", "t", "DELETE")
    async with barrier(db) as held:
        prune = asyncio.create_task(writer.aprune(["t"]))
        await held.reached()
        fork = asyncio.create_task(_fork(fork_writer))
        await held.reached(waiting=2)  # the fork waits on the deleted base row
        await held.release()
        await prune
        await fork
    await _fork_reads_back(fork_writer)
    stored, bases = await _blobs(db, "t")
    assert ("", "m", "0950") in stored
    assert ("", "m", "0950") not in bases  # a full copy, not a patch on another base


async def test_prune_skips_delta_chain_walk_on_plain_threads(
    db: str,
) -> None:
    """Plain-channel threads have no ``counters_since_delta_snapshot``, so ``_retain``
    skips ``RETAIN_CHAINS_SQL`` completely."""
    from .conftest import counted_saver

    async with counted_saver(db) as (saver, statements):
        thread = _Thread(saver, "plain")
        for i in range(3):
            await thread.put(i + 1)
        statements.rowcounts.clear()
        await saver.aprune(["plain"])

    # SET TRANSACTION + RETAIN_CHECKPOINTS_SQL + RETAIN_DELETE_SQL = 3 statements (no RETAIN_CHAINS_SQL)
    assert len(statements.rowcounts) == 3


async def test_prune_with_empty_thread_ids_sends_no_statements(db: str) -> None:
    from .conftest import counted_saver

    async with counted_saver(db) as (saver, statements):
        await saver.aprune([])
        await saver.aprune([], strategy="delete")

    assert statements.rowcounts == []


# ── keep_last at its bounds ─────────────────────────────────────────────────────────


async def test_keep_last_one_differs_from_keep_latest_and_large_n_deletes_nothing(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """keep_last=1 keeps each run's newest besides the latest; N at or past the thread's
    length keeps every checkpoint. Each strategy prunes its own copy of one thread."""
    app = big_graph(delta=False).compile(checkpointer=saver)
    await run_turns(app, "t", 3, run_id="run")
    before = await read_back(saver, "t")
    newest = sorted(before, reverse=True)
    last_of_run = {before[k][1]["run_id"]: k for k in reversed(newest)}
    for twin in ("latest", "last-1", "exact", "beyond"):
        await saver.acopy_thread("t", twin)
    rows = await counts(db, "t")

    await saver.aprune(["latest"])
    await saver.aprune(["last-1"], keep_last=1)
    await saver.aprune(["exact"], keep_last=len(before))
    await saver.aprune(["beyond"], keep_last=len(before) + 1)

    assert len(last_of_run) == 3
    assert set(await read_back(saver, "latest")) == {newest[0]}
    assert await read_back(saver, "last-1") == {
        k: before[k] for k in last_of_run.values()
    }
    assert await counts(db, "exact") == rows
    assert await counts(db, "beyond") == rows
    assert await read_back(saver, "exact") == before


async def test_pruning_an_absent_thread_a_single_checkpoint_or_a_repeated_id_changes_nothing(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    t = _Thread(saver, "single")
    await t.put(20)
    before = await read_back(saver, "single")
    rows = await counts(db, "single")

    await saver.aprune(["absent", "single", "single"])
    await saver.aprune(["single", "absent"], keep_last=1)

    assert await read_back(saver, "single") == before
    assert await counts(db, "single") == rows
    assert set((await counts(db, "absent")).values()) == {0}


@pytest.mark.parametrize("delta", [False, True], ids=["plain", "delta"])
async def test_a_pruned_thread_runs_on_as_an_unpruned_copy_of_it_does(
    saver: AsyncOpenPostgresCheckpointer, delta: bool
) -> None:
    """The kept head goes on: its next turns read and patch on what the prune kept, and
    end at the values an unpruned copy of the thread reaches."""
    app = big_graph(delta=delta).compile(checkpointer=saver)
    await run_turns(app, "t", 6)
    await saver.acopy_thread("t", "unpruned")

    await saver.aprune(["t"])
    await run_turns(app, "t", 3)
    await run_turns(app, "unpruned", 3)

    pruned = (await app.aget_state(config("t"))).values
    unpruned = (await app.aget_state(config("unpruned"))).values
    assert _without_ids(pruned) == _without_ids(unpruned)
    assert len(pruned["messages"]) == 18


def _without_ids(values: dict[str, Any]) -> dict[str, Any]:
    """``values`` with each message as its type and content: message ids are random."""
    return {
        **values,
        "messages": [(m.type, m.content) for m in values["messages"]],
    }


# ── races and failures ──────────────────────────────────────────────────────────────


async def _chain(saver: AsyncOpenPostgresCheckpointer, thread: str, n: int) -> _Thread:
    """``n`` checkpoints in one chain, ids ``00``.. so the last is the latest."""
    t = _Thread(saver, thread)
    parent = None
    for i in range(n):
        parent = await t.put(20 + i, parent=parent, checkpoint_id=f"{i:02}")
    return t


async def test_two_prunes_of_one_thread_one_fails_with_serialization_failure_and_a_retry_succeeds(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The first prune has its snapshot when the second deletes and commits the rows it
    is about to delete: it fails whole, and its retry, in a new snapshot, succeeds."""
    await _chain(ours, "t", 5)
    before = await read_back(ours, "t")
    async with paused_before(db, _sql.RETAIN_DELETE_SQL) as (pruner, arrived, go):
        first = asyncio.create_task(pruner.aprune(["t"]))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        await ours.aprune(["t"])
        go.set()
        with pytest.raises(SerializationFailure):
            await first
        await pruner.aprune(["t"])

    assert await read_back(ours, "t") == {("", "04"): before["", "04"]}


async def test_a_run_appending_to_the_head_during_a_prune_is_kept_and_reads_back(
    db: str, saver: AsyncOpenPostgresCheckpointer, full_copies: bool
) -> None:
    """The prune has its snapshot when a warm writer commits a child of the head, patched
    on the base the head reads: the prune neither sees nor deletes it, keeps that base,
    and commits."""
    t = await _chain(saver, "t", 5)
    async with paused_before(db, _sql.RETAIN_DELETE_SQL) as (pruner, arrived, go):
        prune = asyncio.create_task(pruner.aprune(["t"]))
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            await arrived.wait()
        await t.put(25, parent="04", checkpoint_id="05")
        go.set()
        await prune

    assert await _values(saver, "t") == {
        ("", "04"): {"m": messages(24)},
        ("", "05"): {"m": messages(25)},
    }
    _, bases = await _blobs(db, "t")
    assert (("", "m", t.versions["", "05"]["m"]) in bases) is not full_copies


async def test_a_multi_thread_prune_failing_on_one_thread_keeps_earlier_threads_pruned(
    db: str, saver: AsyncOpenPostgresCheckpointer
) -> None:
    for thread in ("a", "b", "c"):
        await _chain(saver, thread, 3)
    rows = {thread: await counts(db, thread) for thread in ("b", "c")}
    async with await AsyncConnection.connect(db, autocommit=True) as conn:
        await conn.execute("""CREATE FUNCTION test_refuse() RETURNS trigger AS $$
            BEGIN RAISE EXCEPTION 'refused'; END $$ LANGUAGE plpgsql""")
        await conn.execute("""CREATE TRIGGER test_refuse BEFORE DELETE ON checkpoints
            FOR EACH ROW WHEN (OLD.thread_id = 'b') EXECUTE FUNCTION test_refuse()""")

        with pytest.raises(RaiseException, match="refused"):
            await saver.aprune(["a", "b", "c"])

        assert set(await read_back(saver, "a")) == {("", "02")}
        assert {thread: await counts(db, thread) for thread in ("b", "c")} == rows

        await conn.execute("DROP TRIGGER test_refuse ON checkpoints")
    await saver.aprune(["a", "b", "c"])

    for thread in ("a", "b", "c"):
        assert set(await read_back(saver, thread)) == {("", "02")}, thread


async def test_a_prune_whose_backend_is_killed_mid_delete_rolls_back_and_a_retry_succeeds(
    db: str, saver: AsyncOpenPostgresCheckpointer
) -> None:
    await _chain(saver, "t", 5)
    before = await read_back(saver, "t")
    rows = await counts(db, "t")
    await install_barrier(db, "checkpoints", "t", "DELETE")
    async with barrier(db) as held:
        prune = asyncio.create_task(saver.aprune(["t"]))
        await held.reached()  # the prune's delete waits inside its statement
        async with await AsyncConnection.connect(db, autocommit=True) as admin:
            cur = await admin.execute(
                """SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                   WHERE datname = current_database() AND wait_event_type = 'Lock'
                     AND pid <> pg_backend_pid()"""
            )
            assert await cur.fetchall() == [(True,)]
        with pytest.raises(OperationalError):
            await prune

        assert await counts(db, "t") == rows
        assert await read_back(saver, "t") == before
    await saver.aprune(["t"])  # the barrier is released: the retry goes through

    assert await read_back(saver, "t") == {("", "04"): before["", "04"]}


async def test_the_sync_prune_keeps_what_the_async_prune_keeps(
    db: str, saver: AsyncOpenPostgresCheckpointer, full_copies: bool
) -> None:
    app = big_graph(delta=False).compile(checkpointer=saver)
    await run_turns(app, "t", 3, run_id="run")
    for twin in ("async", "sync"):
        await saver.acopy_thread("t", twin)

    def sync_prune() -> None:
        with OpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=full_copies
        ) as sync:
            sync.prune(["sync"], keep_last=1)

    await saver.aprune(["async"], keep_last=1)
    await asyncio.to_thread(sync_prune)

    assert await read_back(saver, "sync") == await read_back(saver, "async")
    assert len(await read_back(saver, "sync")) < len(await read_back(saver, "t"))
