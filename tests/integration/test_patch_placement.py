"""Patch placement (ADR-0008): a patch's bytes in ``checkpoint_blobs`` under our own type tag.

The design these tests pin (``docs/design/patch-placement.md``): a patch, and a full copy the saver
compressed itself, are ``checkpoint_blobs`` rows whose ``type`` starts with a tag upstream's
serde does not know; ``opc_blob_patch`` names each patch's base, with a foreign key to the patch's
own row (``ON DELETE CASCADE``) and one to the base row (deferred). ``setup()`` creates the side
table from our migration ledger. Values are written by our saver in full-copies mode and turned
into patches with SQL, so each test controls exactly which rows are patches: upstream
fails on the tag before it reads the bytes, so the bytes need not be a real patch.

What they prove, against upstream's own ``AsyncPostgresSaver`` (3.2.0):

1. Reading a thread we wrote raises; it never returns partial state.
2. ``adelete_thread`` and ``aprune`` either remove every row of ours with theirs, or fail and
   change nothing.
3. The database refuses a patch whose base row does not exist in the same thread, namespace and
   channel (docs/architecture.md §4 rules 4 and 5).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import _DeltaSnapshot
from psycopg import AsyncConnection
from psycopg.errors import ForeignKeyViolation
from psycopg.rows import dict_row

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

from ._lifecycle import META, config, new_checkpoint
from .conftest import _Chat, _chat_graph

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from langchain_core.runnables import RunnableConfig
    from psycopg.rows import DictRow

pytestmark = pytest.mark.integration

# The accepted format (patch-placement.md): our prefix, then the serde's own type tag. Spelled
# out here rather than imported, so a change to the saver's tags fails these tests.
PATCH_TAG = "opc:zstd-patch:"
FULL_TAG = "opc:zstd:"

_TABLES = ("checkpoints", "checkpoint_blobs", "checkpoint_writes", "opc_blob_patch")


@pytest.fixture
async def db(fresh_db: str) -> AsyncIterator[AsyncConnection[Any]]:
    """A connection to a database with upstream's tables and the side table."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
    async with await AsyncConnection.connect(fresh_db, autocommit=True) as conn:
        yield conn


@pytest.fixture
async def ours(
    fresh_db: str, db: AsyncConnection[Any]
) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    """Full copies only: each test turns exactly the rows it names into patches."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        fresh_db, full_copies_only=True
    ) as saver:
        yield saver


@pytest.fixture
async def upstream(
    fresh_db: str, db: AsyncConnection[Any]
) -> AsyncIterator[AsyncPostgresSaver]:
    """Upstream's saver on the same database, as ``from_conn_string`` builds it."""
    async with AsyncPostgresSaver.from_conn_string(fresh_db) as saver:
        yield saver


@pytest.fixture
async def upstream_pipeline(
    fresh_db: str, db: AsyncConnection[Any]
) -> AsyncIterator[AsyncPostgresSaver]:
    """Upstream's saver in pipeline mode, the other way its docs build it."""
    conn = cast(
        "AsyncConnection[DictRow]",
        await AsyncConnection.connect(
            fresh_db,
            autocommit=True,
            prepare_threshold=0,
            row_factory=dict_row,  # pyright: ignore[reportArgumentType]
        ),
    )
    async with conn, conn.pipeline() as pipe:
        yield AsyncPostgresSaver(conn, pipe=pipe)


async def _thread(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    steps: int,
    *,
    delta: bool = False,
) -> list[str]:
    """A chain of ``steps`` checkpoints whose list channel ``m`` grows by one item each.

    Checkpoint ``i`` holds ``m`` at version ``"0i"`` (a blob each) and has one pending
    write. ``delta`` stores each value as a ``DeltaChannel`` snapshot. Returns the versions.
    """
    parent = config(thread)
    versions: list[str] = []
    for i in range(1, steps + 1):
        version = f"{i:02}"
        value = list(range(i))
        stored = _DeltaSnapshot(value) if delta else value
        parent = await saver.aput(
            parent,
            new_checkpoint(f"c{i:02}", {"m": stored}, {"m": version}),
            META,
            {"m": version},
        )
        await saver.aput_writes(parent, [("m", [i])], f"task{i}")
        versions.append(version)
    return versions


async def _patch(
    conn: AsyncConnection[Any],
    thread: str,
    version: str,
    base: str,
    *,
    channel: str = "m",
) -> None:
    """Mark ``channel@version`` as a patch against ``channel@base``, as the saver stores it."""
    await conn.execute(
        """
        WITH tagged AS (
            UPDATE checkpoint_blobs SET type = %(tag)s || type
            WHERE thread_id = %(thread)s AND checkpoint_ns = '' AND channel = %(channel)s
              AND version = %(version)s
        )
        INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
        VALUES (%(thread)s, '', %(channel)s, %(version)s, %(base)s)
        """,
        {
            "tag": PATCH_TAG,
            "thread": thread,
            "channel": channel,
            "version": version,
            "base": base,
        },
    )


async def _tag(conn: AsyncConnection[Any], thread: str, version: str, tag: str) -> None:
    await conn.execute(
        """UPDATE checkpoint_blobs SET type = %s || type
           WHERE thread_id = %s AND channel = 'm' AND version = %s""",
        (tag, thread, version),
    )


async def _rows(conn: AsyncConnection[Any], thread: str) -> dict[str, int]:
    """Rows of ``thread`` in each of the four tables."""
    counts: dict[str, int] = {}
    for table in _TABLES:
        cur = await conn.execute(
            f"SELECT count(*) FROM {table} WHERE thread_id = %s",  # noqa: S608 -- fixed names
            (thread,),
        )
        row = await cur.fetchone()
        assert row is not None
        counts[table] = int(row[0])
    return counts


# ── claim 1: upstream reading a thread we wrote raises ─────────────────────


@pytest.mark.parametrize("tag", [PATCH_TAG, FULL_TAG])
async def test_upstream_get_tuple_raises_on_our_tag(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
    tag: str,
) -> None:
    await _thread(ours, "t", 3)
    await _tag(db, "t", "03", tag)

    with pytest.raises(NotImplementedError, match=f"Unknown serialization type: {tag}"):
        await upstream.aget_tuple(config("t"))


async def test_upstream_list_raises_on_a_patch(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
) -> None:
    versions = await _thread(ours, "t", 3)
    await _patch(db, "t", versions[1], versions[0])

    with pytest.raises(NotImplementedError, match="Unknown serialization type"):
        _ = [t async for t in upstream.alist(config("t"))]


async def test_upstream_delta_history_raises_on_a_patched_snapshot(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
) -> None:
    """The history of ``c03`` is seeded from its parent's snapshot, which is a patch."""
    versions = await _thread(ours, "t", 3, delta=True)
    await _patch(db, "t", versions[1], versions[0])

    with pytest.raises(NotImplementedError, match="Unknown serialization type"):
        await upstream.aget_delta_channel_history(
            config=config("t", "c03"), channels=["m"]
        )


async def test_a_graph_on_upstream_raises_reading_our_thread(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
) -> None:
    """What an application sees: ``get_state`` and the next turn both raise."""
    config: RunnableConfig = {"configurable": {"thread_id": "g"}}
    for turn in range(3):
        await (
            _chat_graph(_Chat)
            .compile(checkpointer=ours)
            .ainvoke(
                {"messages": [{"role": "user", "content": f"turn-{turn}"}]}, config
            )
        )
    cur = await db.execute(
        """SELECT version FROM checkpoint_blobs
           WHERE thread_id = 'g' AND channel = 'messages' ORDER BY version"""
    )
    first, *rest = [str(r[0]) for r in await cur.fetchall()]
    for version in rest:
        await _patch(db, "g", version, first, channel="messages")
    graph = _chat_graph(_Chat).compile(checkpointer=upstream)

    with pytest.raises(NotImplementedError, match="Unknown serialization type"):
        await graph.aget_state(config)
    with pytest.raises(NotImplementedError, match="Unknown serialization type"):
        await graph.ainvoke({"messages": [{"role": "user", "content": "more"}]}, config)


# ── claim 2: upstream's delete and prune never half-delete ──────────────────


async def test_upstream_delete_thread_removes_our_rows_with_its_own(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
) -> None:
    versions = await _thread(ours, "t", 4)
    for version in versions[1:]:
        await _patch(db, "t", version, versions[0])
    await _thread(ours, "other", 2)

    await upstream.adelete_thread("t")

    assert await _rows(db, "t") == dict.fromkeys(_TABLES, 0)
    assert (await _rows(db, "other"))["checkpoints"] == 2


async def test_upstream_prune_delete_removes_our_rows_with_its_own(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
) -> None:
    versions = await _thread(ours, "t", 4)
    for version in versions[1:]:
        await _patch(db, "t", version, versions[0])

    await upstream.aprune(["t"], strategy="delete")

    assert await _rows(db, "t") == dict.fromkeys(_TABLES, 0)


async def test_upstream_prune_keep_latest_fails_whole_when_it_would_drop_a_kept_base(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
) -> None:
    """The kept checkpoint's value is a patch whose base only a dropped checkpoint names."""
    versions = await _thread(ours, "t", 4)
    await _patch(db, "t", versions[-1], versions[0])
    before = await _rows(db, "t")

    with pytest.raises(ForeignKeyViolation, match="opc_blob_patch"):
        await upstream.aprune(["t"], strategy="keep_latest")

    assert await _rows(db, "t") == before


async def test_upstream_in_pipeline_mode_fails_the_same_prune_whole_and_stays_usable(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream_pipeline: AsyncPostgresSaver,
) -> None:
    """The deferred key fails at COMMIT; a pipelined connection must not hang on it."""
    versions = await _thread(ours, "t", 4)
    await _patch(db, "t", versions[-1], versions[0])
    before = await _rows(db, "t")

    with pytest.raises(ForeignKeyViolation, match="opc_blob_patch"):
        await asyncio.wait_for(
            upstream_pipeline.aprune(["t"], strategy="keep_latest"), 30
        )

    assert await _rows(db, "t") == before
    with pytest.raises(NotImplementedError, match="Unknown serialization type"):
        await asyncio.wait_for(upstream_pipeline.aget_tuple(config("t")), 30)


async def test_upstream_prune_keep_latest_drops_unkept_patches_with_their_base(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
) -> None:
    """The kept value is a full copy; the dropped ones are a base and its patches."""
    versions = await _thread(ours, "t", 4)
    for version in versions[1:-1]:
        await _patch(db, "t", version, versions[0])

    await upstream.aprune(["t"], strategy="keep_latest")

    assert await _rows(db, "t") == {
        "checkpoints": 1,
        "checkpoint_blobs": 1,
        "checkpoint_writes": 1,
        "opc_blob_patch": 0,
    }


async def test_upstream_prune_keep_latest_refuses_our_delta_thread_untouched(
    db: AsyncConnection[Any],
    ours: AsyncOpenPostgresCheckpointer,
    upstream: AsyncPostgresSaver,
) -> None:
    versions = await _thread(ours, "t", 3, delta=True)
    await _patch(db, "t", versions[-1], versions[0])
    before = await _rows(db, "t")

    with pytest.raises(NotImplementedError, match="DeltaChannel"):
        await upstream.aprune(["t"], strategy="keep_latest")

    assert await _rows(db, "t") == before


# ── claim 3: the database refuses a patch without its base ─────────────────

_WRITE_PATCH_SQL = """
WITH blob AS (
    INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
    VALUES ('t', '', 'm', '09', %(tag)s || 'msgpack', '\\x00')
)
INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
VALUES ('t', '', 'm', '09', %(base)s)
"""


async def test_a_patch_and_its_side_row_in_one_statement_are_accepted(
    db: AsyncConnection[Any], ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The write path's shape: the foreign keys see a row a sibling CTE inserted."""
    await _thread(ours, "t", 1)

    await db.execute(_WRITE_PATCH_SQL, {"tag": PATCH_TAG, "base": "01"})

    assert (await _rows(db, "t"))["opc_blob_patch"] == 1


async def test_a_patch_whose_base_does_not_exist_is_refused(
    db: AsyncConnection[Any], ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _thread(ours, "t", 1)

    with pytest.raises(ForeignKeyViolation, match="opc_blob_patch"):
        await db.execute(_WRITE_PATCH_SQL, {"tag": PATCH_TAG, "base": "02"})

    assert await _rows(db, "t") == {
        "checkpoints": 1,
        "checkpoint_blobs": 1,
        "checkpoint_writes": 1,
        "opc_blob_patch": 0,
    }


@pytest.mark.parametrize(
    ("thread", "ns", "channel"),
    [("other", "", "m"), ("t", "child:1", "m"), ("t", "", "n")],
    ids=["other-thread", "other-namespace", "other-channel"],
)
async def test_a_base_with_the_same_version_elsewhere_does_not_satisfy_the_key(
    db: AsyncConnection[Any],
    thread: str,
    ns: str,
    channel: str,
) -> None:
    """Rule 5: the key is thread, namespace, channel and version, not the version alone."""
    await db.execute(
        "INSERT INTO checkpoint_blobs VALUES (%s, %s, %s, '01', 'msgpack', '\\x00')",
        (thread, ns, channel),
    )

    with pytest.raises(ForeignKeyViolation, match="opc_blob_patch"):
        await db.execute(_WRITE_PATCH_SQL, {"tag": PATCH_TAG, "base": "01"})
