# pyright: reportPrivateUsage=false
"""Shared integration helpers: configs, hand-built checkpoints and threads, message values,
statements run straight on the database and the rows they read; for the lifecycle tests, a
graph whose values patch, read-back snapshots that a lifecycle operation must leave
unchanged, row counts, and a barrier.

The graph keeps three large values: ``notes``, a plain list that grows each step (patched
against its last full copy), and two ``DeltaChannel`` lists that snapshot at different
steps, so a checkpoint replays one channel from an ancestor the other's walk never reaches.
"""

from __future__ import annotations

import asyncio
import functools
import itertools
import logging
import operator
import os
import random
import signal
import subprocess
import sys
import traceback
import uuid
import warnings
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    LiteralString,
    TypedDict,
    TypeVar,
    cast,
)

from langchain_core.messages import AIMessage, AnyMessage, HumanMessage
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import _DeltaSnapshot
from langgraph.graph import END, START, StateGraph, add_messages
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from open_postgres_checkpointer import _sql

from . import _schema_mode
from .conftest import _MESSAGES_DELTA_REDUCER, saver_with_cursor

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterable,
        Callable,
        Coroutine,
        Sequence,
    )

    import pytest
    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        BaseCheckpointSaver,
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
        CheckpointTuple,
    )
    from psycopg.abc import Params, Query, QueryNoTemplate

    from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

_Item = TypeVar("_Item")

#: Metadata for a hand-built checkpoint whose test is not about metadata.
META: CheckpointMetadata = {"source": "loop", "step": 1, "parents": {}}
#: (checkpoint_ns, channel, version): one stored value of a thread.
Blob = tuple[str, str, str]

#: The graph's `DeltaChannel`s: the channels LangGraph rebuilds from history.
DELTA_CHANNELS = ("messages", "log")
#: The tables holding a thread's checkpoint data, which :func:`counts` counts: not
#: ``opc_thread_head``, which holds the thread's head row.
TABLES = (
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
    "opc_blob_patch",
)


@functools.cache
def _content(i: int) -> str:
    """Message ``i``'s ~300 B text; only the string is cached, so no test shares a message."""
    start = random.Random(i).randrange(5000)
    return " ".join(f"w{start + j}" for j in range(50))


def messages(n: int) -> list[HumanMessage]:
    """``n`` messages of ~300 B each, the same for the same ``n`` prefix."""
    return [HumanMessage(content=_content(i), id=f"m{i}") for i in range(n)]


def new_checkpoint(
    checkpoint_id: str, values: dict[str, Any], versions: ChannelVersions
) -> Checkpoint:
    """A checkpoint in the format LangGraph writes today, holding ``values``."""
    cp = empty_checkpoint()
    cp["v"] = 4
    cp["id"] = checkpoint_id
    cp["channel_values"] = values
    cp["channel_versions"] = versions
    return cp


def flatten_writes(state: list[str], writes: Sequence[list[str]]) -> list[str]:
    """A ``DeltaChannel`` reducer for a list channel: each write's items, appended in order."""
    return [*state, *(line for w in writes for line in w)]


class _Big(TypedDict):
    messages: Annotated[
        list[AnyMessage], DeltaChannel(_MESSAGES_DELTA_REDUCER, snapshot_frequency=3)
    ]
    log: Annotated[list[str], DeltaChannel(flatten_writes, snapshot_frequency=5)]
    notes: list[str]


class _Plain(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]
    log: Annotated[list[str], operator.add]
    notes: list[str]


def _step(state: dict[str, Any]) -> dict[str, Any]:  # sync, so a sync graph runs it too
    n = len(state["messages"])
    reply = _content(n)
    # notes starts at ~6 KB, past the patch floor, so each later step's value patches
    notes = state.get("notes") or [" ".join(_content(i) for i in range(20))]
    return {
        "messages": [AIMessage(content=reply, id=f"ai-{uuid.uuid4().hex}")],
        # text that does not compress away, so a one-step patch is small next to its base
        "log": [f"line-{n}-{reply}"],
        "notes": [*notes, f"note-{n}-{reply}"],
    }


def big_graph(*, delta: bool = True) -> Any:
    """The uncompiled graph: one node that grows every value by about 300 bytes; with
    ``delta=False`` the same values on plain channels."""
    g: Any = StateGraph(_Big if delta else _Plain)
    g.add_node("model", _step)
    g.add_edge(START, "model")
    g.add_edge("model", END)
    return g


def config(
    thread: str,
    checkpoint_id: str | None = None,
    *,
    run_id: str | None = None,
    checkpoint_ns: str = "",
) -> RunnableConfig:
    """A thread's config; ``run_id`` goes into config metadata, where LangGraph copies it
    into every checkpoint's metadata."""
    configurable: dict[str, Any] = {"thread_id": thread, "checkpoint_ns": checkpoint_ns}
    if checkpoint_id is not None:
        configurable["checkpoint_id"] = checkpoint_id
    conf: dict[str, Any] = {"configurable": configurable}
    if run_id is not None:
        conf["metadata"] = {"run_id": run_id}
    return conf  # pyright: ignore[reportReturnType]


def tagged(thread: str, **metadata: str) -> RunnableConfig:
    """A thread's config whose ``metadata`` a put copies into the checkpoint's."""
    return {**config(thread), "metadata": metadata}


async def run_turns(
    app: Any, thread: str, turns: int, *, run_id: str | None = None
) -> None:
    """``turns`` invocations of ``app`` on ``thread``, each one user message. With
    ``run_id``, each is its own run, ``{run_id}-{turn}``: LangGraph takes a repeated run id
    for re-entry into that run and writes nothing (``pregel/_loop.py``)."""
    for turn in range(turns):
        await app.ainvoke(
            {"messages": [{"role": "user", "content": f"turn-{turn}-" + "u" * 300}]},
            config(thread, run_id=None if run_id is None else f"{run_id}-{turn}"),
        )


async def put_values(
    saver: BaseCheckpointSaver[Any],
    thread_id: str,
    checkpoint_id: str,
    values: dict[str, Any],
    *,
    versions: ChannelVersions | None = None,
    new_versions: ChannelVersions | None = None,
    parent: str | None = None,
    ns: str = "",
) -> RunnableConfig:
    """Checkpoint ``checkpoint_id`` of ``thread_id`` holding ``values``, a child of
    ``parent``. Its channels are at ``versions``, by default a version of each one's own;
    the put writes ``new_versions``, by default all of them."""
    if versions is None:
        versions = {k: f"v-{checkpoint_id}-{k}" for k in values}
    return await saver.aput(
        config(thread_id, parent, checkpoint_ns=ns),
        new_checkpoint(checkpoint_id, values, versions),
        META,
        versions if new_versions is None else new_versions,
    )


def step_value(step: int) -> list[HumanMessage]:
    """What checkpoint ``step`` of :func:`grow` holds: 20 messages, plus one per step."""
    return messages(20 + step)


def run_value(run: str, step: int) -> list[HumanMessage]:
    """What checkpoint ``step`` of run ``run`` holds: :func:`step_value` plus the run's tag."""
    return [*step_value(step), HumanMessage(content=f"run {run}", id=f"run-{run}")]


async def put_step(
    saver: AsyncOpenPostgresCheckpointer,
    parent: RunnableConfig,
    step: int,
    value: Any,
    *,
    run: str = "",
) -> RunnableConfig:
    """Checkpoint ``c{run}{step}`` holding ``value`` in channel ``m`` at version
    ``{run}{step}``; ``run`` keeps two runs on one thread apart, as LangGraph's random
    version suffix does."""
    version = f"{run}{step:02}"
    versions: ChannelVersions = {"m": version}
    return await saver.aput(
        parent, new_checkpoint(f"c{version}", {"m": value}, versions), META, versions
    )


async def grow(
    saver: AsyncOpenPostgresCheckpointer,
    thread: str,
    steps: int,
    *,
    delta: bool = False,
) -> RunnableConfig:
    """``steps`` checkpoints in a chain; checkpoint ``i`` holds ``step_value(i)``."""
    last = config(thread)
    for i in range(1, steps + 1):
        value = _DeltaSnapshot(step_value(i)) if delta else step_value(i)
        last = await put_step(saver, last, i, value)
    return last


def _expected(t: CheckpointTuple) -> list[HumanMessage]:
    """The value :func:`put_step` stored in checkpoint ``t``, from its id ``c{run}{step}``."""
    checkpoint_id: str = t.config.get("configurable", {})["checkpoint_id"]
    run, step = checkpoint_id[1:-2], int(checkpoint_id[-2:])
    return run_value(run, step) if run else step_value(step)


async def all_read_back(
    saver: AsyncOpenPostgresCheckpointer, thread: str, checkpoint_ns: str = ""
) -> int:
    """Assert every checkpoint :func:`put_step` wrote to ``thread`` in ``checkpoint_ns``
    reads back as put, by list and by id; returns how many there are."""
    listed = [t async for t in saver.alist(config(thread, checkpoint_ns=checkpoint_ns))]
    for t in listed:
        assert t.checkpoint["channel_values"]["m"] == _expected(t), t.config
        got = await saver.aget_tuple(t.config)
        assert got is not None
        assert got.checkpoint["channel_values"]["m"] == _expected(t), t.config
    return len(listed)


class HandBuiltThread:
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
        run_id: str | None = None,
    ) -> str:
        """A checkpoint holding ``n_messages`` messages, by default under a random uuid4
        id; ``run_id`` goes into its metadata. Returns its id."""
        self._n += 1
        version = f"{self._n:04}"
        cp = new_checkpoint(
            checkpoint_id or str(uuid.uuid4()),
            {"m": messages(n_messages)},
            {"m": version},
        )
        metadata: Any = {"source": "loop", "step": self._n, "parents": {}}
        if run_id is not None:
            metadata["run_id"] = run_id
        await self.saver.aput(
            config(self.thread, parent, checkpoint_ns=ns),
            cp,
            metadata,
            {"m": version},
        )
        self.versions[ns, cp["id"]] = {"m": version}
        return cp["id"]


async def long_chain(uri: str, thread: str, length: int) -> None:
    """A chain of ``length`` root checkpoints ``0001``, ``0002``, ... inserted by one
    statement. Channel ``n`` holds each one's number; ``log`` has a new version in each
    and a value, ``seed``, only in the first."""
    await execute(
        uri,
        """INSERT INTO checkpoints (thread_id, checkpoint_id, parent_checkpoint_id,
                                    checkpoint, metadata)
           SELECT %s, lpad(i::text, 4, '0'),
                  CASE WHEN i > 1 THEN lpad((i - 1)::text, 4, '0') END,
                  jsonb_build_object(
                      'v', 4, 'id', lpad(i::text, 4, '0'), 'versions_seen', '{}'::jsonb,
                      'channel_versions', jsonb_build_object('n', lpad(i::text, 4, '0'),
                                                             'log', lpad(i::text, 4, '0')),
                      'channel_values', jsonb_build_object('n', i)
                          || CASE WHEN i = 1 THEN '{"log": "seed"}'::jsonb ELSE '{}' END),
                  '{}'
           FROM generate_series(1, %s) i""",
        (thread, length),
    )


def blobs_read(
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


def plan_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    """``plan`` and every node below it."""
    return [plan, *(n for p in plan.get("Plans", []) for n in plan_nodes(p))]


def rows_read(plan: dict[str, Any], relation: str) -> int:
    """Rows an ``EXPLAIN (ANALYZE, FORMAT JSON)`` plan's scans of ``relation`` read, over all
    their loops: returned or removed by a filter."""
    own = 0
    if plan.get("Relation Name") == relation:
        own = (plan["Actual Rows"] + plan.get("Rows Removed by Filter", 0)) * plan[
            "Actual Loops"
        ]
    return own + sum(rows_read(p, relation) for p in plan.get("Plans", []))


async def collect(items: AsyncIterable[_Item]) -> list[_Item]:
    return [item async for item in items]


async def state_history(
    saver: BaseCheckpointSaver[Any], builder: Any, thread: str
) -> list[Any]:
    """The values of each state of ``thread``, as graph ``builder`` on ``saver`` reads them."""
    app = builder.compile(checkpointer=saver)
    conf = {"configurable": {"thread_id": thread}}
    return [s.values async for s in app.aget_state_history(conf)]


async def read_back(
    saver: BaseCheckpointSaver[Any], thread: str
) -> dict[tuple[str, str], Any]:
    """Every checkpoint of ``thread`` as the saver reads it back, keyed by
    ``(checkpoint_ns, checkpoint_id)``: values, metadata, pending writes, and the history of
    each `DeltaChannel` LangGraph would replay there (one in its versions but not in its
    values, LangGraph's own rule in ``pregel/_checkpoint.py``)."""
    out: dict[tuple[str, str], Any] = {}
    async for t in saver.alist({"configurable": {"thread_id": thread}}):
        conf = t.config.get("configurable", {})
        checkpoint = t.checkpoint
        replayed = [
            ch
            for ch in DELTA_CHANNELS
            if ch in checkpoint["channel_versions"]
            and ch not in checkpoint["channel_values"]
        ]
        history = await saver.aget_delta_channel_history(
            config=t.config, channels=replayed
        )
        out[conf["checkpoint_ns"], conf["checkpoint_id"]] = (
            checkpoint,
            t.metadata,
            t.pending_writes,
            history,
        )
    return out


async def counts(uri: str, thread: str) -> dict[str, int]:
    """Rows ``thread`` holds in each of :data:`TABLES`."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        out: dict[str, int] = {}
        for table in TABLES:
            cur = await conn.execute(
                sql.SQL("SELECT count(*) FROM {} WHERE thread_id = %s").format(
                    sql.Identifier(table)
                ),
                (thread,),
            )
            row = await cur.fetchone()
            assert row is not None
            out[table] = row[0]
        return out


async def execute(
    uri: str, query: QueryNoTemplate, params: Params | None = None
) -> None:
    """Run ``query`` on a connection of its own, autocommitted."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(query, params)


async def drop_foreign_keys(uri: str) -> None:
    """Drop the foreign keys of ``opc_blob_patch``."""
    for (name,) in await fetch(
        uri,
        """SELECT conname FROM pg_constraint
           WHERE conrelid = 'opc_blob_patch'::regclass AND contype = 'f'""",
    ):
        await execute(
            uri,
            sql.SQL("ALTER TABLE opc_blob_patch DROP CONSTRAINT {}").format(
                sql.Identifier(name)
            ),
        )


@asynccontextmanager
async def login_role(uri: str, prefix: str) -> AsyncGenerator[str]:
    """A new role that may log in with password ``pw`` and holds no grant of its own; yields
    its name. On exit it is dropped, with what it owns and holds in ``uri``'s database."""
    name = f"{prefix}_{uuid.uuid4().hex[:12]}"
    role = sql.Identifier(name)
    await execute(uri, sql.SQL("CREATE ROLE {} LOGIN PASSWORD 'pw'").format(role))
    try:
        yield name
    finally:
        await execute(uri, sql.SQL("DROP OWNED BY {}").format(role))
        await execute(uri, sql.SQL("DROP ROLE {}").format(role))


async def restore_blobs_table(uri: str) -> None:
    """``checkpoint_blobs`` dropped with ``CASCADE`` and restored from a copy, as
    docs/adoption.md warns about: our foreign keys do not come back."""
    for statement in (
        "CREATE TABLE backup (LIKE checkpoint_blobs INCLUDING ALL)",
        "INSERT INTO backup SELECT * FROM checkpoint_blobs",
        "DROP TABLE checkpoint_blobs CASCADE",
        "ALTER TABLE backup RENAME TO checkpoint_blobs",
        "ALTER INDEX backup_thread_id_idx RENAME TO checkpoint_blobs_thread_id_idx",
        "ANALYZE",
    ):
        await execute(uri, statement)


async def duplicate_a_row(uri: str, table: LiteralString) -> None:
    """A second row with the key of one of ``table``'s, as a damaged unique index lets in."""
    unique = f"""UPDATE pg_index SET indisunique = %s
                 WHERE indexrelid = '{table}_pkey'::regclass"""  # noqa: S608
    await execute(uri, unique, (False,))
    await execute(uri, f"INSERT INTO {table} SELECT * FROM {table} LIMIT 1")  # noqa: S608
    await execute(uri, unique, (True,))


#: Side rows of ``opc_blob_patch`` whose value row is gone.
LEFTOVER_SIDE_ROWS = """SELECT count(*) FROM opc_blob_patch
    WHERE (thread_id, checkpoint_ns, channel, version) NOT IN
          (SELECT thread_id, checkpoint_ns, channel, version FROM checkpoint_blobs)"""


async def set_default_isolation(uri: str, level: str) -> None:
    """Sessions opened on the database from now on default to isolation level ``level``."""
    await execute(
        uri,
        sql.SQL("ALTER DATABASE {} SET default_transaction_isolation = {}").format(
            sql.Identifier(str(conninfo_to_dict(uri)["dbname"])), sql.Literal(level)
        ),
    )


async def partition(uri: str, table: LiteralString) -> None:
    """Replace the empty ``table`` with one of four hash partitions and the same keys."""
    await execute(uri, f"CREATE TABLE plain (LIKE {table} INCLUDING ALL)")
    await execute(uri, f"DROP TABLE {table}")
    await execute(
        uri,
        f"""CREATE TABLE {table} (LIKE plain INCLUDING ALL)
            PARTITION BY HASH (thread_id)""",
    )
    await execute(uri, "DROP TABLE plain")
    for i in ("0", "1", "2", "3"):
        await execute(
            uri,
            f"""CREATE TABLE {table}_{i} PARTITION OF {table}
                FOR VALUES WITH (MODULUS 4, REMAINDER {i})""",
        )


async def backdate(uri: str, thread: str, ago: timedelta = timedelta(hours=2)) -> None:
    """The database clock, faked: the thread was last written ``ago``."""
    await execute(
        uri,
        # seconds, not a timedelta: psycopg sends one over 24 h with a day part
        """UPDATE opc_thread_head SET touched_at = now() - make_interval(secs => %s)
           WHERE thread_id = %s""",
        (ago.total_seconds(), thread),
    )


def clocks_moved(uri: str, *, forward: bool) -> str:
    """``uri`` for sessions in a time zone that moved its clocks by an hour 12 hours ago:
    the same local time yesterday is 23 hours back if ``forward``, else 25."""
    now = datetime.now(UTC)
    moved, month = now - timedelta(hours=12), timedelta(days=30)
    summer = (moved, now + month) if forward else (now - month, moved)
    rule = ",".join(f"{d.timetuple().tm_yday - 1}/{d.hour}" for d in summer)
    return make_conninfo(uri, options=f"-c timezone=STD0DST-1,{rule}")


async def fail_checkpoint_deletes(uri: str, thread: str, sqlstate: str) -> None:
    """Make every delete of ``thread``'s checkpoints fail with ``sqlstate``, where a
    patching writer or a concurrent transaction would raise it."""
    await execute(
        uri,
        """CREATE FUNCTION test_fail() RETURNS trigger AS $$
           BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = TG_ARGV[0]; END
           $$ LANGUAGE plpgsql""",
    )
    await execute(
        uri,
        sql.SQL(
            """CREATE TRIGGER test_fail BEFORE DELETE ON checkpoints FOR EACH ROW
               WHEN (OLD.thread_id = {}) EXECUTE FUNCTION test_fail({})"""
        ).format(sql.Literal(thread), sql.Literal(sqlstate)),
    )


async def cancel_a_delete_once(uri: str, thread: str) -> None:
    """``pg_cancel_backend`` on the first statement that deletes a checkpoint of ``thread``,
    while it runs. It hits one statement only, so the next one goes through."""
    await execute(uri, "CREATE SEQUENCE test_deletes")
    await execute(
        uri,
        """CREATE FUNCTION test_cancel() RETURNS trigger LANGUAGE plpgsql
           SET search_path FROM CURRENT AS $$ BEGIN
               IF nextval('test_deletes') = 1 THEN
                   PERFORM pg_cancel_backend(pg_backend_pid()), pg_sleep(30);
               END IF;
               RETURN OLD;
           END $$""",
    )
    await execute(
        uri,
        sql.SQL(
            """CREATE TRIGGER test_cancel BEFORE DELETE ON checkpoints FOR EACH ROW
               WHEN (OLD.thread_id = {}) EXECUTE FUNCTION test_cancel()"""
        ).format(sql.Literal(thread)),
    )


def assert_named(caplog: pytest.LogCaptureFixture, thread: str, sqlstate: str) -> None:
    """After :func:`fail_checkpoint_deletes`: a foreign key's error (class 23) can fail on
    every pass, so the log names ``thread`` and why; a conflict that passes logs nothing."""
    said = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    if sqlstate.startswith("23"):
        (line,) = said
        assert repr(thread) in line
        assert "injected" in line
    else:
        assert said == []


async def fetch(
    uri: str, query: QueryNoTemplate, params: Params | None = None
) -> list[tuple[Any, ...]]:
    """The rows ``query`` returns, run on a connection of its own, autocommitted."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(query, params)
        return await cur.fetchall()


async def every_row(uri: str) -> dict[str, list[tuple[Any, ...]]]:
    """Every row of every table, each with the transaction that wrote it, so that a row written
    again with the same values differs; and how far each sequence is."""
    tables = await fetch(
        uri, "SELECT tablename FROM pg_tables WHERE schemaname = current_schema()"
    )
    rows = {
        name: await fetch(
            uri,
            sql.SQL("SELECT r.xmin::text, r::text FROM {} r ORDER BY 2").format(
                sql.Identifier(name)
            ),
        )
        for (name,) in tables
    }
    rows["sequences"] = await fetch(
        uri, "SELECT sequencename, last_value FROM pg_sequences ORDER BY 1"
    )
    return rows


async def ours_in(uri: str) -> tuple[int, int]:
    """The stored values and the pending writes in our encoding, counted by the server."""
    ((values, writes),) = await fetch(
        uri,
        """SELECT (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%'),
                  (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%')""",
    )
    return values, writes


async def ours_left(uri: str) -> tuple[int, int]:
    """Side rows, and stored values and pending writes under a tag of ours."""
    ((patches, tagged),) = await fetch(
        uri,
        """SELECT (SELECT count(*) FROM opc_blob_patch),
                  (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')
                  + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%%')""",
    )
    return patches, tagged


async def plan_of(cur: AsyncCursor[Any]) -> dict[str, Any]:
    """The root node of the plan ``cur`` holds after an ``EXPLAIN (..., FORMAT JSON)``."""
    row = await cur.fetchone()
    assert row is not None
    return row[0][0]["Plan"]


async def rows_scanned(uri: str, table: str) -> int:
    """Rows every closed session's scans of ``table`` have read. A session reports them as
    it ends, before it leaves ``pg_stat_activity``, so wait for this package's to be gone."""
    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        while await fetch(
            uri,
            """SELECT 1 FROM pg_stat_activity WHERE datname = current_database()
               AND application_name = 'open-postgres-checkpointer'""",
        ):
            await asyncio.sleep(0.02)
    ((read,),) = await fetch(
        uri,
        """SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_user_tables
           WHERE relname = %s""",
        (table,),
    )
    return read


async def blob_rows(uri: str, thread: str) -> list[tuple[Any, ...]]:
    """``(checkpoint_ns, channel, version, type, base version)`` of each stored value of
    ``thread``, by version; the base version is a patch's, else ``None``."""
    return await fetch(
        uri,
        """SELECT b.checkpoint_ns, b.channel, b.version, b.type, p.base_version
           FROM checkpoint_blobs b LEFT JOIN opc_blob_patch p
           USING (thread_id, checkpoint_ns, channel, version)
           WHERE b.thread_id = %s ORDER BY b.version""",
        (thread,),
    )


async def blobs(uri: str, thread: str) -> tuple[set[Blob], dict[Blob, str]]:
    """The thread's stored values, and each patch's base version."""
    rows = await blob_rows(uri, thread)
    return (
        {(ns, ch, v) for ns, ch, v, _, _ in rows},
        {(ns, ch, v): base for ns, ch, v, _, base in rows if base is not None},
    )


async def namespaces(uri: str, thread: str) -> set[str]:
    """The namespaces holding a row of ``thread`` in any of :data:`TABLES`."""
    rows = await fetch(
        uri,
        sql.SQL(" UNION ").join(
            sql.SQL("SELECT checkpoint_ns FROM {} WHERE thread_id = %(t)s").format(
                sql.Identifier(table)
            )
            for table in TABLES
        ),
        {"t": thread},
    )
    return {r[0] for r in rows}


async def schema_of(uri: str) -> dict[str, list[tuple[Any, ...]]]:
    """Columns, indexes, constraints, sequences, storage settings and both migration
    ledgers: everything a migration can change. A row of ours starts with an ``opc_`` name."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        columns = await conn.execute(
            """SELECT table_name, column_name, ordinal_position, data_type,
                      is_nullable, column_default
               FROM information_schema.columns WHERE table_schema = current_schema()
               ORDER BY 1, 3"""
        )
        # indisvalid: a CREATE INDEX CONCURRENTLY that loses a race can leave its index
        # behind invalid, which pg_indexes alone does not show
        indexes = await conn.execute(
            """SELECT x.indexname, x.indexdef, i.indisvalid
               FROM pg_indexes x
               JOIN pg_index i ON i.indexrelid = format('%I.%I', x.schemaname, x.indexname)::regclass
               WHERE x.schemaname = current_schema() ORDER BY 1"""
        )
        constraints = await conn.execute(
            """SELECT r.relname, c.conname, pg_get_constraintdef(c.oid), c.convalidated
               FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
               WHERE c.connamespace = quote_ident(current_schema())::regnamespace ORDER BY 1, 2"""
        )
        sequences = await conn.execute(
            """SELECT sequencename, data_type::text, start_value, increment_by,
                      min_value, max_value, cycle
               FROM pg_sequences WHERE schemaname = current_schema() ORDER BY 1"""
        )
        storage = await conn.execute(
            """SELECT relname, reloptions FROM pg_class
               WHERE relnamespace = quote_ident(current_schema())::regnamespace AND reloptions IS NOT NULL
               ORDER BY 1"""
        )
        ledger = await conn.execute("SELECT v FROM checkpoint_migrations ORDER BY v")
        schema = {
            "columns": await columns.fetchall(),
            "indexes": await indexes.fetchall(),
            "constraints": await constraints.fetchall(),
            "sequences": await sequences.fetchall(),
            "storage": await storage.fetchall(),
            "ledger": await ledger.fetchall(),
            "our_ledger": [],
        }
        # upstream's database has no ledger of ours
        exists = await conn.execute("SELECT to_regclass('opc_migrations') IS NOT NULL")
        if await exists.fetchone() == (True,):
            ours = await conn.execute(
                "SELECT 'opc_migrations', v FROM opc_migrations ORDER BY v"
            )
            schema["our_ledger"] = await ours.fetchall()
        return schema


async def wait_for_lock(
    uri: str, *, table: str | None = None, marker: str | None = None
) -> None:
    """Until some session waits for a lock on ``table`` it has not been granted or, with
    ``marker``, waits for any lock in a statement containing ``marker``."""
    query: QueryNoTemplate
    if table is not None:
        query, params = (
            """SELECT 1 FROM pg_locks
               WHERE NOT granted AND relation = to_regclass(%s)""",
            (table,),
        )
    else:
        assert marker is not None
        query, params = (
            """SELECT 1 FROM pg_stat_activity
               WHERE wait_event_type = 'Lock' AND datname = current_database()
                 AND replace(query, %s, '') LIKE %s""",
            (_schema_mode.PREFIX, f"%{marker}%"),
        )
    async with (
        asyncio.timeout(30),  # a hang guard, not a latency claim
        await AsyncConnection.connect(uri, autocommit=True) as conn,
    ):
        while not await (await conn.execute(query, params)).fetchall():
            await asyncio.sleep(0.02)


#: Locks thread ``bad``'s checkpoints, so a statement that deletes them waits.
HOLD_BAD: LiteralString = "SELECT FROM checkpoints WHERE thread_id = 'bad' FOR UPDATE"


async def cancel_the_blocked_statement(uri: str, marker: str) -> None:
    """``pg_cancel_backend`` the one session that waits for a lock, once it does so in a
    statement containing ``marker``."""
    await wait_for_lock(uri, marker=marker)
    cancelled = await fetch(
        uri,
        """SELECT pg_cancel_backend(pid) FROM pg_stat_activity
           WHERE wait_event_type = 'Lock' AND datname = current_database()""",
    )
    assert cancelled == [(True,)]


#: The head checkpoint of the corpus thread :func:`pre_v4_head` cuts.
PRE_V4_HEAD = "1f1dcb4c-5c8d-6066-8001-dfb133006967"


async def pre_v4_head(uri: str) -> None:
    """Cut the corpus thread whose second checkpoint holds `__pregel_tasks` writes back to
    its third checkpoint and mark that format v3: the head reads its sends from its parent."""
    await execute(
        uri,
        """DELETE FROM checkpoints WHERE thread_id = 'pregel-tasks-01'
           AND checkpoint_ns = '' AND checkpoint_id = %s""",
        ("1f1dcb4c-5d16-6002-8002-116d3f60bdc0",),
    )
    await execute(
        uri,
        """UPDATE checkpoints SET checkpoint = jsonb_set(checkpoint, '{v}', '3')
           WHERE thread_id = 'pregel-tasks-01' AND checkpoint_id = %s""",
        (PRE_V4_HEAD,),
    )


# Stored metadata of typed values, and filters whose matches JSON containment decides by
# type: true is not 1, 1 is 1.0, a nested object and an array match by containment, null
# is a value. Each pairs with the checkpoints it should and should not match.
TYPED_METADATA: list[dict[str, Any]] = [
    {"a": {"b": 1, "c": 2}, "x": None, "f": 1, "n": 1.0, "tags": ["x", "y"]},
    {"a": {"b": 2}, "f": True, "n": 1, "tags": ["y"]},
    {"a": {"b": 1}, "x": "None", "f": "true", "n": "1", "tags": "x"},
    {"deep": {"l1": {"l2": [1, {"k": "v"}]}}},
]
TYPED_FILTERS: list[dict[str, Any]] = [
    {},
    {"a": {"b": 1}},
    {"a": {}},
    {"x": None},
    {"f": True},
    {"f": 1},
    {"n": 1},
    {"n": 1.0},
    {"tags": ["x"]},
    {"tags": "x"},
    {"tags": []},
    {"missing": None},
    {"a": {"b": 1}, "tags": ["x"]},
    {"deep": {"l1": {"l2": [{"k": "v"}]}}},
]


#: The advisory lock a barrier trigger waits on.
_BARRIER_KEY = 4242


async def install_barrier(
    uri: str, table: str, thread: str, event: LiteralString = "INSERT"
) -> None:
    """Make every ``event`` (``INSERT`` or ``DELETE``) of a ``thread`` row in ``table`` wait,
    inside its statement, for the lock :func:`barrier` holds: the statement has its
    snapshot and has written, but has not committed."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute(
            sql.SQL("""CREATE OR REPLACE FUNCTION test_barrier() RETURNS trigger AS $$
            BEGIN
                IF (CASE TG_OP WHEN 'DELETE' THEN OLD.thread_id ELSE NEW.thread_id END)
                   = TG_ARGV[0] THEN
                    PERFORM pg_advisory_xact_lock_shared({});
                END IF;
                RETURN NULL;
            END $$ LANGUAGE plpgsql""").format(sql.Literal(_BARRIER_KEY))
        )
        await conn.execute(
            sql.SQL(
                """CREATE TRIGGER {} AFTER {} ON {}
                FOR EACH ROW EXECUTE FUNCTION test_barrier({})"""
            ).format(
                sql.Identifier(f"test_barrier_{table}_{event.lower()}"),
                sql.SQL(event),
                sql.Identifier(table),
                sql.Literal(thread),
            )
        )


class Barrier:
    """Holds the barrier's lock; :meth:`reached` waits until enough sessions wait on locks
    (the barrier's, or a row lock behind a statement held there)."""

    def __init__(self, conn: AsyncConnection[Any]) -> None:
        self._conn = conn

    async def reached(self, waiting: int = 1) -> None:
        async with asyncio.timeout(30):  # a hang guard, not a latency claim
            while True:
                cur = await self._conn.execute(
                    """SELECT count(*) FROM pg_stat_activity
                       WHERE wait_event_type = 'Lock' AND datname = current_database()"""
                )
                row = await cur.fetchone()
                if row is not None and row[0] >= waiting:
                    return
                await asyncio.sleep(0.02)

    async def release(self) -> None:
        await self._conn.execute("SELECT pg_advisory_unlock(%s)", (_BARRIER_KEY,))


@asynccontextmanager
async def barrier(uri: str) -> AsyncGenerator[Barrier]:
    """Hold the barrier's lock until released or the test ends."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        await conn.execute("SELECT pg_advisory_lock(%s)", (_BARRIER_KEY,))
        yield Barrier(conn)


async def second_behind_first(
    uri: str, first: Coroutine[Any, Any, Any], second: Coroutine[Any, Any, Any]
) -> tuple[asyncio.Task[Any], asyncio.Task[Any]]:
    """Both calls as tasks, let go once ``first`` was held at the installed barrier and
    ``second``, started only then, waited for a lock too."""
    async with barrier(uri) as held:
        ahead = asyncio.create_task(first)
        await held.reached()
        behind = asyncio.create_task(second)
        await held.reached(waiting=2)
        await held.release()
    return ahead, behind


def is_statement(query: Query, statement: str) -> bool:
    """Whether ``query``, as a cursor gets it, is ``statement``. The saver shortens most
    statements before it sends them."""
    shortened, _ = _sql._shortened(cast("LiteralString", statement))
    forms = (statement, shortened)
    return query in (*forms, *map(_schema_mode.sent, forms))


@asynccontextmanager
async def paused_before(
    uri: str, statement: str, *, nth: int = 1, pool_size: int = 4
) -> AsyncGenerator[tuple[AsyncOpenPostgresCheckpointer, asyncio.Event, asyncio.Event]]:
    """A saver that, about to send ``statement`` for the ``nth`` time or later, sets the
    first event and waits for the second: a seam between two statements of one transaction,
    which a trigger cannot reach."""
    arrived, go = asyncio.Event(), asyncio.Event()
    sends = itertools.count(1)

    class Pausing(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            if is_statement(query, statement) and next(sends) >= nth:
                # in a pipeline the statements before it may still be on their way, and with
                # them the locks a test counts on; SHOW, unlike SELECT, takes no snapshot
                sent = await self.connection.execute("SHOW server_version")
                await sent.fetchone()
                arrived.set()
                await go.wait()
            return await super().execute(query, *args, **kwargs)

    async with saver_with_cursor(uri, Pausing, pool_size=pool_size) as saver:
        yield saver, arrived, go


async def until_paused(task: asyncio.Task[Any], arrived: asyncio.Event) -> None:
    """``task`` is at its paused statement; one that ended first raises its error."""
    waiting = asyncio.create_task(arrived.wait())
    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        await asyncio.wait([task, waiting], return_when=asyncio.FIRST_COMPLETED)
    waiting.cancel()
    if task.done():
        task.result()
    assert arrived.is_set()


def id_versioned_checkpoint(checkpoint_id: str, value: Any = None) -> Checkpoint:
    if value is None:
        return new_checkpoint(checkpoint_id, {}, {})
    return new_checkpoint(checkpoint_id, {"m": value}, {"m": checkpoint_id})


async def put_checkpoint(
    saver: AsyncOpenPostgresCheckpointer,
    conf: RunnableConfig,
    checkpoint_id: str,
    value: Any = None,
) -> RunnableConfig:
    cp = id_versioned_checkpoint(checkpoint_id, value)
    return await saver.aput(conf, cp, META, dict(cp["channel_versions"]))


async def put_on_empty(
    saver: AsyncOpenPostgresCheckpointer,
    parent: RunnableConfig,
    checkpoint_id: str,
    values: dict[str, Any] | None = None,
    version: str = "",
) -> RunnableConfig:
    """Checkpoint ``checkpoint_id`` holding ``values``, every channel at ``version``, in
    the format version ``empty_checkpoint()`` gives (:func:`new_checkpoint` sets its own)
    and with empty metadata."""
    versions: ChannelVersions = dict.fromkeys(values or {}, version)
    cp = empty_checkpoint()
    cp["id"] = checkpoint_id
    cp["channel_values"] = values or {}
    cp["channel_versions"] = versions
    return await saver.aput(parent, cp, {}, versions)


async def put_threads(saver: AsyncOpenPostgresCheckpointer, *threads: str) -> None:
    """One checkpoint, ``01``, in each of ``threads``."""
    for thread in threads:
        await put_checkpoint(saver, config(thread), "01")


async def upstream_put(
    uri: str, thread: str, *ids: str, parent: str | None = None, value: Any = None
) -> None:
    """Upstream's saver writes a chain of root checkpoints ``ids`` to ``thread``, the first
    a child of ``parent``."""
    async with AsyncPostgresSaver.from_conn_string(uri) as upstream:
        conf = config(thread, parent)
        for checkpoint_id in ids:
            cp = id_versioned_checkpoint(checkpoint_id, value)
            conf = await upstream.aput(conf, cp, META, dict(cp["channel_versions"]))


async def read_config(
    saver: AsyncOpenPostgresCheckpointer, thread: str, checkpoint_id: str | None = None
) -> RunnableConfig:
    """The config a run's read hands to its puts, token included."""
    t = await saver.aget_tuple(config(thread, checkpoint_id))
    assert t is not None
    return t.config


def continuing_config(read: RunnableConfig, parent_id: str) -> RunnableConfig:
    """A later put of the run that read ``read``: LangGraph keeps the read's configurable,
    token included, and names the run's previous put as the parent."""
    return {
        "configurable": {**read.get("configurable", {}), "checkpoint_id": parent_id}
    }


async def head_row(uri: str, thread: str) -> tuple[str | None, int] | None:
    rows = await fetch(
        uri, "SELECT head_id, seq FROM opc_thread_head WHERE thread_id = %s", (thread,)
    )
    return (rows[0][0], rows[0][1]) if rows else None


async def head_id(saver: AsyncOpenPostgresCheckpointer, thread: str) -> str:
    """The id of ``thread``'s latest checkpoint, as ``saver`` reads it."""
    head = await saver.aget_tuple(config(thread))
    assert head is not None
    return head.checkpoint["id"]


async def root_ids(uri: str, thread: str) -> list[str]:
    rows = await fetch(
        uri,
        """SELECT checkpoint_id FROM checkpoints
           WHERE thread_id = %s AND checkpoint_ns = '' ORDER BY checkpoint_id""",
        (thread,),
    )
    return [r[0] for r in rows]


def user_message(text: str) -> dict[str, Any]:
    return {"messages": [{"role": "user", "content": text}]}


async def newest_root_id(db: str, thread: str) -> str:
    return (await root_ids(db, thread))[-1]


T_CONFIG: Any = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}


INSERT_BLOB: LiteralString = """INSERT INTO checkpoint_blobs
    (thread_id, checkpoint_ns, channel, version, type) VALUES (%s, '', 'c', '1', 'empty')"""


async def opc_ledger(uri: str) -> list[int]:
    return [v for (v,) in await fetch(uri, "SELECT v FROM opc_migrations ORDER BY v")]


# Spelled out, not imported: a change to the stored format must fail these tests.
PATCH_TYPE = "opc:zstd-patch:msgpack"
FULL_TYPE = "opc:zstd:msgpack"


def versioned_checkpoint(checkpoint_id: str, value: Any, version: str) -> Checkpoint:
    return new_checkpoint(checkpoint_id, {"m": value}, {"m": version})


async def stored_forms(uri: str, thread: str) -> list[tuple[str, str, str | None]]:
    """``(version, type, base version)`` of each stored value of ``thread``."""
    return [(v, t, base) for _, _, v, t, base in await blob_rows(uri, thread)]


async def listing_index_valid(db: str) -> bool | None:
    """Whether the listing index is valid; None when it does not exist."""
    rows = await fetch(
        db,
        """SELECT i.indisvalid FROM pg_index i
           WHERE i.indexrelid = to_regclass('opc_checkpoints_root_latest')""",
    )
    return rows[0][0] if rows else None


def run_opc(
    *args: str,
    env: dict[str, str] | None = None,
    module: str = "open_postgres_checkpointer",
    timeout: float = 60,
) -> subprocess.CompletedProcess[str]:
    """Run ``python -m {module}`` as a real CLI subprocess."""
    args, env = _schema_mode.cli(args, env)
    return subprocess.run(  # noqa: S603 -- fixed sys.executable + test arguments
        [sys.executable, "-m", module, *args],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=timeout,
    )


def exit_code_in_fork(child: Callable[[], object]) -> int:
    """The exit code of a forked child that calls ``child``: 0 once that returns, 3 if it
    raises, and a negative SIGALRM if it hangs."""
    with warnings.catch_warnings():
        # Python 3.12+ warns that forking a process with threads may deadlock the child
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:  # the child: never return into pytest
        code = 3
        try:
            signal.alarm(10)  # its default action kills the child
            child()
            code = 0
        except BaseException:
            traceback.print_exc()
        finally:
            os._exit(code)
    _, status = os.waitpid(pid, 0)
    return os.waitstatus_to_exitcode(status)
