# pyright: reportPrivateUsage=false
"""Shared integration helpers: configs, hand-built checkpoints and message values; for the
lifecycle tests, a graph whose values patch, read-back snapshots that a lifecycle operation
must leave unchanged, row counts, and a barrier.

The graph keeps three large values: ``notes``, a plain list that grows each step (patched
against its last full copy), and two ``DeltaChannel`` lists that snapshot at different
steps, so a checkpoint replays one channel from an ancestor the other's walk never reaches.
"""

from __future__ import annotations

import asyncio
import functools
import operator
import random
import uuid
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Annotated, Any, LiteralString, TypedDict

from langchain_core.messages import AIMessage, AnyMessage, HumanMessage
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.graph import END, START, StateGraph, add_messages
from psycopg import AsyncConnection, AsyncCursor, sql

from .conftest import _MESSAGES_DELTA_REDUCER, saver_with_cursor

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        BaseCheckpointSaver,
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
    )
    from psycopg.abc import Query

    from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

#: Metadata for a hand-built checkpoint whose test is not about metadata.
META: CheckpointMetadata = {"source": "loop", "step": 1, "parents": {}}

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


def _log_reducer(state: list[str], writes: Sequence[list[str]]) -> list[str]:
    return [*state, *(line for w in writes for line in w)]


class _Big(TypedDict):
    messages: Annotated[
        list[AnyMessage], DeltaChannel(_MESSAGES_DELTA_REDUCER, snapshot_frequency=3)
    ]
    log: Annotated[list[str], DeltaChannel(_log_reducer, snapshot_frequency=5)]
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


@asynccontextmanager
async def paused_before(
    uri: str, statement: str
) -> AsyncGenerator[tuple[AsyncOpenPostgresCheckpointer, asyncio.Event, asyncio.Event]]:
    """A saver that, about to send ``statement``, sets the first event and waits for the
    second: a seam between two statements of one transaction, which a trigger cannot
    reach."""
    arrived, go = asyncio.Event(), asyncio.Event()

    class Pausing(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            if query is statement:
                arrived.set()
                await go.wait()
            return await super().execute(query, *args, **kwargs)

    async with saver_with_cursor(uri, Pausing) as saver:
        yield saver, arrived, go
