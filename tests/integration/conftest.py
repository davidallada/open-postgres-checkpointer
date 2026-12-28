# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Fixtures for testcontainers-based integration tests.

Opt-in: tests here are marked ``@pytest.mark.integration`` and deselected from the
default run. Execute with ``pytest -m integration`` (requires a Docker daemon).
``testcontainers`` is imported lazily inside the fixture so the default run does
not require it installed.
"""

from __future__ import annotations

import base64
import json
import os
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Annotated, Any, TypedDict, TypeVar

import pytest
import pytest_asyncio
from langchain_core.messages import AIMessage, AnyMessage
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.conformance import validate
from langgraph.checkpoint.conformance.capabilities import Capability
from langgraph.checkpoint.conformance.initializer import checkpointer_test
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph, add_messages
from langgraph.graph.message import _messages_delta_reducer
from langgraph.types import interrupt
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.aio import HEAD_TOKEN_KEY

from ..corpus._rows import CORPUS
from . import _schema_mode

if TYPE_CHECKING:
    import asyncio
    from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator
    from pathlib import Path

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        BaseCheckpointSaver,
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
        CheckpointTuple,
    )
    from langgraph.types import StateSnapshot
    from testcontainers.community.postgres import PostgresContainer

_Read = TypeVar("_Read", "CheckpointTuple", "StateSnapshot")


def without_token(read: _Read) -> _Read:
    """``read`` without the fence's token in its configs: the one way our reads differ
    from upstream's on purpose (docs/design/fence-and-expiry.md §2.2)."""

    def strip(config: RunnableConfig | None) -> RunnableConfig | None:
        if config is None:
            return None
        configurable = config.get("configurable", {})
        return {
            **config,
            "configurable": {
                k: v for k, v in configurable.items() if k != HEAD_TOKEN_KEY
            },
        }

    return read._replace(
        config=strip(read.config), parent_config=strip(read.parent_config)
    )


@pytest.fixture(scope="session", autouse=_schema_mode.ON)
def schema_mode() -> Iterator[None]:
    """Run every test with ``schema=`` on, when ``OPC_TEST_SCHEMA=1`` asks for it."""
    yield from _schema_mode.patched()


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[PostgresContainer]:
    """Start a throwaway PostgreSQL container once per session.

    The server major comes from ``OPC_POSTGRES_VERSION`` (default ``16``, upstream's
    default); ``.github/workflows/pg-version-matrix.yml`` sets it per cell.
    """
    # The top-level `testcontainers.postgres` module is deprecated, and
    # `filterwarnings = ["error"]` turns its DeprecationWarning into a failure.
    from testcontainers.community.postgres import PostgresContainer

    version = os.environ.get("OPC_POSTGRES_VERSION", "16")
    # fsync=off: each test drops its database, which makes the server write everything to disk,
    # and nothing here outlives a crash. Not synchronous_commit=off, which changes plans.
    with PostgresContainer(f"postgres:{version}").with_command(
        ["-c", "fsync=off", *_schema_mode.SERVER_ARGS]
    ) as pg:
        yield pg


@pytest.fixture(scope="session")
def postgres_uri(postgres_container: PostgresContainer) -> str:
    """A psycopg URI for the session's PostgreSQL container."""
    return postgres_container.get_connection_url(driver=None)


class Statements:
    """Every statement a saver sends, as how many rows each returned: one entry in
    ``rowcounts`` per statement. :func:`counted_saver` installs it."""

    def __init__(self) -> None:
        self.rowcounts: list[int] = []

    def cursor_class(self) -> type[AsyncCursor[Any]]:
        rowcounts = self.rowcounts

        class Counting(AsyncCursor[Any]):
            async def execute(self, *args: Any, **kwargs: Any) -> Any:
                result = await super().execute(*args, **kwargs)
                rowcounts.append(self.rowcount)
                return result

        return Counting


@asynccontextmanager
async def saver_with_cursor(
    uri: str, cursor: type[AsyncCursor[Any]], *, pool_size: int = 4
) -> AsyncGenerator[AsyncOpenPostgresCheckpointer]:
    """Our saver, patches on, on its own autocommit pool of ``pool_size`` connections that
    send every statement through ``cursor``."""

    async def configure(conn: AsyncConnection[Any]) -> None:
        conn.cursor_factory = cursor

    pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
        uri,
        min_size=pool_size,
        kwargs={"autocommit": True},
        configure=configure,
        open=False,
    )
    async with pool, AsyncOpenPostgresCheckpointer(pool) as saver:
        yield saver


@asynccontextmanager
async def counted_saver(
    uri: str,
) -> AsyncGenerator[tuple[AsyncOpenPostgresCheckpointer, Statements]]:
    """Our saver, patches on, whose statements are counted from its first call after the
    one-time head check."""
    statements = Statements()
    async with saver_with_cursor(uri, statements.cursor_class()) as saver:
        await saver.adelete_thread("warm-up")  # pays the one-time head check
        statements.rowcounts.clear()
        yield saver, statements


# `TranscriptChannel` is not supported (docs/compatibility.md). A saver that detects it
# fails the equality below until it is taken out of this set. By its value: conformance 0.0.2
# does not know it.
_UNSUPPORTED = frozenset({"transcript"})


async def assert_conformance(
    name: str,
    factory: Callable[[], AsyncIterator[BaseCheckpointSaver[Any]]],
    *,
    base_only: bool = False,
) -> None:
    """Upstream's conformance suite passes on the saver ``factory`` yields: only the base
    capabilities with ``base_only``, else every capability but ``_UNSUPPORTED``, each
    detected."""
    report = await validate(checkpointer_test(name=name)(factory))
    report.print_report()
    if base_only:
        assert report.passed_all_base()
        return
    # passed_all() skips a capability it did not detect: a lost override would pass
    detected = {c for c, r in report.results.items() if r.detected}
    assert detected == {c.value for c in Capability} - _UNSUPPORTED
    assert report.passed_all()


# ───────────────────── a database only upstream has written ─────────────────────

# corpus line kind -> the table its rows go to; other kinds (ledgers, recorded reads) are
# not rows to insert
_CORPUS_TABLES = {
    "checkpoint": "checkpoints",
    "blob": "checkpoint_blobs",
    "write": "checkpoint_writes",
    "patch": "opc_blob_patch",
    "head": "opc_thread_head",
}
# Upstream types this reducer's writes as `list[list[BaseMessage]]`, which strict mode
# rejects against DeltaChannel's `(Any, Sequence[Any]) -> Any`; tests/corpus/generate.py
# reloads it as Any for the same reason.
_MESSAGES_DELTA_REDUCER: Any = _messages_delta_reducer


class _Chat(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


class _DeltaChat(TypedDict):
    messages: Annotated[list[AnyMessage], DeltaChannel(_MESSAGES_DELTA_REDUCER)]


async def _reply(state: dict[str, Any]) -> dict[str, list[AIMessage]]:
    return {"messages": [AIMessage(content=f"reply-{len(state['messages'])}")]}


async def _ask(state: dict[str, Any]) -> None:
    interrupt({"question": "approve?"})


def _chat_graph(schema: type[Any]) -> Any:
    g: Any = StateGraph(schema)
    g.add_node("model", _reply)
    g.add_edge(START, "model")
    g.add_edge("model", END)
    return g


def _subgraph_graph() -> Any:
    g: Any = StateGraph(_Chat)
    g.add_node("child", _chat_graph(_Chat).compile())
    g.add_edge(START, "child")
    g.add_edge("child", END)
    return g


def _interrupt_graph() -> Any:
    g: Any = StateGraph(_Chat)
    g.add_node("ask", _ask)
    g.add_node("model", _reply)
    g.add_edge(START, "ask")
    g.add_edge("ask", "model")
    g.add_edge("model", END)
    return g


def own_history_graph(schema: type[Any]) -> Any:
    """A parent whose subgraph keeps one history per thread (``checkpointer=True``)."""
    g: Any = StateGraph(_Chat)
    g.add_node("child", _chat_graph(schema).compile(checkpointer=True))
    g.add_edge(START, "child")
    g.add_edge("child", END)
    return g


def _nothing(_state: dict[str, Any]) -> dict[str, Any]:
    return {}


def with_child(child: Any, *, schema: type[Any] = _Chat, **compile_args: Any) -> Any:
    """A graph whose second step calls the subgraph ``child``."""
    g: Any = StateGraph(schema)
    g.add_node("before", _nothing)
    g.add_node("child", child.compile(**compile_args))
    g.add_edge(START, "before")
    g.add_edge("before", "child")
    g.add_edge("child", END)
    return g


# thread_id -> (graph builder, turns to run); the interrupt thread stops at its interrupt
_GRAPH_THREADS: dict[str, tuple[Any, int]] = {
    "seed-plain": (_chat_graph(_Chat), 5),
    "seed-delta": (_chat_graph(_DeltaChat), 5),
    "seed-subgraph": (_subgraph_graph(), 2),
    "seed-interrupt": (_interrupt_graph(), 1),
}


def checkpoint_key(t: CheckpointTuple) -> tuple[str, str, str]:
    """``(thread_id, checkpoint_ns, checkpoint_id)``: where ``t`` sits in the tables."""
    conf = t.config.get("configurable", {})
    return conf["thread_id"], conf["checkpoint_ns"], conf["checkpoint_id"]


async def insert_corpus_rows(conn: AsyncConnection[Any], path: Path) -> None:
    """Insert the table rows of corpus file ``path`` (``tests/corpus/``), row for row."""
    for line in path.read_text(encoding="utf-8").splitlines():
        row: dict[str, Any] = json.loads(line)
        table = _CORPUS_TABLES.get(row.pop("kind"))
        if table is None:
            continue
        if "blob_b64" in row:
            row["blob"] = base64.b64decode(row.pop("blob_b64"))
        for column in ("checkpoint", "metadata"):
            if column in row:
                row[column] = Jsonb(row[column])
        await conn.execute(
            sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                sql.Identifier(table),
                sql.SQL(", ").join(map(sql.Identifier, row)),
                sql.SQL(", ").join(sql.Placeholder() * len(row)),
            ),
            list(row.values()),
        )


@dataclass(frozen=True)
class UpstreamWrittenDb:
    """A database only upstream's ``AsyncPostgresSaver`` wrote, and what upstream read back.

    ``checkpoints`` is every checkpoint in the database as upstream's ``alist(None)``
    returned it, keyed by :func:`checkpoint_key`. ``states`` maps
    each graph-driven thread to its uncompiled graph and the graph's own ``aget_state``:
    a ``DeltaChannel`` value is absent from the raw tuple and only the graph rebuilds
    it, so a reader is compared on both.
    """

    uri: str
    checkpoints: dict[tuple[str, str, str], CheckpointTuple]
    states: dict[str, tuple[Any, StateSnapshot]]


@asynccontextmanager
async def _new_database(
    postgres_uri: str, prefix: str, template: str = "template1"
) -> AsyncGenerator[str]:
    """A new database on the session's server, a copy of ``template`` (by default
    Postgres's own, so empty); dropped on exit. Yields its URI."""
    name = f"{prefix}_{uuid.uuid4().hex[:12]}"
    async with await AsyncConnection.connect(postgres_uri, autocommit=True) as admin:
        await admin.execute(
            sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
                sql.Identifier(name), sql.Identifier(template)
            )
        )
        try:
            uri = make_conninfo(postgres_uri, dbname=name)
            await _schema_mode.prepare(uri)
            yield uri
        finally:
            await admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture
async def fresh_db(postgres_uri: str) -> AsyncIterator[str]:
    """The URI of a fresh, empty database (no tables), dropped after the test."""
    async with _new_database(postgres_uri, "fresh") as uri:
        yield uri


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def migrated_template(postgres_uri: str) -> AsyncIterator[str]:
    """The name of a database our ``setup()`` migrated once per session. Only ever cloned
    (:func:`db`): Postgres refuses to copy a database that has a session open."""
    async with _new_database(postgres_uri, "migrated_template") as uri:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
            await saver.setup()
        name = conninfo_to_dict(uri)["dbname"]
        assert isinstance(name, str)
        yield name


@pytest.fixture
async def db(postgres_uri: str, migrated_template: str) -> AsyncIterator[str]:
    """The URI of a test's own migrated database, a copy of :func:`migrated_template`,
    dropped after the test. Not :func:`fresh_db`."""
    async with _new_database(postgres_uri, "db", migrated_template) as uri:
        yield uri


@pytest.fixture(params=[False, True], ids=["patches", "full-copies"])
def full_copies(request: Any) -> bool:
    """Run the test with patches on, then in full-copies mode."""
    return request.param


@pytest.fixture
async def saver(
    db: str, full_copies: bool
) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    """Our saver on ``db``, once per ``full_copies`` mode."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=full_copies
    ) as saver:
        yield saver


@pytest.fixture
async def ours(db: str) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    """Our saver on ``db``, patches on."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        yield saver


@pytest.fixture
async def ours_full(db: str) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    """Our saver on ``db`` in full-copies mode: it writes only rows upstream reads."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=True
    ) as saver:
        yield saver


@pytest.fixture
async def upstream(db: str) -> AsyncIterator[AsyncPostgresSaver]:
    """Upstream's saver on ``db``, as ``from_conn_string`` builds it."""
    async with AsyncPostgresSaver.from_conn_string(db) as saver:
        yield saver


class Racing(AsyncOpenPostgresCheckpointer):
    """Once ``go`` is set to a fresh event and ``reads`` to an empty set, holds each run's
    fenced writes (``aput`` and ``aput_writes``) until those of two reads are held: a run
    reads the thread before its first write, so both runs have read before either writes.
    Reads are counted, not writes, because one run sends several writes at once."""

    go: asyncio.Event | None = None
    reads: set[str]

    async def _hold_for_race(self, config: RunnableConfig) -> None:
        if self.go is not None and not self.go.is_set():
            # the token's last part is the id its read minted, shared by the run's writes
            token = config.get("configurable", {})[HEAD_TOKEN_KEY]
            self.reads.add(json.loads(token)[3])
            if len(self.reads) == 2:
                self.go.set()
            await self.go.wait()

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        await self._hold_for_race(config)
        return await super().aput(config, checkpoint, metadata, new_versions)

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Any,
        task_id: str,
        task_path: str = "",
    ) -> None:
        await self._hold_for_race(config)
        await super().aput_writes(config, writes, task_id, task_path)


@pytest.fixture
async def racing(db: str) -> AsyncIterator[Racing]:
    async with Racing.from_conn_string(db) as saver:
        yield saver


@pytest.fixture
async def fresh_reader(db: str) -> AsyncIterator[AsyncOpenPostgresCheckpointer]:
    """A second saver on the same database that holds no base in memory."""
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        yield saver


@pytest.fixture(params=["upstream", "ours"])
async def upstream_or_ours(
    fresh_db: str, request: Any
) -> AsyncIterator[BaseCheckpointSaver[Any]]:
    """Upstream's saver, then ours, each set up on ``fresh_db``."""
    kind = (
        AsyncPostgresSaver
        if request.param == "upstream"
        else AsyncOpenPostgresCheckpointer
    )
    async with kind.from_conn_string(fresh_db) as saver:
        await saver.setup()
        yield saver


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def upstream_written_template(
    postgres_uri: str,
) -> AsyncIterator[UpstreamWrittenDb]:
    """A database written only by upstream: its own migrations, real graphs, the corpus.

    Upstream's ``AsyncPostgresSaver.setup()`` runs its own migration list; then real graphs
    write a plain-state thread, a ``DeltaChannel`` thread, a subgraph thread (its own
    ``checkpoint_ns``) and a thread left at an interrupt (an ``__interrupt__`` pending
    write); then the committed upstream-written corpus is inserted row for row. The
    expected values are upstream's own reads of that database, which our saver must
    return unchanged (``docs/compatibility.md``).

    Built once per session and only ever cloned (:func:`upstream_written_db`): no test
    connects to it, because Postgres refuses to copy a database that has a session open.
    """
    async with _new_database(postgres_uri, "upstream_template") as uri:
        async with AsyncPostgresSaver.from_conn_string(uri) as saver:
            await saver.setup()
            states: dict[str, tuple[Any, StateSnapshot]] = {}
            for thread, (builder, turns) in _GRAPH_THREADS.items():
                app = builder.compile(checkpointer=saver)
                config = {"configurable": {"thread_id": thread}}
                for turn in range(turns):
                    await app.ainvoke(
                        {"messages": [{"role": "user", "content": f"turn-{turn}"}]},
                        config,
                    )
                states[thread] = (builder, await app.aget_state(config))
            # the committed corpus (tests/corpus/*.jsonl), inserted row for row; setup()
            # recorded the same migration versions
            async with await AsyncConnection.connect(uri, autocommit=True) as conn:
                for path in sorted(CORPUS.glob("*.jsonl")):
                    await insert_corpus_rows(conn, path)
            checkpoints = {checkpoint_key(t): t async for t in saver.alist(None)}
        yield UpstreamWrittenDb(uri, checkpoints, states)


@pytest.fixture
async def upstream_written_db(
    postgres_uri: str, upstream_written_template: UpstreamWrittenDb
) -> AsyncIterator[UpstreamWrittenDb]:
    """A test's own copy of :func:`upstream_written_template`, dropped after the test."""
    template = conninfo_to_dict(upstream_written_template.uri)["dbname"]
    assert isinstance(template, str)
    async with _new_database(postgres_uri, "upstream", template) as uri:
        yield replace(upstream_written_template, uri=uri)
