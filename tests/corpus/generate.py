"""Regenerate the upstream golden corpus (tests/corpus/*.jsonl).

Stand up a throwaway PostgreSQL 16 via testcontainers, drive real upstream
LangGraph checkpoints (``langgraph-checkpoint-postgres`` as installed) through the
seven shapes ``tests/corpus/README.md`` names, and dump the four upstream tables
(``checkpoints``, ``checkpoint_blobs``, ``checkpoint_writes``,
``checkpoint_migrations``) into one diffable JSON-lines file per scenario.

This file is *not* the deliverable — the committed ``*.jsonl`` dumps are. It is
kept so the corpus's provenance ("the graph that produced it") is reproducible:
a PR reviewer can re-run ``uv run python tests/corpus/generate.py`` and diff
against what is committed. Timestamps, generated UUIDs and version strings are
inside the bytes, so the corpus is a snapshot as-of a date, not a stable hash.

Run: ``uv run python tests/corpus/generate.py`` (needs a Docker daemon).

Typing note: langgraph's ``StateGraph`` generics are too lossy to type under
strict mode, so the graph builders are ``Any`` (the same convention the repo's
own integration tests use) while the state schemas and node functions carry
concrete types. Correctness is exercised by actually running this script — it
has run against a real Postgres 16 to produce the committed corpus.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import importlib.metadata
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, TypedDict, cast

from langchain_core.messages import AIMessage, BaseMessage, HumanMessage
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph, add_messages
from langgraph.graph.message import _messages_delta_reducer
from langgraph.types import Command, Send, interrupt
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row
from testcontainers.community.postgres import PostgresContainer

# Upstream types this reducer's write list as ``list[list[BaseMessage]]``, which
# strict mode rejects against ``DeltaChannel``'s ``(Any, Sequence[Any]) -> Any``
# contract. It is a selector, not an assertion about our corpus, so reload it as
# Any here (alias, not a cast call — ruff's cast-quoting rules contradict on Any).
_MESSAGES_DELTA_REDUCER: Any = _messages_delta_reducer

_THIS_DIR = Path(__file__).resolve().parent


def _cfg(thread: str) -> dict[str, Any]:
    return {"configurable": {"thread_id": thread, "checkpoint_ns": ""}}


async def _setup(uri: str) -> AsyncPostgresSaver:
    conn: AsyncConnection[Any] = await AsyncConnection.connect(
        uri,
        autocommit=True,
        prepare_threshold=0,
        row_factory=cast("Any", dict_row),  # psycopg types it sync; async accepts it
    )
    saver = AsyncPostgresSaver(conn)
    await saver.setup()
    return saver


# ─────────────────────────────────────────────── the seven shapes ──────────


class ChatState(TypedDict, total=False):
    messages: Annotated[list[BaseMessage], add_messages]


async def scenario_chat(saver: AsyncPostgresSaver) -> None:
    """A plain ``Annotated[list, add_messages]`` chat thread, 20 turns."""

    def model(state: ChatState) -> dict[str, list[AIMessage]]:
        n = len(state.get("messages") or [])
        return {"messages": [AIMessage(content=f"r{n}")]}

    g: Any = StateGraph(ChatState)
    g.add_node("model", model)
    g.add_edge(START, "model")
    g.add_edge("model", END)
    app: Any = g.compile(checkpointer=saver)
    c = _cfg("chat-01")
    for i in range(20):
        await app.ainvoke({"messages": [{"role": "user", "content": f"u{i}"}]}, c)


class HitlState(TypedDict, total=False):
    messages: Annotated[list[BaseMessage], add_messages]
    decision: str


async def scenario_update_state(saver: AsyncPostgresSaver) -> None:
    """A fork / ``update_state``: an interrupted thread resumed via update_state."""

    def ask(state: HitlState) -> dict[str, str] | None:
        if interrupt("need-approval"):
            return {"decision": "resumed"}
        return None

    def fin(state: HitlState) -> dict[str, list[AIMessage]]:
        return {"messages": [AIMessage(content="done")]}

    g: Any = StateGraph(HitlState)
    g.add_node("ask", ask)
    g.add_node("fin", fin)
    g.add_edge(START, "ask")
    g.add_edge("ask", "fin")
    g.add_edge("fin", END)
    app: Any = g.compile(checkpointer=saver)
    c = _cfg("update-01")
    await app.ainvoke({"messages": [{"role": "user", "content": "hi"}]}, c)
    await app.aupdate_state(c, {"decision": "approved"}, as_node="ask")
    await app.ainvoke(None, c)  # resume -> fin -> END


class PendingState(TypedDict, total=False):
    messages: Annotated[list[BaseMessage], add_messages]


async def scenario_pending_interrupt(saver: AsyncPostgresSaver) -> None:
    """Pending writes with the ``__interrupt__`` special channel."""

    def ask(state: PendingState) -> None:
        interrupt({"question": "pause-here"})

    def after(state: PendingState) -> dict[str, list[AIMessage]]:
        return {"messages": [AIMessage(content="resumed")]}

    g: Any = StateGraph(PendingState)
    g.add_node("ask", ask)
    g.add_node("after", after)
    g.add_edge(START, "ask")
    g.add_edge("ask", "after")
    g.add_edge("after", END)
    app: Any = g.compile(checkpointer=saver)
    await app.ainvoke(
        {"messages": [{"role": "user", "content": "go"}]}, _cfg("pending-interrupt-01")
    )


async def scenario_pending_error(saver: AsyncPostgresSaver) -> None:
    """Pending writes with the ``__error__`` special channel (a node raises)."""

    def boom(state: PendingState) -> None:
        raise ValueError("boom-from-node")

    g: Any = StateGraph(PendingState)
    g.add_node("boom", boom)
    g.add_edge(START, "boom")
    g.add_edge("boom", END)
    app: Any = g.compile(checkpointer=saver)
    # Expected: a node that raises persists an __error__ pending write.
    with contextlib.suppress(ValueError):
        await app.ainvoke({"messages": []}, _cfg("pending-error-01"))


class DeltaState(TypedDict):
    messages: Annotated[list[BaseMessage], DeltaChannel(_MESSAGES_DELTA_REDUCER)]


class DeltaSnapshotState(TypedDict):
    messages: Annotated[
        list[BaseMessage],
        DeltaChannel(_MESSAGES_DELTA_REDUCER, snapshot_frequency=1),
    ]


async def scenario_delta(saver: AsyncPostgresSaver) -> None:
    """A DeltaChannel thread: deltas in checkpoint_writes, no per-channel blob."""

    def model(state: dict[str, Any]) -> dict[str, list[AIMessage]]:
        return {
            "messages": [AIMessage(content=f"delta-reply-{len(state['messages'])}")]
        }

    def model_snapshot(state: dict[str, Any]) -> dict[str, list[AIMessage]]:
        return {
            "messages": [AIMessage(content=f"snapshot-reply-{len(state['messages'])}")]
        }

    g: Any = StateGraph(DeltaState)
    g.add_node("model", model)
    g.add_edge(START, "model")
    g.add_edge("model", END)
    app: Any = g.compile(checkpointer=saver)
    for i in range(6):
        await app.ainvoke(
            {"messages": [{"role": "user", "content": f"d-{i}"}]}, _cfg("delta-01")
        )

    # A second thread with snapshot_frequency=1: every step writes a
    # checkpoint_blobs `_DeltaSnapshot` row for the channel.
    g2: Any = StateGraph(DeltaSnapshotState)
    g2.add_node("model", model_snapshot)
    g2.add_edge(START, "model")
    g2.add_edge("model", END)
    app2: Any = g2.compile(checkpointer=saver)
    for i in range(4):
        await app2.ainvoke(
            {"messages": [{"role": "user", "content": f"s-{i}"}]}, _cfg("delta-02")
        )


class PregelOverall(TypedDict):
    results: Annotated[list[BaseMessage], add_messages]


class PregelWorker(TypedDict):
    subject: str
    results: Annotated[list[BaseMessage], add_messages]


async def scenario_pregel_tasks(saver: AsyncPostgresSaver) -> None:
    """Send fan-out: dynamic `Send` commands -> __pregel_tasks channel writes."""

    def wimpl(state: PregelWorker) -> dict[str, list[str]]:
        return {"results": [f"result-{state['subject']}"]}

    wg: Any = StateGraph(PregelWorker)
    wg.add_node("w", wimpl)
    wg.add_edge(START, "w")
    wg.add_edge("w", END)
    worker: Any = wg.compile()

    def dispatch(state: PregelOverall) -> Command[Any]:
        return Command(goto=[Send("worker", {"subject": f"job-{i}"}) for i in range(5)])

    g: Any = StateGraph(PregelOverall)
    g.add_node("dispatch", dispatch)
    g.add_node("worker", worker)
    g.add_edge(START, "dispatch")
    app: Any = g.compile(checkpointer=saver)
    await app.ainvoke({"results": []}, _cfg("pregel-tasks-01"))


class NonListState(TypedDict):
    profile: dict[str, Any]
    nested: dict[str, Any]


async def scenario_non_list(saver: AsyncPostgresSaver) -> None:
    """A non-list state (R-2): plain dict channels, written whole each step."""

    def upd(state: NonListState) -> dict[str, dict[str, Any]]:
        return {
            "profile": {"name": "alice", "tags": ["a", "b"]},
            "nested": {"outer": {"inner": {"x": 1, "y": [2, 3]}}},
        }

    g: Any = StateGraph(NonListState)
    g.add_node("upd", upd)
    g.add_edge(START, "upd")
    g.add_edge("upd", END)
    app: Any = g.compile(checkpointer=saver)
    for i in range(3):
        await app.ainvoke(
            {"profile": {"name": "alice", "n": i}, "nested": {}}, _cfg("non-list-01")
        )


async def scenario_toast(saver: AsyncPostgresSaver) -> None:
    """A value large enough to be TOASTed: bytea crosses the 2 KiB threshold."""

    def big(state: ChatState) -> dict[str, list[HumanMessage]]:
        # ~8 KiB body: far beyond Postgres' 2 KiB toast threshold, so the bytea is
        # compressed. One letter compresses to ~300 B, which stays in the row, not in
        # pg_toast (the corpus test asserts octet > 2 KiB).
        return {"messages": [HumanMessage(content="L" * (8 * 1024))]}

    g: Any = StateGraph(ChatState)
    g.add_node("big", big)
    g.add_edge(START, "big")
    g.add_edge("big", END)
    app: Any = g.compile(checkpointer=saver)
    await app.ainvoke({"messages": []}, _cfg("toast-01"))


# scenario-file -> (list of (thread_id, description))
_SCENARIOS: list[tuple[str, list[tuple[str, str]], Any]] = [
    (
        "chat",
        [("chat-01", "plain add_messages chat, 20 turns")],
        scenario_chat,
    ),
    (
        "update_state",
        [("update-01", "interrupt -> update_state(as_node) fork -> resume")],
        scenario_update_state,
    ),
    (
        "pending_writes",
        [
            ("pending-interrupt-01", "INTERRUPT special channel pending write"),
            ("pending-error-01", "ERROR special channel pending write"),
        ],
        scenario_pending_interrupt,
    ),
    (
        "deltachannel",
        [
            ("delta-01", "DeltaChannel, default cadence (no snapshot blobs)"),
            ("delta-02", "DeltaChannel with snapshot_frequency=1 (snapshot blobs)"),
        ],
        scenario_delta,
    ),
    (
        "pregel_tasks",
        [("pregel-tasks-01", "Send fan-out -> __pregel_tasks channel writes")],
        scenario_pregel_tasks,
    ),
    (
        "non_list_state",
        [("non-list-01", "dict channels, R-2 case")],
        scenario_non_list,
    ),
    (
        "toast_value",
        [("toast-01", "8 KiB message body -> TOASTed bytea")],
        scenario_toast,
    ),
]


def _stable_key(kind: str, row: dict[str, Any]) -> tuple[Any, ...]:
    if kind == "checkpoint":
        return (row["checkpoint_ns"], row["checkpoint_id"])
    if kind == "blob":
        return (row["checkpoint_ns"], row["channel"], row["version"])
    if kind == "write":
        return (
            row["checkpoint_ns"],
            row["checkpoint_id"],
            row["task_id"],
            row["idx"],
        )
    if kind == "patch":
        return (row["thread_id"], row["checkpoint_ns"], row["channel"], row["version"])
    if kind == "head":
        return (row["thread_id"],)
    raise AssertionError(f"unknown kind {kind}")


def _jsonline(kind: str, row: dict[str, Any]) -> str:
    body: dict[str, Any] = {"kind": kind}
    for k, v in row.items():
        if isinstance(v, (bytes, bytearray, memoryview)):
            # bytea -> base64 text; bucket name signals it
            body["blob_b64"] = base64.b64encode(cast("bytes", v)).decode("ascii")
        else:
            body[k] = v
    return json.dumps(body, sort_keys=True, default=str)


# (kind, table): ledgers are dumped whole into every file, tables per scenario thread
_LEDGERS = [("migration", "checkpoint_migrations")]
_TABLES = [
    ("checkpoint", "checkpoints"),
    ("blob", "checkpoint_blobs"),
    ("write", "checkpoint_writes"),
]


async def _dump(
    uri: str,
    scenarios: list[tuple[str, list[tuple[str, str]], Any]],
    ledgers: list[tuple[str, str]],
    tables: list[tuple[str, str]],
) -> dict[str, str]:
    """Return scenario-file -> content: each ledger whole, then each table's rows of the
    scenario's threads, in that order (tests/corpus/ours/generate.py adds its own)."""
    conn: AsyncConnection[Any] = await AsyncConnection.connect(
        uri, autocommit=True, row_factory=cast("Any", dict_row)
    )
    try:
        files: dict[str, str] = {}
        for scenario, _threads, _fn in scenarios:
            tids = [t for t, _ in _threads]

            got: dict[str, list[str]] = {}
            for kind, table_name in ledgers:
                cur = await conn.execute(
                    sql.SQL("SELECT * FROM {} ORDER BY v").format(
                        sql.Identifier(table_name)
                    )
                )
                got[kind] = [_jsonline(kind, dict(r)) for r in await cur.fetchall()]
            for kind, table_name in tables:
                in_clause = sql.SQL(", ").join([sql.Placeholder() for _ in tids])
                q = sql.SQL("SELECT * FROM {} WHERE thread_id IN ({})").format(
                    sql.Identifier(table_name), in_clause
                )
                cur = await conn.execute(q, tuple(tids))
                rows = sorted(await cur.fetchall(), key=lambda r: _stable_key(kind, r))
                got[kind] = [_jsonline(kind, dict(r)) for r in rows]

            files[scenario] = (
                "\n".join(line for kind, _ in [*ledgers, *tables] for line in got[kind])
                + "\n"
            )
        return files
    finally:
        await conn.close()


def write_provenance(path: Path, provenance: dict[str, Any]) -> None:
    """Write a corpus directory's ``provenance.json``."""
    with path.open("w", encoding="utf-8") as fh:
        json.dump(provenance, fh, indent=2, sort_keys=True)
        fh.write("\n")


async def main() -> None:

    with PostgresContainer("postgres:16") as pg:
        uri = pg.get_connection_url(driver=None)
        saver = await _setup(uri)
        for scenario, _threads, fn in _SCENARIOS:
            print(f"generating {scenario} …", flush=True)  # noqa: T201 — CLI progress
            if scenario == "pending_writes":
                await scenario_pending_interrupt(saver)
                await scenario_pending_error(saver)
            else:
                await fn(saver)
        await saver.conn.close()

        server = await _server_version(uri)
        provenance = {
            "upstream_checkpoint_postgres": importlib.metadata.version(
                "langgraph-checkpoint-postgres"
            ),
            "langgraph": importlib.metadata.version("langgraph"),
            "langchain_core": importlib.metadata.version("langchain-core"),
            "psycopg": importlib.metadata.version("psycopg"),
            "checkpoint_schema_envelope_v": await _envelope_version(uri),
            "postgres_server": server,
            "generated_utc": datetime.now(UTC).isoformat(),
            "generator": "tests/corpus/generate.py",
            "scenarios": {
                scenario: [{"thread": t, "desc": d} for t, d in _threads]
                for scenario, _threads, _fn in _SCENARIOS
            },
        }
        path = _THIS_DIR / "provenance.json"
        write_provenance(path, provenance)
        print(f"wrote {path}", flush=True)  # noqa: T201 — CLI progress

        files = await _dump(uri, _SCENARIOS, _LEDGERS, _TABLES)
        for scenario, content in files.items():
            target = _THIS_DIR / f"{scenario}.jsonl"
            with target.open("w", encoding="utf-8") as fh:
                fh.write(content)
            print(f"wrote {target} ({len(content)} bytes)", flush=True)  # noqa: T201 — CLI progress


async def _envelope_version(uri: str) -> int:
    """The one ``checkpoint.v`` that every row holds."""
    async with await AsyncConnection.connect(uri, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT DISTINCT (checkpoint ->> 'v')::int FROM checkpoints"
        )
        ((version,),) = await cur.fetchall()
        return int(version)


async def _server_version(uri: str) -> str:
    conn = await AsyncConnection.connect(uri, autocommit=True)
    try:
        cur = await conn.execute("SHOW server_version")
        r = await cur.fetchone()
        return str(r[0]) if r else "?"
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
