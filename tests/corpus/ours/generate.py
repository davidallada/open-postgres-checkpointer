"""Regenerate the corpus of rows this saver wrote (tests/corpus/ours/*.jsonl).

Stands up a throwaway PostgreSQL 16, drives real graphs through
:class:`AsyncOpenPostgresCheckpointer`, and dumps, per scenario thread, both migration
ledgers and every row in ``checkpoints``, ``checkpoint_blobs``, ``checkpoint_writes``,
``opc_blob_patch`` and ``opc_thread_head`` -- the format tests/corpus/generate.py writes
for upstream's rows, with the two side tables added. Then a fresh saver (holding no
bases) reads each thread back, and the reads are appended to the file serialized by
``JsonPlusSerializer``: ``read`` lines (``alist`` of the thread, in order) and
``delta_history`` lines (``aget_delta_channel_history`` of ``messages`` at each of those
checkpoints). tests/integration/test_stored_format.py asserts the saver at HEAD reads the
rows back to exactly those values.

Run from the repository root: ``uv run python -m tests.corpus.ours.generate`` (needs a
Docker daemon). It writes only the scenarios whose ``.jsonl`` does not exist yet and adds
their entries to provenance.json; a file already written is frozen (see this directory's
README), so with every file present it exits without starting a container.
"""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from testcontainers.community.postgres import PostgresContainer

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, __version__

from ...integration.conftest import (
    _Chat,
    _chat_graph,
    _DeltaChat,
    _subgraph_graph,
)
from ..generate import (
    _LEDGERS,
    _TABLES,
    _dump,
    _jsonline,
    _server_version,
)

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

_THIS_DIR = Path(__file__).resolve().parent
_SERDE = JsonPlusSerializer()

# scenario file -> its one thread and description, and (graph builder, turns to run)
_SCENARIOS: list[tuple[str, list[tuple[str, str]], Any]] = [
    (
        "chat",
        [("ours-chat", "plain add_messages chat: full copies, patches, writes")],
        (_chat_graph(_Chat), 8),
    ),
    (
        "delta",
        [("ours-delta", "DeltaChannel chat: compressed deltas, no messages blob")],
        (_chat_graph(_DeltaChat), 6),
    ),
    (
        "subgraph",
        [("ours-subgraph", "a compiled subgraph node: its own checkpoint_ns")],
        (_subgraph_graph(), 3),
    ),
]
_OUR_LEDGERS = [*_LEDGERS, ("opc_migration", "opc_migrations")]
_OUR_TABLES = [*_TABLES, ("patch", "opc_blob_patch"), ("head", "opc_thread_head")]


def _turn(turn: int) -> dict[str, Any]:
    # 400 B per user message: large enough that values are compressed and patched
    return {"messages": [{"role": "user", "content": f"turn-{turn} " + "x" * 400}]}


async def _reads(saver: AsyncOpenPostgresCheckpointer, thread: str) -> list[str]:
    config: RunnableConfig = {"configurable": {"thread_id": thread}}
    tuples = [t async for t in saver.alist(config)]
    lines: list[str] = []
    for n, t in enumerate(tuples):
        typ, raw = _SERDE.dumps_typed(list(t))
        lines.append(
            _jsonline("read", {"thread_id": thread, "n": n, "type": typ, "value": raw})
        )
    for n, t in enumerate(tuples):
        history = await saver.aget_delta_channel_history(
            config=t.config, channels=["messages"]
        )
        typ, raw = _SERDE.dumps_typed(history)
        lines.append(
            _jsonline(
                "delta_history",
                {"thread_id": thread, "n": n, "type": typ, "value": raw},
            )
        )
    return lines


async def main() -> None:
    todo = [s for s in _SCENARIOS if not (_THIS_DIR / f"{s[0]}.jsonl").exists()]
    if not todo:
        msg = f"every scenario's .jsonl already exists in {_THIS_DIR}; they are frozen"
        raise SystemExit(msg)
    with PostgresContainer("postgres:16") as pg:
        uri = pg.get_connection_url(driver=None)
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
            await saver.setup()
            for scenario, threads, (builder, turns) in todo:
                print(f"generating {scenario} …", flush=True)  # noqa: T201 — CLI progress
                app = builder.compile(checkpointer=saver)
                for thread, _ in threads:
                    config: RunnableConfig = {"configurable": {"thread_id": thread}}
                    for turn in range(turns):
                        await app.ainvoke(_turn(turn), config)

        files = await _dump(uri, todo, _OUR_LEDGERS, _OUR_TABLES)
        # a fresh saver: the reads come from the stored rows alone, not a writer's bases
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as reader:
            for scenario, threads, _ in todo:
                for thread, _ in threads:
                    files[scenario] += "\n".join(await _reads(reader, thread)) + "\n"

        versions = {
            "open_postgres_checkpointer": __version__,
            "langgraph_checkpoint": importlib.metadata.version("langgraph-checkpoint"),
            "langgraph": importlib.metadata.version("langgraph"),
            "langchain_core": importlib.metadata.version("langchain-core"),
            "psycopg": importlib.metadata.version("psycopg"),
            "postgres_server": await _server_version(uri),
            "generated_utc": datetime.now(UTC).isoformat(),
            "generator": "tests/corpus/ours/generate.py",
        }
        # merge: the frozen scenarios keep the record of what wrote them
        path = _THIS_DIR / "provenance.json"
        provenance: dict[str, Any] = (
            json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        )
        scenarios: dict[str, Any] = provenance.setdefault("scenarios", {})
        for scenario, threads, _ in todo:
            scenarios[scenario] = [
                {"thread": t, "desc": d, **versions} for t, d in threads
            ]
        with path.open("w", encoding="utf-8") as fh:
            json.dump(provenance, fh, indent=2, sort_keys=True)
            fh.write("\n")
        print(f"wrote {path}", flush=True)  # noqa: T201 — CLI progress
        for scenario, content in files.items():
            target = _THIS_DIR / f"{scenario}.jsonl"
            with target.open("x", encoding="utf-8") as fh:  # never overwrite
                fh.write(content)
            print(f"wrote {target} ({len(content)} bytes)", flush=True)  # noqa: T201 — CLI progress


if __name__ == "__main__":
    asyncio.run(main())
