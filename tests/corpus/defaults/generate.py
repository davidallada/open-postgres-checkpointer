"""Regenerate rows.jsonl: the exact rows a default-configured saver wrote before
``PatchConfig`` existed (AGENTS.md: "Defaults stay byte-identical").

:func:`drive` puts one deterministic thread through ``aput`` and ``aput_writes``: fixed
checkpoint ids and ``ts``, ``get_next_version``'s tie-breaker drawn from a seeded
``random.Random``, and values sized so ``min_compress_bytes`` (256), ``min_patch_bytes``
(1024) and ``patch_fraction`` (0.25) each decide some rows: plain values, compressed full
copies, patches, a rewrite that rebases to a full copy, and plain and compressed pending
writes. :func:`dump` returns every row of ``checkpoint_migrations``, ``checkpoints``,
``checkpoint_blobs``, ``checkpoint_writes`` and every ``opc_*`` table, ``type`` and blob
bytes exact; only the server clock's ``touched_at`` and ``since`` are blanked.
tests/integration/test_stored_format.py drives HEAD's saver the same way, with no
``patch_config``, and asserts it writes exactly these rows.

The rows must come from the saver before the knob, never from the branch under test.
rows.jsonl was generated from origin/main at ce9fbfc (merge-base 3dfd351 has the same
write path), from the repository root inside the dev container:

    mkdir -p build/main-src
    git archive ce9fbfc src/open_postgres_checkpointer | tar -x -C build/main-src
    PYTHONPATH=build/main-src/src uv run python -m tests.corpus.defaults.generate ce9fbfc

It refuses to run on this checkout's own ``src/``, and records the commit it was given and
the package path it imported in provenance.json. It overwrites rows.jsonl: regenerate only
for a deliberate change to the default rows, from the code that defines the old default.
"""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import random
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row
from testcontainers.community.postgres import PostgresContainer

import open_postgres_checkpointer
from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, aio

from ..generate import _jsonline, _server_version

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig

_THIS_DIR = Path(__file__).resolve().parent
THREAD = "pin-defaults"
_WORDS = [f"w{n:03d}" for n in range(500)]
# server-clock columns: the only values normalized
_CLOCK_COLUMNS = frozenset({"touched_at", "since"})


def _entries(seed: int, count: int) -> list[str]:
    rng = random.Random(seed)
    return [" ".join(rng.choices(_WORDS, k=18)) for _ in range(count)]


async def drive(saver: AsyncOpenPostgresCheckpointer) -> None:
    """Write the thread: 24 checkpoints and two pending writes after each."""
    grown = _entries(1, 24)
    rewritten = _entries(2, 24)
    written = _entries(3, 24)
    config: RunnableConfig = {
        "configurable": {"thread_id": THREAD, "checkpoint_ns": ""}
    }
    versions: dict[str, str] = {}
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(aio, "random", random.Random(0))
        for step in range(1, 25):
            # grows one ~95 B entry a step (plain, then full copies, then patches past
            # 1 KiB); step 16 rewrites every entry, too big a patch, so a full copy
            messages = (rewritten if step >= 16 else grown)[:step]
            values = {"messages": messages, "small": {"step": step}}
            for channel in values:
                versions[channel] = saver.get_next_version(versions.get(channel), None)
            cp = empty_checkpoint()
            cp["id"] = f"1ef00000-0000-6000-8000-{step:012d}"
            cp["ts"] = "2026-01-01T00:00:00+00:00"
            cp["channel_values"] = values
            cp["channel_versions"] = dict(versions)
            config = await saver.aput(
                config,
                cp,
                {"source": "loop", "step": step, "parents": {}},
                dict(versions),
            )
            await saver.aput_writes(
                config,
                [("messages", written[: 6 + step % 4]), ("flag", step)],
                f"task-{step:03d}",
            )


async def dump(uri: str) -> list[str]:
    """Every row of the four upstream tables and every ``opc_*`` table, as sorted lines."""
    async with (
        await AsyncConnection.connect(uri, autocommit=True) as conn,
        conn.cursor(row_factory=dict_row) as cur,
    ):
        await cur.execute(
            """SELECT tablename FROM pg_tables WHERE schemaname = 'public'
               AND (tablename LIKE 'checkpoint%' OR tablename LIKE 'opc\\_%')
               ORDER BY 1"""
        )
        tables = [str(r["tablename"]) for r in await cur.fetchall()]
        lines: list[str] = []
        for table in tables:
            await cur.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(table)))
            rows = [
                {k: "<clock>" if k in _CLOCK_COLUMNS else v for k, v in r.items()}
                for r in await cur.fetchall()
            ]
            lines.extend(sorted(_jsonline(table, row) for row in rows))
        return lines


async def main() -> None:
    commit = sys.argv[1]
    package = Path(open_postgres_checkpointer.__file__).resolve()
    if package.is_relative_to(_THIS_DIR.parents[2] / "src"):
        msg = f"imported this checkout's own package ({package}); see the docstring"
        raise SystemExit(msg)
    with PostgresContainer("postgres:16") as pg:
        uri = pg.get_connection_url(driver=None)
        async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
            await saver.setup()
            await drive(saver)
        lines = await dump(uri)
        provenance = {
            "source_commit": commit,
            "source_package": str(package.parent.relative_to(Path.cwd())),
            "open_postgres_checkpointer": open_postgres_checkpointer.__version__,
            "langgraph_checkpoint": importlib.metadata.version("langgraph-checkpoint"),
            "psycopg": importlib.metadata.version("psycopg"),
            "postgres_server": await _server_version(uri),
            "generated_utc": datetime.now(UTC).isoformat(),
            "generator": "tests/corpus/defaults/generate.py",
        }
    (_THIS_DIR / "rows.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    with (_THIS_DIR / "provenance.json").open("w", encoding="utf-8") as fh:
        json.dump(provenance, fh, indent=2, sort_keys=True)
        fh.write("\n")
    print(f"wrote {len(lines)} rows from {package.parent}", flush=True)  # noqa: T201 — CLI progress


if __name__ == "__main__":
    asyncio.run(main())
