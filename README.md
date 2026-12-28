# Open Postgres Checkpointer

[![CI](https://github.com/davidallada/open-postgres-checkpointer/actions/workflows/ci.yml/badge.svg)](https://github.com/davidallada/open-postgres-checkpointer/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/open-postgres-checkpointer)](https://pypi.org/project/open-postgres-checkpointer/)
[![Python 3.11–3.14](https://img.shields.io/pypi/pyversions/open-postgres-checkpointer)](https://pypi.org/project/open-postgres-checkpointer/)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://github.com/davidallada/open-postgres-checkpointer/blob/main/LICENSE)
[![Typed](https://img.shields.io/badge/typing-typed-blue.svg)](https://typing.python.org/en/latest/spec/distributing.html#packaging-type-information)
[![Docs](https://img.shields.io/badge/docs-mkdocs-blue.svg)](https://davidallada.github.io/open-postgres-checkpointer/)

**A drop-in LangGraph PostgreSQL checkpointer on upstream's own tables — with 3×–26× less disk for growing threads on plain graphs, a fence against two runs forking one thread, and production thread & retention primitives.**

[Documentation](https://davidallada.github.io/open-postgres-checkpointer/) · [Why & How It Works](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/how-it-works.md) · [Do You Need It?](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/when-to-use.md) · [Quickstart](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/quickstart.md) · [Benchmarks](#benchmarks) · [Changelog](https://github.com/davidallada/open-postgres-checkpointer/blob/main/CHANGELOG.md)

> **Status:** stable since `1.0.0`. Tested against upstream's `langgraph-checkpoint-conformance` suite. Please report bugs or edge cases in [GitHub Issues](https://github.com/davidallada/open-postgres-checkpointer/issues).

---

## What only this saver does

Compared with LangGraph's own saver, `langgraph-checkpoint-postgres` 3.3.0. That one is enough for many applications: see [when you need this saver, and when not](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/when-to-use.md).

1. **3×–26× less disk for growing threads, without a change to your graph.** LangGraph's saver writes a message list, or any other value, whole at every step that changes it. This one stores the change, as a compressed patch against an earlier full copy. A chat of 100 / 400 turns takes **3.1× / 9.7×** less disk, a thread of 5,000 steps **26×** less, and agent threads that grow to 1 / 3 / 10 MB take **3.7× / 7.0× / 14.1×** less, with saves in 0.42× / 0.25× / 0.13× the time ([measurements](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/design/results-1-7-0.md)).
2. **Two runs cannot silently fork a thread.** When two runs overlap on one `thread_id` (a double click, a webhook sent twice, a worker timeout), LangGraph's saver keeps both. Here the run that comes second writes nothing and gets a `ThreadConflictError`. A thread's first turn has nothing to read yet, so [a second run that starts before it has ended is not always caught](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md#behaviour-that-differs-from-upstreams-saver).
3. **Retention that works, on `DeltaChannel` threads too.** LangGraph's saver can delete a thread, or keep only its latest checkpoint if it has no `DeltaChannel`. This one also keeps the last N checkpoints (`keep_last=N`), deletes by age, by run or by metadata, and removes idle threads while others run.
4. **Threads as a whole.** List them by metadata, copy or fork one, export and import it, and delete or copy one in [the same transaction](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md#on-a-connection-you-hold) as your own rows.
5. **Tools to look inside.** `opc status` checks a database, `opc usage` finds what holds the disk, `opc verify` reads every stored value back, and `opc calibrate` shows on your own data what this saver would save, before you switch.
6. **A way in and a way back.** It runs on LangGraph's four tables and reads every row that LangGraph's saver wrote, with no data migration. [`opc-rehydrate`](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/rollback.md) turns everything back into rows that LangGraph's saver reads, while the application runs. Until then LangGraph's saver refuses the changed threads with an error.

**Where LangGraph's saver is faster:** on a `DeltaChannel` graph, which already stores little more than each step's new messages. There a save takes 0.3–1.6 ms longer with ours, and with 8 or 32 threads at once one saver does 0.85× the turns/s.

### Under the hood

- **Single-statement atomic writes, no saver-wide lock** — Each call takes its own pooled connection, and the fence check, blobs, patches, checkpoint and head update go in **one atomic SQL statement** with binary `bytea[]` arrays; upstream pipelines one statement per blob or write. What that means for speed depends on the upstream saver you compare with ([measurements against 3.3.0](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/design/results-1-7-0.md)):
  - **Sync saver:** upstream's `PostgresSaver` holds one lock, on a pool too. Ours does **1.41×** its turns/s with 8 threads at once.
  - **Async saver on one connection**, which is what upstream's `from_conn_string` opens: upstream holds one lock. Ours, on a pool of 8, does **1.98× / 1.86×** the turns/s of its pipeline mode at 8 / 32 threads.
  - **Async saver on a pool:** upstream takes no lock since 3.2.1. On a plain graph we are level (**0.98×** its turns/s at 8 and at 32 threads). On a `DeltaChannel` graph we are slower (**0.85×**).
- **Off-event-loop codec & deduplicated reads** — The base saver's checkpoint serialization, zstd compression, patching, and decoding run on a dedicated codec thread per saver, and on a second one for conversations of 1 MiB or more, so small ones do not wait for them ([ADR-0101](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/0101-large-conversations-have-a-codec-thread-of-their-own.md)). There is no event-loop blocking and no thread-pool allocator fragmentation. Pending writes serialize on the event loop at any size and compress there up to 64 KiB (never hopping in `full_copies_only` mode; [ADR-0049](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/0049-small-pending-writes-on-the-event-loop.md)). `alist` deduplicates shared blobs **once per page**, warm `aget_tuple` skips base-blob wire fetches via an LRU `BaseCache`, and `DeltaChannel` history walks the real parent chain.

### Side-by-side vs. upstream (`langgraph-checkpoint-postgres` 3.3.0)

| Capability | `langgraph-checkpoint-postgres` | `open-postgres-checkpointer` |
|---|---|---|
| **Disk on plain graphs** | O(N²) full rewrites every step | **3×–26× smaller** for growing threads via flat zstd-prefix patches (no graph changes) |
| **Pending writes** | Stored uncompressed | zstd-compressed ≥ 256 B when smaller |
| **Concurrency, async saver on a pool** | No saver-wide lock since 3.2.1 (one `asyncio.Lock` up to 3.2.0) | No saver-wide lock (at 8 / 32 concurrent threads 0.98× / 0.98× the turns/s on a plain graph, 0.85× / 0.85× on a `DeltaChannel` graph) |
| **Concurrency, sync saver** | One `threading.Lock` per saver, on a pool too | No saver-wide lock; calls from many threads share the pool (**1.41×** the turns/s at 8 threads) |
| **Write path** | One statement per blob or write, plus the checkpoint, in one atomic pipeline | **One atomic statement** with binary `bytea[]` arrays + dedicated codec thread |
| **Read path** | Re-fetches unchanged blobs per row in `alist` | Deduplicated `alist` per page + wire-skip `BaseCache` |
| **Racing writers on one thread** | Silently forks history | **Optimistic fence** raises `ThreadConflictError` (once the thread's first turn has ended) |
| **Retention & pruning** | Deletes a thread, or keeps its latest checkpoint; refuses the latter on `DeltaChannel` threads | `aprune` / `prune` works on `DeltaChannel`, plus `keep_last=N` thinning and `adelete_for_runs` |
| **Thread operations** | Manual SQL | Indexed `alist_threads` / `list_threads`, `acopy_thread`, `asweep_expired`, advisory-locked `setup()` |
| **Adoption & rollback** | — | Reads all upstream rows in place; `full_copies_only=True` rollout; online rollback via `opc-rehydrate` |

For turn-by-turn diagrams of how upstream stores checkpoints and how each optimization works, see **[Why & How It Works](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/how-it-works.md)**.

---

## Installation

```bash
pip install "open-postgres-checkpointer[binary]"
```

Or with [uv](https://docs.astral.sh/uv/):

```bash
uv add "open-postgres-checkpointer[binary]"
```

- `[binary]` installs psycopg's bundled `libpq`. If your environment already provides PostgreSQL's `libpq`, you can install bare `open-postgres-checkpointer` (or `[c]` for psycopg's C extension). Importing without a `libpq` backend raises `ImportError: no pq wrapper available`.

---

## Quickstart

### Async (recommended)

```python
from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

async with AsyncOpenPostgresCheckpointer.from_conn_string(DB_URI) as saver:
    await saver.setup()  # once, from one process
    graph = builder.compile(checkpointer=saver)
    result = await graph.ainvoke(inputs, {"configurable": {"thread_id": "t1"}})
```

To own the checkpointer pool's lifecycle yourself (for example in a FastAPI `lifespan` or across multiple savers), use `async with open_pool(DB_URI) as pool, AsyncOpenPostgresCheckpointer(pool) as saver:`; `open_pool` applies the same defaults (see [In a web service](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md#in-a-web-service)). Any `psycopg_pool.AsyncConnectionPool` configured with `kwargs={"autocommit": True}` works too. To change a thread and your own rows in one transaction, or to run a graph on a connection you hold, use [`saver.on_connection(conn)`](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md#on-a-connection-you-hold). For a Postgres schema per tenant on one pool, pass [`schema="tenant_a"`](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md#a-schema-for-each-tenant). Upstream's single-connection and `pipe` constructors are [not supported](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/compatibility.md#constructors).

### Sync

For code without an event loop of its own, `OpenPostgresCheckpointer` provides the same behavior over a private background loop thread:

```python
from open_postgres_checkpointer import OpenPostgresCheckpointer

with OpenPostgresCheckpointer.from_conn_string(DB_URI) as saver:
    saver.setup()  # once, from one process
    graph = builder.compile(checkpointer=saver)
    result = graph.invoke(inputs, {"configurable": {"thread_id": "t1"}})
```

---

## Production Primitives

### List threads (indexed, metadata-filtered, cursor-paged)

```python
from open_postgres_checkpointer import alist_threads

page = [t async for t in alist_threads(saver, filter={"user_id": "u1"}, limit=20)]
next_page = [
    t
    async for t in alist_threads(
        saver, filter={"user_id": "u1"}, before=page[-1].config, limit=20
    )
]
```

*(Sync callers use `list_threads(saver, ...)`.)*

### Retention, thinning, and idle-thread expiry

```python
from datetime import timedelta

# Thin history: keep the last 10 checkpoints per namespace + each run's final checkpoint
await saver.aprune(["t1", "t2"], keep_last=10)

# Delete threads idle for more than 30 days (safe alongside live runs)
report = await saver.asweep_expired(timedelta(days=30), max_threads=100)

# Remove checkpoints belonging to specific runs, or clone a thread for branching/replay
await saver.adelete_for_runs(["run-123"])
await saver.acopy_thread("t1", "t1-fork")
```

### Optimistic concurrency fence

Every read mints a lightweight generation token carried through LangGraph's `configurable` dict. If two runs race on a thread whose first turn has ended, the stale writer is refused with `ThreadConflictError` instead of silently overwriting or forking history:

```python
from open_postgres_checkpointer import ThreadConflictError

try:
    await graph.ainvoke(inputs, config)
except ThreadConflictError:
    # Reload latest state or surface a conflict to the caller
    ...
```

---

## How Patch Storage Works

Changed channel values ≥ 1 KiB are compressed as a **flat zstd-prefix patch** against an earlier full copy (the *base*) stored in upstream's `checkpoint_blobs` table. Every base is a full copy — never a patch — so reads apply **at most one patch** regardless of thread length:

```text
checkpoint_blobs
  v1 (base)   ──► opc:zstd:msgpack         (compressed full copy + zstd checksum)
  v2 (patch)  ──► opc:zstd-patch:msgpack   (small delta against v1; 1 hop to decode)
  v3 (patch)  ──► opc:zstd-patch:msgpack   (small delta against v1; still 1 hop)
  vN (new)    ──► opc:zstd:msgpack         (new base once patches repeat its size)
```

- **Wire-skip warm reads:** An in-memory LRU `BaseCache` (64 MiB default) caches base bytes and `ZstdDict` prefixes so warm reads fetch neither a held base nor an unchanged large value again.
- **Database-enforced integrity:** A `DEFERRABLE INITIALLY DEFERRED` foreign key in `opc_blob_patch` prevents orphaned patches, and zstd content checksums verify every decoded frame.
- **Off the event loop:** The base saver's checkpoint serialization, compression, and decoding run on a dedicated codec thread per saver, and those of large conversations on a second one ([ADR-0101](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/0101-large-conversations-have-a-codec-thread-of-their-own.md)); pending writes serialize on the event loop at any size and compress there up to 64 KiB, never hopping in `full_copies_only` mode ([ADR-0049](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/0049-small-pending-writes-on-the-event-loop.md)).
- **Corpus-driven calibration:** Run `opc calibrate` (or `opc-calibrate`; read-only on either upstream or OPC databases, with optional `--thread-query` SQL filtering) to simulate your actual corpus and tune `PatchConfig` (`min_compress_bytes`, `min_patch_bytes`, `patch_fraction`) and `base_cache_bytes` ([Adopting the saver](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md#calibrating-configuration-from-existing-data)).

---

## Benchmarks

Measured on 2026-12-27 with the code of 1.7.0 against `langgraph-checkpoint-postgres` **3.3.0**: PostgreSQL 16, 8 pool connections per arm, on a Coder workspace with nothing else running. Disk is bytes above each arm's empty schema after `VACUUM`, including our side tables and indexes. Below 1× is less disk or less time than upstream:

| Workload | Disk | `put` p50 | `get_tuple` p50 |
|---|---|---|---|
| 400-turn chat, plain graph | **0.10×** (9.7× smaller) | **0.43×** | 0.80× |
| 400-turn chat, `DeltaChannel` graph | 0.94× | 1.38× | 0.84× |
| 5,000 steps of about 300 B, plain graph | **0.04×** (26× smaller) | 0.96× (p95 **0.35×**) | 0.86× |
| 5,000 steps of about 300 B, `DeltaChannel` graph | 0.68× | 1.13× (p95 1.00×) | 0.78× |
| Agent thread growing to 1 / 3 / 10 MB, plain graph | **0.27× / 0.14× / 0.07×** (3.7× / 7.0× / 14.1× smaller) | **0.42× / 0.25× / 0.13×** | **0.30× / 0.35× / 0.12×** |
| Agent thread growing to 1 / 3 / 10 MB, `DeltaChannel` graph | 0.94× / 0.86× / 0.78× | 1.78× / 1.29× / 1.28× | 1.77× / 1.76× / 2.14× |

| Threads at once on one saver | 1 | 8 | 32 |
|---|---|---|---|
| Turns/s, plain graph | 1.05× | 0.98× | 0.98× |
| Turns/s, `DeltaChannel` graph | 0.75× | 0.85× | 0.85× |

**On a `DeltaChannel` graph upstream is faster.** It writes only the new messages of a step there, so there is little left to save. Our `put` takes 0.3–1.6 ms longer, and on the agent threads our `get_tuple` takes 0.4–0.7 ms longer. A short thread also takes more disk with ours: 1.17–1.19× at 100 turns. The cells with 8 and 32 threads vary by up to 40 % from run to run. [All figures, with the runs they come from](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/design/results-1-7-0.md).

Reproduce locally with [benchmarks/README.md](https://github.com/davidallada/open-postgres-checkpointer/blob/main/benchmarks/README.md):

```bash
just bench-case smoke     # quick setup check
just bench-case four-arm  # 400-step chat + concurrent arms
just bench-case large     # 1 / 3 / 10 MB agent threads
```

---

## Safe Rollout & Rollback

1. **Adopt in place:** Open Postgres Checkpointer reads every row upstream wrote. Once a patch is stored on a thread, upstream's saver cannot read that thread and raises loudly rather than returning partial state.
2. **Zero-downtime rollout:** Deploy initially with `full_copies_only=True` while upstream replicas are still running, then enable patching once all replicas run this saver ([Adopting the saver](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md)).
3. **Online rollback & operational CLI:** Use the unified `opc` CLI (`opc setup`, `opc status`, `opc verify`, `opc digest`, `opc sweep --older-than 30d`, `opc archive`, `opc thin`, `opc prune`, `opc delete`, `opc threads`, `opc calibrate`, `opc usage`, `opc seed-heads`, `opc rehydrate`, `opc export`, `opc import`, `opc inspect`, or `python -m open_postgres_checkpointer`) for schema migrations, a readiness check, a check that every stored value decodes, a hash per thread to compare two databases by, scheduled idle-thread expiry, thinning and archiving, deleting checkpoints older than an age, deleting and listing threads, calibration, storage usage per thread, letting sweeps find threads upstream created, rollback, and moving a thread between databases ([Command-line operations](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md#command-line-operations)). `opc rehydrate` (or `opc-rehydrate`) rewrites every patch and compressed row back to plain upstream format in resumable, memory-bounded batches while savers keep running:

```bash
# Authenticate via PG* environment variables or .pgpass (avoids credentials in process args)
opc setup                        # idempotent schema migrations (e.g. init container)
opc sweep --older-than 30d       # delete threads idle >= 30d (e.g. CronJob)
opc rehydrate --dry-run          # estimate row counts and disk needed
opc rehydrate                    # or: opc-rehydrate / python -m open_postgres_checkpointer.rehydrate
```

An explicit libpq connection string argument is also accepted (`opc rehydrate "$DB_URI"`). See [Rolling back](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/rollback.md) for the full procedure and dropping our side tables.

---

## Supported Versions

| Component | Supported |
|---|---|
| **Python** | `3.11`, `3.12`, `3.13`, `3.14` (`compression.zstd` stdlib on 3.14+; `backports.zstd` before) |
| **PostgreSQL** | `15`, `16` (required weekly matrix); `17`, `18` tested weekly |
| **`langgraph-checkpoint`** | `>=4.3.1, <5` |
| **`langgraph-checkpoint-postgres` schema** | `3.2.0`, `3.3.0` (the same migrations, vendored; not a runtime dependency) |
| **`psycopg` / `psycopg-pool`** | `>=3.3.6` / `>=3.2` |

---

## Documentation

- **[Why & How It Works](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/how-it-works.md)** — turn-by-turn diagrams, patch design, and optimization breakdown
- **[Quickstart](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/quickstart.md)** — installation, async/sync usage, and thread listing
- **[Adopting the Saver](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adoption.md)** — rolling deploys, storage format, advisory locks, and known limits
- **[Rolling Back](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/rollback.md)** — `opc-rehydrate` and removing side tables
- **[Architecture](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/architecture.md)**, **[Compatibility Promise](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/compatibility.md)**, **[ADRs](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/README.md)**, and **[Design Notes](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/design/README.md)**

---

## Development

This project uses [uv](https://docs.astral.sh/uv/) and [just](https://just.systems/) (plus a [Dev Container](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/devcontainer.md)):

```bash
just install     # sync all dependency groups + install pre-commit hooks
just check       # lint, fmt-check, typecheck, and unit tests
just test-int    # integration + upstream conformance suite (needs Docker)
just docs        # strict MkDocs build
```

See [CONTRIBUTING.md](https://github.com/davidallada/open-postgres-checkpointer/blob/main/CONTRIBUTING.md), [CODE_OF_CONDUCT.md](https://github.com/davidallada/open-postgres-checkpointer/blob/main/CODE_OF_CONDUCT.md), and [SECURITY.md](https://github.com/davidallada/open-postgres-checkpointer/blob/main/SECURITY.md).

## License & Attribution

Licensed under the [Apache License, Version 2.0](https://github.com/davidallada/open-postgres-checkpointer/blob/main/LICENSE) — see [NOTICE](https://github.com/davidallada/open-postgres-checkpointer/blob/main/NOTICE) and [THIRD_PARTY_NOTICES.md](https://github.com/davidallada/open-postgres-checkpointer/blob/main/THIRD_PARTY_NOTICES.md) for attribution and vendored upstream schema migrations.

*PostgreSQL and Postgres are registered trademarks of the PostgreSQL Community Association of Canada (PGCAC). LangGraph and LangChain are trademarks of LangChain, Inc. Open Postgres Checkpointer is an independent open-source project and is not affiliated with, endorsed by, or sponsored by the PostgreSQL Global Development Group, PGCAC, or LangChain, Inc.*
