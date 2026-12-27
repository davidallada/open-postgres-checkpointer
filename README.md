# Open Postgres Checkpointer

[![CI](https://github.com/davidallada/open-postgres-checkpointer/actions/workflows/ci.yml/badge.svg)](https://github.com/davidallada/open-postgres-checkpointer/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/open-postgres-checkpointer)](https://pypi.org/project/open-postgres-checkpointer/)
[![Python 3.11–3.14](https://img.shields.io/pypi/pyversions/open-postgres-checkpointer)](https://pypi.org/project/open-postgres-checkpointer/)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://github.com/davidallada/open-postgres-checkpointer/blob/main/LICENSE)
[![Typed](https://img.shields.io/badge/typing-typed-blue.svg)](https://typing.python.org/en/latest/spec/distributing.html#packaging-type-information)
[![Docs](https://img.shields.io/badge/docs-mkdocs-blue.svg)](https://davidallada.github.io/open-postgres-checkpointer/)

**A drop-in LangGraph PostgreSQL checkpointer on upstream's own tables — with 4×–12.5× smaller disk on plain graphs, a fence against two runs forking one thread, and production thread & retention primitives.**

[Documentation](https://davidallada.github.io/open-postgres-checkpointer/) · [Why & How It Works](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/how-it-works.md) · [Quickstart](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/quickstart.md) · [Benchmarks](#benchmarks) · [Changelog](https://github.com/davidallada/open-postgres-checkpointer/blob/main/CHANGELOG.md)

> **Status:** stable since `1.0.0`. Tested against upstream's `langgraph-checkpoint-conformance` suite. Please report bugs or edge cases in [GitHub Issues](https://github.com/davidallada/open-postgres-checkpointer/issues).

---

## Top Improvements over `langgraph-checkpoint-postgres`

1. **4×–12.5× smaller disk with zero graph changes** — Upstream rewrites every changed channel value in full at every step (O(N²) disk and WAL growth). We store changed channel blobs ≥ 1 KiB as flat **zstd-prefix patches** against an earlier full copy (at most 1 hop to read, auto-rebased) and zstd-compress pending writes ≥ 256 B when smaller: **6.9× smaller** on 400-step chat and **4.0× / 5.7× / 12.5× smaller** on 1 / 3 / 10 MB plain agent threads.
2. **Single-statement atomic writes, no saver-wide lock** — Each call takes its own pooled connection, and the fence check, blobs, patches, checkpoint and head update go in **one atomic SQL statement** with binary `bytea[]` arrays; upstream pipelines one statement per blob or write. What that means for speed depends on the upstream saver you compare with ([measurements](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/design/upstream-3-3-0.md)):
   - **Sync saver:** upstream 3.3.0's `PostgresSaver` holds one lock, on a pool too. Ours does **1.47×** its turns/s with 8 threads at once.
   - **Async saver on one connection**, which is what upstream's `from_conn_string` opens: upstream 3.3.0 holds one lock. Ours, on a pool of 8, does **1.78× / 1.90×** the turns/s of its pipeline mode at 8 / 32 threads.
   - **Async saver on a pool:** upstream takes no lock since 3.2.1, and we have no lead: **0.99× / 1.03×** its turns/s at 8 / 32 threads on a plain graph, **0.97× / 0.87×** on a `DeltaChannel` graph. Up to 3.2.0 it held one lock, and ours did **1.74× / 1.82×** its turns/s on a plain graph and **1.34× / 1.16×** on a `DeltaChannel` graph.
3. **Optimistic concurrency fence (no silent thread forks)** — Two overlapping runs on the same `thread_id` (double-clicks, webhook retries, worker timeouts) silently fork history upstream. Here, every read embeds a generation token checked inside `put`; the stale writer writes nothing and raises `ThreadConflictError`. A thread's first turn has nothing to read yet, so [a second run that starts before it has ended is not always caught](docs/adoption.md#behaviour-that-differs-from-upstreams-saver).
4. **Production retention, `DeltaChannel` pruning, & thread operations** — Ships what upstream leaves to manual SQL: `aprune` / `prune` that **works on `DeltaChannel` threads** (upstream raises `NotImplementedError`), history thinning (`keep_last=N`), batched idle-thread expiry (`asweep_expired` / `sweep_expired`), run-scoped cleanup (`adelete_for_runs` / `delete_for_runs`), single-statement thread cloning (`acopy_thread` / `copy_thread`), indexed metadata-filtered thread listing (`alist_threads` / `list_threads`), and advisory-locked `setup()`.
5. **Off-event-loop codec & deduplicated reads** — The base saver's checkpoint serialization, zstd compression, patching, and decoding run on a dedicated codec thread per saver, and on a second one for conversations of 1 MiB or more, so small ones do not wait for them ([ADR-0101](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/0101-large-conversations-have-a-codec-thread-of-their-own.md)). There is no event-loop blocking and no thread-pool allocator fragmentation. Pending writes serialize on the event loop at any size and compress there up to 64 KiB (never hopping in `full_copies_only` mode; [ADR-0049](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/0049-small-pending-writes-on-the-event-loop.md)). `alist` deduplicates shared blobs **once per page**, warm `aget_tuple` skips base-blob wire fetches via an LRU `BaseCache`, and `DeltaChannel` history walks the real parent chain.
6. **Adopt in place, roll out safely, roll back online** — Implements `BaseCheckpointSaver` directly on upstream's existing four tables and reads every row upstream wrote with **no data migration**. Roll out with zero downtime via `full_copies_only=True`, fail loudly if upstream ever touches a patched thread, and roll back online in resumable, memory-bounded batches with `opc-rehydrate`.

### Side-by-side vs. upstream (`langgraph-checkpoint-postgres` 3.3.0)

The measured ratios are against 3.2.0 unless they name 3.3.0.

| Capability | `langgraph-checkpoint-postgres` | `open-postgres-checkpointer` |
|---|---|---|
| **Disk on plain graphs** | O(N²) full rewrites every step | **4.0×–12.5× smaller** via flat zstd-prefix patches (no graph changes) |
| **Pending writes** | Stored uncompressed | zstd-compressed ≥ 256 B when smaller |
| **Concurrency, async saver on a pool** | No saver-wide lock since 3.2.1 (one `asyncio.Lock` up to 3.2.0) | No saver-wide lock (at 8 / 32 concurrent threads **1.74× / 1.82×** the turns/s of 3.2.0 on a plain graph and **1.34× / 1.16×** on a `DeltaChannel` graph; of 3.3.0, 0.99× / 1.03× and 0.97× / 0.87×) |
| **Concurrency, sync saver** | One `threading.Lock` per saver, on a pool too | No saver-wide lock; calls from many threads share the pool (**1.47×** the turns/s of 3.3.0 at 8 threads) |
| **Write path** | One statement per blob or write, plus the checkpoint, in one atomic pipeline | **One atomic statement** with binary `bytea[]` arrays + dedicated codec thread |
| **Read path** | Re-fetches unchanged blobs per row in `alist` | Deduplicated `alist` per page + wire-skip `BaseCache` |
| **Racing writers on one thread** | Silently forks history | **Optimistic fence** raises `ThreadConflictError` (once the thread's first turn has ended) |
| **Retention & pruning** | Refuses `DeltaChannel` threads | `aprune` / `prune` works on `DeltaChannel`, plus `keep_last=N` thinning and `adelete_for_runs` |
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

Measured before the first release on an uncontended benchmark host with PostgreSQL 16 and 8 pool connections per arm. Disk is bytes above each arm's empty schema after `VACUUM`, including our side tables and indexes. Ratios are against upstream's `AsyncPostgresSaver` from `langgraph-checkpoint-postgres` **3.2.0**, which held one saver-wide lock; 3.2.1 dropped it on a pool, so the concurrent rows against 3.3.0 are separate:

| Workload | Disk vs. upstream | `put` p50 vs. upstream |
|---|---|---|
| 400-step chat, plain graph | **6.9× smaller** | **0.41×** |
| 400-step chat, `DeltaChannel` graph | **0.95×** | 0.97× |
| Agent thread growing to 1 / 3 / 10 MB, plain graph | **4.0× / 5.7× / 12.5× smaller** | **0.43× / 0.34× / 0.15×** |
| Agent thread growing to 1 / 3 / 10 MB, `DeltaChannel` graph | **1.06×** / 0.93× / 0.84× | **1.39× / 1.81× / 1.76×** *(cold pool)* |
| 8 / 32 concurrent threads, plain graph, against 3.2.0 | — | **0.45× / 0.47×** (**1.74× / 1.82×** turns/s) |
| 8 / 32 concurrent threads, `DeltaChannel` graph, against 3.2.0 | — | **0.43× / 0.81×** (**1.34× / 1.16×** turns/s) |
| 8 / 32 concurrent threads, plain graph, against **3.3.0** | — | 0.90× / 0.75× (0.99× / 1.03× turns/s) |
| 8 / 32 concurrent threads, `DeltaChannel` graph, against **3.3.0** | — | 0.79× / 0.66× (0.97× / 0.87× turns/s) |

The concurrent rows and the 400-step `DeltaChannel` row were measured on 2026-12-23 ([runs and tables](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/design/upstream-3-3-0.md)). The rows against 3.3.0 are from 2026-12-24 and include the changes after 1.5.1 ([ADR-0075](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/0075-delta-history-client-cpu.md)); 1.5.1 itself did 0.74×–0.93× on the same host. Our own concurrency bar asks for at least 1× the turns/s, and three of these four cells miss it.

> **Note on the cold-pool `DeltaChannel` cells:** Bold cells exceed the [acceptance bars](https://github.com/davidallada/open-postgres-checkpointer/blob/main/benchmarks/README.md#acceptance-bars) (`DeltaChannel` disk ≤ 1.05×, `put` p50 ≤ 1.25×) on a brand-new connection pool because the larger `put` statement (which also maintains `opc_thread_head` and the listing index) costs more to plan on first execution ([analysis](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/design/put-planning-cold-pools.md)). On a warm long-lived pool, the same `DeltaChannel` puts measure **0.72×–1.16×** upstream ([ADR-0030](https://github.com/davidallada/open-postgres-checkpointer/blob/main/docs/adr/0030-large-thread-put-bar-pool.md)).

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
