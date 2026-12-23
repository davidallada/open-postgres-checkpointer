# Open Postgres Checkpointer

A drop-in LangGraph PostgreSQL checkpointer that stores changed channel values as small zstd-prefix
patches on upstream's own tables — with lock-free connection pooling, concurrent-run fencing,
`DeltaChannel` pruning, thread listing, and idle-thread expiry.

**Status:** stable since `1.0.0`; see the [Quickstart](quickstart.md) to install it.

## Why switch from `langgraph-checkpoint-postgres`?

- **4.0×–12.5× less disk with zero graph changes:** Instead of rewriting every growing channel (like
  `messages`) in full at every step (O(N²)), values ≥ 1 KiB are stored as flat zstd-prefix
  patches against an earlier full copy — **6.9× smaller** on a 400-step chat and **10.1× smaller**
  on a 5,000-step thread.
- **No saver-wide lock, async or sync:** Every operation checks out its own pooled autocommit
  connection. Upstream's async saver does so on a pool since 3.3.0; its sync saver, and an
  async one from `from_conn_string` (a single connection), still hold one lock. Against 3.2.0, which locked both: **1.5×–1.7×** higher turns/sec at 8–32 threads, and
  **3.9×** lower tail latency when a 50 MB thread runs beside small threads.
  Against 3.3.0 on a pool there is no such lead: **0.78×–1.02×** the turns/sec
  ([measurements](design/upstream-3-3-0.md)).
- **Optimistic concurrent-run fencing:** Two overlapping runs on the same `thread_id` cannot
  silently fork history — the losing writer writes nothing and raises `ThreadConflictError`.
- **Production lifecycle primitives:** Thinning (`keep_last=N`), `aprune` that actually works on
  `DeltaChannel` threads, `adelete_for_runs`, `acopy_thread`, idle-thread expiry
  (`asweep_expired`), and indexed metadata-filtered thread listing (`alist_threads`).
- **Adopt in place, roll back online:** Reads every row upstream's saver wrote with no data
  migration, supports zero-downtime rolling deploys (`full_copies_only=True`), and rolls back to
  plain upstream rows in resumable batches with `rehydrate`.

## Start here

- **[Why & How It Works](how-it-works.md)** — upstream's weaknesses, diagrams of how checkpoints
  grow across turns, how our solution fixes each problem, and a deep dive into the optimizations.
- **[Quickstart](quickstart.md)** — install and basic async/sync usage.
- **[Adopting the saver](adoption.md)** — rolling rollout, behavioural differences, storage format,
  advisory locks, and supported versions.
- **[Rolling back](rollback.md)** — online `rehydrate` and dropping `opc_*` tables.
- **[Architecture](architecture.md)** — concise technical reference, [Diagrams](diagrams/README.md),
  [Design notes](design/README.md), and [Decisions](adr/README.md).
- **[API Reference](api-reference.md)** — auto-generated from docstrings.

## Source

The source lives at
[davidallada/open-postgres-checkpointer](https://github.com/davidallada/open-postgres-checkpointer).
