# Open Postgres Checkpointer

A drop-in LangGraph PostgreSQL checkpointer that stores changed channel values as small zstd-prefix
patches on upstream's own tables — with concurrent-run fencing,
`DeltaChannel` pruning, thread listing, and idle-thread expiry.

**Status:** stable since `1.0.0`; see the [Quickstart](quickstart.md) to install it.

## Why switch from `langgraph-checkpoint-postgres`?

- **3×–26× less disk for growing threads, with zero graph changes:** Instead of rewriting every growing channel (like
  `messages`) in full at every step (O(N²)), values ≥ 1 KiB are stored as flat zstd-prefix
  patches against an earlier full copy — **9.7× smaller** on a 400-turn chat and **26× smaller**
  on a 5,000-step thread ([measurements against 3.3.0](design/results-1-7-0.md)).
- **No saver-wide lock, async or sync:** Every operation takes its own pooled connection. Upstream
  3.3.0's sync saver still holds one lock (ours does **1.41×** its turns/sec with 8 threads at once),
  and so does its async saver on a single connection, which is what `from_conn_string` opens. On a
  pool its async saver takes none since 3.2.1. There we are level on a plain graph (**0.98×** its
  turns/sec at 8 and 32 threads) and slower on a `DeltaChannel` graph (**0.85×**).
- **Optimistic concurrent-run fencing:** Two overlapping runs on the same `thread_id` cannot
  silently fork history — the losing writer writes nothing and raises `ThreadConflictError`. The
  exception is [a new thread's first turn](adoption.md#behaviour-that-differs-from-upstreams-saver).
- **Production lifecycle primitives:** Thinning (`keep_last=N`), `aprune` that actually works on
  `DeltaChannel` threads, `adelete_for_runs`, `acopy_thread`, idle-thread expiry
  (`asweep_expired`), and indexed metadata-filtered thread listing (`alist_threads`).
- **Adopt in place, roll back online:** Reads every row upstream's saver wrote with no data
  migration, supports zero-downtime rolling deploys (`full_copies_only=True`), and rolls back to
  plain upstream rows in resumable batches with `rehydrate`.

## Start here

- **[When you need this saver, and when not](when-to-use.md)** — a comparison with LangGraph's own saver, and
  of plain channels, `DeltaChannel` and `TranscriptChannel`.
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
