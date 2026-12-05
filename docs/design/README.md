# Design notes

Technical deep dives backing the architecture in [Architecture](../architecture.md) and the
decision records in [Decisions](../adr/README.md).

## Notes

| Note | What it covers |
|---|---|
| [Write ordering without a lock](write-ordering.md) | Why LangGraph's per-run ordering lets the saver drop upstream's global lock |
| [Patch placement](patch-placement.md) | Where patch bytes and side rows live ([ADR-0008](../adr/0008-patch-placement.md)) |
| [Patch write and read paths](patch-write-path.md) | Patch wire format, zstd parameters, base cache, and `rehydrate` |
| [Second-writer fence and thread expiry](fence-and-expiry.md) | Optimistic concurrency token (`opc_thread_head`) and idle-thread sweeper |
| [Thread listing](thread-listing.md) | `alist_threads` pagination, metadata filter, and partial index rationale |
| [Core-set benchmark results](core-set-results.md) | Measurements across chat, fleet, large-thread, retention, and subgraph workloads |
| [Cold-pool `put` planning cost](put-planning-cold-pools.md) | Why a fresh pool pays Postgres planning time on `DeltaChannel` puts |
| [Concurrent `put` profile](concurrent-put-profile.md) | Where time is spent under 8-thread concurrency on one event loop |
| [Optimization backlog](optimization-backlog.md) | Flagged performance/allocation candidates, items to confirm, and ruled-out ideas |

## Labels on numbers

Numbers in these notes state their provenance:

- **`measured`** — produced by a test or benchmark harness cited in the text.
- **`inferred`** — reasoned from code, documentation, or partial measurements.
- **`claimed`** — stated without local measurement.
