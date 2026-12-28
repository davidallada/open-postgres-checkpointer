# Design notes

Technical deep dives backing the architecture in [Architecture](../architecture.md) and the
decision records in [Decisions](../adr/README.md).

## Notes

| Note | What it covers |
|---|---|
| [Write ordering without a lock](write-ordering.md) | Why LangGraph's per-run ordering lets the saver do without the saver-wide lock upstream's async saver held up to 3.2.0 |
| [Patch placement](patch-placement.md) | Where patch bytes and side rows live ([ADR-0008](../adr/0008-patch-placement.md)) |
| [Patch write and read paths](patch-write-path.md) | Patch wire format, zstd parameters, base cache, and `rehydrate` |
| [Second-writer fence and thread expiry](fence-and-expiry.md) | Optimistic concurrency token (`opc_thread_head`) and idle-thread sweeper |
| [Thread listing](thread-listing.md) | `alist_threads` pagination, metadata filter, and partial index rationale |
| [1.7.0 against LangGraph's saver 3.3.0](results-1-7-0.md) | The current figures: disk, latency, throughput and CPU on every workload |
| [Core-set benchmark results](core-set-results.md) | The same workloads before the first release, against 3.2.0, with fleet and retention |
| [Cold-pool `put` planning cost](put-planning-cold-pools.md) | Why a fresh pool pays Postgres planning time on `DeltaChannel` puts |
| [Concurrent `put` profile](concurrent-put-profile.md) | Where time is spent under 8-thread concurrency on one event loop |
| [Optimization backlog](optimization-backlog.md) | Flagged performance/allocation candidates, items to confirm, and ruled-out ideas |
| [`DeltaChannel` turn profile at K=1](delta-history-turn-profile.md) | Where a `DeltaChannel` chat turn's time goes per saver call, the delta walk's hashed seed probe and its fix, and pending-write compression on that graph |
| [The already-claimed `aput_writes` arm](claimed-writes-arm.md) | What a fenced write costs once its run holds the claim, on the parallel-`Send` case, and the options if it ever matters |
| [Soak under an agent workload](soak-2026-12-13.md) | Three hours of a tool-calling agent graph: memory, `stats()`, growth, `ext` reads, `opc-calibrate`, and the parked items it triggers |
| [Against upstream 3.3.0](upstream-3-3-0.md) | What is left of our lead under concurrency now that upstream's async saver takes no lock on a pool |
| [What a `DeltaChannel` turn costs over upstream 3.3.0](delta-concurrency-cost.md) | Where the client CPU behind the missed `DeltaChannel` concurrency bar goes, which changes win it back, and their price |
| [Query plan audit](query-plan-audit.md) | Every statement through the plan cache on many-thread and one-thread data, the per-step key probe fix, and what is left for #88 |

## Labels on numbers

Numbers in these notes state their provenance:

- **`measured`** — produced by a test or benchmark harness cited in the text.
- **`inferred`** — reasoned from code, documentation, or partial measurements.
- **`claimed`** — stated without local measurement.
