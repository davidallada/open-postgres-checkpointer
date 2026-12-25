# ADR-0050 — In-place compaction of existing upstream history (`opc compact`)

- **Status:** Proposed (one point later amended: a thread that times out or deadlocks no longer ends the run, by [ADR-0087](0087-bulk-commands-go-on-past-a-thread.md))
- **Date:** 2026-12-16
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Adopting `open-postgres-checkpointer` on an existing `langgraph-checkpoint-postgres` database needs no data migration ([compatibility.md](../compatibility.md)), so rows written before adoption stay in `checkpoint_blobs` and `checkpoint_writes` in upstream's plain format. Only rows the saver writes afterwards are compressed or patched. Operators adopting a large database want to shrink that history online, without replaying graphs, stalling live traffic or breaking rollback by `rehydrate`.

Whatever rewrites those rows must keep every base invariant while live savers run: the one-hop patch chain, the `opc_patching_off` switch, the fence and claims on `opc_thread_head` ([ADR-0047](0047-fence-aput-writes.md)), untouched internal `__*` channels, and reversibility by `rehydrate`.

## Decision

We ship an opt-in module `open_postgres_checkpointer.compact` (`compact`, `compact_sync`, `CompactReport`, `DEFAULT_BATCH_BYTES`), run as `opc compact` or `opc-compact`, that rewrites plain rows as **compressed full copies only** (`opc:zstd:*`). It never writes a patch, never inserts into `opc_blob_patch`, and never writes `opc_thread_head` except to seed a missing row. Base saver code is not edited; its statements are compact-only additions to `_sql.py`.

- **Compress only.** Each plain, non-internal blob or pending write at least `min_compress_bytes` long is encoded with `_patch.encode(typ, raw, None, …)`, the same call a live write makes without a base, and is rewritten only when compression makes it smaller. A compressed full copy decodes on its own, so a running saver reading the row before or after the rewrite gets the same value, and a live patch whose base is rewritten still finds a full copy.
- **Per-thread locking and head seeding.** Each batch runs in one transaction that takes `FOR UPDATE SKIP LOCKED` on the thread's `opc_thread_head` row, so compaction serialises with `adelete_thread` (which waits for the batch), sweep and other compactions (which skip the thread), and a locked thread is skipped (`threads_skipped_locked`). It only takes the lock: `seq`, `head_id`, `touched_at` and the claim columns stay as they were. An upstream-only thread written after `setup()` has no head row ([ADR-0020](0020-head-rows-for-upstream-threads.md)); compaction seeds `(thread_id, max(root checkpoint_id), seq=0)` as migration 6 does, under a short `lock_timeout`, and rolls the seed back when the batch rewrites nothing.
- **`opc_patching_off` guard.** Compaction refuses with `CheckpointerError` when `opc_patching_off` holds a row, checks again at the start of every write transaction, and each write statement refuses on its own inside the same snapshot. Every `UPDATE` also requires `type = old_type`, so a row changed since it was read is left alone.
- **Bounded, resumable, dry-runnable.** Candidate threads are paged by one statement of loose index scans over both tables' primary keys. Within a thread, keyset scans read keys, types and lengths first; payloads are fetched, encoded off the event loop and committed in chunks bounded by `batch_bytes` (default 64 MiB). Already-`opc:` rows are skipped, so a rerun resumes. `max_threads` bounds a pass and reports `has_more` and `last_thread_id`, passed back as `after_thread`. `dry_run=True` runs in `SET TRANSACTION READ ONLY` without locks or the `opc_patching_off` refusal, and on a quiet database reports the counts a real run would. A thread found locked after some of its batches committed counts as compacted, and `last_thread_id` moves past it; a later run without `after_thread` finishes it.

## Alternatives considered

- **Also write patches against earlier full copies** — rejected. A patch is only safe against a base that no running saver can hold an older copy of. The first version of this change patched history and bumped `opc_thread_head.seq` to fence stale readers. Review found that a warm saver's forward `aput` that the fence admits can still patch against a cached version compaction had just turned into a patch, leaving a two-hop chain whose head no longer decodes, and that the `seq` bump refused every ordinary run's first `aput_writes` after compaction ([review](https://github.com/davidallada/open-postgres-checkpointer/pull/114#issuecomment-7778083329)). Making it safe means changing the base write path, against [AGENTS.md](https://github.com/davidallada/open-postgres-checkpointer/blob/main/AGENTS.md)'s base-first rule. Compression alone takes most of the space, and new writes are patched by the saver as usual.
- **Compact lazily during `aget_tuple` or `aput`** — rejected: writes during reads and adds latency and code to the base path.
- **Bulk rewrite without per-thread locking** — rejected: races `adelete_thread` and sweep on active threads.
- **Re-encode `opc:` rows or internal `__*` channels** — rejected: breaks idempotent reruns and rewrites LangGraph's internal plumbing.

## Consequences

- Operators can shrink pre-adoption history online, in bounded memory and passes, and roll it back with `rehydrate` (each rewritten row counts as a full copy in its report).
- Live savers' `aput` and `aput_writes` are never fenced or refused; they wait for the head-row lock of the batch in flight, and their caches stay valid because no value changes.
- `aprune(strategy="keep_latest")` and `adelete_for_runs` take no head-row lock and run on a REPEATABLE READ snapshot, so a batch compaction commits on a thread they are pruning makes them fail with `SerializationFailure`, as a second prune would. Retrying is safe, as their docstrings say.
- History compacted this way is larger than if it had been patched; the saver's own patching still applies to everything written after adoption.
- In-place `UPDATE` leaves dead tuples in `checkpoint_blobs` and `checkpoint_writes`; `VACUUM` (or `VACUUM FULL` / `pg_repack`) returns the space.

## References

- Issue #110, [compatibility.md](../compatibility.md), [adoption.md](../adoption.md)
- [ADR-0010](0010-rollback-disk.md), [ADR-0020](0020-head-rows-for-upstream-threads.md), [ADR-0021](0021-rehydrate-keeps-head-rows.md), [ADR-0036](0036-compressed-pending-writes.md), [ADR-0045](0045-configurable-patch-thresholds-and-calibration.md), [ADR-0047](0047-fence-aput-writes.md)
