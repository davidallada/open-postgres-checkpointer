# Architecture

How the saver stores and reads checkpoints, and why. Decisions are recorded one per file in
[the decision records](adr/README.md); the promise to adopters is in
[compatibility.md](compatibility.md).

## 1. What it is, and why

A LangGraph checkpointer for Postgres that implements the `BaseCheckpointSaver` contract, runs on
the tables upstream's `langgraph-checkpoint-postgres` already created, and stores a changed value
as a small compressed patch against an earlier full copy instead of writing the whole value again.
It ships an async saver, a sync saver and a thread listing function
([ADR-0025](adr/0025-thread-listing-only.md)).

Upstream rewrites every changed value in full at every step, so a list that grows by one item per
step costs O(N²) bytes. The row on patch storage is from 2026-12-27, against upstream 3.3.0
([results](design/results-1-7-0.md)); the other two were measured before the first release. All with the
harnesses in `benchmarks/` on PostgreSQL 16:

| Approach | Disk against upstream | Write time | Needs a graph change |
|---|---|---|---|
| Compression in the serde | ~18% smaller | about equal | No |
| Upstream's `DeltaChannel` | ~18× smaller on append-only message graphs | faster on large lists | Yes, per channel; marked beta upstream |
| Patch storage (this saver) | 9.7× smaller on a 400-turn chat; 26× on 5,000 steps; 3.7× / 7.0× / 14.1× on 1 / 3 / 10 MB threads | 0.13×–0.43× (median), on 5,000 steps 0.96× (p95 0.35×) | No |

Patch storage is the only lever that is both large and automatic, and it applies to any value, not
only to channels that have a reducer, so it is on by default
([ADR-0037](adr/0037-patches-on-by-default.md)). A saver that only matched upstream's rows would tie
upstream on disk by construction.

## 2. Feature set

| Feature | Status |
|---|---|
| No saver-wide lock; a pooled connection per operation | Ships |
| One round trip per `put` and `put_writes`, safe to retry | Ships |
| `list` fetches each distinct stored value once | Ships |
| Delta-channel history by walking the real parent chain | Ships |
| Patch storage, the loud guard against upstream, `rehydrate` | Ships |
| Configurable patch thresholds (`PatchConfig`) and corpus calibration (`opc-calibrate`) | Ships |
| `copy_thread` | Ships |
| `prune` that works on `DeltaChannel` threads | Ships |
| Thinning retention: keep last N, keep the last checkpoint of each run | Ships |
| `delete_for_runs` | Ships |
| Second-writer fence | Ships |
| Thread expiry and a sweeper method the application calls | Ships |
| Expiry by metadata filter; thinning idle threads (`open_postgres_checkpointer.ext.asweep_thin`) | Ships ([ADR-0051](adr/0051-retention-by-metadata-and-thinning.md), [ADR-0104](adr/0104-dry-run-for-thin-and-prune.md)) |
| An expiry period of a thread's own (`open_postgres_checkpointer.ext.aset_expiry`) | Ships ([ADR-0106](adr/0106-a-thread-with-its-own-expiry-period.md)) |
| Head rows for threads upstream created after `setup()` (`open_postgres_checkpointer.ext.aseed_thread_heads`, `opc seed-heads`) | Ships ([ADR-0066](adr/0066-seed-thread-heads.md)) |
| Deleting every thread with matching metadata (`open_postgres_checkpointer.ext.adelete_threads_matching`) | Ships ([ADR-0073](adr/0073-delete-threads-by-metadata.md)) |
| Archiving idle threads before their deletion (`open_postgres_checkpointer.ext.aarchive_expired`) | Ships ([ADR-0065](adr/0065-archive-then-delete.md)) |
| Delete a thread's checkpoints older than an age (`open_postgres_checkpointer.ext.aprune_older_than`) | Ships ([ADR-0068](adr/0068-prune-by-age.md)) |
| Delete every thread's checkpoints older than an age (`open_postgres_checkpointer.ext.asweep_older_than`, `opc prune`) | Ships ([ADR-0070](adr/0070-sweep-by-age.md), [ADR-0104](adr/0104-dry-run-for-thin-and-prune.md)) |
| List threads with a metadata filter (`alist_threads`) | Ships |
| Threads waiting on an interrupt; status of given threads (`open_postgres_checkpointer.ext`: `alist_interrupted_threads`, `aget_thread_statuses`) | Ships ([ADR-0060](adr/0060-interrupt-inbox.md)) |
| Sync saver (`OpenPostgresCheckpointer`) | Ships |
| List a thread's checkpoints without their values (`open_postgres_checkpointer.ext.alist_checkpoints`) | Ships ([ADR-0061](adr/0061-checkpoint-timeline.md)) |
| What each node wrote, step by step, without the state (`open_postgres_checkpointer.ext.alist_steps`) | Ships ([ADR-0072](adr/0072-steps-without-state.md)) |
| History of one channel (`open_postgres_checkpointer.ext.aget_channel_history`) | Ships ([ADR-0034](adr/0034-channel-history-to-build.md), [ADR-0044](adr/0044-ext-module.md)) |
| Export and import of a thread as a stream, in memory that does not grow with it (`open_postgres_checkpointer.ext`: `aexport_thread_stream`, `aimport_thread_stream`) | Ships ([ADR-0052](adr/0052-streamed-export-bundle.md)) |
| A read-only check that every stored value decodes (`open_postgres_checkpointer.ext.averify`, `opc verify`) | Ships ([ADR-0056](adr/0056-verify-stored-values.md)) |
| A hash of everything a thread stores, to compare two databases (`open_postgres_checkpointer.ext.athread_digest`, `opc digest`) | Ships ([ADR-0071](adr/0071-thread-digest.md)) |
| Rows and stored bytes per thread and channel (`open_postgres_checkpointer.ext.aget_thread_usage`, `opc usage`) | Ships ([ADR-0058](adr/0058-thread-usage.md)) |
| Extended reads, thread forking, and portable export/import (`open_postgres_checkpointer.ext`: `aget_latest_tuples`, `aget_channel_values`, `aget_latest_channel_values`, `afork_thread`, `aexport_thread`, `aimport_thread`) | Ships ([ADR-0044](adr/0044-ext-module.md), [ADR-0054](adr/0054-fork-without-history.md)) |
| Checkpoint namespaces of a thread, and its branches (`open_postgres_checkpointer.ext`: `alist_namespaces`, `aget_branches`) | Ships ([ADR-0063](adr/0063-namespaces-and-branches.md)) |
| Database status, read-only (`open_postgres_checkpointer.ext.aget_status`, `opc status`) | Ships ([ADR-0057](adr/0057-database-status.md)) |
| The checkpoint a thread had at a given time (`open_postgres_checkpointer.ext.aget_checkpoint_at`) | Ships ([ADR-0064](adr/0064-checkpoint-at-a-time.md)) |
| Rewinding a thread to an earlier checkpoint, in place (`open_postgres_checkpointer.ext.arewind_thread`) | Ships ([ADR-0062](adr/0062-rewind-thread.md)) |
| Saves, deletes and copies on a connection the caller holds, also in its transaction (`saver.on_connection(conn)`) | Ships ([ADR-0102](adr/0102-a-saver-on-a-connection-the-caller-holds.md)) |
| The SQL of `setup()`, to apply with another tool (`opc setup --print-sql`) | Ships ([ADR-0103](adr/0103-print-the-setup-sql.md)) |
| Savers for several schemas on one pool, also through PgBouncer in transaction mode (`schema=`, `--schema`) | Ships ([ADR-0105](adr/0105-schema-setting.md)) |
| Messages of a thread, paged; channels changed between two checkpoints | Not shipped: recipes on `aget_state` / `aget_tuple` ([ADR-0044](adr/0044-ext-module.md), which keeps [ADR-0025](adr/0025-thread-listing-only.md)'s reasons) |

Out of scope: compression as a serde wrapper and `synchronous_commit = off`
([ADR-0038](adr/0038-deferred-serde-compression-async-commit.md)); element decomposition,
projection, run leases, a Redis relay and a blob cache ([ADR-0039](adr/0039-out-of-scope.md)).

## 3. Tables

- **Upstream's four tables, created by upstream's own migration list run verbatim** under
  upstream's version numbers (head is 9 in `langgraph-checkpoint-postgres` 3.2.0 and 3.3.0). At start-up the
  saver checks the recorded head and refuses a head it does not know.
- **Our tables**, tracked in a migration ledger of our own: `opc_blob_patch` (which stored value is
  a patch, and against which full copy), `opc_thread_head` (fence generation, head checkpoint,
  last-write time and own expiry period per thread) and `opc_patching_off` (the switch `rehydrate` sets).
- **Patches live in upstream's `checkpoint_blobs`** under the type tag `opc:zstd-patch:<type>`, and
  saver-compressed full copies under `opc:zstd:<type>`. The side table's foreign key to the base row
  is `DEFERRABLE INITIALLY DEFERRED`; an immediate key would make upstream's `delete_thread` fail on
  every thread that holds a patch ([ADR-0008](adr/0008-patch-placement.md)).
- **Our index on upstream's tables:** the partial index `opc_checkpoints_root_latest` on root
  checkpoints' `(checkpoint_id DESC, thread_id DESC)`, for thread listing
  ([ADR-0040](adr/0040-listing-index-tie-breaker.md), superseding
  [ADR-0029](adr/0029-listing-index.md)). There is no index on the run id in checkpoint metadata
  ([ADR-0016](adr/0016-no-run-id-index.md)), so `delete_for_runs` reads every checkpoint to find its
  threads.

## 4. Write path

1. A run starts with `get_tuple`, which has just loaded each channel's value. The saver keeps the
   bytes and version of the latest full copy per `(thread, namespace, channel)`, so the writes of
   that run find their base in memory.
2. On `put`, each changed channel of at least `min_patch_bytes` (default `MIN_PATCH_BYTES`,
   `1024`) is patched against its base. If the patch is at most `patch_fraction` (default
   `PATCH_FRACTION`, `0.25`) of the base's stored size, and the saver's count of what the patches on
   the base repeat is within that size ([ADR-0090](adr/0090-a-new-base-once-its-patches-repeat-its-size.md)), the
   patch is stored; otherwise a compressed full copy is stored and becomes the new base. Values under `min_compress_bytes` (default
   `MIN_COMPRESS_BYTES`, `256`) stay plain. All three thresholds are configurable via
   `PatchConfig` and can be calibrated against an existing database with `opc-calibrate`
   ([ADR-0045](adr/0045-configurable-patch-thresholds-and-calibration.md)). So is the zstd level of
   full copies, `3` by default ([ADR-0053](adr/0053-full-copy-compression-level.md)).
3. One statement, array parameters, `ON CONFLICT`. A retried `put` is a no-op.
4. On the base saver's paths, serializing, compressing, patching and decoding run on one thread per
   saver, never on the event loop. Conversations of 1 MiB or more have a second one, so the small ones
   do not wait for them ([ADR-0101](adr/0101-large-conversations-have-a-codec-thread-of-their-own.md)). Bulk `ext/` reads decode on a worker thread instead
   (how-it-works §4.5). `aput_writes` serializes on the event loop and
   compresses a small call's writes there too ([ADR-0049](adr/0049-small-pending-writes-on-the-event-loop.md)),
   and a `DeltaChannel` history decompresses its small writes there
   ([ADR-0075](adr/0075-delta-history-client-cpu.md)).

Seven rules close the main failure modes of patch storage:

| # | Rule | Rationale |
|---|---|---|
| 1 | A writer that does not hold the base fetches it. It never falls back to a full copy just because memory is cold. | Full copy on a miss erases the disk saving; fetching the base preserves 4–6× savings. |
| 2 | Memory holds base bytes, not ready-built compressors, and is bounded by their size, without the about 1 KB each one takes besides. | Ready-built compressors bloat RSS; raw base bytes fit 200 threads in 64 MiB. |
| 3 | Above 1 MiB the hash and chain tables are sized to the base, not only the window. | Default settings leave large appends poorly matched; tuned LDM shrinks a 10 MB append to ~1.5 KB. |
| 4 | The database refuses a patch whose base row does not exist, or is not the row it was made against ([ADR-0080](adr/0080-a-patch-names-the-row-it-was-made-against.md)). | Prevents writing an unreadable patch against a base another process pruned or replaced. |
| 5 | Bases are keyed by thread, namespace, channel and version. | Prevents cross-thread or cross-namespace collisions when version strings coincide. |
| 6 | Every read path that returns values resolves patches: `get_tuple`, `list`, delta history, `copy_thread` (thread listing returns metadata only). | Prevents any read path from surfacing raw patch bytes or dropping channels. |
| 7 | Large values with a writer that lacks the base are bounded by `base_cache_bytes`. | Avoids unbounded memory growth on cold-cache rebuilds. |

The patch format, zstd parameters and memory handling are in [patch write and read paths](design/patch-write-path.md).
Pending writes of `MIN_COMPRESS_BYTES` and up are compressed when that makes them smaller
([ADR-0036](adr/0036-compressed-pending-writes.md)).

## 5. Read path

- `get_tuple`: one statement returning each channel's stored bytes and, for a patch, its base, without
  the bytes of a full copy the saver holds ([ADR-0091](adr/0091-a-read-leaves-out-what-the-saver-holds.md)). The
  client applies at most one patch per channel, whatever the history length.
- `list`: page the checkpoint rows, collect the distinct `(channel, version)` pairs, fetch each
  once, resolve patches.
- Delta history: the real parent chain, read from the primary key a stretch of up to 256
  checkpoints at a time, and the pending writes of each stretch as one key range
  ([ADR-0089](adr/0089-delta-history-reads-stretches.md)). Pending writes come back in upstream
  3.2.0's order (task path, task id, index).

## 6. Concurrency

Upstream's savers hold one lock for the whole saver, except its async saver on a pool since 3.2.1.
`AsyncPostgresSaver.from_conn_string` opens a single connection, so it still locks. We hold none
across threads, and no per-thread gate either: a trace ([write ordering without a lock](design/write-ordering.md)) showed that within one run
LangGraph already submits checkpoint writes in order, and that two concurrent runs on one thread
fork it whatever the saver does — that is the fence's job (§8).
`tests/ordering/test_write_ordering_trace.py` and `tests/integration/test_write_ordering_postgres.py`
run that trace against this saver. Pending writes can arrive before their checkpoint row, so
nothing may require that row to exist first.

## 7. Lifecycle

`delete_thread`, `copy_thread`, `prune`, thinning and `delete_for_runs` touch SQL only; they never
rewrite a stored value. `copy_thread` copies every row, patches as patches, in one statement, and
refuses a destination that has rows ([ADR-0015](adr/0015-copy-thread-destination.md)). The other
three keep a set of checkpoints chosen by their policy and close it before deleting the rest, all
in one snapshot per thread:

- every stored value a kept checkpoint names, and each named patch's base (a base is always a full
  copy, so one step closes it);
- on a `DeltaChannel` thread, every ancestor a kept checkpoint's history walks through back to each
  channel's snapshot, by the walk delta history runs, for the channels whose updates its metadata
  counts (`counters_since_delta_snapshot`) ([ADR-0013](adr/0013-lifecycle-keeps-delta-chains.md));
- a pre-v4 kept checkpoint's parent that holds its pending sends;
- the stored values (and their bases) that each namespace's newest checkpoint names, even when
  `delete_for_runs` deletes that checkpoint (not for a subgraph call's namespace that goes with its
  root). A run that goes on from that checkpoint after the snapshot names its unchanged channels'
  values without writing them. These values stay until a later operation deletes a checkpoint of
  the thread, or the thread is deleted; a thread left with no checkpoint keeps them until
  `delete_thread`, and `copy_thread` refuses it as a target until then. `prune` always keeps the
  newest, so this changes nothing for it.

When `delete_for_runs` deletes the newest root checkpoint, it first moves the head row (§8) to the
newest one that stays, under a new generation: it waits for a `put` under way, and a run that read the
thread before is refused. A thread upstream created after `setup()` has no such row until this saver
writes or seeds it, and is not covered. A
`DeltaChannel` history cannot be kept as the values are, since it is made of the checkpoints being
deleted ([ADR-0076](adr/0076-deleting-the-newest-run-moves-the-fence.md)).

A subgraph call's namespace goes with its root checkpoint, and a kept checkpoint whose parent goes
is left with no parent, as in upstream's `prune`. The deferred foreign key on `opc_blob_patch` is
the backstop: a writer that commits a patch on a full copy a running lifecycle operation deletes
makes that operation fail with `ForeignKeyViolation`, and retrying is safe.

Thinning is `prune(..., keep_last=N)`: the newest N checkpoints per namespace, plus each run's
newest ([ADR-0014](adr/0014-thinning.md)). `delete_for_runs` matches the `run_id` key in
checkpoint metadata. That key is present only when the caller put it in config metadata or
`configurable`; a plain `invoke` does not store it (estimated from upstream's metadata merge), so
callers who thin or delete by run must pass it there. `delete_for_runs` logs how many checkpoints
matched and how many it deleted. While the thread's newest root checkpoint stays, so does the newest
checkpoint of a subgraph with a history of its own (`checkpointer=True`), which its next call goes on
from ([ADR-0077](adr/0077-a-subgraphs-own-history-outlives-its-run.md)). It is not an erasure guarantee
([ADR-0012](adr/0012-delete-for-runs-not-erasure.md)).

`ext.arewind_thread` goes the other way: it keeps the older checkpoints and deletes what was saved
after one of them, with that checkpoint's own pending writes, which came after it too. Unlike a
prune it takes the head row's lock and moves the head, so a run that read the thread before is
refused ([ADR-0062](adr/0062-rewind-thread.md)).

## 8. Fence and expiry

Both live in one row per thread, `opc_thread_head`, keyed by `thread_id`: the root namespace's head
checkpoint id, a generation drawn from one global sequence, the time of the last write on the
database's clock, and the thread's own expiry period if it has one
([fence and expiry design](design/fence-and-expiry.md)).

- **Fence.** Every root read puts a token `[thread_id, generation, checkpoint_id]` in the
  returned configs ([ADR-0018](adr/0018-fence-token.md)); `aget_tuple` appends a per-read
  `read_id`, while `alist` keeps the three-element shape, which does not fence `aput_writes`
  ([ADR-0047](adr/0047-fence-aput-writes.md)). A root `put` that carries a token is admitted only
  forward from the head when nobody else wrote since the read, from the read when nothing of ours
  wrote since (both only onto a parent that still exists), idempotently, or as a thread's first write; a `put` without a token is
  admitted, unless it relies on values stored with a parent that is gone
  ([ADR-0074](adr/0074-fence-by-what-the-run-saw.md)). A refused `put` writes nothing and
  raises `ThreadConflictError` ([ADR-0017](adr/0017-fence-scope.md)). The check runs inside the
  `put` statement, so `put` stays one round trip. A root `aput_writes` carrying a `read_id`
  is fenced by a per-read claim on the head row: the run's first write claims it, later writes
  of the same run (parallel `Send` tasks included) stay admitted, each under a new generation, and a
  concurrent run's write is refused with `ThreadConflictError`, still in one statement
  ([ADR-0047](adr/0047-fence-aput-writes.md)). Subgraph writes and writes without a `read_id`
  stay unfenced, and the fence is optimistic: a losing run's nodes may already have run, so
  serialize side-effecting resumes per `thread_id` above the checkpointer
  ([fence and expiry design §2.4](design/fence-and-expiry.md#24-what-the-fence-does-not-cover)).
- **Expiry.** `asweep_expired(idle_for=…)` deletes whole threads idle longer than `idle_for` on the
  database clock, re-checking each against the checkpoint table before it deletes, so a thread
  deleted and re-created is never swept ([ADR-0019](adr/0019-expiry-model.md)). One call deletes at
  most `max_threads` (100 by default) and returns a `SweepReport` whose `more` says idle threads
  remain, so the application calls again while it is true. With `dry_run=True` it locks and
  deletes nothing and counts, from the same candidate query, what a sweep would delete or skip.
  A thread that expires under a live run is deleted, and the run's next `put` is refused
  ([ADR-0023](adr/0023-expiry-under-live-run.md)). The last-write time has no index, so head
  updates stay HOT ([ADR-0024](adr/0024-no-head-time-index.md)). With `filter`, only threads whose
  latest root checkpoint's metadata contains it are candidates, so each tenant can have its own
  period; `ext.asweep_thin` prunes idle threads instead of deleting them and never writes their
  head rows ([ADR-0051](adr/0051-retention-by-metadata-and-thinning.md)). A thread that
  `ext.aset_expiry` gave a period of its own is judged by that one instead, by the sweep and the archive
  but not by thinning ([ADR-0106](adr/0106-a-thread-with-its-own-expiry-period.md)).
- **Adopted databases.** `setup()` backfills a head row per existing thread; a thread upstream
  creates later gets one on our first write ([ADR-0020](adr/0020-head-rows-for-upstream-threads.md)).
  Head rows are written in every mode, and `rehydrate` leaves them
  ([ADR-0022](adr/0022-head-rows-every-mode.md), [ADR-0021](adr/0021-rehydrate-keeps-head-rows.md)).

## 9. Sync saver

One implementation. The sync saver, `OpenPostgresCheckpointer` in `sync.py`, drives the async one on a
dedicated event loop in a thread. It is made only by `from_conn_string`: it owns the loop, so it
builds the pool on it. `list_threads(saver)` is `alist_threads` for it. Upstream's conformance suite
is async only, so the sync saver has its own test tier (`tests/integration/test_sync_saver.py`)
that runs upstream's conformance suite, patches on and in full-copies mode, and the lifecycle
property through the sync saver's own methods, with tests of what only the sync path has: a sync
graph, puts from many threads on one read, the sync listing, and the loop's thread ending with the
saver.

The async saver has the same synchronous methods for the worker threads of an async application
(`_bridge.py`). They run on the application's loop, which the saver does not own, so they refuse a call
on that loop's own thread and stop waiting when the loop stops
([ADR-0083](adr/0083-sync-calls-on-the-async-saver.md)).

## 10. Known limits

1. **The saving depends on the writer holding the base.** After the run's own read on a fresh
   saver, the first write found its base in every run but the thread's first (11 of 12, 22 of 23,
   87 of 88 runs at 1, 3 and 10 MB). The run input `__start__` is never primed, so values
   whose base the read did not provide are not patched.
2. **Upstream changes its storage between minor releases.** 3.2.0 changed write ordering and added
   `prune`. The migration-head check and the weekly `upstream-drift` workflow are the guards.
3. **Against `DeltaChannel`, we roughly tie on disk and are slower.** Against 3.3.0 this saver takes
   1.17–1.19× the disk on a 100-turn `DeltaChannel` thread, 0.94× at 400 turns, 0.68× at 5,000 steps and 0.78× on a 10 MB one. A
   `put` takes 1.1–1.8× the time, which is 0.3–1.6 ms ([results](design/results-1-7-0.md)). The main gain on
   `DeltaChannel` threads is that `prune` and thinning work.
4. **Memory in workers that hold many large threads.** The base cache bounds the bytes it accounts
   for, not the process's RSS; the allocator may keep freed buffers
   ([ADR-0011](adr/0011-allocator-settings.md), [ADR-0032](adr/0032-base-cache-default.md)). On 50
   threads of about 1 MB, RSS growth stayed inside the memory bar
   ([core-set results](design/core-set-results.md)).
5. **The deferred foreign key makes deletes heavier.** Its cost on deletes has not been measured on
   a quiet host (estimated from the extra key check per deleted base row).
6. **A second dependency.** Patching needs a zstd binding on Python versions before 3.14:
   `backports.zstd`, the standard library's `compression.zstd` backported, so 3.14+ needs none.
