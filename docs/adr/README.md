# Architecture Decision Records

This directory holds **Architecture Decision Records (ADRs)** — short, dated, append-only records of material decisions made about the project, its workflow, or its architecture.

## Why ADRs

When a project compounds over months, decisions get lost. People forget *why* something was structured a certain way, then accidentally undo a deliberate choice. ADRs are a cheap, durable record of:

- **What** was decided.
- **Why** it was decided (context, alternatives considered, tradeoffs).
- **When** it was decided.
- **Whether it's still in effect** (Accepted / Superseded / Deprecated).

When a future PR challenges a past decision, the ADR is what we read first. If the decision is wrong now, we **supersede** it with a new ADR — we don't rewrite the old one.

Numbers carry the labels defined in [Labels on numbers](../design/README.md#labels-on-numbers).

## When to write an ADR

Write one when the decision:

- Constrains future work in a non-obvious way.
- Closes a question that someone might reasonably re-open later.
- Picks one of several plausible alternatives.
- Affects multiple modules or the workflow itself.

You do **NOT** need an ADR for: typical implementation choices that follow established patterns, single-file refactors, dependency bumps, or anything obviously revisitable inside a single PR.

## Naming + numbering

```
docs/adr/NNNN-short-kebab-slug.md
```

- `NNNN` — zero-padded sequence number, allocated in PR order. The next number is one greater than the highest existing.
- `short-kebab-slug` — 3–6 words.

## Status lifecycle

- **Proposed** — drafted in a PR, not yet merged. The PR is the discussion.
- **Accepted** — merged. The decision is in effect. The PR that adds the ADR sets this before it merges.
- **Superseded by ADR-NNNN** — replaced by a later ADR; the new one explains what changed and why. The old one stays in the repo unchanged.
- **Deprecated** — no longer in effect, and not directly superseded (e.g., the constraint that motivated the decision no longer exists).

ADRs are **append-only**: once accepted, the text doesn't change — only the status header may change when a later ADR supersedes it.

To supersede an ADR: write a new one. In the new ADR's metadata header, set `Supersedes: ADR-NNNN`. In a follow-up commit on the same PR, update the OLD ADR's status header to `Superseded by ADR-MMMM` — but make no other changes to the old text.

## Template

Copy [`template.md`](template.md) and fill in the sections. Keep ADRs **short** — 1 page is the target, 2 pages the cap. If the explanation is longer, the decision is probably too big for one ADR.

## Index

Numbers 0001–0003 are unused: they recorded how the project itself was set up, not decisions about
the software. Numbers 0004–0036 keep the numbering the decisions had when they were made; 0037–0039
record three earlier decisions that had no number. The design and its current state are in
[architecture.md](../architecture.md) and [compatibility.md](../compatibility.md).

| # | Title | Status |
|---|---|---|
| [0004](0004-paged-messages.md) | Paged messages for the `add_messages` reducer | Superseded by [ADR-0025](0025-thread-listing-only.md) |
| [0005](0005-acceptance-bars.md) | Acceptance bars for speed, disk and memory | Accepted (amended by [ADR-0030](0030-large-thread-put-bar-pool.md), [ADR-0035](0035-concurrency-bar.md), [ADR-0048](0048-k32-concurrency-bar.md)) |
| [0006](0006-postgres-matrix.md) | PostgreSQL versions | Accepted |
| [0007](0007-python-versions.md) | Python versions | Accepted |
| [0008](0008-patch-placement.md) | Patch placement in upstream's blob table | Accepted |
| [0009](0009-rolling-deploys.md) | Rolling deploys through full-copies mode | Accepted |
| [0010](0010-rollback-disk.md) | Disk needed by `rehydrate` | Accepted |
| [0011](0011-allocator-settings.md) | The saver leaves allocator settings alone | Accepted |
| [0012](0012-delete-for-runs-not-erasure.md) | `delete_for_runs` is not an erasure guarantee | Accepted |
| [0013](0013-lifecycle-keeps-delta-chains.md) | Lifecycle on `DeltaChannel` threads keeps each chain | Accepted |
| [0014](0014-thinning.md) | Thinning keeps the newest N and each run's newest | Accepted |
| [0015](0015-copy-thread-destination.md) | `copy_thread` refuses a destination that has rows | Accepted |
| [0016](0016-no-run-id-index.md) | No index on the run id | Accepted |
| [0017](0017-fence-scope.md) | Fence scope and what the loser sees | Accepted (amended by [ADR-0074](0074-fence-by-what-the-run-saw.md)) |
| [0018](0018-fence-token.md) | The fence token | Accepted |
| [0019](0019-expiry-model.md) | Expiry by inactivity on the database clock | Accepted (amended by [ADR-0106](0106-a-thread-with-its-own-expiry-period.md)) |
| [0020](0020-head-rows-for-upstream-threads.md) | Head rows for threads only upstream wrote | Accepted |
| [0021](0021-rehydrate-keeps-head-rows.md) | `rehydrate` leaves head rows in place | Accepted |
| [0022](0022-head-rows-every-mode.md) | Head rows are written in every mode | Accepted |
| [0023](0023-expiry-under-live-run.md) | A thread that expires under a live run is deleted | Accepted |
| [0024](0024-no-head-time-index.md) | No index on the head row's last-write time | Accepted |
| [0025](0025-thread-listing-only.md) | Convenience reads: thread listing only | Superseded by [ADR-0044](0044-ext-module.md) |
| [0026](0026-channel-history-deferred.md) | History of one channel, deferred until measured | Superseded by [ADR-0034](0034-channel-history-to-build.md) |
| [0027](0027-listing-shape.md) | Thread listing is a function taking the saver | Accepted |
| [0028](0028-listing-filter-order.md) | Listing's filter and order | Accepted |
| [0029](0029-listing-index.md) | The listing index | Superseded by [ADR-0040](0040-listing-index-tie-breaker.md) |
| [0030](0030-large-thread-put-bar-pool.md) | The large-thread `put` bar is judged on one saver | Accepted |
| [0031](0031-patch-floor.md) | A floor below which values are never patched | Superseded by [ADR-0045](0045-configurable-patch-thresholds-and-calibration.md) |
| [0032](0032-base-cache-default.md) | The base cache stays at 64 MiB | Accepted |
| [0033](0033-cross-namespace-bases.md) | Cross-namespace bases, deferred | Accepted |
| [0034](0034-channel-history-to-build.md) | History of one channel, to be built | Accepted |
| [0035](0035-concurrency-bar.md) | The concurrency bar compares with upstream | Accepted |
| [0036](0036-compressed-pending-writes.md) | Compressed pending writes | Accepted |
| [0037](0037-patches-on-by-default.md) | Patch storage is on by default; rollback is a command | Accepted |
| [0038](0038-deferred-serde-compression-async-commit.md) | Deferred: compression as a serde wrapper, `synchronous_commit = off` | Accepted |
| [0039](0039-out-of-scope.md) | Out of scope: element decomposition, projection, run leases, relay, blob cache | Accepted |
| [0040](0040-listing-index-tie-breaker.md) | Include `thread_id` in the listing index | Accepted |
| [0041](0041-default-pool-connection-check.md) | Default zero-RTT pool checkout check in `from_conn_string` | Accepted (amended by [ADR-0084](0084-tcp-user-timeout-default.md)) |
| [0042](0042-pool-only-constructors.md) | The savers take a pool, not a connection, a pipeline or a sync pool | Accepted |
| [0043](0043-migration-lock-timeout.md) | Migration statements wait one second for a table lock, then retry | Accepted |
| [0044](0044-ext-module.md) | Opt-in `ext` submodule for extended operations | Accepted |
| [0045](0045-configurable-patch-thresholds-and-calibration.md) | Configurable patch thresholds (`PatchConfig`) and corpus calibration | Superseded by [ADR-0053](0053-full-copy-compression-level.md) |
| [0046](0046-migration-statement-timeout.md) | Clear and restore `statement_timeout` during migrations | Accepted |
| [0047](0047-fence-aput-writes.md) | Fence `aput_writes` with a per-read claim | Accepted (amended by [ADR-0074](0074-fence-by-what-the-run-saw.md)) |
| [0048](0048-k32-concurrency-bar.md) | The K=32 concurrency bar compares with upstream | Accepted |
| [0049](0049-small-pending-writes-on-the-event-loop.md) | Small pending writes serialize and compress on the event loop | Accepted |
| [0050](0050-in-place-compaction.md) | In-place compaction of existing upstream history (`opc compact`) | Accepted (amended by [ADR-0087](0087-bulk-commands-go-on-past-a-thread.md)) |
| [0051](0051-retention-by-metadata-and-thinning.md) | Retention by metadata filter, and thinning idle threads | Accepted (amended by [ADR-0106](0106-a-thread-with-its-own-expiry-period.md)) |
| [0052](0052-streamed-export-bundle.md) | A streamed export bundle (format version 2) | Accepted |
| [0053](0053-full-copy-compression-level.md) | The zstd level of full copies is a `PatchConfig` field | Accepted |
| [0054](0054-fork-without-history.md) | A fork without history keeps what `aprune` keeps | Accepted |
| [0055](0055-migration-inherited-timeouts.md) | Migrations clear every inherited timeout, and bound the ledger statements too | Accepted |
| [0056](0056-verify-stored-values.md) | A read-only check of every stored value (`opc verify`) | Accepted |
| [0057](0057-database-status.md) | A read-only database status, and what makes it fail | Accepted |
| [0058](0058-thread-usage.md) | Rows and stored bytes per thread and channel | Accepted |
| [0059](0059-destructive-commands.md) | How the commands that delete are confirmed | Accepted (superseded in part by [ADR-0104](0104-dry-run-for-thin-and-prune.md)) |
| [0060](0060-interrupt-inbox.md) | Interrupted threads and thread statuses follow LangGraph's task rule | Accepted |
| [0061](0061-checkpoint-timeline.md) | Listing a thread's checkpoints without their values | Accepted |
| [0062](0062-rewind-thread.md) | Rewind a thread in place by deleting what came after | Accepted |
| [0063](0063-namespaces-and-branches.md) | Reads for a thread's namespaces and branches | Accepted (amended by [ADR-0069](0069-branch-configs-carry-the-token.md)) |
| [0064](0064-checkpoint-at-a-time.md) | The checkpoint a thread had at a time is found by `ts`, not by id | Accepted |
| [0065](0065-archive-then-delete.md) | Archive idle threads, then delete what the archive holds | Accepted (amended by [ADR-0092](0092-kept-threads-do-not-count.md)) |
| [0066](0066-seed-thread-heads.md) | A command seeds head rows for threads upstream created after `setup()` | Accepted |
| [0068](0068-prune-by-age.md) | Deleting checkpoints by age | Accepted |
| [0069](0069-branch-configs-carry-the-token.md) | The configs of `aget_branches` carry the fence token | Accepted |
| [0070](0070-sweep-by-age.md) | A sweep that deletes old checkpoints of every thread | Accepted (amended by [ADR-0079](0079-thinning-goes-on-after-a-timeout.md), superseded in part by [ADR-0104](0104-dry-run-for-thin-and-prune.md)) |
| [0071](0071-thread-digest.md) | A digest of a thread's content (`opc digest`) | Accepted |
| [0072](0072-steps-without-state.md) | What each node wrote, step by step, without the state | Accepted |
| [0073](0073-delete-threads-by-metadata.md) | Delete every thread with a checkpoint whose metadata matches | Accepted (amended by [ADR-0087](0087-bulk-commands-go-on-past-a-thread.md)) |
| [0074](0074-fence-by-what-the-run-saw.md) | The fence admits a run only on what it has seen | Accepted (amended by [ADR-0076](0076-deleting-the-newest-run-moves-the-fence.md)) |
| [0075](0075-delta-history-client-cpu.md) | A delta history's small writes decompress on the event loop | Accepted |
| [0076](0076-deleting-the-newest-run-moves-the-fence.md) | Deleting a thread's newest run moves the fence | Accepted |
| [0077](0077-a-subgraphs-own-history-outlives-its-run.md) | A subgraph's own history outlives the run that stored it | Accepted |
| [0078](0078-first-put-and-delete-meet-at-the-parent.md) | Our first run on upstream's thread and its delete meet at the parent | Accepted |
| [0079](0079-thinning-goes-on-after-a-timeout.md) | Thinning, archiving and expiry go on after a thread times out | Accepted (extended by [ADR-0087](0087-bulk-commands-go-on-past-a-thread.md), amended by [ADR-0092](0092-kept-threads-do-not-count.md)) |
| [0080](0080-a-patch-names-the-row-it-was-made-against.md) | A patch is stored only on the row it was made against | Accepted |
| [0082](0082-exit-code-141-on-a-closed-pipe.md) | A command whose output nobody reads exits with 141 | Accepted (amended by [ADR-0098](0098-a-command-reports-lost-output-itself.md)) |
| [0083](0083-sync-calls-on-the-async-saver.md) | The async saver answers synchronous calls from other threads | Accepted |
| [0084](0084-tcp-user-timeout-default.md) | `tcp_user_timeout` bounds a host that vanishes before a statement is sent | Accepted |
| [0085](0085-resend-once-at-read-committed.md) | A statement that loses to another transaction is sent once more at READ COMMITTED | Accepted |
| [0086](0086-values-jsonb-refuses-go-to-blobs.md) | Text with a NUL and floats that are not finite are stored as blobs | Accepted |
| [0087](0087-bulk-commands-go-on-past-a-thread.md) | Bulk commands go on past a thread they cannot finish | Accepted (extended by [ADR-0093](0093-rehydrate-goes-on-past-a-damaged-row.md)) |
| [0088](0088-status-checks-what-a-save-needs.md) | The database status checks the privileges a save needs | Accepted |
| [0089](0089-delta-history-reads-stretches.md) | Delta history is read a stretch of checkpoints at a time | Accepted |
| [0090](0090-a-new-base-once-its-patches-repeat-its-size.md) | A new full copy is written once the patches repeat as many bytes as it takes | Accepted |
| [0091](0091-a-read-leaves-out-what-the-saver-holds.md) | A read leaves out every full copy the saver holds | Accepted |
| [0092](0092-kept-threads-do-not-count.md) | A thread the archive keeps does not count towards `max_threads` | Accepted |
| [0093](0093-rehydrate-goes-on-past-a-damaged-row.md) | `rehydrate` goes on past a row that does not decode | Accepted |
| [0094](0094-refuse-the-sync-saver-where-gevent-hangs-it.md) | The sync saver refuses to run where it would hang under gevent | Accepted |
| [0095](0095-codec-work-on-the-loop-at-exit.md) | After Python has ended its threads, the event loop does the codec's work | Accepted |
| [0096](0096-a-long-text-is-a-value-of-its-own.md) | A long text is stored as a value of its own | Accepted |
| [0097](0097-refuse-a-saver-that-was-in-use-before-a-fork.md) | Refuse the async saver in a forked child when it was in use before the fork | Accepted |
| [0098](0098-a-command-reports-lost-output-itself.md) | A command whose output cannot be written says so and exits with 1 | Accepted |
| [0099](0099-repeated-saves-follow-the-in-memory-saver.md) | Repeated saves and newer parents follow LangGraph's in-memory saver | Accepted |
| [0100](0100-encrypt-every-channel-value.md) | With an encrypting serializer, every channel value is encrypted | Accepted |
| [0101](0101-large-conversations-have-a-codec-thread-of-their-own.md) | Large conversations have a codec thread of their own | Accepted |
| [0102](0102-a-saver-on-a-connection-the-caller-holds.md) | A saver on a connection the caller holds | Accepted |
| [0103](0103-print-the-setup-sql.md) | A command prints the SQL that `setup()` runs | Accepted |
| [0104](0104-dry-run-for-thin-and-prune.md) | A dry run for thinning and pruning by age, and a limit that reaches every thread | Accepted |
| [0105](0105-schema-setting.md) | A `schema=` setting that names the tables' schema in every statement | Accepted |
| [0106](0106-a-thread-with-its-own-expiry-period.md) | A thread can have an expiry period of its own | Accepted |
| [0107](0107-no-default-statement-limits.md) | The saver sets no statement, lock or transaction timeout by default | Accepted |
