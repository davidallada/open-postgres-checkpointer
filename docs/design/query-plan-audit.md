# Query plan audit

Every SQL statement the saver, `ext` and the maintenance tools send, run through Postgres's
plan cache on realistic data, after #88 found `GET_LATEST_SQL` re-planned on every call. One
root cause needed a fix: walks and per-row lookups that read a whole thread at each step instead
of probing the primary key. The rest are either fine, accepted with a reason, or left with #88.

## Method

A harness ran each public operation against Postgres 16 (`jit_above_cost` 100,000, the default)
through psycopg with `prepare_threshold=0`, as the saver connects. For every statement it sent,
the harness:

- executed it 12 times on one connection and read `pg_prepared_statements` (generic and custom
  plan counts);
- read the cost of the generic plan (`EXPLAIN (GENERIC_PLAN)`) and of a custom plan;
- ran `EXPLAIN (ANALYZE)` on the 13th execution: estimated against actual rows, JIT, sequential
  scans, and rows read per loop of each node.

The harness counted rows that scan nodes return. That misses one shape: a thread scanned once
into a `Materialize` and compared again by a join filter at every hop. Review of this work found
it in `walk_sql` and in `FORK_THREAD_SQL`'s `sub_walk`. Both were then measured separately with
`EXPLAIN (ANALYZE, BUFFERS)`, counting `Rows Removed by Join Filter` times loops (below). The
regression test counts both.

Writes ran inside a transaction rolled back to a savepoint, on a fresh copy of the database per
case, so dead tuples did not skew later estimates.

Databases (`measured`, built by the harness):

| Database | Contents |
|---|---|
| mixed, analysed and not | 2,005 threads, 18,100 checkpoints: five scenario threads (below) and 2,000 short threads of two graph steps, 6 checkpoints each |
| one per scenario, analysed and not | that scenario's thread alone |

The scenario threads:

| Scenario | Checkpoints | Shape |
|---|---|---|
| scratch | 1,200 | short-lived chat |
| wide | 600 | 200 channels |
| long | 2,400 | patched values (774 patches) |
| delta | 1,200 | `DeltaChannel` graph |
| sup | 400 (700 rows with subgraphs) | supervisor with subgraphs (281 patches) |

The single-thread databases matter because there Postgres's average rows per thread is the
thread itself. The many-thread databases matter because there it is a handful of rows: a
generic plan then expects a parameterised thread to hold one to nine rows.

## Verdicts

60 statement shapes:

- 7 FIX, one root cause;
- 2 belong to #88;
- 3 are reported, not fixed (they need `_read_sql` or `_page_sql`, which #88 changes);
- 20 ACCEPT;
- 28 OK.

Plan counts are generic/custom plans after 12 executions. Costs are the largest seen across the
databases. Rehydrate's three scans are built from one template, so the harness recorded their
costs together.

### Per-turn (`put`, `put_writes`, `get_tuple`)

| Statement | Plans | Generic / custom cost | Verdict |
|---|---|---|---|
| `PUT_SQL` | 7g/5c | 35 / 17 | OK |
| `INSERT_WRITES_SQL`, `UPSERT_WRITES_SQL` | 7g/5c | 34 / 17 | OK |
| `HEAD_SQL` | 7g/5c | 8 / 8 | OK |
| `BASES_SQL` | 0g/12c | 176 / 3,401 | ACCEPT: re-planned every call because the base-key array is guessed at 10 rows; runs only on a cold base, and the plan is cheap |
| `GET_BY_ID_SQL`, `GET_BY_ID_SKIP_SQL` | 7g/5c | 2,617 / 2,572 | OK |
| `GET_LATEST_SQL`, `GET_LATEST_SKIP_SQL` | 0g/12c on one-thread databases | 515,918 / 2,570 | #88 |

### List and history

| Statement | Plans | Generic / custom cost | Verdict |
|---|---|---|---|
| `alist` one thread and namespace, with `before` (`_page_sql`) | 0g/12c on long, analysed | 202,421 / 2,542 | Report: never goes generic; #88 changes `_page_sql` |
| `alist` with a filter, or without a namespace | 7g/5c | 5,131 / 4,700 | OK |
| `alist` across all threads (with and without filter) | 0g/12c | 8,421 / 4,549 | ACCEPT: reads the table by design |
| `SELECT_BY_KEYS_SQL` | 7g/5c | 25,681 / 256,808 | Report: custom cost crosses `jit_above_cost`, so the first five executions per connection compile JIT; the cost is `_read_sql`'s per-key value lookups |
| `ext.LATEST_TUPLES_SQL` | 7g/5c | 25,675 / 256,607 | Report: same cause as `SELECT_BY_KEYS_SQL` |
| `list_threads` (all, filter) | 0g/12c or 7g/5c | 1,378 / 1,188 | ACCEPT: cheap; the keyset bound varies |
| `DELTA_HISTORY_LATEST_SQL`, `DELTA_HISTORY_BY_ID_SQL` | 7g/5c | 2,702 / 3,232 | **FIX** (below): `walk_sql`'s hop |
| `ext.CHANNEL_HISTORY_LATEST_SQL`, `ext.CHANNEL_HISTORY_BY_ID_SQL` | 7g/5c | 1,978 / 2,496 | **FIX** (below) |
| `ext.CHANNEL_VALUES_LATEST_SQL`, `ext.CHANNEL_VALUES_BY_ID_SQL` | 0g/12c | 263 / 34 | ACCEPT: re-planned every call, cheap |

### Lifecycle (delete, prune, sweep, copy, fork, export, import)

| Statement | Plans | Generic / custom cost | Verdict |
|---|---|---|---|
| `DELETE_LOCK_SQL`, `DELETE_THREADS_SQL` | 0g/12c | 3,604 / 3,562 | ACCEPT: thread-id array; cheap |
| `RUN_THREADS_SQL` | 0g/12c | 3,527 / 2,828 | ACCEPT: reads every checkpoint by design (ADR-0016) |
| `RETAIN_CHECKPOINTS_SQL` | 7g/5c | 24,732 / 24,732 | OK: reads the thread it prunes |
| `RETAIN_CHAINS_SQL` | not prepared | — | **FIX** (below): shares `walk_sql`'s hop; sent unprepared, its custom plans were already probes |
| `RETAIN_DELETE_SQL` | not prepared | run cost 148,694 on the long thread | ACCEPT: a generic plan would join-filter the thread per kept key (1,438,800 rows for 1,200 kept of 2,400), but it is sent with `prepare=False`, and its custom plan does not; JIT on a 2,400-checkpoint prune is reported below |
| `SWEEP_CANDIDATES_SQL` | 0g/12c | 2,214 / 1,172 | ACCEPT: reads `opc_thread_head` by design; an index is a migration |
| `SWEEP_LOCK_SQL`, `SWEEP_DELETE_SQL` | 7g/5c | 1,384 / 1,384 | OK |
| `COPY_LOCK_SQL`, `COPY_THREAD_SQL` | 7g/5c or 1g/11c | 5,503 / 11,971 | OK: reads the thread it copies |
| `COPY_TARGET_ROWS_SQL` | 0g/12c analysed | 1,347 / 1,347 | ACCEPT: cheap |
| `ext.FORK_THREAD_SQL` | 1g/11c to 7g/5c | 15,683 / 31,535 | **FIX** (below): `root_walk` and `sub_walk` |
| `ext.EXPORT_CHECKPOINTS_SQL`, `ext.EXPORT_BLOBS_SQL`, `ext.EXPORT_WRITES_SQL` | 7g/5c | 849 / 2,266 | ACCEPT: read the thread they export |
| `ext.IMPORT_CHECKPOINTS_SQL`, `ext.IMPORT_BLOBS_SQL`, `ext.IMPORT_WRITES_SQL`, `ext.IMPORT_HEAD_SQL` | 7g/5c | 6 / 16 | OK |

### Rehydrate and calibrate

| Statement | Plans | Generic / custom cost | Verdict |
|---|---|---|---|
| `REHYDRATE_PATCHES_SQL` | 7g/5c | ≤ 452 / 1,748 | **FIX** (below) |
| `REHYDRATE_FULL_COPIES_SQL`, `REHYDRATE_WRITES_SQL` | 7g/5c, one run 0g/12c | ≤ 452 / 1,748 | OK: key-ordered scan with a keyset bound |
| `REHYDRATE_FETCH_SQL`, `REHYDRATE_FETCH_WRITES_SQL`, `REHYDRATE_REWRITE_SQL`, `REHYDRATE_REWRITE_WRITES_SQL` | 7g/5c | 93 / 1,530 | OK: primary-key probes |
| `REHYDRATE_LEFT_SQL` | 12g/0c | 1,729 / 1,729 | ACCEPT: counts what is left, by design |
| `OLDER_TRANSACTIONS_SQL`, `PATCHING_OFF_SQL` | 7g/5c, 12g/0c | 32 / 20 | OK |
| `CALIBRATE_SAMPLE_THREADS_SQL` | 0g/12c analysed | 906 / 951 | ACCEPT: once per calibration |
| `CALIBRATE_THREAD_CHECKPOINTS_SQL` | 7g/5c | 850 / 1,328 | OK |
| `CALIBRATE_THREAD_BLOBS_OPC_SQL`, `CALIBRATE_THREAD_WRITES_SQL` | server-side cursor, not prepared | — | ACCEPT: one read of the sampled thread |
| `CALIBRATE_SAMPLE_BLOB_THREADS_SQL`, `CALIBRATE_THREAD_BLOBS_UPSTREAM_SQL` | not replayed | 2,396 and 618 (plain `EXPLAIN ANALYZE`) | OK: index scan and stop; bitmap scan of one thread |

`SNAPSHOT_SQL` sets the isolation level and has no plan. No statement had more than one
prepared type signature, and the text variants are finite (`alist` filter, `before` and keyset;
`list_threads` first page and later pages; rehydrate first batch and later batches).

## The fix: probe the key at each step

Seven statements look a row up by the thread plus a join column, at each hop of a walk or for
each row of a batch:

- `walk_sql`'s hop, behind `DELTA_HISTORY_LATEST_SQL`, `DELTA_HISTORY_BY_ID_SQL` and
  `RETAIN_CHAINS_SQL` (the first two have a walk of their own since
  [ADR-0089](../adr/0089-delta-history-reads-stretches.md));
- `_channel_history_sql`'s `walk` and `chain` CTEs;
- `FORK_THREAD_SQL`'s `root_walk` and `sub_walk`;
- `REHYDRATE_PATCHES_SQL`'s two value lookups.

When the planner expects the thread to hold a few rows, it reads the thread once per step
through the `(thread_id)` index and filters it, or reads it once into a `Materialize` and
join-filters it at every step. Either way a walk of N hops does N times the thread's work.
A generic plan expects a few rows on any database of many threads. For
`REHYDRATE_PATCHES_SQL` a custom plan does too: the thread comes from `opc_blob_patch`'s
rows, not from a parameter, so the planner uses the average thread size in every plan mode.

Each join became a `CROSS JOIN LATERAL (... LIMIT 1)` on the full primary key, as the base
lineage walk in `_sql.py` already does. The plan is then a primary-key probe per step
whatever the estimates. The primary key is unique, so the rows returned are unchanged; no
statement takes a lock or reads the fence.

Rows read at the hottest node (`measured`, the harness above):

| Statement | Database | Before | After |
|---|---|---|---|
| `ext.CHANNEL_HISTORY_LATEST_SQL` | mixed, analysed, long thread | 5,760,000 (2,400 loops) | 2,400 |
| `ext.CHANNEL_HISTORY_LATEST_SQL` | long alone, not analysed | 5,760,000 | 2,400 |
| `ext.CHANNEL_HISTORY_LATEST_SQL` | wide alone, analysed | 359,400 (a sequential scan per hop) | 600 |
| `ext.CHANNEL_HISTORY_BY_ID_SQL` | mixed, analysed, long thread | 2,882,400 | 1,201 |
| `ext.FORK_THREAD_SQL` | mixed, analysed, scratch | 361,802 (601 loops) | 2,408 (602 calls of `jsonb_each_text` on 4 versions each) |
| `REHYDRATE_PATCHES_SQL` | mixed, analysed | 136,000 (500 loops) | 500 |

`walk_sql` and `sub_walk` (`measured`, `EXPLAIN (ANALYZE, BUFFERS)` on a thread of N root
checkpoints among 2,000 two-checkpoint threads; `auto` is the 13th execution, after the plan
cache chose the generic plan):

| Statement | Case | Plan | Before | After |
|---|---|---|---|---|
| `DELTA_HISTORY_LATEST_SQL` | N = 2,400, walk the whole chain | generic and `auto` | `Materialize` of the thread, 2,880,000 rows removed by the join filter, 62 buffers | 2,400 key probes, 0 join-filter rows, 7,212 buffers |
| `DELTA_HISTORY_LATEST_SQL` | N = 2,400, seeded at the first hop | generic and `auto` | `Materialize` of the whole thread (2,399 rows), 59 buffers | 1 key probe, 15 buffers |
| `DELTA_HISTORY_LATEST_SQL` | N = 300, walk the whole chain | generic and `auto` | 45,000 rows removed by the join filter | 300 key probes |
| `DELTA_HISTORY_*` | any | custom | key probes | key probes |
| `FORK_THREAD_SQL` `sub_walk` | N = 300; 100 subgraph checkpoints reached by walking up from the newest | custom | 99 loops of a 400-row bitmap scan of the thread (39,600 rows) | 100 key probes |

For a long walk, the probe trades a few buffers and many comparisons for three buffers a hop,
so a buffer count alone does not show which is faster. The A/B run below measures it.

### Four-arm A/B (`measured`)

The four-arm case, 65f984b (main) against c190e1a (this fix), on two ephemeral Coder
workspaces on different nodes (distinct `boot_id`, 24 and 16 cores), one run per node at a
time, with the commits swapped between nodes for the second pair. All four runs PASS, clean,
`contended=False`; ledger `2026-12-14-{65f984b,c190e1a}-qpaab{1,2}`, table from
`just bench-ab --summarize` in `2026-12-14-c190e1a-qpaab2/_ab.md`.

`aget_delta_channel_history` wall time on `W-delta-nostats` (tables never analysed), median
of 6 repetitions per side (min..max):

| Arm | main | fix | change |
|---|---|---|---|
| ours, p50 | 24.105 ms (20.94..27.2) | 9.62 ms (8.02..17.71) | -60.1 % |
| ours, p95 | 55.29 ms (44.58..72.94) | 23.525 ms (14.44..42.75) | -57.5 % |
| ours-core, p50 | 22.265 ms (20.97..24.19) | 8.87 ms (7.65..9.33) | -60.2 % |
| upstream, p50 (control: code unchanged) | 13.92 ms (11.14..15.4) | 13.54 ms (11.41..15.3) | -2.7 % |

Every other `ours` line on the delta graphs (`put`, `get_tuple`, `aput_writes`,
`aget_delta_channel_history` on analysed tables and at 1, 8 and 32 threads) moved within the
min..max overlap of the two sides.

`tests/integration/test_query_plans.py::test_per_row_lookups_probe_the_key_on_a_long_thread_among_many`
builds a 300-checkpoint thread and a 100-checkpoint subgraph chain among 2,000 short threads.
It counts rows the scans return plus rows the join filters drop. Before these fixes it counted:

- 269,551 for each channel-history read (generic);
- 45,701 for `DELTA_HISTORY_LATEST_SQL` (generic);
- 220,502 for the fork (generic) and 41,401 (custom; `sub_walk` alone);
- 90,000 for the rehydrate batch, under both plan modes.

The test bounds each count at five times the thread's checkpoints.

## Left for #88 or later

- `GET_LATEST_SQL`, `GET_LATEST_SKIP_SQL` and `alist`'s `before` page are #88's.
- Fixed by #94: `_read_sql`'s pending-writes and pending-sends subplans read a thread's writes
  through the `thread_id` index in a plan cached on tiny, never-analysed tables; they now probe the key.
- `SELECT_BY_KEYS_SQL` and `ext.LATEST_TUPLES_SQL`: their custom plans cost about 256,000, so
  the first five executions on each connection compile JIT before the plan cache switches to the
  generic plan (cost about 25,700). The cost comes from `_read_sql`'s per-key value lookups,
  which every read shares, so a change belongs with or after #88. Per-statement `SET jit` is
  ruled out under PgBouncer transaction mode.
- `RETAIN_DELETE_SQL` uses JIT on every prune of a 2,400-checkpoint thread (run cost about
  145,000 to 149,000). It is sent unprepared, so each prune plans and compiles. How much time
  that costs was not measured: the dev host may not be benchmarked. Preparing it would also
  expose the generic plan's join filter above.
