# `DeltaChannel` turn profile at K=1 (2026-12-13)

Why ours ran a `DeltaChannel` chat thread at about half of upstream's turns per second at K=1
(#47), where each turn's wall time goes, and the fix.

Every number is **`measured`** unless labelled **`inferred`** ([labels](README.md#labels-on-numbers)).
The profile is ledger run `benchmarks/results/2026-12-13-817c14b/` (`turn_profile.py.out`), on a
Coder workspace; its run record (`turn_profile.py.json`) shows a clean commit, the host not
contended, load per core peak 0.148 and IO `full` peak 0.26. The fix's A/B is in
[The fix, A/B](#the-fix-ab). Numbers from scratch scripts on a Coder workspace, with no ledger,
are marked *scratch* and count as **`inferred`**.

## How a turn is measured

`benchmarks/turn_profile.py` drives one `W-delta` thread (the `four_arm.py` chat graph with a
`DeltaChannel`) for 100 turns, three repetitions with the arms rotated, on a pool of 8. It times
every saver call a turn makes, start to end. LangGraph runs `aput` and `aput_writes` in the
background, so calls overlap; each instant of the turn is shared equally among the calls in
flight then, or goes to "no saver call". The parts add up to the turn's wall time.

Arms: `upstream` (its `AsyncPostgresSaver`), `ours`, `ours-core` (full copies only), and
`ours plain-writes` (below).

## Where the turn goes

Mean of three repetitions, ms per turn:

| | upstream | ours | ours-core |
|---|---|---|---|
| turns/s | 85.2 (93.2, 99.3, 63.2) | 41.4 (39.8, 43.5, 40.8) | 46.3 (50.3, 41.5, 47.1) |
| wall per turn | 12.20 | 24.20 | 21.73 |
| client CPU per turn | 8.56 | 11.06 | 10.19 |
| wall minus CPU | 3.65 | 13.14 | 11.54 |
| `aget_delta_channel_history` (0.98 calls/turn) | 3.73 (3.80/call) | 12.02 (12.26/call) | 10.32 (10.53/call) |
| `aput` (3 calls/turn) | 3.47 (1.66/call) | 5.16 (2.49/call) | 5.20 (2.45/call) |
| `aget_tuple` (1 call/turn) | 1.00 | 2.37 | 1.85 |
| `aput_writes` (2 calls/turn) | 2.69 (2.82/call) | 3.08 (3.50/call) | 2.73 (3.11/call) |
| no saver call | 1.32 | 1.58 | 1.64 |

`alist` is never called. Upstream's third repetition ran slower on every call and on client CPU;
the harness did not flag the host, so it is kept.

Ours is 12.0 ms per turn slower than upstream. The history read is 8.3 ms of it, `aput` 1.7 ms,
`aget_tuple` 1.4 ms, `aput_writes` 0.4 ms. Inside the history read, the statement takes 10.03 ms
(ours) and 8.92 ms (ours-core) against upstream's two statements' 2.32 ms; decoding on the codec
thread takes 1.96 ms (ours) and 1.34 ms (ours-core).

## Why the history statement is slow

**Before the fix, plan choice is not it** (after the fix the cached generic plan does matter; see
"With and without planner statistics"). After 100 turns the eight pool connections held our statement with 58
generic and 40 custom plans (five custom per connection, then generic). `EXPLAIN (ANALYZE)` at ten
checkpoints along the thread: planning 0.72 ms, execution 4.86 ms (ours). On one built thread,
the latest checkpoint's statement executed in 9.9 ms under `force_custom_plan` and 9.2 ms under
`force_generic_plan` (*scratch*).

**The walk's seed check reads every blob of the thread at every hop.** The walk
(`_sql.walk_sql`) checks at each hop whether the checkpoint seeds a channel, with
`EXISTS (SELECT 1 FROM checkpoint_blobs b WHERE … b.channel = ch AND b.version = …)`. Postgres
planned it as a hashed subplan: `NOT (hashed SubPlan 2)` over an index scan of
`checkpoint_blobs_pkey` whose only condition is `(thread_id, checkpoint_ns)`. The subplan
depends on the hop's row, so it is rebuilt at every hop. At the latest checkpoint of a 100-turn
thread, it ran 149 times and read 102 rows each time: 13,857 of the statement's 14,720 buffer
hits, and about 7.6 of its 9.9 ms (*scratch*: one `EXPLAIN (ANALYZE, BUFFERS)`). The cost grows
with hops times the thread's blob count.

The planner makes this choice when it has no fresh statistics, as on a new database: every
benchmark database. On a 400-turn thread, after autovacuum had analysed the tables during the
run, the plan probed by key again (**`inferred`** from the plan changing mid-run; the tables were
not analysed by hand). The repo's rule for read SQL already covers this case
([`read-sql-no-planner-statistics`](https://github.com/davidallada/open-postgres-checkpointer/blob/main/.wiki/read-sql-no-planner-statistics.md)):
every correlated lookup is a key probe with `LIMIT 1` or `OFFSET 0`. This one had neither.

`LIMIT 1` does not help: Postgres drops a constant `LIMIT` inside `EXISTS`. `OFFSET 0` does. On a
100-turn thread, reading the history at every one of its 300 checkpoints three times as a
prepared statement (*scratch*):

| seed probe | mean ms per read | latest: execution, buffer hits | hashed subplan | rows equal to the original's |
|---|---|---|---|---|
| as it was | 4.587 | 9.656 ms, 14,419 | yes | 900 / 900 |
| `… OFFSET 0` | 1.442 | 2.640 ms, 1,159 | no | 900 / 900 |
| `… LIMIT 1` | 4.545 | 9.706 ms, 14,419 | yes | 900 / 900 |

## Upstream's path and ours

Upstream (`langgraph/checkpoint/postgres/aio.py:459-554` in `langgraph-checkpoint-postgres`
3.2.0) reads history in two statements. Stage 1 (`base.py:395-494`) is one range scan of the
thread's checkpoints, newest first from the target, 1,024 rows a page (`base.py:26`), each row
with its channel version and an `EXISTS` blob probe per channel. Python walks the parent chain
over the page. Stage 2 (`base.py:497-540`) reads the chain's writes with
`checkpoint_id = ANY(...)` and the seed blob by key. Its first page executed in 0.48 ms here
(upstream arm, mean of the three repetitions' 0.46, 0.49, 0.49).

Ours (`src/open_postgres_checkpointer/aio.py` `aget_delta_channel_history`, SQL in
`_sql.delta_history_sql`) walks the parent chain inside Postgres in one recursive statement, one
key probe per hop, and stops at the seed. With the seed probe fixed, its `EXPLAIN (ANALYZE)`
execution is still two to four times upstream's first page in ledger `2026-12-13-3ec23f6`:
1.80, 1.69, 1.45 ms (ours arm, by repetition) against 0.46, 0.62, 0.68 ms (upstream arm). In the
turn its statement takes 7.68, 7.51, 6.37 ms against upstream's two statements' 1.88, 1.87,
2.26 ms (mean 2.00). Why the statement takes so much longer in the turn than in `EXPLAIN` is open
(see [What is left](#what-is-left)).

## Pending-write compression (ADR-0036) on a `DeltaChannel` graph

`ours plain-writes` is `ours` with pending writes stored as upstream stores them. A switch local
to the harness: it wraps `_patch.encode` for `aput_writes`' calls only (the only caller with
`version=""`), so blobs are patched and compressed as before. No `PatchConfig` field.

| | ours | ours plain-writes |
|---|---|---|
| `aput_writes` ms per call | 3.50 | 3.24 |
| `aput_writes`, ms per turn of wall | 3.08 | 2.80 |
| client CPU per turn | 11.06 | 10.20 |
| turns/s | 41.4 | 44.3 (36.3, 47.6, 48.9) |
| 400-turn thread, bytes above the empty schema | 3,276,800 | 3,375,104 |
| … of which `checkpoint_writes` | 802,816 | 942,080 |
| … against upstream (ADR-0005 bar 1.05×) | 0.955× | 0.983× |

Upstream: 3,432,448 bytes above its empty schema, 933,888 in `checkpoint_writes` (one repetition
each, `DISK` lines). Both modes meet the 1.05× bar. Compression saves 139 KB (15 %) of the
writes table for about 0.3 ms of `aput_writes` wall per call, which runs beside the graph. The
CPU difference is within the spread of the repetitions (**`inferred`**). Decision: keep
compressed pending writes as ADR-0036 has them.

## The fix, A/B

The fix adds `OFFSET 0` to the seed probe in `_sql.walk_sql`. Rows are unchanged (the table
above). `tests/integration/test_query_plans.py::test_delta_walk_seed_probe_is_a_key_probe_per_hop`
fails without it under both plan modes.

Two interleaved A/Bs ran, each as base, fix, base, fix on one Coder workspace, base `66c50f9`
against fix `3ec23f6`:

- **Delta arms**: `four_arm.py --arms upstream-delta,ours-delta --ks 1`. Ledgers
  `benchmarks/results/2026-12-13-66c50f9-ab1`, `…-3ec23f6-ab1`, `…-66c50f9-ab2` and
  `…-3ec23f6-ab2`. Their run records (`four_arm.py.json`) show a clean commit and the host not
  contended. IO `full` peaks were 0.18, 0.0, 0.0 and 0.0. Load per core peaks were 0.300, 0.312,
  0.204 and 0.616.
- **All four arms**: `four_arm.py --ks 1`, which adds `upstream pipeline` and the plain
  workloads. It ran on a second workspace. Ledgers `…-66c50f9-all1`, `…-3ec23f6-all1`,
  `…-66c50f9-all2` and `…-3ec23f6-all2`. Their run records also show a clean commit and the host
  not contended. IO `full` peaks were 0.71, 0.49, 0.36 and 0.24. Load per core peaks were 0.369,
  0.299, 0.370 and 0.226.

In both lists, the peaks are in the order base, fix, base, fix.

`CONC K=1` turns/s, three repetitions per run, and the median of the six per commit:

| delta-arm A/B, `W-delta` | base ab1 | fix ab1 | base ab2 | fix ab2 | base → fix |
|---|---|---|---|---|---|
| upstream | 77.0, 100.6, 106.5 | 96.5, 101.9, 83.2 | 102.7, 93.9, 87.1 | 114.4, 96.4, 88.4 | 97.3 → 96.5 |
| ours | 40.7, 45.1, 42.7 | 41.0, 42.9, 40.6 | 39.5, 38.2, 40.0 | 46.3, 36.6, 52.8 | 40.4 → 42.0 |
| ours-core | 42.1, 41.4, 39.6 | 53.4, 54.8, 42.3 | 52.3, 45.5, 49.8 | 40.6, 43.6, 50.0 | 43.8 → 46.8 |

| four-arm A/B | base all1 | fix all1 | base all2 | fix all2 | base → fix | ÷ upstream |
|---|---|---|---|---|---|---|
| `W-delta` upstream | 84.0, 105.3, 76.5 | 88.3, 104.9, 94.6 | 80.0, 94.5, 75.2 | 82.8, 100.4, 103.4 | 82.0 → 97.5 | |
| `W-delta` ours | 45.9, 32.2, 34.2 | 36.6, 37.3, 37.0 | 34.3, 52.5, 37.7 | 58.0, 57.5, 39.9 | 36.0 → 38.6 | 0.439 → 0.396 |
| `W-delta` ours-core | 57.0, 56.0, 51.7 | 53.8, 64.4, 68.8 | 54.4, 47.1, 44.9 | 71.8, 66.0, 65.4 | 53.0 → 65.7 | 0.647 → 0.674 |
| `W-graph` upstream | 49.5, 48.5, 41.0 | 48.9, 49.4, 57.0 | 55.9, 51.7, 66.6 | 71.3, 47.0, 71.4 | 50.6 → 53.2 | |
| `W-graph` upstream pipeline | 63.8, 84.3, 78.0 | 79.2, 82.7, 82.5 | 81.4, 80.2, 96.9 | 68.9, 95.1, 85.8 | 80.8 → 82.6 | 1.597 → 1.553 |
| `W-graph` ours | 94.1, 95.6, 60.8 | 101.8, 96.5, 63.9 | 96.3, 67.3, 73.9 | 52.5, 101.9, 88.4 | 84.0 → 92.5 | 1.660 → 1.738 |
| `W-graph` ours-core | 73.8, 50.6, 42.3 | 68.7, 50.0, 40.4 | 46.9, 44.1, 46.8 | 48.1, 84.2, 73.5 | 46.8 → 59.4 | 0.926 → 1.116 |

The fix does not measurably change the K=1 turn rate.
- ours ÷ upstream on `W-delta` was 0.415 → 0.435 in one A/B and 0.439 → 0.396 in the other.
- `W-graph` runs no statement the fix changed, yet its arms moved by up to 27 % between commits
  (ours-core 46.8 → 59.4). A change of that size is within this setup's noise.

The history read itself is faster in the turn. A history call 2.3 ms faster on a 24 ms turn is
about 10 % of the turn (**`inferred`**), and the repetitions vary by more than that. Medians of
the six per-repetition p50s, ms:

| `aget_delta_channel_history` statement | base | fix |
|---|---|---|
| `W-delta` K=1 call wall p50, ours (delta-arm A/B) | 10.1 | 7.8 |
| `W-delta` K=1 statement p50, ours (delta-arm A/B) | 7.5 | 5.7 |
| `W-delta` N=400, ours (delta-arm A/B) | 8.8 | 11.0 |
| `W-delta` N=400, ours-core (delta-arm A/B) | 17.7 | 11.9 |
| `W-delta` N=400, ours (four-arm A/B) | 11.9 | 9.2 |
| `W-delta` N=400, ours-core (four-arm A/B) | 12.0 | 10.4 |
| `W-send-delta` N=400, ours (four-arm A/B) | 4.7 | 2.8 |
| `W-interrupt-delta` N=400, ours (four-arm A/B) | 9.3 | 4.1 |

The N=400 rows are bimodal in both commits. In the delta-arm A/B, the `W-delta` `ours` row ran
as follows, by repetition (ab1 0, 1, 2, then ab2 0, 1, 2):
- base: 17.05, 7.80, 8.17, 18.41, 9.05, 8.47
- fix: 10.74, 4.37, 11.61, 11.16, 4.99, 11.16

The four-arm A/B splits the same way. Base ran 4.2 to 16.6 ms and fix 3.8 to 14.0 ms. The
delta-arm `W-delta` `ours` row is the only one where fix's median is higher than base's. The
next section shows why:
- the statement's cost depends on whether autovacuum has analysed the cell's tables yet;
- with statistics, the fix is never slower than base.

**Disk did not change.** On every workload and arm, the sequential N=400 `bytes/upstream` ratios
of the two commits differ by 0.03 or less. On `W-delta`, ours was 1.000 and 0.973 for base
against 0.980 and 0.968 for fix. Ours was at most 1.000× upstream on every workload in all four
runs, so it is within the ADR-0005 1.05× bar. Ours-core, which stores full copies, was at
1.035 to 1.114× on the delta workloads in both commits.

**Pending-write compression on plain graphs.** The default arms store pending writes compressed
(ADR-0036), and ours meets the bar there: `W-graph` 0.148×, `W-send` 0.110×, `W-interrupt`
0.157 to 0.160×. Storing them uncompressed was measured on `W-delta` only (above). It was not
measured on a plain graph, because `turn_profile.py` drives the `W-delta` graph only. The keep
decision rests on the `W-delta` comparison and on the bar being met everywhere with compression
on.

### With and without planner statistics

*Scratch*, on the four-arm A/B's workspace before that A/B ran, with base `66c50f9` and fix
`3ec23f6` checked out side by side.

**Isolated.** Autovacuum was off. A 400-turn `W-delta` thread was built (1,200 checkpoints).
On one database, the history statement (`DELTA_HISTORY_BY_ID_SQL`) was prepared as the fix's
text and as that text without `OFFSET 0`, which is base's, and
run at every 10th checkpoint (120 targets). The ms below are the mean per read. In brackets: the
latest checkpoint's `EXPLAIN (ANALYZE, BUFFERS)` execution ms and buffer hits.

| `ours` arm | base, custom | base, generic | fix, custom | fix, generic |
|---|---|---|---|---|
| no statistics | 16.17 (33.4 ms, 60,462, hashed) | 15.93 (32.6 ms, 60,462, hashed) | 2.91 (2.3 ms, 1,161) | 1.91 (2.4 ms, 1,161) |
| after `ANALYZE` | 2.46 (2.3 ms, 1,160) | 1.83 (2.2 ms, 1,160) | 2.54 (2.2 ms, 1,160) | 1.88 (2.2 ms, 1,160) |

`ours-core` behaves the same way:
- no statistics: base 17.53 / 16.89, fix 3.77 / 2.75;
- after `ANALYZE`: base 3.70 / 2.69, fix 3.52 / 3.10.

Once statistics exist, base gets the key-probe plan too, with the same buffers and the same time:
`OFFSET 0` blocks no cheaper plan.

**In the turn.** A 400-turn thread was driven through each commit's saver, as the sequential
`W-delta` cell does, interleaved base, fix, base, fix. The table shows the statement p50 over
392 calls, then the p50 of each 50-turn block.

| run | ours | ours, per 50 turns | ours-core |
|---|---|---|---|
| base | 18.85, 21.55 | 4.9 → 46.3, 6.6 → 48.9 | 17.02, 17.39 |
| fix | 15.80, 11.86 | 7.4 → 30.6, 4.9 → 23.1 | 13.37, 12.13 |
| base, `ANALYZE` at turn 100 | 9.19, 9.54 | 7.5 → 14.5, 8.2 → 16.2 | 8.47, 8.42 |
| fix, `ANALYZE` at turn 100 | 2.83, 2.83 | 2.0 to 3.7 from turn 100 | 3.34, 3.33 |
| fix, no `ANALYZE`, `plan_cache_mode=force_custom_plan` | 3.41 | 6.7, then 2.7 to 4.3 | 4.13 |

Autovacuum did not analyse any of these short runs. A `four_arm.py` run lasts 8 to 25
minutes, and autovacuum reaches some cells' databases while the cell is still running
(**`inferred`**: the ledger does not record when autoanalyze ran). That explains the bimodal
`ours` reps. A cell that autovacuum reaches early runs fast; one that it reaches late, or never,
runs slow.

In the turn, without statistics, the fix's statement grows with the thread. It reaches 23 to
31 ms by turn 400, although the isolated statement stays near 2.5 ms. With `force_custom_plan` it
stays flat. The cause is the generic plan: each pool connection caches its generic plan after
five custom executions, while the tables are still tiny. Nothing replaces that plan until
`ANALYZE` invalidates it (**`inferred`** from the two flat rows; the cached plan's shape was not
captured).

The turn profile at the fix (`benchmarks/results/2026-12-13-3ec23f6`, not interleaved with
`817c14b`; run record: not contended, IO `full` peak 0.0, load per core peak 0.531) gives these
turns/s:

- upstream: 104.9, 97.5, 79.1
- ours: 43.3, 49.3, 52.4
- ours-core: 51.0, 41.1, 53.8

The history read takes 10.35, 9.42, 8.64 ms of each ours turn (attributed, by repetition).

### Target

**Proposed: ours and ours-core at 0.8× upstream's `CONC W-delta K=1` turns/s or better**, as the
median of six interleaved repetitions. **Not met**: ours was 0.435× and 0.396× after the fix in
the two A/Bs. Ours-core was 0.674× in the four-arm A/B.

The figure of 0.8× is **`inferred`**. On the `817c14b` profile (ours wall 24.20 ms, upstream
12.20 ms), removing ours' excess on the history read alone (8.3 ms) gives about 0.77× by wall.
Also removing the `aget_tuple` (1.4 ms) and `aput` (1.7 ms) excess gives about 0.95×. So 0.8× asks
for the history fix and a little more.

### What is left

1. **The history statement takes about 4 to 8 ms in the turn but about 2.5 ms alone.** The
   section above traces this to the generic plan each pool connection caches while the thread is
   new (*scratch*). After `ANALYZE` the statement stays near 2.5 ms, and so it does with
   `force_custom_plan`. A real deployment gets statistics from autovacuum as its tables grow, so
   this may mostly affect fresh benchmark databases (**`inferred`**).

   Each option changes how a base statement is prepared, so it is a design decision:
   - prepare the history statement unprepared or with custom plans only, paying its planning time on
     every read: an `EXPLAIN` planning mean of 0.57 to 0.80 ms per repetition (ours and
     ours-core, ledger `2026-12-13-3ec23f6`);
   - make the statement's generic plan robust when the tables are small;
   - accept it as a benchmark artifact and analyse the tables in the harness.

   Since 2026-12-25 such a plan costs much less ([below](#a-stretch-at-a-time)).
2. **`aput` (+1.7 ms per turn) and `aget_tuple` (+1.4 ms)** are unprofiled.
3. **Recursion against upstream's two stages.** Upstream reads one page of up to 1,024 rows and
   walks it in Python. Ours walks in a recursive CTE. To read history the way upstream does
   would change the SQL's shape. That is a design decision, not part of this fix.
   [ADR-0089](../adr/0089-delta-history-reads-stretches.md) kept the walk in the database and changed
   its step.

## A stretch at a time

On 2026-12-25 the history statement changed from one checkpoint per step to a stretch of them
([ADR-0089](../adr/0089-delta-history-reads-stretches.md)). It returns the same rows.

**One read.** *Scratch*: both statements ran in turns, in random order, on the same rows and the
same connection, each with its own prepared plan, and `psql` timed them inside the database's
container. The host was shared, so read the ratio, not the milliseconds. p50 of 60 reads, base
`ac3f2eb` against `c7ec318`, on a recorded Deep Agent conversation of 300 turns and 2,100
checkpoints, which asks for `messages` and `files`:

| turn | base, ms (PG 17) | stretches, ms (PG 17) | ratio, PG 17 | ratio, PG 18 |
|---|---|---|---|---|
| 5 | 0.55 | 0.47 | 0.86 | 0.83 |
| 20 | 1.54 | 0.82 | 0.54 | 0.55 |
| 50 | 3.66 | 1.06 | 0.29 | 0.32 |
| 100 | 6.57 | 1.89 | 0.29 | 0.29 |
| 150 | 1.87 | 0.99 | 0.53 | 0.58 |
| 200 | 5.59 | 2.32 | 0.41 | 0.42 |
| 300 | 4.30 | 2.13 | 0.49 | 0.49 |

The base's time follows the hops back to the last stored `files`, which was stored at checkpoints 859
and 1,720, so it drops at turns 150 and 270.

**A Deep Agent behind a server.** *Scratch*: 100 turns over HTTP with a scripted model, on a loaded
host, twice for each version, in turns; `ba9be91` against `685506e`, turns 51 to 100, PG 17. The upstream
saver ran in the same rounds. Milliseconds of `pg_stat_statements`, and Postgres's CPU, for one turn:

| | base | stretches | upstream |
|---|---|---|---|
| one history statement (two per turn) | 5.00, 4.15 | 1.63, 1.45 | |
| all reads of the saver | 11.1, 9.3 | 4.2, 3.6 | 4.6 to 5.6 |
| Postgres CPU | 25.6, 22.5 | 17.0, 14.8 | 13.7 to 19.2 |

The time of a whole turn varied more between equal runs, 101 to 139 ms for upstream, than between the
versions.

**Planning.** `psql` with one long-lived plan hides what planning costs. Postgres plans a statement
anew at each execution while the cached plan's estimate is above the average of those before, and
the stretch statement takes longer to plan than the walk: 0.30 against 0.20 ms. Its first version
(`d755d54`) was estimated at 5,900 while the benchmark's tables were young and at 10,000 after their
first `ANALYZE`, because the planner expects `EXISTS` to fail half the time. So the connections of a new
database planned nearly every read anew, 83 of 84 on one, and a chat with short walks was slower than
before. With a join in place of `EXISTS`, and `cardinality(...) > 0` in place of `<> '{}'`, the estimate
is 2,210 and then 2,290, and a connection plans 8 to 18 of its reads anew. With the walk it was mostly 12
to 33.

*Scratch*, on Coder: a `W-delta` graph ran, then the saver read the histories of 112 of its checkpoints
three times with each statement, in random order, on connections used by the graph. The statement's
time as the client saw it, p50, and the difference per read with its 95 % interval (PG 16):

| version | arm | base, ms | stretches, ms | difference per read, ms |
|---|---|---|---|---|
| `d755d54` | ours | 5.33 | 6.45 | +1.17 [+0.89, +1.51] |
| `d755d54` | ours | 5.34 | 5.84 | +0.61 [+0.44, +0.84] |
| `d755d54` | ours, no patches | 6.98 | 7.94 | +1.07 [+0.69, +1.48] |
| `c7ec318` | ours | 7.32 | 6.27 | −0.52 [−1.29, −0.04] |
| `c7ec318` | ours | 5.04 | 4.23 | −0.71 [−0.98, −0.44] |
| `c7ec318` | ours, no patches | 8.40 | 7.69 | −0.60 [−1.01, −0.19] |

**The four-arm benchmark.** `just bench-ab ba9be91 685506e` on Coder, the delta arms at 400 turns
([table](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-25-685506e-stretch-delta-ab2/_ab.md)). The host was not steady:
upstream's own reads were 24 % faster in the second commit's runs. One case is outside the noise, tables
without statistics with patches on: the statement's p50 12.9 → 6.0 ms and the whole read's 24.5 → 16.7 ms.
No case is slower outside the noise, and the bytes stored are the same.
Every arm at 100 turns and up to 32 threads
([table](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-25-685506e-stretch-all-ab2/_ab.md))
gives the same picture: without statistics 7.0 → 4.3 ms, and otherwise no gain or loss that the host's drift
does not explain. In that run the second commit's turns fell in slower minutes, also on `W-graph`, which
never sends this statement: upstream's `get` was 32 % slower there.

**Tables that were never analysed.** *Scratch*: `auto_explain` logged the history reads of the
benchmark's own `W-delta-nostats` cell (400 turns, PG 16, patches on). Most of the pool's connections
cached a plan that finds pending writes through the `(thread_id)` index, before and after the change:

| plan | base | stretches |
|---|---|---|
| writes by `(thread_id)` | 256 reads, 3,952 blocks, 8.99 ms | 260 reads, 434 blocks, 2.11 ms |
| writes by the primary key | 35 reads, 540 blocks, 1.04 ms | 34 reads, 336 blocks, 0.84 ms |

`EXPLAIN` of a generic plan at 91 table sizes, up to 1,440 checkpoints, shows when that happens: while
`checkpoint_writes` holds about 60 to 290 rows. It was the same on PG 15, 16 and 18. At no size
were `checkpoints` or `checkpoint_blobs` read through their `(thread_id)` indexes.
