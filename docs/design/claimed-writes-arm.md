# The already-claimed `aput_writes` arm (2026-12-13)

[Issue #50](https://github.com/davidallada/open-postgres-checkpointer/issues/50) asked what a
fenced root `aput_writes` costs when its run already holds the claim
([ADR-0047](../adr/0047-fence-aput-writes.md)), measured on the parallel-`Send` case, with the
statement to change only if the cost shows.

**Result:** the statement's own work does not show. The claimed arm runs no `nextval`, and its
head-row `UPDATE` costs about 0.02 ms of server time and 72 bytes of WAL per call. The only cost
that shows is a wait for the head-row lock, about 1.4 ms per claimed call on the plain-graph `Send`
case. That wait does not lengthen a turn. It is the lock that closes the
[issue #36](https://github.com/davidallada/open-postgres-checkpointer/issues/36) window, so under
the default `durability="async"` every option that keeps the fence keeps the wait. The statement
stays as it is, and the item is dropped unless a decision below is taken.

Numbers are **`measured`** unless labelled **`inferred`** ([labels](README.md#labels-on-numbers)).

## Run

| | |
|---|---|
| Ledger | [`benchmarks/results/2026-12-13-66c50f9/`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-13-66c50f9) |
| Commit | `66c50f9`, clean in both runs |
| Host | Coder workspace (template `agent`), one job at a time; the run record sees the node's 24 CPUs and `mem_total_kb` 96,437,744 (`four_arm.py.json`) |
| Server | A `postgres:16` testcontainer in each run. The four-arm run record (`four_arm.py.json`) records 16.16, `default_toast_compression=pglz`, `fsync` and `synchronous_commit` on, and the server checkpoint count. The attribution run records only its server version (16.16) and `default_toast_compression=pglz` (`issue50_claimed_ab.out` line 2): no `fsync` or `synchronous_commit` fact and no server checkpoint count of its own |
| Versions | langgraph 1.2.24, langgraph-checkpoint 4.3.2, langgraph-checkpoint-postgres 3.2.0, psycopg 3.3.9, Python 3.13.14 |
| Four-arm run | `just bench` (the `four-arm` case): `four_arm.py.out` / `.json`, PASS, 2,887 s, `contended: false` (peak load per core 0.435, peak PSI IO `full avg10` 1.31 %); the server started 169 requested and 0 timed checkpoints while it ran, with no attribution to timed windows (`four_arm.py.json` `checkpoints`) |
| Attribution run | `issue50_claimed_ab.py.txt` (the script, run as `uv run python <script> --n 400 --reps 3 --samples 500` from the repo root) → `issue50_claimed_ab.out`, 368 s, `contended: false` (peak load per core 0.252, peak PSI IO `full avg10` 0.59 %). Not a `run_all.py` case, so it has no run record: its commit and host lines are the script's own output (`issue50_claimed_ab.out` lines 1 and 1008–1009) |

The attribution script is benchmark-local. It swaps the two writes statements in its own
process for a variant whose already-claimed arm only reads the head row: no `nextval`, no
`UPDATE` and no row lock (the "short-circuited" variant: a plain read, option 3a below). Nothing in `src/` changes, and it adds no
option.

## Which calls take the claimed arm

On `W-send` (each turn: the input, the chat reply, then a `Send` to 4 parallel workers), every turn
after the first makes 6 root `aput_writes` calls. The first one claims the head (1 of 6). The
reply's write and the 4 workers' writes find the claim already held (5 of 6). The first turn has no
checkpoint to read, so it carries no token and its 6 writes are unfenced. Over 400 turns × 3
repetitions this is 1,197 claiming, 5,985 claimed and 18 unfenced calls.

## Server cost of the claimed arm

These figures come from `EXPLAIN (ANALYZE, BUFFERS, WAL)` of the shipped statement on a thread
that holds the claim. The statement is a captured claimed call (an `INSERT_WRITES_SQL` of one
`messages` write) with a new `task_id` each time, 500 samples per variant, the variants interleaved.

| | Shipped | Short-circuited |
|---|---|---|
| `next_seq` CTE loops (`nextval`) | 0 | 0 |
| `opc_head_seq` advance per call | 0 | 0 |
| `UPDATE opc_thread_head` node, p50 | 0.023 ms | — (not run) |
| WAL from the `UPDATE`, p50 | 72 B (1 record, no full-page image) | 0 B |
| Shared blocks dirtied by the `UPDATE` | 0 (the page was already dirty) | — |
| Execution time, p50 | 0.163 ms | 0.168 ms |
| Plain execute, client wall, p50 (2,000 samples) | 0.760 ms | 0.885 ms |

**The claimed arm does not call `nextval`.** The issue (from `_sql.py` at `v1.1.0`) assumed it
does. `next_seq` is `MATERIALIZED`, but Postgres evaluates a CTE only when it is read. In the
claimed arm, `claimed` reads it only in `CASE` branches that are not taken, and `created`
inserts no row (the plan shows `next_seq` and `parent` with 0 loops). A positive control in the same run, the claiming arm (a new `read_id` at the
current `seq`), shows `next_seq` executed once and the sequence advanced by 1.

In isolation the shipped statement is not slower than the variant. The variant's extra
`EXISTS` subquery costs about as much as the `UPDATE` it skips.

## In-graph cost on the parallel-`Send` case

The shipped statement and the short-circuited variant run on our saver (`ours` arm) through
`four_arm.py`'s own `W-send` and `W-send-delta` workloads (`_greenfield.run_cell`, N = 400,
3 repetitions, variants interleaved and rotated). The table gives the claimed calls only, with
the p50 and its 95 % interval.

| Workload | Claimed calls | Shipped | Short-circuited | Shipped − short |
|---|---|---|---|---|
| `W-send` wall | 5,985 | 11.05 ms [10.88, 11.23] | 9.62 ms [9.41, 9.81] | **+1.43 ms** p50, +1.24 ms mean |
| `W-send` statement (pool wait excluded) | 5,985 | 6.01 ms [5.85, 6.19] | 3.57 ms [3.42, 3.70] | +2.45 ms p50, +1.59 ms mean |
| `W-send-delta` wall | 5,985 | 5.05 ms [5.01, 5.10] | 5.30 ms [5.26, 5.35] | −0.25 ms p50 |
| `W-send-delta` statement | 5,985 | 1.85 ms [1.84, 1.87] | 1.98 ms [1.96, 2.00] | −0.13 ms p50 |

| Workload | Share of all `aput_writes` wall | 400-turn run, mean of 3 (shipped / short) |
|---|---|---|
| `W-send` | **8.8 %** (claimed calls' summed wall falls 72,775 → 65,384 ms of 84,000 ms) | 24.0 s / 24.1 s |
| `W-send-delta` | none (shipped is the faster) | 31.7 s / 31.6 s |

The attribution run counted no server checkpoints. A checkpoint inside its windows is not ruled
out, so the conclusions that rest on small differences are not settled by this run alone: the
unchanged run times (24.0 vs 24.1 s, 31.7 vs 31.6 s), and the shipped statement being the faster
on `W-send-delta` (−0.25 ms p50 wall, −0.13 ms statement).

The claimed arm's server work is 0.02 ms. Most of the 1.4–2.4 ms it adds on `W-send` is therefore
waiting for the head-row lock, not work (**`inferred`**: by elimination, the lock holder was not
traced). Two writers can hold the row when a claimed write arrives. One is `PUT_SQL`, which
updates the head row early in its statement (`_sql.py:95`) and holds the lock until commit,
including its blob inserts. Under LangGraph's default `durability="async"`, the previous step's
`aput` can still be running when the next step's writes arrive. The other is a sibling `Send`
worker's claimed write. The effect shows on the plain graph, where a put rewrites the whole
`messages` value (ours `aput` p50 14.1 ms on `W-send` in the four-arm run). It does not show on the
`DeltaChannel` graph, where a put is small (3.3 ms). The run times do not move. The wait overlaps
work the turn waits for anyway.

For context, the four-arm run's `aput_writes` per arm on `W-send`, repetition 0
(`four_arm.py.out`): upstream 20.77 ms p50 (of which 16.12 ms waits on 3.2.0's saver-wide lock),
upstream pipeline 21.75 ms, ours 10.11 ms, ours-core 14.96 ms. On `W-send-delta`: upstream
5.20 ms, ours 4.89 ms, ours-core 4.53 ms.

## Options, if the per-call wait is ever worth removing

Every option changes a base path (`aput_writes` on fenced root writes). Each needs an ADR, and a
benchmark under the rule. Options 2, 3a and 3b also change expiry: they stop claimed writes from
advancing `touched_at`, so a long fan-out run looks idle from its first write rather than its last
([fence-and-expiry.md §3.1](fence-and-expiry.md#31-model), [ADR-0023](../adr/0023-expiry-under-live-run.md)).

A non-key `UPDATE` (a put's head move, a new claim) takes `FOR NO KEY UPDATE`. That lock blocks
`FOR SHARE` and stronger locks, but not `FOR KEY SHARE`. The delete and the sweep take
`FOR UPDATE`, which blocks every row lock
([Postgres docs §13.3.2](https://www.postgresql.org/docs/current/explicit-locking.html#LOCKING-ROWS)).

| Option | What it removes | What it costs |
|---|---|---|
| **1. Keep the statement (recommended)** | Nothing | Nothing. Turn time is unchanged, and the server work is 0.02 ms and 72 B of WAL per call |
| 2. Check the claim with `SELECT … FOR SHARE` instead of `UPDATE` | The new tuple version (72 B WAL, HOT). Under `durability="sync"`, also the wait: there the previous step's put has committed before the step's writes arrive, so the only head-row contention left on the claimed arm is between sibling `Send` workers' `UPDATE`s, and `FOR SHARE` locks do not block each other (**`inferred`**, sync not measured) | Under the default `durability="async"` the wait stays, because `FOR SHARE` still waits for an overlapping put's `FOR NO KEY UPDATE`. It keeps the fence (a rival claim's `UPDATE` waits for it). It still writes a lock record and dirties the page. 4 parallel sharers create a MultiXact (**`inferred`**). `touched_at` stops advancing |
| 3a. Check the claim with a plain read (the measured variant) | The wait: −1.4 ms p50 per claimed call on `W-send`, nothing on `W-send-delta` | **Breaks delete and sweep.** The write holds no head-row lock. `adelete_thread` / `aprune(strategy="delete")` (`DELETE_LOCK_SQL`, `FOR UPDATE`, `_sql.py:838`) do not wait for it, and `asweep_expired` (`SWEEP_LOCK_SQL`, `FOR UPDATE SKIP LOCKED`, `_sql.py:885`) does not skip it. Its `checkpoint_writes` rows can then commit after the delete's snapshot and stay with no head row, where no sweep finds them. That is the case `_ensure_head`'s `FOR KEY SHARE` exists to prevent (`_sql.py:14-35`). It also reopens the issue #36 window, as in 3b (**`inferred`** from those statements; not run). `touched_at` stops advancing |
| 3b. Check the claim with `SELECT … FOR KEY SHARE` | The wait behind an overlapping put, since `FOR KEY SHARE` does not conflict with `FOR NO KEY UPDATE` (**`inferred`**, not measured) | Keeps the conflict with `FOR UPDATE`, so delete and sweep wait for or skip the write, as they do for `_ensure_head`. Reopens the issue #36 window: a rival run's claim does not wait for this lock, so it can commit after this write's check and before its insert, and both runs' writes land (**`inferred`** from the lock table). This supersedes ADR-0047's guarantee. It still writes a lock record. Parallel sharers create a MultiXact (**`inferred`**). `touched_at` stops advancing |

Option 3a breaks a base guarantee outright. Option 3b trades the fence for latency that the
measured turn time does not show. Option 2 keeps the fence but saves nothing under the default
`durability="async"`. None is proposed. Reopen this only if an application shows `aput_writes`
wall time on its critical path, for example under `durability="sync"`, where steps do not overlap.
There the remaining claimed-arm contention is between sibling `Send` workers' `UPDATE`s, which
option 2 would remove while keeping the fence (**`inferred`**, not measured here). It would still
need an ADR for `touched_at`.

## Reproduce

    just bench                                       # the four-arm ledger run
    uv run python benchmarks/results/2026-12-13-66c50f9/issue50_claimed_ab.py.txt \
        --n 400 --reps 3 --samples 500               # the attribution run, from the repo root
