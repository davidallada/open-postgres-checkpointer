# Benchmarks

Harnesses that measure this saver against upstream's `langgraph-checkpoint-postgres` on disk
and speed, a runner that runs them as named cases, and the ledger that keeps quotable results.

## Quick start

You need Docker (or a Postgres of your own, see [Server](#server)) and the dev dependencies
(`just install`, or `uv sync --all-groups`).
The harnesses run on Linux with glibc only (peak RSS comes from `/proc` and `malloc_trim`); on macOS or
Windows, run them inside the dev container.

    just bench-case --list                      # the cases and what each runs
    just bench-case smoke                       # every arm at toy sizes: checks the setup
    just bench-case core                        # one case at its own sizes
    just bench-case core -- --long-steps 500    # the same with your sizes
    just bench-case quick --pg 17               # on a Postgres 17 container
    just bench-case quick -- --arms ours,upstream

A case runs one harness in a fresh Postgres container, prints a summary per harness and
leaves your working tree untouched; the harness's full output stays in a temporary directory
the run names. `smoke` takes a few minutes or less on a laptop and proves only that
everything runs; its sizes are too small to measure anything.

## Cases

Each case is one harness plus its arguments, declared once in `CASES` in `run_all.py`.

| Case | Harness | What it runs |
|---|---|---|
| `smoke` | `four_arm.py` | Every arm at toy sizes: a 30-turn chat thread, 2 threads at once |
| `quick` | `four_arm.py` | A 100-turn chat thread (2 repeats), also with a `Send` fan-out and an interrupt each turn, then 1 and 8 threads at once on one saver; the sync savers |
| `four-arm` | `four_arm.py` | A 400-turn chat thread (3 repeats), also with a `Send` fan-out and an interrupt each turn, then 1, 8 and 32 threads at once; the sync savers |
| `core` | `core_set.py` | Core-set 1–3: 1 and 10 MB appends; six ways a value changes; a 5,000-step thread with its disk growth curve and whole-history reads |
| `core-b1`, `core-b2` | `core_set.py --benches 1` (or `2`) | Core-set 1 or 2 alone |
| `core-b3-<graph>` | `core_set.py --benches 3 --long-kinds <graph>` | Core-set 3 on one graph, `plain`, `delta` or `mixed`, with both its savers |
| `large` | `large_threads.py --warm` | 1, 3 and 10 MB agent/tool threads; 50 threads under a bounded base cache |
| `history` | `core_set.py --benches 4` | Reads 0 to 2,000 checkpoints behind the head, at snapshots, at random and after a fork |
| `fleet` | `core_set.py --benches 5` | 60 threads of 1–3 MB round-robin: one saver, two savers, alternating branches, a restart |
| `concurrency` | `core_set.py --benches 6` | 100 tiny threads at once, the same beside one 50 MB put, a burst of 1,000 one-step threads |
| `supervisor` | `core_set.py --benches 7` | A subgraph call each step and a `Send` fan-out to 50 workers |
| `retention` | `core_set.py --benches 8` | Pruning while writing: never, after each run, `keep_last=3`, a racing prune loop |
| `small-values` | `core_set.py --benches 9` | Tiny appends, 200 B–2 KB dicts, values either side of 256 B, wide states |
| `listing` | `list_index.py` | Thread listing at 1,000–100,000 threads, and the write cost of its index |
| `soak` | `soak.py` | 3 hours of 16 threads at once of a tool-calling agent (a subgraph, interrupts, `Send`) on our saver: RSS, `stats()`, `ext` reads and database bytes each minute, then `opc-calibrate` |
| `turn-profile` | `turn_profile.py` | One `DeltaChannel` chat thread (K=1) per arm, analysed and never analysed: each turn's wall time split over the saver calls in flight, the history statements' plan counts and `EXPLAIN` times; disk of a 400-turn thread with pending writes compressed and plain |

The core-set benchmark results are recorded in
[core-set-results.md](../docs/design/core-set-results.md).

**Your own sizes.** Arguments after `--` go to the harness after the case's own, and the
later value of a flag wins. Every harness lists its flags with `--help`, for example
`uv run python benchmarks/core_set.py --help`. Some useful ones:

| Harness | Sizes |
|---|---|
| `four_arm.py` | `--ns` turns per thread, `--reps`, `--ks` threads at once, `--conc-steps` |
| `large_threads.py` | `--sizes` MB per thread, `--k` threads in the memory bound |
| `core_set.py` | `--benches`, and per benchmark: `--big-mb`, `--big-steps`, `--change-steps`, `--long-steps`, `--long-every`, `--long-kinds`, `--deep-steps`, `--fleet-threads`, `--fleet-mb`, `--mice`, `--elephant-mb`, `--burst`, `--sup-steps`, `--fanout`, `--retain-steps`, `--small-steps`, `--small-bytes`, `--cache-mb` |
| `list_index.py` | `--ns`, `--reps`, `--ks`, `--conc-steps`, `--fanout`, `--list-threads`, `--list-per-thread`, `--list-hot` |
| `soak.py` | `--minutes`, `--threads` threads at once, `--sample-s` |
| `turn_profile.py` | `--steps` turns per thread, `--reps`, `--disk-n` turns of the disk thread |

Runner flags go before the `--`: `--pg VERSION`, `--ledger`, `--tag NAME`,
`--timeout SEC` (each case has its own default; a harness run by name gets its longest
case's default, else 1800 s), `--jobs N` (below) and `--quiet` (no
summary).

## Parallel runs (`--jobs`)

`--jobs N` runs up to N harness processes at once against the one server: every harness's
databases carry its own prefix (`opc_bench_j<i>_…`), so none drops another's, and the
throwaway container gets `max_connections` of 100 per job. A harness named with no
arguments of its own that has parts runs as those parts: `core_set.py` as one process per
default benchmark (`core_set.py.b1` … `.b3`, each its own `.out`, `.json` and cells). A run
record's `checkpoints` is `null`, since the server's count is no longer one harness's.

Use it for what does not depend on timing; time with one job:

    just bench "all --jobs 8"   # verdicts, round-trips, counts, used bytes: hours, not days
    just bench all              # timings: one harness at a time, the only ones to quote

Harnesses running at once on one server slow each other: `--jobs` timings are contended and not quotable; used bytes are unaffected.

Too many jobs fail harnesses that pass alone. Read a `PoolTimeout` under `--jobs` as an overloaded server; re-run that harness
alone before treating it as a fault.

## Arms

The benchmark rule compares four arms. `--arms` names them:

| `--arms` name | Saver | Graph |
|---|---|---|
| `upstream` | upstream's `AsyncPostgresSaver` | a plain `add_messages` channel |
| `upstream-delta` | upstream's `AsyncPostgresSaver` | a `DeltaChannel` |
| `ours` | this package's `AsyncOpenPostgresCheckpointer` | a plain `add_messages` channel |
| `ours-delta` | this package's `AsyncOpenPostgresCheckpointer` | a `DeltaChannel` |

A saver's variants run with its arm: `upstream pipeline` (upstream on one connection in
pipeline mode) with `upstream`, and `ours-core` (our saver writing full copies only) and the
bounded-cache `ours <N>MB` arms with `ours`. `--arms` takes a comma list and defaults to all
four. `four_arm.py`, `large_threads.py` and `core_set.py` accept it, so every case but
`listing` and `soak` (our saver only) and `turn-profile` (its own fixed delta arms) does; a
harness without it rejects the flag.

Every arm runs on a pool of `POOL_SIZE` connections (`_greenfield.py`), except
`upstream pipeline`: upstream refuses a pool together with a pipeline
(`langgraph/checkpoint/postgres/aio.py:57-60` in `langgraph-checkpoint-postgres` 3.3.0).
Up to 3.2.0 upstream's async saver took one saver-wide lock around every cursor, so its pool arms used
one connection at a time. Since 3.2.1 it takes it only on a single connection: its pool arms run their calls at
once and record a lock wait of 0, and `upstream pipeline` still locks. Its sync saver locks in both.
A ratio to upstream under concurrency holds only for the version in the run's `_env.json`.

`four_arm.py` runs each graph in three shapes, sequentially: the chat turn (`W-graph`,
`W-delta`), the reply then `Send`ing to parallel workers (`W-send`, `W-send-delta`), and the
reply node stopping at an `interrupt` that the turn resumes (`W-interrupt`,
`W-interrupt-delta`), and `W-delta` once more on tables never analysed (`W-delta-nostats`,
the [fairness](#the-benchmark-rule) rule's statistics condition). Its concurrent runs use the
chat turn only. Besides `aput` and
`aget_tuple`, every arm times `aput_writes` and, on a `DeltaChannel` graph,
`aget_delta_channel_history`: wall time, then upstream's lock wait or our saver's split
(`<op>_ms`, `<op>_lock_wait_ms`, `<op>_<part>_ms`).

It also runs the sync savers, `upstream sync` (upstream's `PostgresSaver`) and `ours sync`
(`OpenPostgresCheckpointer`), on the plain graph through `graph.invoke`, each on a pool of
`POOL_SIZE`: one thread (`W-graph-sync`, `put_ms` and `get_tuple_ms`), then 1 and
`POOL_SIZE` threads at once (`W-graph-sync-concurrent`). `--arms upstream` and `--arms ours`
select them. They record speed only: each writes the rows its async twin writes.

## Server

- **A throwaway container** (the default): one `postgres:16` testcontainer per run, shared by
  its harnesses and removed at exit. `--pg 17` (or `OPC_POSTGRES_VERSION=17`) picks another
  major version.
- **Your own server:** set `DATABASE_URI`. Each harness creates databases on it, every one
  named with the prefix `opc_bench_` (such as `opc_bench_core_b1_plain_1mb_ours`), and
  **drops an existing database of the same name first**; it never touches a database without
  that prefix. Still, point it at a server you can use for this. It needs
  `CREATEDB` and the `pg_freespacemap` extension. `--pg` is an error with `DATABASE_URI` set.

## Output

After each harness the runner prints one table per workload and size (`n`) from the cells
the harness recorded. A trimmed `smoke` summary looks like this (a run on a busy machine,
not a result):

    ## four_arm.py: PASS in 23s (/tmp/opc-bench-qeztgpyb/four_arm.py.out)
    disk: used bytes (free space left out) above the arm's empty schema, where recorded; x up: ratio to the upstream arm on the same rows
    W-graph  n=30
      arm                   upstream tbl    ours tbl          disk   x up  put p50/p95 ms   x up  get p50/p95 ms
      upstream                 1,015,808           0       884,736  1.00x       2.98/5.55  1.00x       1.75/2.71
      upstream pipeline          917,504           0       786,432  0.89x       3.24/6.72  1.09x       2.19/5.23
      ours                       679,936     212,992       647,168  0.73x       2.69/3.79  0.90x       2.17/2.95
      ours-core                1,048,576     155,648       958,464  1.08x       2.88/4.31  0.96x       1.75/2.36
    ...
    # bench summary: 1 passed, 0 failed (22.9s total)
    # WARNING: host contended (load/core peak 0.3, io full peak 80.58) — timings in this run are NOT a valid performance measurement; exact counts are unaffected.

- `upstream tbl` / `ours tbl`: bytes of upstream's four tables and of every `opc_*` table
  (heap, TOAST and indexes) after `VACUUM`. A table counts with its indexes, so on our arms
  `upstream tbl` includes our listing index on `checkpoints` (`opc_checkpoints_root_latest`).
- `disk`: the most specific figure the harness recorded: used bytes (free space left out)
  above the arm's empty schema, else bytes above the empty schema, else used bytes, else the
  raw total.
- `put` / `get`: `aput` and `aget_tuple` p50/p95 in ms (a sync saver's `put` and
  `get_tuple`), every repeat pooled.
  The timings are closed-loop: each call starts when the one before it returns, so a
  server stall delays the calls behind it without being counted against them. p95 and p99
  compare arms on the same loop; they are not the tail a service would see at a fixed
  request rate.
- `x up`: the ratio to the `upstream` arm in the same table (`upstream sync` in a sync
  savers' table).
- The warning appears when the host was busy at any sample, during a harness included: peak
  load per core of 0.7 or more, or a PSI IO "full avg10" of 10 % or more (`_facts.py`). Its
  timings are not a measurement.

Each harness's own output (`.out`) has more: client CPU, peak RSS growth, stored
value kinds, the concurrent split of each `put`. Every harness that measures disk also
records the used figure, which subtracts heap and TOAST free space (`pg_freespacemap`, read
after `VACUUM`): `used_bytes_above_empty_schema` beside `bytes_above_empty_schema`, else
`used_bytes` beside `total_bytes`; `core_set.py` adds `table_free_bytes:<table>`. Writers on
different pool connections each fill their own insertion page, so a saver that writes
concurrently shows free space that is not stored data, and so does a run on a busy server.
Compare arms on the used figure. The map is approximate (1/256
of a page). The records committed in `results/` before this paragraph was written, and any run
of a commit without it, subtracted the empty schema's free space twice from
`used_bytes_above_empty_schema` (and `core_set.py`'s printed `used-above-empty`): those figures
are lower than today's by that free space (about 8 KB for upstream and 16 KB for ours on
Postgres 16), so don't compare old and new ones byte for byte.
`core_set.py`'s `encrypted` change mode needs pycryptodome, from the
`bench` dependency group (`just sync` installs every group), and is skipped without it.

## Running a harness by name

`just bench <name>` runs any harness by name (or unique prefix) with your arguments after
`--`, and always writes the ledger.

| File | Role |
|---|---|
| `run_all.py` | The runner: cases, harness discovery, summaries, the ledger and its validation |
| `_ab.py` | `just bench-ab`: two commits interleaved, and the table of every repetition |
| `_server.py` | The server: `DATABASE_URI`, else one throwaway testcontainer |
| `_facts.py` | Server settings, host load, commit and dependency versions recorded with every result |
| `_stats.py` | Quantiles, the median's interval and comparisons; refuses a latency cell with too few samples |
| `_greenfield.py` | Shared machinery: arms, workloads, the synthetic conversation, the byte measurement |
| `results/schema.json` | JSON Schema for every ledger record |
| `_coder_run.py` | Starts a ledger run detached on a Coder workspace, with its manifest ([below](#detached-runs-on-coder)) |

## The benchmark rule

A speed or disk claim about this saver records:

- **all four arms:** upstream; upstream on a `DeltaChannel` graph; ours on the plain graph; ours
  on the `DeltaChannel` graph;
- **both speed and disk:** bytes per table after `VACUUM` including our side tables and
  indexes; `put` and `get_tuple` p50 and p95; client CPU; peak RSS;
- **fairness:** the same pool size on every arm, upstream with and without pipeline mode,
  Postgres compression at its default, sequential and concurrent workloads reported apart, so
  the effect of upstream's lock (on every arm up to 3.2.0) is not credited to our SQL; planner statistics a fixed
  condition of each timed run (`four_arm.py`, `turn_profile.py`, and `list_index.py`'s
  sequential runs; not yet the other harnesses): the run's first quarter of turns is not
  timed, then its tables are analysed (`ANALYZE`), so the timed turns start with statistics
  whether or not autovacuum has reached the tables yet. Autovacuum stays on, so it can
  analyse them again during the timed turns. The
  never-analysed case is its own workload, `W-delta-nostats` (autovacuum off on its tables).
  Every harness that times the latest checkpoint's `get` (`_greenfield.timed_reads`:
  `four_arm.py`, `list_index.py`, `turn_profile.py`, `core_set.py` and `large_threads.py`)
  first runs `POOL_SIZE` × 6 untimed reads, so no timed read is planned afresh after an
  `ANALYZE`; `core_set.py` warms its latest-state reads the same way. `core_set.py`
  benchmark 4's history reads are not warmed: they run on a new saver, as a time-travelling
  reader would.
  The `.out` header states the condition and the run record's `server.settings` the
  server's `autovacuum`;
- **provenance:** a clean commit, an uncontended host, results in the ledger. A dirty or
  contended run is not quoted.

### Comparing two commits (`just bench-ab`)

An A/B between two commits runs both on one host, interleaved, and quotes the table it writes:

    just bench-ab <base> <fix>                                 # every arm, as the rule asks
    just bench-ab <base> <fix> -- --ks 1 --reps 3              # your harness arguments
    just bench-ab <base> <fix> --tag second                    # keep a second A/B beside the first
    just bench-ab --summarize <dir> <dir> ...                  # table runs already in the ledger

It runs the `four-arm` case on a clean clone of each commit in the order base, fix, base, fix,
so a drifting host does not land on one side only. Each run is an ordinary ledger directory,
`<date>-<sha>-ab1` and `-ab2`, copied into `benchmarks/results/`. An A/B whose directories are
already there stops before it runs; `--tag NAME` names them `-NAME-ab1` and `-NAME-ab2`. A failed run stops the A/B; its
directory is copied to the temporary directory as `opc-ab-failed-<run>`, never into the ledger. With no harness arguments
every arm runs, upstream with and without pipeline mode; arguments that narrow the arms narrow
what the result can claim.

It then prints one table over every repetition of every run and writes it to the last run's
`_ab.md` (last by each run record's `ts`, in whatever order `--summarize` names them; a table
already there is never replaced): for each line, arm and metric, the number of repetitions, the median, min..max and
spread (max - min) of base and of fix, the change in the median, and a `note` column flagging
noise-dominated rows (`noise`, when `|change| <= max(base_spread, fix_spread)` with non-zero
spread) and per-side outlier repetitions (`base outlier` / `fix outlier`, when a side has
`n >= 3`, median `>= 0.5`, and a repetition at least `2x` from its median on a central timing or
rate metric). It lists the runs in
the order they ran (by each run record's `ts`), with each one's commit, verdict, `dirty`,
`contended` and IO peak from its run record. Quote that file, not numbers worked out by
hand. The table reads each run's output, named by its run record's `stdout_path`, because
the cells files are not committed: the `rep=<n>` lines of `four_arm.py.out` and the
`steps=<n>` lines of `core_set.py.out`. A directory without exactly one run record is
refused, and so is a repetition line it cannot read or one that names a metric twice (the
`core_set.py` benchmark 6 lines committed before its elephant metrics got their own names).

`get` latencies, and `core_set.py`'s `state` latencies, of a commit from before the untimed
warm-up above are not comparable with later ones: that commit's timed reads include each pool connection's first plans after the
`ANALYZE`. An A/B across that change measures the warm-up, not the fix.

### Detached runs on Coder

An ephemeral Coder workspace is the uncontended host (AGENTS.md, "Where to run it"). The agent
that starts a run does not wait for it: it starts the run, keeps the manifest and hands back. A
collector (the same agent later, or another one) finishes the run, whether it passed or failed.
Every step is an MCP call (the `coder-workspaces` skill). `benchmarks/_coder_run.py` is the only
part that runs on the workspace. Linux only.

1. **Start.** Create the workspace (template `agent-kata`, `persistence: "ephemeral"`,
   `cpu: "4"`, `memory: "8"`, `disk: "40"`, the public repo as `git_repo`). Docker is on by
   default. This microVM has no `/proc/pressure`, so `host.contended` judges its load only; read
   the `steal` field of `/proc/stat` before and after a run too (under 1 % of the CPU time, seen
   2026-12-25). Check out the commit and run `uv sync --locked --all-groups`. Copy the script
   outside the checkout, from `origin/main`, so an older commit can use it and the tree stays
   clean. Then make one call from the repository root:

       mkdir -p ~/opc-bench
       git show origin/main:benchmarks/_coder_run.py > ~/opc-bench/_coder_run.py
       uv run python ~/opc-bench/_coder_run.py start --case supervisor --tag mytag

   `start` takes the arguments of `just bench`, starts `run_all.py --ledger` with them in a
   session of its own, writes `~/opc-bench/manifest.json`, prints it and returns. Put the
   printed manifest in your handback, then hand back.
2. **Collect.** Run each step even after a failed run:
   1. Run `uv run python ~/opc-bench/_coder_run.py wait` from the manifest's `cwd`, with
      `coder_workspace_bash`'s `timeout_ms` at 60000. A call through the MCP gateway fails
      after about 60 s, whatever `timeout_ms` says: a 50 s call returned and a 75 s call did
      not (seen 2026-12-13). So `wait`'s own `--timeout` (default 45 s) ends the call first.
      `wait` returns when the run is over and prints the exit record (below). If the run is
      still going at `--timeout`, it exits 1. Then hand back and collect later; do not loop
      on it.
   2. `coderfiles-download` with the exit record's `ledger_dir` (and the manifest's `log` too,
      if the run failed). Run the curl it returns, piped into `tar -x -C benchmarks/results`.
   3. `just bench-check` validates the new run record.
   4. Delete the workspace with the manifest's `delete` call. Then check that
      `coder_list_workspaces` no longer lists it.

The manifest (`~/opc-bench/manifest.json` on the workspace):

| Field | What |
|---|---|
| `workspace` | `name` and `id` of the workspace, from `CODER_WORKSPACE_NAME` and `CODER_WORKSPACE_ID` |
| `commit` | The full sha the run is on |
| `cwd`, `command` | Where the run started and the exact command (`run_all.py --ledger <args>`) |
| `log` | The runner's stdout and stderr, `~/opc-bench/run.log` |
| `exit` | The exit record that the run writes when it ends, `~/opc-bench/exit.json` |
| `started_at` | UTC time of the start |
| `delete` | The MCP tool and arguments that delete the workspace |
| `pid` | The detached process. `wait` reports a run as over if this process ended (or is a zombie) without an exit record, for example because it was killed |

The exit record (`~/opc-bench/exit.json`) is written whole when the run ends. It has
`exit_code`, `finished_at`, and `ledger_dir`: the directory the run wrote, from the
`# ledger:` line the runner printed, or `null` when the runner stopped before it printed one.

A workspace holds one run: `start` refuses when a manifest is already there. Setup on a fresh
workspace takes about 18 s: the workspace is ready, with the repo cloned, 6.5 s after it is
created; then `uv sync` takes 7.3 s and the `postgres:16` pull 4.2 s (seen 2026-12-13). A
prebuilt image would save only the last 11.5 s.

### The release baseline, fanned out

The release baseline is `BASELINE` in `run_all.py`: one ledger run of each of its cases, each
on its own workspace, all at one commit, so the baseline takes about as long as its longest
case. Benchmark 3, most of the baseline's time
([core-set-results.md](../docs/design/core-set-results.md#where-benchmark-3s-time-goes--measured)),
runs as one case per graph, each with both savers, so the two savers it compares share a host.

1. **Start.** Create one workspace per case and set each up as in step 1 above. Two workspaces
   with the same `/proc/sys/kernel/random/boot_id` share a node: delete one and start its case
   later. On each, start its case under its own name as the tag:

       uv run python ~/opc-bench/_coder_run.py start --case <case> --tag <case>

2. **Collect** each run as in step 2 above.
3. **Check** the collected directories:

       uv run python benchmarks/run_all.py --check-baseline benchmarks/results/*-<sha>-*

   It prints each run's provenance and length, then the wall time beside the longest run. A
   directory that is not a run of a baseline case, or that ran other than its case's own
   command (arguments after `--` included), is listed as ignored and does not count. Of several
   runs of a case it judges the latest quotable one, so a re-run on a later day replaces a
   contended first run, and an extra run (a full-argument A/B, say) cannot fail the check. A
   later quotable extra run is judged in place of the case's own run and counts in the wall
   time, so leave such runs out of the directories you pass.
   It exits 1 when a case has no run that counts, the runs are of more than one commit, or a
   case's judged run failed, is dirty or is contended (`contended` `null` included). Re-run each run it names on
   a new workspace, then check again.

### Acceptance bars

The bars a result is judged against ([ADR-0005](../docs/adr/0005-acceptance-bars.md), with the
concurrency row from [ADR-0035](../docs/adr/0035-concurrency-bar.md) and
[ADR-0048](../docs/adr/0048-k32-concurrency-bar.md), and the large-thread pool
from [ADR-0030](../docs/adr/0030-large-thread-put-bar-pool.md)). They are target thresholds set
from pre-release upstream baselines. Disk bars are judged on bytes above each arm's
empty schema (every table and index after setup and `VACUUM`, before a write), with the raw bytes
reported beside them. Every arm shares 8 pool connections, so above K=8 a `put` also waits for a
connection.

| Workload | Disk | `put` p50 | Memory |
|---|---|---|---|
| 400-step plain graph | at least 3× smaller than upstream | within 1.25× of upstream | — |
| 400-step `DeltaChannel` graph | no larger than 1.05× upstream with `DeltaChannel` | within 1.10× | — |
| Concurrent threads on one saver (pool of 8) | — | at K=8, at most upstream's p50 and turns/s at least upstream's; at K=32, at most upstream's p50; turns/s at least upstream's from K=8 up. The ratio to upstream's p50 stays reported (judged at 0.5× at K=32 before ADR-0048); the self-relative ratio and client CPU per turn against upstream are reported, not judged | — |
| 1–10 MB message threads | plain graph at least 3× smaller than upstream at 1 MB and 8× at 10 MB; `DeltaChannel` graph no larger than 1.05× upstream with `DeltaChannel` | within 1.25× of upstream, on one saver kept across runs (`large_threads --warm`); the fresh-pool figure is reported beside it | — |
| 50 threads of ~1 MB on one saver | — | — | RSS growth at most 2× the configured cache bound plus upstream's own growth |

## The ledger

`--ledger` (and every `just bench` run) writes the run to
`benchmarks/results/<UTC date>-<short sha>[-<tag>]/`:

| File | What |
|---|---|
| `<harness>.out` | The harness's stdout and stderr |
| `<harness>.json` | One `kind: "run"` record: verdict, exit code, wall-clock, facts |
| `<harness>.cells.jsonl` | One `kind: "cell"` record per measured number. Raw data: gitignored and not committed |
| `<harness>.context.json` | The facts handed to that harness |
| `_env.json`, `_context.json` | The run envelope: selection, host before and after, installed distributions |
| `_ab.md` | `just bench-ab`'s table, in the last run of an A/B |

    just bench-case four-arm --ledger           # a case into the ledger
    just bench                                  # the four-arm case into the ledger
    just bench all                              # every harness
    just bench "four_arm -- --reps 1"       # one harness, your arguments
    just bench --list                           # the harnesses
    just bench-check                            # validate the committed run records; no database

Rules the ledger enforces:

- A latency cell needs at least 10 samples, a median and the median's 95 % interval
  (`_stats.py` refuses fewer, and the schema rejects the record independently).
- A cell without samples holds one value, and its unit says which kind: an exact count
  (`bytes`, `count`, `KB`, `buffers`, `bool`) or one run's observation of a time or a rate
  (`ms`, `turns/s`, `threads/s`, `rows/s`), which is not a latency measurement. The schema
  rejects any other unit.
- `host.contended` is `true` when peak load per core reaches 0.7 or peak PSI io "full avg10"
  (`host.io_full_peak`) reaches 10 %. Timings from such a run are not a valid performance
  measurement. Exact counts (bytes, rows) are unaffected. A run record's peaks include a sample every 10 s
  while its harness ran; a cell's cover only the time before its harness started, so judge a
  run by its record. The IO rule needs PSI (`/proc/pressure`); without `/proc/loadavg`,
  `contended` is `null` (not measured), which is not an uncontended host. `OPC_BENCH_NOTE`
  records what else the machine was doing.
- A run record's `checkpoints` counts the checkpoints the server started while the harness
  ran, timed and requested (`null` when the counters could not be read). Most harnesses
  finish inside one `checkpoint_timeout`, so a checkpoint can land in one arm's timed
  window and not another's: check the count before reading a small timing difference, and
  the recorded `fsync`, `synchronous_commit`, `checkpoint_timeout` and `max_wal_size`
  before comparing runs from two servers.
- Every record is validated against `results/schema.json` before it is written, and
  `just bench-check` (also a CI step) re-validates every committed run record
  (`<harness>.json`; the gitignored cells files are checked only as they are written).
  `just bench-check` also scans each run's `.out` repetitions for outlier central timings or
  rates (`n >= 3`, median `>= 0.5`, at least `2x` from the run's median; exact counts, tail
  `p95`/`p99` quantiles and RSS are excluded) and prints advisory `WARNING` lines without
  failing the schema exit code.
- Runs are append-only. A re-run at the same sha on the same day replaces that directory,
  files of harnesses it did not select included; `--tag` (letters, digits, `.`, `_`, `-`)
  keeps a second reading beside the first.
- `.out` files are evidence, so the whitespace pre-commit hooks skip them.

Quote a result only from a clean commit on an uncontended host, and cite its committed ledger
file (the `.out` summary lines or the `.json` record, not the local cells file).
