# What a `DeltaChannel` turn costs over upstream 3.3.0

**Status: measured 2026-12-23** at `3671346`, before 1.5.1. [Against upstream
3.3.0](upstream-3-3-0.md) found our async saver at 0.78× upstream's turns/s on a `DeltaChannel`
graph at 8 and 32 threads, under the bar of [ADR-0048](../adr/0048-k32-concurrency-bar.md). This
note says where the time goes and what wins it back. [What was done](#what-was-done) has the
changes that followed and their numbers on 1.5.1; everything else here is `3671346`, before
1.5.1 ([ADR-0074](../adr/0074-fence-by-what-the-run-saw.md)) changed `PUT_SQL` and the fence.

**Result: the client process is the limit, and most of its extra CPU has two causes that can be
removed without weakening a guarantee.** The fence is not one of them.

- **Tiny values decompressed on the codec thread:** 1.49 ms of client CPU per turn.
- **Our long SQL parsed by psycopg again at every call:** 0.65 ms per turn.

The whole gap is 1.68 ms per turn, so either fix wins back a good part and both together put us
ahead. Turns/s against upstream, same host, arms interleaved:

| Saver | K=8 | K=32 | loop lag p99, K=8 | disk |
|---|---|---|---|---|
| upstream 3.3.0 | 1.00× | 1.00× | 32 ms | 1.00× |
| ours at `3671346` | 0.87× | 0.88× to 0.91× | 34 ms | 0.97× |
| parse cache | 0.95× | 0.95× | 35 ms | 0.97× |
| parse cache, small reads decoded on the event loop | 1.04× | 1.04× | 49 ms | 0.97× |
| ours with `PatchConfig(min_compress_bytes=1024)` | 1.00× | not run | not run | 1.04× |
| parse cache and `min_compress_bytes=1024` | 1.06× | 1.07× | 28 ms (writes only) | 1.04× |

"Parse cache" at K=32 and in the lag column lifts psycopg's limit in the process, which has the same
effect as the shorter statements. "Writes only" kept pending writes plain and still compressed small
channel values.

Every number is **`measured`** unless labelled **`inferred`**
([labels](README.md#labels-on-numbers)).

## The client is the limit

The same threads, server and 8 connections in all, split over more client processes. Turns/s,
medians of three repetitions:

| K | Saver | 1 process | 2 processes | 4 processes | cores with 1 process, client / server | with 4 |
|---|---|---|---|---|---|---|
| 8 | upstream | 97 | 179 | 315 (3.2×) | 1.02 / 0.46 | 3.68 / 1.35 |
| 8 | ours | 84 | 156 | 280 (3.3×) | 1.06 / 0.55 | 3.68 / 1.69 |
| 32 | upstream | 91 | 181 | 285 (3.1×) | 1.01 / 0.44 | 3.55 / 1.37 |
| 32 | ours | 84 | 154 | 246 (2.9×) | 1.06 / 0.51 | 3.63 / 1.62 |

One Python process uses one core and no more. The server uses about half a core of 24 and does three
times the work when more processes ask. Waiting for a row lock takes ours 0.1 ms per turn or less,
at any K, and syncing the WAL 1.4 to 1.8 ms for either saver (sampled, one repetition).

At K=1 the client is busy only 73 % of the time (upstream's 79 %), so server time counts too. Ours
runs at 0.87× there. Both prototypes bring it to 0.94×; with upstream's two history statements in
place of ours, full copies reach 0.98×.

## Where the client CPU goes

Client CPU per turn at K=8. Each row switches one thing off on top of the rows above it, so the
parts add up to the difference (four repetitions, all on a quiet host; mean, and the range over the
repetitions):

| Part | ms per turn | range | share of the gap |
|---|---|---|---|
| Reads decoded on the codec thread, not the event loop | +1.49 | 1.14 to 1.89 | 89 % |
| Placeholders parsed again at every call | +0.65 | 0.33 to 0.91 | 39 % |
| Fence and head row, `aput` and `aput_writes` | +0.09 | 0.01 to 0.13 | 5 % |
| Compressing and decompressing, the work itself | +0.95 | 0.84 to 1.15 | 57 % |
| `aput`'s encoding on the codec thread | +0.15 | 0.04 to 0.25 | 9 % |
| Our history read is cheaper than upstream's | −0.93 | −1.12 to −0.86 | −55 % |
| Our `aget_tuple` and `aput` are cheaper | −0.37 | −0.58 to +0.03 | −22 % |
| Our `aput_writes` is cheaper, our index included | −0.48 | −0.92 to +0.05 | −29 % |
| Not explained | +0.13 | −0.25 to +0.41 | 8 % |
| **Ours minus upstream (11.06 − 9.38)** | **+1.68** | 1.42 to 1.94 | 100 % |

The order of the switches moves some CPU between rows. "Fence" is the head-row update, its checks
and the token, taken out of both statements. No patch is made on this graph in 100 turns (counted: 0
in 8 threads), so "the codec" here is zstd compression alone. `ours-core` (full copies) reaches
1.00× at K=32.

**Why the codec thread costs so much.** A history read decompresses about 58 writes of 397 to 765
bytes. Alone in a loop that takes 5.9 µs each, about 0.35 ms per turn (`inferred`: a scratch
timing). But zstd gives up the interpreter lock for each value, the event loop takes it, and the
codec thread has to win it back:

| K=8, per turn | voluntary context switches | system CPU |
|---|---|---|
| upstream | 27 | 0.95 ms |
| ours | 77 | 1.03 ms |
| ours, full copies: the same thread, nothing to decompress | 17 | 0.66 ms |
| ours, both prototypes: decompressed on the event loop | 14 | 0.49 ms |

That the 60 extra switches are this hand-over is `inferred`: they go when either the thread or the
compression goes. At K=1, with little else to compete for the lock, ours makes 24. (One repetition.)

**Why the parsing repeats.** psycopg keeps a statement's parsed placeholders only up to 4,096 bytes
(`psycopg/_queries.py:24` and `:77-83`, 3.3.9). `PUT_SQL` is 6,483 bytes and is parsed three times a
turn, at about 150 µs each; the reads and the history (4,627 to 5,011 bytes) take 9 to 47 µs
(`inferred`: scratch timings). Upstream's statements are all under 1,000 bytes.

## What a turn sends and does

One turn makes 1 `aget_tuple`, 1 `aget_delta_channel_history`, 3 `aput` and 2 `aput_writes`.

| Per turn | upstream | ours |
|---|---|---|
| Statements | 10 | 7 |
| Pool checkouts, one round trip each (`inferred`) | 8 | 7 |
| Rows read | 250 | 62 |
| Sent to / received from the server | 12.6 / 111.2 KB | 6.8 / 45.5 KB |
| WAL | 8.8 KB | 9.6 KB |
| Server CPU, K=8 | 4.1 ms | 5.8 ms |
| Statement execution, K=1 / 8 / 32 | 1.7 / 2.4 / 2.8 ms | 2.9 / 3.3 / 3.4 ms |
| of that, the history | 1.1 / 1.6 / 2.1 ms | 1.9 / 2.4 / 2.5 ms |
| Planning, K=1 / 8 / 32 | 0.11 / 0.10 / 0.07 ms | 1.16 / 0.26 / 0.11 ms |
| Pool wait, all calls, K=1 / 8 / 32 | 0 / 15 / 353 ms | 0 / 4 / 435 ms |

Statement, planning and pool-wait figures are one repetition. At K=32, 32 threads share 8
connections, and each connection stays taken while its task waits for the busy client (`inferred`).

## What was done

[ADR-0075](../adr/0075-delta-history-client-cpu.md), on 1.5.1: change 1 below, with every placeholder
numbered, and a cheaper form of change 2. Only the *decompression* of a history's small writes moves to
the event loop; deserializing them stays on the codec thread, so the loop lag that change 2 costs does
not come with it. Turns/s against upstream 3.3.0, same probe, five repetitions at K=8 and four at K=32:

| Saver | K=8 | K=32 | client CPU per turn, K=8 | loop lag p99, K=8 |
|---|---|---|---|---|
| ours, 1.5.1 | 0.88× | 0.90× | 11.6 ms | 36 ms |
| change 1 | 0.93× | not run | 11.0 ms | 36 ms |
| change 1 and the decompression | 0.99× | 1.00× | 9.9 ms | 36 ms |
| the same in `aget_tuple` too | 0.99× | not run | 10.0 ms | 37 ms |
| change 1, every read decoded on the event loop | 1.06× | not run | 9.2 ms | 49 ms |
| change 1 and `min_compress_bytes=1024` | 1.06× | not run | 9.4 ms | 29 ms |

Upstream's client CPU is 9.8 ms and its loop lag p99 35 ms in the same runs. On the plain graph change 1
takes ours from 0.97× to 1.05× at K=8 and to 1.04× at K=32 (three repetitions). Tables and cells are in
[`fixes.out`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-23-3671346-delta-cost).

`four_arm.py` on a second host gains as much but ends lower: 0.84× → 0.97× at K=8 and 0.74× → 0.87× at K=32
([figures](upstream-3-3-0.md#after-adr-0075)). Two checks on the difference (`harness.out`, beside `fixes.out`):

- **The harness is a small part.** It times four inner methods of our saver that upstream has no match for. On
  this note's host that costs ours about 2 %: 0.96× with them, 0.98× without (K=8, nine repetitions).
- **The rest is the host and the compression.** The second host gives 0.89× where this one gives 0.98×, same
  code and driver. Without compression our saver is level with upstream there too (1.05× and 0.97×).

## Changes, ranked

As written before the change above. The prototypes are three commits that were never merged (`f4f21cd`, `75b33c1`, `511b2a2`).

1. **Get the hot statements under 4,096 bytes** (`f4f21cd`). Drop comments and line breaks when the
   module loads, and shorten six placeholder names in `PUT_SQL`. `PUT_SQL` falls to 4,030 bytes and
   the others to 3,232 or less; the server gives all nine the same query id as before.
   - *Gain:* 0.87× → 0.95× at K=8, 0.91× → 0.95× at K=32.
   - *Price:* none in behaviour or stored bytes. The server's log and `pg_stat_activity` show the
     statement without its comments. One comment has to stay, as `/* checkpoint_writes */`: it names
     the statement in the first 1,024 bytes, which is all `pg_stat_activity` shows by default.
   - *On 1.5.1 this needs more:* `PUT_SQL` has grown to 6,744 bytes and 68 placeholders. The same
     six short names leave it at 4,145 bytes, over the limit. Shortening `token_at` and `unfenced`
     too gives 4,078; one letter for every name gives 3,936 (computed, not run). A test has to hold
     it under the limit.
2. **Stop decompressing tiny values on the codec thread.** Two ways, and one is enough:
   - **Store them plain.** `PatchConfig(min_compress_bytes=1024)` does this today, with no change to
     the code. *Gain:* 0.87× → 1.00× alone, 1.06× with change 1; loop lag p99 falls from 34 to 28
     ms. *Price:* 7 % more disk, 0.97× → 1.04× upstream's on 100-turn threads. Of the 51 KB per
     thread, 34 KB are pending writes and 17 KB small channel values. As a default it changes stored
     bytes, so it needs an ADR and a 400-turn run first: the disk bar there is 1.05×.
   - **Decode small reads on the event loop** (`75b33c1` and `511b2a2`): up to 64 KiB of writes and
     up to 64 KiB of snapshot, never a patch. *Gain:* 1.04× at K=8 and 32 with change 1. *Price:*
     loop lag p99 at K=8 rises from 34 to 49 ms (upstream: 32).
     [ADR-0049](../adr/0049-small-pending-writes-on-the-event-loop.md) refused to move every codec
     job to the event loop for that reason, so this needs a new ADR too. Stored bytes do not change.

Change 1 alone does not reach upstream's turns/s; with either half of change 2 it does.
`min_compress_bytes=1024` stays an option for `DeltaChannel` graphs whose speed matters more than 7 % of
disk.

On the plain graph both prototypes together take ours from 0.94× to 1.02× at K=8 and to the same at
K=32 (three repetitions each), so they would also cover the K=32 miss there.

Tests with all three prototype commits: the unit suite passes (795), and 1,689 integration tests
pass and 2 fail, both through change 1's text. `test_writes_that_waited_on_the_sweep_still_expire`
looks for the comment above and passes with it kept.
`test_differential_reports_a_sabotaged_saver[regular-writes-take-the-last-value]` edits the
statement by a line break that is gone, and needs the new spelling.

Not run: `four_arm.py`, the harness the bar is read from, with the prototypes. What was merged has been
through it ([What was done](#what-was-done)).

## Ruled out

Each measured on top of both fixes at K=8, five repetitions, against 1.00× without it:

| Idea | turns/s |
|---|---|
| A `PUT_SQL` without its value and patch parts for the two puts a turn that store no value | 1.02× (0.94 to 1.08) |
| One zstd compressor kept between values | 0.97× (0.95 to 1.05) |
| `aput`'s encoding on the event loop as well | 1.01× (0.97 to 1.07) |
| Inline decoding for the history only, `aget_tuple` left on the codec thread | 0.96× (0.93 to 1.02) |

Decoding the writes eight at a time on the event loop, yielding between slices, keeps loop lag
lowest (p99 22 ms) but gains nothing over change 1 alone: 0.96× upstream against 0.96×.

## Not separated

- **Why the gap here is 0.87×, not the 0.78× of the ledger run.** The harness and the host both
  differ, and `four_arm.py` was not run on this host.
- **LangGraph's own share.** It is the same for both savers and sits in both totals.
- **The hand-over of the interpreter lock itself.** Its cost is what comes back when the thread or
  the compression goes, not a direct reading.
- **Commits.** Both savers commit five times a turn (`inferred` from the code); the cost of a commit
  was not measured apart.

## How it was measured

One Coder workspace of 24 shared CPUs, PostgreSQL 16.16 in a container beside the client, langgraph
1.2.25, upstream 3.3.0, psycopg 3.3.9, Python 3.13.18. The workload is `four_arm.py`'s `W-delta`:
100 turns per thread, the first quarter untimed, `ANALYZE` before the timed part, a pool of 8. Each
cell runs in a new process on a new database, and every thread is read back and compared at the end.
The arms of a repetition run in random order, and ratios are taken inside a repetition.

The host is shared, so each cell records the CPU the hypervisor took and the IO stall. No cell
behind a figure here had more than 0.5 of the 24 CPUs taken or 2 % IO stall, except one of the 24
loop-lag cells, two of the 35 behind "Ruled out", and the client-process runs, which are quoted only
for factors of about three. Runs on a busier host are in the evidence, marked, and not quoted.

The scripts, the tables and every cell's line are in
[`2026-12-23-3671346-delta-cost`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-23-3671346-delta-cost)
(drop the `.txt`; `PROBE_URI` names a server in a container called `opcpg`, `PROBE_REPO` a
checkout):

    # turns/s against upstream
    python probe.py --retries 3 --arms upstream,ours,ours+mincomp --ks 8 --reps 5 --waves 2 --out k8.jsonl
    python probe.py --retries 3 --arms upstream,ours,ours+mincomp --ks 32 --reps 3 --out k32.jsonl
    python paired.py k8.jsonl k32.jsonl
    # the table of parts
    python probe.py --retries 3 --arms "$(python ladder.py --arms)" --ks 8 --reps 4 --waves 2 --out ladder.jsonl
    python ladder.py ladder.jsonl

An arm is a saver and the switches applied to it (`variants.py`). `@DIR:ours` takes the saver from
the checkout `~/DIR`, which is how a commit becomes an arm. `cacheparse` lifts psycopg's limit in
the process instead of shortening the text; `inline_read` moves every read's decoding to the event
loop, at any size. The switches that remove the fence exist only for this measurement.
