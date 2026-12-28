# 1.7.0 against LangGraph's saver 3.3.0

**Status: measured 2026-12-27.** Commit `2edac3e`, whose saver is the one of 1.7.0, against
`langgraph-checkpoint-postgres` 3.3.0 and LangGraph 1.3.5.

**In short:**

- **On a plain graph** ours takes 3–26× less disk for conversations and agent threads that grow: the longer, the
  more. The median save is 2.3–8× faster on a chat of 400 turns and on agent threads. Loads take 0.8–0.9× the time (chats) or
  are 3–8× faster (agent threads). With 8 or 32 threads at once on a pool, both savers do about the same number of turns a
  second.
- **On a `DeltaChannel` graph LangGraph's saver is faster.** It writes only the new messages of a step there. Our `put`
  takes 0.3–1.6 ms longer, and one saver does 0.75–0.85× the turns a second. Disk is about equal: ours takes more for a short
  thread and less for a long one.
- **For small values that do not grow,** disk is about equal and our `put` mostly takes 0.6–1 ms longer.

## How it was measured

PostgreSQL 16 with its default compression, 8 pool connections on every arm, a Coder workspace with 13 CPUs and 12 GB with
nothing else running. Each run is from a clean commit and records `contended: false`; the workspace does not show the
host's IO pressure. The harness runs four arms, and LangGraph's saver in pipeline mode too
([below](#langgraphs-pipeline-mode)); the tables compare with its pool. "Ours" is this saver with
its defaults.

- **Ratios are ours divided by LangGraph's:** below 1× is less disk or less time. For turns a second, above 1× is faster.
- **Disk** is the bytes above each arm's empty schema after `VACUUM`: all tables, our side tables and indexes included.
- **Planner statistics:** the runs of 100 and 400 turns analyse the tables after an untimed warm-up, except in the row that says
  so. The other cases leave that to autovacuum.
- **One saver and its pool stay open** for a whole workload. On a new connection a `put` takes longer
  ([put-planning-cold-pools.md](put-planning-cold-pools.md)).

Older figures, against 3.2.0 and from before the first release, are in [core-set-results.md](core-set-results.md) and
[upstream-3-3-0.md](upstream-3-3-0.md).

## One thread of 400 turns

Medians of three repetitions; latencies are those of the last 50 saves.

| Workload | Graph | Disk, LangGraph | Disk, ours | Disk | `put` p50 | `put` p95 | `get_tuple` p50 | `get_tuple` p95 | CPU per turn |
|---|---|---|---|---|---|---|---|---|---|
| Chat | plain | 66.1 MB | 6.8 MB | 0.10× | 13.11 → 5.63 ms (0.43×) | 0.51× | 10.41 → 8.29 ms (0.80×) | 0.76× | 1.05× |
| Chat with 4 `Send` workers | plain | 284.2 MB | 18.7 MB | 0.07× | 36.52 → 15.66 ms (0.43×) | 0.65× | 28.53 → 29.37 ms (1.03×) | 1.17× | 1.32× |
| Chat with an interrupt | plain | 66.8 MB | 7.6 MB | 0.11× | 13.52 → 5.78 ms (0.43×) | 0.45× | 9.78 → 8.28 ms (0.85×) | 0.74× | 1.05× |
| Chat | `DeltaChannel` | 3.5 MB | 3.3 MB | 0.94× | 1.73 → 2.39 ms (1.38×) | 1.45× | 9.47 → 8.00 ms (0.84×) | 1.09× | 0.99× |
| Chat with 4 `Send` workers | `DeltaChannel` | 8.9 MB | 7.2 MB | 0.80× | 2.86 → 3.88 ms (1.36×) | 1.07× | 29.50 → 24.53 ms (0.83×) | 0.72× | 1.05× |
| Chat with an interrupt | `DeltaChannel` | 4.3 MB | 4.1 MB | 0.96× | 1.71 → 2.24 ms (1.31×) | 1.05× | 9.35 → 8.03 ms (0.86×) | 0.82× | 0.98× |
| Chat, tables never analysed | `DeltaChannel` | 3.5 MB | 3.2 MB | 0.94× | 1.74 → 2.32 ms (1.33×) | 1.06× | 9.57 → 8.48 ms (0.89×) | 0.91× | 0.96× |

**A shorter thread gains less.** At 100 turns, plain chat takes 0.32× the disk and 0.80× the `put` p50, and the `DeltaChannel`
chat 1.17–1.19× the disk: a side row and an index entry for each checkpoint weigh more than what is saved.

## One thread of 5,000 steps

One repetition, steps of about 300 B with three checkpoints each. Disk in MB:

| Graph | 500 | 1,000 | 2,000 | 3,000 | 4,000 | 5,000 |
|---|---|---|---|---|---|---|
| plain, LangGraph | 21.1 | 76.9 | 294.4 | 653.0 | 1,152.6 | 1,793.1 |
| plain, ours | 4.8 | 9.9 | 22.2 | 36.6 | 52.6 | 70.0 |
| plain, ours / LangGraph's | 0.23× | 0.13× | 0.08× | 0.06× | 0.05× | 0.04× |
| `DeltaChannel`, LangGraph | 3.0 | 6.1 | 13.4 | 22.0 | 32.1 | 43.5 |
| `DeltaChannel`, ours | 3.3 | 6.0 | 11.7 | 17.7 | 23.6 | 29.8 |
| `DeltaChannel`, ours / LangGraph's | 1.07× | 0.97× | 0.87× | 0.80× | 0.74× | 0.68× |

At 5,000 steps:

| Graph | `put` p50 | `put` p95 | `get_tuple` p50 | CPU per step, p50 | `list`, whole thread | `get_state_history`, whole thread |
|---|---|---|---|---|---|---|
| plain | 5.14 → 4.91 ms (0.96×) | 61.29 → 21.15 ms (0.35×) | 45.64 → 39.23 ms (0.86×) | 0.99× | 526 → 444 s (0.84×) | 518 → 452 s (0.87×) |
| `DeltaChannel` | 2.05 → 2.32 ms (1.13×) | 5.53 → 5.53 ms (1.00×) | 47.30 → 36.69 ms (0.78×) | 1.04× | 26 → 10 s (0.39×) | 800 → 841 s (1.05×) |

## Agent threads that grow to 1, 3 and 10 MB

Messages and large tool results; one saver and its pool stay open for all runs.

| Graph | Grows to | Disk, LangGraph | Disk, ours | Disk | `put` p50 | `put` p95 | `get_tuple` p50 | `get_tuple` p95 | CPU per run |
|---|---|---|---|---|---|---|---|---|---|
| plain | 1 MB | 9.9 MB | 2.7 MB | 0.27× (3.7× smaller) | 12.90 → 5.44 ms (0.42×) | 0.39× | 7.08 → 2.12 ms (0.30×) | 0.26× | 1.40× |
| plain | 3 MB | 68.4 MB | 9.7 MB | 0.14× (7.0× smaller) | 27.94 → 6.99 ms (0.25×) | 0.21× | 18.23 → 6.42 ms (0.35×) | 0.34× | 1.33× |
| plain | 10 MB | 859.6 MB | 60.9 MB | 0.07× (14.1× smaller) | 84.56 → 10.62 ms (0.13×) | 0.08× | 59.73 → 7.05 ms (0.12×) | 0.11× | 1.34× |
| `DeltaChannel` | 1 MB | 0.9 MB | 0.8 MB | 0.94× | 1.99 → 3.55 ms (1.78×) | 1.53× | 0.52 → 0.92 ms (1.77×) | 1.81× | 1.17× |
| `DeltaChannel` | 3 MB | 3.2 MB | 2.7 MB | 0.86× | 1.94 → 2.51 ms (1.29×) | 1.19× | 0.55 → 0.97 ms (1.76×) | 1.38× | 1.14× |
| `DeltaChannel` | 10 MB | 19.2 MB | 14.9 MB | 0.78× | 1.83 → 2.34 ms (1.28×) | 1.01× | 0.57 → 1.22 ms (2.14×) | 2.53× | 1.24× |

## Many threads at once on one saver

100 turns a thread, on a pool. "The two other runs" are of the same code on the same machine an hour before, with one repetition
each.

| Graph | Threads | LangGraph, turns/s | Ours, turns/s | Turns/s | In the two other runs | `put` p50 | `put` p95 |
|---|---|---|---|---|---|---|---|
| plain | 1 | 70 | 74 | 1.05× | 1.04× / 1.04× | 3.65 → 3.20 ms (0.88×) | 0.97× |
| plain | 8 | 126 | 124 | 0.98× | 0.93× / 0.62× | 13.19 → 12.15 ms (0.92×) | 0.95× |
| plain | 32 | 116 | 114 | 0.98× | 1.17× / 1.19× | 61.62 → 55.86 ms (0.91×) | 1.12× |
| `DeltaChannel` | 1 | 79 | 59 | 0.75× | 0.77× / 0.75× | 1.65 → 2.23 ms (1.35×) | 1.11× |
| `DeltaChannel` | 8 | 125 | 107 | 0.85× | 0.73× / 0.88× | 8.14 → 8.25 ms (1.01×) | 1.17× |
| `DeltaChannel` | 32 | 117 | 99 | 0.85× | 0.57× / 0.90× | 36.66 → 48.94 ms (1.33×) | 1.56× |

**The cells with 8 and 32 threads are noisy.** Two runs of the same code can be 40 % apart, also for LangGraph's saver, whose
code did not change between them. The `DeltaChannel` gap is in every run.

Where LangGraph's saver takes its lock, on the plain graph:

| Saver | Threads | LangGraph, turns/s | Ours, turns/s | Turns/s | In the two other runs | `put` p50 |
|---|---|---|---|---|---|---|
| Async, LangGraph's on one connection | 1 | 63 | 74 | 1.17× | 1.15× / 1.16× | 0.84× |
| Async, LangGraph's on one connection | 8 | 63 | 124 | 1.98× | 1.86× / 1.36× | 0.37× |
| Async, LangGraph's on one connection | 32 | 61 | 114 | 1.86× | 2.07× / 2.13× | 0.43× |
| Sync | 1 | 58 | 54 | 0.93× | 0.84× / 0.96× | 0.97× |
| Sync | 8 | 58 | 82 | 1.41× | 1.37× / 1.26× | 0.57× |

### Small threads beside a large one

100 threads of 10 steps with about 100 B a step, then the same while one conversation of 50 MB is saved, then 1,000 threads with one
step each.

| Workload | Graph | Disk | Step of a small thread, p50 | p95 | `put` p50 | `put` p95 |
|---|---|---|---|---|---|---|
| 100 small threads | plain | 0.99× | 482 → 481 ms (1.00×) | 590 → 568 ms (0.96×) | 0.96× | 1.08× |
| 100 small threads | `DeltaChannel` | 1.08× | 501 → 487 ms (0.97×) | 619 → 581 ms (0.94×) | 0.86× | 1.06× |
| The same beside a 50 MB conversation | plain | 0.43× | 653 → 552 ms (0.85×) | 837 → 727 ms (0.87×) | 0.98× | 0.73× |
| The same beside a 50 MB conversation | `DeltaChannel` | 0.84× | 534 → 512 ms (0.96×) | 626 → 635 ms (1.02×) | 0.83× | 0.99× |
| 1,000 small threads at once | plain | 1.11× | 3,994 → 4,123 ms (1.03×) | 4,263 → 4,211 ms (0.99×) | 1.07× | 1.13× |
| 1,000 small threads at once | `DeltaChannel` | 1.12× | 3,842 → 3,978 ms (1.04×) | 3,944 → 4,063 ms (1.03×) | 0.92× | 1.11× |

LangGraph's 3.2.0 held a lock here, and the slowest small threads (p95) waited 3.9× as long as with ours. Since 3.2.1 that is gone.

## A supervisor with 50 workers

20 steps; each calls a subgraph and then fans out with `Send` to 50 workers that each add a message of 10 KB.

| Graph | Disk, LangGraph | Disk, ours | Disk | `put` p50 | `put` p95 | `get_tuple` p50 | `get_state` p50 | CPU per step |
|---|---|---|---|---|---|---|---|---|
| plain | 300.9 MB | 151.2 MB | 0.50× | 100.15 → 27.86 ms (0.28×) | 0.55× | 70.02 → 17.38 ms (0.25×) | 69.97 → 16.77 ms (0.24×) | 2.04× |
| `DeltaChannel` | 131.0 MB | 101.7 MB | 0.78× | 3.63 → 5.21 ms (1.44×) | 0.50× | 0.73 → 1.04 ms (1.42×) | 594.18 → 466.78 ms (0.79×) | 1.39× |

Ours compresses and patches here, and that costs the client CPU: twice as much per step on the plain graph.

## Reading old checkpoints and forks

700 steps of about 300 B, read by a new saver with nothing cached.

| `get_state` p50 | plain | `DeltaChannel`, whole value every 100 updates | every 5 | every 1,000 |
|---|---|---|---|---|
| Disk | 39.3 → 6.7 MB (0.17×) | 4.2 → 4.3 MB (1.01×) | 10.9 → 5.2 MB (0.48×) | 3.7 → 3.9 MB (1.05×) |
| Newest checkpoint | 7.72 → 6.65 ms (0.86×) | 7.17 → 7.91 ms (1.10×) | 7.62 → 7.75 ms (1.02×) | 60.31 → 70.42 ms (1.17×) |
| 100 behind | 7.37 → 6.84 ms (0.93×) | 18.11 → 19.10 ms (1.05×) | 11.47 → 11.49 ms (1.00×) | 53.29 → 65.06 ms (1.22×) |
| 1,000 behind | 4.50 → 4.45 ms (0.99×) | 11.64 → 11.17 ms (0.96×) | 8.72 → 6.56 ms (0.75×) | 25.96 → 30.68 ms (1.18×) |
| 20 at random | 4.38 → 4.82 ms (1.10×) | 14.47 → 11.40 ms (0.79×) | 10.07 → 5.78 ms (0.57×) | 34.54 → 31.85 ms (0.92×) |
| Head of a fork from the oldest step | 1.00 → 1.05 ms (1.05×) | 11.58 → 2.20 ms (0.19×) | 14.07 → 2.22 ms (0.16×) | 11.54 → 2.23 ms (0.19×) |

## Small values

400 steps.

| State | Disk | `put` p50 | `get_tuple` p50 |
|---|---|---|---|
| A plain list that grows by a few bytes a step | 7.36 → 3.08 MB (0.42×) | 3.83 → 3.85 ms (1.01×) | 5.04 → 3.56 ms (0.71×) |
| The same in a `DeltaChannel` | 2.24 → 2.39 MB (1.07×) | 2.07 → 2.75 ms (1.33×) | 4.03 → 4.19 ms (1.04×) |
| A dict of 200 B, replaced each step | 2.29 → 2.59 MB (1.13×) | 2.39 → 2.95 ms (1.23×) | 0.97 → 1.25 ms (1.29×) |
| 256 B | 2.34 → 2.47 MB (1.05×) | 2.27 → 2.97 ms (1.31×) | 1.02 → 1.03 ms (1.01×) |
| 512 B | 2.52 → 2.54 MB (1.01×) | 2.35 → 3.00 ms (1.28×) | 2.22 → 1.24 ms (0.56×) |
| 1 KB | 2.99 → 2.77 MB (0.93×) | 2.16 → 2.90 ms (1.34×) | 1.25 → 1.49 ms (1.19×) |
| 2 KB | 3.24 → 3.01 MB (0.93×) | 2.15 → 2.72 ms (1.27×) | 1.10 → 0.93 ms (0.85×) |
| 255 and 256 B in turn | 2.32 → 2.49 MB (1.07×) | 2.05 → 3.05 ms (1.49×) | 0.78 → 1.51 ms (1.94×) |
| 200 channels of 64 B, 20 change a step | 10.10 → 10.31 MB (1.02×) | 3.37 → 3.94 ms (1.17×) | 3.67 → 5.35 ms (1.46×) |
| 50 channels of 300 B, all change | 26.14 → 21.36 MB (0.82×) | 4.21 → 3.98 ms (0.95×) | 2.03 → 2.00 ms (0.99×) |

## LangGraph's pipeline mode

Pipeline mode works on one connection only, so calls that come at the same time wait for each other. The table divides it by
LangGraph's saver on a pool of 8 in the same run: below 1× pipeline mode is faster. The runs of 400 turns have three repetitions, the others
one. Disk is about the same (0.92–1.00×).

| Workload | `put` p50 | `put` p95 | `get_tuple` p50 | Client CPU |
|---|---|---|---|---|
| 400 turns: chat, `Send`, interrupt; plain | 1.01–1.17× | 1.09–1.46× | 0.87–1.27× | 0.97–1.14× |
| 2,000 steps of about 300 B, plain | 1.00× | 0.97× | 0.98× | 0.97× |
| 2,000 steps of about 300 B, `DeltaChannel` | 1.71× | 1.17× | 0.83× | 0.96× |
| Agent threads of 1, 3 and 10 MB, plain | 0.95–1.14× | 0.63–1.35× | 0.89–1.00× | 0.41–0.87× |
| Agent threads of 1, 3 and 10 MB, `DeltaChannel` | 1.07–1.22× | 1.74–3.96× | 0.63–0.98× | 0.86–0.98× |
| 100 small threads at once, plain | 2.40× | 2.27× |  |  |
| 100 small threads at once, `DeltaChannel` | 2.65× | 2.66× |  |  |
| Supervisor, plain | 1.20× | 1.53× | 1.00× | 0.91× |
| Supervisor, `DeltaChannel` | 1.59× | 0.85× | 0.84× | 0.93× |
| Small values | 1.02–1.57× | 0.96–1.24× | 0.74–1.03× | 0.92–0.99× |

- **It loads some threads faster:** agent threads on a `DeltaChannel`, and the head of a fork there, where `get_state` takes 0.61–0.74× the
  pool's time. Ours is still 4–5× faster on that head, instead of 5–6×.
- **It takes much less client CPU on large plain values:** 0.41× on the thread of 10 MB. Ours takes 1.34× the CPU of the pool there.
- **There is no figure for the 50 MB conversation.** With one value of 50 MB, LangGraph's `put` never returned in this mode, also when nothing
  else ran (psycopg 3.3.10). One of 10 MB did.

## Runs

All in `benchmarks/results/`: [`four-arm`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-four-arm), [`large`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-large),
[`concurrency`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-concurrency), [`supervisor`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-supervisor),
[`history`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-history), [`small-values`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-small-values),
[`core-b3-plain`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-core-b3-plain) and [`core-b3-delta`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-28-2edac3e-core-b3-delta). The two other runs
of the concurrent cells, and the 100-turn figures, are [`held-ab1`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-held-ab1) and
[`held-ab2`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-27-2edac3e-held-ab2). Pipeline mode: the directories named
`2026-12-28-*-pipeline-*`, run on 2026-12-28 (UTC) with the same version of LangGraph's saver. To repeat one: `just bench-case <name>`
([benchmarks/README.md](https://github.com/davidallada/open-postgres-checkpointer/blob/main/benchmarks/README.md)).
