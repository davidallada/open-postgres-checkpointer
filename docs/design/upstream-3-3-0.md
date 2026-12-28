# Against upstream 3.3.0

**Superseded by [results-1-7-0.md](results-1-7-0.md)** (1.7.0, all workloads, 400 turns). This note shows what changed from
3.2.0 to 3.3.0.

**Status: measured 2026-12-23** on our code before 1.5.1; [After ADR-0075](#after-adr-0075) has the
current figures. Upstream 3.3.0's async saver takes no saver-wide lock on a pool
(`langgraph/checkpoint/postgres/aio.py:430-433`). This note measures what is left of our lead under
concurrency.

**Result: on a pool, our lead over upstream's async saver under concurrency was its lock.**

| Graph | K | `put` p50, ours / 3.3.0 | turns/s, ours / 3.3.0 | [Concurrency bar](https://github.com/davidallada/open-postgres-checkpointer/blob/main/benchmarks/README.md#acceptance-bars) (p50 at most 1×, turns/s at least 1×) |
|---|---|---|---|---|
| plain | 8 | 0.89× | 1.02× | met |
| plain | 32 | 0.94× | 0.92× | missed on turns/s |
| `DeltaChannel` | 8 | 1.03× | 0.78× | missed on both |
| `DeltaChannel` | 32 | 1.51× | 0.78× | missed on both |

Against 3.2.0 the same case gives 0.43–0.81× the `put` p50 and 1.16–1.82× the turns/s. We still lead
where upstream still locks: its sync saver (0.58× the `put` p50 and 1.47× the turns/s at K=8) and its
single connection in pipeline mode (0.47–0.48× and 1.78–1.90× at K=8 and 32).

With one thread and 100 turns, our `DeltaChannel` puts are slower than 3.3.0's: 1.56–1.78× its `put`
p50 on the four `DeltaChannel` workloads.

Our client CPU per turn is 1.06–1.15× upstream's on the plain graph and 1.33× on the `DeltaChannel`
graph at K=8 and 32. One process drives every thread, so that is probably what costs the turns/s
(`inferred`: no run separates it).

## After ADR-0075

[ADR-0075](../adr/0075-delta-history-client-cpu.md) cut our client CPU per turn. The same case on
2026-12-24, against 3.3.0 only: 1.5.1 and the change, two runs each on one Coder workspace with 16
CPUs, two repetitions a run, `--ns 100`, clean commits, `contended: false`. Medians of the four
repetitions:

| Graph | K | Ours | `put` p50, ours / 3.3.0 | `put` p95, ours / 3.3.0 | turns/s, ours / 3.3.0 | client CPU per turn, ours / 3.3.0 |
|---|---|---|---|---|---|---|
| plain | 8 | 1.5.1 | 0.98× | 1.16× | 0.84× | 1.22× |
| plain | 8 | with ADR-0075 | 0.90× | 0.92× | 0.99× | 1.09× |
| plain | 32 | 1.5.1 | 0.87× | 1.35× | 0.93× | 1.14× |
| plain | 32 | with ADR-0075 | 0.75× | 1.06× | 1.03× | 1.04× |
| `DeltaChannel` | 8 | 1.5.1 | 0.98× | 1.38× | 0.84× | 1.22× |
| `DeltaChannel` | 8 | with ADR-0075 | 0.79× | 1.21× | 0.97× | 1.04× |
| `DeltaChannel` | 32 | 1.5.1 | 1.50× | 1.51× | 0.74× | 1.40× |
| `DeltaChannel` | 32 | with ADR-0075 | 0.66× | 1.90× | 0.87× | 1.15× |

Every cell now meets the `put` p50 half of the bar. The turns/s half is met at K=32 on the plain graph,
missed by 1 % at K=8 there, and missed on the `DeltaChannel` graph.

Ledger: [`8bcec83-delta-ab2`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-24-8bcec83-delta-ab2),
[`8bcec83-delta-r1`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-24-8bcec83-delta-r1) (1.5.1; the second holds the A/B table),
[`7e81e2f-delta-ab1`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-24-7e81e2f-delta-ab1) and
[`7e81e2f-delta-ab2`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-24-7e81e2f-delta-ab2). A fifth run, of 1.5.1, was contended and is not used.

## Runs

Both runs below, and every table after this one, are from 2026-12-23. They are the `four-arm` case on
Coder workspaces with 16 CPUs, PostgreSQL 16 and 8 pool connections, three repetitions, clean commits,
`contended: false`. The two commits differ only in the upstream pin and the lock file.

| Upstream | Ledger | Arguments | Peak load per core | Peak IO `full avg10` |
|---|---|---|---|---|
| 3.2.0 | [`2026-12-23-557538a-upstream320`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-23-557538a-upstream320) | the case's own | 0.431 | 5.83 % |
| 3.3.0 | [`2026-12-23-b9255c1-upstream330-n100`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-23-b9255c1-upstream330-n100) | `--ns 100` | 0.281 | 3.32 % |

- **The sequential threads differ in length:** 400 turns on 3.2.0, 100 on 3.3.0. Do not compare
  those rows with each other: our disk saving grows with the thread. The 400-turn bars have not been
  measured against 3.3.0. An earlier full-length run on 3.3.0 was contended and is not used.
- **The concurrent and sync runs have the same sizes** in both.
- **The hosts differ.** Compare ratios inside a run, not milliseconds between runs. The control table
  shows our own saver, the same code, on both hosts: within 16 % at K=8 and 32, but up to 2.2×
  apart at K=1, so read nothing into the K=1 rows across versions.

Each figure below is the median over the three repetitions; p50 and p95 are medians of each
repetition's own. "Pipeline" is upstream on one connection in pipeline mode.

## Threads at once, async savers

| Graph | K | Upstream | upstream `put` p50 / p95 | its lock wait p50 | ours `put` p50 / p95 | p50, ours / upstream | turns/s, upstream | turns/s, ours | ours / upstream | client CPU per turn, ours / upstream |
|---|---|---|---|---|---|---|---|---|---|---|
| plain | 1 | 3.2.0 | 4.59 / 17.86 ms | 0.01 ms | 3.04 / 10.36 ms | 0.66× | 38.0 | 45.0 | 1.18× | 1.17× |
| plain | 1 | 3.2.0, pipeline | 2.96 / 6.37 ms | 0.00 ms | 3.04 / 10.36 ms | 1.03× | 67.0 | 45.0 | 0.67× | 1.51× |
| plain | 1 | 3.3.0 | 2.67 / 5.04 ms | 0.00 ms | 2.17 / 3.20 ms | 0.81× | 80.6 | 100.4 | 1.25× | 1.06× |
| plain | 1 | 3.3.0, pipeline | 2.51 / 4.58 ms | 0.00 ms | 2.17 / 3.20 ms | 0.86× | 92.4 | 100.4 | 1.09× | 1.22× |
| plain | 8 | 3.2.0 | 23.97 / 39.08 ms | 21.44 ms | 10.89 / 20.70 ms | 0.45× | 74.8 | 129.9 | 1.74× | 1.10× |
| plain | 8 | 3.2.0, pipeline | 21.19 / 35.33 ms | 19.00 ms | 10.89 / 20.70 ms | 0.51× | 84.2 | 129.9 | 1.54× | 1.19× |
| plain | 8 | 3.3.0 | 10.69 / 20.70 ms | 0.00 ms | 9.53 / 17.48 ms | 0.89× | 147.3 | 150.1 | 1.02× | 1.06× |
| plain | 8 | 3.3.0, pipeline | 19.96 / 38.07 ms | 17.89 ms | 9.53 / 17.48 ms | 0.48× | 84.1 | 150.1 | 1.78× | 1.05× |
| plain | 32 | 3.2.0 | 98.21 / 165.39 ms | 95.83 ms | 46.57 / 99.15 ms | 0.47× | 71.4 | 130.1 | 1.82× | 1.06× |
| plain | 32 | 3.2.0, pipeline | 81.97 / 137.67 ms | 79.93 ms | 46.57 / 99.15 ms | 0.57× | 83.1 | 130.1 | 1.57× | 1.17× |
| plain | 32 | 3.3.0 | 47.60 / 110.26 ms | 0.00 ms | 44.60 / 121.32 ms | 0.94× | 139.4 | 128.2 | 0.92× | 1.15× |
| plain | 32 | 3.3.0, pipeline | 94.15 / 230.02 ms | 91.36 ms | 44.60 / 121.32 ms | 0.47× | 67.5 | 128.2 | 1.90× | 1.03× |
| `DeltaChannel` | 1 | 3.2.0 | 1.25 / 2.91 ms | 0.00 ms | 1.48 / 6.21 ms | 1.18× | 82.4 | 54.7 | 0.66× | 1.32× |
| `DeltaChannel` | 1 | 3.3.0 | 0.75 / 2.51 ms | 0.00 ms | 1.22 / 4.39 ms | 1.63× | 115.4 | 68.0 | 0.59× | 1.42× |
| `DeltaChannel` | 8 | 3.2.0 | 12.12 / 35.59 ms | 11.39 ms | 5.18 / 26.33 ms | 0.43× | 92.4 | 123.5 | 1.34× | 1.08× |
| `DeltaChannel` | 8 | 3.3.0 | 4.81 / 17.94 ms | 0.00 ms | 4.95 / 27.80 ms | 1.03× | 153.7 | 119.8 | 0.78× | 1.33× |
| `DeltaChannel` | 32 | 3.2.0 | 47.60 / 164.04 ms | 47.02 ms | 38.33 / 105.62 ms | 0.81× | 93.5 | 108.3 | 1.16× | 1.23× |
| `DeltaChannel` | 32 | 3.3.0 | 25.89 / 74.45 ms | 0.00 ms | 39.20 / 109.21 ms | 1.51× | 145.2 | 112.9 | 0.78× | 1.33× |

## Threads at once, sync savers, plain graph

| K | Upstream | upstream `put` p50 | ours `put` p50 | ours / upstream | turns/s, upstream | turns/s, ours | ours / upstream |
|---|---|---|---|---|---|---|---|
| 1 | 3.2.0 | 3.82 ms | 4.57 ms | 1.20× | 42.6 | 34.6 | 0.81× |
| 1 | 3.3.0 | 3.43 ms | 3.37 ms | 0.98× | 48.7 | 53.9 | 1.11× |
| 8 | 3.2.0 | 35.06 ms | 22.00 ms | 0.63× | 42.7 | 58.4 | 1.37× |
| 8 | 3.3.0 | 37.57 ms | 21.93 ms | 0.58× | 37.8 | 55.6 | 1.47× |

## One thread, ours / upstream

| Workload | Upstream | Turns | disk | `put` p50 | `put` p95 | `get_tuple` p50 | `get_tuple` p95 |
|---|---|---|---|---|---|---|---|
| `W-graph` | 3.2.0 | 400 | 0.15× | 0.38× | 0.56× | 0.77× | 0.69× |
| `W-graph` | 3.3.0 | 100 | 0.34× | 0.68× | 0.70× | 1.00× | 1.21× |
| `W-send` | 3.2.0 | 400 | 0.11× | 0.28× | 0.31× | 0.66× | 0.72× |
| `W-send` | 3.3.0 | 100 | 0.21× | 0.43× | 0.30× | 0.76× | 0.85× |
| `W-interrupt` | 3.2.0 | 400 | 0.16× | 0.37× | 0.43× | 0.68× | 0.56× |
| `W-interrupt` | 3.3.0 | 100 | 0.36× | 0.69× | 0.71× | 0.89× | 0.89× |
| `W-delta` | 3.2.0 | 400 | 0.95× | 0.97× | 1.52× | 0.77× | 1.24× |
| `W-delta` | 3.3.0 | 100 | 1.16× | 1.78× | 1.26× | 0.87× | 1.15× |
| `W-delta-nostats` | 3.2.0 | 400 | 0.95× | 1.02× | 1.38× | 0.76× | 1.09× |
| `W-delta-nostats` | 3.3.0 | 100 | 1.07× | 1.71× | 1.47× | 0.83× | 0.65× |
| `W-send-delta` | 3.2.0 | 400 | 0.80× | 0.99× | 1.19× | 0.75× | 0.56× |
| `W-send-delta` | 3.3.0 | 100 | 0.97× | 1.57× | 1.08× | 0.85× | 0.84× |
| `W-interrupt-delta` | 3.2.0 | 400 | 0.94× | 0.91× | 1.21× | 0.74× | 0.90× |
| `W-interrupt-delta` | 3.3.0 | 100 | 1.06× | 1.56× | 1.29× | 0.88× | 0.69× |

## Control: our saver, 3.3.0 run / 3.2.0 run

| Graph | K | `put` p50 | turns/s |
|---|---|---|---|
| plain | 1 | 0.71× | 2.23× |
| plain | 8 | 0.88× | 1.16× |
| plain | 32 | 0.96× | 0.99× |
| `DeltaChannel` | 1 | 0.82× | 1.24× |
| `DeltaChannel` | 8 | 0.96× | 0.97× |
| `DeltaChannel` | 32 | 1.02× | 1.04× |
