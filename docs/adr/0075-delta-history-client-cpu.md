# ADR-0075 — A delta history's small writes decompress on the event loop

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** _none_ (amends rule 5 of the `aio.py` module docstring, as
  [ADR-0049](0049-small-pending-writes-on-the-event-loop.md) does)
- **Authors:** project maintainers

## Context

Against upstream 3.3.0, whose async saver takes no lock on a pool, ours reached 0.78× its turns/s on a
`DeltaChannel` graph at 8 and 32 threads ([upstream-3-3-0.md](../design/upstream-3-3-0.md)). The bar is
1.0× ([ADR-0048](0048-k32-concurrency-bar.md)).
[delta-concurrency-cost.md](../design/delta-concurrency-cost.md) finds the limit in the client: one
Python process uses one core, and ours spends more of it per turn. Two causes stand out.

- **Decompression on the codec thread.** A turn's history read decompresses about 58 pending writes of
  397 to 765 bytes. zstd gives the interpreter lock up at every value. The event loop takes it, and the
  codec thread has to win it back each time.
- **Parsing.** psycopg remembers how it parsed a statement's placeholders only for statements of at most
  4,096 bytes. `PUT_SQL` (6,744 bytes), the reads and the history are longer, so each call parsed them
  again.

## Decision

`aget_delta_channel_history` decompresses its small pending writes on the event loop, up to
`_INLINE_WRITES_BYTES` (64 KiB, the bound of ADR-0049) of decompressed bytes per call, and then hops to the
codec thread once. Deserializing, larger values, snapshots and patches stay on the codec thread, and so does a
write that is damaged or records no size, which that thread reads or reports as before.

`_fetch` and `_fetch_tuples` send every statement through `_sql.shorten`, which drops comments and line
breaks and numbers the placeholders. The statements in `_sql.py` stay readable. A test holds each statement of
a turn under psycopg's limit.

## Measurements

**The probe, one saver per process.** Turns/s against upstream 3.3.0 on a `DeltaChannel` graph, arms
interleaved on one Coder workspace, with the probe of [delta-concurrency-cost.md](../design/delta-concurrency-cost.md). Medians of five repetitions at 8
threads and four at 32, with the range over the repetitions:

| Saver | 8 threads | 32 threads | client CPU per turn, 8 threads | event-loop lag p99, 8 threads |
|---|---|---|---|---|
| upstream 3.3.0 | 1.00× | 1.00× | 9.8 ms | 35 ms |
| ours, 1.5.1 | 0.88× (0.87 to 0.89) | 0.90× (0.88 to 0.91) | 11.6 ms | 36 ms |
| shorter statements only | 0.93× (0.87 to 0.94) | not run | 11.0 ms | 36 ms |
| both changes | 0.99× (0.95 to 1.01) | 1.00× (0.98 to 1.02) | 9.9 ms | 36 ms |

A second series at 8 threads gave 0.89× for 1.5.1 and 1.00× for both changes. Its loop lag p99 was 34 ms
for 1.5.1 and 38 ms for both changes; at 32 threads it was 41 and 37 ms.

On the plain graph, which only the shorter statements touch, three repetitions each: 0.97× to 1.05× at 8
threads and 0.97× to 1.04× at 32.

**`four_arm.py`, the harness the bar is read from**, on a second host, gains as much but ends lower. Ours /
upstream 3.3.0, medians of four repetitions, 1.5.1 → this change
([runs](../design/upstream-3-3-0.md#after-adr-0075)):

| Graph, threads | turns/s | `put` p50 | `put` p95 | client CPU per turn |
|---|---|---|---|---|
| `DeltaChannel`, 8 | 0.84× → 0.97× | 0.98× → 0.79× | 1.38× → 1.21× | 1.22× → 1.04× |
| `DeltaChannel`, 32 | 0.74× → 0.87× | 1.50× → 0.66× | 1.51× → 1.90× | 1.40× → 1.15× |
| plain, 8 | 0.84× → 0.99× | 0.98× → 0.90× | 1.16× → 0.92× | 1.22× → 1.09× |
| plain, 32 | 0.93× → 1.03× | 0.87× → 0.75× | 1.35× → 1.06× | 1.14× → 1.04× |

Our disk moves by at most 0.7 % on any workload; upstream's, the same code in both, by up to 1.2 %.

**What is left is compression.** In the same runs our saver without patches or compression (`ours-core`)
does 1.05× and 0.97× upstream's turns/s on the `DeltaChannel` graph at 8 and 32 threads.

## Alternatives considered

- **Decode reads whole on the event loop** — rejected: 1.06× upstream's turns/s, but the event loop's
  lag p99 rises from 36 to 49 ms (upstream: 35 ms). Deserializing messages is the longer part, and it is what
  ADR-0049 keeps off the loop.
- **Store values under 1 KiB uncompressed by default** — not taken: it buys 6 to 10 % more turns/s on a
  `DeltaChannel` graph and costs 5 % more disk at 400 turns (above the empty schema 0.95× → 1.00×
  upstream's; the bar is 1.05×). That clears 1.0× on one host (0.98× → 1.08× at 8 threads, 0.98× → 1.05×
  at 32) and not on the other (0.89× → 0.93×, 0.87× → 0.93×), and it changes what is stored. 512 bytes
  gains nothing clear. `PatchConfig(min_compress_bytes=1024)` does it today for who wants it
  ([`harness.out`](https://github.com/davidallada/open-postgres-checkpointer/tree/main/benchmarks/results/2026-12-23-3671346-delta-cost)).
- **Do the same in `aget_tuple`** — rejected: no gain (0.99×). It returns few stored values on this graph.
- **Decode small checkpoints of `aget_tuple` on the event loop, without the hop** — rejected: 1.01× against
  1.00× at 8 and at 32 threads, inside the spread of the repetitions, for a second rule about what may run
  on the loop.
- **psycopg's raw cursor (`$1` placeholders, no parsing)** — rejected: it replaces the pool's own
  `cursor_factory`, which tracing tools set, and has no binary placeholder for the blob arrays.
- **Shorten the SQL by hand** — rejected: `PUT_SQL` needs one-letter names to fit, and its comments are why
  it can be reviewed.

## Consequences

- Our turns/s on a `DeltaChannel` graph gain 11 to 18 % against upstream's at 8 and 32 threads. How close
  that comes depends on the host: level with upstream on one, 0.97× and 0.87× on the other. Stored bytes do
  not change.
- The bar of ADR-0048 is met for `put` p50 in all four cells and still missed for turns/s in three: plain at 8
  threads (0.99×) and `DeltaChannel` at 8 and 32. Closing the rest means compressing less.
- At 32 threads on a `DeltaChannel` graph `put` p95 rises from 114 to 151 ms (upstream: 80 ms). Calls no longer
  queue for the codec thread, so they reach the 8 pool connections together and wait there: `pool_wait` p95 goes
  from 75 to 126 ms. `ours-core`, which has no such queue, has 1.5× upstream's p95 or more with and without the
  change.
- The event loop decompresses up to 64 KiB per history read. The 58 writes of the measured workload take
  about 0.35 ms (`inferred`, from 5.9 µs each in a scratch timing). The loop's lag p99 moved by up to 4 ms
  in either direction between the runs above.
- Server logs and `pg_stat_activity` show the short form: no `--` comments, numbered parameters as before. A
  comment that must reach the server is written `/* */`.
- `PUT_SQL` is sent as 3,943 bytes, 153 under the limit. When it outgrows the limit, the test says so;
  dropping the spaces around brackets and commas would save about 200 more.
- The bulk reads in `ext/` and `alist` still decompress on their worker thread.

## References

- [ADR-0048](0048-k32-concurrency-bar.md), [ADR-0049](0049-small-pending-writes-on-the-event-loop.md)
- [delta-concurrency-cost.md](../design/delta-concurrency-cost.md)
- `tests/test_sent_statements.py`;
  `tests/integration/test_patch_storage.py::test_a_delta_history_decompresses_small_writes_on_the_loop_and_large_ones_off_it`
