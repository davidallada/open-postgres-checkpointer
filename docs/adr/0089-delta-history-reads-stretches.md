# ADR-0089 — Delta history is read a stretch of checkpoints at a time

- **Status:** Proposed
- **Date:** 2026-12-25
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

`aget_delta_channel_history` walked the parent chain in one recursive statement, one checkpoint per
hop, with a key probe for the checkpoint, one per channel for its stored value and one for its pending
writes. The walk ends when every channel asked for is seeded, so the channel that stores a value least
often decides its length. A Deep Agent asks for `messages` and `files`. In a recorded conversation of
300 turns, 7 checkpoints each, `messages` was stored about every 88 checkpoints and `files` about every
860: at turn 100 each turn walked all 700 checkpoints of the thread.

Two plan choices made it worse. A generic plan cached while the tables were empty, as every pool
connection of a new database has, found a checkpoint's pending writes through the `(thread_id)` index
and so read all writes of the thread at each hop, until the tables were analysed. And the loop guard's
`SELECT count(*)` was priced for the whole thread although it rarely ran: on one thread of 12,000
checkpoints the custom plan passed `jit_above_cost`, and compiling took longer than the walk.

## Decision

We will read the chain in stretches. A checkpoint's parent is nearly always the next older one, so each
step of the recursion reads a page of checkpoints, newest first, from the primary key, and takes the run
in which each checkpoint is the parent of the one before. The next page starts at the parent of the last
one, wherever a branch put it. The first page is of 16 checkpoints, each later one of twice the last
stretch, at most 256: pages grow along a straight chain and shrink after a branch. Pending writes come
from one key range per stretch. A stored value is looked up once per version and page. Of values stored
in the checkpoint itself, a page keeps only the names of their channels: 256 checkpoints with a long text
each are many megabytes.

A loop of parents, which reused checkpoint ids can leave, has at least one checkpoint whose parent is
not older. The walk counts such parents and remembers the 1st, then the 2nd, 4th, 8th and so on
(Brent's algorithm). It stops when it comes back to the one it remembers, and the writes of checkpoints
it had already seen are dropped. So the thread is no longer counted, and a thread without such a parent,
which is nearly every one, pays nothing for the check. A host whose clock lags leaves such parents too,
without a loop.

The rows are the same as before, in every column, and so is the Python that reads them. `walk_sql` stays
for the statements that need every hop as a row, none of which runs in a turn: prune, a fork's
copy and rewind.

## Alternatives considered

- **Upstream's two stages**: one page of up to 1,024 checkpoints, walked in Python, then the writes by
  `checkpoint_id = ANY (...)` — rejected: it needs a second round trip in every turn, and the first
  page is that large on a walk of three checkpoints too.
- **Keep the walk and only fix the two plans** — rejected: 700 hops of three probes remain, which was
  most of the time once the tables had statistics.
- **The same, with the writes found by a list of ids** — rejected: a plan made without statistics
  read all writes of the thread and compared each with the list (PostgreSQL 15).
- **Store a value more often**, so that walks are short — not ours to decide: the graph sets it.

## Consequences

- A long walk costs the server less, also when its plan was cached before the tables were analysed.
  Measurements: [delta-history-turn-profile.md](../design/delta-history-turn-profile.md#a-stretch-at-a-time).
- One such plan is still not the best. When a connection makes it while `checkpoint_writes` holds about
  60 to 290 rows and was never analysed, it finds the writes through the `(thread_id)` index: the
  planner expects one row either way, and the primary key's index is a level deeper. That reads all
  writes of the thread, once per stretch instead of once per hop, until the table is analysed.
- A walk that switches between two branches at every checkpoint takes a page per checkpoint and is
  slower than before. LangGraph writes such a thread only when two forks of it grow in turns.
- A parent newer than its child also starts a new page. A few of them do not show; a chain in which
  every other one is newer is several times slower than before.
- A walk that ends at the first checkpoint reads up to 16 of them instead of one. Later pages reach past
  the end as well, which shows when the checkpoints themselves hold long texts: a walk of 50 steps went from
  1.0 to 1.3 ms with 2 KB in each, and from 3.6 to 6.6 ms with 200 KB.
- The chain and seed rules now exist twice, here and in `walk_sql`. A test compares this statement with
  a walk written by hand, over random threads with branches, loops and missing parents.
- PostgreSQL's cost estimate grows with the pending writes of the thread. At 1,920,000 of them (24,000
  checkpoints of 80 writes), analysed, it passes `jit_above_cost`: a read of 30 checkpoints then takes about
  25 ms instead of about 1 ms. At 960,000 it does not. Before, 12,000 checkpoints of a few writes each
  could be enough.
- The estimate must also stay near the same when the tables get their first statistics. Postgres plans a
  statement anew at each execution while the cached plan's estimate is above the average of those before, and
  this one takes about 0.1 ms longer to plan than the walk. A test counts the plans.
- No id may pass through a column of the recursion that began as a constant: PostgreSQL refuses that when
  the id columns have a collation of their own.
- The statement is close to the 4,096 bytes that psycopg remembers the parse of
  ([ADR-0075](0075-delta-history-client-cpu.md)); a test fails when it grows past them.

## References

- [delta-history-turn-profile.md](../design/delta-history-turn-profile.md), which left the shape of the
  walk open.
- [query-plan-audit.md](../design/query-plan-audit.md)
