# ADR-0070 — A sweep that deletes old checkpoints of every thread

- **Status:** Proposed
- **Date:** 2026-12-23
- **Supersedes:** _none_ (extends [ADR-0068](0068-prune-by-age.md) and
  [ADR-0059](0059-destructive-commands.md))
- **Authors:** project maintainers

## Context

[ADR-0068](0068-prune-by-age.md) deletes the old checkpoints of threads the caller names. "Keep 30
days of history" is a rule for the whole database, run on a schedule. The sweeps that need no names
(`asweep_expired`, `asweep_thin`, `aarchive_expired`) take idle threads only, so a thread in daily
use grows for good.

## Decision

`ext.asweep_older_than(saver, age, *, keep_last=1, filter=None, max_threads=100, after_thread=None)`
(sync: `sweep_older_than`) runs `aprune_older_than` on one page of threads, each on its own, and
returns an `AgeSweepReport`. `opc prune` loops it.

- **Which threads:** those with a head row, by its primary key in `thread_id` order, that have a root
  checkpoint. When a thread was last written plays no part. A thread upstream created after
  `setup()` has no head row and is not visited until `opc seed-heads` runs.
- **The page does not say which threads have something to delete.** Every thread counts towards
  `max_threads`, and the cursor moves past those with nothing old.
- **A thread that fails does not stop the pass.** It is left as it was and counted in `failed`. That
  covers the conflicts `asweep_thin` counts and a `ts` Postgres cannot read. The second fails again
  on every pass, so it is also logged with its thread ID, and `opc prune` prints that to stderr.
- **`after_thread=None` starts at the beginning.** `""` is a thread ID, so as a cursor it means "after
  that thread", and the thread itself is visited.
- **A thread with a root checkpoint newer than its head is visited.** `asweep_thin` leaves it alone
  because upstream wrote it and its idle time is unknown. Here each checkpoint carries its own time.
- **`opc prune` asks for no confirmation and has no dry run,** as `opc thin`. `--older-than` is
  required and every thread keeps its latest state. It takes `--filter` or `--thread-id`, not both.
  Failed threads leave the exit code at 0.

## Alternatives considered

- **Pick only the threads that have old checkpoints** — rejected: the statement would read the `ts` of
  every checkpoint it passes, and one that cannot be read would fail the page, and so the pass.
- **`--yes`, as `opc delete`** — rejected: the command is meant for a scheduled job, which would
  always pass it.
- **A non-zero exit code when a thread failed** — rejected: a conflict with a running graph is
  ordinary, and the next run deals with it. `opc sweep` and `opc thin` exit with 0 as well.

## Consequences

- A pass reads the `ts` of every checkpoint of every thread it visits, also when nothing is old.
- With `--max-threads` in a scheduled job, every run starts from the first thread and the last ones
  are never reached.

## References

- [ADR-0044](0044-ext-module.md), [ADR-0051](0051-retention-by-metadata-and-thinning.md),
  [ADR-0066](0066-seed-thread-heads.md)
