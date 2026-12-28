# ADR-0070 — A sweep that deletes old checkpoints of every thread

- **Status:** Accepted (one point later amended: `asweep_thin` goes on after a timeout too, by
  [ADR-0079](0079-thinning-goes-on-after-a-timeout.md); two later superseded: `opc prune` has a dry run,
  and its `--max-threads` counts only the threads it deleted from, by
  [ADR-0104](0104-dry-run-for-thin-and-prune.md))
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
  covers the conflicts `asweep_thin` counts, a `ts` Postgres cannot read, and the server's
  `statement_timeout` or `lock_timeout` ending the thread's prune. All but the conflicts can fail on
  every pass, and would then keep every thread after them from being pruned. They are also logged with
  the thread ID, and `opc prune` prints that to stderr. `asweep_thin` still ends on a timeout.
- **Any other error ends the pass:** a lost connection, or a timeout while reading a page of threads.
  The threads already pruned stay pruned. Running again is safe and starts over.
- **`pg_cancel_backend` ends the pass too.** Whoever cancels a job that deletes history means it to
  stop. It has the SQLSTATE of a statement timeout, and only the server's message tells them apart, so
  on a server whose `lc_messages` translates it, a statement timeout also ends the pass.
- **`after_thread=None` starts at the beginning.** `""` is a thread ID, so as a cursor it means "after
  that thread", and the thread itself is visited.
- **A thread with a root checkpoint newer than its head is visited.** `asweep_thin` leaves it alone
  because upstream wrote it and its idle time is unknown. Here each checkpoint carries its own time.
- **`opc prune` asks for no confirmation and has no dry run,** as `opc thin`. `--older-than` is
  required and every thread keeps its latest state. It takes `--filter` or `--thread-id`, not both.
  Failed threads leave the exit code at 0.
- **`opc prune --older-than 30` is refused** (exit code 2). The other commands read a number without a
  unit as seconds. They take idle threads only; here a forgotten `d` would delete nearly all history
  of the threads in use. The command is new, so no job depends on it.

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
