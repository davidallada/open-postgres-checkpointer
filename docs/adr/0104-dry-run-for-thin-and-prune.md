# ADR-0104 — A dry run for thinning and pruning by age, and a limit that reaches every thread

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** in part, [ADR-0059](0059-destructive-commands.md) (that `opc thin` has no dry run) and
  [ADR-0070](0070-sweep-by-age.md) (that `opc prune` has none, and that its `--max-threads` counts every
  thread it visits)
- **Authors:** project maintainers

## Context

`opc thin` and `opc prune` delete history as soon as they run, and nothing showed beforehand how much. Which
checkpoints go is not only a matter of `--older-than` and `--keep-last`: a kept checkpoint's `DeltaChannel`
history keeps others, and a subgraph call goes with its root checkpoint. So a user cannot work it out.

`opc prune --max-threads N` started at the first thread each time and counted every thread it visited. A
scheduled job with a limit therefore pruned the same `N` threads for good and never reached the others.

## Decision

- **`dry_run=True`** on `asweep_thin`, `asweep_older_than` and their sync twins, and `--dry-run` on both
  commands. `_retain` takes the steps of a real run, in the same snapshot, and returns before its first
  write with the number of checkpoints its delete would remove. It locks no row, moves no head row and
  leaves the saver's cached bases.
- **`failed` can be above 0 in a dry run:** a thread whose rows Postgres cannot read fails there as well.
  What only a delete meets is not seen: another transaction, a foreign key of the application's table, a
  timeout of the delete, a damaged value that only the delete reads.
- **On a connection you hold, both dry runs are refused in your transaction,** as the real runs are: they
  read in a snapshot of their own. The one of `asweep_expired` is a single statement and is not
  ([ADR-0102](0102-a-saver-on-a-connection-the-caller-holds.md)).
- **A dry run can be looped.** It returns the same cursor as a real call. `asweep_expired` has no cursor,
  so its dry run cannot.
- **`ThinReport.deleted`** is new, for real runs too, as `AgeSweepReport` has it. It is the last field and has
  a default, so code that builds a report itself, as a test does, still works.
- **`opc prune --max-threads N` ends once `N` threads lost a checkpoint.** A thread with nothing to delete, or
  that failed, does not count, as in `opc sweep`. Threads are picked 100 at a time whatever the limit, and
  a run can end in the middle of a batch: `last_thread_id` is then the last thread visited, and `more` is
  true. `--dry-run` counts the same way.
- **`max_threads` of `asweep_older_than` still counts the threads visited.** Callers page with it.

## Alternatives considered

- **A statement that counts what would go** — rejected: a second statement of the rules, which could differ
  from the first.
- **Delete and roll back,** as `arewind_thread` does — rejected: it locks every row it only means to count, and
  a prune or delete of the thread would wait for it, or fail.
- **Ask for as many threads as the limit leaves** — rejected: with one left, that is one page query for each
  thread passed.
- **Remember in the database where the last run stopped** — rejected: a table and a migration for what a pass
  over the threads finds out.

## Consequences

- With a limit, a run can visit every thread. It bounds what the run deletes, not how long it takes.
- A job reaches the last threads only if it prunes threads faster than they get old checkpoints.
- A dry run reads what the real run reads before it deletes, so it is not free on a large database.
- `opc thin --max-threads` still counts a thread that keeps more than `--keep-last` checkpoints and loses
  nothing. In a scheduled job, leave the limit out.

## References

- `_retain` in `src/open_postgres_checkpointer/aio.py`, `_prune` in `src/open_postgres_checkpointer/cli.py`
- `tests/integration/test_sweep_dry_run.py`, `tests/integration/test_sweep_older_than.py`
- [ADR-0092](0092-kept-threads-do-not-count.md), the same rule for `opc archive`
