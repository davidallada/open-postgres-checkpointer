# ADR-0078 — Our first run on upstream's thread and its delete meet at the parent

- **Status:** Accepted
- **Date:** 2026-12-24
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

`adelete_thread` waits for a `put` under way by locking the thread's head row. A thread upstream created
after `setup()` has none ([ADR-0020](0020-head-rows-for-upstream-threads.md)): our first `put` or write to it
inserts the row. A delete that ran at the same time had nothing to wait for. It missed the checkpoint the
`put` stored and deleted the values that checkpoint shared with its parent, so part of the thread stayed and
read back without them, in silence. A run of three `put`s racing the delete left that behind in 782 of
11,076 rounds (`measured`, with a script not kept here).

Inserting the head row in the delete was built and reverted (60f2e1c): it deadlocked, needed `INSERT`, and
still admitted a `put` that started during the delete.

## Decision

The two meet at a row both already know, the root checkpoint the run goes on from:

- **The delete** first deletes the root checkpoints of those of its threads that have no head row
  (`DELETE_ROOTS_SQL`), then locks the head rows, then deletes the rest, in one transaction. In that order
  it also finds the head row of a `put` it waited for, and so waits for that run's next `put`.
- **A run that read the thread at generation 0** sends its root `put`s and writes as `GENERATION_0_PUT_SQL`
  and `GENERATION_0_*_WRITES_SQL`: the same statements, which also lock the head row, if there is one, and
  then that checkpoint `FOR KEY SHARE`. That a `put` goes by what the run read, and not by whether the head
  row exists, matters: a subgraph or a seed can insert the row while the delete runs. The writes lock too
  because a resumed run writes before its first `put`, and a write gives the thread a new generation. A
  second run that read that generation during the delete would lock nothing.
- **`ext.arewind_thread`**, which inserts the head row itself, locks the root checkpoints of such a thread
  before that. Otherwise the two would wait for each other.

Whichever comes second waits for the first: the delete then takes what the run saved with it, or the run
finds its parent gone and is refused with `ThreadConflictError`.

Every other `put` and write sends the statement it sent before, byte for byte. So does the first run on a new
thread, whose read found nothing.

## Alternatives considered

- **Insert the head row in the delete** — rejected, as above.
- **Lock the parent only in a `put` that finds no head row** — built and rejected: a run whose write had
  inserted the row was still admitted, and the `put` deadlocked with a rewind.
- **Lock the parent in every `put`** — rejected: one more row written by each.
- **An advisory lock per thread**, taken by whatever inserts a head row — rejected: four statements would
  take it, and a delete of many threads would hold as many locks, which the server limits.
- **Lock the root checkpoints `FOR UPDATE` in the delete** — rejected: it needs the `UPDATE` privilege on
  `checkpoints`, which a role that only deletes threads does not have today.
- **Seed the head row when a run reads the thread** — rejected: a read would write, and fail on a standby.

## Consequences

- On a thread at generation 0, one upstream created or one adopted by `setup()`, each root `put` and write of
  our first run also locks its parent's row and the head row: 112 to 140 bytes more WAL per `put`
  (`measured`, with a script not kept here). Later runs read a newer generation.
- `GENERATION_0_PUT_SQL` is 4,089 bytes as sent, 7 below the size up to which psycopg remembers how it parsed
  a statement ([ADR-0075](0075-delta-history-client-cpu.md)). A unit test fails when it outgrows it.
- `adelete_thread` and `aprune(strategy="delete")` send three statements, still in one round trip.
- What a subgraph stores during the delete can stay, with a head row. Its run is refused at its next root
  `put` or write, and a sweep deletes the rest.
- `adelete_for_runs` on such a thread refuses a `put` that comes while its `DELETE` runs. A `put` or write that
  comes just before that, or is under way then, is still missed, and so is the `put` of a run that reads the
  generation such a write gave the thread ([ADR-0076](0076-deleting-the-newest-run-moves-the-fence.md)).
- A deadlock is possible when the thread gets its head row while the delete, the rewind or the run is between
  its two locks, and another of them then takes that row first. Postgres fails one with `DeadlockDetected`,
  where all of them went through before, and nothing is left half-deleted. It took a pause to reproduce.
- **Not covered:** a `put` without a token that names values it does not store, and a run that reads what one
  without a token stored during the delete; a delete by upstream's saver; and a delete, `put` or write by a
  version of this saver before this change, as in a rolling deploy. None of those takes the lock.

## References

- [fence-and-expiry.md §3.2](../design/fence-and-expiry.md), [ADR-0017](0017-fence-scope.md)
- `tests/integration/test_sweep.py`, `tests/integration/test_ext_rewind.py`
