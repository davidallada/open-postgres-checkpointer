# ADR-0078 — Our first put to upstream's thread and its delete meet at the parent

- **Status:** Accepted
- **Date:** 2026-12-24
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

`adelete_thread` waits for a `put` under way by locking the thread's head row. A thread upstream created
after `setup()` has none ([ADR-0020](0020-head-rows-for-upstream-threads.md)): our first `put` to it inserts
the row. A delete that ran at the same time had nothing to wait for. It missed the checkpoint the `put`
stored and deleted the values that checkpoint shared with its parent, so part of the thread stayed and
read back without them, in silence. A run of three `put`s racing the delete left that behind in 782 of
11,076 rounds (`measured`, with a script not kept here).

Inserting the head row in the delete was built and reverted (60f2e1c): it deadlocked, needed `INSERT`, and
still admitted a `put` that started during the delete.

## Decision

The two meet at a row both already know, the root checkpoint the `put` goes on from:

- **The `put`** locks its parent `FOR KEY SHARE`, only when the thread has no head row. The parent has to
  exist there anyway; the check now also waits for a delete under way and then finds the checkpoint gone.
  The `put` is refused with `ThreadConflictError`.
- **The delete** first deletes the root checkpoints of those of its threads that have no head row
  (`DELETE_ROOTS_SQL`), then locks the head rows, then deletes the rest, in one transaction. In that order
  it also finds the head row of a `put` it waited for, and so waits for that run's next `put`.

A thread with a head row is as before: its `put` locks no checkpoint, and its delete locks the head row first.

## Alternatives considered

- **Insert the head row in the delete** — rejected, as above.
- **Lock the root checkpoints `FOR UPDATE`, then delete** — rejected: it needs the `UPDATE` privilege on
  `checkpoints`, which a role that only deletes threads does not have today.
- **Lock the parent in every `put`** — rejected: one more row written by each `put`, and a delete, which
  holds the head row first, could deadlock with it.
- **An advisory lock per thread** — rejected: every `put` would take it, or the `put` would have to know that
  a delete is coming.
- **Seed the head row when a run reads the thread** — rejected: a read would write, and fail on a standby.

## Consequences

- `PUT_SQL` changes, for the first `put` to such a thread only. Every `put` sends about 100 bytes more, and
  the statement stays below the 4,096 bytes up to which psycopg remembers how it parsed it.
- `adelete_thread` and `aprune(strategy="delete")` send three statements, still in one round trip.
- Two deletes of several such threads at once can deadlock, since a `DELETE` takes its rows in no fixed
  order. Postgres then fails one of them with `DeadlockDetected`, as documented, and a retry is safe.
- `adelete_for_runs` on such a thread refuses a first `put` that comes while it deletes. One already under
  way when it starts is still missed ([ADR-0076](0076-deleting-the-newest-run-moves-the-fence.md)).
- **Not covered:** a `put` without a token that stores every value it names. It is admitted whatever it goes
  on from, as before, and its checkpoint reads back whole. A delete by upstream's saver takes no lock.

## References

- [fence-and-expiry.md §3.2](../design/fence-and-expiry.md), [ADR-0017](0017-fence-scope.md)
- `tests/integration/test_sweep.py`
