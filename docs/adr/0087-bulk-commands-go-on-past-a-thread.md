# ADR-0087 — Bulk commands go on past a thread they cannot finish

- **Status:** Proposed (extended to `rehydrate` by
  [ADR-0093](0093-rehydrate-goes-on-past-a-damaged-row.md))
- **Date:** 2026-12-24
- **Supersedes:** _none_ (extends [ADR-0079](0079-thinning-goes-on-after-a-timeout.md) to the commands it
  left out; amends one point each of [ADR-0050](0050-in-place-compaction.md) and
  [ADR-0073](0073-delete-threads-by-metadata.md))
- **Authors:** project maintainers

## Context

ADR-0079 made thinning, archiving and expiry go on after a thread that times out. Three cases still
stopped for good at one thread:

- `adelete_threads_matching` and `opc delete --filter` ended at the first thread whose delete ran into
  `statement_timeout` or `lock_timeout`. Neither that thread nor the ones already deleted were named.
- `compact` and `opc compact` ended at the first thread that timed out or deadlocked. They go in
  `thread_id` order, so after a timeout every rerun ended at the same thread.
- `asweep_expired` counted a thread that a foreign key of the application's own table refers to, and said
  nothing. Such a thread stays the longest idle. With `max_threads` of them, the documented loop on `more`
  never ended and no other thread was deleted. Thinning and pruning by age were as silent about such a
  thread, and on Postgres 18 a key with `ON DELETE RESTRICT`, which has an error of its own there, ended
  their pass.

## Decision

One rule for all of them, the one of ADR-0079: a thread that fails is counted, one that can fail on every
call is logged with its ID, and the call goes on. `pg_cancel_backend` still ends the call.

- `adelete_threads_matching` lists a thread that timed out in `failed` and logs why. `opc delete --filter`
  prints that on stderr and still exits with 1 when a thread failed.
- `asweep_thin`, `asweep_older_than` and `adelete_threads_matching` log a thread that a foreign key
  refers to. A prune can also meet a key of ours, when a put meanwhile stored a patch against a value it
  deletes. That passes, and costs one log line, which names the constraint. Only `SerializationFailure`
  and `DeadlockDetected` are counted without one.
- `compact` counts a thread that timed out or met a conflict in the new field `threads_failed`, and logs
  it. Batches committed before the failure stay: each is its own transaction, and a thread compacted in
  part reads back the same. `opc compact` prints the warning on stderr and exits with 0, as `opc sweep`,
  `opc thin`, `opc prune` and `opc archive` do.
- `asweep_expired` treats a foreign key error as it treats a timeout: logged, and raised at the end of a
  call that deleted no thread. This saver's own runs do not cause that error there. A put needs the head
  row, which the sweep holds, so a new patch cannot refer to a value the sweep is deleting.
- `aarchive_expired` logs why it left a thread, and lists one in `failed` that a key with
  `ON DELETE RESTRICT` holds on Postgres 18. That error ended the call after the bundle was written.

## Alternatives considered

- **`opc compact` exits with 1 when a thread failed**, as `opc delete --filter` does — rejected: a delete
  that left a thread behind has not done what was asked, while maintenance goes on at its next run.
- **`compact` raises when it finished no thread**, as `asweep_expired` does — rejected: `compact` has a
  cursor, `last_thread_id`, so a loop on `has_more` ends.
- **Expiry: skip threads another table refers to when picking candidates** — rejected: the saver does not
  know the application's tables, and a check of the catalog on every pass is paid by everyone.

## Consequences

- `opc compact` used to exit with 1 on a timeout or a deadlock. A job that looked only at the exit code
  now has to read `threads_failed` (`--json`) or stderr.
- A loop on `asweep_expired(...).more` that used to spin now raises `ForeignKeyViolation`, or
  `RestrictViolation` on Postgres 18 for a key with `ON DELETE RESTRICT`. The application has to delete its
  own rows first, or declare the key with `ON DELETE CASCADE`.
- A single call raises too, also when `more` would be false, if such threads are the only idle ones. A
  scheduled job that calls `asweep_expired` without handling the error starts to fail then. `opc sweep`
  does not: it names the threads on stderr and exits with 0.
- With a timeout set too low, each thread waits for it before the call goes on.

## References

- `timed_out` in `src/open_postgres_checkpointer/_errors.py`, `prune_each` in
  `src/open_postgres_checkpointer/ext/retention.py`, `_compact_thread` in
  `src/open_postgres_checkpointer/compact.py`, `_sweep_expired` in `src/open_postgres_checkpointer/aio.py`
- `tests/integration/test_delete_matching.py`, `tests/integration/test_compact.py`,
  `tests/integration/test_sweep.py`
