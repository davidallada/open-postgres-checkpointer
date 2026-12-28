# ADR-0106 — A thread can have an expiry period of its own

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** in part [ADR-0019](0019-expiry-model.md) (one period per sweep call) and
  [ADR-0051](0051-retention-by-metadata-and-thinning.md) (no column for it, no schema change)
- **Authors:** project maintainers

## Context

A sweep has one period, or one per metadata filter. That fits a tenant or a plan, not one thread that a
user wants to keep, or one that should go after an hour. Metadata is written by a run, so it cannot be
changed afterwards without one, and any sweep without a filter takes the thread anyway.

## Decision

`ext.aset_expiry(saver, thread_ids, idle_for)` (sync: `set_expiry`) stores a period in the new nullable
column `opc_thread_head.idle_for`, and returns the threads it reached. `timedelta.max` keeps a thread
for good, `None` takes the period away.

- **`asweep_expired` and `aarchive_expired` compare with `coalesce(idle_for, <the call's>)`**, when they
  pick threads and again under the row lock, so a period changed in between counts.
- **A period, not a date.** It counts from the last write on the database's clock, as before. Setting
  it is no activity: `touched_at` and the generation stay, so every fence token still matches.
- **Only a thread with a head row can have one.** The caller learns which had none.
- **It belongs to the thread, not to its content.** A copy, a fork and an import start without one, also
  on a head row upstream's delete left behind. A bundle does not hold it: it can be imported years later,
  or beside the original. Our deletes remove it with the row.
- **Thinning and pruning ignore it.** It says when a thread is deleted.
- **One autocommitted `UPDATE` per thread.** It takes `FOR NO KEY UPDATE` on the head row. A root put
  waits for that one update and goes on; subgraph puts and unfenced writes do not wait. A sweep skips the
  row. The update itself waits for a put, a delete, a sweep or `compact` that holds the row, and finds no
  row after a delete. `rehydrate` never touches head rows.
- **Migration 10 adds the column in core `setup()`**, without a default or an index: no row is
  rewritten, head moves stay HOT ([ADR-0024](0024-no-head-time-index.md)), and no put, write or read
  names it.

## Alternatives considered

- **`expires_at`** — rejected: every put would have to move it, or a thread in use would expire.
- **A table of its own** — rejected: the sweep would join it, and upstream's delete, a copy and an import
  would each leave or need one more row.
- **A migration the application opts into**, as [ADR-0044](0044-ext-module.md) asks for new tables and
  indexes — rejected: the sweep would need two forms, and a sweep of an earlier release would then
  delete threads that are to be kept, without an error.
- **`opc expiry`** — left out: the application knows which thread to keep, and `None` and "for good" would
  each need an option.

## Consequences

- Once `setup()` has run, earlier releases refuse the database, as after any migration. Going back
  takes one `DELETE` from the ledger, and the earlier release then ignores the periods
  ([steps](../rollback.md#going-back-to-an-earlier-release)).
- A process of an earlier release that was already running ignores them too: its sweep judges every thread
  by the call's period, and its copy or import leaves a period on a head row that upstream's delete left. So
  set none before every process is replaced.
- Upstream's `delete_thread` leaves the head row and its period. A thread created again under that ID by
  a run has it; without one, a row kept for good stays.

## References

- [fence-and-expiry.md §3](../design/fence-and-expiry.md#3-expiry-and-the-sweeper-feature-9),
  [ADR-0047](0047-fence-aput-writes.md) (the migration before this one)
- `src/open_postgres_checkpointer/ext/expiry.py`
