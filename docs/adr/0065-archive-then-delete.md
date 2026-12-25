# ADR-0065 — Archive idle threads, then delete what the archive holds

- **Status:** Proposed (one point later amended: a kept thread does not count towards `max_threads` either, by
  [ADR-0092](0092-kept-threads-do-not-count.md))
- **Date:** 2026-12-23
- **Supersedes:** _none_ (extends [ADR-0019](0019-expiry-model.md), [ADR-0052](0052-streamed-export-bundle.md))
- **Authors:** project maintainers

## Context

A retention rule often asks for a copy before a deletion. `opc export` and `asweep_expired` do not
combine safely: a write between the two is deleted without being in the copy.

The sweep's lock on the head row (`SWEEP_LOCK_SQL`) does not close that gap. It checks the row's
generation and touch time, which a subgraph's put, a write without a read token and every write by
`langgraph-checkpoint-postgres` leave alone. It also stops only this saver's writers: upstream's never
touches the head row, so it can commit a row between any check and the delete that follows.

## Decision

`ext.aarchive_expired` archives each thread `asweep_expired` would pick, in three steps:

1. Read the `xmin` of every row the thread has in the three tables. An insert or an update gives a row
   the id of its own transaction, whichever saver sent it.
2. Export the thread to the caller's `write`, which returns once the bundle is durable. The bundle
   goes through the import's own reader on the way: this saver can store a value an import refuses,
   and then the bundle must not become the only copy. `write` must have come to the bundle's end.
3. In one transaction, take the sweep's lock and delete the thread with a statement that returns the
   `xmin` of each row it deleted. Unless those are the ones step 1 read, and as many as the bundle has
   rows, roll back, keep the thread and call the caller's `discard`.

Every row deleted was then there before the export and unchanged since. The number shows that the bundle
holds it: a damaged index, as after a change of the server's collation, can hide a row from the export and
not from the delete. The delete is a statement of its own, `ARCHIVE_DELETE_SQL`, that repeats `SWEEP_DELETE_SQL`'s rule for a
root checkpoint newer than the head.

After an error that leaves the commit in doubt, a lost connection say, the bundle is not discarded: it
may be the only copy.

`opc archive` writes one file per thread. It syncs the file, renames it, and syncs the directory before
the delete. Names carry a hash of the thread id and a random part, and are lowercase.

## Alternatives considered

- **Check under the lock, then run `SWEEP_DELETE_SQL`** — rejected: the delete has a newer snapshot than
  the check, and upstream can commit between them. A delete that waits on an uncommitted update also
  deletes the updated row, which no check in an earlier statement can see.
- **One `REPEATABLE READ` transaction** — rejected: a subgraph put that commits between its snapshot and
  its lock would be left behind with no head row, where no sweep finds it.
- **`LOCK TABLE`** — rejected: it stops every put in the database.
- **A row count, or the newest checkpoint id** — rejected: a put sent again and a special write update a
  row in place.
- **Hold the lock during the export** — rejected: a run on the thread would wait for the whole export,
  and upstream's writers would not wait at all.
- **`write` alone, and the kept threads in the report** — rejected: a bundle of a thread that still
  exists would look final until the call ends. Hence `discard`.

## Consequences

- A thread whose rows were only rewritten, by `compact` or `rehydrate`, or pruned meanwhile is kept, and
  archived by a later call.
- A crash or a lost connection can leave a bundle whose thread still exists. The next call writes another.
- A row upstream commits while the delete runs is not deleted. It is left without a head row, as after
  `asweep_expired`.
- Each bundle is decompressed once more while it is written, with the memory an import needs for that.
- A thread that fails stays the longest idle. So it does not count towards the call's `max_threads`, or
  enough of them would keep every later call from reaching another thread. Each call tries them again.
- One call holds the `xmin`s of one thread at a time, about 10 bytes a row.

## References

- `src/open_postgres_checkpointer/ext/archive.py`, `ARCHIVE_DELETE_SQL` in
  `src/open_postgres_checkpointer/ext/_sql.py`
- [ADR-0044](0044-ext-module.md), [ADR-0051](0051-retention-by-metadata-and-thinning.md)
