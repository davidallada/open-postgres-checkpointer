# ADR-0056 — A read-only check of every stored value (`opc verify`)

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A value this saver stored is a compressed copy or a patch, and a patch needs its `opc_blob_patch` row and its base. zstd's checksum keeps a read from returning a wrong value, but damage from outside the saver (a restore that lost a table or a constraint, a manual change, a bad disk) shows only when a run reads the value and gets a `PatchError`. After a restore an operator wants to know before that.

`rehydrate --dry-run` does not answer it: it reads frame headers, not values, and its scan skips a patch whose base is gone.

## Decision

We will ship `ext.averify` / `ext.verify` and `opc verify`. They decompress every value and pending write whose type is ours, decode each patch against its base, and compare `opc_blob_patch` with the values it names. They change nothing.

- **Problems are data, not exceptions.** Each has a short `kind` and the row's key, and the check goes on after it. `opc verify` exits 1 when there is one.
- **One snapshot per thread.** Each thread is read in its own `REPEATABLE READ, READ ONLY` transaction, on a connection given back before the next one, so live writers, prunes and deletes cause no false problem and a hot standby can run it.
- **Bounded memory.** Rows are read as the streamed export reads them ([ADR-0052](0052-streamed-export-bundle.md)): keys and sizes from a server-side cursor, then the values, about 8 MiB as stored at a time. Decoded values are dropped one by one.
- **Paged by thread.** `max_threads`, `after_thread`, `more` and `last_thread_id` work as in `asweep_thin`. Threads are found by one primary-key probe each in `checkpoint_blobs`, `checkpoint_writes` and `opc_blob_patch`.
- **No `setup()` needed.** Whether `opc_blob_patch` exists is asked of the table, in each thread's snapshot, not of our ledger: a restore can lose either alone. Without the table every patch counts as having no side row, which is what a restore of upstream's tables alone leaves.

## Alternatives considered

- **Also check upstream's plain rows** — rejected: they carry no checksum, and running them through the serializer would execute what the serializer allows.
- **Report a channel version that has no stored value** — rejected: LangGraph keeps small values inside the checkpoint row and `DeltaChannel` versions have no value of their own, so a missing row is normal and cannot be told from a lost one.
- **One snapshot for the whole database** — rejected: it would hold back vacuum for as long as the check runs, and nothing links one thread's rows to another's.
- **Repair** — rejected: the lost bytes are not in the database. Restore the thread, or delete it.

## Consequences

- An operator can check a restore, a standby or a suspect thread before a run meets the damage.
- A full check reads and decompresses everything this saver stored. No timing was taken.
- A clean report says nothing about upstream's plain rows, nor about a value whose row is missing altogether: a run goes on silently with that channel missing.
- `ext.verify` is the function, so its module is named `ext/integrity.py`.

## References

- [Issue 56](https://github.com/davidallada/open-postgres-checkpointer/issues/56), [ADR-0044](0044-ext-module.md), [ADR-0052](0052-streamed-export-bundle.md)
- `src/open_postgres_checkpointer/ext/integrity.py`
