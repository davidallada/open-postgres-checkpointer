---
type: decision
title: A delete does not insert the head row it locks
description: "adelete_thread misses our first put to a thread with no opc_thread_head row. Do not fix it by inserting the row in DELETE_LOCK_SQL: that deadlocks and needs INSERT. Fix PUT_SQL."
tags: [lifecycle, concurrency, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-23T19:31:47Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-23T19:31:23Z, commit: 73900323968d}
  - {by: okf-wiki/unknown, at: 2026-12-23T19:31:47Z, commit: 73900323968d}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "DELETE_LOCK_SQL, PUT_SQL and the held and head CTEs of _ensure_head"}
  - {id: s2, resource: commit:81b2eac, title: "The insert, and the case it leaves open"}
  - {id: s4, resource: commit:60f2e1c, title: "Its revert, with the reasons"}
  - {id: s3, resource: "Probe on the code of b294600 with Postgres 16, 2026-12-23, kept out of the repository", title: "Both forms of DELETE_LOCK_SQL against the same races, a role without INSERT, and test_seed_heads.py"}
---

# A delete does not insert the head row it locks

## Decision

`DELETE_LOCK_SQL` stays a plain `SELECT ... FOR UPDATE`. It cannot lock a head row that is not there,
so `adelete_thread` does not wait for our first put to a thread only upstream has written[^s1]. That
put can survive the delete with values missing: 304 of 1,500 raced rounds[^s3]. This gap is accepted
until the put refuses it. Deleting the thread again removes what is left.

## Why

The obvious fix was built and reverted: `INSERT ... ON CONFLICT (thread_id) DO UPDATE` in
`DELETE_LOCK_SQL`, which waits for the put's uncommitted head row[^s2][^s4]. In the same race it still left
245 of 1,500 rounds with missing values[^s3]. The commit names the case it leaves open: a put that
starts while the delete runs is admitted once the delete commits[^s2].

## Rejected alternatives

Inserting the head row in the delete. The revert names these costs[^s4]; each was reproduced, with the
plain lock as the control[^s3]:

- It deadlocks with a subgraph put or an unfenced write that updates an existing row. Those lock that
  row first and the head row second. The plain lock already deadlocks this way when a head row
  exists; the insert adds it for threads without one.
- `adelete_thread` then needs INSERT on `opc_thread_head`. A cleanup role with SELECT, UPDATE and
  DELETE fails with `InsufficientPrivilege`.
- `aprune([a, b], strategy="delete")` that waits for a slow writer on `b` holds up a put to `a`,
  which then survives with empty values. With the plain lock that put commits and is deleted.
- A delete and a seed of the same thread wait for each other's uncommitted head row: the two
  uncommitted-transaction tests in `tests/integration/test_seed_heads.py` time out.

## Revisit when

`PUT_SQL` changes for another reason. Inferred: a full fix has to refuse the put there; a raced run
with no round left missing values would confirm it. That is a base path, so it needs the four-arm
benchmark.

See also [why the lock is a statement of its own](./sweep-delete-snapshot-orphans-writer-rows.md) and
[how a run that read a deleted thread is refused](./stale-run-admitted-after-thread-delete.md).

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `SELECT 1 FROM opc_thread_head WHERE thread_id = ANY (%(thread_ids)s)`
