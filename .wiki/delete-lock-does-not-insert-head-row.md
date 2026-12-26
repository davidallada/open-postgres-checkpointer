---
type: decision
title: A delete locks the root checkpoints, not an inserted head row
description: Puts and root writes of a run that read generation 0 lock their parent; adelete_thread locks root checkpoints, not an inserted head row, since inserting deadlocks and needs INSERT.
tags: [lifecycle, concurrency, data-loss]
triggers:
  paths: [src/open_postgres_checkpointer/_sql.py]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:12:51Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-24T17:16:58Z, commit: 291f86f0b3cf}
  - {by: okf-wiki/unknown, at: 2026-12-24T17:17:10Z, commit: 291f86f0b3cf}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:05:53Z, commit: 7f70dac94e4e}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:06:09Z, commit: 7f70dac94e4e}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:12:51Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "DELETE_ROOTS_SQL, GENERATION_0_PUT_SQL, DELETE_LOCK_SQL, PUT_SQL and the held and head CTEs of _ensure_head"}
  - {id: s2, resource: commit:81b2eac, title: "The insert, and the case it leaves open"}
  - {id: s3, resource: "Probe on the code of b294600 with Postgres 16, kept out of the repository", title: "Both forms of DELETE_LOCK_SQL against the same races, a role without INSERT, and test_seed_heads.py"}
  - {id: s4, resource: commit:60f2e1c, title: "Its revert, with the reasons"}
  - {id: s5, resource: commit:8b369d0, title: "Lock the parent by what the run read, in a statement of its own"}
  - {id: s6, resource: commit:cc78c9f, title: "The first version: lock the parent only when the put sees no head row"}
  - {id: s7, resource: tests/integration/test_sweep.py, title: test_our_first_put_is_refused_by_a_delete_that_missed_the_head_row_made_before_it}
  - {id: s8, resource: tests/integration/_lifecycle.py, title: "continuing_config: the read's configurable, token included, for every put of a run"}
  - {id: s9, resource: docs/adr/0078-first-put-and-delete-meet-at-the-parent.md, title: "ADR-0078: the fix, its tests and the open cases"}
  - {id: s11, resource: src/open_postgres_checkpointer/aio.py, title: put sends GENERATION_0_PUT_SQL when token_seq is 0; a tokenless put keeps PUT_SQL}
  - {id: s12, resource: "src/open_postgres_checkpointer/aio.py :: _locks_its_parent", title: "Root writes of a run that read generation 0 send GENERATION_0_UPSERT_WRITES_SQL or GENERATION_0_INSERT_WRITES_SQL, the same parent lock"}
  - {id: s13, resource: "Review reproductions at 8b369d0 (write without the lock) and of a version 1.5.2 run beside the new delete, kept out of the repository", title: Resumed-run write during a delete; mixed-version rolling deploy}
  - {id: s10, resource: "Race probes against adelete_thread and arewind_thread at cc78c9f, c23c44b and 8b369d0, kept out of the repository", title: "Random race of three puts, and rewind rounds with DeadlockDetected counts"}
---

# A delete locks the root checkpoints, not an inserted head row

## Decision

`adelete_thread` does not insert a head row to lock. A thread upstream created after `setup()` has none,
so the delete locks its root checkpoints first (`DELETE_ROOTS_SQL`). A put or root write from a run that
read generation 0 locks the head row if there is one, then its parent `FOR KEY SHARE`: `GENERATION_0_PUT_SQL`
for puts, `GENERATION_0_UPSERT_WRITES_SQL` or `GENERATION_0_INSERT_WRITES_SQL` for writes, root namespace
only (`_locks_its_parent`). Whichever comes second waits, then deletes or refuses the other[^s5][^s9][^s12].
`DELETE_LOCK_SQL` stays a plain `SELECT ... FOR UPDATE` on the head row.

## Why

A first version locked the parent only when the put saw no head row. A run's first `aput_writes`, a subgraph's
write or a seed can insert the row during the delete, so that left part of a thread[^s6][^s7]. Without the lock
on writes, a resumed run's first write made a head row at a new generation; a second run sent `PUT_SQL` and
left part of the thread. Both are refused now[^s13]. The first version also deadlocked with `arewind_thread`
(38 of 150 unpaused rounds, 0 of 150 at 8b369d0)[^s10].

LangGraph keeps the read's configurable, token included, for every put of a run, so a run that read
generation 0 sends the generation-0 statements for all its puts and root writes; a tokenless put keeps
`PUT_SQL`[^s8][^s11]. A random race of three puts left rows on 0 of 13,650 deleted threads at 8b369d0, and on
782 of 11,076 at c23c44b[^s10].

## Rejected alternatives

Inserting the head row in the delete, with `INSERT ... ON CONFLICT` in `DELETE_LOCK_SQL`, was built and
reverted[^s2][^s4]. Each cost was reproduced, with the plain lock as the control[^s3]:

- It deadlocks with a subgraph put or an unfenced write that updates an existing row, which lock that row first.
- `adelete_thread` then needs INSERT on `opc_thread_head`; a cleanup role with SELECT, UPDATE and DELETE
  fails with `InsufficientPrivilege`.
- `aprune([a, b], strategy="delete")` waiting on a slow writer of `b` holds up a put to `a`, which survives
  with empty values. The plain lock deletes it.
- A delete and a seed of the same thread wait for each other's uncommitted head row; the two
  uncommitted-transaction tests in `tests/integration/test_seed_heads.py` time out.

## Still open

A delete by a version of this saver from before the fix, or by upstream's `adelete_thread`, takes none of
these locks. A put or write by version 1.5.2 of this saver, sent beside the new delete, still leaves part of
a thread (reproduced in review[^s13]). A rolling deploy is therefore not covered in either direction.

Full design and open cases: [ADR-0078](../docs/adr/0078-first-put-and-delete-meet-at-the-parent.md).

See also [why the lock is a statement of its own](./sweep-delete-snapshot-orphans-writer-rows.md) and
[how a run that read a deleted thread is refused](./stale-run-admitted-after-thread-delete.md).

## Verify

- `src/open_postgres_checkpointer/aio.py` :: `def _locks_its_parent`
- `src/open_postgres_checkpointer/_sql.py` :: `GENERATION_0_UPSERT_WRITES_SQL`
- `src/open_postgres_checkpointer/_sql.py` :: `GENERATION_0_PUT_SQL`
- `src/open_postgres_checkpointer/_sql.py` :: `DELETE_ROOTS_SQL`
