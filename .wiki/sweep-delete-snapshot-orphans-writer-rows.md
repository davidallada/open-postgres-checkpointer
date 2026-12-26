---
type: gotcha
title: Sweep and delete_thread decided from one snapshot orphan a concurrent writer's rows
description: "Sweep or delete_thread leaves a concurrent put's rows with no head row: lock head rows first (SWEEP_LOCK_SQL), delete in a later statement, because one snapshot misses them."
tags: [lifecycle, concurrency, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:13Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:18Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "SWEEP_LOCK_SQL, then SWEEP_DELETE_SQL, whose snapshot is taken after the lock"}
  - {id: s2, resource: src/open_postgres_checkpointer/_sql.py, title: DELETE_LOCK_SQL locks head rows FOR UPDATE before DELETE_THREADS_SQL}
  - {id: s3, resource: src/open_postgres_checkpointer/_sql.py, title: "DELETE_ROOTS_SQL, then DELETE_LOCK_SQL, then DELETE_THREADS_SQL in one transaction"}
  - {id: s4, resource: src/open_postgres_checkpointer/_sql.py, title: "_ensure_head: put_writes and subgraph put take FOR KEY SHARE on the head row"}
  - {id: s5, resource: tests/integration/test_sweep.py, title: _sweeper_held_before_its_lock shadows now() on the sweeper search_path}
  - {id: s6, resource: src/open_postgres_checkpointer/aio.py, title: sweep runs SWEEP_LOCK_SQL and SWEEP_DELETE_SQL as separate statements}
  - {id: s7, resource: src/open_postgres_checkpointer/_sql.py, title: "DELETE_LOCK_SQL: head rows locked FOR UPDATE in thread_id order"}
---

# Sweep and delete_thread decided from one snapshot orphan a concurrent writer's rows

## Symptom

A sweep or `delete_thread` deletes a thread's head row while a concurrent put's checkpoint, blob
or write rows survive it. Nothing points at those rows, so no later sweep finds them[^s1][^s6].

## What fails

A one-statement delete decides from its snapshot. A writer that commits after that snapshot but
before the row lock leaves nothing for `FOR UPDATE SKIP LOCKED` to skip and no row version to
re-check, so the delete misses its rows[^s1]. `ON CONFLICT DO NOTHING` takes no lock, so an insert
of the head row does not protect the thread either.

## What works

Lock first, then delete in a later READ COMMITTED statement. The sweep runs `SWEEP_LOCK_SQL`
(under the generation and idle filters), then `SWEEP_DELETE_SQL`, whose snapshot is taken after the
lock, and it re-checks for a newer root checkpoint[^s1]. `delete_thread` and `prune("delete")` lock
head rows `FOR UPDATE` in `thread_id` order, then run `DELETE_THREADS_SQL`[^s2][^s3][^s7]. The
`put_writes` and subgraph `put` head-row inserts take `FOR KEY SHARE` through `_ensure_head`; an
edit to `_PUT_WRITES_SQL` must keep that lock[^s4].

## Why

Every writer holds its head row `FOR KEY SHARE` or moves it, so a `FOR UPDATE` on that row waits
out writers in flight. A snapshot taken after the lock sees what they committed.

## Regression test

`_sweeper_held_before_its_lock` in `test_sweep.py` shadows `now()` on the sweeper's
`search_path` and blocks at the lock statement, holding the gap open. If that statement stops
calling `now()` there, the barrier never trips and the test times out[^s5].

See also [prune-race-raises-foreign-key-violation](./prune-race-raises-foreign-key-violation.md), a
sibling race on the same lifecycle paths. [The sweep-side bug on the same head row: refresh must move
head_id](./sweep-refresh-must-move-head-id.md) is the same head-row race seen from the sweep's side,
and [the fence side of these head-row races, where a run is admitted after its thread was
deleted](./stale-run-admitted-after-thread-delete.md) is the complementary half.

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `SWEEP_LOCK_SQL`
