---
type: gotcha
title: A run that read a deleted thread can still write to it
description: A run that read a deleted thread, or a first run with no token, can still write into it. Keep the parent checks (_ADMITS, copy_thread's recount) or the delete is undone.
tags: [lifecycle, concurrency, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-23T21:17:26Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-23T19:15:48Z, commit: 600679e023c8}
  - {by: okf-wiki/unknown, at: 2026-12-23T19:31:23Z, commit: 73900323968d}
  - {by: okf-wiki/unknown, at: 2026-12-23T21:16:55Z, commit: 8fb58fdc3ba4}
  - {by: okf-wiki/unknown, at: 2026-12-23T21:17:15Z, commit: 8fb58fdc3ba4}
  - {by: okf-wiki/unknown, at: 2026-12-23T21:17:26Z, commit: 8fb58fdc3ba4}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "PUT_SQL fence: token arms, parent_exists, created ON CONFLICT DO UPDATE WHERE"}
  - {id: s2, resource: src/open_postgres_checkpointer/_sql.py, title: COPY_TARGET_ROWS_SQL recount in copy_thread's transaction}
  - {id: s3, resource: src/open_postgres_checkpointer/aio.py, title: acopy_thread raises ValueError when the target's row count differs from the copied count}
  - {id: s4, resource: docs/architecture.md, title: "section 7 (lifecycle, a put committing during a delete) and section 8 (fence and expiry)"}
  - {id: s5, resource: docs/adr/0047-fence-aput-writes.md, title: Only the 4-element token of aget_tuple fences aput_writes; alist keeps the 3-element one}
  - {id: s6, resource: "Probe on langgraph 1.2.25 and Postgres 16, 2026-12-23, not committed", title: "Rows left by a refused run of a three-node graph, by durability"}
  - {id: s7, resource: tests/integration/test_sweep.py, title: "test_a_first_run_swept_under_is_refused_or_keeps_its_state; fails on main 3671346, passes on this branch (observed)"}
  - {id: s8, resource: tests/integration/test_fence.py, title: test_checkpoints_copied_newest_first_need_no_parent}
  - {id: s9, resource: docs/adr/0074-fence-by-what-the-run-saw.md, title: "ADR-0074: a first run's tokenless root put, and a restored thread's head id"}
  - {id: s10, resource: src/open_postgres_checkpointer/aio.py, title: "aput's unfenced parameter: no token, and no parent or only versions in new_versions"}
  - {id: s11, resource: docs/adr/0076-deleting-the-newest-run-moves-the-fence.md, title: "ADR-0076: RETAIN_HEAD_SQL, and what it does not cover"}
---

# A run that read a deleted thread can still write to it

## Symptom

A run that read a thread before `adelete_thread` (or `adelete_for_runs`) still gets its next put
admitted, and the thread reappears with that run's checkpoints[^s1]. Upstream's `adelete_thread`
removes only checkpoints, blobs and writes, so the head row survives with its old generation[^s4].

## What fails

A head row cannot tell a live thread from one deleted under a run. A run's read token is the head
generation it saw, or 0 when there was no row. A surviving row whose generation still matches the
token admits a forward or from-the-read put, and a generation-0 token admits a `created` insert[^s1].

A thread's first run has no token, because `aget_tuple` returned None. Before ADR-0074 its puts were
admitted after a sweep or delete and stored a checkpoint naming values the delete had removed.
Observed: `test_a_first_run_swept_under_is_refused_or_keeps_its_state` fails on main 3671346 and
passes on this branch[^s7]. Comparing only the head id is not enough either: a thread deleted and
copied back has its old head id again, so a run that read it before the delete went on[^s9].

## What works

Every fenced put except a retry needs its parent checkpoint, so a deleted thread refuses it[^s1]. A
tokenless put is admitted unless it names versions not in its `new_versions` and its parent is gone
(`_ADMITS`)[^s10][^s9].
Refusing every tokenless put with no parent would break callers that copy newest first[^s8]. The
`created` insert re-checks its rule on the newest row under lock, and `copy_thread` recounts the
target's rows, raising `ValueError` if a put landed[^s1][^s2][^s3].

A refused run is not clean. From an `alist` config on a deleted thread, a three-node graph raised
`ThreadConflictError` and left 2 writes (`durability="sync"`), 7 (`"async"`) or none (`"exit"`)
under the deleted id[^s6]. That token fences puts, not writes[^s5].

## Why

Upstream's delete leaves the head row, so the fence needs the parent check. Without the re-check, an
insert that meets a row committed after the snapshot can overwrite it. Without the recount, a put
committed during a copy can have its head row overwritten.

A put under way during a delete still sees its parent, in its own snapshot. What stops it is the head
row: `adelete_thread` deletes it, and `adelete_for_runs` moves it when the newest root checkpoint
goes[^s11]. A thread without a head row has nothing to stop at, and
[the fix tried for a first put was rejected](./delete-lock-does-not-insert-head-row.md).

See also [the other way a run is treated as re-entry, by run_id](./repeated-run-id-is-reentry.md), and
[writes that land before or after put, which this fence must tolerate](./checkpoint-writes-race-put.md).

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `PUT_SQL`
- `src/open_postgres_checkpointer/_sql.py` :: `_ADMITS`
