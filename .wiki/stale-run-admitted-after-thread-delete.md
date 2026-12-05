---
type: gotcha
title: A run that read a deleted thread can still write to it
description: "A run that read a thread before adelete_thread still writes into it: its surviving head row matches the token. Keep PUT_SQL's parent check and copy_thread's row recount, or the delete is undone."
tags: [lifecycle, concurrency, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:45:20Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:04Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:20Z, commit: c10cfc9e06e1}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "PUT_SQL fence: token arms, parent_exists, created ON CONFLICT DO UPDATE WHERE"}
  - {id: s2, resource: src/open_postgres_checkpointer/_sql.py, title: COPY_TARGET_ROWS_SQL recount in copy_thread's transaction}
  - {id: s3, resource: src/open_postgres_checkpointer/aio.py, title: acopy_thread raises ValueError when the target's row count differs from the copied count}
  - {id: s4, resource: docs/architecture.md, title: "section 7 (lifecycle, a put committing during a delete) and section 8 (fence and expiry)"}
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

## What works

The put fence also requires the put's parent checkpoint to exist. A deleted thread has no parent,
so the put is refused[^s1]. The `created` head insert uses `ON CONFLICT ... DO UPDATE WHERE`, so
its admission rule is re-checked on the newest row under lock[^s1]. `copy_thread` recounts the
target's rows in a newer snapshot and raises `ValueError` if a put landed while it ran[^s2][^s3].

## Why

Upstream's delete leaves the head row, so the fence needs the parent check. Without the re-check, an
insert that meets a row committed after the snapshot can overwrite it. Without the recount, a put
committed during a copy can have its head row overwritten. A put that commits while a delete runs
is still admitted[^s4].

See also [the other way a run is treated as re-entry, by run_id](./repeated-run-id-is-reentry.md), and
[writes that land before or after put, which this fence must tolerate](./checkpoint-writes-race-put.md).

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `PUT_SQL`
