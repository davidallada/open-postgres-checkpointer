---
type: gotcha
title: Prune racing a patching writer raises ForeignKeyViolation, not SerializationFailure
description: "ForeignKeyViolation from aprune or adelete_for_runs when a concurrent writer patches the base being deleted: neither retries it, so callers must retry it like SerializationFailure. Retry is safe."
tags: [lifecycle, concurrency, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:11:30Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-13T01:39:36Z, commit: f5a147fcaf2e}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:28Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:33Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:05:53Z, commit: 7f70dac94e4e}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:11:30Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: tests/integration/test_prune.py, title: "test_a_fork_patching_inside_a_prunes_snapshot_on_a_base_it_drops_fails_the_prune: expects SerializationFailure, got ForeignKeyViolation"}
  - {id: s2, resource: src/open_postgres_checkpointer/aio.py, title: aprune docstring names both errors; aput retries ForeignKeyViolation with a full copy}
---

# Prune racing a patching writer raises ForeignKeyViolation, not SerializationFailure

## Symptom

A prune that deletes a full-copy base while another writer commits a patch on that base fails with
`psycopg.errors.ForeignKeyViolation` on `opc_blob_patch`, not `SerializationFailure`[^s1].

## What fails

`aprune`'s docstring names this case as `ForeignKeyViolation`; `SerializationFailure` is for a
second prune of the same rows[^s2]. A test that expects only `SerializationFailure` therefore fails,
and a caller that retries only on that error lets this one escape.

## What works

Neither `aprune` nor `adelete_for_runs` retries internally; both raise to the caller, and the
sweep counts such a thread as failed, and its next call tries it again[^s2]. A caller retries the whole call:
the transaction rolls back as a unit, and the retry sees the new patch and keeps the base[^s2]. In the reverse order (base deleted first, prune uncommitted), the writer's
commit-time key check waits on the row lock and then fails with the same error; `aput` already
retries that case with a full copy[^s2].

## Why

Inferred, not measured: the foreign-key check for the deferred NO ACTION key reads the latest
snapshot rather than the transaction's, so it sees the patch row committed after the prune's snapshot.
Confirm by catching the error in a two-session repro.

## Verify

- `src/open_postgres_checkpointer/aio.py` :: `aprune`
