---
type: gotcha
title: Deleted and recreated thread with coinciding versions reads back as PatchError without cache drop
description: A warm saver reads a deleted and recreated thread as PatchError 'Restored data doesn't match checksum' when versions coincide; every delete path must drop the thread from BaseCache.
tags: [lifecycle, data-loss, testing]
generated: {by: okf-wiki/unknown, at: 2026-12-07T22:32:12Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-07T22:32:12Z, commit: dc6f4d410cc0}
sources:
  - {id: s1, resource: tests/integration/test_patch_failures.py, title: test_a_warm_saver_reads_back_a_deleted_and_recreated_thread_with_coinciding_versions}
  - {id: s2, resource: src/open_postgres_checkpointer/aio.py, title: "delete, delete_for_runs and sweep each call self._base_cache.drop_threads"}
  - {id: s3, resource: src/open_postgres_checkpointer/_patch.py, title: BaseCache.drop_threads}
---

# Deleted and recreated thread with coinciding versions reads back as PatchError without cache drop

## Symptom

A saver that read a thread, then deletes it, and whose thread is recreated with coinciding versions
by another saver, fails its next read: `PatchError ... version='05': Restored data doesn't match
checksum`[^s1] (seen 2026-12-07).

## What fails

With the `drop_threads` call removed from the delete path, the test above fails with that error[^s1].
The stale base cached for the thread is what the read restores from.

## What works

Every delete path drops the thread from the base cache before its rows go: prune and delete
(`aio.py:1049`), `delete_for_runs` (`aio.py:1133`) and sweep (`aio.py:1401`)[^s2][^s3].

The deleting saver's own rewrite does not reproduce the failure: the first put of `aput` replaces
the cached base. The stale base survives only when another saver recreates checkpoint 1 while the
deleting saver keeps going[^s1].

## Why

Dropping the thread from `BaseCache` is what the delete paths do[^s3]. Why the stale base still
matches the recreated thread is unconfirmed. Whether the deferred foreign key on `opc_blob_patch`
should catch this is also unconfirmed; the recreated base row has the same key.

## Verify

- `src/open_postgres_checkpointer/_patch.py` :: `drop_threads`
