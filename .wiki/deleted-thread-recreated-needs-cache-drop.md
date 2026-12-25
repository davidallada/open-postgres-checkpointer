---
type: gotcha
title: Deleted and recreated thread with coinciding versions reads back as PatchError without cache drop
description: PatchError 'Restored data doesn't match checksum' on a deleted and recreated thread was a stale cached base; bases are now matched by row xmin (ADR-0080), and deletes still drop them from BaseCache.
tags: [lifecycle, data-loss, testing]
generated: {by: okf-wiki/opus, at: 2026-12-24T20:22:44Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-07T22:32:12Z, commit: dc6f4d410cc0}
  - {by: okf-wiki/opus, at: 2026-12-24T20:22:44Z, commit: 43fb0504a48e}
sources:
  - {id: s1, resource: tests/integration/test_patch_failures.py, title: test_a_warm_saver_reads_back_a_deleted_and_recreated_thread_with_coinciding_versions}
  - {id: s2, resource: src/open_postgres_checkpointer/aio.py, title: "delete, delete_for_runs and sweep each call self._base_cache.drop_threads"}
  - {id: s3, resource: src/open_postgres_checkpointer/_patch.py, title: BaseCache.drop_threads}
  - {id: s4, resource: docs/adr/0080-a-patch-names-the-row-it-was-made-against.md, title: why the key is not enough and what is compared instead}
---

# Deleted and recreated thread with coinciding versions reads back as PatchError without cache drop

## Symptom

A saver that read a thread, then deletes it, and whose thread is recreated with coinciding versions
by another saver, fails its next read: `PatchError ... version='05': Restored data doesn't match
checksum`[^s1] (seen 2026-12-07).

## What fails

Before [ADR-0080](../docs/adr/0080-a-patch-names-the-row-it-was-made-against.md), the test above failed
with that error when `drop_threads` did nothing[^s1]: the stale base cached for the thread is what the
read restored from. Any other warm saver was not covered. It went on from its old base, and its put
stored a patch nobody could read.

## What works

Since ADR-0080 a held base carries its row's `xmin`, and a read or a put that finds another row there
drops the base[^s4]. Every value stays readable without the drop on delete.

Every delete path still drops the thread from the base cache before its rows go (prune and delete,
`delete_for_runs`, sweep)[^s2][^s3]. Without that, the next put is refused once and stored whole
instead of as a patch, and the test above fails on the stored rows[^s1].

The deleting saver's own rewrite does not reproduce the failure: the first put of `aput` replaces
the cached base. The stale base survives only when another saver recreates checkpoint 1 while the
deleting saver keeps going[^s1].

## Why

The cache is keyed by thread, namespace and channel, and its base was matched by version alone, which
the recreated thread can repeat. The deferred foreign key on `opc_blob_patch` cannot catch it: the
recreated base row has the same key[^s4].

## Verify

- `src/open_postgres_checkpointer/_patch.py` :: `drop_threads`
