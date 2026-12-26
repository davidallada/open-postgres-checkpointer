---
type: gotcha
title: Patch-to-base foreign key on opc_blob_patch must stay DEFERRABLE INITIALLY DEFERRED
description: "ForeignKeyViolation from adelete_thread or aprune(delete) on opc_blob_patch: the base key must stay DEFERRABLE INITIALLY DEFERRED, since an immediate key checks before the cascade."
tags: [lifecycle, sql, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:45:21Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:05Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:21Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:10Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: docs/adr/0008-patch-placement.md, title: "ADR-0008: the base foreign key is DEFERRABLE INITIALLY DEFERRED; an immediate key rejected"}
  - {id: s2, resource: docs/design/s3-placement.md, title: "Stage 3 placement spike: Claims 2 and 4, scratch-run results"}
  - {id: s3, resource: src/open_postgres_checkpointer/_migrations.py, title: opc_blob_patch DDL with the deferred base key}
---

# Patch-to-base foreign key on opc_blob_patch must stay DEFERRABLE INITIALLY DEFERRED

## Symptom

With the base key made immediate, upstream's `adelete_thread` and `aprune(strategy="delete")`
raise `ForeignKeyViolation` on any thread that holds a patch, and delete nothing[^s2].

## What fails

Within one `DELETE` that removes a base and its patches, an immediate key checks the base row
before the cascade has removed the patch's side row. The scratch run in the spike recorded this
failure[^s2]. ADR-0008 rejects the immediate key for the same reason[^s1].

## What works

`DEFERRABLE INITIALLY DEFERRED` on the key `(thread_id, checkpoint_ns, channel, base_version)`.
The check runs at commit, after the cascade, and still refuses a base that a patch needs[^s2][^s3].
The related prune race is in [prune-race-raises-foreign-key-violation](./prune-race-raises-foreign-key-violation.md).

## Why

The side row is keyed with `thread_id`, so deleting a thread's blobs also removes every side row
that references them[^s2]. Side rows and bases are scoped by thread and namespace, as
[scope-by-thread-and-namespace](./scope-by-thread-and-namespace.md) explains, which is why the
cascade runs first. A rejected design, with patch bytes in its own table under a deferred
key, was seen to hang upstream's pipelined `adelete_thread` past a 15 s timeout. That hang is
**inferred** from one scratch run and was not reproduced in the test suite[^s2].

## Verify

- `src/open_postgres_checkpointer/_migrations.py` :: `DEFERRABLE INITIALLY DEFERRED`
