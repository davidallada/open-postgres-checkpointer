---
type: convention
title: Key every lifecycle statement and in-memory map on (thread_id, checkpoint_ns)
description: Deletes, reclaims, base memories and result maps must key on (thread_id, checkpoint_ns[, checkpoint_id]); a checkpointer=True subgraph keeps one namespace per thread, so select its rows by lineage.
tags: [sql, lifecycle, namespaces, subgraphs, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:45Z, commit: db6537e999c3}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:16Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-07T17:08:07Z, commit: dcd79a0e56e3}
  - {by: okf-wiki/unknown, at: 2026-12-07T17:08:11Z, commit: dcd79a0e56e3}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: docs/architecture.md, title: "Write rule 5: bases keyed by thread, namespace, channel and version"}
  - {id: s2, resource: langgraph 1.2.24 langgraph/pregel/main.py, title: "_own_checkpoint_config, lines 869-884"}
  - {id: s3, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/22, title: PR 22 fork repro}
  - {id: s4, resource: commit:284e85d, title: "fix(ext): fork copies subgraph checkpoints from the forked lineage only"}
---

# Key every lifecycle statement and in-memory map on (thread_id, checkpoint_ns)

## Rule

Any statement that deletes or reclaims a run's or a namespace's rows must match it on both
`thread_id` and `checkpoint_ns`, or on `(checkpoint_ns, checkpoint_id)` against a kept set
(`RETAIN_DELETE_SQL`), never on `thread_id` alone. A whole-thread delete (`DELETE_THREADS_SQL`,
`SWEEP_DELETE_SQL`) takes every namespace by design and keys on `thread_id` alone. Any Python map built from multi-row results, and the
writer's memory of patch bases, must key on the full scope — `(thread_id, checkpoint_ns,
checkpoint_id)` for rows, plus channel and version for bases — never a bare id or version[^s1].
A `checkpointer=True` subgraph's rows are selected per checkpoint by lineage, through
`metadata.parents['']`, never by whole namespace[^s2].
Lifecycle tests must assert that every surviving checkpoint in every namespace still reads back.

## Why

If a run-deletion statement's cleanup ranges over `thread_id` while its protection set is keyed per
namespace, a namespace holding no checkpoint of the deleted runs is in range of the delete but
contributes nothing to the protection set, so its stored values are swept while its checkpoints
survive — permanently unreadable. A per-task subgraph namespace (`child:<task_id>`) is minted per
invoke, so deleting one run of a three-run thread breaks the other two. A subgraph compiled with
`checkpointer=True` is different: it keeps one namespace for the whole thread, with task ids
stripped[^s2], so a namespace is not one run's scope.

`checkpoint_id` is deliberately not globally unique — `copy_thread` preserves ids across threads — so
`alist` keying its maps by bare id can hand one thread's payload to another's checkpoint. Similarly,
two threads whose version strings coincide would decode one thread's patch against the other's base
if the base cache did not key on `(thread_id, checkpoint_ns, channel, version)`[^s1].

Forking shows the failure. Selecting whole namespaces in the fork copied 12 of 12 `child`
checkpoints when forking at turn 2 of 4, 6 of them from after the fork point, so the forked
subgraph's latest state held turn-3 messages[^s3]. Commit 284e85d selects `(checkpoint_ns,
checkpoint_id)` pairs whose `metadata.parents['']` is in the copied root lineage[^s4].

## Example

`delete_for_runs`, `prune`, the patch base cache and `FORK_THREAD_SQL` are the places this applies first.

## Verify

- `docs/architecture.md` :: `Bases are keyed by thread, namespace, channel and version.`
- `src/open_postgres_checkpointer/ext/_sql.py` :: `FORK_THREAD_SQL`
