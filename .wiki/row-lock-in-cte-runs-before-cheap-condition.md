---
type: gotcha
title: A WHERE-clause row lock can be taken before a cheap namespace check
description: "Subgraph write waits on a root checkpoint lock under a generic plan: a FOR KEY SHARE subquery in WHERE can run before the namespace check, so choose the lock statement in Python."
tags: [concurrency, sql, testing]
triggers:
  paths: [src/open_postgres_checkpointer/_sql.py]
generated: {by: okf-wiki/unknown, at: 2026-12-24T17:17:45Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-24T16:50:34Z, commit: 291f86f0b3cf}
  - {by: okf-wiki/unknown, at: 2026-12-24T17:17:45Z, commit: 291f86f0b3cf}
sources:
  - {id: s1, resource: "src/open_postgres_checkpointer/aio.py :: _locks_its_parent", title: Picks the locking statement by checkpoint_ns and generation in Python}
  - {id: s2, resource: "tests/integration/test_sweep.py :: test_a_subgraph_of_our_first_run_does_not_wait_for_the_root_checkpoint", title: Runs a subgraph write under plan_cache_mode=force_generic_plan}
  - {id: s3, resource: "Review probe of a subgraph write on PostgreSQL 16, 17 and 18 at dfc3707, kept out of the repository", title: Generic plan waits on a held root checkpoint; PostgreSQL 14 not affected}
  - {id: s4, resource: commit:291f86f, title: Keep a subgraph's writes off the root checkpoint's lock}
---

# A WHERE-clause row lock can be taken before a cheap namespace check

## Symptom

A subgraph write (`checkpoint_ns` `child:1`) that carries its run's token waits on the root checkpoint
row while another transaction holds it. Observed in review at dfc3707, on PostgreSQL 16, 17 and 18 with
default settings, after about 12 executions of the statement on one connection under a generic plan[^s3].
Not seen on PostgreSQL 14[^s3].

## What fails

The pending-writes statement's `created` CTE has `WHERE checkpoint_ns = '' AND ... AND (SELECT parent_exists
FROM parent)`, and `parent` takes `FOR KEY SHARE` on the root checkpoint. Observed: the non-root write took that
lock and waited, although `checkpoint_ns = ''` is false. The written order of the conditions did not protect it.

Inferred: the planner orders the conditions by estimated cost, so the written order gives no guarantee. Check:
`EXPLAIN (VERBOSE)` of that statement under `plan_cache_mode=force_generic_plan`, comparing where the lock node
sits against the `$1 = ''` filter.

## What works

Choose the statement in Python, not in SQL. `_locks_its_parent` returns true only for a root namespace with
generation 0, so only root puts and writes send the locking statement[^s1][^s4]. The guard is not in SQL, so
the planner cannot reorder it.

The review found that test_a_subgraph_of_our_first_run_does_not_wait_for_the_root_checkpoint runs the subgraph
write under `plan_cache_mode=force_generic_plan` and fails when `_locks_its_parent` ignores `checkpoint_ns`[^s2].
The review reports this result; it was not re-run for this note.

## Why

Cause unconfirmed. The inferred planner-order explanation above is the leading guess; the `EXPLAIN` check there
would confirm or refute it. The fix does not depend on that answer: the namespace test runs in Python.

## Verify

- `src/open_postgres_checkpointer/aio.py` :: `def _locks_its_parent`
- `tests/integration/test_sweep.py` :: `def test_a_subgraph_of_our_first_run_does_not_wait_for_the_root_checkpoint`
