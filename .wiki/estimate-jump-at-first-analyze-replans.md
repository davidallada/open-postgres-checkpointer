---
type: gotcha
title: Prepared statement re-plans at every read after the first ANALYZE raises its estimate
description: "Read SQL in _sql.py: a prepared statement whose cost estimate jumps at first ANALYZE is planned anew per read on new databases; psql hides it, so time new read SQL through the saver."
tags: [sql, testing]
triggers:
  paths: [src/open_postgres_checkpointer/_sql.py]
generated: {by: okf-wiki/unknown, at: 2026-12-25T19:05:56Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-25T19:05:56Z, commit: e8b270f019a4}
sources:
  - {id: s1, resource: docs/design/delta-history-turn-profile.md, title: "A stretch at a time, Planning (observed on PostgreSQL 16.x)"}
  - {id: s2, resource: docs/adr/0089-delta-history-reads-stretches.md, title: "ADR-0089, delta history reads stretches"}
  - {id: s3, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/237, title: "PR 237, perf: read a delta channel's history a stretch of checkpoints at a time"}
  - {id: s4, resource: src/open_postgres_checkpointer/_sql.py}
  - {id: s5, resource: tests/integration/test_query_plans.py}
---

# Prepared statement re-plans at every read after the first ANALYZE raises its estimate

## Symptom

observed: on PostgreSQL 16, the first version of the stretch walk was estimated at about 5,900
before the first `ANALYZE` and 10,000 after it. One pool connection planned 83 of 84 history reads
anew, and the statement was 0.6 to 1.2 ms slower per read than the old walk as the client saw it,
although `psql` with one long-lived plan showed it faster. [^s1] [^s3]

## What fails

observed: Postgres plans a prepared statement anew at each execution while the generic plan's
estimated cost is above the average cost of the custom plans so far. A connection takes that average
from its first reads, which on a new database run against small, never-analysed tables. [^s1]

observed (`EXPLAIN` over `generate_series(1, 1000)`, not committed): the planner expects 500 rows from
`WHERE EXISTS (... OFFSET 0)` and 1000 from `CROSS JOIN LATERAL (SELECT 1 ... LIMIT 1)`; 995 from
`arr <> '{}'` and 333 from `cardinality(arr) > 0`. The shipped statement uses the second form of each. [^s4]

## What works

observed: the shipped statement's estimate moves by about 4% across the first `ANALYZE`; a test counts
the plans. [^s1] [^s3] [^s4] Compare the generic plan's cost before and after `ANALYZE`, and read
`generic_plans, custom_plans` in `pg_prepared_statements` on a connection that made its first reads
before it. Compare two statements through the saver on the connections the graph used, not in psql
alone. [^s1]

## Why

observed: the plan tests' small uniform rows did not reproduce it; every version cached its plan
after five custom plans. The regression test needs stored versions in `checkpoint_blobs` and a
version per checkpoint. [^s5]

The measurements and the rejected alternatives are in the design doc and the ADR; this page keeps
only the rule. [^s1] [^s2]

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `cardinality(w.remaining) > 0 AND r.ids IS NOT NULL`
- `tests/integration/test_query_plans.py` :: `test_a_delta_history_keeps_its_cached_plan_after_the_first_statistics`

## Related

- [Read SQL must not bet on planner statistics](./read-sql-no-planner-statistics.md): the same
  planner-estimate trap, for `LIMIT 1` and `OFFSET 0` on primary-key probes.
- [Coder A/B runs can be contended](./coder-ab-runs-can-be-contended.md): timing a statement on a
  shared host needs the same care as timing it on a cold pool.
