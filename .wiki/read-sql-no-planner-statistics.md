---
type: convention
title: Read SQL must not bet on planner statistics
description: "Read SQL in _sql.py: keep LIMIT 1 or OFFSET 0 on primary-key probes; without planner statistics, LIMIT 1 alone can still make opc_blob_patch's probe read a whole channel."
tags: [sql, testing]
generated: {by: okf-wiki/unknown, at: 2026-12-22T01:31:08Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:02Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:16Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-22T01:30:58Z, commit: f2b271d4d0bc}
  - {by: okf-wiki/unknown, at: 2026-12-22T01:31:08Z, commit: f2b271d4d0bc}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py}
  - {id: s2, resource: tests/integration/test_query_plans.py}
  - {id: s3, resource: docs/design/pg18-floor.md}
  - {id: s4, resource: docs/design/s6-thread-listing.md}
  - {id: s5, resource: src/open_postgres_checkpointer/_migrations.py}
---

# Read SQL must not bet on planner statistics

## Rule

Every correlated lookup in the read statements (delta walk, select-by-keys, listing) is a
primary-key probe that ends in `LIMIT 1`, or `OFFSET 0` where several rows match. Keep it:
do not remove it because the planner estimates a small result. [^s1]

On `opc_blob_patch`, `LIMIT 1` is necessary but not enough when the table has no statistics
(see Limit). Check any new read on that table unanalysed.

## Why

A fresh or CI database has no optimizer statistics, and a pre-18 `pg_upgrade` drops them
too. [^s3] Without the `LIMIT`, the planner flattens the lateral into a hash join and scans
the whole side table on every page. [^s1] [^s4]

## Limit: the patch probe can read a whole channel

observed: on PostgreSQL 16 (`postgres:16-alpine`), autovacuum disabled, a thread of 600
checkpoints written by the saver (596 patch rows on one channel, 4 bases): one `aget_tuple`
read 596 rows through `opc_blob_patch_base` (`pg_stat_user_indexes.idx_tup_read`) and 0
through `opc_blob_patch_pkey`; `alist(limit=50)` read 28,575 rows. After `VACUUM ANALYZE`
the same calls read 1 and 50 rows, all through `opc_blob_patch_pkey`. [^s5]

observed: the probe is the `s` lateral in `_with_bases`, keyed on `thread_id, checkpoint_ns,
channel, version` with `LIMIT 1`. `opc_blob_patch_base` is on `(thread_id, checkpoint_ns,
channel, base_version)`, so its first three columns match the probe. [^s1] [^s5]

observed: `test_query_plans.py` runs `VACUUM ANALYZE` before checking the core read's plans on
`opc_blob_patch`; its unanalysed test disables autovacuum only on `checkpoints`,
`checkpoint_blobs` and `checkpoint_writes`. No test there covers this case. [^s2]

Inferred: without statistics the planner prices both indexes alike. Confirm by running
`EXPLAIN` on the probe against an unanalysed table and comparing each index path's cost.

How to apply: to check a new read on `opc_blob_patch`, disable autovacuum on the table, do
not `ANALYZE`, and compare `idx_tup_read` per index. Asserting "no Seq Scan" does not catch this.

## Example

The patch lookup in `_with_bases` (the `vals` CTE) and the blob lateral both carry `LIMIT 1`.
The plan test plants 5,000 foreign patch rows and asserts no `Seq Scan on opc_blob_patch`
under both `force_generic_plan` and `force_custom_plan`. [^s2] A small fixture would not catch
this: at about 100 rows the table fits one page and a scan is legitimate.

## Related

- [Namespace-less alist pages by primary-key probe](./alist-without-namespace-chunks-keys.md): a
  listing shape chosen for the same reason, since no index orders it, so pages avoid re-sorting.
- [A put's planning cost on a cold pool](./cold-pool-put-planning-cost.md): another case where plan
  choice, not execution, explains a timing.

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `without the LIMIT 1 the planner flattens the lateral`
- `tests/integration/test_query_plans.py` :: `Seq Scan on opc_blob_patch`
- `src/open_postgres_checkpointer/_migrations.py` :: `CREATE INDEX IF NOT EXISTS opc_blob_patch_base`
