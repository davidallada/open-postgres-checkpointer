---
type: convention
title: Read SQL must not bet on planner statistics
description: "Read SQL in _sql.py must keep LIMIT 1 or OFFSET 0 on each key probe: without statistics the planner scans the table instead of probing it."
tags: [sql, testing]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:10:22Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:16Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-22T01:30:58Z, commit: f2b271d4d0bc}
  - {by: okf-wiki/unknown, at: 2026-12-22T01:31:08Z, commit: f2b271d4d0bc}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z, commit: 7f70dac94e4e}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:10:22Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py}
  - {id: s2, resource: tests/integration/test_query_plans.py}
  - {id: s3, resource: docs/design/pg18-floor.md, title: missing at 7f70dac; the pg_upgrade statistics claim is unconfirmed here}
  - {id: s4, resource: docs/design/thread-listing.md, title: "Thread listing design note: the NOT EXISTS and lateral plans"}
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

## `NOT EXISTS` over the same table is a trap too

observed: on PostgreSQL 15, 16 and 18, with `checkpoints` never analysed, the planner expected a
few dozen root checkpoints whatever their number. It turned thread listing's `NOT EXISTS (a newer
root checkpoint)` into a join and compared every row with every other: a page of 20 threads over
40,000 root checkpoints made about 8.8 million row reads and comparisons. [^s1] [^s2]

observed: `OFFSET 0` inside the `NOT EXISTS` stops the join but halves the expected rows, so some
pages change from an index walk to reading and sorting every row (1,962 rows became 99,960).
Putting the whole check in `CROSS JOIN LATERAL (SELECT WHERE NOT EXISTS (...) OFFSET 0)` stops the
join and keeps the estimate; it read no more than the plain form in any case measured. [^s1]

How to apply: count rows read plus `Rows Removed by Join Filter`. A materialized scan is read once
and compared many times, so rows read alone hide the problem.

## Limit: four equalities do not pick `opc_blob_patch`'s primary key

observed: `opc_blob_patch_base` shares the primary key's first three columns and is smaller, so four
equalities price the same or lower through it, and each lookup reads the channel's every patch row.
PostgreSQL 16, never analysed, 596 patch rows: `aget_tuple` read 596 rows, `alist(limit=50)` 28,575;
analysed, 1 and 50. [^s2] [^s5]

observed: `_with_bases` (and `ext.aget_channel_history`) gives `version` as a range of one value and
joins the two-row constant list `twice`, so the planner expects two rows and the presorted primary
key wins. On PostgreSQL 15 to 18 with hundreds of patch rows or more it used the primary key every
time. On a one-page analysed table the form adds a sort of at most two rows: 0.1 to 0.5 ms a
statement. [^s1] [^s2]

observed: three simpler forms failed: a row comparison reads past its upper bound before PostgreSQL
18; a range without `twice`, with `LIMIT 1` or `LIMIT (SELECT 1)`, still used `opc_blob_patch_base`
on short threads. `BASES_SQL` and `DELTA_HISTORY_LATEST_SQL` still use four equalities and read the
whole channel without statistics. [^s1] [^s2]

How to apply: test a new read on `opc_blob_patch` with autovacuum off and no `ANALYZE`, on a short
and a long thread, with a channel that has no patch rows. Bound blocks (`EXPLAIN (ANALYZE, BUFFERS)`)
as well as rows: entries dropped inside the index are in no row count.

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
- `src/open_postgres_checkpointer/_sql.py` :: `That check is a lateral with OFFSET 0`
- `tests/integration/test_query_plans.py` :: `Seq Scan on opc_blob_patch`
- `src/open_postgres_checkpointer/_sql.py` :: `CROSS JOIN (VALUES (1), (1)) twice (n)`
- `tests/integration/test_query_plans.py` :: `test_a_patch_row_lookup_is_one_key_probe_with_or_without_a_row`
- `src/open_postgres_checkpointer/_migrations.py` :: `CREATE INDEX IF NOT EXISTS opc_blob_patch_base`
