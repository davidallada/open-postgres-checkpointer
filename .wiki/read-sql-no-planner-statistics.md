---
type: convention
title: Read SQL must not bet on planner statistics
description: "Writing or reviewing read SQL in _sql.py: keep LIMIT 1 or OFFSET 0 on primary-key probes; fresh and CI databases have no planner statistics, so a bare lateral is hash-joined into a scan."
tags: [sql, testing]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:45:16Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:02Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:16Z, commit: c10cfc9e06e1}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py}
  - {id: s2, resource: tests/integration/test_query_plans.py}
  - {id: s3, resource: docs/design/pg18-floor.md}
  - {id: s4, resource: docs/design/s6-thread-listing.md}
---

# Read SQL must not bet on planner statistics

## Rule

Every correlated lookup in the read statements (delta walk, select-by-keys, listing) is a
primary-key probe that ends in `LIMIT 1`, or `OFFSET 0` where several rows match. Do not
remove it because the planner estimates a small result. [^s1]

## Why

A fresh or CI database has no optimizer statistics, and a pre-18 `pg_upgrade` drops them
too. [^s3] Without the `LIMIT`, the planner flattens the lateral into a hash join and scans the
whole side table on every page. [^s1] [^s4] The cost then grows with the database, not the thread.

## Example

The patch lookup in `SELECT_BY_KEYS_SQL` and the blob lateral both carry `LIMIT 1`. The
plan test plants 5,000 foreign patch rows and asserts no `Seq Scan on opc_blob_patch` under
both `force_generic_plan` and `force_custom_plan`. [^s2] A small fixture would not catch
this: at about 100 rows the table fits one page and a scan is legitimate.

## Related

- [Namespace-less alist pages by primary-key probe](./alist-without-namespace-chunks-keys.md): a
  listing shape chosen for the same reason, since no index orders it, so pages avoid re-sorting.
- [A put's planning cost on a cold pool](./cold-pool-put-planning-cost.md): another case where plan
  choice, not execution, explains a timing.

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `without the LIMIT 1 the planner flattens the lateral`
- `tests/integration/test_query_plans.py` :: `Seq Scan on opc_blob_patch`
