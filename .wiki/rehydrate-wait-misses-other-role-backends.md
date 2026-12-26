---
type: gotcha
title: Rehydrate under a migration role skips the wait for app transactions
description: "rehydrate skips waiting for app transactions under a migration role: other roles' backend_type is NULL without pg_read_all_stats, so count NULL backend_type with a non-null usesysid as a client."
tags: [lifecycle, concurrency, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T00:00:00Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:59Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "OLDER_TRANSACTIONS_SQL: a NULL backend_type with a non-null usesysid counts as a client; comment says other roles see NULL backend_type"}
  - {id: s2, resource: commit:db3b548, title: "Initial public release: OLDER_TRANSACTIONS_SQL with the usesysid condition"}
  - {id: s3, resource: src/open_postgres_checkpointer/rehydrate.py, title: "_wait_for_older_transactions: no timeout; logs the holding pids and application_name every _WARN_EVERY_S"}
  - {id: s4, resource: src/open_postgres_checkpointer/rehydrate.py, title: "batch_bytes docstring: decoded bytes rewritten per batch, default 64 MiB"}
---

# Rehydrate under a migration role skips the wait for app transactions

## Symptom

A `rehydrate` run as a dedicated migration role returns at once, although the application still
has transactions open. The rollback then rewrites rows under live writers[^s2].

## What fails

Postgres shows another role's `pg_stat_activity.backend_type` as NULL to a reader without
`pg_read_all_stats`, so a naive `backend_type = 'client backend'` filter finds no application
session and the wait returns early[^s1][^s2].

## What works

The wait counts a row with a NULL `backend_type` and a non-null `usesysid` as a client. Autovacuum
and other unowned backends have no `usesysid`, so they stay excluded[^s1]. The wait has no timeout
by design, because waiting keeps the rollback safe; every 10 seconds it logs the blocking pids and
`application_name`[^s3].

## Why

The rollback must not rewrite rows that an open transaction still reads or writes. Missing the
application's transactions breaks that guarantee silently.

## Size

`--batch-bytes` bounds the decoded values of one batch, not the process. The process holds about
three times that while a batch is sent (inferred from the copies the code makes, not measured), so
size the flag at about a third of available memory[^s4].

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `backend_type`
