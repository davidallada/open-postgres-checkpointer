---
type: gotcha
title: setup() retries about 120 s on a half-migrated database, then raises MigrationError
description: setup() loops 120 s then raises MigrationError on DuplicateTable when a kill left a migration without its ledger row; make every opc_* migration idempotent.
tags: [sql, concurrency, lifecycle]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:45:17Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:04Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:17Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:10Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_migrations.py, title: "migrate(), _RACE_ERRORS, _drop_if_invalid and the opc_* migration comments"}
---

# setup() retries about 120 s on a half-migrated database, then raises MigrationError

## Symptom

`setup()` on a database where a statement ran but its ledger row did not spins for the whole
120 s lock-and-retry deadline, then raises `MigrationError` saying setup() was still colliding
with another process, and that calling setup() again completes it once that process finishes[^s1].
No other process is involved.

## What fails

Each migration statement autocommits on its own, and its ledger row is inserted after it in a
separate statement[^s1]. A kill between the two leaves the object without its row. The next pass
re-runs that statement, gets `DuplicateTable`, which is in the retried race set, and so retries
until the deadline[^s1].

## What works

Every `opc_*` migration must be idempotent (`IF NOT EXISTS`, `ON CONFLICT DO NOTHING`), as the
comment on `OPC_MIGRATIONS` requires[^s1]. A re-run then passes, and the ledger row is written.

## Why

`migrate()` runs only versions past the recorded head[^s1], so editing an applied migration never
repairs a database that is already half-migrated. Wrapping each version in a transaction would not
repair existing databases either. The invalid-index repair (`_drop_if_invalid`, versions 6-8 of
upstream and version 8 of ours) runs inside the retry loop and re-reads the heads on each pass[^s1].
It must stay there: an index is also `indisvalid = false` while a concurrent build is running, so
the drop can hit upstream's build. That raises "tuple concurrently updated", which is also a retried
error[^s1]. A bare drop outside the loop would fail on that race.

Neighbours: [session advisory lock leaks](./session-advisory-lock-leaks-behind-transaction-pooler.md),
[blocking advisory lock deadlocks](./blocking-advisory-lock-deadlocks-with-concurrent-index-build.md).
Related: on a `dict_row` pool the same invalid-index repair compared its row positionally and
silently never ran, see [dict_row pools break positional reads](./dict-row-pool-breaks-positional-reads.md).

## Verify

- `src/open_postgres_checkpointer/_migrations.py` :: `_drop_if_invalid`
