---
type: gotcha
title: An index found by name may belong to another table
description: to_regclass('name') or CREATE INDEX IF NOT EXISTS on PostgreSQL 16 can match another table's index; check pg_index.indrelid before calling an index built.
tags: [sql, namespaces, lifecycle]
generated: {by: okf-wiki/unknown, at: 2026-12-27T13:49:53Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-27T13:49:53Z, commit: 293a83339a6d}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_migrations.py, title: "_drop_if_invalid: index looked up by to_regclass, dropped by name"}
  - {id: s2, resource: PostgreSQL 16, title: to_regclass resolves through search_path; renaming a table keeps its index names (observed)}
  - {id: s3, resource: "pull request 266, tests/integration/test_setup_schemas.py and tests/integration/test_status.py", title: index-name tests on the draft setup() and the partitioned-table index statement}
---

# An index found by name may belong to another table

## Symptom

On PostgreSQL 16, with `search_path` set to `app,public`, an empty `app` schema, and the old
tables renamed to `*_old` in `public`, a draft `setup()` that returned early once
`opc_checkpoints_root_latest` resolved recorded version 8 with no index on `app.checkpoints`[^s3].
The draft was a commit of pull request 266, never merged in that form.

## What fails

`to_regclass('opc_checkpoints_root_latest')` resolves the name through the whole `search_path`, so
it can return an index on another schema's table[^s2]. Renaming a table does not rename its
indexes. After "rename `checkpoints`, create a partitioned one", the kept table still holds the
index name, so `CREATE INDEX IF NOT EXISTS` in that schema only prints "already exists, skipping"
and builds nothing. Without `IF NOT EXISTS` the same statement raises `DuplicateTable`[^s2][^s3].

## What works

Find the index on its table: join `pg_index` and check `indrelid = 'checkpoints'::regclass`, then
check the index's relname. For a statement a person runs by hand to replace an index, leave
`IF NOT EXISTS` out so a leftover name raises instead of being skipped. `_drop_if_invalid` still
finds and drops by name; with no schema passed that lookup is the `search_path` one above[^s1].

## Why

`pg_index` rows belong to one table, but a name is only unique per schema, and an unqualified name
is resolved along `search_path`[^s2]. A rename moves the table and leaves its indexes' names as they
were[^s2]. Both are observed on PostgreSQL 16 by the tests named above[^s3]. Inferred: the same
resolution applies on other major versions; confirm by running the `test_status.py` case against
them.

## Verify

- `src/open_postgres_checkpointer/_migrations.py` :: `_drop_if_invalid`
