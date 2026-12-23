---
type: gotcha
title: A prepared statement keeps reading a table that a new schema shadows
description: "A SELECT on a used connection still reads public's table after the same name is created in an earlier search_path schema: psycopg prepared it. Use prepare=False or a new connection."
tags: [psycopg, sql]
generated: {by: okf-wiki/unknown, at: 2026-12-23T19:15:48Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-23T19:15:48Z, commit: 600679e023c8}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_connection.py, title: Our connections default to prepare_threshold 0}
  - {id: s2, resource: "Probe on Postgres 16 with psycopg 3.3.9, 2026-12-23, not committed", title: The same SELECT before and after CREATE TABLE in the first schema of the search_path}
---

# A prepared statement keeps reading a table that a new schema shadows

## Symptom

With `search_path=app,public`, a connection reads `public.t`. Then `app.t` is created. The same SELECT on
that connection still returns `public.t`'s rows, while a new connection reads `app.t`. There is no
error[^s2].

## What fails

Repeating a statement that psycopg has prepared. Our connections set `prepare_threshold` to 0, so a
statement is prepared the first time it runs[^s1]. With psycopg's default of 5, reads after five runs
found the new table, and reads after six did not[^s2]. A test that runs the SELECT once or twice on a
default connection passes.

## What works

- `execute(..., prepare=False)` for a statement that must see tables created since. On the same
  connection it read `app.t` while the prepared one still read `public.t`[^s2].
- A new connection.

## Why

Inferred: Postgres analyses a prepared statement again when an object it uses changes or when the
`search_path` setting changes, and a new table in an earlier schema is neither. Confirm in the notes on
`PREPARE` in the Postgres manual.

Inferred: `setup()` can meet this on a connection that already read the migration ledgers through
another schema. Confirm with a test that reads a thread, creates the tables in an earlier schema and
runs `setup()` on the same connection.

## Verify

- `src/open_postgres_checkpointer/_connection.py` :: `"prepare_threshold": 0`
