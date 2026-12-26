---
type: gotcha
title: from_conn_string on a bad conninfo raises PoolTimeout, not the cause
description: from_conn_string with a bad conninfo or wrong password raises PoolTimeout after the pool's wait; one probe connection first makes psycopg's OperationalError show the real cause.
tags: [psycopg, lifecycle]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:06:09Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:32:00Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:20Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:06:09Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_connection.py, title: "open_pool builds the pool with open=False, then opens a probe connection before the pool opens"}
  - {id: s2, resource: git show 0fddfc2, title: Connect once in from_conn_string so a bad conninfo fails at once}
  - {id: s3, resource: src/open_postgres_checkpointer/sync.py, title: sync from_conn_string delegates to the async one}
---

# from_conn_string on a bad conninfo raises PoolTimeout, not the cause

## Symptom

A typo in the conninfo, a wrong password or a server that is down makes the first operation
on the saver fail with `PoolTimeout` after the pool's wait, with no mention of the connection
error[^s2].

## What fails

The pool opens without waiting for a connection and retries a failed one in the background, so
the first `put` or `get` blocks until the pool gives up[^s2]. The sync saver delegates to the
async `from_conn_string`, so it shows the same symptom[^s3].

## What works

`from_conn_string` (through `open_pool`) builds the pool with `open=False`, then opens one probe
connection and closes it before the pool opens. A bad conninfo then raises psycopg's
`OperationalError` with its real message at the `async with` line[^s1][^s2].

## Why

The pool is built with `open=False`, so nothing connects until the probe succeeds. Only the
probe's error reaches the caller.

Same PR, separate trap: [dict-row pools break positional reads](./dict-row-pool-breaks-positional-reads.md).
Another pool and connection behaviour that depends on the psycopg version:
[task cancellation hangs on Python 3.11 with psycopg <3.3.6](./psycopg-3-3-6-cancellation-hang.md).

## Verify

- `src/open_postgres_checkpointer/_connection.py` :: `open_pool`
