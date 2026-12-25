---
type: gotcha
title: Blocking pg_advisory_lock deadlocks with CREATE INDEX CONCURRENTLY
description: "DeadlockDetected on pg_advisory_lock during CREATE INDEX CONCURRENTLY: a blocking lock waiter deadlocks the build; poll pg_try_advisory_lock on an autocommit connection with a sleep."
tags: [concurrency, psycopg, sql]
generated: {by: okf-wiki/unknown, at: 2026-11-30T17:03:28Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-30T17:03:28Z, commit: 920e49ff5498}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:10Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: https://github.com/langchain-ai/langgraph/issues/9941, title: Upstream issue whose fix attempt hit this}
  - {id: s2, resource: "benchmark session 2026-11-30, PostgreSQL 15 and 16, psycopg", title: "Measured: holder build cancelled by 5 s statement_timeout with non-autocommit or pipeline waiter, 0.0 s with autocommit waiter"}
---

# Blocking pg_advisory_lock deadlocks with CREATE INDEX CONCURRENTLY

## Symptom

`psycopg.errors.DeadlockDetected`: "Process B waits for ExclusiveLock on advisory lock ...;
blocked by process A. Process A waits for ShareLock on virtual transaction ...; blocked by
process B"[^s2]. The deadlock report appears only with a blocking `pg_advisory_lock`.

## What fails

- A blocking `pg_advisory_lock` in a waiter while the lock holder runs `CREATE INDEX CONCURRENTLY`.
  The build waits for every open transaction to end, and the blocked session has one open[^s2].
- Polling `pg_try_advisory_lock` inside an open transaction (a non-autocommit connection, or a
  psycopg pipeline whose implicit transaction stays open between polls). No deadlock report; the
  build just stalls and was cancelled by a 5 s `statement_timeout`[^s2].

## What works

Poll `pg_try_advisory_lock` with a sleep between tries, on an autocommit connection outside a
pipeline, so the waiter holds no transaction between polls. Measured 0.0 s with this waiter[^s2].

## Why

`CREATE INDEX CONCURRENTLY` waits for open transactions; a session blocked in
`pg_advisory_lock` keeps one open, so each side waits on the other. A first version with a
blocking lock failed its own 4-replica concurrency tests on every run while fixing upstream
issue 9941[^s1]. This is why `migrate()` polls rather than blocks.

## Verify

- `src/open_postgres_checkpointer/_migrations.py` :: `pg_try_advisory_lock`
