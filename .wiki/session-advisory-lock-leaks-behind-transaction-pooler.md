---
type: gotcha
title: Session advisory lock leaks behind a transaction-mode pooler
description: "setup() waits on the migration lock behind PgBouncer transaction mode: unlock reaches another server connection, so the session lock leaks until the pooler recycles it."
tags: [concurrency, lifecycle, sql]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-30T17:03:45Z, commit: 920e49ff5498}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: "benchmark session 2026-11-30, PgBouncer 1.26 transaction mode, PostgreSQL 15 and 16", title: Measured on a candidate upstream fix that polled a session lock with no bound}
  - {id: s2, resource: src/open_postgres_checkpointer/_migrations.py, title: "migrate(): current-head early return, _LOCK_WAIT_S, unlock warning"}
---

# Session advisory lock leaks behind a transaction-mode pooler

## Symptom

`setup()` waits for the migration lock although no setup is running. `pg_locks` shows an advisory
lock held by an idle pooler server backend whose last query was `pg_advisory_unlock`[^s1].

## What fails

- In transaction mode each autocommit statement can land on a different server connection.
  `pg_advisory_unlock` on a connection that does not hold the lock returns false with only a
  server warning, so nothing raises[^s1].
- The lock lives until the pooler recycles that backend (PgBouncer defaults: `server_idle_timeout`
  600 s, `server_lifetime` 3600 s)[^s1].
- The `pg_advisory_unlock` in `migrate()` returns false when it reaches the wrong server connection;
  `migrate()` then logs a warning naming the pooler, and does not raise[^s2].
- Measured on a candidate upstream fix that polled a session lock with no bound: 6 concurrent
  `setup()` calls through PgBouncer were all still waiting after 60 s in 2 of 4 rounds, where
  released 3.2.1 fails fast with `UniqueViolation`. A lock leaked this way then made 6 of 6
  direct-connection `setup()` calls wait in 10 of 10 rounds[^s1].

## What works

In that candidate fix: return without locking when every migration is already recorded, and bound
the wait (30 s), then migrate unlocked with a warning. With both, already-migrated boots took 0.0 s
behind the pooler and nothing hung[^s1].

This saver already returns before taking the lock when both ledgers are current, which covers the
first half of that fix. It bounds the lock wait at `_LOCK_WAIT_S` (120 s) and raises
`MigrationError` when the wait runs out; it does not migrate unlocked[^s2].

## Why

The lock is session-scoped, but the pooler does not keep one server connection per client session,
so lock and unlock can reach different backends.

Inferred: `setup()` through a transaction-mode pooler can leave the migration lock held, so a later
`setup()` that has migrations to apply waits and then raises `MigrationError`. Not measured for this
saver. Check: run `setup()` twice through PgBouncer in transaction mode and read `pg_locks` for the
advisory key `0x6F706763` between the two. `docs/adoption.md` ("Behind a connection pooler") says
the same and records that the pooler path is not tested.

## Verify

- `src/open_postgres_checkpointer/_migrations.py` :: `_LOCK_WAIT_S`
- `src/open_postgres_checkpointer/_migrations.py` :: `pg_advisory_unlock(%s)`
