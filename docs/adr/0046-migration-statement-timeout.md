# ADR-0046 — Clear and restore `statement_timeout` during migrations

- **Status:** Proposed
- **Date:** 2026-12-07
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

[ADR-0043](0043-migration-lock-timeout.md) bounds every non-concurrent migration statement with
`SET LOCAL lock_timeout = '1s'` and retries `LockNotAvailable` up to the 120-second deadline, while
leaving `CREATE INDEX CONCURRENTLY` unbounded. However, PostgreSQL also applies the session or role
`statement_timeout` to every statement in `setup()`.

That breaks `setup()` in two common production configurations:

1. A pool or role with `statement_timeout` under `1s` (e.g. `200ms`) raises `QueryCanceled` before
   `lock_timeout = '1s'` fires, bypassing ADR-0043's retry loop whenever an open writer holds a
   table lock (`tests/integration/test_pool.py`).
2. Even a routine application timeout (`5s`–`30s`) cancels the one-time `opc_thread_head` backfill
   (`OPC_MIGRATIONS[6]`) and `CREATE INDEX CONCURRENTLY` (`MIGRATIONS[6..8]`, `OPC_MIGRATIONS[8]`)
   on a large adopted database, leaving invalid indexes that every later `setup()` drops and fails
   on again.

## Decision

When `migrate()` has migrations to apply (after the already-current fast-path ledger check), it
reads `current_setting('statement_timeout')`, clears it to `'0'` with
`set_config('statement_timeout', '0', false)` if non-zero, and restores the saved value in
`finally` after releasing the advisory lock. If unlocking or restoring fails (including on
cancellation), it terminates the libpq session (`conn.pgconn.finish()`) so no pooled connection can
return with `statement_timeout = 0`.

## Alternatives considered

- **Retry `QueryCanceled` beside `LockNotAvailable`** — rejected: an index build or backfill longer
  than the session's `statement_timeout` would fail and restart on every pass until the deadline,
  and retrying `QueryCanceled` would also hide operator `pg_cancel_backend()` cancellations.
- **`SET LOCAL statement_timeout = 0` inside `_apply()`** — rejected: `CREATE INDEX CONCURRENTLY`
  and `DROP INDEX CONCURRENTLY` cannot run inside a transaction block, so `SET LOCAL` would only
  cover non-concurrent DDL and still fail concurrent index builds on large databases.
- **Session `SET statement_timeout = 0` with `RESET statement_timeout`** — rejected: `RESET`
  restores the startup/role setting and would silently discard a timeout installed by a pool's
  `configure` callback; saving `current_setting('statement_timeout')` and restoring via
  `set_config(..., false)` preserves every configuration source.
- **Leave `setup()` unchanged** — rejected: adopting an existing large database from an application
  pool that enforces a standard `statement_timeout` would fail without a separate migration-only
  connection string.

## Consequences

- `setup()` now completes under any application `statement_timeout` (including `< 1s`), honoring
  ADR-0043's `lock_timeout` retry loop and allowing backfills and concurrent index builds to finish.
- On an already-current database, `setup()` returns before touching `statement_timeout`, keeping
  steady-state boot overhead at zero extra round trips.
- Callers who want an overall wall-clock bound on `setup()` wrap `await saver.setup()` in
  `asyncio.timeout(...)`; cancellation still triggers cleanup and session termination on failure.
- `setup()` already requires a direct or session-mode connection for its advisory lock
  (`docs/adoption.md`), so session-level `set_config` adds no new pooler constraint.

## References

- [ADR-0043 — Migration statements wait one second for a table lock, then retry](0043-migration-lock-timeout.md)
- `src/open_postgres_checkpointer/_migrations.py` (`migrate`)
- `tests/integration/test_pool.py`, `tests/integration/test_setup.py`
