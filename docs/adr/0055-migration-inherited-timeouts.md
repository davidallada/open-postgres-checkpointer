# ADR-0055 — Migrations clear every inherited timeout, and bound the ledger statements too

- **Status:** Accepted
- **Date:** 2026-12-21
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

[ADR-0046](0046-migration-statement-timeout.md) clears an inherited `statement_timeout` while
`setup()` migrates. Two other settings a role or a pool can carry break the same statements.
`CREATE INDEX CONCURRENTLY` runs with no limit because it must outwait older transactions
([ADR-0043](0043-migration-lock-timeout.md)), but an inherited `lock_timeout` cancels it on every
retry until the deadline, and `transaction_timeout` (PostgreSQL 17 and later) ends the session and
leaves an invalid index.

Clearing them uncovers a gap. ADR-0043's 1-second limit covered the migrations but not the
statements on the two ledgers (`CREATE TABLE IF NOT EXISTS` and the `INSERT` that records a
version). With no inherited timeout, one that waited for another session's open transaction waited
as long as that transaction lasted, while holding the migration lock.

## Decision

While `migrate()` has migrations to apply, it clears `statement_timeout`, `lock_timeout` and
`transaction_timeout`, and restores the saved values as ADR-0046 describes. The ledger statements
run like every other non-concurrent migration statement: in their own transaction with
`SET LOCAL lock_timeout = '1s'`, retried until the deadline.

## Alternatives considered

- **Clear `lock_timeout` only around the concurrent statements** — rejected: the ledger statements
  would still wait without limit on a session that inherits no `lock_timeout`, which is the default.
- **Give the session a 1-second `lock_timeout` and lift it around the concurrent statements** —
  rejected: it would also bound the ledger reads, but only `ACCESS EXCLUSIVE` blocks those, and
  it replaces the `SET LOCAL` that ADR-0043 chose with a setting to reset after each build.
- **Clear `idle_session_timeout` as well** — rejected for now: it ends a migration only when it is
  shorter than the 2-second pause between retries.

## Consequences

- `setup()` completes under any inherited `lock_timeout` or `transaction_timeout`.
- An open transaction that blocks writes to a ledger, or is still creating it, makes `setup()`
  raise `MigrationError` at its deadline. One that also blocks reads (`ACCESS EXCLUSIVE`) still
  makes `setup()` wait until it ends.
- Each ledger statement costs a transaction of its own, only when there are migrations to apply.

## References

- `src/open_postgres_checkpointer/_migrations.py` (`_apply`, `migrate`)
- `tests/integration/test_setup.py`, `tests/integration/test_pool.py`
