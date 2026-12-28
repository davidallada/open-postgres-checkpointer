# ADR-0103 — A command prints the SQL that `setup()` runs

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Teams with a migration tool of their own, or an application role without `CREATE`, want to review and
apply the schema themselves. The statements were only in `_migrations.py`.

## Decision

`opc setup --print-sql` writes a script to stdout and connects to nothing.

- **Made from `MIGRATIONS` and `OPC_MIGRATIONS`,** so a new migration is in it without a second copy.
- **What an empty database gets:** every version, upstream's then ours, each followed by its ledger
  row. The ledger rows take `ON CONFLICT DO NOTHING`, so the script can be run again.
- **`CREATE INDEX CONCURRENTLY` stays.** The script is therefore run one statement at a time, outside
  a transaction. A `;` followed by a blank line ends each statement, for tools that split it.
- **No checks in SQL.** What `setup()` looks at first (an invalid index, the index of version 7,
  partitioned or split tables, its lock and timeouts) is in [adoption.md](../adoption.md), with the
  advice to call `setup()` there.
- **A connection string, `--prepare-threshold` or `--json` beside it is refused** (exit code 2): each
  would be ignored.

## Alternatives considered

- **Guards in the script, such as a `DO` block that raises on an invalid index** — rejected: a second
  copy of what `setup()` does, to be kept in step with it.
- **One transaction without `CONCURRENTLY`** — rejected: it would block writes to a large table while
  its indexes are built.
- **A script from the database's recorded versions** — rejected: it has to connect, and `setup()` does
  that already.

## Consequences

- The script is safe to run blind on an empty database only. On any other, upstream's too, whoever
  runs it has to rule out the cases in the docs first: an index that an interrupted run left invalid
  stays so, and its version is recorded.
- It has no lock timeout, so on a database in use it can hold others up.
- It takes no migration lock, so two runs at once can leave such an index as well. A lock in the
  script would not help: a session that waits for one holds up `CREATE INDEX CONCURRENTLY`.

## References

- [ADR-0043](0043-migration-lock-timeout.md), [ADR-0057](0057-database-status.md)
