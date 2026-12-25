# ADR-0057 — A read-only database status, and what makes it fail

- **Status:** Proposed (one point later amended: missing privileges are a failure, by
  [ADR-0088](0088-status-checks-what-a-save-needs.md))
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Nothing said, without changing the database, whether it is ready for the installed release.
`opc setup` migrates what it finds behind. A saver's first call raises `MigrationError` on a ledger
that is missing, behind or ahead, but reads nothing else: an index that was dropped, or that an
interrupted `CREATE INDEX CONCURRENTLY` left invalid, only shows as slow reads.

Missing planner statistics are as quiet. Until the first `ANALYZE` of `opc_blob_patch`, a read goes
through every patch row of a channel
([#151](https://github.com/davidallada/open-postgres-checkpointer/issues/151)).

## Decision

We will ship `ext.aget_status(saver)`, its sync twin `get_status` and `opc status`. They read the two
migration ledgers, the row of `opc_patching_off` and Postgres's catalogs, never a table that holds
threads, and write nothing. What they expect to find is read out of the migrations themselves.

`opc status` exits with 1 when there is a **failure**, something that keeps the database from being
ready for this release:

- a ledger that is missing, behind or ahead;
- a table or sequence that a recorded version made and that is gone, or a table without its primary
  key;
- one of this package's own indexes, missing or invalid;
- a foreign key of `opc_blob_patch` that is missing, not validated, or not as the migration made it.
  They keep a patch's base from being deleted, and delete a patch's side row with the patch. The base
  key must stay `DEFERRABLE INITIALLY DEFERRED` ([ADR-0008](0008-patch-placement.md)).

Everything else is a **note** and leaves the exit status at 0:

- patching switched off: an operator did that with `rehydrate`, and the saver works;
- a table that holds rows and has no planner statistics: true of every new database;
- upstream's three indexes on `thread_id` alone, missing or invalid: each table's primary key starts
  with `thread_id` and serves the same lookups;
- any other invalid index on these tables, such as one a failed `REINDEX CONCURRENTLY` left.

An object is reported missing only when its version is recorded. `setup()` makes the others, and the
ledger failure already says to run it. With a ledger ahead, the objects of that ledger are not
checked: a newer release may have dropped them.

## Alternatives considered

- **Fail on missing statistics** — rejected: a deploy gate would fail on every new database, until
  autovacuum gets to it.
- **`pg_class.reltuples` or `last_analyze` as the sign of statistics** — rejected: `VACUUM` alone
  sets the first, and the second is local to a server, so a standby never has it. `pg_stats` has the
  rows the planner uses.
- **Repair what it finds** — rejected: a check must be safe to run anywhere. Where one statement
  repairs a finding, its message gives it.
- **Compare every column, default and `CHECK` with the migrations** — rejected for now: these go
  only when someone alters the table by hand. A foreign key goes without that: `DROP TABLE
  checkpoint_blobs CASCADE` drops those of `opc_blob_patch`, and restoring `checkpoint_blobs` does
  not bring them back.

## Consequences

- It answers on an empty database, on one only upstream set up, on a half-migrated one and on a hot
  standby. There the dead-row counts are `None`: they are local to each server.
- The role needs `SELECT` on both ledgers and `opc_patching_off`. `pg_stats` hides a table from a
  role that cannot read it, and one whose row security applies to the role: `has_statistics` is then
  `None`, and no note is made.
- Exit status 1 also means the database could not be read; the reason is then on stderr and stdout is
  empty.
- An index with an expected name and other columns passes.
- Whether the role may read and write the tables is not checked.

## References

- `src/open_postgres_checkpointer/ext/status.py`, `tests/integration/test_status.py`
- [ADR-0021](0021-rehydrate-keeps-head-rows.md), [ADR-0044](0044-ext-module.md)
