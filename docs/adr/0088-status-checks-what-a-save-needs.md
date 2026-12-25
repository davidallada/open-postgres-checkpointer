# ADR-0088 — The database status checks the privileges a save needs

- **Status:** Accepted
- **Date:** 2026-12-24
- **Supersedes:** _none_ (amends [ADR-0057](0057-database-status.md))
- **Authors:** project maintainers

## Context

[ADR-0057](0057-database-status.md) left out whether the role may read and write the tables. Where one
role owns them and the application connects as another, a forgotten `GRANT` is easy: a sequence needs one
of its own, and a later `setup()` can add a table. `opc status` said "Ready for this version.", and the
first save failed with `InsufficientPrivilege`.

The same command also runs as a role for monitoring, which may read a few of the tables and write none.

## Decision

`aget_status` asks Postgres for the privileges that saving and loading need, on each table and on
`opc_head_seq`. A missing one is a **failure**, `privilege_missing`, with the `GRANT` that repairs it, but
only when the role may write at least one of the tables. A role that may write none of them only reads, and
is told nothing.

`DELETE` is not asked for: only deletes, prunes and sweeps need it, and a role may be kept from them on
purpose. `SELECT` on the two ledgers and on `opc_patching_off` is not reported either: without it the status
itself cannot be read, and the command fails with Postgres's own message.

## Alternatives considered

- **Check only `USAGE` on the sequence** — rejected: any other missing grant fails the first save as well.
- **A note instead of a failure** — rejected: the exit status would stay 0, and a deploy would go on to an
  application that cannot save.
- **Try a save and roll it back** — rejected: a status writes nothing, and a standby refuses it.

## Consequences

- `opc status` can now exit with 1 where it exited with 0: for a role that could not save. That includes
  one for maintenance only, which may update and delete but not insert.
- It has to run as the application's role to say anything about it. An owner lacks nothing.
- The list is written by hand. A test takes each privilege away and expects both the failure and a failing
  save or load, so a needless entry fails it. A role with just these privileges saves and loads in another, so
  a missing entry fails that one.
- Privileges granted on single columns do not count: such a role is reported although it might be able to save.
- Row level security is not looked at.

## References

- `src/open_postgres_checkpointer/ext/status.py`, `tests/integration/test_status.py`
