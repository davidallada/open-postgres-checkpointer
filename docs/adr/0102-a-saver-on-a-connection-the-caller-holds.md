# ADR-0102 — A saver on a connection the caller holds

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_ (extends [ADR-0042](0042-pool-only-constructors.md), whose constructors stay as they are)
- **Authors:** project maintainers

## Context

ADR-0042 gave the savers a pool and nothing else. An application or runtime that builds its own rows around a
conversation needs more, and had to use private parts of this package to get it:

- **One transaction for both.** Deleting a chat and its thread, or creating a chat with a copy of a thread, took two
  transactions. A crash between them left one without the other.
- **One connection for a run.** A run that already holds a connection, for a lock of its session or its tenant's
  settings, took a second one from the pool for each save. With as many runs as connections, all wait.
- **A saver for each run** cost a codec thread and an empty base cache, whose first saves are full copies.

## Decision

`saver.on_connection(conn)` is an async context manager that gives a saver of the same class and settings, whose calls
run on `conn`. It shares the first saver's codec threads, base cache and counters. No constructor changes.

- **Its calls take turns** on the connection, as on a pool of one, and wait no longer than the first saver's pool would
  let them (30 s by default, then `PoolTimeout`).
- **Leaving the block** waits for the call that runs and refuses every later one with a `CheckpointerError`: a late
  task of a cancelled run must not use a connection that someone else has by then.
- **Outside a transaction** it behaves as on a pool.
- **In a transaction of the caller** saves, pending writes, reads, `adelete_thread`, `aprune(strategy="delete")`,
  `acopy_thread` and `ext.afork_thread` are part of it. What takes more than one statement runs in a savepoint. The
  connection counts as in a transaction when one is open, or when it is not in autocommit mode, since its next
  statement opens one. That is what SQLAlchemy hands out.
- **There a save stores full copies and no patches, and nothing is remembered.** Postgres checks at the commit that a
  patch's full copy is there. The saver cannot store the value whole at that point, as it otherwise does, and the
  caller's commit would fail. What the transaction read or stored may be rolled back, so a later patch must not rest on
  it.
- **A delete or copy there is refused above READ COMMITTED.** It locks the thread and then needs to see what was
  committed until then. Outside, the saver sets the level itself.
- **Everything that needs several transactions is refused** there, before it does anything: `setup`, the other prune
  strategies, `adelete_for_runs`, the sweeps, and in `ext` import, export, rewind, archive, verify, digest and status.
- A serialization failure is raised and not repeated: it has failed the caller's transaction.

## Alternatives considered

- **Take a connection in the constructor**, as upstream does — rejected: each saver would have its own thread and
  cache, and one lock for all its runs, which is ADR-0042's reason.
- **A `conn=` argument on each method** — rejected: LangGraph calls the methods of a run, not the application.
- **Only documented private parts** (`_run_statement`, a pool stand-in) — rejected: they change without notice, and who
  used them could not know that a rollback left false entries in the base cache.
- **Store patches in the caller's transaction too**, with the foreign key checked at once — rejected: a base deleted
  by another transaction would then fail the save's statement and with it the caller's transaction.
- **Remember what was stored once the caller has committed** — rejected: psycopg does not tell anyone of a commit.
- **The same for the sync saver** — not now: it runs on an event loop of its own, which cannot use the caller's
  connection. Nobody has asked for it.

## Consequences

- In a transaction every changed value is stored whole, compressed. The next save outside one reads the full copy from
  the database once and patches it again.
- A save locks the thread's head row until the transaction ends. Other saves to that thread wait, so a transaction
  around a whole run also holds back anything else that writes to it.
- A `ThreadConflictError` leaves the transaction usable: the refused statement wrote nothing and did not fail.
- `adelete_for_runs` with no matching thread does nothing in a transaction, instead of being refused.
- The caller must not use the connection while one of the calls runs. psycopg serializes statements, but a statement or
  transaction of the caller's could come between two of ours.
- `with_allowlist()` of such a saver runs on the same connection and ends with it.

## References

- `on_connection` in `src/open_postgres_checkpointer/aio.py`, `HeldConnection` in `_connection.py`
- `tests/integration/test_on_connection.py`
