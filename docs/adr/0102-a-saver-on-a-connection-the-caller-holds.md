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
- **Outside a transaction** it behaves as on a pool, with one exception: `ext.aexport_thread_stream`, and with it
  `ext.aarchive_expired`, is refused on a lent connection. It keeps the connection while its reader takes the pieces.
  With a reader that stopped early, leaving the block would wait for ever.
- **In a transaction of the caller** saves, pending writes, reads, `adelete_thread`, `aprune(strategy="delete")`,
  `acopy_thread` and `ext.afork_thread` are part of it. What takes more than one statement runs in a savepoint. The
  connection counts as in a transaction when one is open, when it is not in autocommit mode, since its next statement
  opens one (that is what SQLAlchemy hands out), or when it is in pipeline mode, whose statements commit together at the
  next sync. In a pipeline without a transaction the savepoint is a transaction of its own: a delete, copy or fork
  commits by itself, and with it what the pipeline was sent before.
- **There a save stores full copies and no patches, and nothing is remembered.** Postgres checks at the commit that a
  patch's full copy is there. The saver cannot store the value whole at that point, as it otherwise does, and the
  caller's commit would fail. What the transaction read or stored may be rolled back, so a later patch must not rest on
  it. The transaction can also begin or end while a call runs: a graph saves in the background while its nodes run, and
  a cancelled run leaves calls behind. So the connection counts the calls whose statement was part of one, and a call
  remembers nothing once that count has grown since it began.
- **Saves, deletes, copies and forks are refused there above READ COMMITTED.** A delete or copy locks the thread and
  then needs to see what was committed until then. A save could go on from a checkpoint that was pruned since the
  snapshot, and would lack the values it did not change. Outside, the saver sets the level itself where it needs it.
  The check is one more round trip for each save in a transaction.
- **Everything that needs several transactions is refused** there, before it does anything: `setup`, the other prune
  strategies, `adelete_for_runs`, the sweeps, and in `ext` import, export, rewind, verify, digest and status.
  `ext.adelete_threads_matching` is not, since it deletes each thread as `adelete_thread` does. Nor are
  `ext.aseed_thread_heads` and the `dry_run=True` of `asweep_expired`, which send single statements.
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
  transaction of the caller's could come between two of ours. So could a call of a second saver the same connection is
  lent to: each takes turns only with its own calls. This holds for the nodes of a graph that runs on it, since they run
  beside its saves: a save that becomes part of a node's transaction is lost with its rollback. The fence refuses the
  next save to the thread's root namespace then; a subgraph's checkpoints have no fence.
- `with_allowlist()` of such a saver runs on the same connection and ends with it.

## References

- `on_connection` in `src/open_postgres_checkpointer/aio.py`, `HeldConnection` in `_connection.py`
- `tests/integration/test_on_connection.py`
