# ADR-0085 — A statement that loses to another transaction is sent once more at READ COMMITTED

- **Status:** Proposed
- **Date:** 2026-12-24
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

The saver sends each put, write and read as one autocommitted statement, at the level the database or
role defaults to (`default_transaction_isolation`). At READ COMMITTED a statement that waited for a row
another transaction changed checks the row again and goes on. At `repeatable read` and `serializable` it
fails with SQLSTATE 40001 (`SerializationFailure`).

Every put and every write of a thread meets at its `opc_thread_head` row, and LangGraph sends the writes
of parallel tasks together, and a step's writes while a put is still under way. So on such a database a
run failed on its own. Of 60 runs of a graph of six parallel nodes, and of a chain of six, 24 to 42 failed,
at both levels and under both `durability="async"` and `"sync"` (`measured` in a scratch run on
PostgreSQL 16). Upstream has no row that all of them share, and the same runs all pass on its saver.

`ext.arewind_thread` had the silent form of the fault. It locks the head row and then reads the thread,
but at those levels it read the snapshot from before the lock. A subgraph checkpoint that committed while
the rewind waited was neither deleted nor counted.

## Decision

When a single statement of the saver fails with 40001, send it once more, in a transaction whose `BEGIN`
sets READ COMMITTED (`read_committed` in `_connection.py`, which the deletes already use). If that fails
with 40001 too, raise it. The first attempt is what it was: no query, transaction or level is added. The
rewind uses the same `read_committed`.

A statement that failed stored nothing, so sending it again cannot store anything twice.

## Alternatives considered

- **Send it again at the database's level, up to a limit** — rejected: no limit is safe, since each commit
  on the head row can fail every statement waiting for it. In a scratch run (`measured`, PostgreSQL 16,
  one fan-out of tasks at a time, no limit) the unluckiest statement was sent again this many times, at
  `repeatable read`:

  | Pool / parallel tasks | Fast commit | Commit takes 5 ms more | 20 ms more |
  |---|---:|---:|---:|
  | 4 / 8 | 5 | 9 | 9 |
  | 4 / 64 | 7 | 13 | 14 |
  | 8 / 64 | 8 | 24 | 25 |
  | 16 / 64 | 10 | 39 | 39 |
  | 32 / 64 | 11 | 50 | 56 |
  | 64 / 128 | 13 | 80 | 108 |

  `serializable` needed about as many with a fast commit. At READ COMMITTED once was enough in every
  case tried (both levels, fast and 5 ms more).
- **Send every statement in a READ COMMITTED transaction** — rejected: `BEGIN` and `COMMIT` add round
  trips to every call, on databases that do not need it.
- **Set the level when the pool opens a connection** — rejected: the pool can be the application's, and
  one behind PgBouncer in transaction mode does not keep session settings.
- **Refuse such a database in `setup()`** — rejected: upstream's saver works on it.

## Consequences

- Graphs run on such a database. A statement that lost costs its first try, `BEGIN` and `COMMIT` more.
  At READ COMMITTED nothing changes.
- The second try is an ordinary statement at READ COMMITTED: it meets the fence as a put that came later
  would (`ThreadConflictError`), and a patch whose base is gone is stored as a full copy, also when the
  deferred foreign key fails only at `COMMIT`.
- The second try is not part of a `serializable` application's guarantee. The saver's statements are
  transactions of their own and rely on the head row's lock instead.
- Behind PgBouncer in transaction mode it holds, by reading and not by a test: the level goes with `BEGIN`,
  so the whole transaction is on one server connection and leaves no setting behind.
- On a hot standby a read cancelled by a recovery conflict has the same SQLSTATE and also gets one more
  try. This is harmless and not tested.

## References

- `_run_statement` in `src/open_postgres_checkpointer/aio.py`, `read_committed` in
  `src/open_postgres_checkpointer/_connection.py`, `src/open_postgres_checkpointer/ext/rewind.py`
- `tests/integration/test_isolation.py`, `tests/integration/test_ext_rewind.py`
- [Transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html) in the PostgreSQL
  documentation
