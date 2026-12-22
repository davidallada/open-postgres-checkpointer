---
type: gotcha
title: A second cancel while psycopg is still cancelling lets the write commit
description: Cancelling a psycopg task twice in quick succession closes the connection but leaves the statement running, so a write commits after its caller got an error; keep cancels 5 s apart.
tags: [psycopg, concurrency, lifecycle, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-22T04:41:13Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-22T04:41:13Z, commit: 144c7fa502b6}
  - {by: okf-wiki/unknown, at: 2026-12-22T04:42:08Z, commit: 144c7fa502b6}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/sync.py, title: _end_calls and _end keep two cancels of a call apart}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/148, title: "PR 148; commit 49b4518 fix(sync): keep two cancellations of a call five seconds apart"}
  - {id: s3, resource: "psycopg 3.3.9 psycopg/connection_async.py (AsyncConnection.wait, cancel_safe)", title: "psycopg wait(): cancel request, 5 s wait, and finish() when interrupted again"}
  - {id: s4, resource: "live run 2026-12-21: Postgres 16, psycopg 3.3.9, libpq 18.6", title: "INSERT waiting on a table lock, its task cancelled once and twice"}
  - {id: s5, resource: tests/test_sync_run_on.py, title: test_two_cancellations_of_a_call_are_never_closer_than_the_wait}
---

# A second cancel while psycopg is still cancelling lets the write commit

## Symptom

A write is stored although its caller got an error. In the sync saver, two Ctrl-C in a row, or one
just before the exit's timer, did this: the caller got `CheckpointerError` and the write committed
later[^s2]. psycopg logs "query cancellation interrupted (CancelledError): closing connection"[^s4].

## What fails

Calling `task.cancel()` again while psycopg is still handling the first one. Measured with an
`INSERT` that waited on a table lock[^s4]:

| Cancels | Connection | Statement on the server | Row stored |
|---|---|---|---|
| one | open | cancelled | no |
| two, back to back (3 runs) | closed by psycopg | still waiting for the lock | yes, once the lock was released |

## What works

Keep two cancels of one call at least five seconds apart. In `sync.py`, `_end_calls` cancels only a
call whose `task.cancelling()` is 0, and `_end` skips a task whose count changed during its wait[^s1].
`test_two_cancellations_of_a_call_are_never_closer_than_the_wait` covers it[^s5].

## Why

On a cancellation, `AsyncConnection.wait` sends the server a cancel request, for up to five seconds,
and then waits up to five more for the statement to end. A second cancellation in that time
interrupts it, and it closes the connection with `pgconn.finish()`[^s3]. If the request had not
reached the server yet, the statement goes on, and in autocommit mode it commits.

Before libpq 17 the request is a blocking call in a thread (`asyncio.to_thread(self.cancel)`), so
repeated cancels can also each hold a thread[^s3]. `_stop_sweep` in
`src/open_postgres_checkpointer/_connection.py` cancels once there for that reason.

See also [psycopg 3.3.6 cancellation hang](./psycopg-3-3-6-cancellation-hang.md).

## Verify

- `src/open_postgres_checkpointer/sync.py` :: `async def _end(`
