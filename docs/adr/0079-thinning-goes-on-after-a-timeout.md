# ADR-0079 — Thinning, archiving and expiry go on after a thread times out

- **Status:** Proposed (extended to the other bulk commands by
  [ADR-0087](0087-bulk-commands-go-on-past-a-thread.md); one point later amended: a thread the archive
  keeps does not count towards `max_threads` either, by [ADR-0092](0092-kept-threads-do-not-count.md))
- **Date:** 2026-12-24
- **Supersedes:** _none_ (amends one point of [ADR-0070](0070-sweep-by-age.md): `asweep_thin` still ends on
  a timeout)
- **Authors:** project maintainers

## Context

`asweep_thin` goes through the idle threads in `thread_id` order, and a pass always starts from the
first. It counted a thread whose prune conflicts with another transaction and went on, but the server's
`statement_timeout` or `lock_timeout` ended the pass. A thread with a long history can run into the
timeout every time, and no pass then reached the threads after it.

`aarchive_expired` had the same fault. It takes the longest-idle thread first, and one that is not deleted
stays the longest idle. When the delete timed out, the bundle just stored stayed too, one more on each call.

## Decision

`asweep_thin` fails a thread for the same reasons as `asweep_older_than`
([ADR-0070](0070-sweep-by-age.md)), by the same code: a conflict, a timeout, or a stored value Postgres
cannot read. All but the conflicts are logged with the thread ID. `pg_cancel_backend` still ends the pass,
and so does a statement timeout on a server whose `lc_messages` translates its message.

`aarchive_expired` lists such a thread in `failed`, whether its export or its delete timed out. When the
delete did, `discard` removes the bundle. That is safe: `statement_timeout` does not run during a commit,
and a `lock_timeout` there, in a deferred trigger, aborts the transaction. The same error from the caller's
own `write` still ends the call, since it says nothing about the thread.

`asweep_expired`, which had the archive's fault, counts such a thread in `failed` and logs its ID. A call
in which threads timed out and none was deleted raises the first timeout once it has tried them all.
`opc sweep` tries each thread once in a run, so it goes on to the next batch instead.

## Alternatives considered

- **Leave it to the caller**, who can pass `after_thread` — rejected: the call raised, so its report, which
  names the last thread, was lost. `opc thin` cannot do it either.
- **Expiry: return a report of failures only** — rejected: `more` would stay true, and the loop on it that
  the documentation shows would never end.
- **Archive: keep the bundle after a timeout**, as after a lost connection — rejected: here the thread is
  known to exist, and each call would add a bundle.

## Consequences

- A caller that relied on the timeout being raised now finds it in `failed`, and for thinning and expiry in
  the log.
- A `lock_timeout` or `statement_timeout` set too low no longer stops a pass: each thread waits for it.
- A failed thread does not count towards the archive's `max_threads`. So while every delete times out, as
  under a plain `CREATE INDEX` with a `lock_timeout` set, one call can write and discard the bundle of every
  idle thread. Nothing is lost, and the call archives again once the lock is gone. Counting failed threads
  would bring the stall back.
- `asweep_expired` has no cursor. If `max_threads` threads time out on every call, each call picks the
  same ones and raises, as before. A larger `max_threads` gets past them.

## References

- `timed_out` in `src/open_postgres_checkpointer/_errors.py`, `prune_each` in
  `src/open_postgres_checkpointer/ext/retention.py`, `src/open_postgres_checkpointer/ext/archive.py`
- `tests/integration/test_sweep_thin.py`, `tests/integration/test_archive.py`,
  `tests/integration/test_sweep.py`
- [ADR-0065](0065-archive-then-delete.md)
