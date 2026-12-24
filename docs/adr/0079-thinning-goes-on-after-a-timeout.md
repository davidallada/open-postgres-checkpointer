# ADR-0079 — Thinning goes on after a thread's prune times out

- **Status:** Proposed
- **Date:** 2026-12-24
- **Supersedes:** _none_ (amends one point of [ADR-0070](0070-sweep-by-age.md): `asweep_thin` still ends on
  a timeout)
- **Authors:** project maintainers

## Context

`asweep_thin` goes through the idle threads in `thread_id` order, and a pass always starts from the
first. It counted a thread whose prune conflicts with another transaction and went on, but the server's
`statement_timeout` or `lock_timeout` ended the pass. A thread with a long history can run into the
timeout every time, and no pass then reached the threads after it.

## Decision

`asweep_thin` fails a thread for the same reasons as `asweep_older_than`
([ADR-0070](0070-sweep-by-age.md)), by the same code: a conflict, a timeout, or a stored value Postgres
cannot read. All but the conflicts are logged with the thread ID. `pg_cancel_backend` still ends the pass,
and so does a statement timeout on a server whose `lc_messages` translates its message.

## Alternatives considered

- **Leave it to the caller**, who can pass `after_thread` — rejected: the call raised, so its report, which
  names the last thread, was lost. `opc thin` cannot do it either.

## Consequences

- A caller that relied on the timeout being raised now finds it in `failed` and in the log.
- A `lock_timeout` or `statement_timeout` set too low no longer stops a pass: each thread waits for it.

## References

- `prune_each` in `src/open_postgres_checkpointer/ext/retention.py`,
  `tests/integration/test_sweep_thin.py`
