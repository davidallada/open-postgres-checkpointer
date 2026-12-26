# ADR-0092 — A thread the archive keeps does not count towards `max_threads`

- **Status:** Accepted
- **Date:** 2026-12-25
- **Supersedes:** _none_ (amends one point each of [ADR-0065](0065-archive-then-delete.md) and
  [ADR-0079](0079-thinning-goes-on-after-a-timeout.md))
- **Authors:** project maintainers

## Context

`aarchive_expired` takes the longest-idle thread first. ADR-0065 and ADR-0079 leave a thread that fails
out of `max_threads`: it stays the longest idle, so enough of them would keep every call from reaching
another thread. A thread that is kept still counted, and `max_threads` was documented as the most threads
"to archive or keep".

A kept thread can stay the longest idle too. It does when something changes it without moving the idle
clock, as a subgraph's put, a write without a read token and a pending write by
`langgraph-checkpoint-postgres` do, or when another transaction holds its head row. With `max_threads`
threads that every call finds like this, no call archived a thread behind them. `opc archive --max-threads`
had the same fault. Threads kept for a new root checkpoint did no harm: their idle clock moves.

## Decision

`max_threads` of `aarchive_expired` and `archive_expired`, and `--max-threads` of `opc archive`, count
archived threads only. A call goes on past a thread it keeps, as it does past one that fails, and tries
each thread once. This changes what the parameter means. The report's fields mean what they did.

## Alternatives considered

- **Move the idle clock of a thread that changed** — rejected: it does not help with a held head row, which
  cannot be updated, and a thread that was only pruned or compacted would expire later.
- **A cursor, as `asweep_thin` has** — rejected: a new parameter that each caller must pass on, and must
  start again to reach the threads kept before.
- **Leave it, and advise a larger `max_threads`** — rejected: a caller cannot tell the stall from a busy
  moment, and a scheduled `opc archive --max-threads N` would stop archiving without an error.

## Consequences

- Threads that every call keeps no longer hold up the others.
- One call can write and discard more bundles than `max_threads`, at most one for each idle thread. So
  `max_threads` no longer bounds the work or the time of a call while many threads are kept. ADR-0079
  accepted this for threads that fail.
- `kept` can name more threads than `max_threads`.
- A head row with no rows left, which is removed and not reported, does not use up the call either.
- A call ends: each thread it tried is gone or is left out of its next pass. When every idle thread is kept,
  it returns with `more` false.

## References

- `aarchive_expired` in `src/open_postgres_checkpointer/ext/archive.py`, `_archive` in
  `src/open_postgres_checkpointer/cli.py`
- `tests/integration/test_archive.py`
