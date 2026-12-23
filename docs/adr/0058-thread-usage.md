# ADR-0058 — Rows and stored bytes per thread and channel

- **Status:** Proposed
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Nobody can see which threads or channels hold the disk. `opc calibrate` samples threads and projects
what other settings would store; it does not say what a given thread stores now.

## Decision

We will ship `ext.aget_thread_usage(saver, thread_ids)`, its sync twin `get_thread_usage` and
`opc usage`. They count rows and stored bytes of a thread's checkpoints, and per channel those of its
values and pending writes, split into plain values, full copies this package compressed and patches.

- **Bytes are `pg_column_size` of the value columns:** what Postgres stores, in the row or in TOAST,
  after its own compression. Keys, row headers, indexes and dead rows are not counted; `opc status`
  and Postgres's size functions report whole tables.
- **A thread that does not exist gets an entry with zero rows,** so the result has one entry per ID
  asked for, in that order.
- **`opc usage --top N` finds the largest threads, and is CLI-only.** It reads every row of the three
  tables, which is fine for an operator and not for a request handler.

## Alternatives considered

- **`octet_length`** — rejected: for a value Postgres compressed itself it returns the length before
  that compression. On PostgreSQL 16, a repetitive value of 128,000 bytes was stored in 1,479. Neither
  function fetches the value from TOAST.
- **Leave out threads that do not exist, as `aget_latest_tuples` does** — rejected: that returns a
  mapping, where a missing key says so. In a list the entries would no longer line up with the IDs.
- **Split by checkpoint namespace too** — rejected: each subgraph call has a namespace of its own, so
  the split grows with the thread's length.
- **Keep running totals in a table** — rejected: every `put` would have to maintain them.

## Consequences

- Finding which channel to trim or prune takes one call, and no value is decoded.
- The cost for named threads grows with their row count, not with the table or the values' size. Each
  thread is found by index, also without planner statistics.
- The sum over all threads is smaller than the tables on disk.
- `--top` ranks first and measures second, in two statements, so a thread written or deleted between
  them can show other numbers than it was ranked by.

## References

- `src/open_postgres_checkpointer/ext/usage.py`, `tests/integration/test_usage.py`
- [ADR-0044](0044-ext-module.md), [ADR-0045](0045-configurable-patch-thresholds-and-calibration.md)
