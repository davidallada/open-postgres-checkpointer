---
type: gotcha
title: Upstream AsyncPostgresSaver alist holds its lock while yielding
description: "Hang in tests on upstream AsyncPostgresSaver: awaiting aget_delta_channel_history inside an async for over its alist deadlocks; collect alist results into a list first."
tags: [concurrency, testing]
generated: {by: okf-wiki/unknown, at: 2026-12-07T23:00:15Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-07T23:00:15Z, commit: dc6f4d410cc0}
sources:
  - {id: s1, resource: "langgraph-checkpoint-postgres 3.2.0 langgraph/checkpoint/postgres/aio.py (_cursor line 428, alist cursor line 153)", title: "Upstream saver: _cursor takes self.lock, alist yields inside it"}
  - {id: s2, resource: "tests/integration/test_delete_for_runs.py :: _upstream_reads and tests/integration/_lifecycle.py :: read_back", title: "Observed: read_back hung until the 600 s tool timeout; collecting alist first fixed it"}
---

# Upstream AsyncPostgresSaver alist holds its lock while yielding

## Symptom

A test run hangs until the 600 s tool timeout. The stuck call is an upstream `aget_delta_channel_history`
awaited inside an `async for` over `AsyncPostgresSaver.alist(...)`[^s2].

## What fails

- Awaiting `aget_delta_channel_history` (observed) from inside the loop body of an upstream `alist`.
  `alist` is still suspended in `async with self._cursor()`, which holds the saver's `asyncio.Lock`, so
  the nested call waits for a lock the outer loop never releases[^s1][^s2].
- Cause of the hang: observed, not separately traced. Other saver methods (for example `aget_tuple`)
  were not tested inside the loop, so they are not claimed here.

## What works

Collect the `alist` results into a list or dict first, then make the other saver calls outside the
loop. `_upstream_reads` does this and the test run completes[^s2]. Our `AsyncOpenPostgresCheckpointer`
has no saver-wide asyncio lock in `src/open_postgres_checkpointer/aio.py`, so the same helper works on it.

## Why

Upstream's `_cursor` acquires `self.lock` for the whole context, and `alist` yields from inside that
context[^s1]. A generator suspended at `yield` keeps the lock held, so any other saver method that needs
`_cursor` waits on it. Observed with version 3.2.0 only. Since 3.2.1 upstream takes the lock only when the saver is on
a single connection (`aio.py:430-433`); on a pool the suspended `alist` holds one pooled connection
instead, so the nested call needs a second one.

## Verify

- `tests/integration/test_delete_for_runs.py` :: `_upstream_reads`
