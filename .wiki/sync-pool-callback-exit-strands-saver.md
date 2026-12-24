---
type: gotcha
title: Pool callback exit strands the sync saver
description: SystemExit or KeyboardInterrupt in a psycopg_pool configure, reset or reconnect_failed callback ends the sync saver's loop, so later calls hang; wrap the callbacks to raise Exception.
tags: [psycopg, concurrency]
triggers:
  paths: [src/open_postgres_checkpointer/sync.py, src/open_postgres_checkpointer/_connection.py]
generated: {by: okf-wiki/unknown, at: 2026-12-24T20:38:05Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-24T20:38:05Z, commit: 02a030c354be}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/sync.py, title: "_contain_exits wraps the pool's configure, reset and reconnect_failed callbacks"}
  - {id: s2, resource: git show 84ce6f9, title: Keep an exit in a pool callback from ending the sync saver's loop}
  - {id: s3, resource: tests/integration/test_sync_hazards.py, title: test_an_exit_in_a_callback_of_the_pools_own_tasks_strands_no_call}
---

# Pool callback exit strands the sync saver

## Symptom

A `SystemExit` or `KeyboardInterrupt` raised inside a pool callback stops the sync saver's
background loop. Every later call of the sync saver then waits without returning.

## What fails

psycopg_pool 3.3.3 runs `configure`, `reset` and `reconnect_failed` in its worker
tasks and catches only `Exception` there, so a `BaseException` leaves the task and asyncio
re-raises it out of the loop. Without `_contain_exits`, the regression test
`test_an_exit_in_a_callback_of_the_pools_own_tasks_strands_no_call` hangs or fails
(commit 84ce6f9 records this).

## What works

`_contain_exits` (`src/open_postgres_checkpointer/sync.py`) wraps each of those
callbacks, once when the saver opens, so an exit becomes an `Exception` subclass. The pool then
logs it, discards the connection and retries. A call that gets no connection raises
`PoolTimeout` instead of waiting.

## Why

asyncio does not contain `SystemExit` or `KeyboardInterrupt` inside a task, and the
pool's worker only handles `Exception` (commit 84ce6f9 message).

## Verify

- `src/open_postgres_checkpointer/sync.py` :: `def _contain_exits`
