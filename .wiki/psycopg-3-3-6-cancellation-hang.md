---
type: gotcha
title: Task cancellation hangs on Python 3.11 with psycopg <3.3.6 (wait_for drops a race)
description: "Cancelling a task mid-query can hang on Python 3.11 with psycopg <3.3.6: asyncio.wait_for can drop a cancellation; keep psycopg >=3.3.6."
tags: [psycopg, concurrency, lifecycle, dependencies]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:38Z, commit: db6537e999c3}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: pyproject.toml, title: psycopg>=3.3.6 floor with cancellation rationale}
---

# Task cancellation hangs on Python 3.11 with psycopg <3.3.6 (wait_for drops a race)

## Symptom

On Python 3.11 with psycopg <3.3.6, cancelling an async task awaiting a query can hang forever: the
cancel is requested, but the awaited task never observes `CancelledError`[^s1].

## What fails

- psycopg <3.3.6 waits on its socket through `asyncio.wait_for`, which on Python 3.11 can drop a
  cancellation[^s1], so the cancelled task may never observe its `CancelledError`. Inferred: the drop
  happens when the cancel lands as the socket becomes ready; confirm with a mid-query cancel test on
  Python 3.11 under an older psycopg and under the pinned one.
- The integration run then idles to the job timeout. A stalled coroutine never appears in a thread
  dump, so only `pytest -v` names the test; keep `-v` and faulthandler on integration runs that cancel
  tasks.

## What works

psycopg >=3.3.6 is the floor that avoids this[^s1]. Inferred: that version waits on a bare future, so
the cancellation is delivered; confirm with the same mid-query cancel test on Python 3.11. This
repository declares `psycopg>=3.3.6` as a runtime and test dependency[^s1] — it only bites on 3.11,
which the supported window (3.11–3.14, ADR-0007) includes.

## Why

Cancelling a task that is inside a query relies on the cancellation reaching the coroutine awaiting
the socket. The pin comment records only that `wait_for` on Python 3.11 "can drop a cancellation"[^s1].
Inferred: the swallowed cancellation is the one landing as the socket becomes ready, so the task
continues and whoever awaited it waits forever.

## Verify

- `pyproject.toml` :: `"psycopg[binary]>=3.3.6"`
