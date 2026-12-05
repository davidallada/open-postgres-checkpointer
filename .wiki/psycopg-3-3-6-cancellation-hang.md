---
type: gotcha
title: Task cancellation hangs on Python 3.11 with psycopg <3.3.6 (wait_for drops a race)
description: "Cancelling a task mid-query hangs on Python 3.11 with psycopg <3.3.6: wait_for drops a cancellation arriving as the socket becomes ready; keep psycopg >=3.3.6."
tags: [psycopg, concurrency, lifecycle, dependencies]
generated: {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:38Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:38Z, commit: db6537e999c3}
sources:
  - {id: s1, resource: pyproject.toml, title: "psycopg>=3.3.6 floor with cancellation rationale"}
---

# Task cancellation hangs on Python 3.11 with psycopg <3.3.6 (wait_for drops a race)

## Symptom

On Python 3.11 with psycopg <3.3.6, cancelling an async task awaiting a query can hang forever: the
cancel is requested, but the awaited task never observes `CancelledError`[^s1].

## What fails

- psycopg <3.3.6 waits on its socket through `asyncio.wait_for`; on 3.11 `wait_for` drops a
  cancellation that arrives as the socket becomes ready (fixed in 3.12's rewrite), so the cancelled
  task never observes its `CancelledError`[^s1].
- The integration run then idles to the job timeout. A stalled coroutine never appears in a thread
  dump, so only `pytest -v` names the test; keep `-v` and faulthandler on integration runs that cancel
  tasks.

## What works

psycopg >=3.3.6 waits on a bare future instead, so the cancellation is delivered[^s1]. This repository
declares `psycopg>=3.3.6` as a runtime and test dependency[^s1] — it only bites on 3.11, which the
supported window (3.11–3.14, ADR-0007) includes.

## Why

Cancelling a task that is inside a query relies on the cancellation reaching the coroutine awaiting
the socket. Python 3.11's `wait_for` had a race where a cancellation landing as the socket became
ready was swallowed; the task then continued and never saw `CancelledError`, so whoever awaited it
waited forever[^s1].

## Verify

- `pyproject.toml` :: `"psycopg[binary]>=3.3.6"`
