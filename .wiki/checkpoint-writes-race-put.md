---
type: gotcha
title: Checkpoint writes race the put and carry no foreign key
description: "checkpoint_writes or aput_writes ordering: a write can land before or after its checkpoint's aput, so add no foreign key to checkpoints and never assume row N exists when its writes arrive."
tags: [concurrency, sql]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:05:53Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:01Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-23T19:15:48Z, commit: 600679e023c8}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:05:53Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: docs/design/s1-write-ordering.md, title: "Findings 1-2 and 6: aput_writes overlaps aput and lands on either side; 0 of 750 single-run runs reordered puts (measured, langgraph 1.2.20, langgraph-checkpoint 4.3.1, langgraph-checkpoint-postgres 3.2.0)"}
  - {id: s2, resource: src/open_postgres_checkpointer/_migrations.py, title: checkpoint_writes DDL has no REFERENCES clause}
  - {id: s3, resource: src/open_postgres_checkpointer/aio.py, title: aput_writes keys each row by the config's checkpoint_id and does not wait on the put}
---

# Checkpoint writes race the put and carry no foreign key

## Symptom

A patch, head or bookkeeping step that assumes checkpoint N's row exists when N's writes arrive
fails or misreads. A foreign key from `checkpoint_writes` to the checkpoints table would reject
legal writes[^s1].

## What fails

`aput_writes` is submitted without waiting for the put. A write for checkpoint N can commit before
N's `aput`, or after N+1's `aput`, under both `sync` and `async` durability[^s1].

## What works

Keep `checkpoint_writes` free of any foreign key to checkpoints, as the vendored DDL already is[^s2].
Handle a write whose checkpoint row is absent. Single runs need no per-thread gate: LangGraph chains
its puts and awaits each checkpoint's delta writes before the next put[^s1].

## Why

Writes are keyed by `checkpoint_id` alone, with no ordering against the put[^s3]. Two concurrent
runs on one thread are a different problem: their puts overlap and fork the thread, which needs the
second-writer fence, not a gate[^s1].

Some writes never get their checkpoint: [a run refused after its thread was deleted leaves
them](./stale-run-admitted-after-thread-delete.md).

## Verify

- `src/open_postgres_checkpointer/aio.py` :: `aput_writes`
