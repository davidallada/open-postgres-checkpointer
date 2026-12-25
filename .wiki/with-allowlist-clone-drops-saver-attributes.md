---
type: gotcha
title: with_allowlist clone drops saver attributes set on the saver
description: "with_allowlist clone of a LangGraph saver: a count kept as a plain attribute loses updates made on the clone; keep it in a holder shared by reference, like _CodecState."
tags: [dependencies, concurrency]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:11:30Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-13T00:41:21Z, commit: a3947565ac70}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:11:30Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/65, title: PR 65 (open) keeps stats() counters in BaseCache and _CodecState}
  - {id: s2, resource: src/open_postgres_checkpointer/aio.py, title: "_CodecState docstring: shared across a saver and its with_allowlist() shallow clones"}
  - {id: s3, resource: tests/integration/test_saver_stats.py, title: test_an_allowlist_clone_counts_into_its_owners_stats}
  - {id: s4, resource: uv.lock, title: langgraph-checkpoint pinned at 4.4.1}
  - {id: s5, resource: langgraph/checkpoint/base/__init__.py of langgraph-checkpoint 4.4.1, title: "BaseCheckpointSaver.with_allowlist: returns self when the serializer does not change, else copy.copy(self); run on 2026-12-25"}
---

# with_allowlist clone drops saver attributes set on the saver

## Symptom

A count or flag kept as a plain attribute on the saver keeps its old value after a graph ran through a
`with_allowlist()` clone.

## What fails

Observed with `langgraph-checkpoint` 4.4.1: a saver subclass with a plain `count` and a list `holder`,
whose serializer has an explicit `allowed_msgpack_modules`. After one call on
`saver.with_allowlist([...])` that raises both, the saver's `count` is 0, the clone's is 1, and the shared
`holder` holds the new value[^s5].

With the default serializer nothing shows: `with_allowlist` then returns the saver itself, so a test of
this needs a serializer with an explicit list[^s5].

## What works

Keep saver-wide mutable state in a holder the clone shares by reference: `_CodecState`
(closing, patching switch, executor, stats counters) or `BaseCache`[^s1][^s2][^s3]. Each counter has one
writer thread, so none needs a lock.

## Why

`with_allowlist` makes its clone with `copy.copy(self)`: a number is copied, a holder object is
shared[^s4][^s5].

## Verify

- `src/open_postgres_checkpointer/aio.py` :: `_CodecState`
