---
type: gotcha
title: A DeltaChannel can hold another branch's writes after a plain-channel branch
description: A fuzz oracle reports a DeltaChannel field of 'first second ' not 'second '; LangGraph's history walk does this with any saver, so check upstream before calling it a bug.
tags: [lifecycle, testing]
triggers:
  paths: [tests/integration/*delta*]
generated: {by: okf-wiki/unknown, at: 2026-12-25T20:23:01Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-25T20:23:01Z, commit: b8e04e16731f}
sources:
  - {id: s1, resource: pyproject.toml, title: langgraph-checkpoint-postgres pinned to 3.3.0 in the test group}
  - {id: s2, resource: uv.lock, title: langgraph 1.3.4 locked}
  - {id: s3, resource: uncommitted reproduction of 2026-12-25 with langgraph 1.3.4 and langgraph-checkpoint-postgres 3.3.0; not committed, title: "three-turn branch repro on this saver, upstream 3.3.0 and InMemorySaver"}
---

# A DeltaChannel can hold another branch's writes after a plain-channel branch

## Symptom

A fuzz oracle that switches a field between the `DeltaChannel` graph and a plain-reducer graph on one
thread reports a bug. The state is `"first second "`, not `"second "`. Seen with langgraph 1.3.4 and
langgraph-checkpoint-postgres 3.3.0[^s1][^s2][^s3]. The reproduction is not committed.

## What fails

- Observed: a turn of the `DeltaChannel` graph writes `"first "`. The same graph with a plain reducer
  channel then runs with input `None` from the checkpoint before that write, and writes nothing to the
  field. A further `DeltaChannel` turn writes `"second "`. The state is `"first second "`[^s3].
- Observed: the same happens with this saver, with upstream's saver at 3.3.0 and with LangGraph's
  `InMemorySaver`[^s3]. It is LangGraph's behaviour, not this saver's.

## What works

- Observed: when the `DeltaChannel` graph itself starts that branch, the state is `"second "`, with this
  saver and with upstream's 3.3.0[^s3].
- Before reporting such a difference as a bug of this saver, run the same steps on upstream's saver or
  `InMemorySaver`.
- In a fuzz test, do not start a branch with the plain graph from a checkpoint that has pending writes
  of the field.

## Why

- Observed in the stored rows of one wrong run: the first branch's write is stored with the older
  checkpoint, which is an ancestor of both branches. The second branch's checkpoints have no version for
  the channel until the `DeltaChannel` graph runs again[^s3].
- Inferred: the history walk collects every write of the channel stored with an ancestor checkpoint,
  whichever branch it belongs to, and a plain graph leaves nothing in its fork that ends the walk.
  Confirm by tracing the walk over the stored rows of that run and listing which write rows it visits.

## Verify

- `pyproject.toml` :: `"langgraph-checkpoint-postgres==3.3.0"`
