---
type: gotcha
title: Under durability exit a subgraph's parents root id matches no stored root checkpoint
description: "Matching a subgraph's metadata.parents[''] exactly against stored roots copies nothing under durability exit: that root is never stored. Take the first stored root with id >= it."
tags: [subgraphs, namespaces, lifecycle]
generated: {by: okf-wiki/unknown, at: 2026-12-07T17:08:41Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-07T17:08:41Z, commit: dcd79a0e56e3}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: "langgraph 1.2.24 langgraph/pregel/_loop.py, lines 1326, 1339-1343, 1466-1487, 1543-1553", title: exit-mode checkpoint storage and DeltaChannel stub}
  - {id: s2, resource: "langgraph 1.2.24 langgraph/pregel/_algo.py, lines 743-746", title: parents built at task prepare}
  - {id: s3, resource: "langgraph 1.2.24 langgraph/checkpoint/base/id.py, lines 90-98", title: time-ordered checkpoint ids}
  - {id: s4, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/22, title: "PR 22 fork probe, 2026-12-07"}
---

# Under durability exit a subgraph's parents root id matches no stored root checkpoint

## Symptom

Forking an exit-mode thread by matching each subgraph's `metadata.parents['']` exactly against
stored root checkpoint ids copied 0 of the source's child checkpoints; the forked thread's tests went
red (langgraph 1.2.24)[^s4].

## What fails

Under `durability="exit"` the subgraph's `metadata.parents['']` names a root checkpoint that is never
stored, so an exact match against stored root ids finds nothing[^s1][^s2]. The subgraph's run is the
first stored root checkpoint with id >= `parents['']`[^s3][^s4]. An exit-mode `DeltaChannel`
subgraph's first stub checkpoint (step -2, no parents) is reachable only through
`parent_checkpoint_id`[^s1].

A `checkpointer=True` subgraph also continues from its latest checkpoint after root time travel
(re-invoking an earlier root checkpoint with new input), so its parent chain can leave the root
branch[^s4].

## What works

In the probe, the ">= `parents['']`, first stored root" rule plus a `parent_checkpoint_id` walk made
the forked thread equal the source at the fork point. Of the four SQL variants probed (48 runs in
all), it was the only one green on every case[^s4].

## Why

Exit mode keeps fresh in-memory root checkpoints each step and stores only at exit[^s1]. `parents`
is built at task prepare from the in-memory id[^s2]. The stored root checkpoint reuses the last
in-memory id when exiting[^s1], so the stored id and the subgraph's parent id can differ. Checkpoint
ids are time-ordered within a process[^s3], which is why "first stored id >= parent" finds the run's
root. Cause of the id reuse at exit is read from source, not run-tested.

## Verify

- `src/open_postgres_checkpointer/ext/_sql.py` :: `FORK_THREAD_SQL`
