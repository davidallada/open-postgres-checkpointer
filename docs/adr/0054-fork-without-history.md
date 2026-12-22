# ADR-0054 — A fork without history keeps what `aprune` keeps

- **Status:** Proposed
- **Date:** 2026-12-21
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

`ext.afork_thread` ([ADR-0044](0044-ext-module.md)) copies the fork point's whole parent chain. A
caller that only wants to go on from a checkpoint pays for every older one, in rows and in time.
The fork point alone is not always enough to go on from: a `DeltaChannel` value is replayed from
older checkpoints, an interrupted subgraph call resumes from its own checkpoints, and a subgraph
compiled with `checkpointer=True` goes on from its latest one.

## Decision

`afork_thread(include_history=False)` copies the fork point and what a run going on from it reads,
by the rules `aprune(strategy="keep_latest")` already keeps by: each patch's full copy, the
`DeltaChannel` ancestors back to a snapshot, and the parent holding a pre-v4 checkpoint's pending
sends. Of the subgraph checkpoints it copies the latest one of each subgraph with a history of its
own, and those of the calls the fork point itself started. A copied checkpoint whose parent is not
copied has no parent. The default, `include_history=True`, sends the same statement as before.

## Alternatives considered

- **Copy the fork point's row and values only** — rejected: a `DeltaChannel` channel would read
  back empty and an interrupted subgraph would start over, with no error.
- **Refuse threads with a `DeltaChannel` or subgraphs** — rejected: those are the threads whose
  history costs the most to copy.
- **Tell callers to fork, then `aprune`** — rejected: it writes the whole history first, and a run
  could start on the fork before the prune.
- **Keep the parent id of a parent that was not copied** — rejected: it names a checkpoint the
  thread does not have. `aprune` clears it too.

## Consequences

- The fork's `aget_state_history` starts at the fork point. On a `DeltaChannel` thread it also
  lists the ancestors kept for replay; those read back their own stored values, but not
  necessarily their own `DeltaChannel` history, as after `aprune`.
- The two copy the same rows in different ways, SQL here and Python in `aprune`. A test compares a
  fork without history with a full fork pruned to its latest.

## References

- [ADR-0044](0044-ext-module.md); [issue #56](https://github.com/davidallada/open-postgres-checkpointer/issues/56)
