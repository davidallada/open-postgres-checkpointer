# ADR-0069 — The configs of `aget_branches` carry the fence token

- **Status:** Proposed
- **Date:** 2026-12-23
- **Supersedes:** the point of [ADR-0063](0063-namespaces-and-branches.md) that the configs of
  both reads carry no fence token
- **Authors:** project maintainers

## Context

A branch picker starts a run from `Branch.config`. If the tip was deleted since the read, by `aprune`
or a sweep, the run finds no checkpoint there and starts from an empty state. Without a token nothing
refuses its first `put`, so the empty state becomes the thread's latest checkpoint. The configs of
`alist`, `alist_checkpoints` and `aget_checkpoint_at` carry the token, and such a run is refused.

## Decision

We will give `Branch.config` and `Branch.forked_from` the token `alist` gives the same checkpoint: in the
root namespace only, minted from the head generation that the statement reading the branches also reads.
`alist_namespaces` gives the config of the root namespace the same token, for the same reason. The rest of
ADR-0063 stands.

## Alternatives considered

- **Tell the caller to read the branch with `aget_tuple` first** — rejected: the failure is silent, so
  whoever skips the step never learns of it.

## Consequences

- A run from a branch whose tip is gone raises `ThreadConflictError`. It adds no checkpoint and leaves the
  thread's history and values alone. As with a config from `alist`, its nodes can run before the refusal
  arrives, and except with `durability="exit"` the pending writes it stored stay in `checkpoint_writes`,
  also under the id of a thread that was deleted.
- A run from a tip that still exists goes ahead, also when another run moved the thread on since: LangGraph
  reads the checkpoint first, and the run gets that read's token.
- A subgraph's branches have no token: only root checkpoints are fenced.

## References

- [ADR-0063](0063-namespaces-and-branches.md), [ADR-0061](0061-checkpoint-timeline.md),
  [ADR-0064](0064-checkpoint-at-a-time.md)
