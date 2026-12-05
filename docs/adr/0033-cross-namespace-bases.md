# ADR-0033 — Cross-namespace bases, deferred

- **Status:** Accepted
- **Date:** 2026-11-14
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Bases are keyed by thread, namespace, channel and version (write rule 5 in
[architecture.md §4](../architecture.md#4-write-path)). A subgraph's first values often repeat the
root namespace's, but with no base in their own namespace they are stored as full copies. On the
plain supervisor graph, patching them against the root's copy would cut disk from 0.57× to about
0.38× upstream's (`inferred` from benchmark 7's measured parts;
[core-set-results.md](../design/core-set-results.md)).

## Decision

We defer cross-namespace bases.

## Alternatives considered

- **Build it now** — rejected: it needs a storage change across reads, `prune`, `delete_for_runs`
  and `rehydrate`, and gains nothing on a `DeltaChannel` graph.

## Consequences

- Subgraph-heavy plain graphs store more than they could; the numbers are kept in
  [core-set-results.md](../design/core-set-results.md) for when this is reopened.

## References

- [core-set-results.md, benchmark 7](../design/core-set-results.md)
