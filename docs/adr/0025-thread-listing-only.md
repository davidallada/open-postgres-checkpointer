# ADR-0025 — Convenience reads: thread listing only

- **Status:** Superseded by ADR-0044
- **Date:** 2026-11-13
- **Supersedes:** ADR-0004
- **Authors:** project maintainers

## Context

The first feature set was sixteen features plus a sync saver. Among them were five convenience
reads beyond the saver contract — latest value of named channels (feature 11), messages of a thread
paged (12), history of one channel (13), which channels changed between two checkpoints (14),
latest checkpoint of many threads in one round trip (15) — and thread listing with a metadata
filter (16). They were planned as a read-only companion class beside the saver
([ADR-0004](0004-paged-messages.md) kept paged messages within that plan). A design spike looked at
what each read would cost and who would call it ([thread-listing.md §8](../design/thread-listing.md)).

## Decision

We will ship thread listing (feature 16) only. Features 11, 12, 14 and 15 are dropped, each
documented as a recipe on LangGraph's own API. Feature 13 is decided separately
([ADR-0026](0026-channel-history-deferred.md), then [ADR-0034](0034-channel-history-to-build.md)).
There is no companion class.

## Alternatives considered

- **Keep 11 and 12** — rejected: they cannot skip the `DeltaChannel` replay, need the graph, and
  would re-create `aget_state`'s live overlay, for a saving nobody measured.
- **Keep 14 and 15** — rejected: no caller.

## Consequences

- The public surface is the saver contract plus `alist_threads` / `list_threads`.
- Supersedes ADR-0004 and the earlier choice of a read-only companion class.

## References

- [thread-listing.md](../design/thread-listing.md), [design/README.md](../design/README.md)
