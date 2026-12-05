# ADR-0034 — History of one channel, to be built

- **Status:** Accepted
- **Date:** 2026-11-14
- **Supersedes:** ADR-0026
- **Authors:** project maintainers

## Context

[ADR-0026](0026-channel-history-deferred.md) deferred the channel-history read (reading how one channel changed
across a thread) until `aget_state_history` was measured on a long `DeltaChannel` thread. On a
5,000-step `DeltaChannel` thread, `aget_state_history` took 26–27 minutes and 1.6 GB on both
savers, against 18 s for `alist` over the same rows (`measured` before public release;
[core-set-results.md, benchmark 3](../design/core-set-results.md)). That meets ADR-0026's condition.

## Decision

We will build a history-of-one-channel read.

## Alternatives considered

- **Keep the recipe on `aget_state_history`** — rejected on the measurement above.

## Consequences

- It is not built yet; until it is, the recipe in
  [thread-listing.md §8.3](../design/thread-listing.md) applies.
- Its shape (a function beside `alist_threads`, as [ADR-0027](0027-listing-shape.md) shaped
  listing, or a method) is still to be decided.

## References

- [core-set-results.md](../design/core-set-results.md)
