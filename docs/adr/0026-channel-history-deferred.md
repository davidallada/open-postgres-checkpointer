# ADR-0026 — History of one channel, deferred until measured

- **Status:** Superseded by ADR-0034
- **Date:** 2026-11-13
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

The channel-history read inspects how one channel's value changed across a thread's checkpoints. LangGraph's
`aget_state_history` already gives that, at the cost of loading every channel of every checkpoint.
Whether that cost matters on a long `DeltaChannel` thread had not been measured.

## Decision

We will defer the channel-history read and build it only if a measurement of `aget_state_history` on a long
`DeltaChannel` thread shows a cost.

## Alternatives considered

- **Build it now** — rejected: no measured cost to save.
- **Drop it** — not chosen: whether `aget_state_history` costs too much on long threads was the
  open question, and dropping it would have answered it without a measurement.

## Consequences

- Superseded by [ADR-0034](0034-channel-history-to-build.md), once the measurement was made.

## References

- [thread-listing.md §8.3](../design/thread-listing.md)
