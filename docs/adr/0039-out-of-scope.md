# ADR-0039 — Out of scope: element decomposition, projection, run leases, relay, blob cache

- **Status:** Accepted
- **Date:** 2026-11-11
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

The design review produced about twenty ideas ([design/README.md](../design/README.md)). Several are
other storage models or features beyond a checkpointer's contract.

## Decision

These are out of scope: element decomposition (storing list elements as separate rows), a
projection of message content into SQL, run leases, a Redis relay, and a general cache of stored
values.

## Alternatives considered

- **Element decomposition** — out: patch storage targets the same growth problem with far less
  machinery.
- **Projection, run leases, Redis relay** — out: they are features above the
  `BaseCheckpointSaver` contract, each with its own storage and failure modes.
- **A blob cache** — out: a knob needs a measured winner; the base cache that patching needs is the
  narrow form that earned its place ([ADR-0032](0032-base-cache-default.md)).

## Consequences

- Nothing can filter on message content in SQL; values stay opaque bytes.

## References

- [design/README.md](../design/README.md)
