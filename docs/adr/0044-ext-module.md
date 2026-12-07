# ADR-0044 — Opt-in `ext` submodule for extended operations

- **Status:** Accepted
- **Date:** 2026-12-07
- **Supersedes:** ADR-0025
- **Authors:** project maintainers

## Context

[ADR-0025](0025-thread-listing-only.md) dropped convenience reads beyond `alist_threads` to keep
the saver focused on the `BaseCheckpointSaver` contract and avoid shipping a companion class or
adding a `langgraph` runtime dependency. Since then, [ADR-0034](0034-channel-history-to-build.md)
accepted building a history-of-one-channel read, and several high-value operations that require
zero schema or index changes on our existing tables have emerged: batch latest-checkpoint reads,
targeted channel reads, checkpoint-level thread forking, channel history, and portable thread
export/import.

Adding these as methods on `AsyncOpenPostgresCheckpointer` / `OpenPostgresCheckpointer` would widen
the saver beyond `BaseCheckpointSaver` and risk colliding with future upstream kwargs. Splitting
them into a separate PyPI package would force freezing an internal SPI across `_patch`, `_sql`, and
`OPC_HEAD` or releasing lockstep packages on every internal change.

## Decision

We will ship extended operations in an opt-in submodule, `open_postgres_checkpointer.ext`, as
standalone async and sync functions taking the saver (following [ADR-0027](0027-listing-shape.md)).
`AsyncOpenPostgresCheckpointer` and `OpenPostgresCheckpointer` stay strictly on the
`BaseCheckpointSaver` contract (plus lifecycle/expiry helpers already shipped in 1.0.0), and
`open_postgres_checkpointer.ext` is not re-exported from the top-level package.

## Alternatives considered

- **Methods on the saver / saver subclasses** — rejected: widens the `BaseCheckpointSaver` surface,
  risks upstream signature collisions, and complicates `OpenPostgresCheckpointer` and
  `with_allowlist()` cloning.
- **Companion wrapper class** — rejected: adds stateful boilerplate when operations are stateless
  functions over an existing saver instance.
- **Separate PyPI distribution** — rejected for now: extended operations depend tightly on
  `_patch.Stored`, `_on_codec_thread`, `opc_blob_patch`, and `opc_thread_head`; keeping them in the
  same package avoids version skew while staying zero-cost to core callers via lazy imports.

## Consequences

- Core users who import only `open_postgres_checkpointer` pay zero import time, zero dependency
  weight, and zero schema/index overhead.
- Extended operations require no new runtime dependencies (`ChannelProtocol` for optional
  `DeltaChannel` replay already lives in `langgraph-checkpoint`).
- Supersedes [ADR-0025](0025-thread-listing-only.md): its features 11 (latest value of named
  channels, as `aget_channel_values`) and 15 (latest checkpoint of many threads, as
  `aget_latest_tuples`) now ship. Features 12 (messages of a thread, paged) and 14 (channels
  changed between two checkpoints) stay unshipped, each a recipe on LangGraph's own API, for the
  reasons ADR-0025 gave. Top-level `alist_threads` / `list_threads` remain exported as shipped in
  1.0.0.
- Any future `ext` operation that requires additional indexes or tables must use an opt-in
  migration step rather than adding write amplification to core `setup()`.

## References

- [ADR-0025](0025-thread-listing-only.md), [ADR-0027](0027-listing-shape.md), [ADR-0034](0034-channel-history-to-build.md)
