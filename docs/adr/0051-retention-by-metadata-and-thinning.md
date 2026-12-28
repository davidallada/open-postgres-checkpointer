# ADR-0051 — Retention by metadata filter, and thinning idle threads

- **Status:** Accepted (one point later amended: a column holds a thread's own period, by
  [ADR-0106](0106-a-thread-with-its-own-expiry-period.md))
- **Date:** 2026-12-21
- **Supersedes:** _none_ (extends [ADR-0019](0019-expiry-model.md))
- **Authors:** project maintainers

## Context

[ADR-0019](0019-expiry-model.md) gave expiry one rule, idle time on the database clock, and left
per-tenant retention out until it was needed. The roadmap
([#56](https://github.com/davidallada/open-postgres-checkpointer/issues/56)) asks for three things
on top: a retention period per tenant, the ids of the threads a sweep deleted, and a sweep that
thins an idle thread instead of deleting it.

Threads already carry their tenant: LangGraph copies a run's config `metadata` into each
checkpoint, and `alist_threads` filters on it.

A thinned thread stays idle. A thinning sweep that picks the longest idle threads first, as
`asweep_expired` does, would pick the same threads on every call. It cannot refresh the thread's
touch time to avoid that, because `asweep_expired` would then never delete the thread.

## Decision

- `asweep_expired` takes an optional `filter` on the metadata of a thread's latest root
  checkpoint, matched as `alist_threads` matches it. The application runs one sweep per tenant,
  each with its own `idle_for`. Without `filter`, the statement sent is the same as before.
- `SweepReport` gains `thread_ids`, the threads swept. It takes no part in equality, so code that
  compares a report's counts keeps working.
- `ext.asweep_thin` prunes idle threads with `aprune(keep_last=N)`. It goes through them in
  `thread_id` order from a cursor the caller passes back, as `compact` does, and picks only
  threads with more than `keep_last` checkpoints in some namespace. It never writes a head row.

There is still no `expires_at` column and no schema change.

## Alternatives considered

- **An `expires_at` or a retention class per thread, in `opc_thread_head`** — rejected: a
  migration and a column every root `put` carries, for what metadata already says.
- **A mapping of tenant to `idle_for` in one call** — rejected: one call per tenant does the same,
  and leaves how tenants are found and ordered to the application.
- **A mark on a thinned thread, so no pass looks at it again** — rejected: a migration and a write
  to the head row, to save a count over the thread's few remaining checkpoints.
- **Thinning as a mode of `asweep_expired`** — rejected: it needs a cursor and never deletes a
  thread, so half its arguments and its report would mean something else.

## Consequences

- A filtered sweep reads the latest root checkpoint of each idle thread, longest idle first, until
  it has `max_threads` that match: one primary-key probe each, and every idle thread when few
  match. An unfiltered sweep costs what it did.
- A tenant that must be kept longer than the rest needs every other sweep to be filtered too: a
  sweep without `filter` takes every idle thread.
- A thread whose latest checkpoint lacks the key is never matched, so the application must pass it
  on every run.
- A thinned thread that keeps more than `keep_last` checkpoints, for its runs or its
  `DeltaChannel` history, is pruned again by every pass and loses nothing.

## References

- [ADR-0019](0019-expiry-model.md), [ADR-0044](0044-ext-module.md), [ADR-0050](0050-in-place-compaction.md)
- `src/open_postgres_checkpointer/ext/retention.py`, `_sweep_candidates_sql` in
  `src/open_postgres_checkpointer/_sql.py`
