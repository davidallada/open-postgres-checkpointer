---
type: decision
title: Compatibility is one-way; reads are functions that take the saver, not saver methods
description: "Upstream cannot read our rows, loudly; rollback is rehydrate. The saver has no companion class: reads are functions taking it, alist_threads in core and more in the ext module."
tags: [compatibility, design]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-14T02:12:01Z, commit: 78f0d9ed0a1b}
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-14T02:12:09Z, commit: 78f0d9ed0a1b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:29Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:40Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:09:29Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: docs/compatibility.md, title: The compatibility promise; ADR-0025 and ADR-0037}
  - {id: s3, resource: docs/design/benchmark-results.md, title: "Patch storage's measured saving; the file is absent at 7f70dac, so its figures are unconfirmed"}
  - {id: s4, resource: docs/design/thread-listing.md, title: "Thread listing design note: why other convenience reads were dropped or deferred"}
  - {id: s5, resource: docs/adr/0044-ext-module.md, title: "ADR-0044: extended operations as functions beside the saver; no companion wrapper class"}
---

# Compatibility is one-way; reads are functions that take the saver

## Decision

- **One-way compatibility**[^s1]. The saver reads every row upstream's saver wrote, so adopting it
  needs no data migration. Upstream cannot read what it writes, and that failure must be loud.
  Rollback is a resumable `rehydrate` command, not an import change; mind its
  [migration-role trap](./rehydrate-wait-misses-other-role-backends.md).
- **Patch storage is on by default** (2026-11-12)[^s1].
- **Convenience reads are functions that take the saver**, never saver methods or a companion class
  (2026-11-13, ADR-0025; widened 2026-12-07 by ADR-0044)[^s1][^s4][^s5]. Thread listing is the core
  module-level `alist_threads(saver, *, filter, before, limit)`. The opt-in
  `open_postgres_checkpointer.ext` module adds more of the same kind: `aget_channel_values`,
  `aget_latest_tuples`, `afork_thread`, `aget_channel_history` and others. Paged messages and changed
  channels stay unshipped; each is a documented recipe on `aget_state` or `aget_tuple`. This supersedes
  the 2026-11-09 companion class.

## Why

The earlier two-way rule let upstream's saver read and write the same database, so
rollback was an import change. It also capped the disk saving at upstream's own: a saver writing
only upstream's rows ties upstream on bytes[^s1]. Patch storage measured 4.6 MB against upstream's
33.0 MB on a 400-step thread in an earlier run[^s3] (not re-checked here), and it needs rows upstream cannot read, so two-way was given up on
purpose for `rehydrate`[^s1]. The saver's class surface stays identical to upstream's contract, which
users subclass or wrap, so listing is a function beside it.

ADR-0025 cut the other reads: they re-do `aget_state`, cannot skip the `DeltaChannel` replay, and
would re-create its overlay of pending writes, for an unmeasured saving[^s4]. ADR-0044 ships some of
them as functions beside the saver, which keeps its class surface unchanged[^s5].

## Rejected alternatives

- **Two-way compatibility (approach A alone).** Ties upstream on disk; kept only as `full_copies_only=True` for rolling deploys, not as the default[^s1].
- **New convenience methods on the saver.** Changes the class surface.
- **A read-only companion class for six reads** (2026-11-09). Five of them duplicated `aget_state`
  or had no caller[^s4].
- **Filtering on message content in SQL.** Values are opaque bytes under the contract; that needs a
  projection, which ADR-0039 leaves out[^s1].

## Revisit when

A measurement shows a real cost in `aget_state_history` on a long `DeltaChannel` thread (then a
function in `ext`, not a saver method); a caller asks for a read still unshipped (paged messages,
changed channels); thread listing's index fails its write-cost bar (listing then reads head rows).

## Verify

- `docs/compatibility.md` :: `saver is given up on purpose`
- `docs/compatibility.md` :: `**Roll back with a command.**`
- `docs/adr/0044-ext-module.md` :: `is not re-exported from the top-level package`
- `src/open_postgres_checkpointer/listing.py` :: `async def alist_threads(`
