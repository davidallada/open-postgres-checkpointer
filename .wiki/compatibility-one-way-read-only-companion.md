---
type: decision
title: Compatibility is one-way (adopt in place, roll back by rehydrate); convenience reads cut to thread listing, a function taking the saver
description: "Upstream cannot read our rows, loudly; rollback is rehydrate, not an import. No companion class: only alist_threads(saver), since the other reads re-do aget_state for no measured gain."
tags: [compatibility, design]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:45:40Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:31:45Z, commit: db6537e999c3}
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-14T02:12:01Z, commit: 78f0d9ed0a1b}
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-14T02:12:09Z, commit: 78f0d9ed0a1b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:29Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:40Z, commit: c10cfc9e06e1}
sources:
  - {id: s1, resource: docs/compatibility.md, title: The compatibility promise; ADR-0025 and ADR-0037}
  - {id: s3, resource: docs/design/benchmark-results.md, title: Why the two-way rule was given up — patch storage's measured saving}
  - {id: s4, resource: docs/design/s6-thread-listing.md, title: "Thread listing design note: why other convenience reads were dropped or deferred"}
---

# Compatibility is one-way; convenience reads cut to thread listing

## Decision

- **One-way compatibility**[^s1]. The saver reads every row upstream's saver wrote, so adopting it
  needs no data migration. Upstream cannot read what it writes, and that failure must be loud.
  Rollback is a resumable `rehydrate` command, not an import change; mind its
  [migration-role trap](./rehydrate-wait-misses-other-role-backends.md).
- **Patch storage is on by default** (2026-11-12)[^s1].
- **Convenience reads: thread listing only** (2026-11-13, ADR-0025 to ADR-0029)[^s1][^s4].
  It is the module-level `alist_threads(saver, *, filter, before, limit)`, not a saver method or
  companion class. Latest channel values, paged messages, changed channels and many-thread checkpoints
  are documented recipes on `aget_state` or `aget_tuple`. This supersedes the 2026-11-09 companion class.

## Why

The earlier two-way rule let upstream's saver read and write the same database, so
rollback was an import change. It also capped the disk saving at upstream's own: a saver writing
only upstream's rows ties upstream on bytes[^s1]. Patch storage measured 4.6 MB against upstream's
33.0 MB on a 400-step thread[^s3], and it needs rows upstream cannot read, so two-way was given up on
purpose for `rehydrate`[^s1]. The saver's class surface stays identical to upstream's contract, which
users subclass or wrap, so listing is a function beside it.

The other reads re-do `aget_state`, cannot skip the `DeltaChannel` replay, and would re-create its
overlay of pending writes, for an unmeasured saving; two had no caller[^s4].

## Rejected alternatives

- **Two-way compatibility (approach A alone).** Ties upstream on disk; kept only as `full_copies_only=True` for rolling deploys, not as the default[^s1].
- **New convenience methods on the saver.** Changes the class surface.
- **A read-only companion class for six reads** (2026-11-09). Five of them duplicated `aget_state`
  or had no caller[^s4].
- **Filtering on message content in SQL.** Values are opaque bytes under the contract; that needs a
  projection, which ADR-0039 leaves out[^s1].

## Revisit when

A measurement shows a real cost in `aget_state_history` on a long `DeltaChannel` thread (feature
13 is then built); a caller asks for a dropped read; thread listing's index fails its write-cost bar
(listing then reads head rows).

## Verify

- `docs/compatibility.md` :: `saver is given up on purpose`
- `docs/compatibility.md` :: `**Roll back with a command.**`
- `docs/adr/0025-thread-listing-only.md` :: `We will ship thread listing (feature 16) only.`
- `docs/design/s6-thread-listing.md` :: `async def alist_threads(`
