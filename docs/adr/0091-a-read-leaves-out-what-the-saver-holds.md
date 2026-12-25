# ADR-0091 — A read leaves out every full copy the saver holds

- **Status:** Proposed
- **Date:** 2026-12-25
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A saver keeps the bytes of each channel's latest full copy, to patch the next value against them. A run
starts with `get_tuple`, which names the copies it holds, and Postgres sends a patch's base without its
bytes when it is one of them. A value that is itself a full copy came with its bytes, held or not.

So a large value that never changes, such as a document kept in the state, was read from disk, sent and
decompressed at the start of every run. With a document of 5 MB each turn read 1,486,160 bytes of stored
values, of which 420 were new (`measured`, Postgres 16, a chat of 20 turns, 600 characters a reply).

The bytes were sent because only a patch could show that a held copy is out of date, by its checksum.
[ADR-0080](0080-a-patch-names-the-row-it-was-made-against.md) has since given each held copy the `xmin` of its row, which
every read compares.

## Decision

`GET_LATEST_SKIP_SQL` and `GET_BY_ID_SKIP_SQL` send no bytes for any row whose channel and version the
saver holds. The row still comes, with its type and `xmin`. The saver uses the bytes it holds when the
`xmin` is the held one. Otherwise it drops its copies of that thread and namespace and reads again in full, as
before.

## Alternatives considered

- **Compare a hash of the value** — rejected: Postgres would read the whole value to compute it.
- **Keep the decoded object, not its bytes** — rejected: a node may change the object it is given, and the next
  run would see that.
- **The same for `ext`'s reads of single channels** — not done: their statement returns no `xmin`. They leave out
  a patch's base, as before.

## Consequences

- With the 5 MB document each turn now reads 420 bytes of stored values. @@BENCH@@
- What is stored does not change, nor does what a first read in a process, `list` or a delta history sends.
- Only a value the cache holds is left out: `base_cache_bytes` bounds it, and `base_cache_bytes=0` or
  `full_copies_only=True` turns it off.
- After `compact` or `rehydrate` rewrote a held value, the next read of the thread takes one more round trip.
  Before, only one with a patch on the rewritten row did.
- `SaverStats.wire_skip_hits` counts these values too.
- A value now rests on its row's version and `xmin` alone, where a patch also has a checksum. Two different
  values can share both only if the database went back to an earlier state under a running saver, as after a
  failover that lost commits, and the same version was then written again. LangGraph's versions end in a random
  number.
