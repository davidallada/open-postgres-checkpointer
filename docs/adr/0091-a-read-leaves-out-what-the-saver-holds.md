# ADR-0091 — A read leaves out every full copy the saver holds

- **Status:** Accepted
- **Date:** 2026-12-25
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A saver keeps the bytes of each channel's latest full copy, to patch the next value against them. A run
starts with `get_tuple`, which names the copies it holds, and Postgres sends a patch's base without its
bytes when it is one of them. A value that is itself a full copy came with its bytes, held or not.

So a large value that never changes, such as a list of documents kept in the state, was read from disk, sent and
decompressed at the start of every run. With a document of 5 MB a turn read 1,486,160 bytes of stored values
on average, of which 420 were not the document (`measured`, Postgres 16, 20 turns of a chat with replies of
600 characters).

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

- With the 5 MB document a turn now reads those 420 bytes only.
- On an uncontended host (PostgreSQL 16), with the two versions and a copy of the old one in turns, 335 rounds: the p50
  of `get_tuple` on a chat of 8 turns fell from 22.7 to 2.8 ms with an unchanged value of 5 MB, from 5.6 to 1.8 ms with
  1 MB, from 2.2 to 1.6 ms with 100 KB and from 1.8 to 1.6 ms with 5 KB. The p95 fell from 40.6 to 7.1, 12.7 to 5.1,
  6.1 to 4.7 and 5.5 to 5.0 ms. Chats without such a value differ from before by up to 4 % at p50, the copy by up to
  3 % (`measured`).
- The four-arm runs are in the ledger (`9699ea4-uv-r1`, `077f9a5-uv-r1`). The bytes stored agree to 0.1 % on every arm
  and workload. Their times do not compare the two versions: upstream's own `put` took 1.1 to 3.6 times as long in the
  first run as in the second.
- **A plain string gains nothing.** Like upstream's saver, this one stores a `str`, `int`, `float` or `bool` in the
  checkpoint's own row, at any size, and a read needs that row. After 11 turns with an unchanged text of 5 MB the
  checkpoints took 160 MB, and each turn still read it. The same text in a list took 5 MB, and a turn read less than
  1 kB (`measured`). [ADR-0096](0096-a-long-text-is-a-value-of-its-own.md) changes this for a `str` of 1,024
  characters or more.
- What is stored does not change, nor does what a first read in a process, `list` or a delta history sends.
- Only a value the cache holds is left out: `base_cache_bytes` bounds it, and `base_cache_bytes=0` or
  `full_copies_only=True` turns it off.
- After `compact` or `rehydrate` rewrote a held value, the next read of the thread takes one more round trip, as
  before.
- `SaverStats.wire_skip_hits` counts these values too.
- A value now rests on its row's version and `xmin` alone, where a patch also has a checksum. Two different
  values can share both only if the database went back to an earlier state under a running saver, as after a
  failover that lost commits, and the same version was then written again. LangGraph's versions end in a random
  number.
