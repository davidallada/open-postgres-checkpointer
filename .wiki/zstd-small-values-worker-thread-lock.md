---
type: gotcha
title: Decompress small zstd values on the loop, not the codec thread
description: Codec-thread zstd decompression of many small DeltaChannel writes slows turns; decompress them on the loop in _inflate_small_writes before the hop and keep deserializing on the thread.
tags: [concurrency, serde]
generated: {by: okf-wiki/unknown, at: 2026-12-23T23:51:07Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-23T23:51:07Z, commit: ba61f92ca660}
  - {by: okf-wiki/unknown, at: 2026-12-24T00:13:24Z, commit: c831982846f9}
  - {by: okf-wiki/unknown, at: 2026-12-24T00:23:54Z, commit: 7e81e2f5b9b1}
sources:
  - {id: s1, resource: docs/design/delta-concurrency-cost.md, title: "Why the codec thread costs so much: 58 small writes, switches per turn; Two ways: plain storage and decode on the loop"}
  - {id: s2, resource: src/open_postgres_checkpointer/aio.py, title: "_inflate_small_writes docstring: zstd gives up the interpreter lock per value"}
  - {id: s3, resource: src/open_postgres_checkpointer/aio.py, title: _INLINE_WRITES_BYTES is 64 KiB}
---

# Decompress small zstd values on the loop, not the codec thread

## Symptom

On a `DeltaChannel` graph at 8 concurrent threads, a history read decompresses about 58 pending
writes of 397 to 765 bytes on the codec thread[^s1]. Turns ran at 0.93x upstream 3.3.0, with 77
voluntary context switches per turn against upstream's 27[^s1].

## What fails

Decompressing the small writes inside a codec-thread job costs turns and adds switches[^s1]. Inferred: the extra switches are the interpreter lock being handed
back and forth between the codec thread and the event loop. Confirm by counting lock hand-offs with
the decompression on the thread and then on the loop.

## What works

`_inflate_small_writes` runs on the event loop and decompresses a history's pending writes in place,
up to `_INLINE_WRITES_BYTES` (64 KiB) in total; the rest stay for the codec thread[^s2][^s3]. In
interleaved runs this took turns to 1.00x upstream, with event-loop lag p99 unchanged at about 36 ms.
Deserializing stays on the thread: moving it to the loop too raised lag p99 to about 50 ms.

The other option is `PatchConfig(min_compress_bytes=1024)`, which stores small values plain at about
7 % more disk[^s1]. That is a product decision, not a code change.

## Why

`_inflate_small_writes` documents the reason: zstd gives up the interpreter lock at every value, so a
codec-thread job of many small values has to win it back from the event loop each time[^s2]. ADR-0075
records the decision and the runs; the design note shows loop lag p99 rising to 49 ms when the
deserializing moves to the loop as well[^s1].

## Verify

- `src/open_postgres_checkpointer/aio.py` :: `_inflate_small_writes`
