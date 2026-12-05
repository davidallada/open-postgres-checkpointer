---
type: gotcha
title: aput fails on a parent value under 8 bytes when fetching a base
description: aput raises 'Zstandard dictionary content too short' on a parent value under 8 bytes; fetched bases need the 256-byte floor too, checked in Python on full_len, since zstd refuses short prefixes.
tags: [serde, sql]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:31:00Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:00Z, commit: 64a390cebd3b}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_patch.py, title: MIN_COMPRESS_BYTES floor and BaseCache.put comment about zstd refusing short prefixes}
  - {id: s2, resource: src/open_postgres_checkpointer/aio.py, title: _fetch_and_encode_missing applies the floor to fetched bases via full_len}
  - {id: s3, resource: git show 629fb93, title: Never patch against a fetched base under 256 bytes}
---

# aput fails on a parent value under 8 bytes when fetching a base

## Symptom

`aput` raises `ValueError: Zstandard dictionary content too short` when a channel's parent value is
tiny, for example an empty list on the `tasks` channel of a `Send` fan-out with many packets[^s2].

## What fails

`zstd.ZstdDict` refuses a raw prefix under 8 bytes[^s1]. A base fetched from the parent row was
built into a dictionary with no lower bound, while bases kept after an `aput` or a read already had
one. So a tiny fetched base reached `make_patch` when the writer held no base of its own.

## What works

Fetched bases obey the same `MIN_COMPRESS_BYTES` (256) floor as held bases[^s2][^s3]. The check runs
in Python against `_patch.full_len`, the serde byte count, not in SQL: `octet_length(blob)` is the
stored size, which compression can shrink below the serde size.

## Why

A patch on a base this small would not be kept anyway: a zstd frame costs more than it saves below
256 bytes[^s1]. Filtering in SQL would have to read the compressed size, which is the wrong number.

## Verify

- `src/open_postgres_checkpointer/_patch.py` :: `MIN_COMPRESS_BYTES`
- `src/open_postgres_checkpointer/aio.py` :: `_fetch_and_encode_missing`
