---
type: gotcha
title: Core-set disk looks bigger than upstream from half-empty heap pages
description: "core_set disk shows ours 1.02-1.15x upstream on small runs: concurrent pool connections leave half-empty heap pages; compare used bytes, not raw relation size."
tags: [benchmarks, concurrency]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:12:51Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-13T15:37:50Z, commit: 93b74ca3da85}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:33Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:08:26Z, commit: 7f70dac94e4e}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:12:51Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: benchmarks/README.md, title: "Disk cells: used bytes subtract free space; concurrent writers fill their own pages"}
  - {id: s2, resource: benchmarks/_greenfield.py, title: SIZE_SQL reads pg_freespace into free_bytes}
  - {id: s3, resource: benchmarks/_greenfield.py, title: emits used_bytes_above_empty_schema}
  - {id: s4, resource: "langgraph/checkpoint/postgres/aio.py (langgraph-checkpoint-postgres 3.2.1 and 3.3.0, around line 431)", title: "takes the saver lock only for a shared connection, not a pool"}
---

# Core-set disk looks bigger than upstream from half-empty heap pages

## Symptom

On core-set benchmark 2 (DeltaChannel graphs, small, uncontended host), our total bytes ran 1.02-1.15x upstream's (measured; ledger `2026-11-13-6548597-core12`, which is not in this checkout). After `VACUUM`, `checkpoint_blobs` (202 rows) had 48-113 KB free for ours against 7.6 KB for upstream.

## What fails

Comparing raw relation size (`pg_total_relation_size`, `heap_main`) counts free space in half-empty pages as stored data. Ours writes through several pool connections, and each Postgres backend keeps its own insertion page [^s1].

## What works

Compare used bytes: above-empty size minus free space, which `_greenfield.py` emits as `used_bytes_above_empty_schema` [^s3]. On the same run, column bytes were equal or smaller for ours. With a pool of 1, ours was 0.95-0.98x upstream (measured).

## Why

Up to langgraph-checkpoint-postgres 3.2.0, which was current at that run, upstream's saver took one lock around every call, on a pool too, so it used one connection at a time and one backend filled one page [^s3]. Since 3.2.1 it takes no lock on a pool [^s4]; inferred: its pages then spread as ours do. Ours spreads the same rows over more pages, and the harness now reads free space from `pg_freespace` in `SIZE_SQL` [^s2]. Inferred: the excess shrinks with many concurrent threads; confirm with a core-set run at one thread and at many.

## Verify

- `benchmarks/_greenfield.py` :: `SIZE_SQL`
