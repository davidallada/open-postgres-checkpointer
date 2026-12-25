---
type: gotcha
title: Cold-pool benchmarks measure PUT_SQL planning, not execution
description: A put p50 that jumps when each run opens a fresh saver is Postgres planning PUT_SQL, not execution; run large_threads.py --warm beside the default to tell planning from steady state.
tags: [benchmarks, psycopg]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-14T15:21:40Z, commit: efc11c78ace8}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:33Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: benchmarks/large_threads.py, title: grow opens one saver per run unless --warm is passed}
  - {id: s2, resource: git show efc11c7, title: Add a warm mode to the large-thread benchmark (commit not in this clone; not re-checked)}
  - {id: s3, resource: git show 071182f, title: Fence/expiry merge where the DeltaChannel put p50 rose (commit not in this clone; not re-checked)}
---

# Cold-pool benchmarks measure PUT_SQL planning, not execution

## Symptom

On a dedicated-host bisect of `large_threads.py` (its commits are not in this clone, so the figures
below are not re-checked), the DeltaChannel put p50 rose from 2.4–2.9 ms to 3.1–4.3 ms after adding
fence/head-row logic[^s3]. Each run opened a fresh saver and pool[^s1].

## What fails

- psycopg prepares one statement per parameter-type combination. Four variants of `PUT_SQL` were
  seen, each under its own prepared name[^s1].
- Each variant is custom-planned five times per connection before Postgres caches a generic plan.
  Plan time was 0.65–0.86 ms per call at c802013 and 0.91–1.25 ms at f197dcc, with execution time
  about unchanged (`pg_stat_statements`, `track_planning`, measured)[^s3].
- `plan_cache_mode=force_generic_plan` does not help a cold connection, because each new connection
  plans on its first execution. It cut upstream's prepared INSERT plan time 0.95 → 0.14 ms but left
  ours near 1.2 ms (measured).

## What works

Run `large_threads.py --warm` beside the default; the `large` case in `benchmarks/run_all.py` runs
the warm mode. It holds one saver and pool for every run, so prepared statements and the base cache
stay warm[^s2]; the gap between the two modes is the planning cost. Which mode an acceptance bar is
judged on is a separate decision (ADR-0030).

## Why

Planning is paid once per connection per variant, so a short run on a fresh pool is dominated by
it. A warm run amortises it away[^s2]. Inferred: the production worker behaves the same way; confirm
by timing a worker's first puts on a fresh pool against its steady-state puts.

Other ways a benchmark reading misleads: host IO stalls can inflate put timings even on a warm
run ([dev-host-benchmarks-io-contended](./dev-host-benchmarks-io-contended.md)), and raw relation
size overstates disk ([core-set-disk-looks-bigger-half-empty-pages](./core-set-disk-looks-bigger-half-empty-pages.md)).

## Verify

- `benchmarks/large_threads.py` :: `grow`
