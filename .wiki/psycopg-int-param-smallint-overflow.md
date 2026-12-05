---
type: gotcha
title: psycopg binds small ints as smallint, so SQL arithmetic overflows past 32,767
description: psycopg 3 binds a Python int that fits 16 bits as smallint, so i * %(threads)s overflows past 32,767 with smallint out of range; cast the parameter to bigint.
tags: [psycopg, sql, benchmarks]
generated: {by: okf-wiki/unknown, at: 2026-11-14T03:41:08Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-14T03:41:08Z, commit: fd6e9e11b639}
sources:
  - {id: s1, resource: benchmarks/s6_list_index.py, title: _FLEET_SQL and _HOT_SQL with the ::bigint casts}
  - {id: s2, resource: git show 9f3a874, title: "Cast the listing fleet's sizes to bigint so 20,000 threads fit"}
---

# psycopg binds small ints as smallint, so SQL arithmetic overflows past 32,767

## Symptom

The listing benchmark's fleet insert passed at 1,000 threads and failed at 20,000 with
`psycopg.errors.NumericValueOutOfRange: smallint out of range` in `_FLEET_SQL`[^s2]. Every bound
value fit its own type; only the product overflowed.

## What fails

- psycopg 3 sends a Python int that fits 16 bits as `smallint`, so `%(threads)s` reaches Postgres
  as a 2-byte value[^s2].
- `i * %(threads)s + t` then multiplies in `smallint` and raises once the product passes 32,767.
  With per-thread counts of tens, 1,000 threads stays under the limit; 20,000 does not[^s2].

## What works

Cast each bound size where it is used: `%(threads)s::bigint`, `%(per)s::bigint`, `%(hot)s::bigint`.
Commit 9f3a874 did this for every fleet and hot-thread statement and smoke-tested a 40,000-thread
run[^s2]. Check that every new size parameter in a `generate_series` or multiplication carries the
cast.

## Why

The overflow is in the server's `smallint` arithmetic, not in the data. A cast on the parameter moves
the arithmetic to `bigint` before the multiplication runs[^s1].

## Verify

- `benchmarks/s6_list_index.py` :: `%(threads)s::bigint`
