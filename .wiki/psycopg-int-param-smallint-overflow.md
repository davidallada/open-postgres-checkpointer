---
type: gotcha
title: psycopg binds small ints as smallint, so SQL arithmetic overflows past 32,767
description: psycopg 3 binds a Python int that fits 16 bits as smallint, so i * %(threads)s overflows past 32,767 with smallint out of range; cast the parameter to bigint.
tags: [psycopg, sql, benchmarks]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-14T03:41:08Z, commit: fd6e9e11b639}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "bigint casts on bound integers, e.g. %(token_seq)s::bigint"}
  - {id: s2, resource: git show 9f3a874 (not in this clone), title: "Cast the listing fleet's sizes to bigint so 20,000 threads fit"}
  - {id: s3, resource: "psycopg 3.3.10 (uv.lock pin), psycopg/types/numeric.py", title: "IntDumper.upgrade: Int2Dumper for values in the 16-bit range"}
---

# psycopg binds small ints as smallint, so SQL arithmetic overflows past 32,767

## Symptom

The listing benchmark's fleet insert (since removed from the repo) passed at 1,000 threads and failed at 20,000 with
`psycopg.errors.NumericValueOutOfRange: smallint out of range` in `_FLEET_SQL`[^s2]. Every bound
value fit its own type; only the product overflowed.

## What fails

- psycopg 3 sends a Python int that fits 16 bits as `smallint`, so `%(threads)s` reaches Postgres
  as a 2-byte value[^s2]. Checked in psycopg 3.3.10: `IntDumper.upgrade` returns `Int2Dumper`
  for values in the 16-bit range[^s3].
- `i * %(threads)s + t` then multiplies in `smallint` and raises once the product passes 32,767.
  With per-thread counts of tens, 1,000 threads stays under the limit; 20,000 does not[^s2].

## What works

Cast each bound integer where it enters arithmetic or a `generate_series`. The current code does
this, for example `%(token_seq)s::bigint` in `_sql.py`[^s1]. Commit 9f3a874 did it for the removed
benchmark's `%(threads)s`, `%(per)s` and `%(hot)s` parameters[^s2]; that commit is not in this
clone, so its smoke test is unconfirmed here. Check that every new size parameter in a
`generate_series` or multiplication carries the cast.

## Why

The overflow is in the server's `smallint` arithmetic, not in the data. A cast on the parameter moves
the arithmetic to `bigint` before the multiplication runs[^s1].

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `%(token_seq)s::bigint`
