---
type: gotcha
title: jsonb changes large floats and equates 5 and 5.0
description: "Python float in Postgres jsonb: 1e16 returns as an int, -0.0 as 0.0, and DISTINCT or = treats 5 and 5.0 as equal and drops one, so values can come back changed."
tags: [serde, sql, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-27T20:00:20Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-27T20:00:20Z, commit: 6f0ea73f4d66}
sources:
  - {id: roundtrip, resource: "PostgreSQL 16, psycopg 3.3.10: json.dumps round trip of 30,000 random floats through jsonb, and SELECT DISTINCT over 5 and 5.0"}
---

# jsonb changes large floats and equates 5 and 5.0

## Symptom

A float read back from jsonb is another number or type: 1e16 comes back as an int, a large float mostly as an int not equal to it (a stored `1766812345678901248.0` comes back as `1766812345678901200`), and `-0.0` as `0.0`. `SELECT DISTINCT` over jsonb values gives one row for 5 and 5.0.

## What fails

Comparing the value written with the value read by `==`, or deduplicating jsonb values with `DISTINCT` or `=`. In Python `1 == True` and `5 == 5.0` as well.

## What works

- `DISTINCT ON (value::text)` keeps both 5 and 5.0.
- In Python compare with `repr()`.
- To predict what a float reads back as: `json.loads(f"{Decimal(repr(x or 0.0)):f}")`.

## Why

On PostgreSQL 16 with `json.dumps` and psycopg 3.3.10, that expression predicted the round trip of 30,000 random floats with 0 differences.[^roundtrip]

[^roundtrip]: The round-trip and `DISTINCT` runs described in the source.

## Verify

- none: behaviour of Postgres
