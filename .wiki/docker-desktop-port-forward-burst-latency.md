---
type: gotcha
title: Docker Desktop port adds client-side latency to burst results
description: Mac client timings through Docker Desktop's published port read 10-20 ms high on fast queries, and can rank them wrongly; compare server log_duration or run psql inside the container.
tags: [benchmarks, docker]
generated: {by: okf-wiki/unknown, at: 2026-12-25T14:37:12Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-25T14:37:12Z, commit: 9699ea4b6a07}
sources:
  - {id: s1, resource: "local timings on Docker Desktop with engine 29.10.2, macOS 27.2, PostgreSQL 18: a 700-row statement from the Mac vs server log_duration, and psql inside the container over TCP", title: Client timings through the published port exceed the server's own timing}
---

# Docker Desktop port adds client-side latency to burst results

## Symptom

A statement returning 700 rows took 12 to 25 ms per call from the Mac, while the server's own
`log_duration` logged 2.5 to 3.0 ms[^s1]. Seen on Docker Desktop with engine 29.10.2, macOS 27.2,
PostgreSQL 18[^s1].

## What fails

Client timings rank queries wrongly. A second statement returning the same 700 rows measured 4 to
5 ms from the Mac and 3.0 to 4.0 ms on the server[^s1]. The Mac said the first was slower; the server
said the second was[^s1].

## What works

Time on the server, or from a client inside the container. `psql` over TCP inside the container gave
2.2 to 2.5 ms for the first statement and 3.0 to 3.3 ms for the second, matching the server[^s1].
Use `log_duration` or `EXPLAIN ANALYZE` for the numbers you quote.

## Why

Observed: the gap disappears when the client runs inside the container, which does not use the
published port[^s1].
Inferred: the published port adds the time, and the extra is larger for rows that arrive in one
burst. Confirm by timing the same statement with `LIMIT` 10, 100 and 700 through the published port,
and checking whether the gap grows with the row count.

## Verify

- none: a property of the machine, not of the code
