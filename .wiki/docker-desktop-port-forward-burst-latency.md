---
type: gotcha
title: Docker Desktop port adds ~17 ms to answers of 8 KB or more
description: Docker Desktop's published port (and host.docker.internal) adds ~17 ms to any answer of 8 KB or more, so benchmarks rank versions wrongly; connect to the container IP or compare server log_duration.
tags: [benchmarks, docker]
triggers:
  commands: [just bench-case, just bench-ab, benchmarks/run_all.py]
generated: {by: okf-wiki/unknown, at: 2026-12-27T01:21:35Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-25T14:37:12Z, commit: 9699ea4b6a07}
  - {by: okf-wiki/unknown, at: 2026-12-27T01:21:24Z, commit: feea5f1db87f}
  - {by: okf-wiki/unknown, at: 2026-12-27T01:21:35Z, commit: feea5f1db87f}
sources:
  - {id: s1, resource: "local timings on Docker Desktop with engine 29.10.2, macOS 27.2, PostgreSQL 18: a 700-row statement from the Mac vs server log_duration, and psql inside the container over TCP", title: Client timings through the published port exceed the server's own timing}
  - {id: s2, resource: "Docker Desktop 4.103.0 (249122), engine 29.10.2, macOS: psycopg 3 SELECT of n random bytes, 40 samples per size, dev container to testcontainers postgres:16, via host.docker.internal and via the container bridge IP", title: "Step of about 17 ms above 8 KB through the published port, none on the bridge IP"}
  - {id: s3, resource: "old-versus-new saver benchmark: aget_tuple on a growing chat, cProfile of the slow run", title: Benchmark ranking flipped between runs under the published port}
---

# Docker Desktop port adds ~17 ms to answers of 8 KB or more

## Symptom

Client timings through Docker Desktop's published port, and through `host.docker.internal:<mapped port>`,
read about 17 ms high once an answer reaches 8 KB. Seen on Docker Desktop 4.103.0 (engine 29.10.2, macOS)[^s2].
A 700-row statement took 12 to 25 ms per call from a Mac, while the server's own `log_duration`
logged 2.5 to 3.0 ms (Docker Desktop, engine 29.10.2, macOS 27.2, PostgreSQL 18)[^s1].

Measured with one `SELECT` of n random bytes, 40 samples per size, psycopg 3 from the dev container:
through `host.docker.internal`, p50 was 0.25 ms at 4 KB and 17.3 to 17.7 ms at every size from 8 to 128 KB.
Straight to the container's bridge IP on port 5432, same server: 0.03 ms at 4 KB, 0.11 ms at 128 KB.
One run on one Mac[^s2].

## What fails

- Client timings rank queries wrongly. A second statement returning the same 700 rows measured 4 to
  5 ms from the Mac and 3.0 to 4.0 ms on the server[^s1]. The Mac said the first was slower; the server
  said the second was[^s1].
- A benchmark of the saver, old against new, showed `aget_tuple` on a growing chat jumping from 0.5 ms
  to 17 ms at one thread length, on every version. In one run the saver with the base cache looked slow
  and the one without it fast; the next run showed the reverse. CPU per call stayed near 0.3 ms and
  cProfile put the time in `epoll.poll`[^s3].

## What works

- Connect to the container's own IP. Take it from the container (`pg.get_wrapped_container()`,
  `reload()`, `attrs["NetworkSettings"]["Networks"]`) and connect to port 5432 there. The dev container
  reaches it[^s2].
- Time on the server: `log_duration` or `EXPLAIN ANALYZE`. Or run `psql` over TCP inside the container,
  which gave 2.2 to 2.5 ms and 3.0 to 3.3 ms for the two statements, matching the server[^s1].

## Why

Observed: the gap disappears when the client runs inside the container, which does not use the
published port[^s1]. The step sits between 4 and 8 KB and does not grow with the answer size[^s2].
What makes Docker Desktop's forwarding wait is not known; the cause is unconfirmed.
Not measured on Linux or Coder.

[Integration tests must not encode one host's facts](./integration-tests-portable-across-hosts.md)
sets `TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal`. That stays right for tests; only timings suffer.

## Verify

- none: a property of the machine, not of the code
