---
type: gotcha
title: LangGraph pipeline-mode saver never returns from a 50 MB put
description: "core_set.py --benches 6 hangs on the upstream pipeline arm: pipeline-mode aput of a 50 MB value never returns (langgraph-checkpoint-postgres 3.3.0, psycopg 3.3.10); 10 MB returns."
tags: [psycopg, benchmarks, concurrency]
triggers:
  commands: [core_set.py --benches 6]
generated: {by: okf-wiki/unknown, at: 2026-12-28T01:44:33Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-28T01:44:33Z, commit: 58c4c935e071}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/280, title: "PR 280: skip note for the elephant variant, commit 73df133; langgraph-checkpoint-postgres 3.3.0, psycopg 3.3.10"}
  - {id: s2, resource: benchmarks/_greenfield.py, title: upstream pipeline arm is Arm(pipeline=True)}
---

# LangGraph pipeline-mode saver never returns from a 50 MB put

## Symptom

With `AsyncPostgresSaver.from_conn_string(uri, pipeline=True)` from langgraph-checkpoint-postgres 3.3.0 on psycopg 3.3.10[^s2], `aput` of a 50 MB value never returns. The benchmark arm `upstream pipeline` hangs there instead of failing, in the elephant variant of `core_set.py --benches 6`[^s1].

## What fails

- A 50 MB put in pipeline mode does not return, alone or beside 20 other threads saving[^s1].
- The run then idles: the server backend sat `idle` on `Client/ClientRead` for over 8 minutes, and the client waited in epoll with no CPU use[^s1].
- After a timeout psycopg prints `query not terminated after cancellation: closing connection`[^s1].

## What works

- The same 50 MB put with `pipeline=False` returns, and a 10 MB put in pipeline mode returns beside 20 other threads[^s1].
- Skip the pipeline arm for values this size, or use the pool, and give any pipeline-mode benchmark a time limit. `core_set.py` skips it since commit `73df133`.

## Why

The cause is not known. To find it, start with a bare psycopg pipeline that sends one 50 MB statement under a statement timeout, without LangGraph.

## Verify

- `benchmarks/_greenfield.py` :: `"upstream pipeline": Arm("upstream pipeline", pipeline=True),`
- `benchmarks/core_set.py` :: `async def elephant_and_mice(`
