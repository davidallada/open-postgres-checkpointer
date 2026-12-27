---
type: gotcha
title: Closing a pool on another event loop fails on Python 3.14 and with psycopg-pool 3.2.0
description: pool.close() on a different event loop than the one that opened it fails on Python 3.14 or with psycopg-pool 3.2.0, but passes on 3.13 with the locked one, so a test is green locally and red in CI.
tags: [testing, ci, concurrency, psycopg, dependencies]
generated: {by: okf-wiki/unknown, at: 2026-12-27T12:41:07Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-27T12:41:07Z, commit: 22d79ff4af17}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/actions/runs/52107481487, title: "CI run red on test (3.14) and test (lowest direct dependencies); 3.11, 3.12 and 3.13 passed"}
  - {id: s2, resource: "psycopg-pool 3.3.4 on Python 3.14.10; psycopg-pool 3.2.0 on Python 3.11.18", title: "versions the failures were reproduced on"}
  - {id: s3, resource: .github/workflows/ci.yml, title: "the lowest direct dependencies job, whose three uv commands reproduce the failure"}
  - {id: s4, resource: tests/integration/test_pool.py, title: the forked-child test that opens and closes its pool in one asyncio.Runner}
---

# Closing a pool on another event loop fails on Python 3.14 and with psycopg-pool 3.2.0

## Symptom

CI run 52107481487 failed in `test (3.14)` and `test (lowest direct dependencies)`[^s1]. The
3.11, 3.12 and 3.13 jobs with the locked psycopg-pool passed[^s1]. Each traceback ends in
psycopg_pool's `agather` under `asyncio.gather`[^s1].

## What fails

Closing an `AsyncConnectionPool` or `AsyncNullConnectionPool` on a loop other than the one that
opened it:

- Python 3.14 with psycopg-pool 3.3.4 raises `ValueError: The future belongs to a different loop`[^s2].
- Python 3.11 with psycopg-pool 3.2.0 raises `RuntimeError: Event loop is closed`[^s2].
- Python 3.13 with the locked psycopg-pool passes silently[^s1].

The failing test also leaves its saver unclosed, so an unrelated later test fails with
`unclosed AsyncOpenPostgresCheckpointer`, once per run. Read the first failure only.

## What works

Open and close the pool inside one `asyncio.Runner`, as the forked-child test does[^s4]. Do not
close the pool in a forked child, or in a second `asyncio.run()`.

Reproduce in the dev container: `UV_PROJECT_ENVIRONMENT=/tmp/v314 uv sync --frozen --python 3.14
--all-groups` for 3.14, and the three uv commands of the `test (lowest direct dependencies)` job
for the lowest pins[^s3].

## Why

Cause unconfirmed. Inferred: the pool's worker futures are bound to the loop that opened them, so
closing on another loop raises. Confirm by opening and closing a bare pool on two loops in one
script, on 3.14 and 3.13.

## Verify

- `tests/integration/test_pool.py` :: `test_a_forked_child_can_use_a_saver_that_shares_no_connection`
