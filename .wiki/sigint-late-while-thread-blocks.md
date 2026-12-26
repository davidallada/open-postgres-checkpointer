---
type: gotcha
title: A test that sends one SIGINT to a thread blocked in Future.result() can see it arrive late
description: "test_an_interrupted_call_cancels_its_work_on_the_loop fails rarely: one SIGINT to a thread in Future.result() can be noticed late; the press_ctrl_c fixture resends it until noticed."
tags: [testing, concurrency]
triggers:
  paths: [tests/conftest.py, tests/integration/test_sync_saver.py, tests/integration/test_sync_hazards.py, tests/test_sync_calls.py, tests/test_sync_run_on.py]
generated: {by: okf-wiki/unknown, at: 2026-12-26T02:36:11Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-26T00:00:49Z, commit: 00eff829c741}
  - {by: okf-wiki/unknown, at: 2026-12-26T02:36:11Z, commit: 5b716e4784b8}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/actions/runs/51854044351, title: "release CI run of 1.6.0, Python 3.14 job: the interrupt test failed, 2,217 others passed; this run published nothing"}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/246, title: "PR 246 test: send Ctrl-C until it is noticed (merged)"}
  - {id: s3, resource: commit:31bb51c, title: "test: send Ctrl-C until it is noticed"}
  - {id: s4, resource: tests/conftest.py, title: "press_ctrl_c fixture: resends SIGINT while the main thread waits in a futures call (was interrupt_once in test_sync_saver.py)"}
  - {id: s5, resource: src/open_postgres_checkpointer/sync.py, title: _run_on waits in future.result()}
  - {id: s6, resource: CPython 3.14.2 on Linux, title: "local loop: 6 of 1,955,457 interrupts late; fixed form 0 failures in 689,183 rounds"}
  - {id: s7, resource: commit:e7672c6, title: "test: send Ctrl-C until it is noticed wherever a call must see it (moves the helper to tests/conftest.py)"}
  - {id: s8, resource: https://github.com/davidallada/open-postgres-checkpointer/actions/runs/51869442137, title: "second release run of 1.6.0 (workflow_dispatch on main): success; 1.6.0 published to PyPI"}
  - {id: s9, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/251, title: "PR 251 ci: run the integration tests in four processes (open; branch ci/parallel-tests carries e7672c6)"}
---

# A test that sends one SIGINT to a thread blocked in Future.result() can see it arrive late

## Symptom

`test_an_interrupted_call_cancels_its_work_on_the_loop` failed in the release CI run for 1.6.0,
Python 3.14 job[^s1]. The other 2,217 tests passed. That failed run published nothing. 1.6.0 was
published by a second release run (workflow_dispatch on main), which succeeded[^s8].

## What fails

The test as it was before PR 246 sent one SIGINT once the main thread's stack was inside
`Future.result()`[^s4]. That moment comes a little before the thread really blocks in the lock wait.
On CPython 3.14.2 on Linux, 6 of 1,955,457 such interrupts were noticed only after the wait ended. In
the timed rounds the wait lasted as long as the 60 s sleep that stood in for the statement, so nothing
was left to cancel[^s6].

Inferred: the signal lands before the thread blocks, and the Python handler runs only when the wait
returns. Cause unconfirmed; check by timing the handler's entry against the start of the wait over a loop.

The saver is not at fault. Its own wait is `future.result()` in `_run_on`[^s5], and a second Ctrl-C
ends such a wait.

## What works

Use the `press_ctrl_c` fixture in `tests/conftest.py`[^s4]. Called from another thread, it sends SIGINT
every 10 ms, but only while the main thread is inside a `concurrent.futures` wait. Its handler raises
`KeyboardInterrupt` once, and the fixture stops after that or after 30 s. PR 246 added this as
`interrupt_once` in test_sync_saver.py[^s2][^s3]; commit e7672c6 moved it to conftest[^s7], on open PR 251[^s9].
On the same setup the earlier form went 689,183 rounds with 0 failures; 3 signals came late and the next
one was noticed[^s6]. In `test_an_interrupted_call_cancels_its_work_on_the_loop`
(`tests/integration/test_sync_saver.py:768`) the fixture is the `press_ctrl_c` argument.

Never answer this failure with a rerun.

## See also

- [pytest started with & ignores Ctrl-C](./background-job-ignores-ctrl-c.md): another reason an
  interrupt test fails.

## Verify

- `tests/conftest.py` :: `def press_ctrl_c`
- `src/open_postgres_checkpointer/sync.py` :: `future.result()`
