---
type: gotcha
title: A test that sends one SIGINT to a thread blocked in Future.result() can see it arrive late
description: "test_an_interrupted_call_cancels_its_work_on_the_loop fails rarely: one SIGINT to a thread in Future.result() can be noticed late; resend it until the handler has run."
tags: [testing, concurrency]
triggers:
  paths: [tests/integration/test_sync_saver.py, tests/integration/test_sync_hazards.py, tests/test_sync_run_on.py]
generated: {by: okf-wiki/unknown, at: 2026-12-26T00:00:49Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-26T00:00:49Z, commit: 00eff829c741}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/actions/runs/51854044351, title: "release CI run of 1.6.0, Python 3.14 job: the interrupt test failed, 2,217 others passed, nothing published"}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/246, title: "PR 246 test: send Ctrl-C until it is noticed (merged)"}
  - {id: s3, resource: commit:31bb51c, title: "test: send Ctrl-C until it is noticed"}
  - {id: s4, resource: tests/integration/test_sync_saver.py, title: interrupt_once handler and the retry loop around it}
  - {id: s5, resource: src/open_postgres_checkpointer/sync.py, title: _run_on waits in future.result()}
  - {id: s6, resource: CPython 3.14.2 on Linux, title: "local loop: 6 of 1,955,457 interrupts late; fixed form 0 failures in 689,183 rounds"}
---

# A test that sends one SIGINT to a thread blocked in Future.result() can see it arrive late

## Symptom

`test_an_interrupted_call_cancels_its_work_on_the_loop` failed in the release CI run for 1.6.0,
Python 3.14 job[^s1]. The other 2,217 tests passed, and nothing was published[^s1].

## What fails

The test sent one SIGINT once the main thread's stack was inside `Future.result()`[^s4]. That moment
comes a little before the thread really blocks in the lock wait. On CPython 3.14.2 on Linux, 6 of
1,955,457 such interrupts were noticed only after the wait ended. In the timed rounds the wait lasted
as long as the 60 s sleep that stood in for the statement, so nothing was left to cancel[^s6].

Inferred: the signal lands before the thread blocks, and the Python handler runs only when the wait
returns. Cause unconfirmed; check by timing the handler's entry against the start of the wait over a loop.

The saver is not at fault. Its own wait is `future.result()` in `_run_on`[^s5], and a second Ctrl-C
ends such a wait.

## What works

Use a handler that raises `KeyboardInterrupt` only the first time, and send SIGINT every 10 ms until it
has run[^s4]. This is the `interrupt_once` form in `test_an_interrupted_call_cancels_its_work_on_the_loop`.
On the same setup it went 689,183 rounds with 0 failures; 3 signals came late and the next one was
noticed[^s6]. The fix is PR 246, commit 31bb51c[^s2][^s3].

Never answer this failure with a rerun.

## See also

- [pytest started with & ignores Ctrl-C](./background-job-ignores-ctrl-c.md): another reason an
  interrupt test fails.

## Verify

- `tests/integration/test_sync_saver.py` :: `interrupt_once`
- `src/open_postgres_checkpointer/sync.py` :: `future.result()`
