---
type: gotcha
title: pytest started with & ignores Ctrl-C
description: pytest started with & in a script or agent shell ignores SIGINT, so about ten Ctrl-C tests fail; run it in the foreground, or reset SIGINT to SIG_DFL, because & jobs inherit SIG_IGN.
tags: [testing, concurrency]
triggers:
  paths: [tests/integration/test_sync_hazards.py, tests/test_sync_run_on.py]
generated: {by: okf-wiki/unknown, at: 2026-12-25T14:36:53Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-25T14:36:53Z, commit: 9699ea4b6a07}
sources:
  - {id: s1, resource: tests/integration/test_sync_saver.py, title: The interrupt tests send SIGINT with pthread_kill and expect a KeyboardInterrupt}
  - {id: s3, resource: "man bash, Signals", title: Asynchronous commands ignore SIGINT when job control is not in effect}
  - {id: s2, resource: "local pytest runs on macOS: 12 interrupt tests in the foreground and started with &, then three full suite runs under & and one with SIGINT reset to its default", title: Interrupt tests fail only when pytest runs as a & job}
---

# pytest started with & ignores Ctrl-C

## Symptom

Started with `&` from a script or agent shell, the interrupt tests fail. Messages include
"still running 10 s after Ctrl-C"[^s2]. Three full runs under `&` each also failed one different
later test with `ResourceWarning: unclosed <socket.socket ...>`; that test passed when run alone[^s2].

## What fails

In the `&` job, `signal.getsignal(signal.SIGINT)` is `SIG_IGN`[^s2]. The tests that send
`signal.pthread_kill(main, signal.SIGINT)`[^s1] get no interrupt, so the 12 targeted tests gave
10 failed, 1 passed, 1 error in 191 s[^s2].
With SIGINT reset to its default, a full run had none of these failures, and no `ResourceWarning`[^s2].
Which test leaves the socket open is unconfirmed.

## What works

Run `uv run pytest` in the foreground: the same 12 tests gave 2 failed, 10 passed in 7 s[^s2]. The
2 failures are `tests/test_prepare_release.py`, whose script needs GNU sed, not this issue[^s2].
To run shards side by side, start each with `subprocess.Popen(..., preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))`
instead of `&`.

## Why

A shell without job control, as in a script, lets the jobs it starts with `&` ignore SIGINT[^s3], and
pytest inherits that. The foreground has Python's `default_int_handler`[^s2].

## See also

- [A test that sends one SIGINT to a thread blocked in Future.result() can see it arrive late](./sigint-late-while-thread-blocks.md):
  another reason an interrupt test fails.

## Verify

- `tests/integration/test_sync_saver.py` :: `test_an_interrupted_call_cancels_its_work_on_the_loop`
