---
type: gotcha
title: A run that reads a finished step stored as pending writes takes it over
description: A race test of two LangGraph runs on one thread flakes when one run reads the other's finished step as pending writes; hold both reads before either write (langgraph 1.2.25).
tags: [concurrency, testing]
generated: {by: okf-wiki/unknown, at: 2026-12-25T08:18:44Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-25T08:18:44Z, commit: bb166d047ebf}
sources:
  - {id: s1, resource: tests/integration/test_write_ordering_postgres.py, title: _ReadBeforeEitherWrites holds both runs' head reads and first puts together}
  - {id: s2, resource: langgraph==1.2.25, title: "LangGraph version the takeover was observed on, with this saver at main bb166d0 and InMemorySaver"}
---

# A run that reads a finished step stored as pending writes takes it over

## Symptom

`test_two_runs_from_one_head_one_is_refused_and_the_history_is_the_winners[interrupts-sync-4]`
failed once in many full-suite runs on a loaded machine (2026-12-25): the run resumed with `r2a`
won, and the thread held `r2b`[^s1].

## What fails

A second run that reads the thread after the first run's finished step was stored as pending
writes takes that step over and returns the first run's resume answer[^s2]. Observed with
`langgraph` 1.2.25, on this saver and on langgraph's `InMemorySaver`: with the second run's read
held until the first run's `aput_writes` had finished, and no checkpoint put before that read,
`r2a` was returned and `r2b` was stored. The fence still refused exactly one of the two runs[^s2].

## What works

Hold both runs' head reads together before either writes, and both first puts until both are
about to put. `_ReadBeforeEitherWrites` does this[^s1]. Observed: 0 of 30 cases failed with the
reads held together, against 10 of 30 failing when the second run started 0.3 s late, every
`interrupts` case at durability `sync` and `async`, none at `exit`[^s2].

## Why

Observed: with only the resume value pending (`__resume__`) and not the finished step, the second
run used its own answer[^s2].

Inferred: the takeover happens because the finished step's pending writes are read as the head's
progress. Confirm by reading how langgraph's loop resolves pending writes on a read at the head.

## Verify

- `tests/integration/test_write_ordering_postgres.py` :: `_ReadBeforeEitherWrites`
