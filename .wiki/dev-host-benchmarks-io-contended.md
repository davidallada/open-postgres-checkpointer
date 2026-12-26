---
type: gotcha
title: Benchmark timings on a shared host are IO-contended; check PSI io before trusting them
description: "Benchmark timings on a shared host can be IO-contended while load average looks idle: check /proc/pressure/io full avg10 (contended at 10% or more) and benchmark on an uncontended host."
tags: [benchmarks, ci]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:45:33Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-13T02:18:02Z, commit: 14a301c50b00}
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-14T20:54:54Z, commit: 2403d4c51b98}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:33Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z, commit: 7f70dac94e4e}
sources:
  - {id: s2, resource: benchmarks/_facts.py, title: host_facts contended verdict and IO_FULL_LIMIT rationale}
  - {id: s3, resource: benchmarks/run_all.py, title: HOST_SAMPLE_S samples the host during each harness; peak feeds the verdict}
---

# Benchmark timings on a shared host are IO-contended; check PSI io before trusting them

## Symptom

A run judged only by load average can be recorded `contended: false` while the host is stalled on
IO: one such run read 61 % PSI io "full avg10"[^s2].

## What fails

- A shared development host showed io full avg10 of 15-61 % while its load average looked idle.
  Postgres fsyncs on every commit, so IO stalls land in `put` timings[^s2].
- Applying the IO rule to the runs recorded on that host flipped every one of them to contended
  (15.58-58.84 %), so their timings could not be quoted; byte counts were unaffected.

## What works

Before trusting a timing, read `/proc/pressure/io` (the `full avg10` field) on the host that ran
it; `just bench` records it in each run's facts. Run benchmarks on an uncontended host: dedicated
hosts read 0.06 and 0.0 io full avg10 where the shared host read 15 or more (seen 2026-11-12).

## Why

`host_facts` marks a run contended when io full avg10 reaches `IO_FULL_LIMIT = 10`, in addition to
the load-per-core rule. The cutoff is a judgement between 0.06 and 15, not a measurement[^s2].
The record says the run is contended, so nobody has to remember it from a PR body.

The verdict uses the peak over samples taken every `HOST_SAMPLE_S` (10 s) while a harness runs, not
just the start and end[^s3]. With no `/proc/loadavg`, `contended` is `null`, not `false`: an
unmeasured host must not read as uncontended[^s3].

## Verify

- `benchmarks/_facts.py` :: `IO_FULL_LIMIT`
