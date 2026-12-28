---
type: gotcha
title: The ratio to LangGraph's saver changes with the machine for the same code
description: Ours / LangGraph turns/s at W-delta K=8 read 0.97x on a 16-CPU VM, 0.83 to 0.85x on a 13-CPU one for the same code; compare on one machine, not across ledger runs.
tags: [benchmarks]
generated: {by: okf-wiki/unknown, at: 2026-12-28T01:16:34Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-28T01:16:34Z, commit: 921412e6aaed}
sources:
  - {id: s1, resource: docs/design/upstream-3-3-0.md, title: "After ADR-0075: 0.97x turns/s for DeltaChannel K=8 against langgraph-checkpoint-postgres 3.3.0, 16 CPUs, 2026-12-24"}
  - {id: s2, resource: 7e81e2f, title: commit measured against main 921412e; fails with an unexpected joins keyword on _connection}
  - {id: s3, resource: "uncommitted measurements of 2026-12-27 on one 13-CPU Coder workspace, W-delta K=8, 50 steps, 14 alternating fresh-process rounds, version langgraph-checkpoint-postgres 3.3.0", title: 7e81e2f +1.6 % (2.7) and main control -3.9 % (2.8) turns/s; ratio 0.83x and 0.85x}
  - {id: s4, resource: benchmarks/_greenfield.py, title: main passes joins= to _connection and large= to _on_codec_thread}
---

# The ratio to LangGraph's saver changes with the machine for the same code

## Symptom

`W-delta` at eight threads (`K=8`) gives ours / LangGraph's saver 0.97x turns/s on a 16-CPU Coder
workspace[^s1]. A four-arm run of 2026-12-27 on 13 CPUs, three repetitions, gave 0.85x for the same
cell (`benchmarks/results/2026-12-27-2edac3e-four-arm`).
Alternating rounds on one 13-CPU workspace on 2026-12-27 gave 0.83x to 0.85x for both 7e81e2f and main,
against LangGraph's saver 3.3.0[^s3]. The code did not change the ratio; the machine did.

## What fails

- Reading a changed ours / LangGraph ratio between two ledger runs as a regression in our code. The
  7e81e2f rounds and those of a second copy of main differed from main's by +1.6 % and -3.9 % turns/s (standard error 2.7 and 2.8 %), and
  the ratio stayed at 0.83x to 0.85x[^s3].
- Running an older commit with the current `benchmarks/` directory. Main's `_connection` takes `joins=`
  and `_on_codec_thread` takes `large=`[^s4]; 7e81e2f fails with `TypeError: AsyncOpenPostgresCheckpointer._connection() got an unexpected keyword argument 'joins'`[^s2].

## What works

- Measure the older commit on the same machine in the same session, each with its own checkout's
  `benchmarks/` directory, in alternating fresh-process rounds with a second copy of main as control[^s3].
- Measure the upstream arm in every round. If upstream moves, the host moved, not our code; see
  [coder-ab-runs-can-be-contended](./coder-ab-runs-can-be-contended.md).
- Quote a ratio only beside a figure measured on the same machine in the same session.

## Why

Observed: the 0.97x figure and the 0.83x to 0.85x figures come from machines with 16 and 13 CPUs, and
the rounds show the same code at 0.83x to 0.85x on one machine[^s1][^s3]. Cause unknown: CPU count, CPU
model and virtualisation are not separated, and no run has isolated one of them.

## Verify

- `benchmarks/_greenfield.py` :: `_connection`
