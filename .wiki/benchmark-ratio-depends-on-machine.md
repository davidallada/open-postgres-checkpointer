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
  - {id: s3, resource: "alternating rounds of 2026-12-27, table under Rounds, not in the ledger; one 13-CPU Coder workspace, W-delta K=8, 50 steps, 14 alternating fresh-process rounds, version langgraph-checkpoint-postgres 3.3.0", title: 7e81e2f +1.6 % (2.7) and main control -3.9 % (2.8) turns/s; ratio 0.83x and 0.85x}
  - {id: s4, resource: benchmarks/_greenfield.py, title: main passes joins= to _connection and large= to _on_codec_thread}
---

# The ratio to LangGraph's saver changes with the machine for the same code

## Symptom

`W-delta` at eight threads (`K=8`) gives ours / LangGraph's saver 0.97x turns/s on a 16-CPU Coder
workspace[^s1]. A four-arm run of 2026-12-27 on 13 CPUs, three repetitions, gave 0.85x for the same
cell (`benchmarks/results/2026-12-27-2edac3e-four-arm`).
Alternating rounds on one 13-CPU workspace on 2026-12-27 gave 0.83x to 0.85x for both 7e81e2f and main,
against LangGraph's saver 3.3.0[^s3]. The code did not change the ratio; the machine did. These rounds are a
diagnosis, not a ledger record: they say where to look, and no document may quote them as a speed claim.

## What fails

- Reading a changed ours / LangGraph ratio between two ledger runs as a regression in our code. In
  the rounds below the older commit was no faster, and the ratio stayed at 0.83x to 0.85x[^s3].
- Running an older commit with the current `benchmarks/` directory. Main's `_connection` takes `joins=`
  and `_on_codec_thread` takes `large=`[^s4]; 7e81e2f fails with `TypeError: AsyncOpenPostgresCheckpointer._connection() got an unexpected keyword argument 'joins'`[^s2].

## What works

- Measure the older commit on the same machine in the same session, each with its own checkout's
  `benchmarks/` directory, in alternating fresh-process rounds with a second copy of main as control[^s3].
- Measure the upstream arm in every round. If upstream moves, the host moved, not our code; see
  [coder-ab-runs-can-be-contended](./coder-ab-runs-can-be-contended.md).
- Quote a ratio only beside a figure measured on the same machine in the same session.

## Why

Not known: CPU count, CPU model and virtualisation are not separated, and no run has isolated one of them.

## Rounds

`W-delta`, eight threads, 50 steps, 14 rounds in random order, a fresh process per commit and round, clean checkouts, one
PostgreSQL 16 with default settings, a pool of 8, 13 CPUs, nothing else running in the workspace. The host's own load is not
visible from there. Medians; the change is the mean against main of the same round, with its standard error[^s3].

| | main 921412e | a second copy of it | 7e81e2f |
|---|---|---|---|
| LangGraph's saver, turns/s | 125.4 | 127.6 (-2.3 %, 2.4) | 131.1 (+0.9 %, 2.6) |
| Ours, turns/s | 106.4 | 102.9 (-3.9 %, 2.8) | 109.5 (+1.6 %, 2.7) |
| LangGraph's saver, client CPU a turn | 8.15 ms | 8.03 ms (+3.0 %, 2.3) | 7.80 ms (+0.1 %, 2.3) |
| Ours, client CPU a turn | 9.61 ms | 9.93 ms (+5.3 %, 4.2) | 9.34 ms (-0.9 %, 2.4) |

## Verify

- `benchmarks/_greenfield.py` :: `_connection`
