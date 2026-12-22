---
type: gotcha
title: A/B runs on a Coder workspace can still be contended; check each run before quoting
description: "just bench-ab on a Coder workspace can table contended runs: it neither stops nor repeats them, so check each run's contended before quoting."
tags: [benchmarks]
triggers:
  commands: [just bench-ab, benchmarks/_ab.py]
generated: {by: okf-wiki/unknown, at: 2026-12-22T10:01:43Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-22T10:01:43Z, commit: a66c4c01b395}
sources:
  - {id: s1, resource: benchmarks/_ab.py, title: "bench-ab runs base, fix, base, fix and tables every run it is given"}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/138, title: "PR 138 branch feat/compression-level, _ab.md of deac8ae against 19522ce"}
---

# A/B runs on a Coder workspace can still be contended; check each run before quoting

## Symptom

On 2026-12-22 an A/B on a 24-core Coder workspace had 3 of 4 runs recorded `contended=True`
(load per core peak 2.132, 0.95, 3.031; io full peak 8.41, 11.39, 5.12). These figures were seen in
the session and are not committed. `_ab.py` still exited 0 and wrote its table over the contended
runs[^s1].

Spot reads of `/proc/pressure/io` taken during those runs showed full avg10 of at most 2.21.
Inferred: the contention came in bursts that the spot reads missed. Confirm by sampling PSI io at
the `HOST_SAMPLE_S` interval during a run.

## What fails

- `bench-ab` neither stops nor repeats a contended run[^s1].
- `summarize` tables every directory it is given, whatever its `contended` verdict[^s1].

## What works

- Check each run's `contended` before quoting any number.
- Repeat only the contended runs. Each repeat is a single `run_all.py --ledger --tag r1 --case four-arm --`
  in a clean checkout of each commit, started after a quiet minute and watched so that it stops at
  the contention limit. Three such repeats were all uncontended (seen 2026-12-22).
- Then run `_ab.py --summarize <base dirs> <fix dirs>`. It writes `_ab.md` into the last directory
  named, so name a fix directory last, and do not commit the `_ab.md` of the first try. The four
  clean runs tabled with any tags[^s1].
- Use the upstream arm to tell host drift from a real change. Upstream runs none of our code.
  For the threshold and sampling, see [dev-host-benchmarks-io-contended](./dev-host-benchmarks-io-contended.md).

## Why

- observed: in the uncontended run table[^s2], ours `put_mean` on `W-graph N=400` read +22.7%
  against the base. The upstream arm, which runs none of our code, read +19.2% on the same row.
  Comparing with the upstream arm showed the shift was the host.
- The evidence is committed on the PR branch, not on main yet: see
  https://github.com/davidallada/open-postgres-checkpointer/pull/138.

## Verify

- `benchmarks/_ab.py` :: `summarize`
