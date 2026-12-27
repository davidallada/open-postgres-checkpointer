---
type: gotcha
title: A/B runs on a Coder workspace can still be contended; check each run before quoting
description: just bench-ab on a Coder workspace can table contended runs; one commit's runs differ 14 to 31 %, processes up to 23 %; compare in fresh-process rounds with a control to show the noise.
tags: [benchmarks]
triggers:
  commands: [just bench-ab, benchmarks/_ab.py]
generated: {by: okf-wiki/unknown, at: 2026-12-27T21:13:30Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-25T07:11:54Z, commit: f90a235b0e1f}
  - {by: okf-wiki/unknown, at: 2026-12-25T07:12:12Z, commit: f90a235b0e1f}
  - {by: okf-wiki/unknown, at: 2026-12-25T20:22:28Z, commit: b8e04e16731f}
  - {by: okf-wiki/unknown, at: 2026-12-25T20:22:37Z, commit: b8e04e16731f}
  - {by: okf-wiki/unknown, at: 2026-12-27T21:13:30Z, commit: 4b83a725ffc2}
sources:
  - {id: s1, resource: benchmarks/_ab.py, title: "bench-ab runs base, fix, base, fix and tables every run it is given"}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/138, title: "PR 138 branch feat/compression-level, _ab.md of deac8ae against 19522ce"}
  - {id: s3, resource: benchmarks/_facts.py, title: contended is computed from the load average and PSI io full only}
  - {id: s4, resource: fix/warm-patch-base, title: uncommitted measurements of 2026-12-25 on a Coder workspace; the script ships in that branch's pull request}
  - {id: s5, resource: "uncommitted measurements of 2026-12-25 on an idle 13-core Coder workspace, PostgreSQL 16, Python 3.13", title: "process-to-process spread of one commit, 200-round starts and 12 whole starts"}
  - {id: s6, resource: "uncommitted measurements of 2026-12-27 on one 13-core Coder workspace, PostgreSQL 16, Python 3.13, base 6f0ea73 (1.6.1) against the same commit in a second checkout", title: "control and branch put p50 over 12, 16 and 45 rounds, a fresh process per version each round"}
---

# A/B runs on a Coder workspace can still be contended; check each run before quoting

## Symptom

On 2026-12-22 an A/B on a 24-core Coder workspace had 3 of 4 runs recorded `contended=True`
(load per core peak 2.132, 0.95, 3.031; io full peak 8.41, 11.39, 5.12). `_ab.py` still exited 0 and wrote its table over the contended
runs[^s1].

Spot reads of `/proc/pressure/io` during those runs showed full avg10 of at most 2.21.
Inferred: the contention came in bursts the spot reads missed. Confirm by sampling PSI io at the
`HOST_SAMPLE_S` interval during a run.

On 2026-12-25, two uncontended half-length four-arm runs of commit 712c00e on a 16-vCPU guest differed
by +28.6 % (upstream) and +13.7 % (ours) in put p50, and by +35.0 % and +30.5 % in get p50, as
geometric means over all workloads[^s4]. Neither run was flagged contended.

## What fails

- `bench-ab` neither stops nor repeats a contended run, and `summarize` tables every directory it is
  given, whatever its `contended` verdict[^s1].
- `contended: false` does not mean a quiet host. It looks at the load average and IO stalls, not at
  steal[^s3]. Reported from an A/B of 2026-12-23, not committed and not measured again: with 3 to 26 %
  steal the upstream arm moved by -22 to +61 %.
- Whole four-arm runs of one commit cannot show a cost of a few percent. Observed: whole runs fall into
  a fast or a slow phase, so a branch with fewer runs in the fast phase looks 15 to 30 % slower on
  reads, and the upstream arm does not cancel that out[^s4].
- Pinning does not help. Observed: a fixed Python loop pinned to one vCPU took 19 to 51 ms within
  seconds, on every one of the 16 vCPUs[^s4].

## What works

- Check each run's `contended` before quoting any number. Repeat only the contended runs: each repeat
  is a single `run_all.py --ledger --tag r1 --case four-arm --` in a clean checkout of each commit,
  started after a quiet minute and watched so that it stops at the contention limit. Three such repeats
  were all uncontended (seen 2026-12-22).
- Compare versions in rounds, not whole runs. Observed on 2026-12-25: one worker process per version,
  one Postgres with one database each, rounds of about 0.3 s per version in random order, and a base
  copy as control. Over 445 rounds the control's put p50 differed by +0.4 % (standard error 0.8) at a
  load of 3.5 to 12.5, and a real +3.9 % (standard error 0.7) showed[^s4].
- Rounds do not bound a few-percent gap between processes. Observed on 2026-12-25 on an idle 13-core
  Coder workspace (PostgreSQL 16, Python 3.13): a second copy of one commit read get_tuple p50 of a short
  chat 16.6 % slower than the first in a 200-round start, with a standard error of 1.5 % over the
  rounds[^s5]. In 12 starts of about 22 s, each with two processes of main and two of the branch and a
  new Postgres, the two processes of main differed by -23 % to +5 % within single starts, while the mean
  over starts of branch against main was -2.7 % with a standard error of 0.9 % over the starts[^s5].
  So repeat with fresh processes and take the error over the starts. The 3 % seen at p25 of a long read
  earlier is not a floor.
- Run a control (a second checkout of the base) in the same rounds. Believe a difference only if it is
  clearly larger than the control's and than twice its standard error; with a standard error above
  about 1 %, add rounds first. Observed on 2026-12-27, `put` p50 against the base (standard error):
  control, one thread, 16 rounds +6.4 % (2.3); eight threads, 12 rounds -1.9 % (3.8), 45 rounds of 2 s
  -0.4 % (0.5). A branch read +5.5 % (3.2) after 12 eight-thread rounds and +0.4 % (0.5) after 45[^s6].
- Then run `_ab.py --summarize <base dirs> <fix dirs>`. It writes `_ab.md` into the last directory
  named, so name a fix directory last, and do not commit the `_ab.md` of the first try. It tables clean
  runs with any tags[^s1].
- Sample steal during a run (the eighth number of the `cpu` line in `/proc/stat`). For whole runs,
  compare base with base in alternating blocks; if those differ, the host gives no verdict.
- Use the upstream arm to tell host drift from a real change; upstream runs none of our code. For the
  threshold and sampling, see [dev-host-benchmarks-io-contended](./dev-host-benchmarks-io-contended.md).

## Why

- observed: in the uncontended run table[^s2], ours `put_mean` on `W-graph N=400` read +22.7% against
  the base. The upstream arm, which runs none of our code, read +19.2% on the same row. Comparing with
  the upstream arm showed the shift was the host. The table is in
  `benchmarks/results/2026-12-22-deac8ae-r2/_ab.md`.
- Inferred: the host moves the guest's vCPUs between fast and slow cores. Confirm by running a fixed
  loop on every vCPU continuously through one whole run and checking whether the slow phases line up
  across vCPUs.

## Verify

- `benchmarks/_ab.py` :: `summarize`
- `benchmarks/_facts.py` :: `"contended": (io_peak is not None and io_peak >= IO_FULL_LIMIT)`
