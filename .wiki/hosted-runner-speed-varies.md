---
type: gotcha
title: Hosted CI runners differ up to 1.6x, so two runs cannot show a speedup
description: CI timings on GitHub-hosted runners differ up to 1.6x on the same tests, so two runs cannot show a speedup; alternate both settings inside one job.
tags: [ci, testing]
triggers:
  paths: [.github/workflows/ci.yml, .github/workflows/pg-version-matrix.yml]
generated: {by: okf-wiki/unknown, at: 2026-12-26T02:36:11Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-26T02:36:11Z, commit: 5b716e4784b8}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/actions/runs/51875258432, title: "CI run on e387c25: job wall-clock 3.13 436 s, 3.14 267 s, lowest direct dependencies 391 s"}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/actions/runs/51878272805, title: "CI run on 5b716e4: job wall-clock 3.13 316 s, 3.14 360 s, lowest direct dependencies 261 s"}
  - {id: s3, resource: commit:5b716e4, title: "test: do not sync the throwaway Postgres server to disk (adds fsync=off)"}
  - {id: s4, resource: https://github.com/davidallada/open-postgres-checkpointer/actions/runs/51883116973, title: "feat/fsync-experiment run on commit 9e9313526f2f: four alternating-pair jobs, ubuntu-24.04, all succeeded"}
---

# Hosted CI runners differ up to 1.6x, so two runs cannot show a speedup

## Symptom

Two CI runs on different commits disagreed about speed. Run 51878272805 (5b716e4) was faster than
run 51875258432 (e387c25) on the 3.13 and lowest-direct-dependencies jobs, but its 3.14 job was
slower, 267 s to 360 s of job wall-clock[^s1][^s2]. Commit 5b716e4 also adds `fsync=off`[^s3], so the
pair confounds that change with runner variation and cannot isolate it.

## What fails

On the same commit, with the same seed and four processes, the same 396 integration tests took a
median of about 53, 66-72, 77-84 and 84-87 s on four ubuntu-24.04 runners started at the same time[^s4].
Within one runner, repeats stayed within a few percent. Alternating on/off/off/on, `fsync=off` was 5 %
faster at the median and faster in 16 of 16 pairs[^s4]. One run per setting therefore measures the
runner, not the setting.

## What works

Run 51883116973 alternated the two settings in four parallel jobs, in both orders, each on its own
runner, from a branch-only workflow triggered by `on: push`[^s4]. All four jobs succeeded.

Inferred: discarding a warm-up run first steadies the medians. Check by comparing each job's first run
with its later runs in the logs.

Inferred: a workflow_dispatch-only copy runs only once its file is on the default branch. Check with
`gh workflow run` on a file that exists only on a branch.

## Why

Inferred: the hosted runners differ in host load and disk, so timings differ between runners but stay
steady within one. Check by running the same job on two runners and comparing medians.

## See also

- [coder-ab-runs-can-be-contended](./coder-ab-runs-can-be-contended.md): the same effect on a Coder workspace.
- [dev-host-benchmarks-io-contended](./dev-host-benchmarks-io-contended.md): IO contention on the dev host.

## Verify

- `tests/integration/conftest.py` :: `fsync=off`
