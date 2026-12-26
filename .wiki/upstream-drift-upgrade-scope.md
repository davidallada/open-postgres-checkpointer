---
type: gotcha
title: Upstream-drift job upgrades only upstream packages
description: "upstream-drift workflow shows UPSTREAM DRIFT on an install failure: upgrade with uv -P only the upstream packages, since a blanket --upgrade broke the psycopg import."
tags: [upstream-drift, ci, dependencies]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:08:26Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:40Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z, commit: 7f70dac94e4e}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:08:26Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: .github/workflows/upstream-drift.yml, title: upgrade step and the failure-naming steps}
  - {id: s2, resource: .github/dependabot.yml, title: ignore entries for pytest and the upstream pins}
---

# Upstream-drift job upgrades only upstream packages

## Symptom

The weekly `upstream-drift` job reported UPSTREAM DRIFT when its throwaway install had failed, which
blamed upstream for a job failure. The workflow now names install failures separately and says that
no upstream test ran in that case[^s1].

## What fails

- A blanket `--upgrade` lifts every installed package, so it can move psycopg past the locked
  psycopg-binary and break the import; the workflow's comment records this[^s1].
- Packages not named in the upgrade step's `-P` list keep their locked versions, so the drift job
  tests only what it names[^s1].

## What works

- Upgrade with `-P` per package only: langgraph, langgraph-checkpoint, langgraph-checkpoint-postgres,
  psycopg, psycopg-binary, psycopg-pool and backports.zstd, with `--exclude-newer '0 days'` to lift the
  seven-day cooldown for this step[^s1].
- Name install failures (sync, upgrade, versions, imports) separately from drift. Each test group has
  its own failure message[^s1].
- Dependabot ignores pytest 9.2 and later and the `langgraph-checkpoint-postgres` and
  `langgraph-checkpoint-conformance` pins, so a grouped PR cannot move them without drift
  evidence[^s2]. See [langsmith-plugin-masks-py314-deprecation](./langsmith-plugin-masks-py314-deprecation.md)
  for why pytest is held.

## Why

`--upgrade` moves packages that must stay paired, so one moved package breaks another's binary. Drift
can only be read once install and import pass, because a failed install means no upstream test ran[^s1].
Pins move deliberately, with evidence, never as a side effect of the job or of a grouped bump[^s2].
The saver's drift case is [interrupt-corpus-drift-langgraph-1-2-14](./interrupt-corpus-drift-langgraph-1-2-14.md).

## Verify

- `.github/workflows/upstream-drift.yml` :: `-P psycopg-binary`
- `.github/dependabot.yml` :: `dependency-name: "langgraph-checkpoint-postgres"`
