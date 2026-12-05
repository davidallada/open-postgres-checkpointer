---
type: gotcha
title: Upstream-drift job upgrades only upstream packages
description: "upstream-drift workflow shows UPSTREAM DRIFT on an install failure: upgrade with uv -P only langgraph, checkpoint and the psycopg pair, since a blanket --upgrade broke the psycopg import."
tags: [upstream-drift, ci, dependencies]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:31:40Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:40Z, commit: 64a390cebd3b}
sources:
  - {id: s1, resource: commit 4554b4d, title: "ci(upstream-drift): upgrade only upstream, watch langgraph and run our saver"}
  - {id: s2, resource: commit e1f2427, title: "chore(deps): keep Dependabot off the pytest hold and the upstream pins"}
  - {id: s3, resource: .github/workflows/upstream-drift.yml, title: upgrade step and the failure-naming steps}
  - {id: s4, resource: .github/dependabot.yml, title: ignore entries for pytest and the upstream pins}
---

# Upstream-drift job upgrades only upstream packages

## Symptom

The weekly `upstream-drift` job reported UPSTREAM DRIFT when its throwaway install had failed. No test
ran against the newest upstream, and the failure was blamed on upstream[^s1].

## What fails

- A blanket `--upgrade` lifted every installed package. It moved psycopg past the locked
  psycopg-binary, so test collection died on the import[^s1].
- Before the fix, langgraph itself was never upgraded, though the Interrupt drift came from langgraph.
  The contract, write-ordering, corpus-regeneration and own-saver tests never ran against the newest
  upstream[^s1].

## What works

- Upgrade with `-P` per package only: langgraph, langgraph-checkpoint, langgraph-checkpoint-postgres
  and the psycopg pair (`psycopg`, `psycopg-binary`)[^s3].
- Name install failures (sync, upgrade, versions, imports) separately from drift. Each test group has
  its own failure message[^s3].
- Dependabot ignores pytest 9.2 and later and the exact upstream pins, so a grouped PR cannot move
  them without drift evidence[^s2][^s4]. See [langsmith-plugin-masks-py314-deprecation](./langsmith-plugin-masks-py314-deprecation.md)
  for why pytest is held.

## Why

`--upgrade` moves packages that must stay paired, so one moved package breaks another's binary. Drift
can only be read once install and import pass, because a failed install means no upstream test ran.
Pins move deliberately, with evidence, never as a side effect of the job or of a grouped bump[^s2][^s3].
The saver's drift case is [interrupt-corpus-drift-langgraph-1-2-14](./interrupt-corpus-drift-langgraph-1-2-14.md).

## Verify

- `.github/workflows/upstream-drift.yml` :: `-P psycopg-binary`
- `.github/dependabot.yml` :: `dependency-name: "langgraph-checkpoint-postgres"`
