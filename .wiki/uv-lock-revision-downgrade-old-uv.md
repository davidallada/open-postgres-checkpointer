---
type: gotcha
title: uv lock downgrades uv.lock revision when the container uv is older
description: uv lock in the dev container rewrites uv.lock revision 5 to 3 and churns resolution markers when the container uv is older than the lock's writer; pin uv at or above it everywhere.
tags: [dependencies, devcontainer, ci]
generated: {by: okf-wiki/unknown, at: 2026-12-03T00:01:57Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-03T00:01:57Z, commit: 9819639ec128}
sources:
  - {id: s1, resource: uv.lock, title: "relock attempt: container uv 0.12.1 downgraded the lock revision"}
  - {id: s2, resource: git show 7690aea, title: Dependabot python-minor-and-patch lock written by a current uv}
  - {id: s3, resource: .devcontainer/devcontainer.json, title: uv feature pinned to 0.13.10 on the follow-up branch}
  - {id: s4, resource: .github/workflows/ci.yml, title: "setup-uv version pins, 0.13.10 across the seven workflows"}
---

# uv lock downgrades uv.lock revision when the container uv is older

## Symptom

Changing one pytest specifier and running `uv lock` inside the dev container turned
`revision = 5` into `revision = 3` and rewrote resolution markers across the whole lock[^s1].
Relocking the same change on the host with uv 0.13.10 touched only the two specifier lines.

## What fails

The container's pinned uv (0.12.1 at the time) is older than the uv Dependabot used to write
the lock[^s2]. Each `uv lock` then rewrites the file in the older format, so the diff is unrelated
churn and the lock's format regresses.

## What works

Keep the uv feature and every `setup-uv` `version:` pin at one value no older than the lock's
writer: 0.13.10 on this branch[^s3][^s4]. If in doubt, relock with the newer uv and check that the
`uv.lock` diff touches only the changed specifier lines. Nothing bumps these pins automatically,
so a future uv bump must update the feature and all seven workflow pins together.

## Why

uv writes its lock format version from its own release, and a relock with an older uv re-emits
the file in that older format. The dev container and CI both run uv, so any one of them left behind
the lock's writer will reproduce the downgrade.

## Verify

- `.devcontainer/devcontainer.json` :: `ghcr.io/va-h/devcontainers-features/uv:1`
