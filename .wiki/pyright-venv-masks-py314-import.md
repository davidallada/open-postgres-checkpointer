---
type: gotcha
title: basedpyright on 3.14 reports missing backports import
description: "basedpyright on Python 3.14 fails with `Import backports could not be resolved`: its settings pin 3.11, so the backports.zstd branch is checked; CI type-checks on 3.13 only."
tags: [ci, testing]
generated: {by: okf-wiki/claude-opus-5-6, at: 2027-01-01T03:26:17Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-15T23:29:21Z, commit: a751f908c556}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z, commit: 7f70dac94e4e}
  - {by: okf-wiki/claude-opus-5-6, at: 2027-01-01T03:26:17Z, commit: 630a851f155f}
sources:
  - {id: s1, resource: git show a751f90, title: Type-check on one Python leg only (gates the CI type-check step to 3.13)}
  - {id: s2, resource: .github/workflows/ci.yml, title: "Type check step, gated on matrix.python-version == 3.13"}
---

# basedpyright on 3.14 reports missing backports import

## Symptom

The CI `test (3.14)` job fails at `uv run basedpyright` with `_patch.py:28:10 - error: Import "backports" could not be resolved (reportMissingImports)`, followed by unknown-type errors on `zstd.*`[^s1].

## What fails

`[tool.basedpyright]` in `pyproject.toml` pins `pythonVersion` 3.11, so basedpyright analyses the pre-3.14 `from backports import zstd` branch. The `backports.zstd` package is not installed on a 3.14 environment, so the import cannot resolve[^s1].

## What works

Gating the type-check step to the 3.13 matrix leg[^s2]. Locally, `uv run --python 3.14 basedpyright` did not reproduce the error when measured earlier (not re-run for this note): the `venv` setting (`.venv`) points the checker at the worktree's 3.13 venv, which has `backports.zstd`. Reproduce in a fresh 3.14 venv instead.

## Why

The type result does not depend on the interpreter, because the pin fixes the analysed version at 3.11. Running the check on one leg is therefore enough, and the other legs only add the failure above.

## Verify

- `.github/workflows/ci.yml` :: `Type check`
