---
type: gotcha
title: Disabling langsmith pytest plugin breaks the Python 3.14 run; pytest is held at 9.1.1
description: Under Python 3.14, `-p no:langsmith_plugin` fails collection (rc=2) and pytest 9.2.0 fails at plugin load (rc=3); keep the pytest 9.1.1 hold in uv.lock until langsmith drops iscoroutinefunction.
tags: [testing, ci, dependencies]
generated: {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:37Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:37Z, commit: db6537e999c3}
sources:
  - {id: s1, resource: pyproject.toml, title: "filterwarnings = [\"error\"] pytest config"}
  - {id: s2, resource: uv.lock, title: pytest pinned at 9.1.1 (the hold lives only here)}
---

# Disabling langsmith pytest plugin breaks the Python 3.14 run; pytest is held at 9.1.1

## Symptom

A Python 3.14 test run fails at collection when the langsmith pytest plugin is disabled with
`-p no:langsmith_plugin`. Deprecation warnings from langsmith become errors[^s1].

## What fails

- With `-p no:langsmith_plugin`: exit rc=2 with collection errors, on pytest 9.1.1 and 9.2.0 alike.
- pytest 9.2.0 on 3.14 with the plugin enabled: rc=3, because pytest applies warnings-as-errors during plugin load.

## What works

pytest 9.1.1 with the langsmith plugin enabled, which is the current hold[^s2]. A module-scoped
ignore filter for `langsmith._internal._beta_decorator` also passes, but was rejected
as silencing a warning (AGENTS.md hard rule 5). Apply the hold with
`uv lock --upgrade-package pytest==9.1.1`; never edit `uv.lock` by hand.

## Why

`langchain-core` imports `langsmith.client`, which reaches `langsmith/_internal/_beta_decorator.py`.
That module calls `asyncio.iscoroutinefunction`, deprecated in Python 3.14. With the plugin
enabled, langsmith is imported at plugin load, before the warnings-as-errors filter applies, so
the module is cached and the warning never fires under the filter. With the plugin disabled, the
first import happens during collection, under the filter.

Decision: keep pytest at 9.1.1 until langsmith switches to `inspect.iscoroutinefunction`, then lift
the hold (CI runs Python 3.14 in the matrix).

## Verify

- `pyproject.toml` :: `filterwarnings`
- `uv.lock` :: /name = "pytest"\nversion = "9\.1\.1"/ => 1
