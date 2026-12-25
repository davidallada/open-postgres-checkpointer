---
type: gotcha
title: Disabling langsmith pytest plugin breaks the Python 3.14 run; pytest is held at 9.1.1
description: "Deprecated: locked langsmith 0.17.0 no longer calls asyncio.iscoroutinefunction, so the Python 3.14 plugin-masking failure described here cannot fire."
tags: [testing, ci, dependencies]
status: deprecated
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:57Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:37Z, commit: db6537e999c3}
sources:
  - {id: s1, resource: pyproject.toml, title: "filterwarnings = [\"error\"] pytest config"}
  - {id: s2, resource: uv.lock, title: pytest pinned at 9.1.1 (the hold lives only here)}
  - {id: s3, resource: commit:ec9b5be, title: "chore(deps): drop orjson from the lock (sets langsmith 0.17.0 in uv.lock)"}
  - {id: s4, resource: "langsmith 0.17.0, langsmith/_internal/_beta_decorator.py", title: line 92 calls inspect.iscoroutinefunction; no asyncio.iscoroutinefunction in the package}
---

# Disabling langsmith pytest plugin breaks the Python 3.14 run; pytest is held at 9.1.1

Deprecated: the locked langsmith 0.17.0 (set in `ec9b5be`[^s3]) calls `inspect.iscoroutinefunction`
only, so the Python 3.14 deprecation warning this note describes cannot fire[^s4].

The pytest 9.1.1 hold in `uv.lock`, AGENTS.md and `.github/dependabot.yml` is still in place; lifting
it needs a Python 3.14 test run, which was not done for this note.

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
That module called `asyncio.iscoroutinefunction`, deprecated in Python 3.14, in the langsmith
release this note was written against. With the plugin enabled, langsmith is imported at plugin load,
before the warnings-as-errors filter applies, so the module is cached and the warning never fires
under the filter. With the plugin disabled, the first import happens during collection, under the filter.

Decision as written: keep pytest at 9.1.1 until langsmith switches to `inspect.iscoroutinefunction`,
then lift the hold (CI runs Python 3.14 in the matrix). That switch has happened in the locked
langsmith (see the note at the top).

## Verify

- `pyproject.toml` :: `filterwarnings`
- `uv.lock` :: /name = "pytest"\nversion = "9\.1\.1"/ => 1
