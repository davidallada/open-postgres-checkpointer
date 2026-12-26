---
type: gotcha
title: Disabling langsmith pytest plugin broke the Python 3.14 run; the pytest 9.1.1 hold is lifted
description: "Deprecated: langsmith 0.17.0 no longer calls asyncio.iscoroutinefunction, so the failure cannot fire, and the hold on pytest 9.1.1 was lifted in pull request 247."
tags: [testing, ci, dependencies]
status: deprecated
generated: {by: okf-wiki/unknown, at: 2026-12-26T00:01:28Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:37Z, commit: db6537e999c3}
  - {by: okf-wiki/unknown, at: 2026-12-26T00:01:28Z, commit: 00eff829c741}
sources:
  - {id: s1, resource: pyproject.toml, title: "filterwarnings = [\"error\"] pytest config"}
  - {id: s2, resource: uv.lock, title: pytest was pinned at 9.1.1 before PR 247}
  - {id: s3, resource: commit:ec9b5be, title: "chore(deps): drop orjson from the lock (sets langsmith 0.17.0 in uv.lock)"}
  - {id: s4, resource: "langsmith 0.17.0, langsmith/_internal/_beta_decorator.py", title: line 92 calls inspect.iscoroutinefunction; no asyncio.iscoroutinefunction in the package}
  - {id: s5, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/247, title: "PR 247 chore(deps): lift the hold on pytest (9.1.1 to 9.2.0; CI passed, Python 3.14 included)"}
---

# Disabling langsmith pytest plugin broke the Python 3.14 run; the pytest 9.1.1 hold is lifted

Deprecated: the locked langsmith 0.17.0 (set in `ec9b5be`[^s3]) calls `inspect.iscoroutinefunction`
only, so the Python 3.14 deprecation warning this note describes cannot fire[^s4].

The pytest 9.1.1 hold, which lived in `uv.lock`, AGENTS.md and `.github/dependabot.yml`, was lifted in
pull request 247, which moves pytest to 9.2.0. Its CI passed, Python 3.14 included[^s5].

## Symptom

A Python 3.14 test run fails at collection when the langsmith pytest plugin is disabled with
`-p no:langsmith_plugin`. Deprecation warnings from langsmith become errors[^s1].

## What fails

With the langsmith releases that called `asyncio.iscoroutinefunction`:

- With `-p no:langsmith_plugin`: exit rc=2 with collection errors, on pytest 9.1.1 and 9.2.0 alike.
- pytest 9.2.0 on 3.14 with the plugin enabled: rc=3, because pytest applies warnings-as-errors during plugin load.

## What works

pytest 9.2.0 with the langsmith plugin enabled, as set by PR 247[^s5]. A module-scoped
ignore filter for `langsmith._internal._beta_decorator` also passes, but was rejected
as silencing a warning (AGENTS.md hard rule 5).

## Why

`langchain-core` imports `langsmith.client`, which reaches `langsmith/_internal/_beta_decorator.py`.
That module called `asyncio.iscoroutinefunction`, deprecated in Python 3.14, in the langsmith
release this note was written against. With the plugin enabled, langsmith is imported at plugin load,
before the warnings-as-errors filter applies, so the module is cached and the warning never fires
under the filter. With the plugin disabled, the first import happens during collection, under the filter.

Decision as written: keep pytest at 9.1.1 until langsmith switches to `inspect.iscoroutinefunction`,
then lift the hold (CI runs Python 3.14 in the matrix). That switch has happened in the locked
langsmith (see the note at the top), and PR 247 lifted the hold.

## Verify

- `pyproject.toml` :: `filterwarnings`
