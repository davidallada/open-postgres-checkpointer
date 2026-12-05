---
type: gotcha
title: A repeated run_id in config metadata makes LangGraph re-enter the run and write no checkpoints
description: "Repeated ainvoke with one config metadata run_id writes too few checkpoints: LangGraph treats it as re-entry; give each invocation its own run_id."
tags: [testing, lifecycle, dependencies]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:45:43Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-13T01:40:01Z, commit: f5a147fcaf2e}
  - {by: okf-wiki/unknown, at: 2026-11-13T01:40:08Z, commit: f5a147fcaf2e}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:43Z, commit: c10cfc9e06e1}
sources:
  - {id: s1, resource: .venv/lib/python3.13/site-packages/langgraph/pregel/_loop.py, title: is_resuming is true when config metadata run_id equals the latest checkpoint's run_id (line 940-951)}
  - {id: s2, resource: tests/integration/_lifecycle.py, title: run_turns gives each turn its own run_id}
---

# A repeated run_id in config metadata makes LangGraph re-enter the run and write no checkpoints

## Symptom

Four `ainvoke` calls that share one config metadata `run_id` left 3 checkpoints where about 12 were
expected, seen 2026-11-12[^s2].

## What fails

LangGraph computes `is_resuming` as true when the config's `run_id` equals the latest checkpoint's
`run_id`, and treats that as re-entry into an ongoing run such as a stream reconnect[^s1]. The
invocation then writes no new checkpoints.

## What works

Give each invocation its own `run_id`, as `run_turns` does with `{run_id}-{turn}`[^s2]. Tests that
thin or delete by run then operate per invocation: thinning's "newest checkpoint of each run" and
`delete_for_runs`' match both need distinct ids to mean anything.

## Why

The check compares the config metadata `run_id` with the checkpoint metadata `run_id`[^s1]. A repeated
value therefore looks like a reconnect to LangGraph, not a new run.

## Verify

- `tests/integration/_lifecycle.py` :: `run_turns`
