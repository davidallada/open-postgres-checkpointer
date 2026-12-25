---
type: gotcha
title: A repeated run_id in config metadata makes LangGraph treat later calls as resumed, so too few checkpoints are written
description: "Repeated ainvoke with one config metadata run_id writes too few checkpoints: LangGraph treats later calls as resumed; give each invocation its own run_id."
tags: [testing, lifecycle, dependencies]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:29Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-11-13T01:40:01Z, commit: f5a147fcaf2e}
  - {by: okf-wiki/unknown, at: 2026-11-13T01:40:08Z, commit: f5a147fcaf2e}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:43Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z, commit: 7f70dac94e4e}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:29Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: "langgraph 1.3.4 (uv.lock pin), langgraph/pregel/_loop.py", title: "is_resuming (lines 985-995): true when the config metadata run_id equals the latest checkpoint's run_id, for a non-nested run with channel versions"}
  - {id: s2, resource: tests/integration/_lifecycle.py, title: run_turns gives each turn its own run_id}
---

# A repeated run_id in config metadata makes LangGraph treat later calls as resumed, so too few checkpoints are written

## Symptom

Four `ainvoke` calls that share one config metadata `run_id` left 3 checkpoints where about 12 were
expected, seen 2026-11-12[^s2].

## What fails

LangGraph computes `is_resuming` as true when the checkpoint has channel versions, the run is not
nested, the config does not set the resuming key, and the config metadata `run_id` equals the latest
checkpoint's metadata `run_id` (langgraph 1.3.4)[^s1]. A repeated `run_id` therefore makes a later
call resume rather than start a new run. Observed: 3 checkpoints where about 12 were expected[^s2].

Inferred: the resumed path is what skips the new checkpoints. Check: after two `ainvoke` calls that
share a `run_id`, count the thread's checkpoints, then repeat with `{run_id}-{turn}`.

## What works

Give each invocation its own `run_id`, as `run_turns` does with `{run_id}-{turn}`[^s2]. Tests that
thin or delete by run then operate per invocation: thinning's "newest checkpoint of each run" and
`delete_for_runs`' match both need distinct ids to mean anything.

## Why

The check compares the config metadata `run_id` with the checkpoint metadata `run_id`[^s1]. A repeated
value therefore meets that condition, and the call is treated as resuming, not as a new run.

## Verify

- `tests/integration/_lifecycle.py` :: `run_turns`
