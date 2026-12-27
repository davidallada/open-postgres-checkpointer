---
type: gotcha
title: LangGraph __copy__ saves under the source's parent config
description: LangGraph update_state(as_node="__copy__") puts the copy under the source checkpoint's PARENT config with new_versions={}, so a saver cannot tell which checkpoint was copied.
tags: [lifecycle, serde]
triggers:
  paths: [src/open_postgres_checkpointer/aio.py]
generated: {by: okf-wiki/unknown, at: 2026-12-27T20:00:06Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-27T20:00:06Z, commit: 6f0ea73f4d66}
sources:
  - {id: pregel, resource: "langgraph 1.3.5, langgraph/pregel/main.py (copy branch, sync and async put)"}
---

# LangGraph __copy__ saves under the source's parent config

## Symptom

`update_state(config, None, as_node="__copy__")` reaches the saver as a `put` whose parent is not the checkpoint that was copied.

## What fails

Treating the put's parent as the source. A saver that compares a put's values with those of the parent it names (as an encryption rule that looks for changed values does) finds other values there, and must not treat the copy as a changed value.

## What works

Look for the copied values in the other checkpoints of the thread. Copying a first checkpoint names no parent at all.

## Why

LangGraph 1.3.5 calls `checkpointer.put(saved.parent_config or patch_configurable(saved.config, {CONFIG_KEY_CHECKPOINT_ID: None}), next_checkpoint, {"source": "fork", ...}, {})`, and `aput` the same way: the config is the source's parent and `new_versions` is empty.[^pregel]

[^pregel]: langgraph 1.3.5, `langgraph/pregel/main.py`.

## Verify

- `tests/integration/test_fence.py` :: `forks from the head's parent, through the read's parent config`
