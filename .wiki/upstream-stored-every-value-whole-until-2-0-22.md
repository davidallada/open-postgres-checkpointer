---
type: gotcha
title: Upstream stored every channel value as a blob row until 2.0.22
description: langgraph-checkpoint-postgres up to 2.0.22 stored every channel value, primitives too, in checkpoint_blobs; 2.0.23 keeps primitives in the JSON, so old threads can have both forms.
tags: [compatibility, serde]
generated: {by: okf-wiki/unknown, at: 2026-12-27T20:00:14Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-27T20:00:14Z, commit: 6f0ea73f4d66}
sources:
  - {id: wheels, resource: "langgraph-checkpoint-postgres 2.0.21, 2.0.22 and 2.0.23 wheels, langgraph/checkpoint/postgres/__init__.py (put)"}
---

# Upstream stored every channel value as a blob row until 2.0.22

## Symptom

On an old thread, a short text, number or enum is a serialized row of `checkpoint_blobs`, while newer checkpoints hold primitives in the checkpoint's JSON. One channel can have both forms.

## What fails

Expecting only text, int, float or bool where JSON would hold them: a row can hold an enum, which the serializer gives back as the enum and not as its text.

## What works

Code that reads such a channel must accept both forms, and enums from the row.

## Why

In 2.0.21 and 2.0.22 `put` does not split values: every changed value goes through `_dump_blobs`. 2.0.23 is the first with `blob_values = {}` and `copy["channel_values"].pop(k)` (`langgraph/checkpoint/postgres/__init__.py:303-308`).[^wheels]

[^wheels]: The `put` method in the 2.0.21, 2.0.22 and 2.0.23 wheels.

## Verify

- none: behaviour of a third-party package
