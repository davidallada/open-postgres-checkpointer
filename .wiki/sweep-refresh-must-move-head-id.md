---
type: gotcha
title: Idle sweep must move a lagging head, or the thread never expires
description: Idle sweep refresh of a thread with a newer root checkpoint must also move head_id, or every pass finds it again and it never expires; keep seq so earlier tokens still match.
tags: [lifecycle, concurrency, sql]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:31:08Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:08Z, commit: 64a390cebd3b}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "SWEEP_THREAD_SQL: refreshed CTE sets touched_at and head_id = c.newer_root; seq unchanged"}
  - {id: s2, resource: tests/integration/test_fence_expiry.py, title: test_a_thread_upstream_wrote_last_expires_one_idle_period_later and its tokenless-put and lagging-clock siblings}
  - {id: s3, resource: docs/design/s5-fence-expiry.md, title: fence expiry design; commit 83e691d made the sweep refresh the clock of a thread with a newer upstream checkpoint}
---

# Idle sweep must move a lagging head, or the thread never expires

## Symptom

A thread whose newest root checkpoint sorts above its `opc_thread_head.head_id` is refreshed by every
idle sweep pass and never expires, so retention silently stops for it[^s1].

## What fails

The refresh set only `touched_at`. The next pass finds the same "newer" checkpoint, refreshes it again,
and never deletes the thread[^s1]. Lagging heads come from upstream writing a thread last during a
rolling deploy, tokenless puts committing out of id order, and a fenced put from a lagging clock[^s2].

## What works

The refresh also sets `head_id` to the newest root checkpoint and keeps `seq`[^s1]. The thread is then
swept one idle period after its last write[^s2]. Keeping `seq` means a head token read earlier still
matches[^s1].

The refresh also moves the clock. Before that, a thread upstream kept writing was picked first by every
sweep and starved the others[^s3].

## Why

The sweep's "newer root than head" test is the only thing that moves the head, so a refresh that moves
the clock alone leaves that test true on every pass. Inferred from the SQL, not reproduced here.

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `head_id = c.newer_root`
