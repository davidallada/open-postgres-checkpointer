---
type: gotcha
title: Moving a thread's head up must also restart its idle clock, or sweeps misjudge it
description: "asweep_expired deletes a live thread after adelete_for_runs moves its head up: head_id and touched_at must move together, as the sweep's own refresh does."
tags: [lifecycle, concurrency, sql]
generated: {by: okf-wiki/unknown, at: 2026-12-24T15:55:19Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:08Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-24T15:55:19Z, commit: 306395a3f1a6}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: "SWEEP_THREAD_SQL: refreshed CTE sets touched_at and head_id = c.newer_root; seq unchanged"}
  - {id: s2, resource: tests/integration/test_sweep.py, title: test_a_thread_upstream_wrote_last_expires_one_idle_period_later and its tokenless-put and lagging-clock siblings}
  - {id: s3, resource: docs/design/s5-fence-expiry.md, title: fence expiry design; commit 83e691d made the sweep refresh the clock of a thread with a newer upstream checkpoint}
  - {id: s4, resource: src/open_postgres_checkpointer/_sql.py, title: "RETAIN_HEAD_SQL: commit 90e3bfc moved head_id and kept touched_at; commit 306395a sets touched_at when the head moves up"}
  - {id: s5, resource: tests/integration/test_sweep.py, title: test_e2_9_holds_after_a_delete_moved_the_head_to_what_upstream_wrote}
  - {id: s6, resource: docs/adr/0076-deleting-the-newest-run-moves-the-fence.md, title: deleting the newest run moves the fence; a delete is not activity}
---

# Moving a thread's head up must also restart its idle clock, or sweeps misjudge it

## Symptom

A thread whose newest root checkpoint sorts above its `opc_thread_head.head_id` is refreshed by every
idle sweep pass and never expires, so retention silently stops for it[^s1]. The reverse slip deletes
live data: a delete that moves the head up to a checkpoint upstream wrote, but keeps the old
`touched_at`, lets the next idle sweep delete the whole thread[^s4].

## What fails

The refresh set only `touched_at`. The next pass finds the same "newer" checkpoint, refreshes it again,
and never deletes the thread[^s1]. Lagging heads come from upstream writing a thread last during a
rolling deploy, tokenless puts committing out of id order, and a fenced put from a lagging clock[^s2].

`RETAIN_HEAD_SQL` (`adelete_for_runs` deleting a thread's newest run) moved `head_id` to the newest
checkpoint left and kept `touched_at`. Observed on commit 90e3bfc: head at 01, thread idle two hours,
upstream's 02 and 03 written, 03's run deleted. `asweep_expired(1h)` then deleted the whole thread, and
`asweep_thin` pruned it too[^s4].

## What works

The sweep's refresh sets `head_id` to the newest root checkpoint, sets `touched_at`, and keeps `seq`[^s1].
The thread is then swept one idle period after its last write[^s2]. Keeping `seq` means a head token
read earlier still matches[^s1]. The refresh also moves the clock: before that, a thread upstream kept
writing was picked first by every sweep and starved the others[^s3].

Commit 306395a makes `RETAIN_HEAD_SQL` set `touched_at = now()` only when the new head sorts above the
old one[^s4]. A head that moves down or stays keeps its time on purpose, because a delete is not
activity[^s6]. `test_e2_9_holds_after_a_delete_moved_the_head_to_what_upstream_wrote` covers the moved-up
case[^s5]; it fails when that expression keeps `touched_at`, as observed on 90e3bfc[^s4].

## Why

The sweep spares a thread only while a root checkpoint is newer than `head_id`[^s1]. A refresh that
moves the clock alone leaves that test true on every pass. A delete that moves the head up past
the newer checkpoint leaves the sweep no newer root, so it judges the thread by the old `touched_at`[^s4].

Inferred: the archive's delete (`src/open_postgres_checkpointer/ext/_sql.py`) uses the same `newer_root`
rule, so a head moved up with the old time would mislead it the same way. Not run.

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `head_id = c.newer_root`
- `src/open_postgres_checkpointer/_sql.py` :: `RETAIN_HEAD_SQL`
