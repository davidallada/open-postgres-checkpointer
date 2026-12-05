---
type: convention
title: Key every lifecycle statement and in-memory map on (thread_id, checkpoint_ns)
description: Deletes, reclaims, base memories and result maps must key on (thread_id, checkpoint_ns[, checkpoint_id]); subgraph namespaces are minted per invoke; copy_thread reuses checkpoint ids.
tags: [sql, lifecycle, namespaces, subgraphs, data-loss]
generated: {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:45Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:38Z, commit: db6537e999c3}
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:45Z, commit: db6537e999c3}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:16Z, commit: c10cfc9e06e1}
sources:
  - {id: s1, resource: docs/architecture.md, title: "Write rule 5: bases keyed by thread, namespace, channel and version"}
---

# Key every lifecycle statement and in-memory map on (thread_id, checkpoint_ns)

## Rule

Any statement that deletes or reclaims by a scope must match it on both `thread_id` and
`checkpoint_ns` (`EXISTS (… ts.thread_id = x.thread_id AND ts.checkpoint_ns = x.checkpoint_ns)`),
never `thread_id IN (SELECT thread_id …)`. Any Python map built from multi-row results, and the
writer's memory of patch bases, must key on the full scope — `(thread_id, checkpoint_ns,
checkpoint_id)` for rows, plus channel and version for bases — never a bare id or version[^s1].
Lifecycle tests must assert that every surviving checkpoint in every namespace still reads back.

## Why

If a run-deletion statement's cleanup ranges over `thread_id` while its protection set is keyed per
namespace, a namespace holding no checkpoint of the deleted runs is in range of the delete but
contributes nothing to the protection set, so its stored values are swept while its checkpoints
survive — permanently unreadable. This is the normal case, not an edge: a subgraph task's namespace
embeds a task id hashed over the parent checkpoint id, so every `ainvoke` mints a fresh namespace,
and deleting one run of a three-run thread breaks the other two.

`checkpoint_id` is deliberately not globally unique — `copy_thread` preserves ids across threads — so
`alist` keying its maps by bare id can hand one thread's payload to another's checkpoint. Similarly,
two threads whose version strings coincide would decode one thread's patch against the other's base
if the base cache did not key on `(thread_id, checkpoint_ns, channel, version)`[^s1].

## Example

`delete_for_runs`, `prune`, and the patch base cache are the places this applies first.

## Verify

- `docs/architecture.md` :: `Bases are keyed by thread, namespace, channel and version.`
