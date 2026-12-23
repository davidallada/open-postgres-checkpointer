---
type: convention
title: Guard tests and fuzz oracles must be able to fail
description: A fuzz oracle must compute the goal independently, never restate the SQL's predicate; and restore a mutation check from a saved copy, never a git restore on a branch carrying other work.
tags: [testing, fuzz, mutation-testing, git, dependencies]
generated: {by: okf-wiki/unknown, at: 2026-12-23T19:16:45Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:20Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-07T22:32:37Z, commit: dc6f4d410cc0}
  - {by: okf-wiki/unknown, at: 2026-12-23T19:15:48Z, commit: 600679e023c8}
  - {by: okf-wiki/unknown, at: 2026-12-23T19:16:02Z, commit: 600679e023c8}
  - {by: okf-wiki/unknown, at: 2026-12-23T19:16:45Z, commit: 600679e023c8}
sources:
  - {id: s1, resource: tests/integration/test_differential.py, title: Sabotage tests proving the differential oracle fails when a defect is injected}
  - {id: s2, resource: .devcontainer/devcontainer.json, title: Container-only .venv named volume}
  - {id: s3, resource: tests/integration/test_core_ops.py, title: test_typed_metadata_filters_match_upstream (TYPED_METADATA is in tests/integration/_lifecycle.py)}
  - {id: s4, resource: src/open_postgres_checkpointer/_patch.py, title: "PATCH_FRACTION: a patch above this share of its base is stored as a full copy"}
  - {id: s5, resource: "Probe on langgraph 1.2.25, 2026-12-23, not committed", title: "opc_blob_patch rows of 24 threads with the same ten turns, random and fixed message ids"}
---

# Guard tests and fuzz oracles must be able to fail

## Rule

Mutation-check every guard test: break the thing it guards, see it fail, restore it, see it pass, and
put that evidence in the PR. For generated inputs, assert a floor on how often the generator reaches
the tested state. Further traps:

1. **An oracle must compute the goal, not the rule.** Derive the expected answer by an independent
   method (e.g. a BFS over the parent map), never by re-expressing the implementation's predicate
   in Python. Before trusting an equivalence comparison, tally how often its compared sets are
   non-empty.
2. **Restore a mutation from a saved copy.** Before mutating a file for a mutation check, save it
   (e.g. `cp` to a scratch directory) and restore from that copy. Never restore the file from git
   on a branch that already carries your uncommitted change.
3. **Mutate installed dependencies inside the dev container.** Each worktree has its own `.venv`
   volume (`.devcontainer/devcontainer.json`)[^s2]; a host-side edit never reaches the code under test,
   so the "failing" run passes. Edit the container's `.venv` from inside the container.
4. **Use a hex sentinel id.** `~` sorts before hex under the database collation; a mutation using it
   emptied every read and failed for the wrong reason.
5. **Take a metadata-filter oracle from upstream's SQL, not Python.** Python's `True == 1`, so a
   flat-key Python containment check can answer wrongly.
   `test_typed_metadata_filters_match_upstream` compares 14 filters against upstream's alist[^s3].

6. **Compare what is read, not how it is stored.** Threads with the same turns can hold different
   numbers of patches: random message ids move a patch across `PATCH_FRACTION`[^s4]. Of 24 threads with
   the same ten turns, 8 had 10 rows in `opc_blob_patch` and 16 had 11; with fixed ids all had 10[^s5].
   Assert equal reads, and that there are some patches.

## Why

An oracle that restates the buggy SQL (for example `max(children[victim])` instead of a full
breadth-first descendant walk) reports 100% green over an implementation that silently forks
history on deeper subtrees. Similarly, an equivalence check comparing two sets that are always empty
cannot fail, and refusal tests that synthesize rows without the required metadata pass vacuously.

Restoring a mutated file from git risks reverting an in-flight fix along with the mutation.

## Example

`tests/integration/test_differential.py` includes explicit sabotage checks that inject known defects
and assert the oracle catches them[^s1].

## Related

- [Integration tests stay portable across hosts](./integration-tests-portable-across-hosts.md): the
  other rule for keeping the integration suite honest across hosts.

## Verify

- `.devcontainer/devcontainer.json` :: `open-postgres-checkpointer-venv`
