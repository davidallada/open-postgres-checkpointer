# ADR-0077 — A subgraph's own history outlives the run that stored it

- **Status:** Accepted
- **Date:** 2026-12-24
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A subgraph compiled with `checkpointer=True` keeps one history per thread, in one namespace. Each call
goes on from the newest checkpoint there, whichever run stored it. `adelete_for_runs` deleted that
checkpoint with its run:

1. **Nothing running.** Run A called the subgraph, run B did not. Deleting A deleted the only state the
   subgraph had, and its next call began from nothing. The thread's own channels still held what A did.
2. **A run going on from it.** Run B's subgraph had read A's checkpoint when A was deleted. The one it then
   stored read back without its older `DeltaChannel` values, and later runs went on from it. The fence
   does not see a subgraph's puts ([ADR-0017](0017-fence-scope.md)).

## Decision

While a thread's newest root checkpoint stays, `adelete_for_runs` also keeps the newest checkpoint of each
subgraph with a history of its own. When the newest root checkpoint goes, the subgraph's history goes back
with it, as before.

Such a subgraph is known by its namespace, which has no task id (no `:`), as in `ext/age.py`. The kept
checkpoint is closed over like any other, so its values and its `DeltaChannel` history stay.

## Alternatives considered

- **Keep it always** — rejected: after deleting the newest run, the thread would forget that run and its
  subgraph would not.
- **Keep only a checkpoint not younger than the newest root one**, so that what the subgraph of a refused run
  stored goes with that run — rejected: a run that resumes and stops at an interrupt again saves no root
  checkpoint either. Deleting it while the next one resumed cut that one's `DeltaChannel` values, in silence,
  in 5 of 30 rounds (`measured`, with a script not kept here).
- **Refuse a subgraph's `put` when its parent is gone** — rejected: a `put` without a token would then be
  refused where upstream stores it, which the differential test catches, and a subgraph's reads hand out no
  token. It would not help the first case.
- **Keep the state each kept root checkpoint saw**, as the prune by age does, so that a run from an older
  checkpoint finds it too — not now: almost every delete would then keep one checkpoint of the deleted run
  for each such subgraph.

## Consequences

- A checkpoint of a deleted run can stay until a later run calls the subgraph and the run is deleted again.
  This is retention, not erasure ([ADR-0012](0012-delete-for-runs-not-erasure.md)). What the subgraph of a
  refused run stored stays the same way.
- **The order of two deletes matters.** Run B called the subgraph and the newest run C did not. Deleting B
  and then C leaves what B's subgraph stored, since the second call does not name B. Deleting both in one
  call, or C first, goes back to the state before B. If no root checkpoint is left, naming B once more
  deletes the rest.
- `ext.arewind_thread` to a checkpoint from before the kept one can refuse, because the kept one no longer
  has its parent. It already did so when a later run had called the subgraph.
- **Not covered:**
  - a run that has saved no root checkpoint yet, when the newest one is deleted under it: with
    `durability="exit"`, in the first step after a resume, or while its first save is still under way. The
    run is refused ([ADR-0076](0076-deleting-the-newest-run-moves-the-fence.md)), but what its subgraph stored
    can lack its older `DeltaChannel` values;
  - a run started from an older checkpoint, whose subgraph state was the deleted run's.

## References

- [architecture.md §7](../architecture.md#7-lifecycle)
- `tests/integration/test_delete_for_runs.py`
