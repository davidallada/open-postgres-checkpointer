# ADR-0068 — Deleting checkpoints by age

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

The sweeps act on idle threads only, and `aprune(keep_last=N)` counts checkpoints and keeps one per
run ([ADR-0014](0014-thinning.md)). A thread in daily use whose runs carry a `run_id` therefore
keeps some history of every run for good, and "keep 30 days of history" cannot be said.

`saver._retain` deletes what a policy does not pick, and keeps what the picked checkpoints read. Its
rows carry no time, and the statement that returns them is shared with `aprune` and
`adelete_for_runs`.

## Decision

`ext.aprune_older_than(saver, thread_ids, age, *, keep_last=1)` (sync: `prune_older_than`) will
delete the checkpoints older than `age` and return how many it deleted. It first reads the keys of
the thread's old checkpoints in a statement of its own, then hands `_retain` a policy that gives up
only those. No existing statement changes, and the delete is `aprune`'s.

- **Which time counts:** the checkpoint's `ts` against the database's `now()`, as elapsed time.
  Subtracting an interval of days from `now()` would count calendar days in the session's time zone,
  and delete an hour early across a change to summer time. A run saved with
  `durability="exit"` keeps an id made before its last node ran and takes a new `ts` when it ends,
  so the time in the id can make a checkpoint look older than it is. A checkpoint with no `ts` is
  kept.
- **Clock skew:** `ts` is the clock of the process that ran the graph. One that is behind has its
  checkpoints deleted early by as much, one that is ahead late. The latest `keep_last` are kept
  whatever the clocks say.
- **Each run's last checkpoint is not kept.** Keeping it is what stops `aprune(keep_last=N)` from
  bounding a thread's history by time.
- **Two more things are kept,** because an age cut can fall between them and what uses them:
  - the root checkpoint a subgraph call started from, while the call has a checkpoint younger than
    `age`. `_retain` drops a call with its root checkpoint, and a call that waited for an answer
    longer than `age` would lose what it stored since;
  - for a subgraph compiled with `checkpointer=True`, its newest checkpoint before each kept root
    checkpoint. LangGraph starts the subgraph from it when a run goes on from that root one.
- **Beside a live run:** as `aprune`. A checkpoint stored after the old keys were read is not among
  them, so it is kept. `SerializationFailure`, `ForeignKeyViolation` and `DeadlockDetected` leave
  the thread as it was, and calling again is safe.

## Alternatives considered

- **An option on `aprune`** — rejected: `aprune` is the base contract, and its `keep_last` means
  "and each run's last". The same word would mean two things depending on another argument.
- **Add the time to `RETAIN_CHECKPOINTS_SQL`** — rejected: it changes a statement that `aprune` and
  `adelete_for_runs` run, to save one read per thread.
- **A cut computed by the caller's clock** — rejected: the sweeps use the database's clock
  ([ADR-0019](0019-expiry-model.md)), and one clock for all callers is easier to reason about.
- **Pick the threads too, as the sweeps do** — not now: no index finds threads by their oldest
  checkpoint, so it would read every checkpoint. `alist_threads` gives the caller the ids.

## Consequences

- A thread is read twice when it has old checkpoints, once when it has none.
- A `DeltaChannel` thread keeps the chain back to a snapshot, so some checkpoints outlive `age`
  ([ADR-0013](0013-lifecycle-keeps-delta-chains.md)). This is retention, not erasure
  ([ADR-0012](0012-delete-for-runs-not-erasure.md)).
- A subgraph call whose root checkpoint is not stored is not dropped: it keeps its latest
  `keep_last` checkpoints, as under `aprune`.

## References

- [ADR-0044](0044-ext-module.md), [ADR-0051](0051-retention-by-metadata-and-thinning.md)
