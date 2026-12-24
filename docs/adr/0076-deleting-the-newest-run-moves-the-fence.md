# ADR-0076 — Deleting a thread's newest run moves the fence

- **Status:** Accepted
- **Date:** 2026-12-24
- **Supersedes:** _none_ (amends [ADR-0074](0074-fence-by-what-the-run-saw.md): a prune can now advance
  the head row's generation)
- **Authors:** project maintainers

## Context

`adelete_for_runs(["A"])` deletes in one snapshot of the thread. When A is the thread's newest run,
another run B may be going on from A's last checkpoint at that moment. After the delete commits, B's
next `put` is refused, because the checkpoint it goes on from is gone. But a `put` of B's that is under
way during the delete was admitted: its own snapshot still shows that checkpoint, and the delete took
no lock that either would wait for. Two losses followed, neither with an error:

1. **A cut history.** The delete keeps the stored values A's last checkpoint names, so plain channels
   survived. It does not keep the checkpoints and writes that a `DeltaChannel` replays. B's thread read
   back without the older messages: 5 of 201 rounds of a real graph run racing the delete, and 110 of
   500 with the delays set to meet more often (`measured`, with scripts not kept here).
2. **A second delete.** While B's `put` was still uncommitted, a second delete on the thread saw neither
   it nor A's checkpoint, and took the values the first had kept for it.

## Decision

A retention operation that deletes a thread's newest root checkpoint first moves the head row to the
newest one that stays, under a new generation, in its own transaction (`RETAIN_HEAD_SQL`). Only
`adelete_for_runs` can delete it: every prune keeps the newest checkpoint.

- **A `put` or write already under way** holds the head row, so the delete waits for it, and then fails
  with `SerializationFailure` before it deletes anything. A retry sees what was written and keeps what
  it reads.
- **A `put` or write that comes during the delete** waits for the delete, then finds a generation that is
  not its token's, and is refused with `ThreadConflictError`.

Two things go by the head's checkpoint id and not its generation, so it moves too: the fence of a saver
before 1.5.1, during a rolling deploy, and a retry of the `put` that stored the deleted checkpoint, which
used to bring it back. The row keeps its time: a delete is not activity, so expiry does not start
again. The exception is a head that moves up, to a checkpoint upstream wrote after our last `put`, or one
of ours stored out of id order. A sweep spares a thread with a checkpoint newer than its head, and would
no longer see one, so the time starts again, as when the sweep moves the head itself.

## Alternatives considered

- **Keep the history as well as the values** — rejected: on a `DeltaChannel` graph that is every
  checkpoint of the run since the last snapshot, so deleting the newest run would often delete nothing.
- **Look for the parent again in the `put`, after its lock** — rejected: every `put` would pay for a
  rare maintenance call.
- **Retry inside the call** — rejected: `aprune` and this call already raise `SerializationFailure` and
  leave the retry to the caller. A second place to retry would need its own bound.
- **Delete the head row and insert it again**, so that a waiting `put` without a token finds none —
  rejected: it needs two more privileges, and still admits the `put` that matters, a first run's that
  names only new versions.

## Consequences

- `adelete_for_runs` raises `SerializationFailure` when a run writes to the thread's root while its
  newest run is deleted. Before, that passed in silence. The threads before it stay done, and calling
  again is safe.
- A run that read the thread before such a delete is refused whichever checkpoint it read, also when it
  forks from one that stays. `arewind_thread` does the same ([ADR-0062](0062-rewind-thread.md)).
- Deleting older runs is as before: the newest checkpoint stays, the head row is not touched, and a live
  run goes on.
- A sweep that had picked the thread before such a delete skips it, and a later pass finds it, if the
  checkpoint that is newest then matches the sweep's filter.
- A role that only runs `adelete_for_runs` now needs `SELECT` and `UPDATE` on `opc_thread_head` and
  `USAGE` on `opc_head_seq`.
- **Not covered:**
  - a `put` without a token: a thread's first run, when it is itself the run being deleted;
  - a subgraph with a history of its own (`checkpointer=True`), whose puts the fence does not see
    ([ADR-0077](0077-a-subgraphs-own-history-outlives-its-run.md));
  - a thread upstream created after `setup()` and our saver has not written or seeded, which has no head
    row to lock;
  - a fork from an older checkpoint that is being deleted while the newest stays, as before.

## References

- [architecture.md §7](../architecture.md#7-lifecycle), [fence-and-expiry.md §2](../design/fence-and-expiry.md)
- `tests/integration/test_delete_for_runs.py`
