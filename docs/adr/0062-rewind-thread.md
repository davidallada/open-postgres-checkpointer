# ADR-0062 — Rewind a thread in place by deleting what came after

- **Status:** Proposed
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

"Undo the last turn" and "edit a message and send it again" want the same `thread_id` to go on
from an earlier checkpoint. LangGraph's time travel does that by adding a branch: the abandoned
checkpoints stay in the history, and a client that lists it sees them. `ext.afork_thread`
([ADR-0054](0054-fork-without-history.md)) leaves them behind, under a new thread id.

Deleting them has traps. A read returns the root checkpoint with the highest id, whatever branch it
is on. LangGraph stores a run's input, task results, errors, interrupts and resume answers as
pending writes on the checkpoint the step started from, so the target holds writes of the undone
run; task ids are derived from the checkpoint, so a new run would find the old results under its own
ids. A subgraph with `checkpointer=True` goes on from its own latest checkpoint, not from one its
parent names. And the fence admits a put whose parent is the head
([ADR-0017](0017-fence-scope.md)), which a stale run that read the target would pass once the target
is the head again.

## Decision

`ext.arewind_thread(saver, config)` puts the thread back to the moment the root checkpoint `config`
names was saved, in one transaction on the existing tables:

- **Newest wins.** It deletes every root checkpoint with a higher id, on any branch.
- **Subgraphs.** It deletes every subgraph checkpoint with a higher id, or whose
  `metadata.parents['']` is the target or higher. The id rule is the one LangGraph's own replay uses
  to find a subgraph's checkpoint, and needs no root checkpoint to match, so it holds under
  `durability="exit"`, where the root a subgraph names is never stored.
- **Pending writes.** It deletes those of the deleted checkpoints, all of the target's own, and
  those of the last checkpoint left of a subgraph with a history of its own when a deleted
  checkpoint went on from it. The step after the target runs again whole, as in time travel: an
  answered or open `interrupt()` asks again.
- **Fence.** It locks the head row as `adelete_thread` does, so a put or write under way commits
  first and is deleted. It moves the head to the target under a new generation, claimed
  ([ADR-0047](0047-fence-aput-writes.md)) by an id no read is given. A token from before matches
  neither. A read from after goes on.
- **Prunes.** It rewrites the checkpoints the next run goes on from, and their `DeltaChannel`
  ancestors, with what they hold. A prune takes no head lock and keeps the newest checkpoints, which
  the rewind deletes; this makes one of the two fail with `SerializationFailure`.
- **A pruned thread is refused**, with `CheckpointerError`, when the target's `DeltaChannel` values
  can no longer be replayed, or when a subgraph's own history may have lost the checkpoint it was at.
- **`dry_run=True`** does the same work and rolls it back.

## Alternatives considered

- **Keep the target's pending writes, or refuse a target that has any** — rejected: the next turn's
  input is one of them on a `DeltaChannel` thread, so keeping them replays the undone turn and
  refusing them refuses the common case. Nothing stored tells a write made before the undone run
  from one it made, such as an interrupt from its answer.
- **Delete only the target's descendants** — rejected: a newer checkpoint on another branch would
  be the thread's latest.
- **Mark checkpoints as undone and hide them from reads** — rejected: it changes the read
  statements, and upstream's readers would still see them.
- **`adelete_for_runs` for the undone runs** — rejected: it needs `run_id`s, leaves the target's
  writes, and never moves the head.
- **Fence subgraph puts too** — rejected here: it changes the statement every `put` runs.

## Consequences

- The undone turns are gone; there is no redo. Fork first to keep them.
- A run still going when its thread is rewound is refused at its next root put or write. Its
  subgraphs' puts and writes, and puts without a token, are not fenced, as after `adelete_thread`,
  so the application should stop the run first. A second rewind deletes what one left.
- A saver of a release before 1.1.0 knows no claims, so during a rolling deploy its stale run that
  read the target is admitted.
- An interrupt that was open at the target is not shown by `aget_state` until the step runs again.
- A thread cut by `adelete_for_runs` can be refused though its subgraph's state is intact: the
  tables do not say which checkpoint went.
- A dry run holds the head row's lock while it works, so a put to the thread waits for it.
- Core's delete statement for a prune also deletes the stored values here, so what a kept patch
  rests on is decided in one place.

## References

- [ADR-0018](0018-fence-token.md), [ADR-0020](0020-head-rows-for-upstream-threads.md),
  [ADR-0044](0044-ext-module.md); [architecture.md §7](../architecture.md#7-lifecycle)
- `src/open_postgres_checkpointer/ext/rewind.py`, `tests/integration/test_ext_rewind.py`
- langgraph 1.2.25: `pregel/_loop.py` (`_first`, `_put_exit_delta_writes`),
  `_internal/_replay.py` (`ReplayState`)
