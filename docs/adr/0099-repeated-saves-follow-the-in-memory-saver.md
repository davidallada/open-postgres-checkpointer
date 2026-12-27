# ADR-0099 — Repeated saves and newer parents follow LangGraph's in-memory saver

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

This saver sent upstream's statements for a call that repeats an earlier one, and ended a `DeltaChannel` history where
upstream's walk ends it. LangGraph's `InMemorySaver` does otherwise in four cases, and in each one upstream's result
loses something:

1. A task saves writes again, some to a special channel (`__error__`, `__interrupt__`, `__resume__`, `__scheduled__`)
   and some to others. Upstream then replaces none, so the new resume value or error is lost
   ([langgraph#10077](https://github.com/langchain-ai/langgraph/issues/10077)).
2. A checkpoint saved again under another parent keeps the first one, so its history is read from the wrong branch
   ([langgraph#10078](https://github.com/langchain-ai/langgraph/issues/10078)).
3. A special write saved again keeps its first `task_path`, by which pending writes are ordered (the same issue).
4. A parent whose ID is higher than its child's ends the history without an error, and with it the channel's older
   values ([langgraph#10250](https://github.com/langchain-ai/langgraph/issues/10250)). Checkpoint IDs hold the time, so
   a run that goes on at a host whose clock is behind leaves such a pair.

All four were open upstream on 2026-12-27.

## Decision

- Of a repeated call's writes, those to a special channel are replaced, with their `task_path`. Every other keeps its
  first value.
- A checkpoint saved again takes the parent that the put names. A put that names no parent, or the checkpoint itself,
  keeps the stored one.
- A delta history follows parents of any ID, and ends where the chain ends or loops. So do
  `ext.aget_channel_history` and the walk that tells a prune what to keep.
- A fork, with or without its history, and a rewind still end their walk at a parent newer than its start. A thread's
  latest checkpoint is the one with the highest ID: in a fork that would be this parent and not the fork point, and a
  rewind deletes it. So in a fork at such a checkpoint a `DeltaChannel` holds only the updates since that parent, where
  its source now has them all. A rewind that would cut off its own checkpoint is refused with an error, as before. One
  on another branch, that is older than the rewind's but has a deleted parent, stays, and its history ends there.
  `acopy_thread` copies the whole thread.
- Pages of `ext.aget_channel_history` follow the walk: `before` names the entry that a page starts after. By ID, as
  before, pages would repeat or leave out entries around a parent with the higher one.

## Alternatives considered

- **Stay with upstream until it fixes them** — rejected: each loses data without an error, and rows this saver wrote
  cannot be read by upstream's before `rehydrate` in any case.
- **Take the parent a put names in every case**, as the in-memory saver does — rejected: a script that reads a
  checkpoint, changes it and saves it under the config it read names the checkpoint as its own parent. Its history
  would be cut off, where it works today.
- **Refuse a parent with a higher ID** — rejected: a clock that is behind would stop the run.

## Consequences

- No row changes for a call that repeats none, and no migration.
- Threads already stored are read by the new rule: a history that ended early is now whole, unless a prune has already
  deleted its older part.
- A put that gives a stored checkpoint another parent now changes the thread's history. Upstream ignores it.
- A prune takes the parent from a checkpoint whose parent it deletes. A put of that checkpoint under its old config
  names the deleted parent again. Its history ends there all the same.
- The planner has to expect the walk to end about as early as before. With a plain `<>` it expected no walk to end, and
  a delta history was planned again at each read (57 of the first 60, `measured`), so the statement says the same as
  `greatest(next_id, target) > least(next_id, target)`.
- `PUT_SQL` for a first generation is 4,093 bytes long. psycopg parses a statement of over 4,096 bytes again at every
  call, which `tests/test_sent_statements.py` guards.

## References

- `PUT_SQL`, `_OVERWRITE`, `walk_sql` and `delta_history_sql` in `src/open_postgres_checkpointer/_sql.py`;
  `_OLDER_PARENTS` in `ext/_sql.py`
- `tests/integration/test_saved_again.py`, with the in-memory saver as the reference;
  `tests/integration/test_differential.py`, whose upstream saver runs with the first three corrected
