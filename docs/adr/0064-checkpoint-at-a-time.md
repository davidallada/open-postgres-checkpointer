# ADR-0064 — The checkpoint a thread had at a time is found by `ts`, not by id

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Incident review, support and audits ask what a thread looked like at 14:05. `alist(before=...)`
needs a checkpoint id, not a time. A checkpoint has two times, both from the clock of the process
that ran the graph: `ts`, which LangGraph shows as `created_at`, and the one inside its UUIDv6
`checkpoint_id`. The primary key ends in `checkpoint_id`, so a bound on the id would find the
checkpoint in one probe.

The two times differ, in both directions:

- LangGraph's `create_checkpoint` takes `ts` first, copies the channels, then makes the id. In the
  173 upstream-written checkpoints of our test database `ts` is 4 to 71 µs earlier, and up to
  1.3 ms earlier in a thread with larger values.
- When a run with `durability="exit"` ends, LangGraph keeps the last id and takes a new `ts`. A run
  interrupted, or failed, after a node of 2 s stored a checkpoint whose `ts` is 2 s later than its
  id.
- The id generator never goes back: after the clock is set back, ids go on from the last one and
  `ts` does not.

## Decision

`ext.aget_checkpoint_at(saver, config, at)` (sync: `get_checkpoint_at`) will return the config of
the checkpoint with the highest `checkpoint_id` among those of the thread and namespace whose `ts`
is at or before `at`. One statement walks the primary key backwards from the newest checkpoint and
stops at the first match; Postgres may read a thread of a few checkpoints whole and sort it
instead. It puts no condition on the id's form.

- **Boundary:** inclusive, compared to the microsecond, which is `ts`'s own precision.
- **Time zones:** any aware datetime; a naive one raises `ValueError`.
- **Branches:** the highest id wins, whichever branch it is on, as for LangGraph's "latest".
- **Fence token:** a root config carries the one `alist` gives, so a run from a checkpoint that was
  pruned since is refused instead of starting over from an empty state.

## Alternatives considered

- **A bound on `checkpoint_id` alone** — rejected: it returns the interrupted run's checkpoint for
  a time before that checkpoint was stored, and misses one created exactly at `at`.
- **A bound on the id, then a check of `ts`** — rejected: it still misses a checkpoint whose id is
  later than `at` and whose `ts` is not, and no fixed margin covers a clock set back.
- **Refuse ids that are not UUIDv6** — not needed: `ts` is there whatever the id's form.
- **An index on `ts`** — rejected: every index on `checkpoints` adds a cost to every `put`
  ([ADR-0016](0016-no-run-id-index.md)), for a rare read.
- **The highest `ts` instead of the highest id** — rejected: after a clock was set back it would
  name a checkpoint that `aget_state` did not call the latest.

## Consequences

- A call reads every checkpoint of the namespace newer than `at`, but not
  `checkpoint_blobs` or `checkpoint_writes`.
- `acopy_thread`, `ext.afork_thread` and `ext.aimport_thread` keep ids and `ts`, so a copy answers
  for times before it was made, as its source did.
- A pruned checkpoint cannot be found: the answer is then an older one, or None.
- Clocks that disagree between processes writing one thread show in the answer.

## References

- [ADR-0018](0018-fence-token.md), [ADR-0044](0044-ext-module.md)
