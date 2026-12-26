# ADR-0061 — Listing a thread's checkpoints without their values

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A history panel, an undo menu or a branch picker needs each checkpoint's id, parent and metadata.
`alist` and `aget_state_history` are the only way to list them, and both fetch and decode every
channel value of every checkpoint they return.

## Decision

`ext.alist_checkpoints(saver, config, *, filter, before, limit)` (sync: `list_checkpoints`) will
yield a `CheckpointInfo(config, parent_config, metadata, created_at)` for each checkpoint `alist`
yields for the same arguments, in the same order. It reads `checkpoints` and the thread's head row,
never `checkpoint_blobs` or `checkpoint_writes`. Small values that LangGraph keeps inline sit in the
`checkpoints` row; they are not returned. In one namespace each page is one statement that starts at
a cursor and reads the primary key backwards until the page is full. When a page takes nearly the
whole thread, Postgres may read all of it and sort instead. Without a namespace it reads the
matching keys first and then loads entries by key, as `alist` does.

The filter is written as `CASE WHEN metadata @> … THEN 1 ELSE 0 END <> 0`. With a plain `@>` and a
generic plan, Postgres expects almost no match, and reads and sorts the whole thread for each page:
4,000 rows for a page of 5 in our test. Written this way, a filtered page gets the plan of an
unfiltered one.

The configs are `alist`'s, with its fence token on root checkpoints.

## Alternatives considered

- **No token, as in `alist_threads`** ([ADR-0027](0027-listing-shape.md)) — rejected. A run takes
  its token from its own read, so the listed one counts only when that read finds nothing: the
  checkpoint was pruned or its thread deleted since it was listed. With `alist`'s token such a run
  raises `ThreadConflictError`. Without one it would start over from an empty state, in a thread
  that may still hold newer checkpoints. `alist_threads` lists threads to continue, where starting
  over is what the application wants; an entry here names one checkpoint to go back to.
- **An option on `alist` to leave the values out** — rejected: `alist` is the base contract, and
  its `CheckpointTuple` has nowhere to say that the values are missing.
- **Only the root namespace** — rejected: a subgraph's history is listed the same way, and
  `alist`'s meaning of `config` is the one callers know.
- **Share the code that turns the arguments into predicates with `alist`** — not now: it would edit
  the base read path to save about fifteen lines. A test compares the two over every argument.

## Consequences

- An entry's `config` can replace one from `alist` or `aget_state_history` in `aget_tuple`, in
  `before` and in a graph run.
- Each listed checkpoint costs one more primary-key probe, for the head row the token needs.
- A filter is checked against each checkpoint's metadata, newest first, until the page is full, so
  one that matches few checkpoints can read the whole namespace. No index is added
  ([ADR-0016](0016-no-run-id-index.md)).

## References

- [ADR-0018](0018-fence-token.md), [ADR-0044](0044-ext-module.md)
