# ADR-0073 — Delete every thread with a checkpoint whose metadata matches

- **Status:** Proposed
- **Date:** 2026-12-23
- **Supersedes:** _none_ (extends [ADR-0059](0059-destructive-commands.md))
- **Authors:** project maintainers

## Context

Closing an account means deleting all of a user's threads. The way to find them was
`alist_threads(filter={"user_id": ...})`, which matches a thread's latest root checkpoint only. A
thread whose last run left `user_id` out is not listed, and so survives with nothing said.

LangGraph copies config `metadata` into each checkpoint a run writes, so any checkpoint of a thread
can be the one that names the user.

## Decision

`ext.adelete_threads_matching(saver, filter)` deletes every thread of which any checkpoint, in any
namespace, has metadata containing `filter`.

- One new read-only statement picks a page of thread ids after a cursor. Each thread then goes through
  `adelete_thread`, with its locks and in its own transaction. One whose delete collides with another
  transaction is reported, and the pass goes on.
- An empty filter is refused in Python too, not only on the command line: every thread matches it.
- `dry_run=True` runs the same statement and names the same threads.
- `opc delete --filter JSON` follows ADR-0059: without `--yes` it prints the threads and exits with 2.
  `--dry-run` asks for that same preview, and so exits with 0. If a thread failed it exits with 1,
  since data that was to be deleted is still there.

A copied, forked or imported thread keeps its source's metadata, so it matches the source's user as
well as its own. It is deleted with either.

## Alternatives considered

- **Match the latest root checkpoint, as `alist_threads` and the sweeps do** — rejected: that is the
  silent miss this is for. A sweep that misses a thread keeps it a little longer; this would keep it
  for good.
- **Skip threads that also hold another user's metadata** — rejected: it would leave the user's data
  behind, and what makes two values different users is the application's to say. The dry run shows them.
- **A GIN index on metadata** — rejected: every put would maintain it, for a call that is rare.
- **One transaction for all threads** — rejected: it would hold the locks of every thread until the last
  is deleted, and one collision would undo it all.
- **Check the match again under the delete's lock** — rejected: it needs a delete statement of its own.
  A thread stops matching only when its matching checkpoints are deleted.

## Consequences

- Each call reads `checkpoints`, at most once. A plan test holds it to that.
- A thread that starts to match after a call picked its threads can be missed. The application stops the
  user's runs first and ends with a dry run that names nothing.
- A thread that never carried the key is not found.

## References

- `src/open_postgres_checkpointer/ext/matching.py`, `MATCHING_THREADS_SQL` in
  `src/open_postgres_checkpointer/ext/_sql.py`
- [ADR-0025](0025-thread-listing-only.md), [ADR-0051](0051-retention-by-metadata-and-thinning.md)
