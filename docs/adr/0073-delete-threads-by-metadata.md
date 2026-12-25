# ADR-0073 — Delete every thread with a checkpoint whose metadata matches

- **Status:** Proposed (one point later amended: a timeout no longer ends the call, by
  [ADR-0087](0087-bulk-commands-go-on-past-a-thread.md))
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

The match sees only the checkpoints still stored. When a thread's early runs passed the key and its
last did not, pruning (`aprune`, `asweep_thin`, `aprune_older_than`) or a fork without history can leave no
checkpoint that names the user. The thread is not found and stays readable, and the dry run does not
name it. The documentation says to pass the key on every run, from before the first prune, or to keep a
list of each user's thread ids. That list is the only complete one if history was ever pruned while
some runs left the key out.

## Alternatives considered

- **Match the latest root checkpoint, as `alist_threads` and the sweeps do** — rejected: that is the
  silent miss this is for. A sweep that misses a thread keeps it a little longer; this would keep it
  for good.
- **Skip threads that also hold another user's metadata** — rejected: it would leave the user's data
  behind, and what makes two values different users is the application's to say. The dry run
  prints thread ids only, so it does not show that a thread is shared: the application checks the ids
  against its own records.
- **A GIN index on metadata** — rejected: every put would maintain it, for a call that is rare.
- **One transaction for all threads** — rejected: it would hold the locks of every thread until the last
  is deleted, and one collision would undo it all.
- **Check the match again under the delete's lock** — rejected: it needs a delete statement of its own.
  A thread stops matching only when its matching checkpoints are deleted.

## Consequences

- Each call reads `checkpoints`, at most once. A plan test holds it to that.
- A thread that starts to match after a call picked its threads can be missed. The application stops the
  user's runs first and ends with a dry run that names nothing.
- A thread none of whose stored checkpoints carries the key is not found, whether no run passed it or
  pruning deleted the ones that did. A dry run that names nothing does not prove that nothing of the
  user's is left.
- Values match by type: `{"user_id": 42}` does not match a stored `"42"`.
- An error other than a collision, a `lock_timeout` say, ends the call without a report of the threads
  already deleted. Running it again is safe, since those no longer match.

## References

- `src/open_postgres_checkpointer/ext/matching.py`, `MATCHING_THREADS_SQL` in
  `src/open_postgres_checkpointer/ext/_sql.py`
- [ADR-0025](0025-thread-listing-only.md), [ADR-0051](0051-retention-by-metadata-and-thinning.md)
