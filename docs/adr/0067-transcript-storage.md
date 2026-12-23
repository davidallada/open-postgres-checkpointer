# ADR-0067 — Transcripts are stored in tables of our own

- **Status:** Proposed
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

`langgraph` 1.3.3 has a beta channel, `TranscriptChannel`, for a message list. With
`langgraph-checkpoint` 4.4.0 it hands `put` a `_TranscriptWrite`: the messages this checkpoint
adds, and a pointer to the transcript they belong to. A saver stores each message once, keeps only
the pointer `(transcript_id, head)` as the channel's value, and returns the messages from
`get_transcript`. An edit or a run from an old checkpoint starts a fork, which shares the first
`fork_seq` entries of its parent. The rules are in the docstring of `_TranscriptWrite`
(`langgraph/checkpoint/serde/types.py`).

This package allows those versions, and its saver did not know the type. With the default
serializer the put raised a `TypeError`. With a serializer that pickles, the first run was stored
and every later read of the thread failed.

## Decision

We will store transcripts in three tables of our own, written in the same transaction as the
checkpoint, and hold every put to upstream's rules.

- `opc_transcript`: one row per transcript, with its parent and `fork_seq` when it is a fork.
- `opc_transcript_entry`: one row per message, serialized by the saver's serializer and compressed
  as a pending write is.
- `opc_transcript_ref`: one row per stored pointer, keyed as its row in `checkpoint_blobs`. The
  pointer there is serialized, so SQL cannot read it. This row tells a delete, prune or copy which
  transcripts a checkpoint reads.

They are migrations 10 to 12. Nothing in upstream's tables changes. No foreign key leads from them
to upstream's tables or to `opc_thread_head`, because that would add a trigger to rows every graph
writes and deletes.

A put without a transcript sends the one statement it sent before. A put with one is a transaction:
it takes its locks, reads what the rules need, checks them, runs the same put statement and adds the
entries. A refused put rolls back and stores nothing. The locks:

- `opc_transcript` in `ROW EXCLUSIVE` mode, first. `rehydrate` takes it in `SHARE` mode to look for a
  transcript and set its switch in one transaction. So a put under way is seen, and a later one is
  refused.
- An advisory lock for the thread and namespace, so two puts cannot append at the same place.
- The thread's head row, `FOR KEY SHARE`, as a pending write does. A rewind, delete or sweep waits for
  the put, or the put reads what it left.

The delete of unread transcripts is part of `RETAIN_DELETE_SQL`, the one statement behind `aprune`,
`adelete_for_runs`, `ext.aprune_older_than`, thinning and rewind.

What each operation does with a transcript:

| Operation | Behaviour |
| --- | --- |
| `aput`, `aget_transcript` and their sync forms | supported, on `langgraph-checkpoint` 4.3 too, where no channel uses them |
| `adelete_thread`, `asweep_expired` | delete it with the thread |
| `aprune`, `adelete_for_runs`, `ext.asweep_thin`, `ext.aprune_older_than` | delete each transcript that no checkpoint left reads, itself or through a fork |
| `ext.arewind_thread` | the same, and delete the undone messages of a transcript that is still read |
| `acopy_thread`, `ext.afork_thread` | copy what the copied checkpoints read, and no more |
| `ext` export, both bundle versions | **refused** with `CheckpointerError`: a bundle has no place for the messages yet |
| `ext.aarchive_expired` | stops with that error at the first thread holding one, before it deletes the thread |
| `rehydrate` | **refused** with `CheckpointerError` while any thread holds one; nothing is changed, its switch included |
| a put in full-copies mode, or after `rehydrate` ran | **refused** with `CheckpointerError`: upstream's saver could not read it |

## Alternatives considered

- **Refuse `TranscriptChannel` clearly, and store nothing** — what the saver did before this
  decision, which replaces it.
- **Store the whole message list as the channel's value** — rejected: the put gets only the new
  messages, so each put would have to read the list back, and the channel restores itself only
  from a pointer or a plain list, not from entries.
- **Keep the entries in `checkpoint_blobs` or `checkpoint_writes`** — rejected: upstream's
  statements read and delete those rows by rules that do not know transcripts.
- **Key the transcript tables to `checkpoint_blobs` with `ON DELETE CASCADE`** — rejected: every
  graph's deletes would pay for the trigger, and one entry is read through many pointers.
- **Trim the entries after the last pointer in a prune** — rejected for now: it would race a put
  that appends after them, and no foreign key stops that race. A rewind does trim them, because it
  holds the head row. A prune takes no lock on it.

## Consequences

- A long conversation stores each message once. Its pointer is stored as it is, never as a patch.
- `rehydrate`, the promised way back to upstream's saver, is all or nothing: while one thread of the
  database holds a transcript, no thread can be rolled back. The threads holding one must be deleted
  first. This is the main reason to leave the ADR Proposed.
- A graph cannot go back either. Once a thread holds a transcript, running it with a plain
  `add_messages` channel, or reading its state so, raises `NotImplementedError` in `langgraph`, on
  this saver too. The graph's other threads are not affected.
- A database role that has rights on named tables only needs them on the three new tables, whether or
  not a graph uses the channel. Until then `adelete_thread`, `asweep_expired`, `aprune`,
  `acopy_thread`, and in `ext` the fork, rewind and export, fail with `InsufficientPrivilege`. Puts
  without a transcript and reads go on.
- After a prune, a transcript that is still read keeps every entry, also those only a deleted
  checkpoint read. An application that deletes a run to erase its messages must know this: the
  messages of a run that appended to a shared transcript stay until the transcript goes.
- Every delete, sweep, copy and prune now also looks in the three tables, for every graph. They are
  empty unless a graph uses the channel. For a prune of a 90-checkpoint thread, one local run measured
  about 0.15 ms more planning and 0.2 ms more execution (0.40 and 2.07 ms before). The others are
  **not measured**.
- `rehydrate` waits for the deletes, sweeps, copies and prunes under way when it sets its switch, and
  new ones wait for it. Puts without a transcript do not.
- A put with a transcript takes more round trips than a put without one. **Not measured.**
- An older version of this saver refuses the database once these migrations ran only when it
  starts. One already running deletes a thread without its transcript rows, or copies it without
  them, and then a read of the copy raises `ValueError`. Rows left behind so are found by no sweep and
  stop `rehydrate`, until this version's `adelete_thread` is called with that thread id. Stop older
  versions before a graph uses the channel.
- When two runs append to one transcript at once, the second gets `TranscriptConflictError`.
  LangGraph then forks the transcript and puts again, and the thread's own fence refuses that put
  with `ThreadConflictError`, as it refuses the second of two runs today.

## Still to do before this is accepted

1. `rehydrate`: write each pointer as a plain message list, which `TranscriptChannel` accepts as a
   starting value. It needs the application's serializer, which `rehydrate` does not take today.
2. Export and import: a place for transcripts in the bundle format, and so a new format version.
3. `ext` reads that check or count stored values (`averify`, `aget_thread_usage`, `athread_digest`):
   they do not look at the transcript tables yet, and do not say so in their results. A digest covers
   the pointers but not the messages, so a lost or changed message does not change it.
4. Decide whether a prune must erase the entries only deleted checkpoints read.
5. The four-arm benchmark for `put`, and timings of delete, sweep, prune and copy on a graph
   without the channel.
6. Follow upstream: the channel is beta, and its types have private names.

## References

- [ADR-0008](0008-patch-placement.md), [ADR-0021](0021-rehydrate-keeps-head-rows.md),
  [ADR-0037](0037-patches-on-by-default.md), [ADR-0052](0052-streamed-export-bundle.md)
- `tests/fixtures/transcript_cases.json`: upstream's cases for the rules, from
  `langgraph-checkpoint-conformance` 0.0.3
