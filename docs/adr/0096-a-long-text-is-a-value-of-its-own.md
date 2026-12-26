# ADR-0096 — A long text is stored as a value of its own

- **Status:** Accepted
- **Date:** 2026-12-25
- **Supersedes:** _none_ (narrows an alternative [ADR-0086](0086-values-jsonb-refuses-go-to-blobs.md) rejected)
- **Authors:** project maintainers

## Context

Upstream's saver keeps a channel's `str`, `int`, `float` or `bool` in the checkpoint's own row, at any size, and
so did this one. A state field that is a plain text, such as a report or the text of a file, was therefore stored
again in every checkpoint, two or more for each turn, and never as a patch. An unchanged text of 5 MB took 160 MB after
11 turns, and the same text in a list 5 MB (`measured`, Postgres 16). It was also turned into JSON on the event loop at
each save, and read whole at each load.

## Decision

A `str` of 1,024 characters or more is stored as a list is: serialized, in `checkpoint_blobs` under the channel's
version, compressed, and as a patch where that is smaller. The checkpoint's JSON does not hold it.

A save that does not change the text leaves it out only if this saver knows that this text is stored for that version,
because it read or stored it: the base cache keeps the version and the text's `hash` with the full copy. Otherwise the
text stays in the JSON, as before. So a thread that upstream or an older version of this saver wrote loses nothing. A
text that was changed and kept its version stays there too, unless the save names that version as new and this saver
did not read or store it last.

A read takes the stored value of a version, as upstream's does, with one exception: where a checkpoint's JSON has a
value beside a stored *text*, the JSON's value is the one that checkpoint was given. Upstream's rows read as before:
it stores no text there. Older releases stored every value there (2.0.21 does). Their texts read as before too, unless
a caller later saved another value under the same version: then that one is read, and by upstream the first.

A saver that holds no full copies (`full_copies_only=True`, `base_cache_bytes=0`, or once `rehydrate` has turned
patching off) stores text as before. So does any saver for a text larger than `base_cache_bytes`, and for LangGraph's
internal channels. The one save that finds patching turned off still stores its text as a value of its own, plain, which
upstream reads.

## Alternatives considered

- **All text** — rejected in ADR-0086, and again: a short one costs less in the checkpoint than in a row of its own.
- **Another length.** Of 1,024 characters no pattern of changes took more disk, not even a new text in every
  checkpoint (table below). 512 saved as much here, but a save that changes the text then writes a row for it.
- **Ask the database whether the text is stored** — rejected: a check in the save statement, which every save would
  carry, for what the saver knows from its own read.
- **Store it when that is not known** — rejected: a thread's older checkpoints then name a row that a caller may
  have made from another text.
- **Always read the stored value**, as for a list — rejected: a script that changes a text in a stored checkpoint and
  keeps its version worked before, and its change would be lost without an error. An error in that case would stop
  channels that do nothing wrong: one that upgrades its text when it is loaded, or writes the same value as another text
  each time.
- **Read the JSON's value before any stored one** — rejected: a value upstream wrote beside a list of the same version
  would read differently from upstream.
- **An option** — not added: `full_copies_only=True` keeps upstream's rows for who needs them.

## Consequences

- Disk with this decision, as a share of before: a chat of 40 turns of 2 steps, all tables and indexes
  (`measured`, Postgres 16).

  | characters | text never changes | new text each turn | new text each step | 100 new characters each turn |
  |---|---|---|---|---|
  | 1,024 | 0.79 | 0.89 | 0.97 | 0.87 |
  | 2,048 | 0.55 | 0.72 | 0.84 | 0.67 |
  | 4,096 | 0.37 | 0.48 | 0.59 | 0.40 |
  | 16,384 | 0.17 | 0.36 | 0.55 | 0.18 |

- Time at p50, before and after, on an idle Coder machine: 197 rounds that ran both versions and a second copy of
  the first in turns, 8 turns of chat beside the text (`measured`). The two copies of the first differ by at most 2 %.

  | | 2,000 characters | 50,000 | 1,000,000 | 5,000,000 |
  |---|---|---|---|---|
  | `put`, text unchanged | 3.54 → 3.36 ms | 5.29 → 3.34 ms | 38.13 → 3.44 ms | |
  | `put`, new text each time | 3.57 → 3.58 ms | 5.29 → 4.56 ms | | |
  | `get_tuple` | 1.58 → 1.56 ms | 1.95 → 1.58 ms | | 39.67 → 3.92 ms |

  A chat without a long text is not slower. Over 12 fresh starts of two processes of each version, `get_tuple` took
  2.7 % less time at p50 (standard error 0.9) and `put` 1.8 % less (1.1). In a single start, two processes of the
  same version differed by up to 23 %.
- The four-arm runs are in the ledger (`e8b270f-lt-r3`, `6fabac1-lt-r3`). None of their workloads has a long text, and
  the bytes stored agree to 0.1 % on every arm and workload.
- **SQL that reads a long text from `checkpoint -> 'channel_values'` no longer finds it there.**
  `aget_channel_values` returns it.
- With an encrypting serializer a long text is now encrypted. In the JSON it is plain, as with upstream.
- A thread written before keeps an unchanged text in each new checkpoint until the text changes.
- Upstream reads these rows after `rehydrate`. Before that it fails on a compressed text with an unknown type, as on
  any value of ours.
- **A script that changes a long text in a stored checkpoint has to give the channel a new version**, as for a list.
  Without one, an older version of this saver, and upstream after `rehydrate`, read the text that was stored first.
- The text that was stored first stays in `checkpoint_blobs` when a script changes it, where a change in place removed
  it before. Deleting the thread removes it.
- As for a list, a version has one stored value. A save that names a version as new which has another one keeps the
  first, without an error. Only a changed text or number that follows a `get_tuple` of that version is kept, in the JSON.
  LangGraph gives every change a new version.
- As for a list, a text comes back when a field was taken out of the graph for some turns. It is missing from later
  checkpoints when another process deletes the thread under a run that no fence refuses: a subgraph's, or a put without
  a parent.
- `opc-calibrate` replays stored values, so its estimate for a database upstream wrote leaves this saving out.

## References

- `_is_long_text` and step 1 of `aput`, `_load_tuple` in `src/open_postgres_checkpointer/aio.py`; `Base.text` in `_patch.py`
- `tests/integration/test_long_texts.py`
