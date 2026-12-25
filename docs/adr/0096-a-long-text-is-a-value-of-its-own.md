# ADR-0096 — A long text is stored as a value of its own

- **Status:** Proposed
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

A save that does not change the text leaves it out only if this saver knows that it is stored, because it read or stored
that version: the base cache keeps the version and the text's `hash` with the full copy. Otherwise the text stays in
the JSON, as before. So a thread that upstream or an older version of this saver wrote loses nothing.

As for a list, the channel's version names the text. Reads do not change: they take the stored value of that version,
as upstream's saver does. A save that brings another value under the version of a text the saver knows to be
stored raises `CheckpointerError` and stores nothing, since no reader would find that value. LangGraph gives every
change a new version.

A saver that holds no full copies (`full_copies_only=True`, `base_cache_bytes=0`, or after `rehydrate`) stores
text as before. So does any saver for a text larger than `base_cache_bytes`, and for LangGraph's internal channels.

## Alternatives considered

- **All text** — rejected in ADR-0086, and again: a short one costs less in the checkpoint than in a row of its own.
- **Another length.** Of 1,024 characters no pattern of changes took more disk, not even a new text in every
  checkpoint (table below). 512 saved as much here, but a save that changes the text then writes a row for it.
- **Ask the database whether the text is stored** — rejected: a check in the save statement, which every save would
  carry, for what the saver knows from its own read.
- **Store it when that is not known** — rejected: a thread's older checkpoints then name a row that a caller may
  have made from another text.
- **Read the JSON's value before the stored one**, so that a change without a new version still counts — rejected: an
  older version of this saver, and upstream after `rehydrate`, would read the old text, and a value upstream wrote
  beside a list of the same version would read differently from upstream.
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

- Time at p50, before and after, on an idle Coder machine: 175 rounds that ran both versions and a second copy of
  the first in turns, 8 turns of chat beside the text (`measured`). The two copies of the first differ by at most 2 %.

  | | 2,000 characters | 50,000 | 1,000,000 | 5,000,000 |
  |---|---|---|---|---|
  | `put`, text unchanged | 3.81 → 3.70 ms | 5.73 → 3.76 ms | 39.97 → 3.87 ms | |
  | `put`, new text each time | 3.86 → 3.94 ms | 5.75 → 5.00 ms | | |
  | `get_tuple` | 1.79 → 1.71 ms | 2.20 → 1.75 ms | | 44.56 → 4.21 ms |

  A chat without a long text: `put` 3.81 → 3.70 ms, `get_tuple` 1.60 → 1.60 ms, no difference beyond the noise.
- **SQL that reads a long text from `checkpoint -> 'channel_values'` no longer finds it there.**
  `aget_channel_values` returns it.
- With an encrypting serializer a long text is now encrypted. In the JSON it is plain, as with upstream.
- A thread written before keeps an unchanged text in each new checkpoint until the text changes.
- Upstream reads these rows after `rehydrate`. Before that it fails on a compressed text with an unknown type, as on
  any value of ours.
- **A script that changes a long text in a stored checkpoint has to give the channel a new version**, as for a list. In
  the JSON such a change counted without one. `put` raises the error above if this saver read that checkpoint last with
  `get_tuple`. It cannot tell after `list`, or on a saver that did not read the thread: then the change is lost
  without an error, as in a list.
- A text can come back or go missing where an unchanged list does: it comes back when a field was taken out of the graph
  for some turns, and is missing from the later checkpoints of a subgraph whose thread was deleted during its run.
- `opc-calibrate` replays stored values, so its estimate for a database upstream wrote leaves this saving out.

## References

- `_is_long_text` and step 1 of `aput`, `_load_page` in `src/open_postgres_checkpointer/aio.py`; `Base.text` in `_patch.py`
- `tests/integration/test_long_texts.py`
