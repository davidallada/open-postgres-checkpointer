# ADR-0086 — Text with a NUL and floats that are not finite are stored as blobs

- **Status:** Proposed
- **Date:** 2026-12-24
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

As upstream does, `aput` keeps a channel's text, numbers and booleans inside the checkpoint's JSON and
stores everything else in `checkpoint_blobs`. Postgres' `jsonb` holds neither a NUL character
(`UntranslatableCharacter`) nor `NaN` or an infinity (`InvalidTextRepresentation`). Tool output and text
taken from files can hold a NUL.

One such value in a plain channel failed the save. The node's pending writes were already stored, so every
attempt to resume the run applied them again and failed at the same save: the thread was stuck. Upstream
has the same fault ([langgraph#9936](https://github.com/langchain-ai/langgraph/issues/9936), open).

## Decision

Store such a value as a list is stored: serialized, in `checkpoint_blobs` under the channel's version, and
absent from the JSON. Every other value is stored as before, byte for byte.

No statement, table or read changes. A read lays the stored values over the JSON's, whatever their type, and
so does upstream's.

## Alternatives considered

- **Store all text in `checkpoint_blobs`** — rejected: it changes the rows of every thread and adds a row
  per changed text channel to each put.
- **Strip the NUL**, as `langgraph-checkpoint` does for text in metadata — rejected: the run would go on
  from another value than the node returned, and there is nothing to strip from a `NaN`.
- **Refuse the value with a clearer error** — rejected: the thread would still be stuck.
- **Wait for upstream** — rejected: its fix would not reach this saver's own `aput`.

## Consequences

- Such runs save and resume, and a thread stuck on one goes on at its next resume.
- Each put looks through its text values for a NUL. It already turns them into JSON, which costs more.
- Upstream reads these rows, from a full-copies saver or after `rehydrate`. But its own saves still fail
  while a channel holds such a value, also in a run that would replace it, since the first checkpoint of a
  run repeats the values it starts from.
- Metadata is unchanged: it is JSON too, and only the text at its top level is stripped of NULs.

## References

- `_fits_jsonb` and step 1 of `aput` in `src/open_postgres_checkpointer/aio.py`
- `tests/integration/test_values_jsonb_refuses.py`
- [JSON types](https://www.postgresql.org/docs/current/datatype-json.html) in the PostgreSQL documentation
