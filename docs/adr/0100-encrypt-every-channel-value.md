# ADR-0100 — With an encrypting serializer, every channel value is encrypted

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_ (adds a case to [ADR-0086](0086-values-jsonb-refuses-go-to-blobs.md))
- **Authors:** project maintainers

## Context

LangGraph's `EncryptedSerializer` encrypts what goes through the serializer. As upstream does, `aput` keeps a channel's
text, numbers and booleans in the checkpoint's own JSON, which does not. So an application that turned encryption
on still stored a name, an e-mail address or an amount readable, and nothing told it
([langgraph#10150](https://github.com/langchain-ai/langgraph/issues/10150), open on 2026-12-27). Pending writes were
always encrypted. Since [ADR-0096](0096-a-long-text-is-a-value-of-its-own.md) (1.6.0) so was a text of 1,024 characters
or more, but not from a saver that holds no full copies, nor one larger than the base cache, nor one that the thread's
older checkpoints already held.

## Decision

When the saver's serializer is an `EncryptedSerializer`, or a subclass of it, every text, number and boolean of a channel
is stored as a list is: serialized, so encrypted, in `checkpoint_blobs` under the channel's version. The JSON names
none of them. `None` stays there. The rules below also hold for the numbers and texts that the JSON cannot take
(ADR-0086).

- A save that does not change such a value sends it only when nothing is stored for its version: a checkpoint written
  before may hold it only in its JSON. The saver remembers for the last 4,096 checkpoints it read or stored which
  values are stored, by version, type and `hash`. For what it does not remember it asks the database.
- They are stored as the serializer gives them, without compression or a patch, which encrypted data does not gain from.
- An `int` of more than 64 bits, which LangGraph's serializer refuses, is encrypted as JSON text, under the type `json`
  that the serializer still reads. An enum is stored as its text or number, as in the JSON.
- **A value that was changed under a version that is stored is refused** with a `CheckpointerError`, and nothing of the
  checkpoint is stored. So is a value whose channel has no version: no reader would find it. LangGraph gives every
  value a version, and every change a new one. A put that names the version as new, though it is stored, is only found
  out afterwards: the error then says that the checkpoint is stored and the channel keeps the value it had.
- Where a checkpoint's JSON has another number, boolean or enum text than the one stored, a read with such a serializer
  takes the JSON's, as ADR-0096 does for text with any. A thread's older checkpoints so keep the value they were given.
  A saver without encryption goes on taking the stored one.
- **A value that a checkpoint of the thread has in its JSON, while another is stored for the version, stays in the JSON**
  of the checkpoints that follow it or are copied from it, until the channel changes. A version has one row, so the
  value could only be lost, or the run be refused. It takes a script that changed one checkpoint's value and not its
  version: in a checkpoint from before this release, with a text of 1,024 characters or more under an earlier release,
  or with a server of an earlier release beside this one.

## Alternatives considered

- **Document it only** — rejected: who turns encryption on expects it to cover their data.
- **Encrypt the whole checkpoint row** — rejected: listing, filtering by metadata, retention and the delta history read
  it in SQL, and upstream could not read it after `rehydrate`.
- **An option** — rejected: no one who asks for encryption wants part of the values readable.
- **Recognize any serializer that encrypts** — not possible: the protocol does not say so. A serializer of your own has
  to be an `EncryptedSerializer`, whose cipher you can write yourself.
- **Send every value at each save**, and let the database skip those it has — rejected: it encrypts them all each time,
  and a value changed under its version is lost without an error.
- **Keep every value changed under its version in the JSON**, as ADR-0096 does — rejected: a value that was not
  readable before would be.

## Consequences

- Without an `EncryptedSerializer` no row changes.
- **Rows stored before stay readable until they are deleted or pruned.** Nothing rewrites them.
- Thread IDs, namespaces, channel names, versions and metadata stay readable. Put nothing private into them.
- Upstream reads these values, from a full-copies saver or after `rehydrate`, and so does every release of ours. When
  one of them saves the thread again, it stores them readable again.
- A save has one more row for each such channel that changed. The first save on a parent the saver has not read, or that
  an earlier release wrote, costs a query. So does one that sends a version again, as a retry does. While a value stays
  in the JSON because another is stored, every save costs two, and a copy or a refused save one that reads the JSON of
  all the thread's checkpoints.
- SQL that reads such a value from `checkpoint -> 'channel_values'` no longer finds it. `aget_channel_values` returns it.
- **With such a serializer, a script that changes a text or number in a stored checkpoint has to give the channel a new
  version.** ADR-0096 lets it keep the version. A channel of your own that returns another value when it is loaded than
  the one it saved is refused too.
- In a checkpoint of an earlier release such a change is accepted once, since nothing is stored for the version yet, and
  is encrypted. The thread's other checkpoints keep theirs. Only one in which the channel had no value at all under
  that version then returns the new value too.
- While servers of an earlier release still run, a number or short text that this one stored can be changed under its
  version by a script on the earlier one, which puts it into the JSON. Of a number that release then reads the stored
  value, and this one the changed one. Change such values only when every server runs the same release.

## References

- Step 1 of `aput`, `_encrypted_ids`, `_inline_wins` and `_dump_scalar` in `src/open_postgres_checkpointer/aio.py`;
  `BaseCache.scalars` in `_patch.py`
- `tests/integration/test_encrypted_values.py`
