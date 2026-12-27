# ADR-0100 — With an encrypting serializer, every channel value is encrypted

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_ (adds a case to [ADR-0086](0086-values-jsonb-refuses-go-to-blobs.md))
- **Authors:** project maintainers

## Context

LangGraph's `EncryptedSerializer` encrypts what goes through the serializer. As upstream does, `aput` keeps a channel's
short text, numbers and booleans in the checkpoint's own JSON, which does not. So an application that turned encryption
on still stored a name, an e-mail address or an amount readable, and nothing told it
([langgraph#10150](https://github.com/langchain-ai/langgraph/issues/10150), open on 2026-12-27). Pending writes were
always encrypted, and a text of 1,024 characters or more since
[ADR-0096](0096-a-long-text-is-a-value-of-its-own.md).

## Decision

When the saver's serializer is an `EncryptedSerializer`, or a subclass of it, every text, number and boolean of a channel
is stored as a list is: serialized, so encrypted, in `checkpoint_blobs` under the channel's version. The JSON names
none of them. `None` stays there.

- A save sends these values also when they did not change, unless the saver knows them to be stored: the thread's earlier
  checkpoints may hold them only in the JSON. A version that is stored already is left as it is.
- They are stored as the serializer gives them, without compression or a patch, which encrypted data does not gain from.
- A value whose channel has no version is refused with a `CheckpointerError`, and nothing of the checkpoint is stored:
  no reader would find it. LangGraph gives every channel with a value a version.
- An enum and a very large `int` are stored as the text or number that the JSON would have given back.

## Alternatives considered

- **Document it only** — rejected: who turns encryption on expects it to cover their data.
- **Encrypt the whole checkpoint row** — rejected: listing, filtering by metadata, retention and the delta history read
  it in SQL, and upstream could not read it after `rehydrate`.
- **An option** — rejected: no one who asks for encryption wants part of the values readable.
- **Recognize any serializer that encrypts** — not possible: the protocol does not say so. A serializer of your own has
  to be an `EncryptedSerializer`, whose cipher you can write yourself.

## Consequences

- Without an `EncryptedSerializer` no row changes.
- **Rows stored before stay readable until they are deleted or pruned.** Nothing rewrites them.
- Thread IDs, namespaces, channel names, versions and metadata stay readable. Put nothing private into them.
- Upstream reads these values, from a full-copies saver or after `rehydrate`, and so does every release of ours. When
  one of them saves the thread again, it stores them readable again.
- A save has one more row for each such channel that changed, and sends the unchanged ones to be compared by key.
- SQL that reads such a value from `checkpoint -> 'channel_values'` no longer finds it. `aget_channel_values` returns it.
- As for a list, a script that changes such a value in a stored checkpoint has to give the channel a new version.
  Without one, the value that was stored first is read.

## References

- Step 1 of `aput` and `_plain` in `src/open_postgres_checkpointer/aio.py`
- `tests/integration/test_encrypted_values.py`
