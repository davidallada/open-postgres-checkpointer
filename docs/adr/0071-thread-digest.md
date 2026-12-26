# ADR-0071 — A digest of a thread's content (`opc digest`)

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Someone who restored, moved or failed over a database, or ran `compact` or `rehydrate`, has to show that nothing was lost. `opc verify` ([ADR-0056](0056-verify-stored-values.md)) cannot: it checks that what is there decodes, and a missing row is not a problem it can see. Comparing the tables does not work either. The same value is a patch in one database and a plain row in the other, and fence generations differ after an import.

## Decision

`ext.athread_digest` / `ext.thread_digest` return one SHA-256 for a thread, and `opc digest` prints one line per thread for `diff`. Both only read.

**What is hashed.** The rows the streamed export reads ([ADR-0052](0052-streamed-export-bundle.md)), with its statements and its decoder, in one snapshot per thread. Each row is hashed alone, then the row hashes are sorted and hashed together:

```text
field   0x01, the length as 8 bytes big-endian, the bytes      a NULL is the one byte 0x00
row     SHA-256 of its fields:
          "checkpoint", checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata
          "blob", checkpoint_ns, channel, version, type, blob
          "write", checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, type, blob
digest  "sha256:v1:" and the hexadecimal SHA-256 of the thread's row hashes, sorted and joined
```

Text is UTF-8 and `idx` is decimal text. `checkpoint` and `metadata` are JSON with sorted keys, no spaces and non-ASCII characters escaped.

- **Values are the serializer's bytes**, decompressed and with patches applied, under the serializer's own type tag. `compact` and `rehydrate` keep both, so a value upstream wrote and we rewrote counts the same. Nothing is deserialized, so no class is imported and an encrypted value needs no key.
- **Sorted in Python.** The export's order is the database's collation, which a move or a library upgrade can change.
- **JSON is compared as parsed values.** Its numbers are what Python's `json` makes of them, whatever parser the application gave psycopg. A change only in digits beyond a float's is not seen. An export rounds the same way, so most such numbers keep the digest after an import. One of 10^16 or more with a decimal point does not: `10000000000000000.5` is exported as `1e+16`, Postgres stores that as an integer, and the digest differs.
- **Orphans count.** A stored value no checkpoint names, and a pending write of no checkpoint, are rows a restore can lose. `compact`, `rehydrate`, a copy, an export and an import all keep them.
- **Left out:** the thread's ID, so that a copy or an import under another ID can be compared, and this saver's own tables, which say how values are stored and who may write next.
- **`None`** when the thread has no rows.
- **A value that does not decode raises** `PatchError`. `opc digest` reports that thread on stderr, prints no line for it, goes on, and exits 1. Any other error stops it.
- **`opc digest` lists threads as `opc verify` does**, by page and with its probes, but over `checkpoints` too: a thread whose values are all kept inside its checkpoints has rows nowhere else.
- **`v1` names the layout.** Any change to it needs `v2`. A test holds the digest of fixed rows.

## Alternatives considered

- **Hash the export bundle** — rejected: its bytes depend on the zstd version and on the collation.
- **Hash the stored bytes** — rejected: every `compact`, `rehydrate` and move would change them.
- **Hash the deserialized objects** — rejected: it runs what the serializer allows and needs the application's classes, and objects have no one byte form.
- **Sort in the server with `COLLATE "C"`** — rejected: new statements, and a sort the primary key cannot serve.
- **Add the row hashes up instead of sorting them** — rejected: it saves the memory for the hashes, but with many rows a sum is far weaker against made-up collisions than SHA-256.
- **Leave out orphans** — rejected: it would need the lifecycle's reachability rules, and would hide a lost row.
- **One digest for the whole database** — rejected: it says that something differs, not which thread.

## Consequences

- Equal digests mean equal rows, as long as the tables have their primary keys: a duplicated row counts once. Two threads that ran the same turns still differ, in their ids and times.
- A live run changes the digest. To compare two databases, stop the writers, or compare threads that are idle.
- A prune, a rewind or an expiry changes it, as it should: rows are gone.
- Memory holds a page of rows, about 8 MiB, the largest value with its patch base, and about 90 bytes for the hash of each row of the thread. Only the last grows with the thread.
- The lines come in the order of the database's collation, so `diff` needs `sort` first when the two differ. The thread ID is printed as Python's `ascii()` gives it, so that a line does not depend on the terminal's encoding or the Python version.
- It is not a signature. Whoever can write to the tables can compute a new digest.

## References

- [ADR-0044](0044-ext-module.md), [ADR-0050](0050-in-place-compaction.md), [ADR-0052](0052-streamed-export-bundle.md), [ADR-0056](0056-verify-stored-values.md)
- `src/open_postgres_checkpointer/ext/digest.py`, `tests/integration/test_digest.py`
