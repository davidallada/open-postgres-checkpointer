# ADR-0052 — A streamed export bundle (format version 2)

- **Status:** Accepted
- **Date:** 2026-12-21
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

`aexport_thread` ([ADR-0044](0044-ext-module.md)) returns a `ThreadExport`: every row of the thread, every value decoded to a plain full copy, in memory at once. `to_bytes` then base64-encodes the values into one JSON document and gzips it. A growing channel stores one patch per version but exports one full copy per version, so the bundle grows with the square of the turns, and gzip's 32 KiB window cannot see that a version repeats the one before it. In the [seven-hour soak](../design/soak-2026-12-13.md) a thread of at most 40 turns made a 154.1 MB bundle, `to_bytes` took 29.6 s, and the process kept 786 MiB of the memory. That met the bar [issue 56](https://github.com/davidallada/open-postgres-checkpointer/issues/56) set for a second format.

What makes the bundle portable has to stay: plain upstream bytes, no `opc:*` encoding and no serde class needed to read it, so it imports into any version of this saver and its rows are upstream's own.

## Decision

We will add format version 2 as a stream: `aexport_thread_stream` yields `bytes` chunks, `aimport_thread_stream` takes an iterable of them, and `export_thread_stream` / `import_thread_stream` are the sync twins. Version 1 keeps its types, functions, bytes and `EXPORT_FORMAT_VERSION`; neither side reads the other's format.

**Layout.** One zstd frame with a content checksum. Inside it, records: a 4-byte big-endian length, that many bytes of JSON header with a `kind`, and, when the header has a `size`, that many raw value bytes.

| Record | Header fields | Value |
|---|---|---|
| `thread`, first and once | `format_version` (2), `thread_id` | |
| `checkpoint` | the `checkpoints` row's columns | |
| `blob` | `checkpoint_ns`, `channel`, `version`, `type`, `size` (null for a NULL value) | the serde bytes |
| `write` | the `checkpoint_writes` row's other columns, `size` | the serde bytes |
| `end`, last and once | `checkpoints`, `blobs`, `writes`: how many came before | |

Rows come in primary-key order, so a channel's versions follow each other.

**Compression.** Level 3, a 64 MiB window (2^26), long-distance matching. A version collapses to what it added only while the window is larger than one version. On a synthetic thread of 200 turns with 804 MB of plain values and a largest value of 4 MB, a 2 MiB window gave 177.8 MB, 8 MiB 3.76 MB, 64 MiB 2.72 MB and 128 MiB 2.49 MB. The window is also what each side holds in memory. `zstd -d` and Python's default decompressor read windows up to 128 MiB and refuse larger ones without an option.

**Export** reads one `REPEATABLE READ` snapshot. For each table a server-side cursor lists keys and stored sizes; rows are then fetched by key, with the bases their patches name, as many as fit 8 MiB as stored and at most 500. Output is cut by decoded size too, since a small patch can decode to a large value. The connection and snapshot are held until the last chunk is taken.

**Import** is `aimport_thread`'s transaction with the inserts in batches: the same target lock, occupied check, `id` check, `opc:*` refusal, recount and fresh head row. It commits only after the end record, its counts, the frame's checksum and the end of the input have been checked. A bundle smaller than one batch is checked before a connection is taken.

## Alternatives considered

- **Raise version 1's compression, or give its JSON a zstd wrapper** — rejected: base64 shifts its alignment between versions, which hides most of the repetition, and the document still has to be built and parsed whole.
- **Export the stored patches as they are** — rejected: the smallest bundle, but one that only this library can read, which ties every future patch encoding to old files.
- **One `format_version` 2 `ThreadExport`** — rejected: the class is the whole thread in memory.
- **Newline-delimited JSON records** — rejected: values would need base64 again.
- **A frame per row or per batch, for random access** — rejected: each frame starts with an empty window, and nothing asks for random access.
- **`conn.pipeline()` for version 1's export and import** — rejected: counted at a proxy, it takes an export from 6 round trips to 5 and an import from 9 to 6, once per call that moves a whole thread. Version 2 does not use it either, for the same reason.

## Consequences

- A bundle's size follows what the thread added, not the square of its turns. A thread of 160 versions with 511 MB of plain values made a 326 MB version 1 bundle and a 3.6 MB version 2 bundle.
- Peak memory does not follow the thread's length. For that thread the whole process peaked at 189 MiB for the export and 218 MiB for the import, against 3,116 MiB and 2,573 MiB with version 1 (58 MiB of each before the call). With values held at 2 MB or less, 100 and 400 versions peaked at 158 and 169 MiB on export, 186 and 220 MiB on import. One value is never split, so the largest value and its patch base are the floor.
- These figures are the size of a file and the peak resident memory of one process, for synthetic threads on a clean checkout of `af575aa` (the window sizes above come from compressing the same kind of data directly). They are not a claim about the saver's speed or its tables, which this change does not touch, so the [benchmark rule](https://github.com/davidallada/open-postgres-checkpointer/blob/main/benchmarks/README.md#the-benchmark-rule)'s arms do not apply: upstream has no export to compare with. No timing was taken.
- A slow consumer of an export holds a pooled connection and a snapshot, which keeps vacuum from removing rows deleted meanwhile. An iterator that is abandoned gives them back when it is closed, or when it is garbage-collected.
- An import larger than one batch holds its connection, transaction and the target's lock while its input is read.
- A stream cut short is refused, never imported in part. It also cannot be read in part.
- Two formats exist. Version 1 stays for callers that want the rows as objects.

## References

- [Issue 56](https://github.com/davidallada/open-postgres-checkpointer/issues/56), [soak of 2026-12-13](../design/soak-2026-12-13.md), [ADR-0044](0044-ext-module.md)
- Long-distance matching and `windowLog`: [zstd manual](https://facebook.github.io/zstd/zstd_manual.html)
