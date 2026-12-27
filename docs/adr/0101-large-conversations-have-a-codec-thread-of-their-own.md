# ADR-0101 — Large conversations have a codec thread of their own

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A saver serialized, compressed and decoded everything on one thread. That keeps the event loop free and zstd's
buffers in one allocator arena ([design](../design/patch-write-path.md)), but the jobs wait for each other. Beside a conversation of 50 MB, whose every save
takes some 100 ms of that thread, the saves and reads of all small conversations of the process waited for it: a
`put` took 36 ms at the median where upstream's saver took 7 ms (`measured`).

## Decision

A saver has a second codec thread, for large conversations. All others stay on the first one.

- A conversation is a `(thread_id, checkpoint_ns)`. It is large once a save, an `aget_tuple` or a `DeltaChannel` history
  of it handles 1 MiB or more of serialized values, and until an `aget_tuple` finds less. A save does not know its size
  before it has serialized, so it goes by the save or read before it. The first large save of a conversation that this
  saver has not read therefore still runs beside the small ones.
- The saver remembers the last 1,024 large conversations.
- Reads, a call's pending writes and a page of `alist` go by their own size. For the page it is that of its largest
  checkpoint, since others get their turn between two checkpoints.
- The full copy that a patch is stored against does not count. It has at most four times the value's bytes with the
  default settings, and is decompressed in milliseconds.
- The second thread starts with the first large job. A process without one has the threads it had.
- What both threads could touch is the event loop's alone: the base cache, the counters and the list of large
  conversations.

## Measurements

On an isolated machine of 13 cores, 4 to 10 rounds of 4 or 5 s, each in a fresh process: `6f0ea73` (one thread),
`42d2f59` (two threads) and upstream's saver (`measured`). `put` and `get_tuple` are those of the small conversations,
p50 / p95 in ms.

Eight small conversations, each saving every 50 ms:

| Beside | Saver | `put` | `get_tuple` | Small saves | Large `put` p50 | Peak RSS |
|---|---|---|---|---|---|---|
| 1 of 50 MB | one thread | 36.0 / 86.6 | 69.4 / 104.9 | 1,689 | 103 | 261 MB |
| | **two threads** | **9.5 / 36.0** | **3.6 / 32.8** | **3,127** | 106 | 260 MB |
| | upstream | 7.2 / 115.4 | 2.4 / 15.6 | 2,731 | 1,868 | 392 MB |
| 3 of 50 MB | one thread | 310.0 / 526.6 | 312.7 / 404.7 | 375 | 396 | 634 MB |
| | **two threads** | **12.6 / 53.4** | **4.3 / 18.1** | **1,777** | 385 | 702 MB |
| | upstream | 19.3 / 241.5 | 3.1 / 17.5 | 907 | 2,658 | 630 MB |
| 2 of 5 MB | one thread | 10.8 / 20.1 | 11.7 / 17.5 | 2,307 | 14 | 119 MB |
| | **two threads** | **4.3 / 9.3** | **2.7 / 7.4** | **2,664** | 15 | 133 MB |
| | upstream | 7.1 / 63.1 | 2.0 / 14.0 | 1,769 | 177 | 150 MB |
| 2 of 1.2 MB | one thread | 6.3 / 11.1 | 4.4 / 9.8 | 2,591 | 7 | 82 MB |
| | **two threads** | **4.3 / 8.3** | **2.9 / 6.2** | **2,706** | 7 | 82 MB |

Small conversations that save without a pause:

| | Saver | Saves | `put` |
|---|---|---|---|
| 32, nothing large | one thread | 32,024 | 19.0 / 24.9 |
| | two threads | 32,505 | 18.7 / 24.5 |
| 16 beside 2 of 5 MB | one thread | 13,502 | 18.8 / 27.5 |
| | two threads | 14,965 | 12.9 / 18.8 |

## Alternatives considered

- **Several threads for every job** — rejected: they compete for Python's lock with each other and the event loop.
  Eight small conversations that save without a pause stored 9 % less with two threads and 12 % less with four
  (`measured`).
- **More threads for the large ones** — rejected: two or three did not make the small ones faster (`measured`).
- **Take turns on one thread**, as `alist` does between checkpoints — rejected: serializing one large value cannot be
  interrupted, and the turns cost 13 % of the saves (`measured`).
- **Python's default thread pool**, as upstream's saver — rejected: its threads each get an arena, and `def`
  nodes can hold all of them.
- **An option for the limit or the number of threads** — rejected: no workload measured needs another value.

## Consequences

- Large conversations still wait for each other.
- The calls of `BaseCheckpointSaver` can ask a serializer to load two values at the same time, and to save two. Before,
  only `aput_writes`, which serializes on the event loop, could overlap with another of them. A serializer of your own
  has to allow for that, as LangGraph's do. Several of the `ext` reads already needed it.
- With several large conversations the peak memory is higher, by 14 MB of 119 and 68 MB of 634 above.
- Both threads need Python's lock where they do not compress. A small save beside a large one is still slower than
  alone.
- `aclose()` waits for both threads.
- A process that is at its limit of threads when its first large job comes gets an error for that call, as it did for
  its first job of any size. Python keeps the job, and with it the rows it has read, until a thread can start.

## References

- `_Lane`, `_CodecState` and `_on_codec_thread` in `src/open_postgres_checkpointer/aio.py`
- `tests/integration/test_large_conversations.py`
