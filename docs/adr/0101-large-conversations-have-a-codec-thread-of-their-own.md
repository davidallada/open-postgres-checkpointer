# ADR-0101 — Large conversations have a codec thread of their own

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A saver serialized, compressed and decoded everything on one thread. That keeps the event loop free and zstd's
buffers in one allocator arena ([design](../design/patch-write-path.md)), but the jobs wait for each other. While a
conversation of 50 MB was saved, the saves and reads of all small conversations of the process waited for that thread: a
graph step of a small one took 212 ms at the median where it took 45 ms with upstream's saver (`measured`).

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

Eight conversations of 200 small steps each, all at once, beside one that saves 50 MB and then appends to it twice, on
an isolated machine of 13 cores: `6f0ea73` (one thread) and `cc6bce9` (two threads) in turns, three runs each, and
upstream's saver 3.3.0 in all six (`measured`; `core_set.py --benches 6 --mice 8 --mouse-steps 200 --burst 8`, ledger
`benchmarks/results/2026-12-27-*-few1` to `-few3`). Medians over the runs, times p50 / p95 in ms. A step is a whole
graph step with its reads and saves.

| Graph | Saver | Small steps during the large saves | All small steps | `put` | Client CPU | RSS growth | Disk |
|---|---|---|---|---|---|---|---|
| Plain | one thread | 212 / 549 | 50.0 / 78.9 | 9.3 / 17.6 | 11.9 s | 298 MiB | 44.9 MB |
| | **two threads** | **43 / 218** | 49.2 / 88.9 | 9.3 / 18.1 | 11.9 s | 299 MiB | 44.9 MB |
| | upstream | 45 / 187 | 50.8 / 132.5 | 10.9 / 21.4 | 11.6 s | 474 MiB | 105.8 MB |
| `DeltaChannel` | one thread | 124 / 373 | 53.2 / 84.0 | 6.6 / 17.9 | 12.0 s | 296 MiB | 26.0 MB |
| | **two threads** | **42 / 127** | 53.6 / 78.6 | 6.7 / 17.9 | 12.0 s | 296 MiB | 26.0 MB |
| | upstream | 44 / 176 | 57.0 / 88.0 | 7.2 / 17.2 | 12.5 s | 350 MiB | 30.1 MB |

The large saves take a second or two of a run of twelve, so the figures over all steps hardly move. The p95 of all steps
of the plain graph is higher with two threads: more small steps now run during a large save, 169 instead of 49, where
before they stood still (`inferred`).

With 100 small conversations at once (`-mice1` to `-mice3`) the client's CPU is the limit. Small steps during the large
saves took 615 / 724 ms instead of 693 / 970 on the plain graph and 546 / 595 instead of 581 / 655 with `DeltaChannel`.

Without a large conversation no change shows. In four four-arm runs in turns (`-codec-ab1`, `-codec-ab2`) every async arm
was faster in the runs of `cc6bce9`, upstream's as much as ours: `put` p50 by 19 % and 17 %, `get_tuple` p50 by 21 % and
20 %. Disk is the same within 0.4 %.

In scratch runs outside the ledger (`measured`, the same two commits, eight small conversations that save every 50 ms),
the median small `put` fell from 272 to 6 ms beside three conversations of 50 MB, and from 10 to 4 ms beside two of
5 MB. Sixteen that saved without a pause beside two of 5 MB stored 9 % more.

## Alternatives considered

- **Several threads for every job** — rejected: they compete for Python's lock with each other and the event loop.
  In a scratch run, eight small conversations that save without a pause stored 9 % less with two threads and 12 % less
  with four (`measured`).
- **More threads for the large ones** — rejected: two or three did not make the small ones faster
  (`measured` in a scratch run).
- **Take turns on one thread**, as `alist` does between checkpoints — rejected: serializing one large value cannot be
  interrupted, and the turns cost 13 % of the saves (`measured` in a scratch run).
- **Python's default thread pool**, as upstream's saver — rejected: its threads each get an arena, and `def`
  nodes can hold all of them.
- **An option for the limit or the number of threads** — rejected: no workload measured needs another value.

## Consequences

- Large conversations still wait for each other.
- The calls of `BaseCheckpointSaver` can ask a serializer to load two values at the same time, and to save two. Before,
  only `aput_writes`, which serializes on the event loop, could overlap with another of them. A serializer of your own
  has to allow for that, as LangGraph's do. Several of the `ext` reads already needed it.
- With several large conversations the peak memory is higher: 130 instead of 120 MB with two of 5 MB, and 742 instead of
  654 MB with three of 50 MB (`measured` in the scratch runs).
- Both threads need Python's lock where they do not compress. A small save beside a large one is still slower than
  alone.
- `aclose()` waits for both threads.
- A process that is at its limit of threads when its first large job comes gets an error for that call, as it did for
  its first job of any size. Python keeps the job, and with it the rows it has read, until a thread can start.

## References

- `_Lane`, `_CodecState` and `_on_codec_thread` in `src/open_postgres_checkpointer/aio.py`
- `tests/integration/test_large_conversations.py`
