# ADR-0066 — A command seeds head rows for threads upstream created after `setup()`

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A sweep finds threads by their head row. `setup()` gives one to every thread there is, and our
first write gives one to a new thread ([ADR-0020](0020-head-rows-for-upstream-threads.md)). A
thread upstream's saver creates after `setup()`, for example during a rolling deploy, and that
nothing of ours writes to has none, so it never expires. ADR-0020 names that as a consequence.

## Decision

We will ship `ext.aseed_thread_heads`, its sync twin and `opc seed-heads`. They find threads that
have a checkpoint and no head row, and give each the row `setup()`'s backfill gives: its newest root
checkpoint, or none, at generation 0. An operator runs it, once, when no replica runs upstream's
saver any more.

This keeps ADR-0020. That record rejected looking for such threads on **every sweep**, because each
sweep would then scan `checkpoints`. A sweep still reads only the head table; the scan happens
when someone asks for it.

**Why the row is safe for the fence.** A read's token is generation 0 on a thread with no head row
and on one with a seeded row, so a read cannot tell them apart. The fence then admits a put or a
root write by the same rule: the token's generation is 0, the put starts from the checkpoint that was
read, and that checkpoint still exists. Two runs that read the same checkpoint still end with one
winner, because the first one moves the row to a new generation. The row adds one way in: a put
whose parent is the row's checkpoint is admitted whatever its generation, as on every thread
`setup()` backfilled. Such a put builds on the newest root checkpoint the seeding saw.

**Races.** Each thread is one `INSERT ... ON CONFLICT DO NOTHING` in its own transaction.

| At the same moment | Seed first | Other first |
|---|---|---|
| `aput`, `aput_writes` | They wait for the row, then act on generation 0 | Their row stands |
| `adelete_thread`, a sweep | They delete the row with the thread | No checkpoint is left, so no row; see below |
| `aprune` | It never touches a head row | The same |
| `compact` | It skips the thread while the seed is uncommitted | The seed waits; the row `compact` inserted, the same one, stands |

One window stays open: a delete that has not committed, or whose statement started before the seed
committed, does not see the new row, and leaves it with no thread. That row is what upstream's
`delete_thread` always leaves. It admits nothing, since a put with a token needs its parent
checkpoint, and an unfiltered sweep deletes it.

## Alternatives considered

- **Do it in every sweep** — rejected by ADR-0020, for its cost.
- **Do it in every `setup()`** — rejected: `setup()` returns at once on a current database, so that
  each boot is cheap.
- **Count idleness from the last checkpoint's time** — rejected: that is a client's clock, and a
  sweep could then delete a thread right after it was seeded, under a run that is using it.
- **`compact`'s seeding statement** — rejected: it passes over a thread with no stored value and no
  pending write, which numbers and strings alone do not make.
- **All threads in one statement** — rejected: while it waited for one thread's put, it would hold
  the new rows of the others, and puts on those would wait for it.
- **Lock the thread's checkpoint while seeding, to close the window** — rejected: a delete whose
  statement had already started would still miss the row.

## Consequences

- Threads only upstream wrote now expire once seeded, `idle_for` after the seeding at the earliest.
- Finding them passes every thread in the database, two index probes each.
- A thread with pending writes or values but no checkpoint is not found.

## References

- [ADR-0018](0018-fence-token.md), [ADR-0020](0020-head-rows-for-upstream-threads.md),
  [ADR-0022](0022-head-rows-every-mode.md), [fence-and-expiry.md](../design/fence-and-expiry.md)
