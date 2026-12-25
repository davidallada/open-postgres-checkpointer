# ADR-0090 — A new full copy is written once the patches repeat as many bytes as it takes

- **Status:** Proposed
- **Date:** 2026-12-25
- **Supersedes:** _none_ (adds a limit beside the `patch_fraction` of
  [ADR-0053](0053-full-copy-compression-level.md))
- **Authors:** project maintainers

## Context

A value is stored as a patch against the channel's latest full copy, its base, while the patch is at most
`patch_fraction` (0.25) of the base's stored size. Each patch on a chat holds every message since the base, so
the patches between two full copies repeat each other. The longer the chat, the larger the base and with it a
quarter of it, and the more patches there are before the next full copy. In a chat of 2,000 messages of 600
characters the average patch took 22 KB, for a message of about 300 compressed bytes.

A lower `patch_fraction` helps a long chat and costs a short one: with 0.15 a chat of 400 steps took 20 % less and
one of 50 steps 15 % more.

## Decision

The saver counts, for each base it holds, how many bytes its patches repeat. The first patch on a base holds one
step's change, and what a later patch is larger by counts as repeated. When the next patch would bring the count
over the base's stored size, the value is stored as a full copy instead and is the next base. `patch_fraction`
still holds beside it.

For a value that grows by the same amount each step this is the best moment: a full copy costs its size once,
and it pays as soon as the patches have repeated that much.

A patch no larger than the first one starts the count again. The value is then as near to its base as it was after
one step, so a new base would mostly make no patch smaller. That is the case when a step rewrites a part of
the value, or fills a part that a later step empties. It is wrong when the first patch was itself a large one: see
the case with a section taken out below.

Only patches that were stored count, after their commit. The count is kept with the base in the saver's memory
and nowhere else.

## Alternatives considered

- **Limit the sum of all patches on a base** — rejected: a value of which each step rewrites the same part gets a
  new full copy again and again, and no patch gets smaller. One such value took 1.60 times the bytes.
- **Count without starting again** — rejected: values whose changing part varies in size, or is emptied every few
  steps, took up to 1.54 times the bytes.
- **A lower default for `patch_fraction`** — rejected: see above; and it stays a fixed share, so a longer chat
  still repeats more.
- **Half or twice the base's size as the limit** — rejected: both took more in six chats of seven, 300 to 2,000
  messages long.
- **Also keep the first patch size of the base before**, to notice a large first patch — rejected for now: the value
  whose section comes back after 12 steps took 1.44 instead of 3.44 times the bytes in the encoder, but one whose
  section leaves and comes back every 12 steps took 1.90 instead of 1.55 times, and it is a third number to keep.
- **Keep the count in the database** — rejected for now: a column and a write for every patch. See the last
  consequence.

## Consequences

- Bytes of stored values and side rows compared with before, by running the encoder over values that change in
  different ways (`measured`):

  | Value | Bytes |
  |---|---|
  | chat, 600 characters a message: 100 / 800 / 2,000 messages | 1.01 / 0.60 / 0.40 |
  | chat, 5,000 characters a message, 300 messages | 0.83 |
  | agent with a tool result of 8,000 characters every fourth message, 400 messages | 0.77 |
  | the last 60 messages only, 600 steps | 0.95 |
  | a chat that is summarized every 70 messages, 600 steps | 1.03 |
  | a document of which each step rewrites a part, of the same or of any size | 1.00 to 1.02 |
  | a document with notes that pile up for 11 steps and are cut to the last three | 1.29 |
  | a document with notes that pile up for 10 to 30 steps and are emptied, 300 steps | 0.72 to 1.77 |
  | a document of which a section is out for 11 to 15 steps while notes pile up, then 200 more steps | 1.15 to 3.44 |

  We built the last three to find what the rule does worst, and there is no fixed bound. All of it concerns the parts of
  one channel: a document and notes in two channels are two values.
- **The worst case is a section that is taken out and put back.** While it is out, the notes that pile up bring a new
  full copy, which then lacks the section. Once it is back, every patch holds it again. The first of them already
  does, so nothing counts as repeated. Through the saver, a document of 60,000 characters whose section of 4,500 was
  out for 12 steps took 319,501 bytes over the next 200 steps instead of 54,600; out for 6 to 11 steps it took the same bytes
  as before (`measured`). It ends when the value grows, since that counts, or when a patch passes `patch_fraction`,
  which limits every patch as before.
- In PostgreSQL 16, one chat of 600 characters a message saved through the saver, before and after (`measured`): all
  tables with their indexes, after `VACUUM`, take 672 and 647 kB for 100 messages, 2,966 and 2,294 kB for 400 (23 %
  less), 8,643 and 5,464 kB for 800 (37 % less). A save writes 3.4 and 3.4, 7.0 and 5.3, 11.0 and 7.0 kB of WAL.
- A read still applies at most one patch. The patch is smaller, and the base is nearer to the value's size.
- More full copies are written: 42 instead of 25 in the chat of 800 messages. On an isolated host (PostgreSQL 16), with
  the two versions and a copy of the old one in turns, 243 rounds: 60 saves on a chat that has 300 turns took 5.6 % less
  time on average (the copy: +0.5 %) and 7.0 % less at p50. Their p95 was 3.9 % higher (the copy: +0.4 %), since 1 save
  in 20 instead of 1 in 60 writes a full copy. Saves on a short chat, and reads, differ from before by no more than the
  copy does, or by 1 % (`measured`). The four-arm runs are in the ledger (`6d3a999-nb-r1`, `143fd54-nb-r1`).
- `opc-calibrate` counts the same way. `patch_fraction` now matters less: from 0.25 to 0.5 the estimates differ by
  up to 7 % for chats of 50 to 400 messages, before by up to 46 %. It replays each thread as one process that keeps the
  base would store it. For processes that do not, see the last consequence: a value above the default that it
  recommends can then cost them disk.
- No statement, table or migration changes, and rows stored before are read as before. Savers with and without this
  rule can run side by side.
- **Not covered:** a process that no longer holds the thread's base when the next turn starts (a new process for each
  turn, turns spread over many, or a base that was evicted) starts counting again at the base it reads. It writes a new
  full copy early only for what one turn repeats. With four steps a turn it stored what it did before in the cases
  above (`measured` for all but the last row). A process that keeps the base keeps its count, however often it
  reads the thread.

## References

- [ADR-0053](0053-full-copy-compression-level.md), [patch-write-path.md](../design/patch-write-path.md)
- `tests/test_patch.py`, `tests/integration/test_patch_storage.py`
