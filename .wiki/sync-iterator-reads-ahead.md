---
type: gotcha
title: The sync saver's iterator reads ahead of its caller
description: "A sync twin built on saver._iterate: the async generator can end while the caller has taken one item, since it is read 100 items ahead. Track what was taken in a generator around _iterate."
tags: [concurrency, data-loss]
generated: {by: okf-wiki/unknown, at: 2026-12-23T19:16:02Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-23T19:15:48Z, commit: 600679e023c8}
  - {by: okf-wiki/unknown, at: 2026-12-23T19:16:02Z, commit: 600679e023c8}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/sync.py, title: _iterate pulls a page of _LIST_PAGE_SIZE items per hop; _next_page reads a closed generator as ended}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/198, title: Delete an archived thread only when its whole bundle was stored}
---

# The sync saver's iterator reads ahead of its caller

## Symptom

The sync `archive_expired` deleted a thread although its `write` had taken one chunk of several and
returned. The async function raised `ValueError` for the same `write`[^s2].

## What fails

Code after the last `yield` of an async generator, such as `whole = True`, read as "the caller took
everything". `_iterate` pulls up to `_LIST_PAGE_SIZE` (100) items in one hop to the loop and only then
hands them out[^s1]. So with fewer than 100 items the generator has ended before the caller has the
second one. A test with an async consumer does not see it.

The end of the iterator is no proof either. When the call is cancelled, by Ctrl-C for example, its
generator is closed. A consumer still running on another thread then sees a normal end, because
`_next_page` reads a closed generator as one that has no more items[^s1].

## What works

In the sync twin, wrap `saver._iterate(...)` in a plain generator and set the flag after that one's last
`yield`: it runs only when the caller comes back for more. Set a second flag when the call ends, and
raise from the wrapper if it is set[^s2]. Test the sync twin itself with a consumer that stops early.

## Why

A page per hop keeps the sync `list` fast: each hop crosses threads.

## Verify

- `src/open_postgres_checkpointer/sync.py` :: `_next_page(agen, _aio._LIST_PAGE_SIZE)`
- `src/open_postgres_checkpointer/aio.py` :: `_LIST_PAGE_SIZE = 100`
