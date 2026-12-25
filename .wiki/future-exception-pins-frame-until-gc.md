---
type: gotcha
title: An exception in a Future pins its page until gc
description: An exception stored in a Future keeps a page of _ListedPages in memory until gc runs while a calling frame still has the Future; drop it in every caller. Editing the traceback fails on 3.12.
tags: [concurrency, testing]
generated: {by: okf-wiki/unknown, at: 2026-12-25T08:04:51Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-25T07:39:49Z, commit: b5ea9ce99778}
  - {by: okf-wiki/unknown, at: 2026-12-25T07:53:40Z, commit: 8a6c2ef1f4f9}
  - {by: okf-wiki/unknown, at: 2026-12-25T08:03:55Z, commit: 16b54967dd52}
  - {by: okf-wiki/unknown, at: 2026-12-25T08:04:51Z, commit: 16b54967dd52}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/aio.py, title: _ListedPages runs each page step and stores its exception in a Future}
  - {id: s2, resource: tests/test_listed_pages.py, title: the tests that a page is freed at once}
  - {id: s3, resource: CPython 3.12.16, title: "observed runtime; 3.11, 3.13.18 and 3.14 free the page at once"}
---

# An exception in a Future pins its page until gc

## Symptom

A `freed_at_once` test[^s2] fails: the page whose decode raised stays in memory after the exception is
stored. A calling frame that keeps the Future does this on every version. With the frame cut out of
the traceback instead, only 3.12.16 failed; 3.11, 3.13.18 and 3.14 freed the page at once.

## What fails

Removing the `_step` frame from `exc.__traceback__` does not free the page on 3.12.16[^s1][^s3].
With gc disabled, `gc.get_referrers` showed this cycle holding the value: the generator frame that
raised, the `_step` frame (reached through the generator frame's `f_back`), the lambda's closure
cell, the Future, the exception, its traceback, and back to the generator frame. A calling frame
that still refers to the Future keeps the cycle alive until gc runs.

## What works

The frame that sets the exception deletes its own reference to the Future, as `concurrent.futures`
does, and no function above it holds the Future in an argument, a local or a closure. The test then
passes on 3.11, 3.12, 3.13 and 3.14. In every caller, drop the reference with `del done`.

The arguments of a call queued on an executor count too, on every version: `concurrent.futures`
keeps them until the call returns. `_ListedPages.decode` hands its page over in a list, and `_add`
empties that list. Observed: with the page as the argument, one that failed while the saver closed
stayed in memory on 3.11, 3.12, 3.13 and 3.14[^s1].

## Why

The reference chain above is observed. Why only 3.12 keeps the cycle is unconfirmed; confirm it by
running the same `gc.get_referrers` probe on 3.12 and 3.13 and comparing the referrers.

The dev container has Python 3.13 only, so a green `just test` there says nothing about 3.12. Run
one unit test on 3.12 with a scratch environment:
`UV_PROJECT_ENVIRONMENT=<scratch dir> uv run --frozen -p 3.12 pytest tests/test_listed_pages.py`.

## Verify

- `src/open_postgres_checkpointer/aio.py` :: `class _ListedPages`
