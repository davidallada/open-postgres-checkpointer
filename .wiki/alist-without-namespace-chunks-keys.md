---
type: decision
title: alist without a namespace reads keys once, then pages by primary key
description: alist with no namespace reads matching keys once, then loads 100 per page by primary-key probe; no index orders checkpoints across namespaces, so keyset paging re-reads rows.
tags: [sql, namespaces]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:05:53Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:02Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:05:53Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/_sql.py, title: alist across namespaces loads by primary-key probe}
---

# alist without a namespace reads keys once, then pages by primary key

## Decision

When `alist` has no `checkpoint_ns` in its params (thread-only or no config), `list_keys_sql`
reads the first `limit` matching `(thread_id, checkpoint_ns, checkpoint_id)` keys in one query.
Those keys then load `_LIST_PAGE_SIZE` (100) at a time through `SELECT_BY_KEYS_SQL`, one
primary-key probe per key[^s1]. The namespace-scoped listing used by `get_state_history` keeps its
keyset pages, since its index serves them.

## Why

No index orders checkpoints across namespaces. A keyset page on this shape re-reads and top-N sorts
every row below the cursor on each page, roughly K²/200 row reads over a listing of K checkpoints[^s1].

## Rejected alternatives

- Per-namespace keyset streams merged by id. A thread can hold thousands of namespaces, because each
  subgraph invoke mints a fresh one, so the first page alone would need thousands of statements[^s1].

## Revisit when

An index exists that orders checkpoints across namespaces, or `list_keys_sql` stops being the first
step of the cross-namespace path.

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `list_keys_sql`
- `src/open_postgres_checkpointer/aio.py` :: `_LIST_PAGE_SIZE = 100`
