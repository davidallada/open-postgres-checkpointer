---
type: gotcha
title: dict_row pools break positional row reads in the saver
description: A saver read on a dict_row pool returns dicts, so row[0] or == (True,) is silently false; read through a tuple_row cursor, because the positional check fails quietly.
tags: [psycopg, sql]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:08Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:20Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: src/open_postgres_checkpointer/aio.py, title: acopy_thread's tuple_row cursor and its comment about dict_row pools}
  - {id: s2, resource: git show c3117fa, title: Read acopy_thread's rows as tuples whatever the pool's row factory}
  - {id: s3, resource: src/open_postgres_checkpointer/_migrations.py, title: drop an invalid index before setup rebuilds it}
  - {id: s4, resource: "langgraph-checkpoint-postgres 3.3.0, langgraph/checkpoint/postgres/aio.py", title: Upstream's pools and cursors use dict_row}
---

# dict_row pools break positional row reads in the saver

## Symptom

A positional check on a saver read, such as `row[0]` or `await cur.fetchone() == (True,)`, is
silently false when the pool was built with `row_factory=dict_row`. Upstream's saver uses that
factory (checked in langgraph-checkpoint-postgres 3.3.0, `aio.py`), and adopters reuse its
pools[^s2][^s4]. Nothing raises.

## What fails

Before the fix:

- `_drop_if_invalid` compared its row to `(True,)`, so `setup()` kept an index that an interrupted
  `CREATE INDEX CONCURRENTLY` had left invalid. `IF NOT EXISTS` then kept it[^s3].
- `acopy_thread` unpacked `fetchone()` positionally. The copy committed, then the call raised
  "wrote nothing"[^s2].

## What works

Open the cursor with `row_factory=tuple_row` for any read that is unpacked or compared by position.
Both sites now do this (`_drop_if_invalid` reads its row under `tuple_row`; `acopy_thread` in
`aio.py` does too, with a comment naming upstream's `dict_row` pools)[^s1][^s3].

## Why

A dict unpacks to its keys and never equals a tuple. The pool's row factory is the caller's choice,
so the saver cannot assume tuples unless each cursor asks for them[^s2].

Related psycopg traps from the same pool and connection code:
[from_conn_string raises PoolTimeout, not the cause](./from-conn-string-bad-conninfo-hides-as-pooltimeout.md),
and [psycopg binds small ints as smallint](./psycopg-int-param-smallint-overflow.md), which also
passes locally and fails only with real-sized values.

## Verify

- `src/open_postgres_checkpointer/_migrations.py` :: `tuple_row`
- `src/open_postgres_checkpointer/aio.py` :: `conn.cursor(row_factory=tuple_row)`
