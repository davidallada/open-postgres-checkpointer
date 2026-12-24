---
type: gotcha
title: psycopg Rollback is swallowed by a transaction block
description: psycopg.Rollback from caller code inside async with conn.transaction() is swallowed, so the call returns success with nothing stored (psycopg 3.3.9); re-raise it after the block.
tags: [psycopg, data-loss, lifecycle]
triggers:
  paths: [src/open_postgres_checkpointer/ext/archive.py, src/open_postgres_checkpointer/compact.py]
generated: {by: okf-wiki/unknown, at: 2026-12-24T20:33:19Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-24T20:33:14Z, commit: 747bb6ff53a0}
  - {by: okf-wiki/unknown, at: 2026-12-24T20:33:19Z, commit: 747bb6ff53a0}
sources:
  - {id: s1, resource: "psycopg 3.3.9: psycopg/transaction.py (_rollback_gen, __aexit__)", title: Rollback swallow and exit rules}
  - {id: s2, resource: commit:a2823e6, title: import stream swallowed Rollback}
  - {id: s3, resource: commit:0461bf4, title: archive Rollback escaped on lost connection}
---

# psycopg Rollback is swallowed by a transaction block

## Symptom

On psycopg 3.3.9, a `psycopg.Rollback` raised by caller code inside `async with conn.transaction()`
disappears and the call returns as if it succeeded. In `aimport_thread_stream`, a `Rollback` raised by
the `chunks` iterator after the first batch made the call return the thread ID with nothing imported[^s2].

## What fails

- The transaction swallows any `Rollback` whose `transaction` is unset or is this transaction, after it
  rolls back[^s1]. A `Rollback` raised from a callback or iterator inside the block is taken as the
  transaction's own.
- If the connection is lost before the ROLLBACK ends, psycopg does not swallow the `Rollback`; it
  reaches the caller[^s1][^s3]. In `aarchive_expired` this ended `opc archive` with a traceback[^s3].
- `psycopg.Rollback` subclasses `Exception`, not `psycopg.Error`[^s1], so an `except psycopg.Error`
  handler does not catch it[^s3].

## What works

- Around a block that yields to caller code, catch `Rollback` inside the transaction, keep it, and raise
  it again after the block, as `_import_transaction` does[^s2].
- Around a `Rollback` of our own, wrap the transaction in `contextlib.suppress(psycopg.Rollback)` outside
  it, as `aarchive_expired` does[^s3].

## Why

Per psycopg 3.3.9 `_rollback_gen`, the transaction returns True, which swallows the exception, for a
`Rollback` with no transaction or its own[^s1]. `__aexit__` returns False when the connection status is
not OK, so the exception propagates when the connection is lost[^s1]. Both paths were hit in this
project's own code and fixed in the commits cited above[^s2][^s3].

## Verify

- `src/open_postgres_checkpointer/ext/portability.py` :: `_import_transaction`
- `src/open_postgres_checkpointer/ext/archive.py` :: `with suppress(psycopg.Rollback):`
