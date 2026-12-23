---
type: gotcha
title: QueryCanceled is a timeout or an operator's cancel, and only the message says which
description: "except QueryCanceled in a loop also catches pg_cancel_backend: both are SQLSTATE 57014. Go on only after the exact English statement-timeout message, and stop on anything else."
tags: [psycopg, sql, lifecycle]
generated: {by: okf-wiki/unknown, at: 2026-12-23T19:15:47Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-23T19:15:47Z, commit: 600679e023c8}
sources:
  - {id: s1, resource: docs/adr/0046-migration-statement-timeout.md, title: Rejects retrying QueryCanceled because it would hide operator pg_cancel_backend() cancellations}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/195, title: ext.asweep_older_than goes on after a statement timeout and stops on a cancel}
  - {id: s3, resource: "Probe on Postgres 16 with psycopg 3.3.9, 2026-12-23, not committed", title: "Diagnostics of a statement timeout, pg_cancel_backend and a lock timeout, in English and German"}
---

# QueryCanceled is a timeout or an operator's cancel, and only the message says which

## Symptom

A maintenance loop that skips a thread whose statement timed out also skips when an operator runs
`pg_cancel_backend`. The cancel ends one statement, and the loop goes on with the next thread.

## What fails

- Catching `QueryCanceled`, or testing for SQLSTATE `57014`: a statement timeout and a cancel give
  both[^s3]. Severity and source function are the same too, and there is no detail or hint.
- Matching a part of the message such as `timeout`: `lc_messages` translates it. In German the timeout
  reads `storniere Anfrage wegen Zeitüberschreitung der Anfrage`[^s3].
- Setting `lc_messages` on the connection: an ordinary role gets `permission denied to set parameter
  "lc_messages"`[^s3].

## What works

Compare `e.diag.message_primary` with `canceling statement due to statement timeout`. Go on only when
they are equal, and re-raise anything else[^s2]. On a server that translates its messages a timeout
then ends the loop as well. That is the safe side: the other mistake ignores the operator.

`lock_timeout` needs none of this. It raises a class of its own, `LockNotAvailable` (`55P03`)[^s3].

## Why

Postgres has one error code for every cancelled statement. A cancel is someone's wish to stop the
work, so code that swallows it is wrong in the same way as a retry that hides it[^s1].

## Verify

- `docs/adr/0046-migration-statement-timeout.md` :: `pg_cancel_backend()`
