---
type: gotcha
title: psycopg pipeline mode can show IDLE for an uncommitted statement
description: "psycopg 3 pipeline mode on autocommit: conn.info.transaction_status can read IDLE after a result was fetched, yet it commits only at the next sync and a later failure rolls it back."
tags: [psycopg, data-loss]
triggers:
  paths: [src/open_postgres_checkpointer/_connection.py]
generated: {by: okf-wiki/unknown, at: 2026-12-27T20:00:25Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-27T20:00:25Z, commit: 6f0ea73f4d66}
sources:
  - {id: probe, resource: "psycopg 3.3.10 on PostgreSQL 16: live run of an INSERT and a failing SELECT inside conn.pipeline()"}
---

# psycopg pipeline mode can show IDLE for an uncommitted statement

## Symptom

Inside `async with conn.pipeline()` on an autocommit connection, an INSERT whose rows were fetched is not visible to another connection, while `conn.info.transaction_status` is `IDLE`.

## What fails

Deciding from `transaction_status` alone that something is committed. A following `SELECT 1/0` in the same pipeline made the insert disappear.[^probe]

## What works

Also check `conn.pgconn.pipeline_status != PipelineStatus.OFF`. Inside `conn.transaction()` in a pipeline the status is right.

## Why

The statement commits only at the next sync, and a later statement that fails in the same pipeline rolls it back.

[^probe]: psycopg 3.3.10 on PostgreSQL 16.

## Verify

- none: behaviour of a third-party package
