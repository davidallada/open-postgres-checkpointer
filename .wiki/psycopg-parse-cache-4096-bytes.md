---
type: gotcha
title: psycopg re-parses long statements at every execute
description: psycopg execute re-parses SQL over 4,096 bytes or 50 params on every call; send long statements through _sql.shorten, which shortens them under the cache limit.
tags: [psycopg, sql]
generated: {by: okf-wiki/opus, at: 2026-12-24T20:22:44Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-23T23:51:06Z, commit: ba61f92ca660}
  - {by: okf-wiki/unknown, at: 2026-12-24T00:13:24Z, commit: c831982846f9}
  - {by: okf-wiki/unknown, at: 2026-12-24T00:23:54Z, commit: 7e81e2f5b9b1}
  - {by: okf-wiki/opus, at: 2026-12-24T20:22:44Z, commit: 43fb0504a48e}
sources:
  - {id: s1, resource: psycopg/_queries.py in psycopg 3.3.9, title: MAX_CACHED_STATEMENT_LENGTH and MAX_CACHED_STATEMENT_PARAMS; convert() uses the uncached path above either}
  - {id: s2, resource: src/open_postgres_checkpointer/_sql.py, title: shorten drops comments and line breaks and shortens placeholder names}
  - {id: s3, resource: docs/design/delta-concurrency-cost.md, title: "Parse-cache section: PUT_SQL size at 1.5.1, the six-name margin, and the /* */ comment that must stay"}
  - {id: s4, resource: tests/test_sent_statements.py, title: fails when a statement of a turn is over the limit}
  - {id: s5, resource: tests/integration/_lifecycle.py, title: is_statement compares a cursor's query text with the shortened form}
  - {id: s6, resource: docs/adr/0080-a-patch-names-the-row-it-was-made-against.md, title: the sizes after the put began to look up its base's row}
---

# psycopg re-parses long statements at every execute

## Symptom

On psycopg 3.3.9, a statement over the parse-cache limit has its placeholders parsed in Python on
every `execute`[^s1]. At 1.5.1, `PUT_SQL` was 6,744 bytes with 68 placeholders, so each put paid
that parse again[^s3].

## What fails

psycopg keeps the parsed placeholders only for a statement of at most 4,096 bytes and 50
parameters. Longer statements go through the uncached conversion on each call[^s1]. A statement of a
turn over the limit makes `tests/test_sent_statements.py` fail[^s4].

## What works

Send the statement through `_sql.shorten`, which drops comments, line breaks and the blanks around
commas and parentheses, and shortens placeholder names[^s2]. The longest statement of a turn is
`GENERATION_0_PUT_SQL`, 4,036 bytes shortened, 60 under the limit; `PUT_SQL` is 3,898[^s6]. `shorten` drops `--` comments, so a comment that must reach
the server is written `/* */`; the `/* checkpoint_writes */` marker is one[^s3].

Tests that compare a cursor's query text with an `_sql` constant must go through `is_statement`,
because the cursor receives the shortened form[^s5].

## Why

`MAX_CACHED_STATEMENT_LENGTH = 4096` and `MAX_CACHED_STATEMENT_PARAMS = 50` in
`psycopg/_queries.py` set the cache limits[^s1]. At 1.5.1 the six shortened names alone left
`PUT_SQL` at 4,145 bytes, over the limit, so the rest of the shortening was needed[^s3].

The margin shrinks as `PUT_SQL` grows; the unit test catches the statement that crosses the limit[^s4].

## Verify

- `src/open_postgres_checkpointer/_sql.py` :: `shorten`
