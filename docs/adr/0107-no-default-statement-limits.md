# ADR-0107 — The saver sets no statement, lock or transaction timeout by default

- **Status:** Accepted
- **Date:** 2026-12-31
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

`from_conn_string` and `open_pool` bound a dead host ([ADR-0084](0084-tcp-user-timeout-default.md)), not a
server that is alive and slow. A statement that waits for a lock has its pooled connection for as long
as the server lets it. `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout` and
`transaction_timeout` bound that, and all are off in Postgres by default. Database guides advise an
application to set them for each connection, through libpq's `options`.

## Decision

We will not set any of them. The guide shows how to set them with `conn_kwargs` or for a role, and what
each one ends.

## Alternatives considered

- **Default limits in `options`** — PgBouncer refuses a connection that names one of the four there:
  `unsupported startup parameter in options`, measured on 1.26.1. Every application behind it would stop
  connecting. Postgres 16 and older refuse `transaction_timeout` in the same way.
- **`SET` on each new connection** — in PgBouncer's transaction mode the setting stays on a server
  connection that serves other clients too.
- **`SET LOCAL` in each transaction** — a save is one statement without a transaction block, so it would
  take more than its one round trip ([ADR-0047](0047-fence-aput-writes.md)).
- **A parameter of our own** — `conn_kwargs` already carries the setting.

## Consequences

- No save, export or sweep that works today is cut off by an upgrade.
- An application that wants a limit has to set it. Without one, a save behind a held lock waits as long
  as the lock is held.

## References

- [Limiting how long a call can take](../adoption.md#limiting-how-long-a-call-can-take)
- `src/open_postgres_checkpointer/_connection.py` (`merge_conn_kwargs`), `tests/integration/test_pool.py`
- [PostgreSQL: client connection defaults](https://www.postgresql.org/docs/current/runtime-config-client.html)
