# ADR-0105 — A `schema=` setting that names the tables' schema in every statement

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Applications that keep each tenant in a Postgres schema of its own share one connection pool, often
through PgBouncer in transaction mode. The saver found its tables only through `search_path`. That
belongs to the server's session: through such a pooler it is reset between two transactions, or is
another client's. Upstream has no setting for it
([langgraph#7345](https://github.com/langchain-ai/langgraph/issues/7345), closed as not planned).

## Decision

`schema="name"` on the async saver, both savers' `from_conn_string`, `rehydrate`, `compact` and
`calibrate`, and `--schema NAME` on every command that connects. Each statement then names every table and
sequence with that schema. The session's `search_path` is neither used nor changed. `setup()` and
`opc status` set one for single transactions of their own.

- **One place puts the schema in.** A call works on its connection through `_schema.in_schema`, whose
  cursors rewrite a statement as they send it. Without `schema=` that returns the connection itself,
  so every statement stays as it was, byte for byte.
- **The connection is not changed.** Setting its `cursor_factory` for as long as a call lasts would be
  simpler, but two savers can hold one connection that was lent to both
  ([ADR-0102](0102-a-saver-on-a-connection-the-caller-holds.md)). The first to finish would leave the
  other without its schema.
- **The names come from the migrations,** so a new table takes part by itself. Text, comments, column
  and index names stay as they are. A name in `nextval('…')`, `to_regclass(…)` or a cast to
  `regclass` gets the schema as well.
- **The cursors are psycopg's raw ones** (`$1` in place of `%s`). psycopg's others parse a statement
  over 4,096 bytes anew at every call ([ADR-0075](0075-delta-history-client-cpu.md)). Our longest
  statement of a save has 4,093 bytes and names a table or sequence 14 times, so with a schema it
  would pass that limit. Each statement is parsed once for all schemas.
- **`setup()` creates a missing schema.** It looks for it first, since `CREATE SCHEMA IF NOT EXISTS`
  needs `CREATE` on the database also when there is nothing to create.
- **A name over 63 bytes is refused.** Postgres would cut it short, and two tenants could then share a
  schema.
- **`opc setup --print-sql --schema NAME` is refused.** The script
  ([ADR-0103](0103-print-the-setup-sql.md)) goes to the first schema of the `search_path` it is run with.

## Alternatives considered

- **`SET LOCAL search_path` in each transaction** — rejected: a save is one statement in one round trip,
  and would become a transaction of several.
- **`search_path` as a startup option** — works today without a pooler, with a pool for each tenant.
- **A placeholder for the schema in every statement** — rejected: it changes each of them, and one that
  is forgotten reads another tenant's tables without an error.

## Consequences

- A connection has prepared statements for each schema it served. psycopg keeps 100 for a connection.
- An application's own cursor class sees the statement with the schema and `$1`. It must be a class; a
  function as `cursor_factory` fails with an error. A connection class whose `cursor()` makes its cursors
  some other way is refused, since those would send a statement without the schema. A connection class's own
  `execute()` is not called.
- Functions of triggers that you add to the tables still run with the session's `search_path`.
- `OPC_TEST_SCHEMA=1` runs the integration suite with `schema=` on. A connection that a call was given
  through `in_schema` then has a `search_path` that finds no table, so a statement that is not rewritten
  fails there. A unit test checks that every connection the package takes goes through `in_schema`. The
  weekly `pg-version-matrix` workflow and each release run it in this mode too. Four tests of the benchmark
  harness and the corpus generator, which read the tables in `public` themselves, do not work in it.

## References

- [ADR-0044](0044-ext-module.md), [ADR-0055](0055-migration-inherited-timeouts.md),
  [Which schema the tables are in](../adoption.md#a-schema-for-each-tenant)
