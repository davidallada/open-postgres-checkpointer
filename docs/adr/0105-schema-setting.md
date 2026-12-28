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

## Measurements

`921412e` (main, without the setting) and `a4fbf48` (with it), on an isolated machine of 13 cores with PostgreSQL 16.

**Without `schema=` no slowdown shows.** The added step returns the connection it was given, in 63 ns (`measured`),
where a save takes over 2 ms.

- **Four-arm case,** twice for each commit in turns (ledger `benchmarks/results/2026-12-28-*-schema-ab1` and
  `-schema-ab2`). Between two runs upstream's arms moved by more than a factor of two, on code that is the
  same in both. So each of our figures was divided by upstream's of the same run, and then the new commit's by the old
  one's. The medians over the 28 sequential and 24 concurrent cells: `put` p50 0.95 and 1.01, `get_tuple` p50 1.09, client CPU 1.05, turns per
  second 1.03, disk 1.00. The middle half of the cells spans 0.87 to 1.23 in these, so they rule out only a large change.
- **Fresh processes in turns,** 14 to 20 rounds a case, with a second copy of the old commit as a control
  (`measured`, scratch runs outside the ledger). These show smaller differences. Mean change of the turns per second against
  the old commit, with its standard error:

| Workload, threads | Our saver writes | Control | Without `schema=` | With `schema=` |
|---|---|---|---|---|
| `W-graph`, 1 | patches | −3.0 % (1.7) | −4.7 % (2.9) | −5.0 % (3.2) |
| | full copies only | −0.3 % (4.1) | −2.6 % (4.0) | +0.8 % (3.9) |
| `W-graph`, 8 | patches | −2.2 % (4.5) | +2.4 % (5.3) | −5.6 % (5.6) |
| | full copies only | +2.7 % (4.8) | +1.7 % (6.0) | −1.2 % (5.4) |
| `W-delta`, 1 | patches | +2.7 % (3.3) | +1.4 % (3.8) | −1.0 % (4.0) |
| | full copies only | +3.4 % (4.5) | −1.1 % (2.4) | +0.9 % (4.3) |
| `W-delta`, 8 | patches | +0.0 % (2.6) | +1.0 % (2.6) | −1.1 % (2.7) |
| | full copies only | −0.2 % (3.4) | +0.3 % (2.8) | −5.4 % (2.6) |
| **Mean** | | +0.4 % | −0.2 % | −2.2 % |
| **Mean, client CPU per turn** | | +1.3 % | +2.0 % | +5.0 % |

**With `schema=` a turn costs about 5 % more client CPU:** each statement goes through a cursor of ours, and is
longer with the schema in it (`inferred`). `W-delta` with one thread was measured twice; the first time the control was
26 % (21) off, so that one does not count.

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
