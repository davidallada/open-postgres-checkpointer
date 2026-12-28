# Compatibility promise

Two-way compatibility with upstream's `langgraph-checkpoint-postgres` saver is given up on purpose
([ADR-0037](adr/0037-patches-on-by-default.md)). The promise is:

- **Adopt in place.** The saver reads every row upstream's saver wrote. Pointing it at an existing
  database needs no data migration, whichever schema of the `search_path` its tables are in
  ([details](adoption.md#which-schema-setup-uses)), or in the schema you name
  ([details](adoption.md#a-schema-for-each-tenant)). `tests/integration/test_upstream_written.py` checks it
  against rows upstream's own saver wrote (`tests/corpus/`). Once no replica runs upstream's saver,
  `opc compact` ([ADR-0050](adr/0050-in-place-compaction.md)) can optionally compress that
  pre-existing upstream history in place; every row it rewrites stays reversible by
  `rehydrate`.
- **Upstream cannot read what we write.** Once this saver has written to a thread, upstream's saver
  must not be used on that thread. A rolling deploy avoids that window with full-copies mode
  ([ADR-0009](adr/0009-rolling-deploys.md)).
- **That failure must be loud.** A patch must never look to upstream like a missing channel. Our
  rows carry type tags that upstream's serde does not know, so upstream raises instead of returning
  partial state (see [patch placement](design/patch-placement.md) and
  [ADR-0008](adr/0008-patch-placement.md)).
- **Roll back with a command.** `rehydrate` rewrites every patch, every saver-compressed full copy
  and every saver-compressed pending write as a plain upstream row, and removes the side rows
  naming them. It runs in batches bounded by bytes and can be resumed. It sets the row in
  `opc_patching_off` that tells any saver of ours still running to stop writing patches, so a stale
  saver cannot undo the rollback. It leaves the thread head rows, which upstream never reads
  ([ADR-0021](adr/0021-rehydrate-keeps-head-rows.md)). After it finishes, upstream's saver reads the
  database again. A row that no longer decompresses, as after a disk fault, stays as it is: the command
  rewrites every other row, then fails and names it
  ([ADR-0093](adr/0093-rehydrate-goes-on-past-a-damaged-row.md)).

Dropping our tables, and the listing index on `checkpoints` (`opc_checkpoints_root_latest`), is a
separate manual step, once no saver of ours runs: a saver in full-copies-only mode still writes
head rows ([ADR-0022](adr/0022-head-rows-every-mode.md)). A rewrite may need several times the disk
the patched rows used; `rehydrate --dry-run` reports it first
([ADR-0010](adr/0010-rollback-disk.md)). The procedure is in [Rolling back](rollback.md).

## Constructors

The promise covers the tables and `from_conn_string`, not upstream's constructors
([ADR-0042](adr/0042-pool-only-constructors.md)):

| Upstream accepts | This saver |
| --- | --- |
| `AsyncPostgresSaver(pool)` | `AsyncOpenPostgresCheckpointer(pool)`; the pool's connections must be in autocommit mode |
| `AsyncPostgresSaver(conn)`, one `AsyncConnection` | `TypeError`. Use `from_conn_string(conn_string, max_size=1)`, or lend the connection to a saver with a pool: [`saver.on_connection(conn)`](adoption.md#on-a-connection-you-hold) |
| `pipe=` | Not accepted; a put is already one statement |
| `PostgresSaver(conn)` or `PostgresSaver(pool)` | `TypeError`. Use `OpenPostgresCheckpointer.from_conn_string(conn_string)`; it opens its own pool |

## Synchronous calls

Both savers have every synchronous method of `BaseCheckpointSaver` but `get_transcript`, whose
`TranscriptChannel` is not supported. On `AsyncOpenPostgresCheckpointer`
they work from any thread but the event loop's, as on `AsyncPostgresSaver`, and raise
`CheckpointerError` where they cannot work, not `asyncio.InvalidStateError`
([ADR-0083](adr/0083-sync-calls-on-the-async-saver.md)). `setup()` is a coroutine there, as upstream's is.

## Versions

The saver targets `langgraph-checkpoint-postgres` 3.2.0 and 3.3.0, whose tables and migrations are
the same. It runs upstream's own migration list
verbatim under upstream's version numbers and refuses a database whose recorded migration head it
does not know ([architecture.md §3](architecture.md#3-tables)). The supported Python, PostgreSQL
and dependency versions are listed once, in
[Adopting the saver](adoption.md#supported-versions) ([ADR-0006](adr/0006-postgres-matrix.md),
[ADR-0007](adr/0007-python-versions.md)).
