# Rolling back

How to return a database to upstream's `langgraph-checkpoint-postgres` saver. Adopting it is
[Adopting the saver](adoption.md).

## Before patches were turned on

If every saver of ours has run with `full_copies_only=True`, every row it wrote is upstream's.
Deploy upstream's saver; nothing needs rewriting. Our tables stay until you drop them (below).

## After patches were turned on: `rehydrate`

`rehydrate` rewrites every patch, every compressed full copy and every compressed pending write
as the row upstream's saver would have written, and deletes the side rows naming them.

1. **Size it.** A dry run changes nothing and prints a `RehydrateReport`: the rows it would
   rewrite (`patches`, `full_copies`, `writes`), the bytes they take now (`stored_bytes`) and
   the bytes they take as upstream's rows (`rewritten_bytes`, the figure to check against free
   disk). Plain rows can need several times the disk: about 7× on the 400-step
   benchmark thread ([ADR-0010](adr/0010-rollback-disk.md)).

   ```bash
   # Authenticate via PG* environment variables or .pgpass (avoids credentials in process args)
   opc-rehydrate --dry-run
   # or: python -m open_postgres_checkpointer.rehydrate --dry-run
   # (an explicit CONNINFO argument is also accepted: opc-rehydrate "$DB_URI" --dry-run)
   ```

2. **Run it.** Savers of ours may keep running. `rehydrate` first sets the patching-off switch
   (a row in `opc_patching_off`), which each saver of ours sees on its next `put` and from then
   on writes only upstream's rows. It waits until every transaction that started before the switch
   has ended (a session left idle in a transaction holds it there; every 10 seconds of waiting it
   logs a warning naming each such session's pid and `application_name`), then rewrites rows in batches
   of at most `--batch-bytes` decoded bytes (64 MiB by default, and never over 512 MiB, as
   Postgres refuses a statement of 1 GiB). That bounds a batch's values, not
   the process: while a batch is sent it needs four times the values' size, or six times where
   they compress poorly (measured with batches of 32 to 475 MiB), so size `--batch-bytes` at about a
   sixth of the memory the job may use. Each batch is one statement, and a row that a delete or another
   transaction has locked is rewritten alone, once that transaction ends. So
   an interrupted run leaves every row readable; run it again to continue. It raises
   `CheckpointerError` if a row of ours is left at the end. `VACUUM FULL` or `pg_repack` on one of
   the tables during the run can cause that, as it moves rows: run it again. A locked row can also
   make the run raise, and a rerun finish: when the other transaction updated the row without
   changing its type, or deleted or replaced it on a database that defaults to `repeatable read` or
   `serializable` (`psycopg.errors.SerializationFailure`).

   ```bash
   opc-rehydrate
   ```

   From Python ([API reference](api-reference.md#open_postgres_checkpointer.rehydrate)):

   ```python
   from open_postgres_checkpointer.rehydrate import rehydrate

   report = await rehydrate(DB_URI)
   ```

   Or synchronously (when no event loop is running):

   ```python
   from open_postgres_checkpointer.rehydrate import rehydrate_sync

   report = rehydrate_sync(DB_URI)
   ```

3. **Deploy upstream's saver.** It reads every thread again. The switch stays set, so patching
   cannot be turned back on for this database, unless you [drop our tables](#dropping-our-tables) and
   run `setup()` again, which turns it back on. A thread with a plain channel whose value is text with a
   NUL character, `NaN` or an infinity can be read but not continued: upstream's saver cannot store such
   a value ([ADR-0086](adr/0086-values-jsonb-refuses-go-to-blobs.md)).

## Dropping our tables

Once no saver of ours runs, our tables can go. A saver of ours in any mode still writes thread
head rows, so drop them only after the last one stops:

```sql
DROP INDEX CONCURRENTLY IF EXISTS opc_checkpoints_root_latest;
DROP TABLE IF EXISTS opc_blob_patch, opc_thread_head, opc_patching_off, opc_migrations;
DROP SEQUENCE IF EXISTS opc_head_seq;
```

Upstream's saver never reads these, so leaving them costs only their disk; the index on
`checkpoints` also costs a little on each root `put` until it is dropped.
