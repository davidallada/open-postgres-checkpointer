# Rolling back

How to return a database to upstream's `langgraph-checkpoint-postgres` saver, or to
[an earlier release](#going-back-to-an-earlier-release) of this one. Adopting it is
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
   benchmark thread ([ADR-0010](adr/0010-rollback-disk.md)). It also warns of rows it can tell are
   [damaged](#rows-that-do-not-decode), but it reads only the header of each value: `opc verify` checks
   them whole.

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
   `serializable` (`psycopg.errors.SerializationFailure`). For a row that no longer decompresses, see
   [Rows that do not decode](#rows-that-do-not-decode).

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

## Rows that do not decode

After a disk fault or a bad restore, a compressed value, a patch, a patch's base or a pending write may no
longer decompress. `rehydrate` leaves such a row exactly as it is, rewrites every other row in the same run,
and then raises `PatchError`, so the command exits with 1. The message names up to 20 of these rows,
counts the rest, and gives how many rows of ours are left in all. A damaged base keeps every patch on it. Running it again rewrites what is new and names the
same rows ([ADR-0093](adr/0093-rehydrate-goes-on-past-a-damaged-row.md)).

Upstream's saver then reads every other thread. On a thread that keeps such a row, it raises
`NotImplementedError: Unknown serialization type` for each checkpoint that needs the row and for a listing
that reaches one. The thread can go on only if its latest checkpoint does not need the row. Upstream's
prune of the thread can fail with `ForeignKeyViolation`; its delete works.

1. **Find them.** `opc verify` lists every one with the [kind of damage](adoption.md#checking-stored-values-opc-verify).
2. **Repair each** in one of these ways:
    - Restore the row: set its `type` and `blob` to those in a backup. For `damaged-base` and `missing-base`
      restore the base; the patches on it then decode again. If restoring a `damaged` patch does not help,
      its base holds a wrong value: restore the base too.
    - If only older checkpoints need it, delete those. This keeps the thread's latest checkpoint and deletes
      every other one that is more than a second old:
      `opc prune --thread-id ID --older-than 1s`
    - Delete the thread with `opc delete --thread-id ID --yes`. If you have a bundle of it, or a restored
      backup to `opc export` one from, `opc import --input FILE` then brings it back.
    - For `side-row-not-patch` the value itself may be fine: if it is upstream's plain row, delete only its
      row in `opc_blob_patch`.
3. **Run `opc-rehydrate` again** until it exits with 0. Do not drop our tables before that: a patch without
   its `opc_blob_patch` row can never be read again.

A row that Postgres itself cannot read, such as one with a TOAST chunk missing, still ends the run, with
Postgres's error. Repair that row or delete its thread first.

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

## Going back to an earlier release

This is about an earlier release of this saver, not upstream's. Once the `setup()` of a release with a
new migration has run, every earlier release refuses the database: a new process gets `MigrationError`
at its first operation, and a scheduled `opc sweep` exits with 1 and deletes nothing. The migration can
be taken out of the ledger again. For migration 10, which added the column `idle_for` to `opc_thread_head`
([ADR-0106](adr/0106-a-thread-with-its-own-expiry-period.md)), these steps go back to any release from
1.1.0 on:

1. **Stop the jobs that sweep or archive** if a thread has an expiry period of its own. An earlier
   release judges every thread by the period it is called with, so it deletes those you set to be kept.
   This lists them:

   ```sql
   SELECT thread_id, idle_for FROM opc_thread_head WHERE idle_for IS NOT NULL;
   ```

2. **Stop every process of the newer release.** One that starts later and calls `setup()` records the
   migration again.
3. **Take it out of the ledger**, as the owner of the tables:

   ```sql
   DELETE FROM opc_migrations WHERE v = 10;
   ```

4. **Start the earlier release.** Start its sweeps again only if they may take the threads from step 1, or
   with a `filter` that leaves those out.

Leave the column: the earlier release never reads it, and after the next upgrade `setup()` finds it with
the periods still set. To drop it instead, run `ALTER TABLE opc_thread_head DROP COLUMN idle_for;` after
step 3.
