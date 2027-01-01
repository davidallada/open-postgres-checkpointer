# Adopting the saver

How to move an application from upstream's `langgraph-checkpoint-postgres` saver to this one on
the same database, without migrating data. The way back is [Rolling back](rollback.md).

## What you need

- The Python, PostgreSQL and `psycopg` versions in [Supported versions](#supported-versions).
- A database upstream's saver set up, at the migrations of `langgraph-checkpoint-postgres` 3.2.0 or 3.3.0 (the same list),
  or an empty one. The saver checks upstream's migration ledger on its first operation and raises
  `MigrationError` unless `setup()` has brought it to the head this saver knows.
- Tables of upstream's `PostgresSaver` or `AsyncPostgresSaver`. The deprecated `ShallowPostgresSaver`
  and its async twin store threads in another layout, under the same table names: `setup()` refuses
  such a database and changes nothing. Give this saver another database or schema.
- If you partitioned `checkpoints` yourself: `setup()` cannot build its index there without blocking
  writes, so it stops with a `MigrationError` that holds a `CREATE INDEX` statement. Run that at a
  quiet moment, then call `setup()` again. To keep writes going, create the index `ON ONLY` the
  table instead, build one with `CONCURRENTLY` on each partition and attach those to it. If Postgres
  says that the name exists already, a table you kept from before has that index: rename it there.
  Savers of this package refuse to work until `setup()` has succeeded; upstream's go on.
- Every pooled connection in autocommit mode. `from_conn_string` sets that up; a pool you build
  yourself needs `kwargs={"autocommit": True}`, or the first operation raises `PoolConfigError`.
- Any `default_transaction_isolation`. Where it is `repeatable read` or `serializable`, a save that
  loses to another one on the same thread is sent once more, at `read committed`
  ([ADR-0085](adr/0085-resend-once-at-read-committed.md)). A copy, a fork or an import of a thread
  always runs at `read committed`.
- A pool sized for your concurrency. `from_conn_string` defaults to a fixed pool of 4 connections
  and accepts `min_size`, `max_size`, `pool_kwargs` and `conn_kwargs` on both
  `AsyncOpenPostgresCheckpointer` and `OpenPostgresCheckpointer`. By default, `from_conn_string`
  installs a zero-RTT socket-readability check on checkout (falling back to
  `AsyncConnectionPool.check_connection` on EOF/RST/activity and sweeping remaining dead sockets
  on failure, so a Postgres restart does not fail the next turn; [ADR-0041](adr/0041-default-pool-connection-check.md)),
  along with TCP keepalives (`keepalives=1`, `keepalives_idle=30`, `keepalives_interval=10`,
  `keepalives_count=3`), `tcp_user_timeout=60000`, `connect_timeout=10`, and
  `application_name="open-postgres-checkpointer"` when not already set in the connection string, `conn_kwargs`, or `PGCONNECT_TIMEOUT` /
  `PGAPPNAME`. A value set only in a `pg_service.conf` entry is not seen and loses to these
  defaults: repeat it in `conn_kwargs`.
  On Linux over TCP, a host that stops answering fails a call after about 60 s, also one that
  vanishes just before a save ([ADR-0084](adr/0084-tcp-user-timeout-default.md)); libpq ignores
  `tcp_user_timeout` on Unix sockets, macOS and Windows.
  Pass `pool_kwargs={"check": AsyncConnectionPool.check_connection}` to ping on every checkout
  (for stricter immediate verification) or `pool_kwargs={"check": None}` to disable it. An async
  application that wants to own its checkpointer pool's lifecycle — for example in a web framework
  lifespan or across multiple savers — gets the same pool from `open_pool`, which takes the same
  `min_size`, `max_size`, `pool_kwargs` and `conn_kwargs`:

    ```python
    from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, open_pool

    async with open_pool(DB_URI, max_size=20) as pool:
        async with AsyncOpenPostgresCheckpointer(pool) as saver:
            ...
    ```

  Closing the saver (`async with`, or `await saver.aclose()`) marks it closed immediately, drains
  queued codec work, and leaves the pool open; finish active runs before closing (in-flight calls
  either complete atomically or raise `CheckpointerError` without partial writes). Keep this pool
  dedicated to checkpointer traffic: its connections run with
  `autocommit=True`, `prepare_threshold=0` (preparing every statement on first use), and
  `application_name="open-postgres-checkpointer"`. Sharing it with general application queries
  would make statements outside an explicit `async with conn.transaction():` commit on their own,
  prepare ad-hoc SQL on first execution, and mask app queries under the checkpointer's
  `application_name`. A pool built directly with
  `AsyncConnectionPool(DB_URI, kwargs={"autocommit": True}, open=False)` works too, with none of
  the defaults above.

## The one-way door

The saver reads every row upstream's saver wrote. Upstream's saver cannot read a thread once this
saver has stored a patch or a compressed copy in it: it raises on our type tags rather than
return partial state. So the rollout below keeps every row upstream-readable until no copy of
upstream's saver is left running, and [`rehydrate`](rollback.md) is the way back after that.

## Rolling out

1. **Run `setup()` once, from one process** (or from a release job / init container with
   `opc setup`). It applies upstream's migrations and ours (our
   tables are `opc_migrations`, `opc_blob_patch`, `opc_patching_off` and `opc_thread_head`, the
   sequence `opc_head_seq`, and the index `opc_checkpoints_root_latest` on `checkpoints`) and gives each existing thread a head
   row. Do not run it while upstream's own `setup()` runs: upstream's `setup()` can fail with a raw
   `UniqueViolation`; ours retries for up to 120 seconds, then raises `MigrationError`. Run
   `setup()` again on whichever failed. On a `SQL_ASCII` database `setup()` refuses a connection
   without `client_encoding=utf8`: add it to every connection string. Such a database takes only ASCII
   text in the JSON columns (metadata, and strings and numbers stored inline), with upstream's saver too.
2. **Deploy with `full_copies_only=True` everywhere.** In that mode every row the saver writes is
   upstream's, byte for byte, so replicas still on upstream's saver keep reading every thread. With
   LangGraph's `EncryptedSerializer`, text, numbers and booleans are rows of their own, which upstream
   reads as well ([ADR-0100](adr/0100-encrypt-every-channel-value.md)).
3. **When no replica runs upstream's saver, drop `full_copies_only`.** From then on the saver
   stores changed values as patches, and a thread it writes is ours to read.
4. **If you expire threads, run `opc seed-heads` once** (or `ext.aseed_thread_heads`). A thread
   upstream's replicas created after step 1, and that our saver never wrote to, has no head row,
   so no sweep finds it and it never expires. This gives it one. It counts as idle from then on,
   not from its last write ([ADR-0066](adr/0066-seed-thread-heads.md)).

The async saver:

```python
from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

async with AsyncOpenPostgresCheckpointer.from_conn_string(DB_URI, full_copies_only=True) as saver:
    await saver.setup()
    graph = builder.compile(checkpointer=saver)
    await graph.ainvoke(inputs, {"configurable": {"thread_id": "t1"}})
```

The sync saver, for code with no event loop of its own (it runs the async saver on a loop in
a thread it owns):

```python
from open_postgres_checkpointer import OpenPostgresCheckpointer

with OpenPostgresCheckpointer.from_conn_string(DB_URI) as saver:
    saver.setup()
    graph = builder.compile(checkpointer=saver)
    graph.invoke(inputs, {"configurable": {"thread_id": "t1"}})
```

### An application role beside the owner

When one role owns the tables and runs `opc setup`, and the application connects as another (here
`app`, with the tables in `public`), the owner grants it this:

```sql
GRANT USAGE ON SCHEMA public TO app;
GRANT SELECT ON checkpoint_migrations, opc_migrations TO app;
GRANT SELECT, INSERT, UPDATE, DELETE ON checkpoints, checkpoint_blobs, checkpoint_writes,
    opc_blob_patch, opc_patching_off, opc_thread_head TO app;
GRANT USAGE ON SEQUENCE opc_head_seq TO app;
-- for tables and sequences a later setup() adds
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE ON SEQUENCES TO app;
```

Without the grant on `opc_head_seq`, `setup()` and reads work, and the first save fails with
`permission denied for sequence opc_head_seq`. Run [`opc status`](#checking-a-database-opc-status) as
the application's role: if the role may write some of the tables, it names each privilege that saving
and loading need and the role lacks.

### Applying the SQL yourself

For a migration tool of your own, or a team that reviews SQL before it runs, `opc setup --print-sql`
prints what `setup()` runs on an empty database: upstream's migrations, then ours, each followed by
its ledger row. It connects to nothing.

```sh
opc setup --print-sql > checkpointer.sql
psql -X -v ON_ERROR_STOP=1 -f checkpointer.sql "$DB_URI"
```

Afterwards `setup()` finds nothing to do, also as a role that may not create anything; grant that role
[what an application needs](#an-application-role-beside-the-owner). The script may be run again, and
on a database that upstream's `setup()` made, if none of the cases below applies. Each run gives a
head row to every thread that has none, as `opc seed-heads` does, and builds an index that you
dropped once more. Whatever runs the script has to:

- send one statement at a time, outside a transaction block, since `CREATE INDEX CONCURRENTLY` cannot
  run in one;
- stop at the first error, or a version that failed is recorded as applied;
- have the schema meant for the tables first in its `search_path`;
- run it alone, not beside a `setup()`, ours or upstream's, or a second copy of the script, as two
  deploy jobs would. It does not take the migration lock, and two runs at once can leave an invalid
  index whose version is recorded.

With Alembic, leave its transaction and split the script after each statement, which is where a `;`
is followed by a blank line:

```python
from pathlib import Path

from alembic import op


def upgrade() -> None:
    script = Path(__file__).with_name("checkpointer.sql").read_text()
    with op.get_context().autocommit_block():
        for statement in script.split(";\n\n"):
            op.execute(statement)
```

With Flyway, save the script as a versioned migration and set `flyway.mixed=true`, which runs it
without a transaction, and `flyway.postgresql.transactional.lock=false`, without which
`CREATE INDEX CONCURRENTLY` can wait on Flyway's own lock.

The script checks nothing about the database. Call `setup()` instead when:

- **Savers are using the database.** `setup()` waits at most a second for a table lock, then tries
  again. The script waits as long as the server lets it, and reads and writes queue behind it, also
  for a statement that changes nothing.
- **A run stopped while building an index,** also one of upstream's `setup()`. That leaves an invalid index, which `setup()` drops and
  builds again. The script keeps it and records its version, after which `setup()` leaves it too;
  [`opc status`](#checking-a-database-opc-status) reports it.
- **`opc_migrations` records version 7,** from an earlier release. Version 8 replaces an index of the
  same name, which the script keeps in its old shape. Nothing reports that afterwards.
- **You partitioned one of upstream's tables.** Postgres refuses `CREATE INDEX CONCURRENTLY` there.
- **The `search_path` finds the tables in a later schema, or in several.** The script would make new,
  empty tables in the first one, which hide the threads
  ([Which schema `setup()` uses](#which-schema-setup-uses)).

It also does not refuse what `setup()` refuses: the tables of `ShallowPostgresSaver`, or a database a
newer release has migrated. Use the script of the release you run.

### Which schema `setup()` uses

Without [`schema=`](#a-schema-for-each-tenant), the saver finds its tables through the connection's
`search_path`, as upstream's does. `setup()` adds what is missing to the schema where the path finds upstream's tables, also when that is not
the path's first schema, and the role needs `CREATE` on that schema. Only when the path finds none
of them does it create all tables, in the path's first schema.

- **A schema per tenant.** With a path such as `tenant_a, public`, a tenant without tables of its
  own uses the ones in `public`, if there are any, and shares their threads. To give it its own, use
  [`schema=`](#a-schema-for-each-tenant), or run `setup()` once with `tenant_a` alone in the path.
- **Upstream's tables in one schema, ours in a later one.** With `tenant_a, public`, upstream's
  tables in `tenant_a` and a database of ours in `public`, `setup()` adds our tables to `tenant_a`.
  Savers of this package that already run on that path have used `public`'s until then, and their
  runs fail while `setup()` works. Here, stop them before `setup()` and start them after it.
- **Tables in several schemas.** When there are migrations to apply and the path finds one
  database's tables in more than one schema, `setup()` changes nothing and raises
  `MigrationError`, naming the tables in each. It never moves or drops a table. See
  [Repairing tables split over two schemas](#repairing-tables-split-over-two-schemas).
- **Upstream's `setup()`** always creates its tables in the path's first schema. On a path that
  finds them in a later one, calling it hides the threads behind new, empty tables. Do not call it
  on such a path.

### A schema for each tenant

With `schema=`, a saver works on the tables in that schema only, and async savers for several schemas
can share one pool. The sync saver takes it in `from_conn_string`, and always has a pool of its own.

```python
async with open_pool(DB_URI) as pool:
    for tenant in ("tenant_a", "tenant_b"):
        async with AsyncOpenPostgresCheckpointer(pool, schema=tenant) as saver:
            await saver.setup()  # creates the schema if it is missing
```

- **The `search_path` plays no part.** Every statement names its tables with the schema, so it does not
  matter what the path is, and the saver does not change it. This also works
  [through PgBouncer in transaction mode](#behind-a-connection-pooler), where a `search_path` does not
  hold. Only `setup()` and `opc status` set one, for single transactions of their own.
- **It costs some CPU:** about 5 % more on the client for each turn
  ([measurements](adr/0105-schema-setting.md#measurements)). A `search_path` that does hold, set in the
  connection string, costs nothing.
- **`setup()` once for each schema.** The role needs `CREATE` on the database if the schema is missing,
  and on the schema if tables are missing in it. Until then every call raises `MigrationError`, which
  names the schema. Tables in another schema are never used in its place.
- **The name is taken as it is,** also with capitals or spaces: `schema="Tenant A"` is the schema
  `"Tenant A"`. More than 63 bytes are refused.
- **`rehydrate`, `compact` and `calibrate` take `schema=` too,** and every `opc` command that connects
  takes `--schema NAME`. Each works on one schema: run it once for each tenant. In `calibrate`'s
  `thread_query`, a checkpoint table without a schema of its own is that schema's.
- **Prepared statements** are separate for each schema. psycopg keeps the 100 used last on a
  connection. With many tenants on a pool, raise its `prepared_max` in the pool's `configure`, or turn
  them off with `prepare_threshold=None`.
- **One saver for each schema** has codec threads and a base cache of its own, of up to `base_cache_bytes`
  (64 MiB by default). With many tenants in one process, set that lower.
- **A connection class of your own** must make its cursors with its `cursor_factory`, as psycopg's does.
  If its `cursor()` returns others, every call raises `PoolConfigError`. An `execute()` that the class
  overrides is not called: override it on the cursor class, which sees each statement as it is sent. To
  send one again there, call `super().execute()`, not `self.execute()`.
- **Triggers you add** to the tables still run with the session's `search_path`.

To use the tables that a `search_path` found until now, pass the name of their schema. Nothing has to
be moved.

### Repairing tables split over two schemas

Up to version 1.4.0, our `setup()` split a database when the path found upstream's tables in a later
schema. Each start did a part of it. After one start, `setup()` now raises `MigrationError`. After a
second one it raises nothing, but `opc status` reports the foreign keys of `opc_blob_patch` and the
index `opc_checkpoints_root_latest` as missing. Below, `app` is the path's first schema and `public` the one
with the threads; put your own names in their place. Do not drop the tables in `app` or take `app`
out of the path instead: `app.opc_blob_patch` is the only record of which full copy each patch needs.

First see which state you have:

```sql
SELECT schemaname, tablename FROM pg_tables
WHERE schemaname IN ('app', 'public') AND tablename ~ '^(checkpoint|opc_)' ORDER BY 1, 2;
SELECT count(*) FROM app.checkpoint_migrations;
SELECT DISTINCT n.nspname FROM pg_constraint k
JOIN pg_class c ON c.oid = k.confrelid JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE k.conrelid = 'app.opc_blob_patch'::regclass AND k.contype = 'f';
```

| | After one start | After a second start |
| --- | --- | --- |
| In `app` | `checkpoint_migrations`, `opc_migrations`, `opc_blob_patch`, `opc_patching_off`, `opc_thread_head` | those, and `checkpoints`, `checkpoint_blobs`, `checkpoint_writes` |
| In `public` | `checkpoint_migrations`, `checkpoints`, `checkpoint_blobs`, `checkpoint_writes` | the same |
| Rows in `app.checkpoint_migrations` | 0: this is the empty ledger | 10 |
| Schema the last query names | `public` | `public` |
| Threads | all in `public` | those written since the second start are in `app` |

If yours differs in any row, these steps are not for it: change nothing and
[open an issue](https://github.com/davidallada/open-postgres-checkpointer/issues). Otherwise take a
backup, stop every saver on this database, upstream's too, and run the steps for your state as the
owner of the tables. They are one transaction: when a statement fails, nothing has changed. Do not run
the steps for one start after a second one: they succeed there and leave the threads divided.

After one start:

```sql
BEGIN;
DROP TABLE app.checkpoint_migrations;
ALTER TABLE app.opc_migrations SET SCHEMA public;
ALTER TABLE app.opc_blob_patch SET SCHEMA public;
ALTER TABLE app.opc_patching_off SET SCHEMA public;
ALTER TABLE app.opc_thread_head SET SCHEMA public;
ALTER SEQUENCE app.opc_head_seq SET SCHEMA public;
COMMIT;
```

After a second start, the threads in `app` are added to those in `public` first. A thread that went
on after its history disappeared gets it back, and its newest checkpoint stays the newest. A thread
you deleted since the second start comes back too, because its rows in `public` were never deleted:
delete it again after the repair.

```sql
BEGIN;
INSERT INTO public.checkpoints SELECT * FROM app.checkpoints;
INSERT INTO public.checkpoint_blobs SELECT * FROM app.checkpoint_blobs;
INSERT INTO public.checkpoint_writes SELECT * FROM app.checkpoint_writes;
DROP TABLE app.checkpoints, app.checkpoint_blobs, app.checkpoint_writes;
DROP TABLE app.checkpoint_migrations;
ALTER TABLE app.opc_migrations SET SCHEMA public;
ALTER TABLE app.opc_blob_patch SET SCHEMA public;
ALTER TABLE app.opc_patching_off SET SCHEMA public;
ALTER TABLE app.opc_thread_head SET SCHEMA public;
ALTER SEQUENCE app.opc_head_seq SET SCHEMA public;
COMMIT;
```

Then call `setup()` and start the savers, all of a version after 1.4.0: that one and older ones would
split the tables again. The `search_path` can stay as it is.

## In a web service

Keep **one checkpointer pool and one saver per process**, opened at startup and closed on
shutdown. Opening a fresh pool per request throws away warm prepared plans (costing 1–1.5 ms per
`put` on `DeltaChannel` graphs; see [Known limits](#known-limits)) and discards the in-memory
base cache. Size the pool with your worker count in mind: 4 Uvicorn workers with `max_size=20`
can hold up to 80 connections to PostgreSQL (and default `min_size=4` holds 16 idle connections
across 4 workers).

### FastAPI / ASGI lifespan (async)

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, open_pool


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with (
        open_pool(DB_URI, max_size=20) as pool,
        AsyncOpenPostgresCheckpointer(pool) as saver,
    ):
        await saver.setup()
        app.state.graph = builder.compile(checkpointer=saver)
        yield  # serves requests here; closes the saver's codec threads first, then pool


app = FastAPI(lifespan=lifespan)


@app.post("/threads/{thread_id}/turn")
async def turn(thread_id: str, request: Request, inputs: dict):
    config = {"configurable": {"thread_id": thread_id}}
    return await request.app.state.graph.ainvoke(inputs, config)
```

Calling `await saver.setup()` at startup is safe across rolling replicas: concurrent boots are
serialized by the migration lock, and on an already-current database `setup()` only reads the two
migration ledgers and which schema the tables are in. The exception is a `search_path` with
upstream's tables in one schema and ours in a later one
([Which schema `setup()` uses](#which-schema-setup-uses)).

### On a connection you hold

`saver.on_connection(conn)` gives a saver whose calls run on your connection, for as long as the block lasts. It shares
the first saver's threads and base cache, so making one for each request or run costs next to nothing.

**To change a thread and your own rows in one transaction:**

```python
async with app_pool.connection() as conn, saver.on_connection(conn) as mine:
    async with conn.transaction():
        await conn.execute("DELETE FROM chats WHERE id = %s", (chat_id,))
        await mine.adelete_thread(chat_id)
```

Both are gone after the commit, or neither. `acopy_thread`, `ext.afork_thread`, `aprune(strategy="delete")`, saves and
`graph.aupdate_state` work the same way. With SQLAlchemy, take psycopg's connection from the session's:
`(await (await session.connection()).get_raw_connection()).driver_connection`.

**To run a graph on one connection**, such as the one that holds your lock for the conversation, compile the graph with
that saver:

```python
async with app_pool.connection() as conn, saver.on_connection(conn) as mine:
    graph = builder.compile(checkpointer=mine)
    result = await graph.ainvoke(inputs, config)
```

What to know ([ADR-0102](adr/0102-a-saver-on-a-connection-the-caller-holds.md)):

- In your transaction a save stores whole values, compressed, and no patches. Do not put whole runs into one: they take
  more disk, and other saves to the thread wait until it ends.
- Saves, deletes, copies and forks need READ COMMITTED there, Postgres's default. `setup`, the sweeps, the other prune
  strategies and most of `ext` need transactions of their own and are refused, with nothing done.
- A connection that is not in autocommit mode is always in a transaction: commit it yourself. One in pipeline mode
  counts as in one too. Without a real transaction there, a delete, copy or fork commits by itself, and with it what
  the pipeline was sent before.
- `ext.aexport_thread_stream` and `ext.aarchive_expired` need a saver with a pool, in a transaction or not.
- Do not use the connection for anything else while one of the saver's calls runs on it, and lend it to one saver at a
  time.
- **The nodes of a graph that runs on it need another connection for their own statements.** LangGraph saves in the
  background while they run. A save that becomes part of a node's transaction is gone when that rolls back.
- Use it on the event loop that the first saver runs on. The sync saver has no such method.

### Close a sync stream you stop reading

Closing a `graph.stream()` waits for its running nodes and checkpoint writes. When a client
disconnects, FastAPI leaves the stream of a sync generator endpoint to Python's garbage collector,
which can close it in the middle of another call. The wait may then never end, and the process hangs.
The cause is in LangGraph
([langgraph#9738](https://github.com/langchain-ai/langgraph/issues/9738)), and no saver is safe from it:
under load, a test app hung within 10 seconds in 17 of 18 runs, spread over this saver, LangGraph's own
and the in-memory one. This saver can be hit where upstream's is not: with the default durability, a
collection during a read hung it on the first call, while upstream's made 1,853 calls without a hang
([issue #156](https://github.com/davidallada/open-postgres-checkpointer/issues/156)).

In an ASGI app, use the async saver with `graph.astream()`. The same test ran through 1,301
disconnects without a hang. If the graph has to stay sync, close the stream yourself:

```python
import anyio
from fastapi.responses import StreamingResponse
from starlette.concurrency import iterate_in_threadpool, run_in_threadpool


@app.get("/threads/{thread_id}/stream")
def stream_turn(thread_id: str):
    async def body():
        config = {"configurable": {"thread_id": thread_id}}
        stream = graph.stream(inputs, config, stream_mode="custom")
        try:
            async for chunk in iterate_in_threadpool(stream):
                yield chunk
        finally:
            with anyio.CancelScope(shield=True):  # the disconnect cancelled this task
                await run_in_threadpool(stream.close)

    return StreamingResponse(body())
```

Elsewhere, read a stream to its end or open it with `contextlib.closing`.

The endpoint above works with either saver. With the async one, never leave the close out: a stream
closed on the event loop's own thread hangs the application if it still has a checkpoint to store,
because storing it needs that loop. The same happens with LangGraph's `AsyncPostgresSaver`.

Close an async stream too. After a `break` out of `graph.astream()`, the abandoned stream is still a
run, and an immediate next run on the thread can be refused with `ThreadConflictError`:

```python
from contextlib import aclosing

async with aclosing(graph.astream(inputs, config)) as stream:
    async for chunk in stream:
        break
```

### Sync frameworks with separate startup/shutdown hooks (Flask, Django, Celery)

Because `OpenPostgresCheckpointer` is constructed only through `from_conn_string`, frameworks
that expose separate startup and shutdown hooks (rather than one enclosing `with` block) can hold
it open with `contextlib.ExitStack`:

```python
from contextlib import ExitStack

from open_postgres_checkpointer import OpenPostgresCheckpointer

_stack = ExitStack()
saver: OpenPostgresCheckpointer | None = None


def on_worker_start() -> None:
    global saver
    saver = _stack.enter_context(
        OpenPostgresCheckpointer.from_conn_string(DB_URI, max_size=8)
    )
    saver.setup()


def on_worker_shutdown() -> None:
    _stack.close()
```

Create the sync saver **after** process fork (for example in a Gunicorn `post_fork` or Celery
`worker_process_init` hook), never in a pre-fork master process: a saver created before `fork()`
refuses calls in child processes with `CheckpointerError`. The async saver does the same when its pool was
open at the fork, since parent and child would each read the other's rows on its connections, or when it had
stored or read a value. A saver made before the fork works where each worker opens the pool
(`gunicorn --preload`), or on an open `AsyncNullConnectionPool` used only for `setup()`, which a worker then
does not close ([ADR-0097](adr/0097-refuse-a-saver-that-was-in-use-before-a-fork.md)). By default uWSGI
does not tell Python that it forks, and the async saver's async calls are then not refused: create the saver in
each worker there (`--lazy-apps`). `multiprocessing` starts its processes with a fork on Linux up to Python
3.13.

Under gevent (`gunicorn -k gevent`) the sync saver works on Python 3.11, 3.12, 3.13 up to 3.13.11 and 3.14
up to 3.14.2, with one saver open at a time, if gevent has patched everything before the saver is opened.
gunicorn patches after `post_fork`, so open the saver when the application's module is loaded (without
`--preload`), or at the first request under a lock, so that requests at once do not open several. On later
releases asyncio does not wake the saver's event loop under gevent. There, and if gevent patched only one of
threads and the queue module, opening the saver raises `CheckpointerError`; if gevent patched threads after
it was opened, the call does. Use threads instead: `gunicorn -k gthread --threads 8`. The async saver has no
such check, and hangs under gevent on those later releases. A few partial patches still hang without an error
([ADR-0094](adr/0094-refuse-the-sync-saver-where-gevent-hangs-it.md)).

## Behaviour that differs from upstream's saver

- **Two runs on one thread.** When a second run claims or moves a thread on after a run read it,
  the first run's next root `put` or `aput_writes` raises `ThreadConflictError` and writes nothing
  ([ADR-0047](adr/0047-fence-aput-writes.md)). The saver does not retry it; the application
  decides whether to read the thread again and re-run. Under the default `durability="async"`,
  the refused run's nodes may already have run by the time the error surfaces (since `langgraph`
  1.3.3 the run stops soon after a save failed); with `durability="sync"`, no node runs after a
  refused put. Because the fence is optimistic, applications whose interrupt
  nodes have side effects should still serialize resumes per `thread_id` above the checkpointer if
  they need to avoid executing the losing node before its write is refused.

  A new thread's first turn is not fenced. It has no checkpoint to read, so its saves are admitted
  until it ends. A second run that starts in that time can be stored too, without an error, and one
  of the two messages is then missing from the thread, as with upstream's saver
  ([ADR-0017](adr/0017-fence-scope.md)). A `DeltaChannel` can instead hold what both runs added, when
  the second goes on from a checkpoint of the first with `durability="exit"`. If a double click, a
  webhook retry or a quick second message can do that, let your application start no run on a new
  thread before the first has ended.
- **A graph called on the same thread from inside a node.** When a node or a tool runs a second
  graph, or `update_state`, on the `thread_id` its own run is on, that is another writer to the
  fence. One of the two raises `ThreadConflictError`: the outer run at its next save, or the inner
  one inside the node when a save of the outer run was still under way, as `durability="async"`
  allows. Only on a new thread's first turn can both be stored, as upstream's saver does on every
  turn. Pass the inner graph the node's own `config`, which makes it a subgraph, or give it a
  `thread_id` of its own.
- **Text with a NUL, `NaN` and infinities.** A channel can hold them. Upstream's saver fails to store
  them as a plain channel's value ([ADR-0086](adr/0086-values-jsonb-refuses-go-to-blobs.md)).
- **A call that repeats an earlier one.** When a task saves its writes again, the new resume value, interrupt or error
  counts, also beside writes to other channels, and a checkpoint saved again under another parent moves there.
  Upstream's saver keeps the first ones, without an error. A script that changes a stored checkpoint and saves it
  under the config it read keeps the checkpoint's parent, as with upstream
  ([ADR-0099](adr/0099-repeated-saves-follow-the-in-memory-saver.md)).
- **A checkpoint whose ID is lower than its parent's**, as a host whose clock is behind leaves one. A `DeltaChannel`
  keeps its whole history. Upstream's saver ends it there, without an error (the same ADR). A fork at such a
  checkpoint does not go on past the parent: the `DeltaChannel` holds only the updates since.
- **Encryption.** With LangGraph's `EncryptedSerializer`, every value of a channel is encrypted, but for `None`.
  Upstream's saver leaves text, numbers and booleans readable in the `checkpoints` table, and so did this one up to
  1.6.1. (From 1.6.0 on, most text of 1,024 characters or more was encrypted, but not with `full_copies_only=True` or
  `base_cache_bytes=0`, nor a text larger than the cache or one that an older checkpoint already held.) **Rows stored
  before stay readable until you delete or prune them.** Thread IDs, channel names and metadata are never encrypted. A
  serializer of your own has to be a subclass of `EncryptedSerializer`, or an `EncryptedSerializer` with a cipher of
  your own. A script that changes such a value in a stored checkpoint has to give the channel a new version, as
  `graph.update_state` does. Without one the save is refused with a `CheckpointerError`. A long text that a script
  changed that way under 1.6.x stays readable until the channel is set again. Run no such script while servers of an
  earlier release still use the database ([ADR-0100](adr/0100-encrypt-every-channel-value.md)).
- **Sync calls on the async saver.** A plain `def` node or tool of an async graph can call
  `subgraph.invoke()`, and `asyncio.to_thread(graph.get_state, config)` works, as with
  `AsyncPostgresSaver`. On the event loop's own thread every synchronous method raises
  `CheckpointerError` and names the async one to use; upstream's `put` and `put_writes` hang there, and
  its other methods raise `asyncio.InvalidStateError`
  ([ADR-0083](adr/0083-sync-calls-on-the-async-saver.md)).
  Never call `asyncio.run(subgraph.ainvoke())` in such a tool: the saver's pool belongs to the
  application's event loop, and calls from a second loop can stall for good and take the application's
  own calls with them. Call `subgraph.invoke()` there, or make the tool `async def` and await
  `subgraph.ainvoke()`.
- **Expiry.** The saver starts no background task. Call `asweep_expired(idle_for)` (or
  `sweep_expired` on the sync saver) on a schedule: it deletes whole threads that no root put or
  fenced root write of ours touched for `idle_for`, on the database's clock. Make `idle_for` longer
  than your longest run; a run whose thread was swept gets `ThreadConflictError` at its next put.
  Each call deletes at most `max_threads` (100 by default) threads and returns a `SweepReport`;
  call it again while `report.more` is true. Threads counted in `report.failed` are tried again
  on the next call. One whose delete ran into the server's `statement_timeout` or `lock_timeout`, or
  that a foreign key of a table of your own refers to, is also logged. A call that met such threads and
  deleted none raises the first of these errors
  ([ADR-0079](adr/0079-thinning-goes-on-after-a-timeout.md),
  [ADR-0087](adr/0087-bulk-commands-go-on-past-a-thread.md)). Delete your own rows that
  refer to a thread first, or declare the key with `ON DELETE CASCADE`.

  ```python
  from datetime import timedelta

  idle_for = timedelta(days=30)
  while (await saver.asweep_expired(idle_for)).more:
      pass
  ```

  A thread that another transaction holds is skipped and takes a place in `max_threads`, so with that many
  of them in front this loop picks the same ones again, without a pause, until they are free; `opc sweep`
  does not, and a larger `max_threads` gets past them.

  Or run it from a scheduled job with `opc sweep --older-than 30d` (see
  [Command-line operations](#command-line-operations)).

  Pass `dry_run=True` to preview one call: it locks and deletes nothing and reports how many of
  its first `max_threads` idle threads a sweep would delete or skip. Do not loop a dry run on
  `report.more`, which it never clears; for a full count, pass a `max_threads` above your thread
  count.

  `report.thread_ids` names the threads the call deleted, so you can delete what you keep beside
  them. A call that loses its connection after it deleted some threads returns the report for them,
  with `more` true, and logs the error instead of raising it.

  **A period per tenant.** Pass `filter` to sweep only threads whose latest root checkpoint's
  metadata contains it, as `alist_threads` matches. The key must be in config `metadata` on every
  run. A sweep without `filter` takes the idle threads of every tenant, so once one tenant needs a
  longer period, filter every sweep:

  ```python
  from datetime import timedelta

  for plan, idle_for in {"free": timedelta(days=30), "paid": timedelta(days=365)}.items():
      while (await saver.asweep_expired(idle_for, filter={"plan": plan})).more:
          pass
  ```

  **A period for one thread.** `ext.aset_expiry(saver, thread_ids, idle_for)` (or `set_expiry` for the
  sync saver) gives threads a period of their own. Every sweep, with or without `filter`, and
  `ext.aarchive_expired` then go by that one instead of the one they are called with, whether it is
  shorter or longer. `timedelta.max` keeps a thread for good, and `None` takes its period away:

  ```python
  from datetime import timedelta

  from open_postgres_checkpointer.ext import aset_expiry

  await graph.ainvoke(inputs, {"configurable": {"thread_id": thread_id}})
  await aset_expiry(saver, [thread_id], timedelta.max)  # after its first run
  ```

  It returns the threads it reached. One without a row in `opc_thread_head` cannot have a period: it was
  not saved yet or was deleted, or `langgraph-checkpoint-postgres` created it after `setup()`
  (`opc seed-heads` gives it a row). Setting a period does not count as activity, and does not disturb
  a run. A copy, a fork or an import starts without one. A thread that upstream's `delete_thread` deleted
  and a run starts again under the same ID still has the old one, since that delete leaves the row. Thinning and pruning go on as before, also on a
  thread that is kept for good. To see which threads have a period:

  ```sql
  SELECT thread_id, idle_for FROM opc_thread_head WHERE idle_for IS NOT NULL;
  ```

  To delete only threads with a period of their own, sweep with `asweep_expired(timedelta.max)`. During
  a rolling deploy, set the first period once every process runs the new release: an earlier one that is
  still running does not know the periods, neither when it sweeps nor when it copies or imports onto a row
  that upstream's `delete_thread` left
  ([ADR-0106](adr/0106-a-thread-with-its-own-expiry-period.md)).
- **Retention.** `aprune(thread_ids)` keeps the latest checkpoint per namespace, as upstream's
  does, and works on `DeltaChannel` threads; `keep_last=N` keeps the latest `N` and each run's
  latest instead. `adelete_for_runs(run_ids)` deletes the checkpoints of given runs, and
  `acopy_thread` copies a thread. Run-based retention needs `run_id` in config `metadata`.
  A `checkpointer=True` subgraph keeps the state it goes on from, also when a deleted run stored it, as
  long as the thread's newest root checkpoint stays. To delete the newest run and older ones, name them
  in one call.
  Deleting a thread's newest run while another run writes to it raises `SerializationFailure`, and
  retrying is safe; a run that read the thread before is refused with `ThreadConflictError`.
- **Retention by age.** `ext.aprune_older_than(saver, thread_ids, age)` (or `prune_older_than` for
  the sync saver) deletes the checkpoints older than `age`, also in a thread in daily use, and keeps
  the latest `keep_last` (1 by default) of each namespace. `ext.asweep_older_than` does it for every
  thread, or those whose latest root checkpoint's metadata contains `filter`. To keep 30 days of
  history:

  ```python
  from datetime import timedelta

  from open_postgres_checkpointer.ext import asweep_older_than

  month = timedelta(days=30)
  report = await asweep_older_than(saver, month)
  while report.more:
      report = await asweep_older_than(saver, month, after_thread=report.last_thread_id)
  ```

  A thread `langgraph-checkpoint-postgres` created after `setup()` is not visited until
  `opc seed-heads` runs. A thread that could not be pruned is counted in `report.failed`; one that ran
  into a server timeout, that a foreign key of a table of your own refers to, or whose `ts` is not a time
  is also logged ([ADR-0070](adr/0070-sweep-by-age.md),
  [ADR-0087](adr/0087-bulk-commands-go-on-past-a-thread.md)).

  With `dry_run=True` the call reports the same numbers, deletes nothing and locks no row. It goes on
  from the same cursor, so the loop above works for it too. It does not see what only a delete runs
  into, such as a foreign key of a table of your own ([ADR-0104](adr/0104-dry-run-for-thin-and-prune.md)).

  The age is counted from the time the client stored in the checkpoint: one whose client clock ran
  behind is deleted early by as much, and a copied thread keeps the original times.

  `aprune_older_than` raises the same retryable errors as `aprune` when a writer changes the thread
  meanwhile. Some older checkpoints stay because a kept one needs them, so this is not erasure
  ([ADR-0068](adr/0068-prune-by-age.md)).
- **Thinning idle threads.** `ext.asweep_thin(saver, idle_for, keep_last=N)` prunes every idle
  thread as `aprune(keep_last=N)` does, so an old conversation can still be resumed but no longer
  holds its whole history. It does not postpone expiry. Loop on `report.more`, passing the cursor
  back, since a thinned thread is still idle. A thread whose prune fails is counted in `failed`, and
  one that ran into a server timeout, or that a foreign key of a table of your own refers to, is also
  logged ([ADR-0079](adr/0079-thinning-goes-on-after-a-timeout.md),
  [ADR-0087](adr/0087-bulk-commands-go-on-past-a-thread.md)):

  ```python
  from datetime import timedelta

  from open_postgres_checkpointer.ext import asweep_thin

  report = await asweep_thin(saver, timedelta(days=7), keep_last=1)
  while report.more:
      report = await asweep_thin(
          saver, timedelta(days=7), keep_last=1, after_thread=report.last_thread_id
      )
  ```

  `report.deleted` is how many checkpoints the call deleted. `dry_run=True` works as in
  `asweep_older_than`.
- **Forking.** `ext.afork_thread(saver, source, target, checkpoint_id=...)` starts a new thread from a
  checkpoint. If an interrupt at that checkpoint was already answered, the fork holds the old answer,
  and `Command(resume=...)` returns it. To be asked again, first run the fork from that checkpoint:

  ```python
  config = {"configurable": {"thread_id": target, "checkpoint_id": checkpoint_id}}
  await graph.ainvoke(None, config)
  ```
- **Archiving idle threads.** `ext.aarchive_expired(saver, idle_for, write, discard=...)` passes each
  idle thread's bundle to your `write`, then deletes the thread, if none of its rows changed since
  the export began. `write` must return only once the bundle is durable, and must not swallow an
  error `chunks` raises. `discard` removes the bundle of a thread that was kept because it did
  change. A thread that cannot be read, whose bundle an import would refuse, or that ran into a server
  timeout ([ADR-0079](adr/0079-thinning-goes-on-after-a-timeout.md)) is kept and listed
  in the report's `failed`. `max_threads` counts the archived threads only, so one call can write and
  discard more bundles than that ([ADR-0092](adr/0092-kept-threads-do-not-count.md)). `opc archive` does
  this with one file per thread (see [Command-line operations](#command-line-operations)). To write to an
  object store:

  ```python
  import uuid
  from datetime import timedelta
  from open_postgres_checkpointer.ext import aarchive_expired

  keys: dict[str, str] = {}

  async def write(thread_id, chunks):
      keys[thread_id] = f"threads/{uuid.uuid4()}.bundle"  # never replaces an earlier one
      await upload(keys[thread_id], chunks)  # yours: returns once stored, or raises

  async def discard(thread_id):
      await delete(keys.pop(thread_id))

  report = await aarchive_expired(saver, timedelta(days=90), write, discard=discard)
  # keys now names the bundle of each thread in report.thread_ids
  ```
- **Undoing turns.** `ext.arewind_thread(saver, config)` makes the root checkpoint `config` names
  the thread's latest again and deletes everything saved after it, on the same `thread_id`. Pass a
  config from the thread's history, such as the one a turn ended on. Stop the thread's run first: a
  run still going is refused at its next root put, but its subgraphs can still store rows. A second
  rewind deletes them; do it before the next run, or a `checkpointer=True` subgraph goes on from the
  undone state. There is no redo, so fork the thread first to keep the undone turns. A thread's
  first turn has no checkpoint before it: undo that one with `adelete_thread`.

  ```python
  from open_postgres_checkpointer.ext import arewind_thread

  before = (await graph.aget_state(config)).config
  await graph.ainvoke({"messages": [("user", "a question")]}, config)
  await arewind_thread(saver, before)  # the turn is gone
  await graph.ainvoke({"messages": [("user", "a better one")]}, config)
  ```
- **Closing an account.** `ext.adelete_threads_matching(saver, {"user_id": "u1"})` deletes every thread
  of which any checkpoint's metadata contains the filter, in any namespace. Do not loop over
  `alist_threads(filter=...)` for this: it matches only the latest root checkpoint, so it misses a
  thread whose last run left `user_id` out.

  **It finds only what the stored checkpoints still say.** If a thread's first run passed `user_id` and
  its last did not, pruning can delete the checkpoint that names the user. The thread is then not found,
  the dry run does not name it, and the user's messages stay readable in it. `aprune`, with or without
  `keep_last`, `ext.asweep_thin`, `ext.aprune_older_than` and a fork with `include_history=False` can
  all do this. So:

  - pass the key in the config `metadata` of **every** run, and start before the first prune;
  - or keep your own list of each user's thread IDs and delete those with `adelete_thread`. If history
    was ever pruned while some runs left the key out, that list is the only complete one.

  Do a dry run first:

  ```python
  from open_postgres_checkpointer.ext import adelete_threads_matching

  async def threads_of(user_id, *, dry_run):
      found, after, more = [], None, True
      while more:
          report = await adelete_threads_matching(
              saver, {"user_id": user_id}, dry_run=dry_run, after_thread=after
          )
          found += report.thread_ids
          after, more = report.last_thread_id, report.more
      return found

  print(await threads_of("u1", dry_run=True))  # look at these, then
  await threads_of("u1", dry_run=False)
  ```

  - `acopy_thread`, `afork_thread` and an import keep the source's metadata, so a thread copied from
    user A to user B matches A as well and is deleted with A's threads. The dry run prints thread
    IDs only: it cannot show that a thread is shared with another user, so check the IDs against your
    own records.
  - Values match by type: `{"user_id": 42}` does not match a stored `"42"`.
  - Stop the user's runs first, and end with a dry run that names no thread. That shows that no stored
    checkpoint matches, not that nothing of the user's is left. A thread that starts to
    match only after a call picked its threads can be missed, and a run still going can write to a
    thread after its delete.
  - A thread none of whose checkpoints carries the key, because no run passed it or pruning removed the
    ones that did, is not found. Nor is one that holds only pending writes. Copies outside the
    database, such as bundles from `opc archive` and backups, are yours to delete.
  - `report.failed` names threads whose delete failed. One that collided with another transaction only
    needs another run. One that can fail every time is also logged with the reason
    ([ADR-0087](adr/0087-bulk-commands-go-on-past-a-thread.md)). If it ran into the server's
    `statement_timeout` or `lock_timeout`, run it again with a longer one. If a foreign key of a table of
    your own refers to the thread, delete your rows first, or declare the key with `ON DELETE CASCADE`.
  - Any other error, a lost connection say, ends the call without a report of the threads it had already
    deleted. It is safe to run again: those no longer match.
  - Each call reads the `checkpoints` table, at most once, since no index serves the match. On a large
    table raise `max_threads` (100 by default) to make fewer calls.
- **Listing threads.** `alist_threads(saver, filter=..., before=..., limit=...)` (or
  `list_threads` for the sync saver) pages through threads newest first by their latest root
  checkpoint, filtered on its metadata.
- **Branches.** Running a graph from an older checkpoint leaves the checkpoints after it in place,
  so the thread then holds two branches, and `aget_state_history` lists both in one sequence.
  `ext.aget_branches(saver, config)` (or `get_branches`) returns each branch's tip, newest first,
  the checkpoint it forked from and its length. A branch picker, and a run that goes on from the
  picked branch:

  ```python
  from open_postgres_checkpointer.ext import aget_branches

  branches = await aget_branches(saver, {"configurable": {"thread_id": thread_id}})
  for branch in branches:
      state = await app.aget_state(branch.config)
      print(branch.created_at, branch.length, branch.is_latest, state.values)

  await app.ainvoke(new_input, branches[picked].config)
  ```

  If the picked tip was deleted meanwhile, by `aprune` for example, the run raises
  `ThreadConflictError`: read the branches again.
- **Subgraph calls.** `ext.alist_namespaces(saver, thread_id)` (or `list_namespaces`) lists the
  thread's checkpoint namespaces, one per subgraph call, each with its latest checkpoint, also
  for calls that have finished. `prefix="node"` lists the calls that node made and what they
  called.
- **Undo menu or history panel.** `ext.alist_checkpoints` (or `list_checkpoints` for the sync saver)
  lists a thread's checkpoints newest first with their metadata and parents, and loads no channel
  values. With `filter={"source": "input"}` there is one entry per user turn, and its
  `parent_config` is the state before that turn, or None for the first:

  ```python
  from open_postgres_checkpointer.ext import alist_checkpoints

  thread = {"configurable": {"thread_id": "t1", "checkpoint_ns": ""}}
  turns = [
      c async for c in alist_checkpoints(saver, thread, filter={"source": "input"}, limit=20)
  ]
  # undo the last turn, and send something else instead
  if turns and turns[0].parent_config:
      await graph.ainvoke(new_input, turns[0].parent_config)
  ```

  Keep `checkpoint_ns` in the config: without it every subgraph's checkpoints are listed too.
  Nothing is deleted by an undo, so the menu goes on listing the undone turn; follow
  `parent_config` from the newest checkpoint of an unfiltered listing to show one branch. Runs with
  `durability="exit"` store no `input` checkpoint. If the checkpoint was pruned after it was listed,
  the run raises `ThreadConflictError`
  ([ADR-0061](adr/0061-checkpoint-timeline.md)).
- **What the agent did.** `ext.alist_steps` (or `list_steps` for the sync saver) lists the same
  checkpoints with the tasks that ran from each: node, what it wrote, its error, its interrupts. It
  shows a run's progress after a page reload without loading the state at every step:

  ```python
  from open_postgres_checkpointer.ext import alist_steps

  thread = {"configurable": {"thread_id": "t1", "checkpoint_ns": ""}}
  latest = [s async for s in alist_steps(saver, thread, limit=20)]
  for step in reversed(latest):
      for task in step.tasks:
          print(task.node, task.writes, task.error, task.interrupts)
  ```

  Show the writes first: a task keeps its error and its interrupts after it was continued and
  succeeded. Whether the thread still waits is what `ext.aget_thread_statuses` tells. After a run from
  an earlier checkpoint the list holds both branches; follow `parent_config`, as above, to show one.
  With a filter on `run_id`, a node that waited is under the run that asked, not the one that answered.

  A task a `Send` started has `node=None`, because the tables do not hold its name. A `@task` is not
  listed, its caller is. An edit by `update_state` or `Command(update=...)` is no task's write. Runs with `durability="exit"` store no steps, so there is nothing to show for
  them but a failure or an open interrupt
  ([ADR-0072](adr/0072-steps-without-state.md)).
- **A thread as it was at a time.** `ext.aget_checkpoint_at` (or `get_checkpoint_at` for the sync
  saver) returns the config of the newest checkpoint created at or before a time, or None:

  ```python
  from datetime import UTC, datetime

  from open_postgres_checkpointer.ext import aget_checkpoint_at

  thread = {"configurable": {"thread_id": "t1"}}
  then = await aget_checkpoint_at(saver, thread, datetime(2026, 12, 1, 14, 5, tzinfo=UTC))
  if then is not None:
      state = await graph.aget_state(then)
  ```

  The time is the checkpoint's `ts`, from the clock of the process that ran the graph. A pruned
  checkpoint cannot be found, so on a pruned or thinned thread the answer can be older than what
  the thread held then ([ADR-0064](adr/0064-checkpoint-at-a-time.md)).
- **An inbox of threads waiting on a human.** `ext.alist_interrupted_threads` pages through the
  threads waiting on an `interrupt()`, newest first, with the interrupts to answer. It filters and
  pages as `alist_threads` does:

  ```python
  from langgraph.types import Command
  from open_postgres_checkpointer.ext import alist_interrupted_threads

  async for thread in alist_interrupted_threads(saver, filter={"user_id": "u1"}, limit=20):
      for question in thread.interrupts:
          print(thread.config["configurable"]["thread_id"], question.id, question.value)

  # answer one of them; name the thread alone, not the checkpoint
  await app.ainvoke(
      Command(resume={question_id: answer}), {"configurable": {"thread_id": thread_id}}
  )
  ```

  When few threads wait, a call reads every older root checkpoint to find them. To bound the work,
  mark the waiting ones on a page of threads instead, whether from `alist_threads` or your own table:

  ```python
  from open_postgres_checkpointer import alist_threads
  from open_postgres_checkpointer.ext import aget_thread_statuses

  page = [t.config["configurable"]["thread_id"] async for t in alist_threads(saver, limit=50)]
  statuses = await aget_thread_statuses(saver, page)
  waiting = [t for t in page if t in statuses and statuses[t].interrupted]
  ```

  A status also says whether the latest step recorded an error (`errored`). Neither function can
  tell whether a run is active, so an answered thread still counts as waiting until the node that
  asked finishes. A thread stopped by `interrupt_before` or `interrupt_after` stores no interrupt and
  does not count ([ADR-0060](adr/0060-interrupt-inbox.md)).
- **Memory and thresholds.** Each saver keeps recent full copies to patch against, bounded by
  `base_cache_bytes` (64 MiB by default), which caps both cached bases and the largest base fetched
  on a cache miss. It counts the values' own bytes, and each one held takes about 1 KB more: 64 MiB of
  64 KiB values take 65 MiB, of 4 KiB values 79 MiB, and of 256-byte ones, the smallest it holds, up to
  293 MiB (measured on Linux with Python 3.11 and 3.14). For very many small values, set it lower; setting `base_cache_bytes=0` disables both base caching and patching (writing
  zstd-compressed full copies while still reading existing patches, unlike `full_copies_only=True`,
  which writes plain upstream-readable rows). By default (`DEFAULT_PATCH_CONFIG`), values under 256
  bytes stay plain (`min_compress_bytes=256`), values under 1 KiB are compressed but never patched
  (`min_patch_bytes=1024`), and patches are kept when at most 25% of their base's stored size
  (`patch_fraction=0.25`) and until the saver has counted that those on one base repeat as many bytes as it takes
  ([ADR-0090](adr/0090-a-new-base-once-its-patches-repeat-its-size.md)). Pass `patch_config=PatchConfig(...)` to override any of these per saver;
  every reader decodes stored values from their type tags regardless of the writer's thresholds
  ([ADR-0045](adr/0045-configurable-patch-thresholds-and-calibration.md)). On a `DeltaChannel` graph with
  many threads on one saver, `min_compress_bytes=1024` gave 6 to 10 % more turns/s for about 5 % more disk
  ([ADR-0075](adr/0075-delta-history-client-cpu.md)).
- **Compression level.** `PatchConfig(compression_level=N)` sets the zstd level, 1 to 22 (default
  3), of the full copies a put stores. A higher level trades client CPU for disk: `aput` waits for
  the compression, and so do the puts and reads that share its codec thread:
  those of the other small conversations, or of the other large ones. The cost grows with the value, and the highest levels can hold a put of a large value
  for seconds. Patches and pending writes stay at level 3, so a workload stored mostly as those
  gains little ([ADR-0053](adr/0053-full-copy-compression-level.md)).

## Command-line operations

The package installs a unified `opc` CLI (also runnable as `python -m open_postgres_checkpointer`)
for schema setup, scheduled thread expiry, calibration, rollback, and moving one thread:

- `opc setup [CONNINFO]` — applies upstream and OPC schema migrations idempotently (`--json`,
  `--prepare-threshold {N|none}`). `opc setup --print-sql` prints that SQL instead
  ([Applying the SQL yourself](#applying-the-sql-yourself)).
- `opc status [CONNINFO]` — says whether the database is ready for the installed release, without
  changing it (`--json`, `--prepare-threshold {N|none}`; see
  [below](#checking-a-database-opc-status)).
- `opc sweep --older-than DURATION [CONNINFO]` — loops `asweep_expired` across batches until
  drained or `--max-threads` is reached (`--batch-size`, `--max-threads`, `--dry-run`, `--json`,
  `--prepare-threshold {N|none}`). Accepts durations like `30d`, `12h`, `45m`, `90s`, `1d12h`,
  or positive integer seconds. `m` is minutes and there is no unit for months, so an uppercase
  `M` is refused: write six months as `180d`. A thread with a period of its own
  (`ext.aset_expiry`) goes by that one, also in `opc archive`. `--filter '{"tenant": "a"}'` sweeps only threads
  whose latest root checkpoint's metadata contains the object. `{}`, a second `--filter`
  and a key given twice are refused: put every key in one object. So are `NaN`, `Infinity` and more
  than 100 levels of nesting, for every command that takes `--filter`.
- `opc archive --older-than DURATION --output-dir DIR [CONNINFO]` — writes each idle thread to its own
  bundle file, then deletes the thread (`--filter`, `--max-threads`, `--json`,
  `--prepare-threshold {N|none}`).
- `opc thin --older-than DURATION --keep-last N [CONNINFO]` — loops `ext.asweep_thin` over the
  idle threads, keeping each one's latest `N` checkpoints (`--filter`, `--max-threads`,
  `--after-thread`, `--dry-run`, `--json`, `--prepare-threshold {N|none}`).
- `opc prune --older-than DURATION [CONNINFO]` — goes through every thread, idle or in use, as
  `ext.asweep_older_than` does, deleting the checkpoints older than that (`--keep-last`, `--filter` or
  `--thread-id`, `--max-threads`, `--after-thread`, `--dry-run`, `--json`,
  `--prepare-threshold {N|none}`).
- `opc delete --thread-id ID [--thread-id ID ...] --yes [CONNINFO]` — deletes the named threads,
  idle or not, in one transaction (`--json`, `--prepare-threshold {N|none}`). Without `--yes` it
  prints how many rows each thread has, deletes nothing and exits with code 2; with `--dry-run`
  it does the same and exits with code 0.
- `opc delete --filter JSON --yes [CONNINFO]` — deletes every thread of which any checkpoint's metadata
  contains the object, through `ext.adelete_threads_matching`. `--yes` and `--dry-run` work as above.
- `opc threads [CONNINFO]` — lists threads, newest first, for the commands that need a thread ID
  (`--filter`, `--limit`, `--before`, `--json`, `--prepare-threshold {N|none}`). It changes nothing.
- `opc calibrate [...]` — forwards directly to `opc-calibrate` (which takes `--prepare-threshold {N|none}`).
- `opc rehydrate [...]` — forwards directly to `opc-rehydrate` (which takes `--prepare-threshold {N|none}`).
- `opc usage {--thread-id ID | --top N} [CONNINFO]` — reports the rows and stored bytes of threads,
  per channel (`--json`, `--prepare-threshold {N|none}`; see
  [below](#finding-what-holds-the-disk-opc-usage)).
- `opc export --thread-id ID --output FILE [CONNINFO]` — writes one thread to a bundle file
  (`--force`, `--json`, `--prepare-threshold {N|none}`).
- `opc import --input FILE [CONNINFO]` — reads a bundle into a thread that has no rows
  (`--target-thread-id`, `--json`, `--prepare-threshold {N|none}`).
- `opc inspect FILE` — reports what a bundle holds, without a database (`--json`).
- `opc verify [CONNINFO]` — checks that every value this saver stored still decodes (`--thread-id`,
  `--max-threads`, `--after-thread`, `--json`, `--prepare-threshold {N|none}`).
- `opc digest [CONNINFO]` — prints a hash of each thread's content, to compare two databases
  (`--thread-id`, `--max-threads`, `--after-thread`, `--prepare-threshold {N|none}`; see
  [below](#comparing-two-databases-opc-digest)).
- `opc seed-heads [CONNINFO]` — gives a head row to each thread that has checkpoints and none, so
  `opc sweep` finds it (`--dry-run`, `--max-threads`, `--after-thread ID`, `--json`,
  `--prepare-threshold {N|none}`). Needed once, after [rolling out](#rolling-out). It is safe while
  graphs run, and running it again seeds only what is still missing. Each run passes every thread
  in the database, so do not schedule it with every sweep.

Every command that connects also takes `--schema NAME`, for tables in
[a schema of their own](#a-schema-for-each-tenant).

All subcommands omit `CONNINFO` by default and authenticate via libpq `PG*` environment variables
or `.pgpass`, avoiding credentials in process arguments. In a URI, write an `@` in the password or the
database name as `%40`, and a `/` in the password as `%2F`. libpq would take the rest of such a password
for the host, so the commands refuse a URI with a plain `@` there, without printing it.

When the reader of a command's output goes away, as in `opc threads | head -1`, the command ends without
a message and with exit code 141 in place of 0, the code a shell gives a program that `SIGPIPE` ended. A
command that changes data has done all its work by then, and only its result was not read; `opc digest`
stops early. A command that failed keeps its own exit code, and `opc export --output -` exits with 1,
since the bundle is incomplete ([ADR-0082](adr/0082-exit-code-141-on-a-closed-pipe.md)). Output that
cannot be written for another reason, such as a full disk, is an error on stderr and exit code 1
([ADR-0098](adr/0098-a-command-reports-lost-output-itself.md)).

### Checking a database (`opc status`)

`opc status` reads the two migration ledgers and Postgres's catalogs, scans no table that holds
threads, and exits with 1 when a check fails:

| Reported as | What | Exit status |
|---|---|---|
| `FAIL` | a migration ledger missing, behind or ahead; a table, sequence or primary key gone; a foreign key of `opc_blob_patch` gone or changed; `opc_blob_patch_base` or `opc_checkpoints_root_latest` missing or invalid; a role that may write some of the tables and lacks a privilege that saving and loading need | 1 |
| `note` | patching switched off by `rehydrate`; a table with rows and no planner statistics; one of upstream's `*_thread_id_idx` indexes missing or invalid, or another invalid index | 0 |

Where a repair is SQL, the finding's message gives it. Adding a foreign key back blocks writes
while Postgres checks the rows ([below](#adding-a-foreign-key-while-savers-write) is a way that does
not). Restoring `checkpoint_blobs` after a `DROP TABLE ... CASCADE` does
not bring these keys back, so run `opc status` again after a restore.

#### Adding a foreign key while savers write

The statement in a finding's message adds the key, or changes nothing if a row breaks it. On a large
table that saves cannot wait for, add the keys in two steps, each in a transaction of its own. These are
both keys; leave out one that `opc status` does not report, and name the schema as its message does:

```sql
SET lock_timeout = '1s';
ALTER TABLE opc_blob_patch
    ADD CONSTRAINT opc_blob_patch_row_key
        FOREIGN KEY (thread_id, checkpoint_ns, channel, version)
        REFERENCES checkpoint_blobs ON DELETE CASCADE NOT VALID,
    ADD CONSTRAINT opc_blob_patch_base_key
        FOREIGN KEY (thread_id, checkpoint_ns, channel, base_version)
        REFERENCES checkpoint_blobs (thread_id, checkpoint_ns, channel, version)
        DEFERRABLE INITIALLY DEFERRED NOT VALID;
```

```sql
ALTER TABLE opc_blob_patch
    VALIDATE CONSTRAINT opc_blob_patch_row_key,
    VALIDATE CONSTRAINT opc_blob_patch_base_key;
```

The first step waits for every open transaction that wrote to one of the two tables, and every save
waits behind it. Hence the `lock_timeout`: after a second the step fails and changes nothing. Run it again
until it gets its lock, which it then holds only for a moment. The second step, which reads the rows, does
not block writes. Add two missing keys together: with the base's alone, a delete fails. If a row breaks
a key, the second step fails and the keys you added stay, unchecked. Drop those with `DROP CONSTRAINT`,
and go on below.

#### Repairing after the foreign keys were lost

Without the keys, a prune or a delete removes values and leaves their `opc_blob_patch` rows. Postgres
then refuses to add the key, `opc verify` reports `side-row-no-value`, `opc delete` does not remove
the rows and `rehydrate` does not finish. The leftover rows have to go first. The delete below cannot
be undone, and a patch without its row can never be read again, so stop the savers and check:

1. **The two tables belong together.** If your path spans two schemas, name the schema in every
   statement here, and see
   [Repairing tables split over two schemas](#repairing-tables-split-over-two-schemas) first: beside
   another `checkpoint_blobs`, every row looks like a leftover.
2. **`checkpoint_blobs` is whole.** After a restore, bring back every missing row of it before you go on.
3. **Your role sees every row.** Row level security that hides rows of `checkpoint_blobs` makes their
   patches look like leftovers.

```sql
SELECT count(*) AS patches, count(*) FILTER (WHERE b.thread_id IS NULL) AS leftovers
FROM opc_blob_patch p LEFT JOIN checkpoint_blobs b
    USING (thread_id, checkpoint_ns, channel, version);
```

`leftovers` should be about what was pruned or deleted since the keys were lost. If it is all or nearly
all of `patches`, stop: one of the three points does not hold. Otherwise delete them and run the
`ALTER TABLE` statements of `opc status`:

```sql
DELETE FROM opc_blob_patch p WHERE NOT EXISTS (
    SELECT 1 FROM checkpoint_blobs b WHERE b.thread_id = p.thread_id
    AND b.checkpoint_ns = p.checkpoint_ns AND b.channel = p.channel AND b.version = p.version);
```

**This does not repair a patch whose base is gone** (`missing-base` in `opc verify`): the value is still
there and cannot be read, and Postgres goes on refusing the base's key. Restore the base. Or delete the
thread, then its leftover rows as above, and only then import a backup or a bundle of it.

A role that may write none of the tables, such as one for monitoring, only reads, and lacks nothing.
`DELETE` is not checked, since only deletes need it ([ADR-0088](adr/0088-status-checks-what-a-save-needs.md)).

The rest of the output is each table's estimated and dead rows, and the bytes in its rows, indexes and
TOAST; for a partitioned table, those of its partitions together. A `?` is a number the server
does not have: an estimate before the first `ANALYZE`, or dead rows on a standby, which keeps its own
counters.

It also runs on an empty database, on one only upstream's saver set up, and on a hot standby. The role
needs `SELECT` on `checkpoint_migrations`, `opc_migrations` and `opc_patching_off`; missing
statistics are only reported for the tables it can read. From code, `ext.aget_status(saver)` (sync:
`get_status`) returns the same as a `DatabaseStatus`
([ADR-0057](adr/0057-database-status.md)).

### Kubernetes `initContainer` (`opc setup`)

Run `opc setup` on a **direct** PostgreSQL connection (not through a transaction-mode pooler, since
migrations take a session advisory lock):

```yaml
initContainers:
  - name: opc-setup
    image: your-app-image:latest
    command: ["opc", "setup", "--json"]
    envFrom:
      - secretRef:
          name: postgres-direct-pg-env  # PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE
```

### Kubernetes `CronJob` (`opc sweep`)

Bound each invocation with `--max-threads` so a large backlog drains steadily across runs. It limits
the threads a run deletes, not how long it takes: one that is locked or fails does not count, since
it stays the longest idle, and enough of them would keep every run from reaching another thread. The exit
code stays 0, and a thread whose delete ran into the server's `statement_timeout` or `lock_timeout`, or
that a foreign key of a table of your own refers to, is named on stderr. A cancel with
`pg_cancel_backend` ends the run with exit code 1 and no summary. So does a `statement_timeout` on a
server whose `lc_messages` is not English, since only the message tells it from a cancel. The threads
deleted before it stay deleted. Pass `--prepare-threshold none` if the job connects through an older
PgBouncer in transaction mode:

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: opc-sweep-expired
spec:
  schedule: "15 * * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      template:
        spec:
          restartPolicy: OnFailure
          containers:
            - name: opc-sweep
              image: your-app-image:latest
              command:
                - opc
                - sweep
                - --older-than
                - 30d
                - --batch-size
                - "100"
                - --max-threads
                - "1000"
                - --json
              envFrom:
                - secretRef:
                    name: postgres-pg-env  # PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE
```

Preview what a schedule would delete without mutating anything using
`opc sweep --older-than 30d --max-threads 1000 --dry-run --json`. `--dry-run` counts at most
`--max-threads` threads to delete (or `--batch-size`, default `100`, when `--max-threads`
is omitted); `more=true` means additional idle threads remain beyond those.

For a period per tenant or plan, run one job for each, every one with its own `--filter`: a sweep
without it takes the idle threads of all of them.

```yaml
command: ["opc", "sweep", "--older-than", "30d", "--filter", '{"plan": "free"}', "--json"]
```

### Keeping a period of history (`opc prune`)

`opc sweep`, `opc thin` and `opc archive` only touch idle threads. To also bound the history of
threads in daily use, run this from the `CronJob` above:

```yaml
command: ["opc", "prune", "--older-than", "30d", "--json"]
```

It deletes as soon as it runs. To see first how many checkpoints it would delete, add `--dry-run`: it goes
through the same threads and deletes nothing. No thread is deleted whole: each keeps its latest `--keep-last`
checkpoints (1 by default) and what the kept ones need. `--older-than` needs a unit: a plain number,
which the other commands read as seconds, is refused. `--thread-id` prunes only the threads you name.

Threads it could not prune are counted in `failed`, leave the exit code at 0, and are tried again by
the next run. One whose stored `ts` is not a time, that a foreign key of a table of your own refers to,
or whose prune ran into the server's `statement_timeout` or `lock_timeout`, can fail on every run and is
named on stderr with the reason. Any other error,
such as a lost connection or a cancel with `pg_cancel_backend`, ends the run with exit code 1 and no
summary. So does a `statement_timeout` on a server whose `lc_messages` is not English, since only the
message tells it from a cancel. What the run had pruned stays pruned; running it again is safe and
starts from the first thread.

`--max-threads N` ends a run once it has deleted something from `N` threads. Threads with nothing to
delete and threads that failed do not count, so a scheduled job with a limit passes the threads that
earlier runs pruned and reaches the last ones, as long as it prunes threads faster than they get old
checkpoints. The limit bounds from how many threads a run deletes, not how long it takes: each run reads
the threads it passes again. To go on from where a run stopped instead, pass the `--after-thread`
argument it prints (`last_thread_id` with `--json`).

Pruning can delete the checkpoint whose metadata names a user, and deleting that account's threads by
metadata then no longer finds the thread. "Closing an account" in
[Behaviour that differs](#behaviour-that-differs-from-upstreams-saver) says what to do about it.

### Thinning and deleting (`opc thin`, `opc delete`)

To thin idle threads on a schedule, use the `CronJob` above with this command:

```yaml
command: ["opc", "thin", "--older-than", "7d", "--keep-last", "5", "--json"]
```

`opc thin` deletes history as soon as it runs; with `--dry-run` it only counts what it would delete. It goes
through the threads in `thread_id` order,
100 to a batch, and tries each once. Threads whose prune failed, also by running into the server's
`statement_timeout` or `lock_timeout`, are counted in `failed`, leave the exit code at 0, and are tried
again by the next run. One that ran into a timeout, that a foreign key of a table of your own refers to,
or that holds a value Postgres cannot read, can fail on every run and is named on stderr with the reason.
Other errors end the run as they end `opc prune`. With `--max-threads` it prints the
`--after-thread` argument that goes on from where it stopped (`last_thread_id` with `--json`).
Leave `--max-threads` out of a scheduled job: every run starts from the first thread, and a thread
that keeps more than `N` checkpoints, for its runs or its `DeltaChannel` history, is picked again
each time, so enough of those would use up the limit before the rest are reached.

```bash
opc delete --thread-id t1 --thread-id t2        # prints the row counts, exits with code 2
opc delete --thread-id t1 --thread-id t2 --yes  # deletes them
opc delete --filter '{"user_id": "u1"}' --dry-run  # names every thread u1 has a checkpoint in
opc delete --filter '{"user_id": "u1"}' --yes      # deletes them
```

With `--filter`, each thread goes in its own transaction. One whose delete fails is kept and named on
stderr, the rest are deleted, and the exit code is 1. If its delete collided with another transaction, run
it again. If it ran into the server's `statement_timeout` or `lock_timeout`, or a foreign key of a table of
your own refers to it, stderr also gives that reason: remove it first, or every run fails the same way.
What the filter matches, copies of a thread included, is under "Closing an account" in
[Behaviour that differs](#behaviour-that-differs-from-upstreams-saver).

A thread ID with no rows is reported with 0 rows and is not an error, so a repeated delete
succeeds. The counts are read just before the delete, which also takes what a run commits in
between.

### Finding what holds the disk (`opc usage`)

```bash
# The ten threads with the most stored bytes
opc usage --top 10

# Two threads you name, as JSON
opc usage --thread-id t1 --thread-id t2 --json
```

For each thread it reports its checkpoints, and per channel its values and pending writes, split into
plain values (as upstream stores them), full copies the saver compressed, and patches. Checkpoint
namespaces are added together. Small values LangGraph keeps inside the checkpoint row, such as
numbers and strings, count as checkpoint bytes.

- **Bytes** are the values as Postgres stores them, after its own compression. Keys, row headers,
  indexes, dead rows and free space are not counted, so the tables on disk are larger than the sum.
- **`--thread-id`** reads only the named threads' rows, by index. A thread that does not exist reports
  0 rows. From code, `ext.aget_thread_usage(saver, thread_ids)` (sync: `get_thread_usage`) returns the
  same as `ThreadUsage` objects, one per ID in the order given.
- **`--top`** reads every row of `checkpoints`, `checkpoint_blobs` and `checkpoint_writes`, without the
  values in TOAST. Run it when that load is acceptable, or against a replica. It has no function in
  `ext`.

It never writes. The database must be migrated, as for the saver
([ADR-0058](adr/0058-thread-usage.md)).
### Archiving before deletion (`opc archive`)

To keep a copy of what a schedule deletes, use the `CronJob` above with this command and a volume
mounted at the output directory:

```yaml
command: ["opc", "archive", "--older-than", "90d", "--output-dir", "/archive", "--json"]
```

- **The directory** must exist. It is not created, so a volume that is not mounted is an error and not
  a copy on the container's own disk.
- **Each thread** is written to a temporary file, synced to disk, and renamed; the directory is synced
  too (not on Windows). Only then is the thread deleted, in one transaction, and only if its rows are
  the ones present before the export began. Otherwise it is kept and its file removed (`kept`).
- **File names** are lowercase: up to 64 letters, digits and hyphens made from the thread ID, a hash
  of the ID, the time and a random part, then `.bundle`. No file is ever replaced. `--json` lists each
  thread's file, and `opc inspect FILE` names the thread. Only the owner can read them (mode `0600`):
  they hold the messages in the clear.
- **Failures.** A thread with a value that cannot be read or that an import would refuse (1 GiB),
  whose file lacks a stored row because an index is damaged, whose delete collided with another transaction or was refused by a foreign key, or whose export or
  delete ran into the server's `statement_timeout` or `lock_timeout`, is left whole and listed under
  `failed`, with the reason on stderr; the exit code stays 0. A full disk ends the run with exit code 1;
  the threads archived before it stay archived.
- **`--max-threads`** counts the archived threads only. A thread that is kept or fails can stay the longest
  idle, and would take a place in every run. So a run can write and remove more files than that
  ([ADR-0092](adr/0092-kept-threads-do-not-count.md)).
- **After a crash** there may be a `.bundle.partial` file, which is not an archive, or a `.bundle`
  whose thread still exists. The next run writes that thread another file.
- `--filter` takes one non-empty JSON object, matched against the metadata of each thread's latest root
  checkpoint. `{}`, a second `--filter` and a key given twice are refused.

`opc import --input FILE` restores a thread. An idle period should exceed the longest run, as for
`opc sweep`; `opc sweep --dry-run` with the same `--older-than` counts the idle threads first.

### Finding threads (`opc threads`)

```bash
opc threads "$DB_URI" --filter '{"tenant": "a"}' --limit 20
opc threads "$DB_URI" --filter '{"tenant": "a"}' --json | jq -r '.threads[].thread_id'
```

Each line shows when the thread's latest root checkpoint was created, that checkpoint's ID, the thread
ID in quotes, and the checkpoint's metadata. It is `alist_threads` on the command line, so `--filter`
matches the latest root checkpoint only, and a thread that has none is not listed.

`--limit` is 50 unless given. When more threads remain, the last line gives the `--before` argument that
continues the list (`next_before` with `--json`, null on the last page): repeat the command with it, and
with the same `--filter`. The time is the one stored in the checkpoint by the client that wrote it.
`opc sweep` and `opc thin` go by the last write on the database's clock instead, so do not work out from
this list which threads they will pick.

### Moving one thread (`opc export`, `opc import`, `opc inspect`)

```bash
# Write one thread to a file, look at it, and read it into another database
opc export "$SOURCE_URI" --thread-id t1 --output t1.bundle
opc inspect t1.bundle
opc import "$TARGET_URI" --input t1.bundle

# Or copy it under another ID without a file
opc export "$DB_URI" --thread-id t1 --output - | opc import "$DB_URI" --input - --target-thread-id t1-copy
```

- **The bundle** is format version 2 ([ADR-0052](adr/0052-streamed-export-bundle.md)): plain upstream
  rows as one zstd stream, written and read in memory that does not grow with the thread. `opc import`
  and `opc inspect` also read version 1 files, written by `ThreadExport.to_bytes()`, which they hold
  in memory whole. A bundle does not hold the thread's own expiry period: set it again after an import
  with `ext.aset_expiry`.
- **Export** writes to a temporary file beside `FILE` and renames it once the bundle is complete, so a
  failed export leaves nothing under that name. An existing file is replaced only with `--force`. The
  file is readable by its owner only (mode `0600`), since it holds the thread's messages in the clear.
  The export keeps one connection and one snapshot open while it runs.
- **Import** needs a database `opc setup` has run on and a thread ID with no rows, and prints that ID.
  It runs in one transaction: a truncated or damaged bundle writes nothing. Import only from a trusted
  source: the values are stored as given and reach the application's serializer on the next read.
- **Size.** An imported thread is stored in upstream's plain rows, as large as upstream's saver would
  store it, until `opc compact --thread-id ID` compresses them (to full copies, not patches).
- **Inspect** reads the bundle to its end, so it also finds a truncated or damaged one (exit code 1). It
  never deserializes a value.

### Checking stored values (`opc verify`)

```bash
# After a restore, or on a standby: check everything; exit code 1 means a problem was found
opc verify

# One thread, as JSON
opc verify --thread-id t1 --json
```

`opc verify` ([ADR-0056](adr/0056-verify-stored-values.md)) decompresses every compressed value, patch
and pending write, which checks the checksum stored with each, and compares `opc_blob_patch` with the
values it names. It changes nothing, so savers can keep running, and it also runs on a hot standby and on
a database where `opc setup` never ran. It lists each problem with its thread, namespace, channel, version
or pending write, and a kind:

| Kind | What is wrong |
|---|---|
| `damaged` | The stored bytes do not decode, or a patch does not fit its base's bytes |
| `damaged-base` | A patch whose base does not decode |
| `missing-base` | A patch whose base is not found: it has no row, or a damaged index hides it |
| `base-is-patch` | A patch whose base is itself a patch |
| `no-side-row` | A patch for which `opc_blob_patch` names no base |
| `side-row-not-patch` | An `opc_blob_patch` row for a value that is not a patch |
| `side-row-no-value` | An `opc_blob_patch` row for a value that has no row |
| `not-found-by-key` | A row seen in its thread but not found by its key, so its bytes were not checked: an index of its table is damaged |
| `duplicate-key` | Two or more rows have this key, and only one was checked: the primary key is damaged |

- **A missing row is not reported.** When a value's row is missing altogether, `opc verify` says
  nothing, and a run then goes on silently with that channel missing. LangGraph itself writes
  checkpoints that name a version with no stored value, so the two cannot be told apart. A clean report
  therefore does not prove that a restore brought every row back;
  [`opc digest`](#comparing-two-databases-opc-digest) can, if you ran it before.
- **A damaged index can hide more than is reported.** An operating system upgrade, or a failover to a
  host with another C library, can change how text sorts, which damages indexes on text.
  `not-found-by-key` names the rows that `opc verify` saw and could not find again. Rows, and whole
  threads, that the index hides from it altogether are not reported. After such a change, `REINDEX` the
  checkpoint tables first, then run `opc verify`.
- **Not checked:** upstream's plain rows, which carry no checksum, and the serializer's own type tag:
  nothing is deserialized, so a tag the serializer does not know passes here and fails the read.
- **Cost.** It reads and decompresses everything this saver stored. `--max-threads N` stops after `N`
  threads and prints the `--after-thread` option that continues. Prefer such batches on a large
  database: a run that is interrupted or fails, as a standby can cancel a long query, prints none of the
  problems it had found.
- **Exit code 1** also means that the check itself failed, for example to connect; then the reason is on
  stderr and no report is printed.
- **Repair.** For `not-found-by-key` or `missing-base`, first run `REINDEX TABLE` on the checkpoint
  tables, then `opc verify` again: a damaged index loses no value, and what it caused is then gone from
  the report. For `duplicate-key`, delete all but one of the rows first: `REINDEX` fails while there are
  two. For `side-row-no-value`, see
  [Repairing after the foreign keys were lost](#repairing-after-the-foreign-keys-were-lost). For
  `side-row-not-patch`, delete only the value's row in `opc_blob_patch`; the value does not need it. For
  the other kinds, restore the damaged row or the thread from a backup or a bundle, or delete the thread:
  [Rows that do not decode](rollback.md#rows-that-do-not-decode) has the steps. A delete removes a
  thread's `opc_blob_patch` rows through the foreign keys: where `opc status` reports those missing,
  [Repairing after the foreign keys were lost](#repairing-after-the-foreign-keys-were-lost) has the order
  of the steps.

From Python, `ext.averify` (or `verify` for the sync saver) checks up to `max_threads` threads per call:

```python
from open_postgres_checkpointer.ext import averify

report = await averify(saver)
problems = [*report.problems]
while report.more:
    report = await averify(saver, after_thread=report.last_thread_id)
    problems += report.problems
```

### Comparing two databases (`opc digest`)

```bash
# Before and after a restore, a move, a failover, compact or rehydrate; PG* name the database
opc digest > before.txt || exit 1
opc digest > after.txt || exit 1
diff <(sort before.txt) <(sort after.txt) && echo "nothing was lost"
```

`opc digest` ([ADR-0071](adr/0071-thread-digest.md)) prints one line per thread, `sha256:v1:…` and the
quoted thread ID, with non-ASCII characters escaped. The hash covers every checkpoint, stored value, pending write and metadata of the
thread, so a missing or changed row changes its line, and a missing thread has none. It changes nothing in
the database, and also runs on a hot standby and on a database where `opc setup` never ran, unless its upstream
tables are so old that `checkpoint_writes` has no `task_path` column.

- **The same thread has the same line** before and after `opc compact` and `opc rehydrate`, after an
  export and import, and on another Postgres version. Values count as the bytes the serializer made,
  however they are stored. Nothing is deserialized.
- **Sort before `diff`.** Threads come in the order of the database's collation, which two databases need
  not share.
- **Stop the writers first**, or compare idle threads only: each thread is read in a snapshot of its own,
  and any put, prune or expiry changes its line.
- **Exit code 1** means that a value of a thread does not decode, or that a thread named with
  `--thread-id` has no rows. Each is reported on stderr and has no line; the others are still printed.
  `opc verify` says what is damaged. Any other error, such as a lost connection, also exits 1, and stops
  the run.
- **A thread without a line is not compared.** One that is unreadable in both databases makes no
  difference to `diff`, and two failed runs leave two equal files. So check the exit code of `opc digest`
  itself, as above; a pipe into `sort` hides it.
- **On Windows** lines end in CRLF: compare with a file from another system by `diff --strip-trailing-cr`.
- **`--max-threads N`** stops after `N` threads and prints the `--after-thread` option that continues, on
  stderr.
- **Not a signature.** It finds loss and damage. Whoever can write to the tables can compute a new hash.

From Python, `ext.athread_digest` (or `thread_digest` for the sync saver) returns one thread's hash, or
`None` when the thread has no rows:

```python
from open_postgres_checkpointer.ext import athread_digest

assert await athread_digest(restored, "t1") == await athread_digest(original, "t1")
```

## Calibrating configuration from existing data

Before adopting — or after running in production — you can run `opc-calibrate` against an existing
`langgraph-checkpoint-postgres` or `open-postgres-checkpointer` database to measure projected disk
savings and get recommended `PatchConfig` and `base_cache_bytes` values for your actual workload:

```bash
# Authenticate via PG* environment variables or .pgpass (strictly read-only)
opc-calibrate

# Sample a specific slice of threads with a read-only SQL SELECT (e.g. date range or single agent)
opc-calibrate --thread-query "SELECT DISTINCT thread_id FROM checkpoints WHERE metadata->>'agent' = 'researcher'"

# Emit machine-readable JSON, sizing base_cache_bytes for 128 concurrent active threads
opc-calibrate --max-threads 200 --active-threads 128 --json
```

`opc-calibrate` decodes any existing `opc:` rows back to raw serde bytes, replays each sampled
channel history through the real zstd compressor and patcher while accounting for `opc_blob_patch`
heap and B-tree index overhead, and never writes to the database (`--thread-query` executes inside
`SET TRANSACTION READ ONLY` via a server-side cursor). Sampling spreads `--max-bytes` of decoded
bytes across the selected threads and redistributes unused budget from smaller threads to both
earlier and later cut threads, so a corpus that fits under `--max-bytes` is read whole regardless
of thread order while memory stays a small multiple of `--max-bytes` plus the two largest
values: a read stops at the value that fills its share, and the server sends none after it.
Within each thread's share,
pending writes get at least half and whatever its blobs leave unused, so a thread that fits under
its share is read whole. When the cap cuts a thread's blobs or pending writes, both are trimmed to
their shared checkpoint prefix so neither table is over-represented in the cut sample; the report
says what the cap cut (blobs, writes, threads left unread).

The report also breaks the sampled bytes down by table (blobs or pending writes), namespace kind
(`root` for the empty `checkpoint_ns`, `subgraph` for any other) and channel. Each row shows its
decoded bytes, which are what upstream stores, and its projected stored bytes under the
recommended configuration. The text output gives root and subgraph totals and the ten channels
with the most stored bytes; `--json` and `CorpusStats.channel_bytes` list every channel. Both the
projection and the recommended configuration use zstd level 3, whatever level your savers write
with; keep another one with `dataclasses.replace(report.recommended_config, compression_level=N)`. The
replay stores each thread as one process that keeps the thread's base in memory between turns. If yours do not
(a new process for each turn, or turns spread over many), keep `patch_fraction` at its default when the report
recommends a higher one ([ADR-0090](adr/0090-a-new-base-once-its-patches-repeat-its-size.md)). The
breakdown describes the sample: when `--max-bytes` cut a thread, it covers the shared early
checkpoint prefix of each cut thread, not the whole database.

From Python ([API reference](api-reference.md#open_postgres_checkpointer.calibrate)):

```python
from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer.calibrate import calibrate

report = await calibrate(
    DB_URI,
    max_threads=100,
    active_threads=64,
    thread_query="SELECT DISTINCT thread_id FROM checkpoints WHERE (checkpoint->>'ts')::timestamptz >= now() - interval '7 days'",
)
print(report.format_text())

async with AsyncOpenPostgresCheckpointer.from_conn_string(
    DB_URI,
    patch_config=report.recommended_config,
    base_cache_bytes=report.recommended_base_cache_bytes,
) as saver:
    ...
```

Synchronous code calls `calibrate_sync` with the same arguments instead.

## Compacting existing upstream history in place

Adopting an existing `langgraph-checkpoint-postgres` database requires no data migration, so
historical rows remain in upstream's plain full-copy format until pruned or expired. Once no
replica runs upstream's saver (step 3 of [Rolling out](#rolling-out)), you can compress existing
`checkpoint_blobs` and `checkpoint_writes` rows in place with `opc compact` (also installed as
`opc-compact`; [ADR-0050](adr/0050-in-place-compaction.md)):

```bash
# Preview exact savings in a read-only transaction (no locks, no writes)
opc compact --dry-run

# Compact in bounded passes of 100 threads (64 MiB batch budget by default)
opc compact --max-threads 100

# Compact specific threads with a custom threshold and emit JSON
opc compact --thread-id t1 --thread-id t2 --min-compress-bytes 512 --json
```

`opc compact` rewrites each plain row as a compressed full copy when that is smaller; it never
writes a patch and never changes a thread's fence, so savers can keep running while it works. An
`aprune(strategy="keep_latest")` or `adelete_for_runs` on a thread compaction is rewriting can fail with
`SerializationFailure`; retrying it is safe. It
locks each thread's `opc_thread_head` row with `FOR UPDATE SKIP LOCKED` (skipping threads another
transaction holds, without waiting), refuses if `opc_patching_off` is set (a dry run does not, so its
savings cannot be had there), leaves internal `__*` channels and already-compacted `opc:` rows untouched, and writes rows that
[`rehydrate`](rollback.md) turns back into upstream's format. In-place updates leave dead tuples;
run `VACUUM` (or `pg_repack`) on `checkpoint_blobs` and `checkpoint_writes` afterwards to give the
space back.

A thread that deadlocks with another transaction or runs into the server's `statement_timeout` or
`lock_timeout` does not end the run. It is counted in `threads_failed` and named on stderr, and the exit
code stays 0 ([ADR-0087](adr/0087-bulk-commands-go-on-past-a-thread.md)). What was already
rewritten of it stays and reads back the same, and a run from the start tries the rest again. If it times
out every time, give that run a longer timeout or a smaller `--batch-bytes`.

From Python ([API reference](api-reference.md#open_postgres_checkpointer.compact)):

```python
from open_postgres_checkpointer.compact import compact

after_thread = None
while True:
    report = await compact(DB_URI, max_threads=100, after_thread=after_thread)
    print(report.format_text())
    if not report.has_more:
        break
    after_thread = report.last_thread_id
```

## Known limits

Figures below come from the benchmark cases in
[benchmarks/README.md](https://github.com/davidallada/open-postgres-checkpointer/blob/main/benchmarks/README.md)
on PostgreSQL 16. Those against upstream 3.3.0 are from 2026-12-27 ([results](design/results-1-7-0.md)); the others are from before
the first release.

- On a `DeltaChannel` graph upstream's saver is faster, because it has only the new messages to write. Against
  3.3.0, our `put` p50 is 1.1–1.8× upstream's (0.3–1.6 ms more), and one saver does 0.75–0.85× the turns/s. On agent
  threads of 1 to 10 MB, `get_tuple` takes 0.4–0.7 ms more. On a new connection a `put` takes about 1–1.5 ms more
  again, to plan its larger statement. Keep the saver's pool open across runs, not one per request.
- **Long texts.** Upstream's saver stores a state field that is a plain `str` whole in every checkpoint. This one
  stores a text of 1,024 characters or more once, and as a patch when it grows
  ([ADR-0096](adr/0096-a-long-text-is-a-value-of-its-own.md)). SQL of your own that reads such a text from
  `checkpoint -> 'channel_values'` no longer finds it there: use `aget_channel_values`. A script that changes a
  stored text has to give the channel a new version, as for a list. Without one, an older version of this saver, and
  upstream's after `rehydrate`, read the text that was stored first. This version reads the change, unless the save
  named the old version as new. The text that was stored first also stays in `checkpoint_blobs`: to be sure that a
  private text is gone, delete the thread. A thread written before keeps its text in each checkpoint until the text
  changes. `full_copies_only=True` and `base_cache_bytes=0` store text as upstream does.
- At 8 concurrent threads on one saver, the plain graph's `put` p50 is 3.8× its
  single-thread p50, about as upstream's (3.6×). The time is spent
  waiting for the event loop of the process running the graphs, not in the saver
  ([concurrent-put-profile.md](design/concurrent-put-profile.md)); spreading the threads over more
  processes should shorten it (not measured).
- `TranscriptChannel`, in beta in `langgraph` 1.3.3, is not supported. A put that holds one raises
  `CheckpointerError` and stores nothing of that checkpoint. A graph compiles without an error,
  because LangGraph does not tell the saver which channels it has. A thread that already holds a
  plain message list goes on as one. Use `add_messages` or a `DeltaChannel` for new threads.
- A value larger than `base_cache_bytes` is stored as compressed full copies: no base over the
  bound is held or fetched (`base_cache_bytes=0` disables patching altogether).
  Raising the bound lets such a value patch up to about 128 MB, past which a value and
  its base no longer fit zstd's window; set it per saver for threads of 64–128 MB values.
- With a 16, 64 and 256 MiB base cache, 50 threads of about 1 MB on one saver grew RSS by 28 MB,
  64 MB and 40 MB, against upstream's 26 MB: inside the bar of 2× the cache bound plus upstream's
  growth.
- A subgraph call stores its whole input, and its first value, as full copies each call
  (an open follow-up).
- An encrypting serializer, such as LangGraph's `EncryptedSerializer`, gets no patch saving: equal
  data encrypts to different bytes, so every changed value is stored whole.

The measured numbers behind these are in the [README](https://github.com/davidallada/open-postgres-checkpointer#benchmarks)
and the [design notes](design/README.md).

## Limiting how long a call can take

The saver sets no `statement_timeout` or `lock_timeout`, and Postgres has none by default, so a save
behind a lock that somebody holds waits until it is released
([ADR-0107](adr/0107-no-default-statement-limits.md)). Set the limits that suit your application:

```python
AsyncOpenPostgresCheckpointer.from_conn_string(
    DB_URI, conn_kwargs={"options": "-c statement_timeout=30s -c lock_timeout=5s"}
)
```

- A save that runs into one raises psycopg's `QueryCanceled` or `LockNotAvailable` and stores nothing.
  The saver goes on working. A prune of many threads raises too, and the threads before stay pruned. A
  sweep counts the thread in `failed` and goes on.
- `options` here replaces one in the connection string: put everything in one of the two.
- **Behind PgBouncer, set them for the role** (`ALTER ROLE app SET statement_timeout = '30s'`). It
  refuses a connection that names them in `options`.
- `setup()` lifts them while it migrates. The other long operations do not: give an export, a sweep,
  `opc compact` or `opc rehydrate` a connection with higher limits, or none.
- `idle_in_transaction_session_timeout`, and `transaction_timeout` from Postgres 17 on, end the session
  of an `ext.aexport_thread_stream` whose reader is slower than that. Postgres 16 and older refuse a
  connection that names `transaction_timeout`.

## Behind a connection pooler

The integration suite (`tests/integration/test_pgbouncer.py`) runs the saver through PgBouncer
1.26.1 in transaction mode (`pool_mode = transaction`, `max_prepared_statements = 200`), with
`setup()` run on a direct connection first. Through the pooler, `aput`, `aput_writes`,
`aget_tuple`, `alist` and `adelete_thread` pass, and the fence refuses a second run's
`aput_writes` and `aput` (`ThreadConflictError`). Two clients pass:

- **Pool once.** Where the pooler already keeps the server connections, pass the saver a
  `psycopg_pool.AsyncNullConnectionPool(DB_URI, kwargs={"autocommit": True, "prepare_threshold": None}, open=False)`,
  which opens a connection per operation, keeps none and prepares no statement. This is tested.
- **Prepared statements.** `from_conn_string` and `open_pool` set `prepare_threshold=0`, as
  upstream's `from_conn_string` does, which prepares each statement on first use. In transaction
  mode that needs PgBouncer 1.22 or newer with `max_prepared_statements` above 0 and a libpq from
  PostgreSQL 17 or newer
  ([psycopg](https://www.psycopg.org/psycopg3/docs/advanced/prepare.html#using-prepared-statements-with-pgbouncer)).
  `from_conn_string`'s defaults are tested through PgBouncer 1.26.1 with such a libpq (the test
  skips this case on an older one), and fail with `max_prepared_statements = 0`. Not tested:
  older PgBouncer or libpq; there, pass `conn_kwargs={"prepare_threshold": None}`, and
  `--prepare-threshold none` to the commands that connect, `opc rehydrate` and `opc compact` included.
- **A schema for each tenant.** Pass [`schema=`](#a-schema-for-each-tenant), not a `search_path`: that
  belongs to the server connection, which serves another client after each transaction. Two savers
  with different schemas on one pool are tested through PgBouncer, with and without prepared
  statements. With them, `max_prepared_statements` counts each schema's statements separately.
- **Run `setup()` on a direct connection.** Its migration lock is a session lock
  ([Advisory locks](#advisory-locks)), and in transaction mode the unlock can reach another
  server connection than the one holding it. When that happens `setup()` logs a warning; the lock
  stays held until the pooler closes that server connection. `setup()` through the pooler is not
  tested. Session mode keeps one server connection per client and has neither constraint; it is
  not tested either, nor is any pooler other than PgBouncer.

## Reading from a replica

To move reads off the primary, build a second saver on a pool to a hot standby. It needs no
option of its own:

```python
async with (
    AsyncOpenPostgresCheckpointer.from_conn_string(PRIMARY_URI) as saver,
    AsyncOpenPostgresCheckpointer.from_conn_string(REPLICA_URI) as replica,
):
    app = builder.compile(checkpointer=saver)  # runs
    history = builder.compile(checkpointer=replica)  # get_state, get_state_history
```

`tests/integration/test_read_replica.py` runs this against a streaming hot standby:

- **Reads work.** `aget_tuple`, `alist`, a graph's `aget_state` (with `DeltaChannel` history),
  `alist_threads`, and `aget_latest_tuples` and `aget_channel_values` from `ext`.
- **Writes fail** with `psycopg.errors.ReadOnlySqlTransaction`: `aput`, `aput_writes`,
  `adelete_thread`, `aprune`, `acopy_thread`, and so any graph run on the replica's saver.
- **Run `setup()` on the primary.** On the standby it only succeeds once the primary's migrations
  have been replayed there, when it has nothing to do. Until then the replica's saver raises
  `MigrationError` on first use.

A standby can lag, so a read may miss the newest checkpoints, and a thread it has not received yet
reads as `None`. What that means for the primary depends on what you pass it:

- **To a graph, pass the `thread_id` alone.** A config taken from a state or tuple names a
  `checkpoint_id`, and LangGraph treats a run from it as time travel: it reads that checkpoint again
  on the primary and continues from there. The fence does not refuse this, because that read is
  fresh. If the primary had moved on, the thread's latest state silently loses the newer turns
  (their checkpoints stay in its history). Any old config does the same, replica or not.
- **Straight to the primary's saver, a lagging config is refused.** `aput` and `aput_writes` raise
  `ThreadConflictError` when the thread has moved on since the replica's read, and write nothing.

PostgreSQL can also cancel a long read on a standby that conflicts with replay
([hot standby conflicts](https://www.postgresql.org/docs/current/hot-standby.html#HOT-STANDBY-CONFLICT));
the saver does not retry it. Not tested.

## Supported versions

| | Supported |
|---|---|
| Python | 3.11, 3.12, 3.13, 3.14 (CI runs the unit suite on each; the integration suite runs on 3.13, 3.14 and, with the oldest supported dependencies, 3.11) |
| PostgreSQL | 15 and 16, required in CI and in the weekly integration matrix; 17 and 18 run in that matrix as early warning, without failing it |
| `langgraph-checkpoint` | 4.3.1 up to, not including, 5 |
| `langgraph-checkpoint-postgres` | the tables and migrations of 3.2.0 and 3.3.0, which are the same (not a dependency: the saver carries its migrations) |
| `psycopg` | 3.3.6 or newer (older versions can hang when a task is cancelled on Python 3.11) |
| `psycopg-pool` | 3.2 or newer |

## Storage format and versioning

What the saver stores beside upstream's rows:

- **Type tags.** In the `type` column of `checkpoint_blobs` and `checkpoint_writes`, a value of
  ours is tagged `opc:zstd:<serde type>`, a full copy the saver compressed (one zstd frame with
  its content size and checksum), or, in `checkpoint_blobs` only, `opc:zstd-patch:<serde type>`,
  a patch: the value compressed with its base's bytes as a zstd prefix. Upstream's tags never
  start with `opc:`, and a custom serde's must not: the saver refuses such a value with
  `CheckpointerError` before writing anything. Values under 256 bytes, values zstd does not shrink, and every value written
  in full-copies mode keep the serde's own type and bytes, as upstream writes them. A value of
  1 KiB and up is stored as a patch when the saver holds a base for it, the patch is at most a
  quarter of the base's stored size, and what the saver has counted the patches on that base to repeat
  ([ADR-0090](adr/0090-a-new-base-once-its-patches-repeat-its-size.md)) is within that size.
  Pending writes are compressed by the same rule, never patched.
- **Tables.** `opc_blob_patch` names each patch's base, which is always a full copy, so a read
  applies at most one patch (index `opc_blob_patch_base`). `opc_patching_off` holds `rehydrate`'s
  switch. `opc_thread_head` and the sequence `opc_head_seq` hold each thread's head and
  generation, for `ThreadConflictError` and expiry, and its own expiry period if it has one. The partial index
  `opc_checkpoints_root_latest` on `checkpoints` serves thread listing.
- **Migration ledger.** Our tables come from our own migrations, recorded in `opc_migrations`
  (version 10 in this release). Upstream's ledger, `checkpoint_migrations`, records only
  upstream's migrations.

**What a version promises.** From 1.0.0 on, the stored format (the type tags, the frames and
`opc_blob_patch`) changes only in a major release, and every release reads what an earlier one
stored. `tests/corpus/ours/` guards that: it holds rows this saver wrote in the format 1.0.0rc1
ships, and an integration
test builds a database at the migration versions they record, runs the current `setup()` on it
and checks every read against the values recorded when the rows were written. Those files are
never regenerated to match the code; a new format adds files beside them.

**Python API stability.** From 1.0.0 on, the public Python API is everything listed in
`open_postgres_checkpointer.__all__` together with `open_postgres_checkpointer.rehydrate`
(`rehydrate`, `rehydrate_sync`, `RehydrateReport`, `DEFAULT_BATCH_BYTES`), the `opc-rehydrate`
CLI, `open_postgres_checkpointer.calibrate` (`calibrate`, `calibrate_sync`, `CalibrationReport`, `CorpusStats`,
`ChannelBytes`, `StorageEstimate`, `DEFAULT_MAX_THREADS`, `DEFAULT_MAX_BYTES`, `DEFAULT_ACTIVE_THREADS`), the
`opc-calibrate` CLI, `open_postgres_checkpointer.compact` (`compact`, `compact_sync`,
`CompactReport`, `DEFAULT_BATCH_BYTES`), and the unified `opc` CLI (`setup`, `sweep`, `calibrate`, `rehydrate`, `compact`). Everything in `_`-prefixed modules (`_connection`, `_sql`, `_patch`,
`_migrations`, `_errors`) and any `_`-prefixed attribute is internal and may change in any release.
That public API includes `stats()` on both savers and the `SaverStats` it returns: in-process
counters (base-cache hits, misses and evictions, wire-skip hits, patch and full-copy writes,
`ThreadConflictError` refusals, puts retried because a base was deleted or replaced) that are never reset, shared with
`with_allowlist` clones, and read without a lock, so a snapshot taken while calls run is not
atomic.
Public breaking changes happen only in a major release; deprecations emit `DeprecationWarning` for
at least one minor release before removal.

A later 1.x release may add migrations of its own. A saver checks both ledgers on its first
operation and raises `MigrationError` when either records a version newer than it knows, so an
earlier release refuses a database that a later release's `setup()` has migrated instead of
writing into tables it does not know. It also raises when the database is behind, until
`setup()` brings it to its head. A saver checks once, so a process already running when the
ledger moves keeps running. To go back, see
[Going back to an earlier release](rollback.md#going-back-to-an-earlier-release).

**Mixed versions during a rolling deploy.** A release that adds a migration: run its `setup()`
once, from one process, then replace the replicas; until a replica is replaced, a restart of it
raises `MigrationError`. Whenever replicas that cannot read our rows are still running
(upstream's saver, or a release of ours that does not know a newer format), deploy the new one
with `full_copies_only=True` first. In that mode every row it writes is upstream's, which every
version reads; drop the flag once no such replica is left. That does not help an encrypting serializer
whose key comes from a `ContextVar`: releases up to 1.5.2 read stored values with the variable's default
key only, so replace those replicas all at once (see the changelog). Nor can a release up to 1.5.2
go on with a thread that holds text with a NUL character, `NaN` or an infinity: it reads the thread, and
its next save fails without storing anything ([ADR-0086](adr/0086-values-jsonb-refuses-go-to-blobs.md)).

## Advisory locks

The saver takes two Postgres advisory locks:

- **Migrations.** When a ledger is missing or behind, `setup()` takes the session lock on the
  single key `1869637475` (`0x6F706763`, ASCII `opgc`) with `pg_try_advisory_lock`, so
  concurrent `setup()` calls of ours run one at a time. It polls for up to 120 seconds, then
  raises `MigrationError` naming the key; `pg_locks` shows the holder (`locktype` advisory,
  `objid` 1869637475). It releases the lock when it finishes. Upstream's `setup()` does not take
  it. On a database already at its head `setup()` only reads the two ledgers and which schema the
  tables are in: no lock and no DDL, so a role without `CREATE` on the schema can call it.
- **Copies.** `acopy_thread` / `copy_thread` takes the transaction lock on the key pair
  `(1869636468, hashtext(target_thread_id))` (`1869636468` is ASCII `opct`), so copies to one
  target run one at a time. Postgres keeps one-key and two-key advisory locks apart, so the two
  never meet.

Both are for the whole database, not for one schema. With [`schema=`](#a-schema-for-each-tenant), the
`setup()` calls of two tenants wait for each other, and so do copies to the same thread ID.

`setup()` also needs table locks on a database it has migrations to apply to: creating our side
table adds foreign keys to `checkpoint_blobs`. Each such statement waits at most 1 second for its
lock, so statements arriving behind it are not held up for longer, and is retried after 2 seconds
until the same 120-second deadline. A transaction left open on the table for that long makes
`setup()` raise `MigrationError`; calling it again continues
([ADR-0043](adr/0043-migration-lock-timeout.md)).

An application that takes the same keys serializes against the saver: holding the migration key
makes a `setup()` with migrations to apply wait and then fail; holding a copy key makes each
copy whose target hashes to it wait. Two targets whose `hashtext` collide only make their
copies take turns. The locks never decide what is written: each copy checks in its own
statement that its target holds no rows and refuses otherwise, and the primary keys refuse a
duplicate row.

## When upstream adds a migration

The saver carries upstream's migrations as of `langgraph-checkpoint-postgres` 3.3.0 (version 9 in
`checkpoint_migrations`) and refuses a database whose ledger records a newer version, raising
`MigrationError`: a newer upstream's tables may differ from the ones this saver writes. So:

- Upgrading `langgraph-checkpoint-postgres` in an application changes nothing in the database
  until its `setup()` runs.
- Once a newer upstream's `setup()` has applied a new migration, this saver stops at its next
  check, at a saver's first operation.
- Using that database needs a release of this package that carries the new migration. Until one
  is out, do not run a newer upstream's `setup()` on a database this saver uses.

## When upstream changes the delta-history API

LangGraph rebuilds a `DeltaChannel` value by calling the saver's `aget_delta_channel_history`
(or `get_delta_channel_history`), and this saver overrides both with a query of its own. Upstream
marks the method beta: in `langgraph-checkpoint` 4.3.2 its docstring says the signature, the
return shape (`DeltaChannelHistory`) and the interaction with `_DeltaSnapshot` blobs may change.

- **The dependency's upper bound** ([Supported versions](#supported-versions)) keeps the next
  major release of `langgraph-checkpoint` from installing beside this package. A release inside
  the bound can still change a beta method.
- **The weekly `upstream-drift` workflow** installs the newest `langgraph`,
  `langgraph-checkpoint`, `langgraph-checkpoint-postgres` and `psycopg`, past this package's lock
  and bounds, and runs the vendored-migrations, contract and write-ordering checks, the corpus,
  upstream's baseline conformance and this saver's own conformance against them. Among those,
  `tests/integration/test_upstream_written.py` checks that this saver's delta history equals
  upstream's saver's on the same rows. The job runs on a schedule, not on pull requests, and moves
  no pin: a failure names the drift, and the pins move by hand, with evidence. It sees a new
  major release only once a `langgraph` release accepts one (`langgraph` 1.2.24 requires
  `langgraph-checkpoint` below 5).

What follows for an application is not decided yet. A new major release of `langgraph-checkpoint`
needs a release of this package that widens the bound. How this package would follow a change to
the beta method inside the bound, or its removal, and whether such a change would count as a
breaking change under [Python API stability](#storage-format-and-versioning), are open.
