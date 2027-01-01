# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- `ext.aimport_thread_stream` closes the async generator it reads when the import fails. An
  `ext.aexport_thread_stream` passed to it kept its pooled connection and its snapshot until Python's garbage collector
  ran.

### Documentation

- How to limit the time a call can take with `statement_timeout` and `lock_timeout`, and why the saver sets neither
  ([ADR-0107](docs/adr/0107-no-default-statement-limits.md)).
- How to add a lost foreign key back while savers go on writing.

## [1.8.0] - 2026-12-28

### Added

- `opc thin --dry-run` and `opc prune --dry-run`, and `dry_run=True` on `ext.asweep_thin`, `ext.asweep_older_than` and
  their sync twins, report how many checkpoints a run would delete, and delete nothing. They take the steps of the real
  run up to its delete and lock no row. `ThinReport.deleted` and the output of `opc thin` give that number for real runs
  too ([ADR-0104](docs/adr/0104-dry-run-for-thin-and-prune.md)).
- `ext.aset_expiry(saver, thread_ids, idle_for)` (sync: `set_expiry`) gives threads an expiry period of their own.
  `asweep_expired`, `ext.aarchive_expired`, `opc sweep` and `opc archive` go by it instead of the one they are called
  with. `timedelta.max` keeps a thread for good, and `None` takes its period away. **This release adds a migration**
  (10, a column of `opc_thread_head`): run `setup()` once before you replace the replicas. Earlier releases then refuse
  the database when they start; [Going back to an earlier release](docs/rollback.md#going-back-to-an-earlier-release)
  has the steps. Set the first period once every process of the application and every sweep job runs this release
  ([ADR-0106](docs/adr/0106-a-thread-with-its-own-expiry-period.md)).
- `opc setup --print-sql` prints the SQL that `setup()` runs on an empty database, for a migration tool of your own or
  a review before it runs. It connects to nothing, may be run again, and `setup()` finds nothing to do afterwards
  ([ADR-0103](docs/adr/0103-print-the-setup-sql.md)).
- `schema="tenant_a"` on both savers, `rehydrate`, `compact` and `calibrate`, and `--schema` on the `opc` commands, name
  the schema the tables are in. Async savers for several schemas can share one pool, also behind PgBouncer in transaction
  mode, where a `search_path` does not hold
  ([langgraph#7345](https://github.com/langchain-ai/langgraph/issues/7345)). `setup()` creates the schema if it is
  missing. Without the setting nothing changes ([ADR-0105](docs/adr/0105-schema-setting.md)).

### Changed

- `opc prune --max-threads N` ends once it has deleted something from `N` threads. It counted every thread it visited, so
  a scheduled job with a limit pruned the same first threads each time and never reached the last ones. A run with a
  limit can now visit every thread, so the limit no longer bounds how long it takes. `max_threads` of
  `ext.asweep_older_than` still counts the threads visited
  ([ADR-0104](docs/adr/0104-dry-run-for-thin-and-prune.md)).

## [1.7.0] - 2026-12-28

### Added

- `saver.on_connection(conn)` lends the async saver a connection you hold, for as long as a block lasts. In a
  transaction of yours, `adelete_thread`, `acopy_thread`, `ext.afork_thread` and saves commit or roll back with your own
  rows. Such a saver shares the first one's threads and base cache, so one for each run or request costs next to nothing
  ([ADR-0102](docs/adr/0102-a-saver-on-a-connection-the-caller-holds.md)).

### Changed

- A large conversation no longer holds up the others of its saver. Those of 1 MiB or more are serialized, compressed and
  read on a second thread. While one of 50 MB was saved, a graph step of a small one took 43 ms at the median instead of
  212, and 42 instead of 124 with a `DeltaChannel`. Disk, client CPU and memory were the same. A saver without a large
  conversation starts no second thread and works as before. A serializer of your own can now be asked to load or save two
  values at the same time
  ([ADR-0101](docs/adr/0101-large-conversations-have-a-codec-thread-of-their-own.md)).
- The README and the docs quote figures measured against `langgraph-checkpoint-postgres` 3.3.0, also where that saver is
  faster ([results](docs/design/results-1-7-0.md)). They say that 3.2.1, not 3.3.0, was the first release whose async
  saver holds no saver-wide lock on a pool.

### Security

- With LangGraph's `EncryptedSerializer`, short text, numbers and booleans of a channel are encrypted too. They were
  stored readable in the `checkpoints` table, as `langgraph-checkpoint-postgres` still stores them
  ([langgraph#10150](https://github.com/langchain-ai/langgraph/issues/10150)). So was longer text with
  `full_copies_only=True` or `base_cache_bytes=0`, when it was larger than the cache, and when an older checkpoint of
  the thread already held it. **Rows stored before stay readable until you delete or prune them.** SQL of your own that
  reads such a value from `checkpoint -> 'channel_values'` no longer finds it there; `aget_channel_values` returns it.
- With that serializer, a save is refused with a `CheckpointerError` when such a value has no version, or was changed
  without a new one, as a script may do in a stored checkpoint. `graph.update_state` gives it one. A long text that a
  script changed that way under 1.6.x stays readable until the channel is set again
  ([ADR-0100](docs/adr/0100-encrypt-every-channel-value.md)).

### Fixed

- When a task saves its writes again, a new resume value, interrupt or error is kept also when the same call writes to
  other channels. The first one stayed, without an error
  ([langgraph#10077](https://github.com/langchain-ai/langgraph/issues/10077)).
- A checkpoint saved again under another parent takes that parent, and a repeated special write its new place in the
  order. The first ones stayed ([langgraph#10078](https://github.com/langchain-ai/langgraph/issues/10078)). A put that
  names no parent, or the checkpoint itself, keeps the stored parent.
- A `DeltaChannel` keeps its whole history when a parent has a higher ID than its child, as a host whose clock is behind
  leaves one. The history ended there without an error, and a prune then deleted the rest
  ([langgraph#10250](https://github.com/langchain-ai/langgraph/issues/10250)). `ext.aget_channel_history` goes on there
  too, also in pages; a fork at such a checkpoint still ends there. `langgraph-checkpoint-postgres` still does all three
  ([ADR-0099](docs/adr/0099-repeated-saves-follow-the-in-memory-saver.md)).
- A sweep that is cancelled part way forgets the threads it has deleted by then, as one that ends does. A subgraph's
  run still going on one of them could store checkpoints without their long texts.

## [1.6.1] - 2026-12-27

### Changed

- The async saver refuses every call in a forked process when it was in use before the fork, with a
  `CheckpointerError`, as the sync saver and its own synchronous methods did. The child used the parent's
  connections: the parent could then read another thread's checkpoint without an error, and the child hung.
  `langgraph-checkpoint-postgres` still does this. Create the saver and its pool in the child. A saver whose pool
  each worker opens itself (`gunicorn --preload`), or on a null pool used only for `setup()`, works as before. By
  default uWSGI does not tell Python that it forks, so async calls are not refused there
  ([ADR-0097](docs/adr/0097-refuse-a-saver-that-was-in-use-before-a-fork.md)).
- An `opc` command whose output cannot be written, as on a full disk, says so in one line and exits with 1, or with
  its own exit code when it failed. On Python 3.11 to 3.13 it lost some 4 to 8 KB of output without an error and
  exited with 0: two runs of `opc digest > file` then compared as equal, whatever had changed between them. With
  `PYTHONUNBUFFERED=1` a report could be cut short in the same way.
- `opc archive --output-dir ""` is refused, as a directory that does not exist is. It wrote the bundles to the current
  directory and deleted the threads, which a script does whose variable for the directory is not set.
- `alist`, `list` and the thread listings free a page of checkpoints before they load the next one, so reading a
  long history holds one page of values in memory instead of two. For 400 checkpoints with 100 KB values, the peak
  fell from 19.8 to 10.1 MiB.
- `opc verify` and `opc digest` quote the thread ID in their hint for the next page as the other commands do:
  `--after-thread='a b'`, where it was `'--after-thread=a b'`. A shell reads both the same way.
- `ext.alist_interrupted_threads` refuses a `before` it cannot use with the message of `alist_threads`. It is a
  `ValueError`, as before.

### Fixed

- `opc calibrate`, `opc compact` and `opc rehydrate` report an operating-system error (`OSError`) in one line on
  stderr, as the other commands do. It was a traceback. The exit code stays 1.
- Code that changes the `config` of a checkpoint a listing gave it no longer changes where the listing goes on. The
  next page could skip or repeat checkpoints.
- `setup()` rebuilds an index whose build died because `langgraph-checkpoint-postgres` ran its own `setup()` at the
  same moment. Two builds of one index can deadlock, and one of upstream's `*_thread_id_idx` indexes then stayed
  invalid for good, while ours returned without an error. A database already in that state, or one whose `setup()`
  was killed in the middle of such a race, is not repaired by the next `setup()`: `opc status` names the index and the
  statement that repairs it.
- Two threads that import from the package for the first time at the same moment no longer get an `ImportError`
  about `psycopg`, as could happen with imports inside request handlers. `import open_postgres_checkpointer` now
  loads `psycopg` at once.
- `setup()` on a database whose `checkpoints` table you partitioned names the index you have to build, and goes on
  once it is there. It failed with `cannot create index on partitioned table "checkpoints" concurrently` before, also
  with the index in place. The statement `opc status` gives for a missing index of such a table works now, too.
- `setup()` refuses a database of `langgraph-checkpoint-postgres`'s deprecated `ShallowPostgresSaver` before it
  changes anything. It failed halfway with an error about a foreign key.
- A listing keeps the `filter` it was started with when the caller changes the dict in the loop. From the second
  page on, `alist` with a `checkpoint_ns`, the thread listings and `ext.alist_checkpoints` listed rows of the
  changed filter.
- A put or a pending write that the fence refuses raises `ThreadConflictError` also when no connection is free to
  look up the thread's head for the message. It raised `PoolTimeout`, and `SaverStats.thread_conflicts` did not
  count it.
- A put on a pool that was never opened no longer says that the pool "is already closed".

## [1.6.0] - 2026-12-25

### Changed

- A state field that is a plain text of 1,024 characters or more is stored once, and as a patch when it grows,
  as a list is. It was stored whole in every checkpoint, as `langgraph-checkpoint-postgres` does: an unchanged
  text of 5 MB took 160 MB after 11 turns and now takes 5.2 MB. A thread written before keeps its text in each
  checkpoint until the text changes. `full_copies_only=True` and `base_cache_bytes=0` store text as before.
  Version 1.5.3 reads and continues a thread whose text is stored the new way, so a rolling deploy works.
  Three things to know for code of your own that works on stored checkpoints
  ([ADR-0096](docs/adr/0096-a-long-text-is-a-value-of-its-own.md)):
  - SQL that reads such a text from `checkpoint -> 'channel_values'` no longer finds it there: use
    `ext.aget_channel_values`.
  - A script that changes such a text has to give the channel a new version, as for a list. Without one, older
    versions of this saver, and `langgraph-checkpoint-postgres` after `rehydrate`, read the text that was stored
    first. This version reads the change, unless the save named the old version as new.
  - The text that was stored first stays in `checkpoint_blobs` when a script changes it. To be sure that a private
    text is gone, delete the thread.
- A run's first read no longer fetches a large value again that has not changed since the saver last
  read or wrote it, such as a list of documents or a long text kept in the state. With an unchanged one of
  5 MB, a turn of a short chat read 1.5 MB of stored values and now reads about 420 bytes: `get_tuple`
  takes 2.8 ms instead of 22.7 ms at p50. It holds for values the base cache holds (`base_cache_bytes`), and
  `SaverStats.wire_skip_hits` counts them too
  ([ADR-0091](docs/adr/0091-a-read-leaves-out-what-the-saver-holds.md)).
- Reading the history of a `DeltaChannel` thread costs Postgres much less when the channel's last stored
  value is many checkpoints back, as for the files of a Deep Agent, and a new database no longer reads
  every pending write of the thread at each step until its tables are analysed. What is read back and what
  is stored do not change ([ADR-0089](docs/adr/0089-delta-history-reads-stretches.md)).
- A long chat takes less disk: with messages of 600 characters, all tables and indexes together take 23 %
  less for 400 messages and 37 % less for 800. The patches between two full copies repeat each other, and
  the saver now writes the next full copy once they have repeated as many bytes as it takes. It counts in
  memory: a process that does not keep a thread's base between turns stores what it did before. A value of
  which a part is taken out for some steps and put back can take more
  ([ADR-0090](docs/adr/0090-a-new-base-once-its-patches-repeat-its-size.md)).
- `max_threads` of `ext.aarchive_expired` and `ext.archive_expired`, and `--max-threads` of `opc archive`,
  now count archived threads only. **This changes what they mean:** they also counted the threads a call
  kept. A thread that something writes to during each export, or whose head row stays locked, is kept every
  time and stays the longest idle, so enough of them kept every call from reaching another thread. One call
  can now write and discard more bundles than `max_threads`
  ([ADR-0092](docs/adr/0092-kept-threads-do-not-count.md)).
- A `PatchError` that the `write` callback of `ext.aarchive_expired` or `ext.archive_expired` raises ends
  the call, as any other error of `write` does. It was taken for a thread that cannot be read: the thread
  was listed in `failed` and the call went on.
- `opc sweep` ends with exit code 1 when an operator cancels its statement with `pg_cancel_backend`, as
  the other commands do. Once it had deleted a thread of the batch, it went on with the next batch. On a
  server whose `lc_messages` is not English, a `statement_timeout` now ends it too, as only the message
  tells the two apart.
- `ext.aexport_thread` raises `PatchError` for a lost value that a checkpoint still names. It
  left the value out of the `ThreadExport` without an error.
- `opc verify` and `ext.averify` report a row they see in a thread but do not find by its key as
  `not-found-by-key`, which a damaged index causes, as after a change of the server's collation. They
  counted such a pending write as checked and reported no problem, and ended in a `KeyError` for such a
  value. Two rows with one key, which such an index can let in, are reported as `duplicate-key`; only one
  of them had been checked.

### Fixed

- A failed call of the sync saver, or of the async saver's synchronous methods, no longer keeps its whole
  state in memory until Python's garbage collector runs. 30 failed saves of a 20 MB state held 1.1 GB.
- A serializer or cipher that raises `StopIteration`, such as a key lookup with `next()` that finds
  none, no longer makes the call hang for good on Python 3.11. The call raises `RuntimeError`, as on
  later versions.
- The sync saver works in an `atexit` hook, and in a thread that goes on after the main one. There
  `get_state`, `update_state` and `list` raised `RuntimeError: cannot schedule new futures after shutdown`.
  A new connection to a host name still fails there: give the server's address too, as `hostaddr` in the
  connection string ([ADR-0095](docs/adr/0095-codec-work-on-the-loop-at-exit.md)).
- Leaving the block of `AsyncOpenPostgresCheckpointer` no longer hangs while calls of its synchronous
  methods hold every thread of asyncio's default executor.
- `OpenPostgresCheckpointer` raises `CheckpointerError` where it hung under gevent (`gunicorn -k gevent`),
  mostly without an error, and names what to use instead, `gthread` workers: when it is opened on Python
  3.13.12, 3.14.3 or later, or after gevent patched only one of threads and the queue module, and at a call
  if gevent patched threads after it was opened. Where it works under gevent, nothing changes
  ([ADR-0094](docs/adr/0094-refuse-the-sync-saver-where-gevent-hangs-it.md)).
- The error for `list()` of `AsyncOpenPostgresCheckpointer` on its event loop's own thread says to use
  `async for` with `alist()`. It said to await it, which cannot work.
- `rehydrate` no longer stops at a value, patch or pending write that does not decompress. One such row
  ended it and every rerun, and the threads after it stayed unreadable to
  `langgraph-checkpoint-postgres`. It now rewrites every other row, leaves the damaged ones as they are,
  then raises `PatchError` and names them. `--dry-run` reports its figures beside a damaged row and warns
  about it ([ADR-0093](docs/adr/0093-rehydrate-goes-on-past-a-damaged-row.md)).
- Copying, forking or importing a thread works on a database whose `default_transaction_isolation` is
  `serializable` or `repeatable read`. It could raise `psycopg.errors.SerializationFailure` because
  other threads were being saved, and for the second of two copies to one new thread id, which now gets
  the documented `ValueError`.
- `ThreadConflictError` says that the thread may have been deleted or swept, and how to go on: with a
  config that holds only the `thread_id`. It said that another writer had moved the head, and to read
  the thread again, which does not help with a config kept from before a delete. It also names a cause
  that is easy to miss: a graph that a node calls on its own run's `thread_id`.
- The README and the guide say that a new thread's first turn is not fenced, so that a second run
  started before it has ended can be stored beside it, and what happens to a second graph that a node
  calls on the same `thread_id`.
- On a connection whose `client_encoding` is `SQL_ASCII`, `setup()` names the encoding and the
  remedy (`client_encoding=utf8`). It failed with `function set_config(bytea, unknown, boolean) does
  not exist`.
- A connection string given in the wrong place (`opc <url> status`, or twice) is no longer printed
  with its password by the argument error. Every command leaves it out, and `opc inspect`, which takes a
  file, refuses one.
- `opc-calibrate` prints its report on a console that cannot encode all of it, with escapes, as the other
  commands do. It ended with a `UnicodeEncodeError` and printed nothing.
- `opc rehydrate`, `opc compact` and `opc calibrate` take `--prepare-threshold`, as the other commands
  do. Behind a PgBouncer that keeps no prepared statements they failed with `prepared statement
  "_pg3_0" already exists`, so there was no way to roll back through it.

## [1.5.3] - 2026-12-25

### Security

- `OpenPostgresCheckpointer` uses a serializer assigned after it is opened
  (`saver.serde = EncryptedSerializer(...)`), as `PostgresSaver` does. It ignored one without an error, so
  values and pending writes were stored unencrypted, and a strict msgpack serializer did not block a
  type. One passed to `from_conn_string(serde=...)` was used, and `AsyncOpenPostgresCheckpointer` was not
  affected. Rows already stored stay as they are: with an `EncryptedSerializer` their `type` has no `+`.

### Changed

- A serializer sees the caller's context variables also for stored values, as with
  `langgraph-checkpoint-postgres`. The saver called it on a thread without them. So a cipher that takes
  the tenant's key from a `ContextVar` encrypted values with the variable's default and pending writes
  with the tenant's key, and a run could not resume from an interrupt or go on from a thread
  `langgraph-checkpoint-postgres` wrote. **If your cipher reads such a variable and the variable has a
  default:** values stored by earlier releases are encrypted with that default, and are now read with the
  caller's key. Before you upgrade, let the cipher's `decrypt` try the default key when the caller's does
  not fit: by the cipher name it is given, if that names the key, or when the authentication of an
  authenticated cipher such as AES-GCM fails. Keep it until those threads are deleted. Then replace all
  processes at once, not one by one: an earlier release decrypts values with the default key only, so it
  cannot read a thread this one has written, also after you go back to it and with `full_copies_only=True`.
  Only a `decrypt` that finds the key by the cipher name alone works on both. A cipher whose key is fixed
  when it is created is not affected.
- `opc status` and `ext.aget_status` fail with `privilege_missing` when the role may write some of the
  tables but lacks a privilege that saving and loading need, and name the `GRANT`. They called the
  database ready, and the first save then failed, for example without `USAGE` on `opc_head_seq`
  ([ADR-0088](docs/adr/0088-status-checks-what-a-save-needs.md)).
- A save no longer hangs for many minutes when the database host vanishes without closing the
  connection. Connections now default to `tcp_user_timeout=60000`, so it fails after about 60 s on
  Linux over TCP; set the parameter yourself to change it
  ([ADR-0084](docs/adr/0084-tcp-user-timeout-default.md)).
- An `opc` command whose reader goes away, as in `opc threads | head -1`, ends without a traceback and
  with exit code 141 in place of 0. It used to exit with 120 or 1, also after its work was committed. A
  command that failed keeps its own exit code. `opc-calibrate`, `opc-compact` and `opc-rehydrate` do the
  same ([ADR-0082](docs/adr/0082-exit-code-141-on-a-closed-pipe.md)).
- The commands refuse a connection URI whose password holds a plain `@` or `/`, and say to write it as
  `%40` or `%2F`. libpq took the rest of the password for the host, and the error message showed it. A
  plain `@` in the database name is refused too, as the two look the same: write it as `%40`.
- `compact` and `opc compact` go on past a thread that deadlocks or runs into the server's
  `statement_timeout` or `lock_timeout`. They count it in the new `threads_failed` and name it in the log or
  on stderr. `opc compact` then exits with 0, as
  `opc sweep` does; it used to end at that thread with exit code 1
  ([ADR-0087](docs/adr/0087-bulk-commands-go-on-past-a-thread.md)).
- `asweep_expired` logs a thread that a foreign key of the application's own table refers to, and a call that
  deleted none because of such threads raises the error. The documented loop on `more` never ended when
  they were the longest idle ([ADR-0087](docs/adr/0087-bulk-commands-go-on-past-a-thread.md)).

### Fixed

- Listing checkpoints (`alist`, `aget_state_history`) no longer holds up the saver's other reads and
  puts while it decodes a page of up to 100 checkpoints. It lets them go first about every 5 ms, or
  after each checkpoint that takes longer.
- `opc status` shows the rows and sizes of a partitioned table's partitions. It showed 0 bytes.
- The guide says what `base_cache_bytes` does not count: about 1 KB for each value held.
- The `ThreadConflictError` message no longer says the refused run's nodes have all run: under
  `durability="async"` they may have, and `langgraph` 1.3.3 stops the run soon after a save failed.
- A plain `def` node or tool of an async graph can call `subgraph.invoke()`, and
  `asyncio.to_thread(graph.get_state, config)` works, on `AsyncOpenPostgresCheckpointer` as on
  `AsyncPostgresSaver`. Its synchronous methods raised a `NotImplementedError` without a message. They
  still raise on the event loop's own thread, now with an error that names the method to await
  ([ADR-0083](docs/adr/0083-sync-calls-on-the-async-saver.md)).
- `OpenPostgresCheckpointer(pool)`, the form `PostgresSaver` takes, raises a `TypeError` that names
  `from_conn_string`. It named two missing internal arguments.
- `ext.aexport_thread_stream`, `opc export` and `opc archive` leave out an `opc_blob_patch` row whose
  value is gone, as a restore without the foreign keys and a later prune leave it. The export raised
  `KeyError`, and `opc archive` failed on that thread on every run. A value that a checkpoint still names
  is refused with a `PatchError` instead: it is lost, not left over. The export error for a pending
  write that does not decompress now names the thread, checkpoint and task.
- `opc archive` and `ext.aarchive_expired` keep a thread, in `failed`, when its bundle does not hold every
  row they would delete. A damaged index, as after a change of the server's collation, could hide
  checkpoints and pending writes from the export, and the thread was deleted all the same. `opc export`,
  `ext.aexport_thread_stream` and `ext.athread_digest` raise `PatchError` for a row they find in the
  thread but not by its key, and for two rows with one key, which such an index can let in.
- The adoption guide says how to repair a missing foreign key of `opc_blob_patch` that Postgres refuses
  to add because values are gone, and `opc status` points there.
- `ext.aarchive_expired` logs why a thread failed, and `opc archive` prints it to stderr.
- `ext.aarchive_expired` and `opc archive` go on past a thread that an application's `ON DELETE RESTRICT`
  key holds on Postgres 18, and list it in `failed`. `RestrictViolation` ended the call, and every run
  left another bundle of a thread that still existed
  ([ADR-0087](docs/adr/0087-bulk-commands-go-on-past-a-thread.md)).
- `adelete_for_runs` no longer deletes the state a `checkpointer=True` subgraph goes on from. When no later
  run had called the subgraph, its next call began from nothing, and one already going on from it could lose
  its older `DeltaChannel` values. The subgraph's newest checkpoint now stays while the thread's newest
  root checkpoint does ([ADR-0077](docs/adr/0077-a-subgraphs-own-history-outlives-its-run.md)).
- `adelete_thread` and `aprune(strategy="delete")` no longer leave part of a thread behind when they race
  this saver's first run on a thread `langgraph-checkpoint-postgres` created. What stayed read back
  without the values that run had not changed. Now the delete takes what the run saved with it, or the run
  raises `ThreadConflictError`; rarely, one of the two raises `psycopg.errors.DeadlockDetected`, and
  nothing is half-deleted ([ADR-0078](docs/adr/0078-first-put-and-delete-meet-at-the-parent.md)).
- `ext.arewind_thread` no longer refuses a checkpoint of a pruned thread whose `DeltaChannel` values are
  stored whole. It took them for lost when a step since had left the channel alone.
- `ext.asweep_thin` and `opc thin` go on past a thread whose prune runs into the server's
  `statement_timeout` or `lock_timeout`, or that holds a value Postgres cannot read, and count it as
  failed. The error ended the pass, and as every pass starts from the first thread, those after it were
  never thinned ([ADR-0079](docs/adr/0079-thinning-goes-on-after-a-timeout.md)).
- `ext.aarchive_expired` counts a thread that changed during its export as kept also when the connection
  is lost just then. It raised `psycopg.Rollback`, which is no `psycopg.Error`, and `opc archive` ended
  with a traceback.
- `ext.aarchive_expired` and `opc archive` go on past a thread whose export or delete runs into the
  server's `statement_timeout` or `lock_timeout`: they keep the thread, remove its bundle and list it in
  `failed`. The error ended the call. As the longest-idle thread goes first, every later call ended there
  too, and one whose delete timed out left another bundle each time
  ([ADR-0079](docs/adr/0079-thinning-goes-on-after-a-timeout.md)).
- `asweep_expired` and `opc sweep` go on past a thread whose delete runs into such a timeout and count it
  in `failed`; `asweep_expired` also logs its ID. The error ended the sweep, and as the longest-idle thread
  goes first, every later sweep ended at the same thread. A call of `asweep_expired` that deleted no
  thread still raises the timeout, once it has tried them all
  ([ADR-0079](docs/adr/0079-thinning-goes-on-after-a-timeout.md)).
- `ext.aimport_thread_stream` raises a `psycopg.Rollback` that its `chunks` raised. When rows had
  already gone in, it returned the thread ID although nothing was stored.
- `SystemExit` raised in a `configure`, `reset` or `reconnect_failed` callback that the sync saver got in
  `pool_kwargs` no longer makes every call wait forever. The pool logs it and goes on, as with any
  other error in the callback.
- `opc archive --max-threads N` no longer counts a thread that fails, nor `opc sweep --max-threads N` one
  that fails or is locked. `N` such threads kept every run from reaching another one, since they stay the
  longest idle. `opc sweep --dry-run` counts the same way.
- `opc thin` and `opc sweep` name a thread on stderr whose prune or delete ran into a server timeout, as
  `opc prune` does.
- `rehydrate` no longer deadlocks with a delete or prune of a thread it is rewriting. One of the two
  failed with `psycopg.errors.DeadlockDetected`.
- `rehydrate` and `compact` no longer lose the connection when `batch_bytes` is about 1 GiB or more.
  More than 512 MiB now counts as 512 MiB.
- `rehydrate` and `compact` no longer read a whole table again for each page of rows when the planner
  statistics say that few rows are left to rewrite, as on a large adopted database.
- `compact` no longer raises a bare `psycopg.Rollback` when its connection dies as a batch rolls back.
- A saver no longer stores a value nobody can read when another process deleted its thread and created or
  copied it again. If the channel versions coincided, the saver patched the next value against the value it
  still held. The save succeeded, and later reads of the thread raised `PatchError`. This took a subgraph, a
  save without the fence token, or a run that had read the new thread
  ([ADR-0080](docs/adr/0080-a-patch-names-the-row-it-was-made-against.md)).
- Graphs run on a database or role whose `default_transaction_isolation` is `repeatable read` or
  `serializable`. A run's own saves met at the same row, and about half of the runs failed with
  `psycopg.errors.SerializationFailure`. The statement that lost is now sent once more, at
  `read committed` ([ADR-0085](docs/adr/0085-resend-once-at-read-committed.md)).
- On such a database `ext.arewind_thread` no longer leaves a subgraph's checkpoint behind that was being
  saved when the rewind began.
- A plain channel can hold text with a NUL character, `NaN` or an infinity. The save failed with
  `psycopg.errors.UntranslatableCharacter` or `InvalidTextRepresentation`, and so did every resume. A
  thread stuck on such a value goes on at its next resume. `langgraph-checkpoint-postgres` reads such a
  value where it reads this saver's others (`full_copies_only=True`, or after `rehydrate`), but still cannot
  save one itself. Releases up to 1.5.2 cannot either: after a rollback to one, or on a replica that still
  runs one, the next turn of such a thread fails, without losing anything
  ([ADR-0086](docs/adr/0086-values-jsonb-refuses-go-to-blobs.md)).
- `ext.adelete_threads_matching` and `opc delete --filter` go on past a thread whose delete runs into the
  server's `statement_timeout` or `lock_timeout`, list it in `failed` and say why. The error ended the call
  with no thread named, and every later call ended there too
  ([ADR-0087](docs/adr/0087-bulk-commands-go-on-past-a-thread.md)).
- `opc thin`, `opc prune` and `opc delete --filter` name a thread on stderr that a foreign key of the
  application's own table refers to, with the constraint, and `ext.asweep_thin`, `ext.asweep_older_than`
  and `ext.adelete_threads_matching` log it. They only counted it, or on Postgres 18 ended there if the key
  has `ON DELETE RESTRICT` ([ADR-0087](docs/adr/0087-bulk-commands-go-on-past-a-thread.md)).
- `adelete_thread`, `aprune(strategy="delete")` and `asweep_expired` lock the tables in the order that a
  prune and upstream's `delete_thread` use. In their old order, one of them and a prune or upstream delete
  of the same thread could deadlock, and one of the two failed with `psycopg.errors.DeadlockDetected`.
  Upstream's `prune(strategy="keep_latest")` goes in another order: where it still runs on such a thread,
  it and a delete can now deadlock more often, and one of the two gets that error.

## [1.5.2] - 2026-12-24

### Changed

- The async saver uses less client CPU per turn, most of all on a `DeltaChannel` graph: a history
  read decompresses its small pending writes on the event loop, and the statements of a turn are sent
  short enough for psycopg to remember how it parsed them. Stored bytes do not change. Server logs and
  `pg_stat_activity` show the statements without comments and line breaks
  ([ADR-0075](docs/adr/0075-delta-history-client-cpu.md)).

### Fixed

- `adelete_for_runs` on a thread's newest run no longer cuts the state of a run that is going on from
  it. That run could commit during the delete and read back without its older `DeltaChannel` messages,
  or, when a second delete followed, without its stored values. Now the delete raises
  `psycopg.errors.SerializationFailure` when that run wrote first (retrying is safe), and the run raises
  `ThreadConflictError` when the delete was first. A run's retry of the save that stored a deleted
  newest checkpoint no longer brings it back, unless that run started on an empty thread. A role that
  only runs `adelete_for_runs` needs `SELECT` and `UPDATE` on `opc_thread_head` and `USAGE` on
  `opc_head_seq` ([ADR-0076](docs/adr/0076-deleting-the-newest-run-moves-the-fence.md)).

## [1.5.1] - 2026-12-23

### Fixed

- The sync saver could still hang when Python's garbage collector closed one of its iterators while
  the same thread was handing a task to a thread pool, as LangGraph does for each node, or when the
  collector found a `from_conn_string` block that was never left. Importing the sync saver adds one
  callback to `gc.callbacks` for this.
- `SystemExit` or `KeyboardInterrupt` raised by the caller's code inside a call of the sync saver,
  such as the iterator given to `ext.import_thread_stream`, reaches the caller. It ended the
  saver's own thread instead, and every call then waited forever.
- When a second run took a thread over while the first one's tasks still ran, as when a job queue
  delivers a turn twice, the thread could keep the first run's data where the second one had returned
  its own. The second run now gets `ThreadConflictError`
  ([ADR-0074](docs/adr/0074-fence-by-what-the-run-saw.md)). A takeover of a thread's very first run is
  not covered.
- A thread's first run went on after its thread was swept or deleted, and saved checkpoints without
  the values stored before. It now gets `ThreadConflictError`. So does any `aput` without a fence
  token whose parent checkpoint is gone, unless all its channel versions are in `new_versions`.
- A run that had read a thread before it was deleted and copied back could go on writing to the copy.
  It is now refused.
- `update_state(as_node="__copy__")` on a checkpoint without a parent, such as the one `aprune`
  leaves, raised `ThreadConflictError` though nobody else had written.

## [1.5.0] - 2026-12-23

### Added

- `PatchConfig(compression_level=N)`: the zstd level, 1 to 22, of the full copies a put stores
  ([ADR-0053](docs/adr/0053-full-copy-compression-level.md), #56). The default, 3, writes the same
  bytes as before. Patches and pending writes stay at level 3. `CalibrationReport.to_dict()` and
  `opc-calibrate --json` now include the field in each configuration.
- `ext.aexport_thread_stream` and `ext.aimport_thread_stream` (sync: `export_thread_stream`,
  `import_thread_stream`): a thread as a stream of bytes, bundle format version 2, exported and
  imported in memory that does not grow with the thread's length. Values stay plain upstream bytes;
  one zstd stream with a 64 MiB window stores what each version of a channel added instead of the
  whole value again. An import commits only after the bundle's end record, counts and checksum were
  read, so a truncated or damaged bundle writes nothing. `ThreadExport` and version 1 bundles are
  unchanged ([ADR-0052](docs/adr/0052-streamed-export-bundle.md), #56).
- `ext.aarchive_expired` / `archive_expired` and `opc archive`: write each idle thread to a version 2
  bundle, then delete it, only once the whole bundle was stored, only if an import would take it, and
  only if no row of the thread changed since the export began. `opc archive` writes one file per thread and never replaces one
  ([ADR-0065](docs/adr/0065-archive-then-delete.md)).
- `opc export`, `opc import` and `opc inspect`: one thread to a version 2 bundle file or stdout, a
  bundle of either version into an unoccupied thread, and what a bundle holds, read without a
  database. A failed export leaves no file under its final name, and an existing one is replaced only
  with `--force` (#56).
- `ext.averify` / `ext.verify` and `opc verify`: a read-only check, after a restore for example, that
  every value and pending write this saver stored still decodes and that `opc_blob_patch` agrees with
  the values it names. Each problem is reported with its row's key and a kind; the command exits 1
  when there is one ([ADR-0056](docs/adr/0056-verify-stored-values.md)).
- `ext.athread_digest` / `thread_digest` and `opc digest`: a hash of everything a thread stores, one
  line per thread for `diff`, to show that a restore, a move, a failover, `compact` or `rehydrate`
  lost nothing. It is the same however a value is stored and on any server, and changes when a
  checkpoint, value, pending write or metadata is missing or different
  ([ADR-0071](docs/adr/0071-thread-digest.md)).
- `ext.aseed_thread_heads` / `seed_thread_heads` and `opc seed-heads`: give a head row to threads
  `langgraph-checkpoint-postgres` created after `setup()`, for example during a rolling deploy, so
  `asweep_expired` finds and expires them ([ADR-0066](docs/adr/0066-seed-thread-heads.md)).
- Documented reading from a replica: a second saver on a pool to a hot standby serves reads, and
  what a lagging read's config does on the primary (`docs/adoption.md`, #56). Tested against a
  streaming standby.
- `opc status` and `ext.aget_status` / `get_status`: whether a database is ready for the installed
  release, without changing it. It checks both migration ledgers and the tables, indexes and
  foreign keys they record, and reports the patching switch, missing planner statistics, and each table's size and dead
  rows. `opc status` exits with 1 when a check fails
  ([ADR-0057](docs/adr/0057-database-status.md)).
- `ext.aget_latest_channel_values` / `get_latest_channel_values`: named channels of many threads'
  latest checkpoints, in one round trip.
- `ext.aget_thread_usage` / `get_thread_usage` and `opc usage`: how many rows and stored bytes a
  thread holds, per channel and split into plain values, compressed full copies and patches.
  `opc usage --top N` finds the largest threads by reading every row of the checkpoint tables
  ([ADR-0058](docs/adr/0058-thread-usage.md)).
- `ext.alist_interrupted_threads` / `list_interrupted_threads`: the threads waiting on an
  `interrupt()`, newest first, with their interrupts, filtered and paged as `alist_threads` is.
  `ext.aget_thread_statuses` / `get_thread_statuses`: whether each of the given threads waits on
  an interrupt or recorded an error, in one round trip
  ([ADR-0060](docs/adr/0060-interrupt-inbox.md)).
- `ext.aget_channel_history(before=...)`: read a channel's history in pages, passing the last
  entry's `config` to get the next one.
- `ext.alist_checkpoints` / `list_checkpoints`: the checkpoints `alist` lists, as ids, parents,
  metadata and times, without loading their values, for a history panel or an undo menu
  ([ADR-0061](docs/adr/0061-checkpoint-timeline.md)).
- `ext.alist_steps` / `list_steps`: the same list, each checkpoint with the tasks that ran from it:
  node, writes, error and interrupts, as `aget_state_history` has them, without loading the state
  ([ADR-0072](docs/adr/0072-steps-without-state.md)).
- `ext.afork_thread(include_history=False)`: fork a checkpoint with only what a run needs to go on
  from it (ADR-0054). The default still copies the whole lineage.
- `ext.arewind_thread` / `ext.rewind_thread`: undo turns in place. An earlier root checkpoint becomes
  the thread's latest again, and everything saved after it is deleted: newer checkpoints on any
  branch, their subgraphs' checkpoints, stored values and pending writes. A run that read the thread
  before is refused at its next root put. `dry_run=True` reports what would go
  ([ADR-0062](docs/adr/0062-rewind-thread.md)).
- `open_postgres_checkpointer.calibrate.calibrate_sync`, `calibrate` for synchronous code, like
  `rehydrate_sync` and `compact_sync` (#56).
- `ext.adelete_threads_matching` / `delete_threads_matching` and `opc delete --filter JSON`: delete
  every thread of which any checkpoint's metadata contains a filter, for closing an account or
  offboarding a tenant. `alist_threads(filter=...)` matches only the latest root checkpoint and so
  misses threads whose last run left the key out. `dry_run=True`, or `opc delete --dry-run`, names the
  threads first ([ADR-0073](docs/adr/0073-delete-threads-by-metadata.md)).
- `ext.alist_namespaces` / `list_namespaces`: a thread's checkpoint namespaces, one per subgraph
  call, finished ones too, each with its latest checkpoint. `ext.aget_branches` / `get_branches`:
  the branches time travel left in a thread, each with its tip and the checkpoint it forked from.
  Neither reads a stored value ([ADR-0063](docs/adr/0063-namespaces-and-branches.md)). A run started
  from a config of either whose root checkpoint was deleted meanwhile is refused
  ([ADR-0069](docs/adr/0069-branch-configs-carry-the-token.md)).
- `opc threads` lists threads newest first, with the time and ID of each one's latest root checkpoint
  and its metadata, so an operator can find the thread IDs `opc export` and `opc delete` need. It
  lists 50 by default, takes `--filter`, and prints the `--before` argument for the next page.
- `asweep_expired` and `sweep_expired` take `filter=...`, matched against the metadata of each
  thread's latest root checkpoint as `alist_threads` does, so one sweep per tenant gives each its
  own `idle_for`. `SweepReport.thread_ids` names the threads swept, or with `dry_run=True` the
  threads a sweep would delete; reports still compare equal by their counts
  ([ADR-0051](docs/adr/0051-retention-by-metadata-and-thinning.md)).
- `ext.aget_checkpoint_at` / `get_checkpoint_at`: the config of the newest checkpoint a thread had
  at a given time, to read the thread as it was or to fork it from there
  ([ADR-0064](docs/adr/0064-checkpoint-at-a-time.md)).
- `ext.asweep_thin` / `ext.sweep_thin` prune threads idle for `idle_for` down to their latest
  `keep_last` checkpoints instead of deleting them, and return a `ThinReport` whose
  `last_thread_id` resumes the pass.
- `ext.aprune_older_than` / `ext.prune_older_than` delete the checkpoints of given threads older than
  an age, also in threads in daily use, always keeping the latest `keep_last` per namespace and what
  the kept ones need ([ADR-0068](docs/adr/0068-prune-by-age.md)).
- `ext.asweep_older_than` / `ext.sweep_older_than` and `opc prune --older-than 30d` do that for every
  thread, or those a metadata filter matches, so a scheduled job can keep 30 days of history also in
  threads in daily use ([ADR-0070](docs/adr/0070-sweep-by-age.md)).
- `opc sweep --filter JSON`, `opc thin` and `opc delete`: expiry by metadata, thinning idle threads
  and deleting named threads from the command line, so a scheduled job can run them. `--filter`
  refuses `{}`, `NaN`, `Infinity` and more than 100 levels of nesting, and `opc delete` without
  `--yes` only prints row counts and exits with code 2
  ([ADR-0059](docs/adr/0059-destructive-commands.md)).

### Changed

- `ext.aget_channel_history(limit=N)` fetches only the stored values and pending writes its `N`
  entries are built from: a plain channel's `N` versions, or a `DeltaChannel`'s writes back to the
  nearest snapshot. It fetched the channel's whole history before. The entries are the same.
- `ext.aget_channel_history` decodes a plain channel's versions as they are read, so a caller that
  stops early does not pay for the rest. It decoded every version before it yielded the first. The
  entries are the same; an old value that cannot be read now raises when it is reached. A
  `DeltaChannel`'s history, and any read given a `channel_spec`, is still built before the first
  entry.
- `ext.aget_channel_values` and `ext.aget_channel_history` no longer transfer a patch's base that
  the saver already holds in its base cache, as `aget_tuple` does. They still never add to that
  cache.
- The docs compare with `langgraph-checkpoint-postgres` 3.3.0, whose async saver no longer holds a
  saver-wide lock on a pool, and say which ratios were measured against 3.2.0, which did. They also
  no longer say that upstream's `aput` is not atomic or takes several round trips: it is one
  pipeline, on both versions.
- The docs give speed ratios against upstream 3.3.0 under concurrency. On a pool our async saver no
  longer leads: 0.92×–1.02× its turns/s on a plain graph and 0.78× on a `DeltaChannel` graph, at 8
  and 32 threads (`docs/design/upstream-3-3-0.md`).
- `asweep_expired` and `sweep_expired` run their per-thread transactions on one pooled connection
  instead of checking one out per thread, and give it back between two threads whenever another
  client waits for a connection, so a live put or read still waits for one thread's delete at
  most (#53).
- `adelete_thread`, `aprune`, `adelete_for_runs`, `acopy_thread` and `ext.afork_thread` (and their
  sync twins) send the two statements that open their transaction together with psycopg's
  pipeline mode, one network round trip fewer per call (per thread for `aprune` with
  `keep_latest` and `adelete_for_runs`). libpq before 14 has no pipeline mode and sends them one
  by one, as before.
- `ThreadExport.to_bytes()` compresses at gzip level 6 instead of 9: 1.2 to 2.3 times as fast in two
  measurements, for a bundle at most 1 % larger. Bundles written before are read as before.

### Fixed

- Leaving `OpenPostgresCheckpointer.from_conn_string`'s block while another thread is in a call no
  longer leaves that thread waiting forever. The call has five seconds to finish; after that, or
  on Ctrl-C, it is cancelled and raises `CheckpointerError`.
- A process that ends with that block still open, such as a worker that exits before its shutdown
  hook ran, now exits. It used to hang for good. The block can also be left from an `atexit` hook,
  which raised "cannot schedule new futures after shutdown".
- The sync saver hung when Python's garbage collector found a block that was never left while the
  saver's own thread was running. That thread now closes the block.
- Ctrl-C while the sync saver's block opens, for example on a server that does not answer, waits
  until the half-open connection is closed instead of abandoning it.
- Leaving the sync saver's block also waits for an iterator that the garbage collector closed on
  the saver's own thread.
- The sync saver's iterators, such as `list()`'s, hand out every entry read before one that cannot
  be read, and then raise, as the async saver's do. They raised at once and lost up to a page of
  entries.
- `opc sweep --older-than` refuses an uppercase `M`. It read `6M` as six minutes, so a sweep meant
  for threads idle for six months deleted nearly every idle thread. Minutes are a lowercase `m`;
  give months in days (`180d`).
- `ext.aget_channel_history(limit=N)` counted a change that cleared the channel toward `N`, though
  it yields no entry, so it could yield fewer entries than there were.
- `ext.aget_channel_values`, `ext.aget_latest_channel_values` and `ext.aget_channel_history` (and
  their sync twins) make the saver forget a cached base when they find it is not the stored one, as `aget_tuple`
  does when a patch does not fit it. That happens when another process deletes a thread and writes
  it again under the same versions. They read the right value but kept the old base, so the saver's
  next put could store a value that no other saver can read.
- Leaving `open_pool()`, and so `from_conn_string`, no longer waits for as long as Postgres is
  frozen when the pool was checking its idle connections at that moment, and a timeout or
  cancellation around the block is no longer lost there.
- `setup()` also clears an inherited `lock_timeout` and, on Postgres 17 and later,
  `transaction_timeout` while it migrates, and restores them afterwards, as it did for
  `statement_timeout`. While a concurrent index build waited for an older writer, a `lock_timeout`
  cancelled it on every retry and a `transaction_timeout` ended the session, so `setup()` failed
  and left an invalid index.
- `setup()` raises `MigrationError` at its deadline when another open transaction blocks writes to
  a migration ledger, or is still creating it. It used to wait for as long as that transaction
  lasted.
- `setup()` no longer hides existing threads when the `search_path` names several schemas and the
  tables are not in the first one, as on the default path once the role gets a schema of its own. It
  created our tables, and on the next start a second set of upstream's, in the first schema; it now
  migrates the tables the path finds. When the path finds one database's tables in several schemas
  and there are migrations to apply, it raises `MigrationError` before it creates anything. A
  database already split needs the steps in `docs/adoption.md`, "Repairing tables split over two
  schemas". Do not drop the tables in the first schema: reading the patched threads needs them. A
  tenant on `tenant_x, public` that has no tables of its own now shares upstream's in `public`,
  where `setup()` used to make it a set of its own.
- `setup()` on a schema that holds upstream's tables, with a database of ours in a later schema of
  the `search_path`, adds our tables to it. It took the other database's for its own, so the two
  shared head rows (deleting a thread in one removed the other's) and no patch was stored.
- The sync saver could hang for good when Python's garbage collector closed one of its iterators,
  such as `list()`'s, before it was read to its end, at the moment the same thread was making
  another call.
- `ext.aimport_thread` and `ext.import_thread` sent each table's rows in one statement, so a thread
  with 1 GiB or more in one table could be exported but not imported: Postgres closed the
  connection. Rows now go in about 8 MiB at a time, still in one transaction. One value that alone
  is too large for a statement (more than 1 GiB less 4 KiB) is refused with a `ValueError` that
  names its row.
- `ext.aget_channel_history` and `ext.get_channel_history` lost entries when a run went on from an
  older checkpoint between two pages: the next page followed the new branch. A read with `before`
  and no `checkpoint_id` now starts at the `before` checkpoint when it exists, so for one on an
  abandoned branch it returns that branch's older entries, not the latest branch's.
- `ext.aimport_thread_stream`, `ext.import_thread_stream`, `opc import` and `opc inspect` refuse a
  version 2 bundle's record header or value that is too large for one statement as soon as its
  length is read. Before, a small file that announced a huge one filled the memory first.
- Reading a bundle whose JSON is nested too deeply raises the documented `ValueError`, not a
  `RecursionError`, in both bundle versions.
- `ext.aget_channel_history` yields the entries it read before an old value that cannot be read, and
  raises when that value is reached, as documented. It used to drop up to half of them.
- Copying many threads at once by passing `ext.export_thread_stream` to `ext.import_thread_stream` on
  one saver no longer hangs. Each import reads a plain iterable on a thread of its own, not on the
  worker threads the exports need, and now also calls its `__iter__` there, not on the event loop.
- `opc compact` prints its "pass `--after-thread=...` to continue" hint with the thread id
  quoted and joined by `=`, so the printed option works when the id holds spaces or quotes, is
  empty or starts with `-`.
- The `opc` commands and `opc-compact` print a character the console cannot encode as an escape.
  Before, `opc import`, `opc delete` or `opc compact` could commit and then exit with code 1 over a
  thread id they could not print.
- The commands no longer print a malformed connection string's text, which can hold its password.
- One Ctrl-C stops `opc export`, `opc import` and `opc inspect` also while they wait for a pipe.
- `opc compact` and `opc rehydrate` report an argument that is not valid UTF-8 as an error, not with
  a traceback.
- `asweep_expired`, `sweep_expired` and `opc sweep` count a thread whose delete deadlocks, for
  example with a prune of the same thread, as `failed` and go on to the next one. Before,
  `DeadlockDetected` ended the whole pass with no report. `ext.asweep_thin` and
  `ext.sweep_thin` count a deadlocked prune the same way.
- `aget_tuple`, `alist`, `ext.aget_channel_values`, `ext.aget_latest_channel_values` and
  `ext.aget_channel_history` find a value's patch row with one primary-key probe, whatever the
  planner statistics. Without statistics, as in a new database, each lookup could read every patch
  row of the channel (#151).
- A put that holds a `TranscriptChannel` (beta in `langgraph` 1.3.3) raises `CheckpointerError`,
  which names the channel, and stores nothing. This saver does not support that channel. With a
  custom serde that accepts any value, the first turn used to succeed and store a value that no
  later turn could read.
- `asweep_expired`, `ext.asweep_thin`, `ext.aarchive_expired`, their sync twins and `opc sweep`,
  `opc thin` and `opc archive` measure idle time as elapsed time. They counted a day as a calendar
  day in the session's time zone, so after its clocks moved forward they deleted or thinned threads
  up to an hour too early. A period too long for the calendar, such as `timedelta.max`, now matches
  no thread instead of raising `DatetimeFieldOverflow`.
- The same functions, `compact` and `calibrate` accept any `max_threads`. `sys.maxsize`, for "no
  limit", raised `NumericValueOutOfRange`.
- `asweep_expired` and `sweep_expired` name the threads they deleted also when a database error, such
  as a lost connection or a pool timeout, stops them: they return the report, with `more` true, and
  log the error. They raised it, and no later call could name those threads. An error before the
  first delete is still raised.
- `asweep_expired`, `ext.aarchive_expired`, `adelete_thread` and `aprune(strategy="delete")` (and
  their sync twins) are safe beside a running write in a database whose
  `default_transaction_isolation` is `repeatable read`. They could miss what the write had just
  committed and leave its rows with no head row, where no sweep finds them.
- A thread imported by `ext.aimport_thread_stream`, `ext.aimport_thread`, their sync twins or
  `opc import` is idle from the end of the import. It counted from the start, so after an import that
  took longer than a sweep's period the next sweep could delete the new thread.
- `ext.asweep_thin`, `ext.sweep_thin` and `opc thin` thin a thread whose id is the empty string.
  They passed over it.
- `rehydrate` works when `conn_kwargs` sets `row_factory=dict_row`, the row factory upstream's
  saver asks for. Before, it did not wait for older transactions and then always failed its final
  check.
- `calibrate` no longer advises far more `base_cache_bytes` than a graph with many subgraph
  calls uses. It added up the bases of every namespace of a thread; it now counts the root
  namespace's plus the largest total of subgraph namespaces active at the same time.
- `opc sweep` tries each thread once per run. A locked or failing thread stays the longest
  idle, so every batch picked it again: it was counted again in `skipped` or `failed` and used
  up `--max-threads`. A batch that deletes nothing no longer ends the run.
- A saver's `with_allowlist` clone keeps the saver alive. With `LANGGRAPH_STRICT_MSGPACK` on,
  `compile()` keeps only the clone, so a graph returned by a function that built the saver
  failed with "cannot schedule new futures after shutdown".
- A `bytearray` channel value that a node changed in place while the put before it was still being
  stored could make the thread's later checkpoints unreadable by any other saver, or raise
  `BufferError` in the node. The put, and `aput_writes`, now store the value as it was when they
  serialized it.
- `PatchConfig` with a `patch_fraction` near zero, such as `1e-306`, made a put raise
  `OverflowError`. Such a saver stores full copies.
- `opc-calibrate` no longer reads far past `--max-bytes` on large values. It fetched 16 rows at a
  time and counted their bytes afterwards, so 16 values of 10 MiB were read with a 10 MiB cap. The
  server now sends no value past the cap.
- `alist_threads` and `list_threads` no longer compare every root checkpoint with every other on a
  `checkpoints` table that Postgres has not analysed yet. With 40,000 root checkpoints, a page of
  20 threads made about 8.8 million row reads and comparisons; it now makes 762. The entries are the
  same.
- `aprune`, `asweep_thin` and `adelete_for_runs` walk history that kept `DeltaChannel` checkpoints
  share once, not once per kept checkpoint, so the rows visited grow with the thread instead of
  with its square. What they keep is unchanged.

## [1.4.0] - 2026-12-16

### Added

- `opc compact` (also `opc-compact`) and `open_postgres_checkpointer.compact` (`compact`,
  `compact_sync`, `CompactReport`, `DEFAULT_BATCH_BYTES`) to compress existing upstream
  `checkpoint_blobs` and `checkpoint_writes` history in place after adoption
  ([ADR-0050](docs/adr/0050-in-place-compaction.md), #110). Writes compressed full copies only,
  never patches, and never changes a thread's fence, so live runs are not refused; a concurrent
  `aprune(strategy="keep_latest")` or `adelete_for_runs` on the same thread can fail with a retryable `SerializationFailure`. Runs in
  memory-bounded, resumable batches with per-thread `FOR UPDATE SKIP LOCKED` locking on
  `opc_thread_head`, respects `opc_patching_off`, supports `--dry-run` and `--max-threads`,
  leaves internal `__*` channels and already-`opc:` rows untouched, and is reversible by
  `rehydrate`.
- Unified `opc` CLI (`open_postgres_checkpointer.cli`, also runnable via
  `python -m open_postgres_checkpointer`) with four subcommands:
  - `opc setup [CONNINFO]` — applies upstream and OPC schema migrations idempotently with optional
    `--prepare-threshold {N|none}` and `--json` output.
  - `opc sweep [CONNINFO] --older-than DURATION` — deletes idle threads in bounded batches across
    `asweep_expired` calls, accepting human durations (`30d`, `12h`, `45m`, `90s`, `1d12h`, `1w`,
    or positive integer seconds) plus `--batch-size`, `--max-threads`, `--dry-run`,
    `--prepare-threshold {N|none}`, and `--json`.
  - `opc calibrate [...]` and `opc rehydrate [...]` — forward directly to `opc-calibrate` and
    `opc-rehydrate` (keeping both existing entry points untouched) (#109).

### Fixed

- `aput` and `aput_writes` refuse, with `CheckpointerError`, a serializer whose type tag starts
  with the reserved `opc:` prefix, instead of storing a row the saver would read back as its
  own encoding; under `rehydrate` such a write looped on its retry (#115).
- `ThreadExport.from_bytes` raises `ValueError` for a truncated or corrupt bundle, as
  documented, instead of letting `EOFError`, `OSError` or a decompression error escape (#117).
- `opc-calibrate` drops a namespace's pending writes from the sample when all of that
  namespace's blobs lie past the thread's cut (#116).
- `asweep_expired` re-checks a candidate's `touched_at` when it locks the thread, so a thread
  deleted and re-created at generation 0 after the candidate scan is not swept (#118).
- `setup()` logs a warning when its migration unlock finds the lock not held, as happens behind
  a transaction-mode pooler that moved the session (#123).

## [1.3.0] - 2026-12-14

### Added

- `opc-calibrate` breaks the sampled bytes down by table, namespace kind (root or subgraph) and
  channel, with decoded and projected stored bytes for each, so an operator can name the channel
  that holds the bytes. The text report lists root and subgraph totals and the top ten channels;
  `CorpusStats.channel_bytes` (a tuple of the new `ChannelBytes`) and `--json` list every one.
  It also says what `--max-bytes` cut: `CorpusStats.blobs_truncated_by_bytes`,
  `writes_truncated_by_bytes` and `threads_skipped_by_bytes`. Every existing field keeps its
  meaning (#99).

### Changed

- `aput_writes` now serializes pending writes on the event loop and compresses them there when a
  call's serialized writes total at most 64 KiB; larger calls still compress on the codec thread
  ([ADR-0049](docs/adr/0049-small-pending-writes-on-the-event-loop.md)). Across two swapped-order
  four-arm A/B pairs on two quiet 16-CPU Coder nodes (`n=6` reps per side), `aput_writes` wall p50
  fell 41.6 % on `W-delta` (2.69 → 1.57 ms) and 44.3 % on `W-graph` (3.58 → 2.00 ms),
  `CONC W-delta K=1` `ours-core` rose 32.1 % (52.95 → 69.95 turns/s; `ours` 54.65 → 60.15 turns/s,
  overlapping spreads), `CONC W-delta K=8` `ours` was 121.05 → 123.70 turns/s (+2.2 %),
  `CONC W-graph K=32` `ours` rose 6.3 % (133.8 → 142.25 turns/s, `aput` p50 50.20 → 39.73 ms), and
  `LAG W-delta K=8` `ours` loop lag p50/p95 was 1.95–2.01 / 7.70–7.89 ms (base 1.49–1.98 /
  6.23–7.22 ms). Stored rows and disk are unchanged (#47).
- `opc-calibrate` spreads `--max-bytes` across the selected threads instead of letting the first
  long thread spend the whole cap and skip the rest, and redistributes any unused budget from
  smaller threads to earlier cut threads so a corpus that fits under `--max-bytes` is read whole
  regardless of thread order. Within each thread's share, pending writes are read before blobs
  (capped at half of the share, and again with whatever blobs leave unused, so a cut sample still
  counts pending writes instead of sampling 0 writes as on the #55 soak database); when a thread is
  cut, blobs and pending writes are trimmed to their shared checkpoint prefix so neither table is
  over-represented in `channel_bytes` or `recommended_config`. A corpus without pending writes
  samples as before (#99, #103).

### Fixed

- Every checkpoint read (`aget_tuple`, `alist`, `aget_latest_tuples`) reads a checkpoint's
  pending writes and sends by primary-key probe again in a plan Postgres cached while the
  tables held a few rows and were never analysed. Such a plan read them through the
  `thread_id` index and filtered the whole thread's writes for each checkpoint. On a
  300-checkpoint thread among 2,000 others, a 50-checkpoint page read 90,000 write rows
  instead of 300, and a latest read 1,800 instead of 6. The rows returned are unchanged (#94).

## [1.2.2] - 2026-12-14

### Fixed

- `aget_tuple`'s latest-checkpoint read is no longer planned again on every call. Its page step
  took the row limit as a parameter, so Postgres's generic plan guessed about 120 rows instead
  of 1, cost it far above the per-call plan, and never adopted it; the limit is now a literal
  `LIMIT 1`. On a quiet 16-CPU host after `VACUUM (ANALYZE)`, the statement's p50 fell from
  0.72–0.91 ms to 0.26–0.41 ms and `aget_tuple`'s from 1.32–1.39 ms to 0.58–0.71 ms (#88).
- `aget_delta_channel_history`, `aget_channel_history`, `afork_thread` and `rehydrate` no longer read a whole thread at each step. Their walks and value lookups joined the thread on its id plus a join column. When the
  planner expected a thread to hold a few rows, it read the thread at every hop, or read it
  once and compared it again at every hop, so a walk did hops times the thread's work. A
  generic plan expects that on any database of many threads; `rehydrate`'s lookups took the
  thread from another table and expected it in every plan. Each step is now a primary-key
  probe. On a 2,400-checkpoint thread among 2,000 others, a delta-history walk went from
  2,880,000 rows compared to 2,400 key probes, a channel-history read from 5,760,000 rows read
  to 2,400, and a 500-patch rehydrate batch from 136,000 to 500. On the four-arm benchmark's
  never-analysed `DeltaChannel` thread, `aget_delta_channel_history` takes 9.6 ms at the median
  instead of 24.1 ms (two runs per side on two Coder nodes). The rows returned are unchanged.

## [1.2.1] - 2026-12-13

### Changed

- `adelete_thread`, `aprune`, `adelete_for_runs` and `asweep_expired` forget a thread's held
  bases through the base cache's per-namespace index instead of scanning every held base: with
  10,000 bases held, dropping one thread takes about 21 µs instead of 315 µs on the event loop
  (#49).

### Fixed

- `aget_delta_channel_history` (and `aprune`'s chain walk) no longer reads every stored value of
  the thread at each checkpoint it walks past. Without fresh planner statistics Postgres ran the
  walk's seed check as a hash of the thread's whole `checkpoint_blobs`, rebuilt at every hop, so
  a history read grew with hops times the thread's values; it is now one key probe per hop. The
  rows returned are unchanged (#47).

## [1.2.0] - 2026-12-13

### Added

- `stats()` on `AsyncOpenPostgresCheckpointer` and `OpenPostgresCheckpointer` returns a
  `SaverStats` of in-process counters: base-cache hits, misses and evictions, wire-skip hits,
  patch against full-copy writes, `ThreadConflictError` refusals and foreign-key retries. It
  shows whether the base cache and patching work without hooks or OpenTelemetry. The snapshot
  is not atomic (#51).
- `docs/adoption.md` notes the saver's exposure to upstream's beta delta-history API and the
  `langgraph-checkpoint` upper bound, what guards against drift, and what is still undecided.

### Changed

- The saver is now tested through PgBouncer 1.26.1 in transaction mode, with the null pool and
  `prepare_threshold=None` that `docs/adoption.md` recommends and with `from_conn_string`'s
  prepared statements; "Behind a connection pooler" states what is tested and what is not.
- `ext.aexport_thread` and `ext.aget_latest_tuples` decode on a worker thread instead of the
  saver's codec thread, so a large export or batch read no longer holds up concurrent `aput` and
  `aget_tuple` calls (#42).

### Fixed

- `aimport_thread` / `import_thread` with an empty bundle now raises `ValueError` when the
  destination thread already has rows, as documented. It returned the destination ID without
  checking it.
- `aget_latest_tuples` / `get_latest_tuples` now hand out the same 4-element fence token as
  `aget_tuple` on the root namespace (ADR-0047), so an `aput_writes` from one of their configs is
  fenced instead of unfenced. Each read mints a new claim id, so compare tuples from two reads
  without `__opc_head`.

## [1.1.0] - 2026-12-12

### Added

- Fence root-namespace `aput_writes` via a per-read claim (`claim_id`, `claim_seq` on
  `opc_thread_head`, migration 9, ADR-0047), so concurrent `Command(resume=...)` runs stopping at
  a subsequent interrupt no longer overwrite each other's pending writes (`ThreadConflictError`).
- Opt-in extended operations under `open_postgres_checkpointer.ext` (ADR-0044), running on the
  existing tables and indexes with no schema additions:
  - `aget_latest_tuples` / `get_latest_tuples` and `aget_channel_values` / `get_channel_values`
    for batch and single-channel reads.
  - `afork_thread` / `fork_thread` to fork a thread's lineage from a chosen checkpoint into a new
    thread ID.
  - `aget_channel_history` / `get_channel_history` and `ChannelVersion` to read one channel's
    version history along a thread's lineage (ADR-0034).
  - `aexport_thread` / `export_thread`, `aimport_thread` / `import_thread`, and `ThreadExport`
    (`to_bytes()` / `from_bytes()`) for portable thread snapshots across databases.
- Configurable patch and compression thresholds via `PatchConfig` (and `DEFAULT_PATCH_CONFIG`)
  plus read-only corpus calibration (`open_postgres_checkpointer.calibrate.calibrate`,
  `CalibrationReport`, and the `opc-calibrate` CLI; ADR-0045).
- `asweep_expired` and `sweep_expired` accept `dry_run=True`, which locks and deletes nothing and
  returns a `SweepReport` of how many of the call's first `max_threads` idle threads a sweep would
  delete or skip.
- `rehydrate_sync()`, a synchronous `rehydrate()` for code with no running event loop. The
  `opc-rehydrate` command runs on it.

### Fixed

- `setup()` clears and restores session `statement_timeout` around migrations (ADR-0046), so
  long-running `CREATE INDEX CONCURRENTLY` or backfill steps do not abort under a caller's short
  statement timeout.

### Changed

- Release workflow (`release.yml`) now runs the PostgreSQL 15–18 version matrix before attesting
  and publishing to PyPI.
- Added resolver-side 7-day release cooldown (`[tool.uv] exclude-newer = "7 days"`) matching
  Dependabot's cooldown.

## [1.0.0] - 2026-12-05

First stable release.

### Added

- `open_pool`, the pool `from_conn_string` builds, for an application that owns its checkpointer
  pool's lifecycle: the same autocommit connections, checkout check and connection defaults, passed
  to `AsyncOpenPostgresCheckpointer(pool)`.
- `rehydrate()` accepts `conn_kwargs` (for example `{"prepare_threshold": None}` behind an older
  PgBouncer) and defaults `conn_string=""` to honor `PG*` environment variables / `.pgpass`.
- `AsyncOpenPostgresCheckpointer` emits a `ResourceWarning` if garbage-collected without being
  closed via `async with` or `await saver.aclose()`.
- Web-service integration recipes (FastAPI `lifespan` and sync `contextlib.ExitStack`) and Python
  API stability policy in `docs/adoption.md`.
- Windows unit-test coverage in CI (`windows-2025`).

### Fixed

- `opc-rehydrate` runs on a selector event loop on Windows, as the sync saver does. It used the
  default loop, which psycopg's async connections refuse there.
- `open_pool`'s startup connectivity probe now honors `pool_kwargs["connection_class"]` instead
  of always connecting with `psycopg.AsyncConnection`.

### Changed

- `opc-rehydrate` makes its positional `conninfo` argument optional (defaulting to `""` for `PG*`
  environment variables or `.pgpass`, avoiding credentials in process arguments).
- `setup()` waits at most 1 second per attempt for a table lock, logs a `WARNING` on each retry,
  and retries until its 120-second deadline, then raises `MigrationError`. It used to wait without
  bound behind an open transaction, with every later statement on that table queued behind it.
- `AsyncOpenPostgresCheckpointer(...)` raises `TypeError` at construction when given a single
  `AsyncConnection`, a sync `Connection`, or a sync `ConnectionPool`. It failed on the first
  operation before.

## [1.0.0rc2] - 2026-12-05

### Changed

- Relicensed from MIT to the Apache License, Version 2.0, and added `NOTICE` with copyright,
  upstream attribution, and trademark disclaimers.

## [1.0.0rc1] - 2026-12-05

The first public release, a release candidate.

### Added

- `AsyncOpenPostgresCheckpointer`, a LangGraph `BaseCheckpointSaver` on the tables of
  `langgraph-checkpoint-postgres` 3.2.0: it reads every row upstream's saver wrote, so it adopts
  an existing database without migrating data. It is tested against upstream's conformance suite.
- `OpenPostgresCheckpointer`, the sync saver, which runs the async saver on an event loop in a
  thread it owns.
- Patch storage: a changed value of 1 KB and up is stored as a zstd patch against an earlier
  full copy, and values of 256 B and up as compressed full copies, with zstd checksums on every
  frame. A bounded cache of recent full copies (`base_cache_bytes`, 64 MiB by default) supplies
  the bases.
- Compressed pending writes in `checkpoint_writes`.
- `full_copies_only=True`, a mode that writes only rows upstream's saver can read, for rolling
  out beside it.
- Thread listing: `alist_threads` and `list_threads` page through threads newest first, filtered
  on the latest root checkpoint's metadata.
- Lifecycle: `acopy_thread` / `copy_thread`, `aprune` / `prune` with `keep_last`, and
  `adelete_for_runs` / `delete_for_runs`.
- A fence and expiry: a run whose thread another run moved on gets `ThreadConflictError` instead
  of overwriting it, and `asweep_expired` / `sweep_expired` deletes threads idle for a given time.
- `rehydrate` (`opc-rehydrate` / `python -m open_postgres_checkpointer.rehydrate`), the rollback:
  it rewrites every row of ours as upstream's, in resumable batches, while savers keep running.
- Convenience extras (`open-postgres-checkpointer[binary]` and `open-postgres-checkpointer[c]`)
  for psycopg's libpq backends.
- `docs/how-it-works.md` launch guide with turn-by-turn diagrams and optimization breakdown.
- Support for Python 3.11 to 3.14.

### Changed

- Performance: wire-skip cached base blobs on warm `aget_tuple` reads, reuse cached `ZstdDict`
  prefixes, use direct JSONB key extraction in `BASES_SQL`, switch hot reads to `tuple_row`,
  and eliminate redundant copies/allocations across `aio.py`, `_patch.py`, and `rehydrate.py`.
- A page of checkpoints decompresses a value they share once, and each patch base once, instead
  of once per checkpoint that names it.
- `rehydrate` logs a warning every 10 s naming the sessions its wait for older transactions is
  held by, and its command line reports an error as one line with exit code 1.

### Fixed

Found by review before the first release; no published version had them.

- The fence admitted a run that had read a thread before upstream's `adelete_thread` deleted it,
  writing its next checkpoint onto the deleted thread, because upstream's delete leaves the head
  row. A fenced `put` forward from the head or from the read now also needs its parent to still
  exist, which also refuses a run going on from a checkpoint `adelete_for_runs` deleted.
- `OpenPostgresCheckpointer.with_allowlist` now reaches the async saver it drives. The base class's
  clone set only the wrapper's `serde`, which no call reads, so under strict msgpack a sync graph
  read its allowlisted state types back as plain dicts.
- `setup()` interrupted between one of this saver's schema statements and its ledger row (each
  statement autocommits) left a database every later `setup()` failed on after 120 s of retries.
  Its statements are now idempotent, as upstream's are, so the next `setup()` completes it,
  including on a database an earlier build left that way.
- `asweep_expired` could leave rows behind for good: writes still uncommitted when it deleted
  their thread, and the subgraph checkpoints a run swept under went on writing, had no head row
  for any later sweep to find. A write now holds its thread's head row so the sweep skips the
  thread, and a subgraph put gives its thread a head row as a write does.
- A `put` without a token that waited on `asweep_expired` deleting its thread was written with no
  head row, so its checkpoint was never swept; it now gives the thread a new head row.
- `get_tuple` and list pages read the whole `opc_blob_patch` side table to find a page's patch
  rows once it grew; each lookup is now a primary-key probe, so a read's cost follows the
  thread's size, not the database's.
- `acopy_thread` / `copy_thread` on a pool built with `row_factory=dict_row`, as upstream's saver
  builds its own, committed the copy and then raised "wrote nothing".
- `asweep_expired` never expired a thread whose newest root checkpoint sorts above its head
  (upstream's saver wrote it last during a rolling deploy, puts without a token committed out of
  id order, or a put came from a host with a lagging clock). The sweep now moves the head to
  that checkpoint, keeping its generation, and sweeps the thread one `idle_for` later.
- `adelete_thread` and `aprune(strategy="delete")` racing an in-flight `put` or `put_writes` left
  that writer's rows behind with no head row, never swept. They now lock the threads' head rows
  first and delete in the same transaction.
- `setup()` on an already-migrated database ran DDL and took the migration lock, so an
  application role without `CREATE` on the schema could not call it. It now only reads the two
  ledgers. A `setup()` cancelled while taking the migration lock no longer leaves the lock held
  on a pooled connection, and `setup()` rebuilds an upstream index that an interrupted
  `CREATE INDEX CONCURRENTLY` left invalid.
- The sync `OpenPostgresCheckpointer` hung forever in a process forked after it was created
  (gunicorn `--preload`, celery prefork); it now raises `CheckpointerError`. Used after its
  `from_conn_string` block it raises `CheckpointerError` instead of asyncio's "Event loop is
  closed", and an interrupted call (Ctrl-C) cancels its statement instead of letting it commit.
- `from_conn_string` raised a `PoolTimeout` after 30 s for a bad connection string; it now raises
  psycopg's `OperationalError` at once.
- `rehydrate` run by a role without `pg_read_all_stats` did not wait for other roles'
  transactions that began before it turned patching off. It also fetched a base once per patch
  instead of once per batch, and its documented Python call did not run as written.
- A damaged compressed full copy, a zstd frame this saver did not write, and a patch with no
  side row raised a version-dependent `ZstdError`, a `TypeError` or a misleading message; each
  now raises `PatchError` naming the stored value.
- After `rehydrate` turned patching off, a running saver could keep up to `base_cache_bytes` of
  bases it would never read again; the cache is now emptied. Pruning or sweeping many threads
  scanned the whole base cache once per thread on the event loop; it is now one pass.
- `asweep_expired` with `max_threads` below 1 reported `more=True` forever; it raises
  `ValueError`. Writes on a saver whose `from_conn_string` block has exited raise `PoolClosed`,
  as reads do. A head token whose generation is outside bigint range is treated as absent, as
  documented.
- `alist` / `list` with a thread but no `checkpoint_ns`, or with no config, re-read and re-sorted
  the rest of the thread or table on every 100-row page. It now reads the matching keys once
  and loads each page by primary-key probe; results and order are unchanged, and the
  namespace-scoped listing `get_state_history` uses is unaffected.
- `alist_threads` / `list_threads` raise a clear `ValueError` when `before` is not a
  `ThreadInfo.config`, instead of a bare `KeyError`; their documentation no longer promises
  that no thread is listed twice (a thread whose newest root checkpoint is deleted while the
  caller pages can be listed again).
- The API reference showed raw `:meth:` / `:class:` markup and no field descriptions.
- `asweep_expired` could leave a write or subgraph checkpoint behind with no head row when it
  committed just as the sweep started on its thread. Each thread is now swept in one
  transaction that locks the thread's head row first and deletes in a snapshot taken after the
  lock, at one more round trip per thread.

[Unreleased]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.8.0...HEAD
[1.8.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.7.0...v1.8.0
[1.7.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.6.1...v1.7.0
[1.6.1]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.6.0...v1.6.1
[1.6.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.5.3...v1.6.0
[1.5.3]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.5.2...v1.5.3
[1.5.2]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.5.1...v1.5.2
[1.5.1]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.5.0...v1.5.1
[1.5.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.4.0...v1.5.0
[1.4.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.2.2...v1.3.0
[1.2.2]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.2.1...v1.2.2
[1.2.1]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.0.0rc2...v1.0.0
[1.0.0rc2]: https://github.com/davidallada/open-postgres-checkpointer/compare/v1.0.0rc1...v1.0.0rc2
[1.0.0rc1]: https://github.com/davidallada/open-postgres-checkpointer/releases/tag/v1.0.0rc1
