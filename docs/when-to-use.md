# When you need this saver, and when not

LangGraph has its own Postgres saver, `langgraph-checkpoint-postgres`. For many applications it is enough. This page helps you
decide. It compares this saver with version 3.3.0 of LangGraph's.

## You probably do not need it when

- **Your threads stay small or are deleted soon.** A few dozen steps with short messages take little disk in either saver. The same
  goes for small values that are replaced and do not grow: about equal disk, and our saves mostly take 0.6–1 ms longer.
- **Your messages are in a `DeltaChannel`, and you do not need the points below.** LangGraph's saver then stores little more than each
  step's new messages. Ours needs about the same disk (1.2× after 100 turns, 0.94× after 400, 0.68× after 5,000 steps), and a save takes 0.3–1.6 ms longer.
  With many threads at once, one saver does 0.85× the turns a second.
- **You want to use `TranscriptChannel`.** Neither saver stores it yet (LangGraph 1.3.6). A save here is refused with an error.
- **Something else reads the same threads with LangGraph's saver.** It cannot read what this one wrote. It fails with an error, and
  [`rehydrate`](rollback.md) turns the threads back into rows that it can read.

## You probably need it when

- **Values that grow are in plain channels:** a message list with `add_messages`, a document, a dict of results. LangGraph's saver
  writes such a value whole at every step that changes it. This one stores the change: 9.7× less disk on a chat of 400
  turns, with no change to the graph.
- **Two runs can start on one thread at the same time,** as after a double click or a webhook that is sent twice. With LangGraph's
  saver both save, and the messages of one of them are then only in the thread's history. Here the run that comes second gets a `ThreadConflictError`
  ([exception: a new thread's first turn](adoption.md#behaviour-that-differs-from-upstreams-saver)).
- **You have to limit what is kept.** LangGraph's saver can delete a thread, or keep only its latest checkpoint when no
  `DeltaChannel` is used. This one also keeps the last N checkpoints, deletes by age, by run or by metadata, removes idle threads, and
  does all of it on `DeltaChannel` threads.
- **You work with threads as a whole:** list them by metadata, copy or fork one, export and import it, or delete one in the
  [same transaction](adoption.md#on-a-connection-you-hold) as your own rows.
- **You use the sync saver from many threads.** LangGraph's `PostgresSaver` lets one call at a time use the database, also with a
  pool. This one does not.

## Three ways to keep messages

The channel decides what LangGraph hands to the saver. The saver decides how that is stored.

| | Plain channel (`add_messages`) | `DeltaChannel` | `TranscriptChannel` |
|---|---|---|---|
| State in LangGraph 1.3.6 | Stable | Beta | Beta |
| What a step hands to the saver | The whole list | The new messages; the whole list every 100 updates | The new messages, and a pointer to the end of the list |
| Loading a thread | Reads the list | Reads the last whole list and applies every update since | Reads the messages |
| What you change | Nothing | The channel and its reducer, which must give the same result however the updates are grouped | The channel |
| Fits | Any value | Values built up by a reducer | Message lists |
| LangGraph's Postgres saver 3.3.0 | Stores the whole list each time | Yes. Cannot prune such a thread down to its latest checkpoint | No |
| This saver | Stores a small patch | Yes, compressed. Prunes such threads too | No, refused with an error |

You can change a channel later. A thread that began with a plain list goes on with a `DeltaChannel`.

## Measured against LangGraph 3.3.0

| Ours, divided by LangGraph's | Disk | Save, median | Load, median |
|---|---|---|---|
| Chat of 400 turns, plain list | 0.10× | 0.43× | 0.80× |
| Chat of 400 turns, `DeltaChannel` | 0.94× | 1.38× | 0.84× |
| Thread of 5,000 short steps, plain list | 0.04× | 0.96× | 0.86× |
| Thread of 5,000 short steps, `DeltaChannel` | 0.68× | 1.13× | 0.78× |
| Agent thread that grows to 10 MB, plain list | 0.07× | 0.13× | 0.12× |
| Agent thread that grows to 10 MB, `DeltaChannel` | 0.78× | 1.28× | 2.14× |
| Dict of 200 B, replaced at each step | 1.13× | 1.23× | 1.29× |

Below 1× is less disk or less time. With 8 and with 32 threads at once on a pool, both savers do the same number of turns a second on
a plain list (0.98×). [All figures and how they were measured](design/results-1-7-0.md).

## What choosing it costs

- LangGraph's saver cannot read threads this one wrote, until you run [`rehydrate`](rollback.md).
- `setup()` adds four tables, a sequence and an index on `checkpoints` to LangGraph's.
- New LangGraph features can arrive here later, as `TranscriptChannel` shows.

To try it, start with the [quickstart](quickstart.md). To move an application that runs already, read
[Adopting the saver](adoption.md): no data has to be migrated.
