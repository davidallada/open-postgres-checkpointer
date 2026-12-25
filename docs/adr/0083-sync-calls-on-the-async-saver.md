# ADR-0083 — The async saver answers synchronous calls from other threads

- **Status:** Accepted
- **Date:** 2026-12-24
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

LangGraph runs a plain `def` node or tool of an async graph in a worker thread. A sub-agent called there
with `subgraph.invoke()` inherits the graph's saver and uses its synchronous methods. So does
`asyncio.to_thread(graph.get_state, config)`.

`AsyncOpenPostgresCheckpointer` had only the async methods. Its docstring called it async only and sent
synchronous code to `OpenPostgresCheckpointer`. That fits code without an event loop, but not a worker thread of an async
application, which has no say in which saver its graph was compiled with. The run ended there with a
`NotImplementedError` without a message. Upstream's `AsyncPostgresSaver` hands such a call to its event
loop (`langgraph/checkpoint/postgres/aio.py` in `langgraph-checkpoint-postgres` 3.3.0).

## Decision

Every synchronous method of `BaseCheckpointSaver` on the async saver, but `get_transcript`, runs its async
twin on the event loop of the saver's async calls, and the calling thread waits (`_bridge.py`).
`TranscriptChannel`, which `get_transcript` serves, is not supported.

- **Never on the loop's own thread.** Each method checks and raises `CheckpointerError`, naming the method
  to await; `list` does so when its first item is asked for. Upstream checks in all but `put` and
  `put_writes`, which hang there (langgraph issue 10085).
- **The loop** is the one running when the saver is built or, failing that, at its first async call. It
  is replaced only when it no longer runs. `with_allowlist()` clones share it.
- **No loop, no wait.** A call raises `CheckpointerError` when the loop is unknown, closed or not running, or
  belongs to the process this one was forked from. A waiting thread checks once a second that the loop still runs.
- **A call cancelled on the loop raises `CheckpointerError`.** LangGraph ignores the bare `CancelledError` of
  a checkpoint it stores in the background, so the run would end as if it had been stored. A listing that the
  loop closes between two pages, as `asyncio.run()` does when it ends, raises too: it would look complete.

## Alternatives considered

- **Give each async saver a sync saver for these calls** — rejected: a second pool and a second base cache,
  for calls that belong to the same run.
- **Run the call on the calling thread, in a loop of its own** — rejected: the pool's connections and locks
  belong to the application's loop.
- **Raise `asyncio.InvalidStateError`, as upstream does** — rejected: every error this package raises on
  purpose is a `CheckpointerError`, and no caller can go on after either.
- **Close a listing the caller stopped reading before going on, as the sync saver does** — rejected: garbage
  collection can drop it on the loop's own thread, where the wait would never end. Its event loop closes it
  a moment later, and `alist` holds no connection between two items.

## Consequences

- Async calls do one thing more: check that the loop they know still runs.
- **What stays different from the sync saver.** It owns its loop, so leaving its block waits for the calls in
  other threads. The async saver cannot: finish the runs before closing it. `setup()`,
  `asweep_expired()` and the functions in `ext` have no synchronous form on it.
- **Not covered: a `graph.stream()` closed on the event loop's own thread**, for example by garbage
  collection. LangGraph waits there for a checkpoint that another thread is storing, and storing it needs
  the loop. No call of ours runs on that thread, so none can refuse. `AsyncPostgresSaver` hangs the same way. The
  application has to [close the stream in a worker thread](../adoption.md#close-a-sync-stream-you-stop-reading).
- Threads that wait here occupy asyncio's default executor, which also resolves host names. If they fill it
  while the pool has no open connection left, the pool cannot connect and the calls fail with `PoolTimeout`.
  Upstream on a pool does the same. With a libpq older than 17, psycopg also cancels a statement from that
  executor. If waiting calls fill it when `asyncio.run()` ends, no thread is left to cancel them, and the
  process does not exit.

## References

- `src/open_postgres_checkpointer/_bridge.py`
- `tests/test_sync_calls.py`, `tests/integration/test_sync_calls.py`
- [ADR-0042](0042-pool-only-constructors.md), for what the constructors take
