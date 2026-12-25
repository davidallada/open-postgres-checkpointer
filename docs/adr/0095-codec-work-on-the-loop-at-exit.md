# ADR-0095 — After Python has ended its threads, the event loop does the codec's work

- **Status:** Proposed
- **Date:** 2026-12-25
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

The saver serializes and makes patches on one codec thread, a `ThreadPoolExecutor` with one worker. When
the main thread is done, Python ends the threads of all executors. Only then does it wait for the other
threads and run the `atexit` hooks. An application that saves its last state in such a hook, or in a thread
that goes on after the main one, got `RuntimeError: cannot schedule new futures after shutdown`. Upstream's
`PostgresSaver` works there: it uses no executor.

## Decision

When the codec's executor refuses a job because Python has ended its threads, the saver does the job on its
event loop. It first waits for the codec thread, which finishes its last job. So still only one thread at a
time touches the base cache and the serializer.

## Alternatives considered

- **Start a thread of our own for the codec** — rejected: every save and load would depend on a second kind
  of executor for the sake of the last few calls.
- **Ask whether the main thread is still alive** — rejected: Python ends the executors a moment before it
  says so, and a job in between would fail.
- **Leave the error and document it** — rejected: the last save of a run is the one its next start needs.

## Consequences

- Nothing changes while the executor takes jobs.
- After that, a job holds up the other calls of the same saver while it runs, and with the async saver
  everything else on the application's event loop.
- **Only open connections are covered.** A new connection to a host name still fails, because psycopg looks
  the name up in the event loop's own executor, which Python has ended as well. Give the address in the
  connection string too, as `hostaddr`, or open the saver and finish the work earlier.
- The refusal is recognised by its text, "cannot schedule new futures", which is the same in Python 3.11 to
  3.14. If a later version words it differently, the error is back, and a test fails.

## References

- `src/open_postgres_checkpointer/aio.py` (`_refused_at_exit`), `tests/integration/test_sync_hazards.py`
