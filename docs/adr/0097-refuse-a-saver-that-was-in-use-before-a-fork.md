# ADR-0097 — Refuse the async saver in a forked child when it was in use before the fork

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_ (extends the refusal of [ADR-0083](0083-sync-calls-on-the-async-saver.md) from the
  synchronous methods to every call)
- **Authors:** project maintainers

## Context

A forked child has a copy of the saver, and of its pool: the same sockets, to the same server processes. When
both processes use one, each can read the other's rows. A parent that read one thread 2,400 times while six
children read another got the other thread twice, without an error, and the children waited forever (`measured`,
Postgres 16, a pool of one connection). The codec thread is not in the child at all, so a put there waits
forever before it reaches a connection. `multiprocessing` forks by default on Linux up to Python 3.13.

The sync saver refuses such a child. The async saver refused only in its synchronous methods.

Not every saver made before a fork is shared. An application can make its saver and pool when it is loaded, as
`gunicorn --preload` does, and open the pool in each worker. A null pool keeps no connection.

## Decision

At the fork, in the child, look at each saver (`os.register_at_fork`). Where its pool is open, or its codec
thread has started, every later call raises `CheckpointerError`. A null pool that holds no connection may be
open. Any other saver goes on, and takes the child's event loop at its first async call.

The synchronous methods also compare the process id, as they did, for a fork that skips Python's hooks.

## Alternatives considered

- **Only compare the process id, at every call** — rejected: it also refuses the savers that share nothing, and a
  call cannot tell whether the parent or the child opened the pool.
- **Refuse an open pool only when it holds a connection** — rejected: the tasks that open the first one are on
  the parent's loop. Each call in the child would wait for the pool's whole timeout, and then fail.
- **Give the child a new codec thread and empty its pool** — rejected: a pool cannot let go of its connections
  without ending the parent's sessions, and the caller's pool is not the saver's to change.
- **Document it only** — rejected: the wrong answer comes without an error.

## Consequences

- The error comes at once and says to create the saver, and its pool, after the fork.
- A null pool with a statement running at the moment of the fork counts as holding a connection. One that is
  still opening a connection does not, and a call in the child can then wait forever.
- The worker tasks of an open null pool stay in the parent. One with a `max_size` and a `reset` callback needs
  them, and can run into its timeout in the child.
- By default uWSGI forks without Python's hooks, as other C code can. There an async call on a pool the parent
  opened uses the parent's connections, as before. The synchronous methods raise, unless the parent's loop had
  ended and an async call in the child came first.
- A pool shared without the saver, in the application's own queries, is still the application's to avoid.
- Each call checks one more flag. Nothing about what is stored or read changes.
