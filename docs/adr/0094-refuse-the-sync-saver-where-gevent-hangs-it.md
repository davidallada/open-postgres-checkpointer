# ADR-0094 — The sync saver refuses to run where it would hang under gevent

- **Status:** Accepted
- **Date:** 2026-12-25
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

gevent replaces threads with greenlets, which all run on one thread. The sync saver runs an event loop in
a thread of its own, and that loop hands jobs to other threads. When such a job ends, asyncio has to wake
the loop. Whether it does is decided by one line of `_call_set_state` in `asyncio/futures.py`:

- up to Python 3.13.11 and 3.14.2: `if dest_loop is None or dest_loop is source_loop:`
- from 3.13.12 and 3.14.3 on (gh-105836): `if dest_loop is None or dest_loop is events._get_running_loop():`

The new line asks whether the thread that has the result runs the loop. Under gevent the answer is always
yes, so the result is set without waking the loop. The loop sleeps on, and the caller waits forever without
an error. With the old line the saver works under gevent.

What a graph did, with gevent 26.9.0 on Python 3.11.18, 3.12.16, 3.13.18 and 3.14.10. "Old" and "new" are
the two forms of the line; `patch_all()` was also run on both sides of 3.13.12 and of 3.14.3.

| gevent patched | before the saver was opened | after |
|---|---|---|
| `patch_all()` | old: works; new: hangs | hangs |
| `patch_all(thread=False)` | hangs | the saver works; LangGraph's own executor can hang, with any saver |
| `patch_thread()` | hangs | hangs |
| `patch_thread(threading=False)` | works | works |
| `patch_select()` | works; on 3.13 and later it hangs or fails if asyncio was imported after the patch | works |
| `patch_queue()` | hangs | the saver works; LangGraph's own executor can hang, with any saver |

## Decision

The sync saver raises `CheckpointerError`, naming gunicorn's `gthread` workers, where it would hang, and
nowhere else:

- **When it is opened:** if gevent replaced threads or the queue but not both, or replaced both and this
  Python has the new line.
- **At a call:** if gevent replaced threads after the saver was opened, as gunicorn does after its
  `post_fork` hook. Leaving the block then does not wait for the loop, or the error would never be seen.

It asks `gevent.monkey` for the replaced objects, only if the application has imported it. A case that
cannot be told apart cheaply is let through: a hang that is there today is better than a refusal of an
application that works.

## Alternatives considered

- **Refuse gevent altogether** — rejected: it stops applications that work today.
- **Refuse from Python 3.13 on** — rejected: 3.13.0 to 3.13.11 and 3.14.0 to 3.14.2 have the old line.
- **Ask gevent whether the module `threading` is patched** — rejected: it says yes after
  `patch_thread(threading=False)`, where threads are still threads.
- **Wake the loop ourselves** — not tried: it would mean replacing how asyncio runs jobs in threads, also
  for the pool.

## Consequences

- One lookup in `sys.modules` for each call. gevent is not a dependency, and the tests use a stand-in.
- The two releases are written down in `sync.py`. A test compares them with what asyncio does in the Python
  that runs it, so a later change of asyncio fails that test.
- **Still a hang:** `patch_select()` before asyncio is imported, on 3.13 and later;
  `patch_all(select=False)`; the async saver under gevent on a Python with the new line.
- Two sync savers open at once under gevent fail with `RuntimeError: Event loop is closed`, as before:
  asyncio runs one loop per thread.

## References

- `src/open_postgres_checkpointer/sync.py`, `tests/test_sync_run_on.py`
- <https://github.com/python/cpython/issues/105836>
