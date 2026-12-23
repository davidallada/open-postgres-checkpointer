# ADR-0060 — Interrupted threads and thread statuses follow LangGraph's task rule

- **Status:** Proposed
- **Date:** 2026-12-23
- **Supersedes:** _none_ (extends [ADR-0044](0044-ext-module.md))
- **Authors:** project maintainers

## Context

An application with human approval steps needs the threads waiting on an `interrupt()`, and a badge
on each thread of a list it already has. LangGraph answers this one thread at a time, with
`aget_state`, which loads the thread's whole state.

The tables hold the answer in the pending writes of a thread's latest root checkpoint. An
`__interrupt__` write stays after the interrupt was answered, until the thread's next checkpoint,
so its presence is not enough. LangGraph 1.2.25 defines the rest in
`langgraph/pregel/_task_status.py`: a task is finished if and only if it has a write other than
`__error__`, `__error_source_node__`, `__interrupt__` and `__resume__`, and its interrupt waits only
until then.

## Decision

- `ext.alist_interrupted_threads` lists the threads whose latest root checkpoint has an
  interrupted, unfinished task, with the interrupts, in the order and with the `filter`, `before`
  and `limit` of `alist_threads`.
- `ext.aget_thread_statuses` returns `interrupted` and `errored` for each thread ID given, in one
  round trip, without decoding a stored value.
- Both read tasks through one SQL fragment that applies LangGraph's rule. `aget_state` is the
  oracle in the tests.
- There is no index on waiting threads and no option that bounds the scan. The documentation names
  the cost, and the recipe that bounds it.

## Alternatives considered

- **A `__resume__` write ends the wait** — rejected: a node that asks twice has one while it waits
  for its second answer.
- **A write with a non-negative `idx` ends it** — rejected: `__error_source_node__` has one, on a
  task that failed.
- **An index on `__interrupt__` writes** — rejected: a migration, and a cost on `aput_writes`, for
  a read that only some applications make.
- **A `max_scanned` argument** — rejected: a page that ends early without an entry needs a second
  cursor. `alist_threads(limit=N)` with `aget_thread_statuses` bounds the same work.
- **A "running" or "done" status** — rejected: the tables do not record it. `aget_state(...).next`
  tells a stopped thread from a finished one.

## Consequences

- A page reads every root checkpoint from its start down to its last entry, with one primary-key
  probe each, and one more per thread for its writes. When fewer than `limit` threads wait it reads
  to the oldest. With 200,000 root checkpoints in 10,000 threads, 5 of them waiting, one page took
  about 0.8 s, and 50 statuses under 1 ms, with and without planner statistics (`EXPLAIN ANALYZE`
  on a shared development machine: an order of magnitude, not a benchmark).
- An answered thread counts as interrupted until the node that asked finishes.
- Static breakpoints (`interrupt_before`, `interrupt_after`) store nothing and are not seen.
- An interrupt raised in a node's error handler is reported, though `aget_state` leaves it out. It
  does wait: answering it lets the run finish.
- Only the graph's own tasks count, as in `aget_state`; the stored task path tells them from a
  `@task` that another task called. When several `@task` calls ask in parallel, the entry has the one
  question their caller waits for, and the next one once that is answered. Listing the others too was
  rejected: they stay stored after a caller that returned without them, and would wait for ever.
- A failed `@task` whose caller caught the error does not make the thread `errored`.
- A write from before upstream added the task path has none and counts as the graph's own, so a
  `@task`'s question is listed twice there.
- If LangGraph adds a control write, the SQL fragment must learn it. The tests compare with
  `aget_state` on the installed version.

## References

- [ADR-0027](0027-listing-shape.md), [ADR-0028](0028-listing-filter-order.md),
  [ADR-0044](0044-ext-module.md)
- `src/open_postgres_checkpointer/ext/interrupts.py`,
  `tests/integration/test_ext_interrupts.py`
