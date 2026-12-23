# ADR-0074 — The fence admits a run only on what it has seen

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** three points of earlier records: a run's later writes keep its claim's generation
  ([ADR-0047](0047-fence-aput-writes.md)); any put whose parent is the head goes forward unless another
  run's claim is active ([ADR-0047](0047-fence-aput-writes.md)); a put without a token is always
  admitted ([ADR-0017](0017-fence-scope.md)). The rest of each stands.
- **Authors:** project maintainers

## Context

Four cases got past the fence, or were refused by mistake. Each has a test that fails without this change.

1. **A takeover.** Run B reads a checkpoint that run A saved, while A's tasks still run, as when a job
   queue delivers a turn twice. A task of A then stores its writes. B's token still matched, because only a
   run's first write took a new generation, so B was admitted. Its own write for that task was dropped, as
   the row existed, and on a `DeltaChannel` graph the thread kept A's message where B had returned its own.
2. **A restored thread.** A thread deleted and copied back has its old head id again. The forward arm
   compared only that id, so a run that had read the thread before the delete went on, which
   [ADR-0018](0018-fence-token.md) rules out.
3. **A first run whose thread is deleted.** A thread's first run read nothing, so it has no token. After a
   sweep or a delete its next `put` was admitted and stored a checkpoint that names values the delete had
   removed, against [ADR-0023](0023-expiry-under-live-run.md): "there is no silent partial state".
4. **A copy refused.** `update_state(as_node="__copy__")` on a checkpoint without a parent, such as the
   one `aprune` leaves, puts with that checkpoint's token and no parent. The from-the-read arm compares the
   two, so nobody else had written and the put was still refused.

## Decision

- Every fenced `aput_writes` takes a new generation, not only a run's first. The run keeps its claim.
- The forward arm needs, besides the parent being the head, that this run's claim is active or that the
  head's generation is still the token's. A `put` whose token has no `read_id`, as `alist` hands out,
  claims under the generation and checkpoint that the token names.
- A sweep that keeps a thread because upstream wrote to it leaves the claim, as it leaves the generation.
- A root `put` without a token is refused with `ThreadConflictError` when it names channel versions that are
  not among its new ones, so that it relies on values stored before, and its parent checkpoint is gone.
- From the read, a `put` without a parent counts as going on from the checkpoint its token names.

## Alternatives considered

- **Document the first run's loss** — rejected: the thread reads back without values and nothing says so.
- **Refuse every tokenless `put` whose parent is missing** — rejected: a script that copies checkpoints
  newest first, or from a pruned history, puts each before its parent. It passes all of a checkpoint's
  versions as new and so stores all its values: nothing is lost.
- **Let the later run overwrite the task's rows** — rejected: a task of the first run that wrote more rows
  than the second one's leaves the surplus behind.
- **Fence the writes of a thread's first run too** — rejected: without a token nothing tells that run from
  another caller, and a new generation on such a write would make a sweep skip threads it deletes today.

## Consequences

- One run of a takeover raises `ThreadConflictError`, and the thread holds what the other returned. That
  does not hold for a takeover of a thread's very first run, which has no token.
- An `update_state` on a thread is also refused when a running run stored a task's writes between its read
  and its `put`. Before, it was admitted and the run was refused at its next `put`.
- One loss stays, as before this change: on a `DeltaChannel` graph a first run's second `put` names only
  new versions, but the input is in the first one's writes. A delete that lands in the milliseconds between
  the two is not noticed: the run returns normally, and the thread lacks the input or, under `async` and
  `exit` durability, every message of that run.
- A thread's first run costs one more primary-key probe per `put`, as other runs already pay. A write draws
  one sequence value more.
- During a rolling deploy an older replica's writes still keep their generation, so it can be taken over as
  before. Its sweep still clears the claim on a thread that upstream wrote to last, so a run of this version
  that holds it is refused at its next `put`.

## References

- [fence-and-expiry.md §2](../design/fence-and-expiry.md)
- `tests/integration/test_fence.py`, `tests/integration/test_sweep.py`
