# ADR-0072 — What each node wrote, step by step, without the state

- **Status:** Accepted
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

An agent application wants to show "searched, called a tool, answered" after a page reload.
`aget_state_history` has it, in `tasks[].result`, but loads the whole state at every step.
`ext.alist_checkpoints` ([ADR-0061](0061-checkpoint-timeline.md)) is cheap and has no outputs. The
outputs are in `checkpoint_writes`, in a form LangGraph means for itself.

## Decision

`ext.alist_steps(saver, config, *, filter, before, limit)` (sync: `list_steps`) will yield a `Step`
for each checkpoint `alist_checkpoints` yields for the same arguments: its `CheckpointInfo` and the
`tasks` that ran from it. A `StepTask` has the task's id, node, `(channel, value)` writes, error and
interrupts. It takes the checkpoints from `alist_checkpoints` and reads each page's writes with one
statement, by primary key. It never reads `checkpoint_blobs`.

**`aget_state_history` defines the meaning.** For every task it returns that has something stored,
id, error, interrupts and result are the same, with one exception: after `update_state` as a node
that has not finished, such as one that waits on an interrupt, it shows the edit as that task's
result, because LangGraph stores the edit under the task's id. `alist_steps` shows the task with its
open question and no writes. The stored task path (langgraph 1.2.25) decides what
is a task of the graph:

| Stored writes of | Listed | `node` |
|---|---|---|
| a node, or a run's input (`__start__`) | yes | its name |
| a task a `Send` started | yes | None: the path has only its index |
| a node's error handler | yes, though `aget_state_history` does not show it | the node that failed |
| a `@task` call | no: its caller owns it, as in [ADR-0060](0060-interrupt-inbox.md) | |
| `update_state` | no: an edit, not a task | |
| the run itself (answers to interrupts, `Command(update=...)`), or rows without a path | no | |
| `durability="exit"`, to rebuild a `DeltaChannel` | no | |

The last kind is filed under the checkpoint the run started from, though the writes come from many
steps. Those of later steps have a path of their own (`~~`). Those of the run's first step have a
real path, and a task id whose first eight characters are the step's number in decimal: one more
than the checkpoint's step, or two when the run began with an input. A real id is a hash; the chance
that one looks like this is two in 2³², and it would leave out that one task.

Writes that only choose what runs next (`branch:to:…`, `Send`) are left out. Their values are not
fetched, since a `Send` can hold a whole state; that they exist still shows that the task ran.

## Alternatives considered

- **List the exit copies as steps** — rejected: they hold only the `DeltaChannel` writes, so a
  graph with other channels would show part of what its nodes returned, as if it were all.
- **Name a `Send` task's node** from the `Send` stored one step earlier — not now: it means fetching
  and decoding every `Send`, with the state it carries, and that step can be on another page.
- **List `@task` calls under their caller** — not now: `aget_state_history` does not show them, so
  nothing defines what they should look like.
- **Fold the writes into a `result`** as LangGraph does — rejected: it needs the graph's output
  channels, which the tables do not hold.
- **Join the writes in the timeline's own statement** — rejected: it would change a statement that
  callers without need for outputs use, to save one round trip a page.

## Consequences

- Runs with `durability="exit"` have no steps to list, only tasks that failed or wait.
- A task that has stored nothing is not listed: a node that has not finished, a cached result, or a
  last node that wrote only to an `UntrackedValue`.
- What `Command(update=...)` put into the state is in no step.
- A step carries the metadata of the checkpoint it started from. So the output of a node that waited
  is under the `run_id` of the run that asked, not of the one that answered.
- The rules rest on LangGraph's path format, which is not a public interface. The tests compare
  with `aget_state_history` over every kind of task, so a change shows there.
- Values are decoded in memory a page at a time, 100 checkpoints at most.

## References

- [ADR-0044](0044-ext-module.md), [ADR-0060](0060-interrupt-inbox.md),
  [ADR-0061](0061-checkpoint-timeline.md)
- `langgraph/pregel/_task_status.py`, `langgraph/pregel/_loop.py`, `task_path_str` in
  `langgraph/pregel/_algo.py` (langgraph 1.2.25)
