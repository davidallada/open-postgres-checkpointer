"""What each node wrote, step by step, without loading the state (ADR-0072)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, LiteralString, cast

from langgraph.checkpoint.base import writes_sort_key
from langgraph.checkpoint.serde.types import ERROR, INTERRUPT, RESUME, TASKS

from open_postgres_checkpointer import _patch, aio
from open_postgres_checkpointer._errors import without_stop_iteration
from open_postgres_checkpointer.ext.timeline import CheckpointInfo, alist_checkpoints

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from langchain_core.runnables import RunnableConfig
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

# LangGraph stores each write with its task's path (langgraph 1.2.25,
# `task_path_str` in langgraph/pregel/_algo.py):
#   ~__pregel_pull, NAME                              the node NAME
#   ~__pregel_push, 0000000001, 0000000000            the second `Send` of the step before
#   either one + ", node_error_handler, 0000000000"   the error handler of that task
#   ~__pregel_push, ~CALLER'S PATH, ...               a `@task` that task called
#   ~__interrupt__, ...                               `update_state`
#   ~~STEP~PATH                                       `durability="exit"`, a later step
# and none for the run's input and answers to interrupts.
_NODE_PATH: Final = "~__pregel_pull, "
_HANDLER_SUFFIX: Final = ", node_error_handler, 0000000000"

# The writes of the graph's own tasks under each keyed checkpoint. A write that only tells
# LangGraph what to run next comes without its value: it says that its task ran, and a
# `Send` can hold a whole state. `OFFSET 0` keeps the planner from flattening the lateral:
# without statistics it then joins a full page with a scan of the whole table.
STEP_WRITES_SQL: Final[LiteralString] = f"""
SELECT k.n, w.task_id, w.task_path, w.idx, w.channel, w.type,
       CASE WHEN w.channel IN ('{TASKS}', '__no_writes__')
                 OR starts_with(w.channel, 'branch:to:')
            THEN NULL ELSE w.blob END AS blob
FROM unnest(%(threads)s::text[], %(nss)s::text[], %(ids)s::text[])
     WITH ORDINALITY AS k(thread_id, checkpoint_ns, checkpoint_id, n)
CROSS JOIN LATERAL (
    SELECT * FROM checkpoint_writes x
    WHERE x.thread_id = k.thread_id AND x.checkpoint_ns = k.checkpoint_ns
      AND x.checkpoint_id = k.checkpoint_id
      AND (starts_with(x.task_path, '~__pregel_pull, ')
           OR starts_with(x.task_path, '~__pregel_push, ')
              AND NOT starts_with(x.task_path, '~__pregel_push, ~'))
      AND x.channel NOT IN ('{RESUME}', '__error_source_node__')
    OFFSET 0
) w
"""  # noqa: S608 -- interpolates only upstream's constant channel names


@dataclass(frozen=True, slots=True)
class StepTask:
    """What one task of a [`Step`][open_postgres_checkpointer.ext.Step] did."""

    id: str
    """The task's ID, as in `graph.aget_state_history`'s `tasks`. The checkpoints of a
    subgraph that a root node ran are in the namespace `f"{node}:{id}"`. Deeper ones have
    the outer namespace and `|` in front, and a subgraph compiled with `checkpointer=True`
    has names without IDs. `alist_namespaces` lists a thread's namespaces."""
    node: str | None
    """The node that ran, `"__start__"` for the task that stores a run's input. None for a
    task a `Send` started: the tables hold its place among the step's sends, not its node.
    A node's error handler is a task of its own, under the name of the node that failed."""
    writes: tuple[tuple[str, Any], ...]
    """The `(channel, value)` pairs it wrote, in order: what the node returned, not the
    channels' values after the step. Empty for a node that returned nothing, for one that
    has not finished, and for one that wrote only to an `UntrackedValue`, which is never
    stored. A task that failed can have written some."""
    error: Any
    """The error it failed with, as `aget_state_history` gives it (a string such as
    `"ValueError('boom')"`), or None. A task that failed and then succeeded keeps it."""
    interrupts: tuple[Any, ...]
    """The `langgraph.types.Interrupt` objects it raised last, answered or not. They
    do not say that the thread waits: `aget_thread_statuses` does."""


@dataclass(frozen=True, slots=True)
class Step(CheckpointInfo):
    """A checkpoint, and what ran from it, as
    [`alist_steps`][open_postgres_checkpointer.ext.alist_steps] lists it."""

    tasks: tuple[StepTask, ...]
    """The tasks that ran FROM this checkpoint, in the order LangGraph applies their writes.
    Their result is the next checkpoint."""


def _node(task_path: str) -> str | None:
    if not task_path.startswith(_NODE_PATH):
        return None
    return task_path.removeprefix(_NODE_PATH).removesuffix(_HANDLER_SUFFIX)


def _interrupts(value: object) -> tuple[Any, ...]:
    # LangGraph stores a list, and reads a single one too
    if isinstance(value, Sequence):
        return tuple(cast("Sequence[Any]", value))
    return (value,)


def _is_exit_copy(task_id: str, step: object) -> bool:
    """Whether a write is one `durability="exit"` files under the checkpoint a run started
    from, to rebuild a `DeltaChannel`. LangGraph gives it a task ID that starts with the
    number of the step it was written in (`exit_delta_task_id`), one or two after the
    checkpoint's own ``step``. A real task's ID is a hash."""
    first = task_id.partition("-")[0]
    return isinstance(step, int) and first.isdecimal() and step < int(first) <= step + 2


def _tasks(
    saver: AsyncOpenPostgresCheckpointer, info: CheckpointInfo, rows: Sequence[DictRow]
) -> tuple[StepTask, ...]:
    by_task: dict[str, list[DictRow]] = {}
    step = info.metadata.get("step")
    for row in sorted(
        rows,
        key=lambda r: writes_sort_key(
            task_path=r["task_path"], task_id=r["task_id"], idx=r["idx"]
        ),
    ):
        if not _is_exit_copy(row["task_id"], step):
            by_task.setdefault(row["task_id"], []).append(row)

    tasks: list[StepTask] = []
    for task_id, task_rows in by_task.items():
        writes: list[tuple[str, Any]] = []
        error: Any = None
        interrupts: tuple[Any, ...] = ()
        for row in task_rows:
            if row["blob"] is None:
                continue
            value = saver.serde.loads_typed(
                _patch.decode(row["type"], row["blob"], None, "pending write")
            )
            if row["channel"] == ERROR:
                error = value
            elif row["channel"] == INTERRUPT:
                interrupts = _interrupts(value)
            else:
                writes.append((cast("str", row["channel"]), value))
        tasks.append(
            StepTask(
                id=task_id,
                node=_node(task_rows[0]["task_path"]),
                writes=tuple(writes),
                error=error,
                interrupts=interrupts,
            )
        )
    return tuple(tasks)


async def _with_tasks(
    saver: AsyncOpenPostgresCheckpointer, page: Sequence[CheckpointInfo]
) -> list[Step]:
    keys = [info.config.get("configurable", {}) for info in page]
    rows = await saver._fetch(  # pyright: ignore[reportPrivateUsage]
        STEP_WRITES_SQL,
        {
            "threads": [key["thread_id"] for key in keys],
            "nss": [key["checkpoint_ns"] for key in keys],
            "ids": [key["checkpoint_id"] for key in keys],
        },
    )

    def decode() -> list[Step]:
        by_checkpoint: list[list[DictRow]] = [[] for _ in page]
        for row in rows:
            n: int = row["n"]
            by_checkpoint[n - 1].append(row)
        return [
            Step(
                config=info.config,
                parent_config=info.parent_config,
                metadata=info.metadata,
                created_at=info.created_at,
                tasks=_tasks(saver, info, writes),
            )
            for info, writes in zip(page, by_checkpoint, strict=True)
        ]

    # Not the codec thread, as in `aget_latest_tuples`.
    return await asyncio.to_thread(without_stop_iteration, decode)


async def alist_steps(
    saver: AsyncOpenPostgresCheckpointer,
    config: RunnableConfig | None,
    *,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> AsyncIterator[Step]:
    """Yield what each node wrote, step by step, newest first, without loading the state:
    for showing "searched, called a tool, answered" after a page reload, or for support.

    It lists the checkpoints
    [`alist_checkpoints`][open_postgres_checkpointer.ext.alist_checkpoints] lists for the
    same arguments, each with the tasks that ran from it. The stored writes are read and
    decoded, never the channels' values.

    A step stands with the checkpoint it started FROM. Its `config` is the state its nodes
    saw, and their writes are in the next checkpoint's state. So the newest entry of a
    finished run has no tasks, and the entry whose metadata says `"source": "input"` has the
    one task `"__start__"`, whose writes are the input. A run's own output is in the entries
    after that one.

    After a run from an earlier checkpoint the list holds both branches, newest first; follow
    `parent_config` to show one.

    The tasks are those of `graph.aget_state_history`, with these differences:

    - A task with nothing stored is left out: one that has not finished, one whose result
      came from a node cache, and a last node that wrote only to an `UntrackedValue`.
    - `update_state` as a node that has not finished, such as one that waits on an interrupt:
      `aget_state_history` shows the edit as that task's result. Here the task has only what
      it stored itself, so its question and no writes.
    - The writes are pairs in the order they were made, also those to channels that are not
      part of the graph's output. What LangGraph writes to choose the next nodes (edges,
      `Send`) is left out.
    - A node's error handler is listed. `aget_state_history` does not show it.

    What is not there:

    - Runs with `durability="exit"` store no steps. They leave one checkpoint per run, whose
      tasks are only those that failed or wait on an interrupt.
    - A `@task` is not listed: the node or entrypoint that called it is, once it finishes.
    - `update_state` is an edit, not a task: only its checkpoint is listed.
    - `Command(update=...)` as a run's input, with `goto` or `resume`: the update is in the
      thread's state, but no task wrote it, and such a run has no `"input"` entry.
    - Rows from before `langgraph-checkpoint-postgres` stored a write's task path have
      no tasks.

    A subgraph's node is one task here. Its own steps are in the subgraph's namespace: pass
    `checkpoint_ns`, or leave it out to list every namespace of the thread.

    A page's checkpoints and writes are two statements, not one snapshot: the latest entry of
    a running thread may show tasks that finished between them.

    Args:
        saver: Checkpointer whose database to query.
        config: As for `alist_checkpoints`: `configurable.thread_id`, and optionally
            `checkpoint_ns` and `checkpoint_id`. None lists every thread.
        filter: JSONB containment filter (`@>`) on each checkpoint's metadata. A run's
            checkpoints carry its `run_id`. A run that resumes starts from a checkpoint of the
            run before it, so the node that was waiting is listed under the run that asked,
            not the one that answered.
        before: List only checkpoints older than this config's `checkpoint_id`, such as the
            last entry's `config` to get the next page.
        limit: Maximum number of steps to yield.
    """
    page: list[CheckpointInfo] = []
    async for info in alist_checkpoints(
        saver, config, filter=filter, before=before, limit=limit
    ):
        page.append(info)
        if len(page) == aio._LIST_PAGE_SIZE:  # pyright: ignore[reportPrivateUsage]
            for step in await _with_tasks(saver, page):
                yield step
            page = []
    if page:
        for step in await _with_tasks(saver, page):
            yield step


def list_steps(
    saver: OpenPostgresCheckpointer,
    config: RunnableConfig | None,
    *,
    filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    before: RunnableConfig | None = None,
    limit: int | None = None,
) -> Iterator[Step]:
    """[`alist_steps`][open_postgres_checkpointer.ext.alist_steps] for the sync saver."""
    return saver._iterate(  # pyright: ignore[reportPrivateUsage] -- runs on the saver's loop
        alist_steps(
            saver._saver,  # pyright: ignore[reportPrivateUsage]
            config,
            filter=filter,
            before=before,
            limit=limit,
        )
    )
